//! Tests for the section roots file of a build from stored blocks.

use std::sync::Arc;

use zakura_chain::{
    block::{Block, Height},
    parameters::testnet::ParametersBuilder,
    recovery_tree::{
        Ironwood, Node, Orchard, RecoveryPool, Sapling, CLOSED_POOL_DEPTH, IRONWOOD_DEPTH,
    },
    shielded_pool::ShieldedPool,
};

use super::recovery_tree_build::{
    all_pools_activation_heights, chain_past_recovery_activation, index, Fixture,
    RECOVERY_ACTIVATION,
};
use crate::{
    service::finalized_state::{
        FinalizedState, RecoverySectionLevel, RecoveryTreeBuildError, RecoveryTreeBuilder,
        RecoveryTreeSnapshot, SavedRecoveryTree,
    },
    Config,
};

/// What a section roots file says about one pool.
#[derive(Debug, Eq, PartialEq)]
struct PoolEntry {
    pool: u8,
    height: u32,
    hash: [u8; 32],
    notes: u64,
    root: [u8; 32],
    /// The root and end height of each section.
    sections: Vec<([u8; 32], u32)>,
}

/// Reads a section roots file from its specification, without the code that writes it. Returns the
/// network name, the section level and the pools.
fn parse(mut file: &[u8]) -> (String, u8, Vec<PoolEntry>) {
    fn take<const N: usize>(file: &mut &[u8]) -> [u8; N] {
        let (field, rest) = file.split_first_chunk().expect("the file has this field");
        *file = rest;
        *field
    }

    assert_eq!(&take::<4>(&mut file), b"ZRSR");
    assert_eq!(take(&mut file), [1], "the version");
    let [name_length] = take(&mut file);
    let (name, rest) = file.split_at(name_length.into());
    let name = String::from_utf8(name.to_vec()).expect("the name is text");
    file = rest;
    let [level] = take(&mut file);
    let [pool_count] = take(&mut file);

    let pools = (0..pool_count)
        .map(|_| {
            let [pool] = take(&mut file);
            PoolEntry {
                pool,
                height: u32::from_le_bytes(take(&mut file)),
                hash: take(&mut file),
                notes: u64::from_le_bytes(take(&mut file)),
                root: take(&mut file),
                sections: (0..u32::from_le_bytes(take(&mut file)))
                    .map(|_| (take(&mut file), u32::from_le_bytes(take(&mut file))))
                    .collect(),
            }
        })
        .collect();
    assert!(file.is_empty(), "nothing follows the last pool");
    (name, level, pools)
}

/// Computes the entry of a pool whose tree ends with the last of `blocks`, by hashing every level of
/// the tree. Returns `None` if the blocks have no notes in the pool.
fn expected_entry<P: RecoveryPool, const DEPTH: u8>(
    pool: u8,
    level: u8,
    blocks: &[Arc<Block>],
) -> Option<PoolEntry> {
    let last = blocks.last()?;
    let last_height = last.coinbase_height().expect("the block has a height");
    let mut row = Vec::new();
    let mut note_heights = Vec::new();
    for block in blocks {
        let height = block.coinbase_height().expect("the block has a height");
        for leaf in block.transactions.iter().flat_map(|tx| P::leaves(tx)) {
            let position = u32::try_from(row.len()).expect("the chain has few notes");
            row.push(Node::<P>::leaf(position, &leaf));
            note_heights.push(height.0);
        }
    }
    if row.is_empty() {
        return None;
    }

    let fold = |row: Vec<Node<P>>, level: u8| -> Vec<_> {
        (0_u32..)
            .zip(row.chunks(2))
            .map(|(index, pair)| Node::parent(level, (2 * index) << level, &pair[0], pair.get(1)))
            .collect()
    };
    let sections = (0..level).fold(row, fold);
    let root = (level..DEPTH).fold(sections.clone(), fold);

    Some(PoolEntry {
        pool,
        height: last_height.0,
        hash: last.hash().0,
        notes: u64::try_from(note_heights.len()).expect("the chain has few notes"),
        root: root[0].to_bytes(),
        sections: sections
            .iter()
            .enumerate()
            .map(|(index, node)| {
                let last_note = ((index + 1) << level) - 1;
                let end = note_heights.get(last_note).copied();
                (node.to_bytes(), end.unwrap_or(last_height.0))
            })
            .collect(),
    })
}

/// Returns the entries of the blocks up to `height`.
fn expected_entries(fixture: &Fixture, level: u8, height: Height) -> Vec<PoolEntry> {
    let blocks = &fixture.blocks[..=usize::try_from(height.0).expect("a small height")];
    [
        expected_entry::<Sapling, CLOSED_POOL_DEPTH>(b'S', level, blocks),
        expected_entry::<Orchard, CLOSED_POOL_DEPTH>(b'O', level, blocks),
        expected_entry::<Ironwood, IRONWOOD_DEPTH>(b'I', level, blocks),
    ]
    .into_iter()
    .flatten()
    .collect()
}

/// Generates a chain with a few blocks after the activation of the Ironwood pool that have no Ironwood
/// notes, and then a block for each of `note_counts` with that many notes.
fn chain_with_ironwood_notes(note_counts: &[usize]) -> Fixture {
    Fixture::generate_chain(&Config::ephemeral(), 16, note_counts)
}

fn section_level(level: u8) -> RecoverySectionLevel {
    level.try_into().expect("the level is supported")
}

/// Starts a build of every pool that records section roots.
fn start(fixture: &Fixture, level: u8) -> RecoveryTreeBuilder {
    let mut builder = RecoveryTreeBuilder::new(fixture.state.db.clone(), &ShieldedPool::ALL, None)
        .expect("every pool is active");
    builder
        .record_section_roots(section_level(level))
        .expect("the trees are empty");
    builder
}

fn file(builder: &RecoveryTreeBuilder) -> Vec<u8> {
    builder
        .section_roots_file()
        .expect("the database has every block hash")
        .expect("the section roots were recorded")
}

fn snapshot_of(builder: &RecoveryTreeBuilder) -> RecoveryTreeSnapshot {
    builder
        .snapshot()
        .expect("the database has every block hash")
        .expect("the build has read a block")
}

/// Returns `snapshot` as it is read back from a file.
fn reload(snapshot: &RecoveryTreeSnapshot) -> RecoveryTreeSnapshot {
    let saved = serde_json::to_string(snapshot).expect("a snapshot can be saved");
    serde_json::from_str(&saved).expect("a saved snapshot can be loaded")
}

/// The file has every section of every tree, wherever the build ends, and a build that was interrupted
/// there gives the same final file.
#[test]
fn file_has_the_sections_of_every_block() {
    let _init_guard = zakura_test::init();
    // In the second chain, one block ends several Ironwood sections. With two notes in a section, the
    // last one is exactly full and a block without notes follows it.
    for fixture in [Fixture::generate(), chain_with_ironwood_notes(&[1, 7, 0])] {
        for level in [1, 2, 3, 16] {
            let whole = start(&fixture, level)
                .build_to(fixture.tip())
                .expect("every block is stored");
            let first = start(&fixture, level).next_height();

            for stop in first.0 - 1..=fixture.tip().0 {
                let stop = Height(stop);
                let part = start(&fixture, level)
                    .build_to(stop)
                    .expect("every block is stored");
                let (network, file_level, pools) = parse(&file(&part));
                assert_eq!(network, fixture.state.db.network().to_string());
                assert_eq!(file_level, level);
                assert_eq!(
                    pools,
                    expected_entries(&fixture, level, stop),
                    "level {level}, up to {stop:?}"
                );

                let snapshot = reload(&snapshot_of(&part));
                let mut resumed =
                    RecoveryTreeBuilder::resume(fixture.state.db.clone(), &snapshot, None)
                        .expect("the snapshot is from this database");
                resumed
                    .record_section_roots(section_level(level))
                    .expect("the snapshot has section roots");
                let resumed = resumed
                    .build_to(fixture.tip())
                    .expect("every block is stored");
                assert_eq!(file(&resumed), file(&whole), "resumed after {stop:?}");
            }
        }
    }
}

/// The chains of the test above have the cases that it is for.
#[test]
fn test_chains_have_full_and_partial_sections() {
    let _init_guard = zakura_test::init();
    let fixture = chain_with_ironwood_notes(&[1, 7, 0]);
    let tip = fixture.tip().0;
    let ends = |level| {
        let entries = expected_entries(&fixture, level, fixture.tip());
        let ironwood = entries.last().expect("there are Ironwood notes");
        assert_eq!((ironwood.pool, ironwood.notes), (b'I', 8));
        ironwood.sections.iter().map(|(_, end)| *end).collect()
    };

    let full: Vec<_> = ends(1);
    assert_eq!(full, [tip - 1; 4], "one block ends four sections");
    let partial: Vec<_> = ends(4);
    assert_eq!(partial, [tip], "the partial section ends with the tree");
}

/// A frozen pool ends before the other ones, and so does its partly filled section.
#[test]
fn frozen_pool_ends_before_its_freeze() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::generate();
    let freeze = Height(9);
    let mut builder = RecoveryTreeBuilder::new(
        fixture.state.db.clone(),
        &[ShieldedPool::Sapling],
        Some(freeze),
    )
    .expect("the pool is active");
    builder
        .record_section_roots(section_level(16))
        .expect("the tree is empty");
    let builder = builder
        .build_to(fixture.tip())
        .expect("every block is stored");

    let (_, _, pools) = parse(&file(&builder));
    let expected = expected_entry::<Sapling, CLOSED_POOL_DEPTH>(b'S', 16, &fixture.blocks[..9])
        .expect("there are Sapling notes before the freeze");
    assert_eq!(expected.sections[0].1, freeze.0 - 1);
    assert_eq!(pools, [expected]);
}

/// The sections of the Orchard tree end with it, although later blocks have more notes. The other pools
/// go on.
#[test]
fn closed_orchard_pool_ends_before_the_other_pools() {
    let _init_guard = zakura_test::init();
    let fixture = chain_past_recovery_activation();
    let in_tree = &fixture.blocks[..index(RECOVERY_ACTIVATION)];
    let last = Height(RECOVERY_ACTIVATION.0 - 1);

    for level in [1, 2, 16] {
        let whole = start(&fixture, level)
            .build_to(fixture.tip())
            .expect("every block is stored");
        let mut expected = expected_entries(&fixture, level, fixture.tip());
        expected[1] = expected_entry::<Orchard, CLOSED_POOL_DEPTH>(b'O', level, in_tree)
            .expect("there are Orchard notes before the pool closes");
        assert_eq!(expected[1].height, last.0);
        let (_, _, pools) = parse(&file(&whole));
        assert_eq!(pools, expected, "level {level}");

        // A build that stops around the last block of the tree goes on in the same way.
        for stop in [last.0 - 1, last.0, last.0 + 1] {
            let part = start(&fixture, level)
                .build_to(Height(stop))
                .expect("every block is stored");
            let snapshot = reload(&snapshot_of(&part));
            let resumed = RecoveryTreeBuilder::resume(fixture.state.db.clone(), &snapshot, None)
                .expect("the snapshot is from this database")
                .build_to(fixture.tip())
                .expect("every block is stored");
            assert_eq!(file(&resumed), file(&whole), "resumed after {stop}");
        }
    }
}

/// Following a note splits the notes of its block, but the file stays the same. A build that was saved
/// before or after that block goes on with both the section roots and the path.
#[test]
fn followed_note_does_not_change_the_file() {
    let _init_guard = zakura_test::init();
    // One block has seven notes, which end several sections before and after the followed one.
    let fixture = chain_with_ironwood_notes(&[1, 7, 0]);
    let tip = fixture.tip();

    for level in [1, 2, 3, 16] {
        let whole = start(&fixture, level)
            .build_to(tip)
            .expect("every block is stored");
        for position in 0..8 {
            let mut builder = start(&fixture, level);
            builder
                .follow_note(ShieldedPool::Ironwood, position)
                .expect("the pool is being built");
            let followed = builder
                .clone()
                .build_to(tip)
                .expect("every block is stored");
            assert!(followed.path().is_some(), "the note exists");
            assert_eq!(
                file(&followed),
                file(&whole),
                "level {level}, following note {position}"
            );

            for stop in tip.0 - 3..tip.0 {
                let part = builder
                    .clone()
                    .build_to(Height(stop))
                    .expect("every block is stored");
                let snapshot = reload(&snapshot_of(&part));
                let resumed =
                    RecoveryTreeBuilder::resume(fixture.state.db.clone(), &snapshot, None)
                        .expect("the snapshot is from this database")
                        .build_to(tip)
                        .expect("every block is stored");
                assert_eq!(file(&resumed), file(&whole), "resumed after {stop}");
                assert_eq!(resumed.path(), followed.path(), "resumed after {stop}");
            }
        }
    }
}

/// A wallet could not tell which network such a file is for.
#[test]
fn refuses_a_network_with_an_empty_name() {
    let _init_guard = zakura_test::init();
    let network = ParametersBuilder::default()
        .with_network_name("")
        .and_then(|builder| builder.with_activation_heights(all_pools_activation_heights()))
        .expect("the name and the activation heights are allowed")
        .extend_funding_streams()
        .to_network()
        .expect("the network parameters are valid");
    let state = FinalizedState::new(&Config::ephemeral(), &network)
        .expect("opening a new database succeeds");
    let mut builder = RecoveryTreeBuilder::new(state.db.clone(), &ShieldedPool::ALL, None)
        .expect("every pool is active");

    assert!(matches!(
        builder.record_section_roots(section_level(16)),
        Err(RecoveryTreeBuildError::UnnamedNetwork)
    ));
}

/// Nothing changes for a build that does not record section roots, and it can't start to in the middle.
#[test]
fn section_roots_are_recorded_from_the_first_block_or_not_at_all() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::generate();
    let db = &fixture.state.db;
    let without = RecoveryTreeBuilder::new(db.clone(), &ShieldedPool::ALL, None)
        .expect("every pool is active")
        .build_to(Height(12))
        .expect("every block is stored");
    let snapshot = snapshot_of(&without);
    let saved = serde_json::to_string(&snapshot).expect("a snapshot can be saved");
    assert!(!saved.contains("section"), "{saved}");
    assert_eq!(without.section_roots_file().expect("nothing fails"), None);

    let mut resumed = RecoveryTreeBuilder::resume(db.clone(), &snapshot, None)
        .expect("the snapshot is from this database");
    assert!(matches!(
        resumed.record_section_roots(section_level(1)),
        Err(RecoveryTreeBuildError::SectionRootsNotRecorded)
    ));

    // A build that recorded them goes on when it resumes, without being asked again.
    let with = start(&fixture, 1)
        .build_to(Height(12))
        .expect("every block is stored");
    let snapshot = snapshot_of(&with);
    let mut resumed = RecoveryTreeBuilder::resume(db.clone(), &snapshot, None)
        .expect("the snapshot is from this database");
    assert_eq!(file(&resumed), file(&with));
    assert!(matches!(
        resumed.record_section_roots(section_level(2)),
        Err(RecoveryTreeBuildError::SectionLevel { .. })
    ));
}

/// Section roots that can't belong to the tree in the snapshot are refused before the build goes on.
#[test]
fn refuses_section_roots_that_do_not_fit_the_tree() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::generate();
    let builder = start(&fixture, 1)
        .build_to(fixture.tip())
        .expect("every block is stored");
    let snapshot = snapshot_of(&builder);
    let sections = |saved: &SavedRecoveryTree| saved.section_roots.len();
    assert_eq!(snapshot.ironwood.as_ref().map(sections), Some(3));

    let changes: [(&str, fn(&mut RecoveryTreeSnapshot)); 7] = [
        ("a wrong root", |snapshot| {
            ironwood(snapshot).section_roots[1].root[0] ^= 1
        }),
        ("a missing section", |snapshot| {
            ironwood(snapshot).section_roots.pop();
        }),
        ("an extra section", |snapshot| {
            let sections = &mut ironwood(snapshot).section_roots;
            sections.extend_from_within(2..);
        }),
        ("decreasing end heights", |snapshot| {
            ironwood(snapshot).section_roots[0].end_height = Height(14)
        }),
        ("an end after the last block", |snapshot| {
            ironwood(snapshot).section_roots[2].end_height = Height(15)
        }),
        ("an end before the pool", |snapshot| {
            ironwood(snapshot).section_roots[0].end_height = Height(10)
        }),
        ("no section level", |snapshot| snapshot.section_level = None),
    ];
    for (name, change) in changes {
        let mut changed = snapshot.clone();
        change(&mut changed);
        assert!(
            matches!(
                RecoveryTreeBuilder::resume(fixture.state.db.clone(), &changed, None),
                Err(RecoveryTreeBuildError::SnapshotSectionRoots(_))
            ),
            "{name}"
        );
    }
}

fn ironwood(snapshot: &mut RecoveryTreeSnapshot) -> &mut SavedRecoveryTree {
    snapshot
        .ironwood
        .as_mut()
        .expect("the snapshot has the tree")
}

/// A pool without notes is left out, so the file can have no pool.
#[test]
fn trees_without_notes_give_a_file_without_pools() {
    let _init_guard = zakura_test::init();
    let fixture = chain_with_ironwood_notes(&[]);
    let mut builder =
        RecoveryTreeBuilder::new(fixture.state.db.clone(), &[ShieldedPool::Ironwood], None)
            .expect("the pool is active");
    builder
        .record_section_roots(section_level(16))
        .expect("the tree is empty");
    let builder = builder
        .build_to(fixture.tip())
        .expect("every block is stored");

    let (_, level, pools) = parse(&file(&builder));
    assert_eq!((level, pools), (16, Vec::new()));
}

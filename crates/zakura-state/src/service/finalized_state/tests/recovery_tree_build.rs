//! Tests for building recovery trees from stored blocks.

use std::{iter, sync::Arc};

use incrementalmerkletree::{Hashable, Level};

use zakura_chain::{
    amount::Amount,
    block::{self, Block, Height},
    parameters::{
        testnet::{ConfiguredActivationHeights, ParametersBuilder},
        Network,
    },
    recovery_tree::{
        Ironwood, IronwoodRecoveryTree, Node, Orchard, OrchardRecoveryTree, RecoveryPool, Sapling,
        SaplingRecoveryTree,
    },
    shielded_pool::ShieldedPool,
    transparent::Address,
};

use super::rollback::{child_block_with_history_commitment, coinbase_tx, ironwood_v6_tx};
use crate::{
    request::CheckpointVerifiedBlock,
    service::finalized_state::{
        vct_fast_sync_fixture::{generate_valid_commitment_chain, VctFastSyncedChain},
        DiskWriteBatch, FinalizedState, RecoveryPathReport, RecoveryTreeBuildError,
        RecoveryTreeBuilder, RecoveryTreeReport, RecoveryTreeSnapshot, ZakuraDb,
    },
    Config,
};

/// A database whose blocks create notes in every pool.
struct Fixture {
    state: FinalizedState,
    blocks: Vec<Arc<Block>>,
}

impl Fixture {
    fn generate() -> Self {
        let network = all_pools_network();
        let state = FinalizedState::new(&Config::ephemeral(), &network)
            .expect("opening an ephemeral database succeeds");
        let mut fixture = Self {
            state,
            blocks: Vec::new(),
        };

        for block in generate_valid_commitment_chain(&network, 16) {
            fixture.commit(block);
        }
        // The generated transactions have no Ironwood notes, so add blocks that do.
        for note_count in [1, 3, 0, 2] {
            let height = Height(fixture.tip().0 + 1);
            let transactions = iter::once(coinbase_tx(
                height,
                Amount::zero(),
                &Address::from_script_hash(network.kind(), [0; 20]),
            ))
            .chain(iter::repeat_with(|| ironwood_v6_tx(height).0).take(note_count))
            .collect();
            let block = child_block_with_history_commitment(
                fixture.blocks.last().expect("the chain is not empty"),
                transactions,
                &network,
                &fixture.state.db.history_tree(),
            );
            fixture.commit(block);
        }

        fixture
    }

    fn commit(&mut self, block: Arc<Block>) {
        self.state
            .commit_finalized_direct(
                CheckpointVerifiedBlock::from(block.clone()).into(),
                None,
                None,
                "recovery tree test",
            )
            .expect("the block is a valid child of the tip");
        self.blocks.push(block);
    }

    fn db(&self) -> ZakuraDb {
        self.state.db.clone()
    }

    fn tip(&self) -> Height {
        self.state
            .db
            .finalized_tip_height()
            .expect("the fixture has blocks")
    }

    /// Builds every pool up to `height` without stopping.
    fn build(&self, height: Height) -> RecoveryTreeBuilder {
        RecoveryTreeBuilder::new(self.db(), &ShieldedPool::ALL)
            .expect("every pool is active")
            .build_to(height)
            .expect("every block is stored")
    }
}

fn all_pools_network() -> Network {
    ParametersBuilder::default()
        .with_activation_heights(ConfiguredActivationHeights {
            before_overwinter: Some(1),
            overwinter: Some(2),
            sapling: Some(3),
            blossom: Some(4),
            heartwood: Some(5),
            canopy: Some(6),
            nu5: Some(7),
            nu6: Some(8),
            nu6_1: Some(9),
            nu6_2: Some(10),
            nu6_3: Some(11),
            nu7: None,
            nu8: None,
            nu9: None,
        })
        .expect("the activation heights are ordered")
        .extend_funding_streams()
        .to_network()
        .expect("the network parameters are valid")
}

/// Returns the size and root of every pool's tree, built from `blocks` without a database.
fn trees_from_blocks<'a>(blocks: impl IntoIterator<Item = &'a Arc<Block>>) -> [(u64, [u8; 32]); 3] {
    let mut sapling = SaplingRecoveryTree::default();
    let mut orchard = OrchardRecoveryTree::default();
    let mut ironwood = IronwoodRecoveryTree::default();
    for block in blocks {
        sapling.append_block(block).expect("the notes fit");
        orchard.append_block(block).expect("the notes fit");
        ironwood.append_block(block).expect("the notes fit");
    }

    [
        (sapling.size(), sapling.root().to_bytes()),
        (orchard.size(), orchard.root().to_bytes()),
        (ironwood.size(), ironwood.root().to_bytes()),
    ]
}

fn sizes_and_roots(reports: &[RecoveryTreeReport]) -> Vec<(u64, [u8; 32])> {
    reports
        .iter()
        .map(|report| (report.notes, report.root))
        .collect()
}

#[test]
fn builds_every_pool_from_stored_blocks() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::generate();

    let reports = fixture
        .build(fixture.tip())
        .reports()
        .expect("the note counts match the note commitment trees");

    assert_eq!(
        reports.iter().map(|report| report.pool).collect::<Vec<_>>(),
        ShieldedPool::ALL
    );
    assert_eq!(
        sizes_and_roots(&reports),
        trees_from_blocks(&fixture.blocks)
    );
    for report in reports {
        assert!(report.notes > 0, "no {} notes to test with", report.pool);
        assert!(report.notes_checked);
        assert_eq!(report.notes_added, report.notes);
    }
}

/// Stopping after any block, and continuing from the saved snapshot, gives the same roots.
#[test]
fn resumed_build_matches_an_uninterrupted_build() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::generate();
    let whole = fixture.build(fixture.tip());
    let expected = sizes_and_roots(&whole.reports().expect("the note counts match"));

    // Start from the block before the first one that can have a note, when every tree is empty.
    let first = RecoveryTreeBuilder::new(fixture.db(), &ShieldedPool::ALL)
        .expect("every pool is active")
        .next_height();
    for stop in first.0 - 1..=fixture.tip().0 {
        let snapshot = fixture
            .build(Height(stop))
            .snapshot()
            .expect("the block at the stop height is stored");
        let saved = serde_json::to_string(&snapshot).expect("a snapshot can be saved");
        let loaded = serde_json::from_str(&saved).expect("a saved snapshot can be loaded");
        assert_eq!(snapshot, loaded);

        let resumed = RecoveryTreeBuilder::resume(fixture.db(), &loaded)
            .expect("the snapshot is from this database")
            .build_to(fixture.tip())
            .expect("every block is stored");

        assert_eq!(
            sizes_and_roots(&resumed.reports().expect("the note counts match")),
            expected,
            "stopped at height {stop}"
        );
        assert_eq!(resumed.snapshot(), whole.snapshot());
    }
}

/// The path of every note leads to the root of its tree.
#[test]
fn followed_note_has_a_path_to_the_root() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::generate();
    let reports = fixture
        .build(fixture.tip())
        .reports()
        .expect("the note counts match");

    for report in &reports {
        for position in 0..report.notes {
            let mut builder = RecoveryTreeBuilder::new(fixture.db(), &[report.pool])
                .expect("every pool is active");
            builder
                .follow_note(report.pool, position)
                .expect("the pool is being built");
            let builder = builder
                .build_to(fixture.tip())
                .expect("every block is stored");
            let path = builder.path().expect("the note exists");

            assert_eq!((path.pool, path.position), (report.pool, position));
            assert_eq!(
                match report.pool {
                    ShieldedPool::Sapling => root_of_path::<Sapling>(&path),
                    ShieldedPool::Orchard => root_of_path::<Orchard>(&path),
                    ShieldedPool::Ironwood => root_of_path::<Ironwood>(&path),
                },
                report.root
            );
        }
    }

    let mut builder = fixture.build(fixture.tip());
    assert!(matches!(
        builder.follow_note(ShieldedPool::Ironwood, 0),
        Err(RecoveryTreeBuildError::WitnessPosition { position: 0, .. })
    ));
    let mut sapling = RecoveryTreeBuilder::new(fixture.db(), &[ShieldedPool::Sapling])
        .expect("every pool is active");
    assert!(matches!(
        sapling.follow_note(ShieldedPool::Orchard, 0),
        Err(RecoveryTreeBuildError::WitnessPool(ShieldedPool::Orchard))
    ));
}

/// Hashes an exported path from the leaf up.
fn root_of_path<P: RecoveryPool>(path: &RecoveryPathReport) -> [u8; 32]
where
    for<'a> P::Leaf: TryFrom<&'a [u8]>,
{
    let Ok(leaf) = P::Leaf::try_from(&path.leaf) else {
        panic!("the leaf has the wrong length for its pool");
    };

    path.path
        .iter()
        .zip(0..)
        .fold(Node::<P>::leaf(&leaf), |node, (sibling, level)| {
            let sibling = Node::from_bytes(*sibling);
            if path.position >> level & 1 == 0 {
                Node::combine(Level::from(level), &node, &sibling)
            } else {
                Node::combine(Level::from(level), &sibling, &node)
            }
        })
        .to_bytes()
}

/// A pruned database can't be replayed, and says which block is missing.
#[test]
fn missing_block_stops_the_build() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::generate();
    let missing = Height(14);
    let mut batch = DiskWriteBatch::new();
    batch.prepare_prune_batch(&fixture.state.db, missing, Height(missing.0 + 2));
    fixture
        .state
        .db
        .write_batch(batch)
        .expect("deleting block bodies succeeds");

    let before = RecoveryTreeBuilder::new(fixture.db(), &ShieldedPool::ALL)
        .expect("every pool is active")
        .build_to(Height(missing.0 - 1))
        .expect("the blocks before the missing one are stored");

    assert_eq!(
        sizes_and_roots(&before.reports().expect("the note counts match")),
        trees_from_blocks(&fixture.blocks[..usize::try_from(missing.0).expect("a small height")])
    );
    assert!(matches!(
        before.build_to(fixture.tip()),
        Err(RecoveryTreeBuildError::MissingBlockBody(height)) if height == missing
    ));
}

#[test]
fn refuses_heights_and_snapshots_that_do_not_fit_the_database() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::generate();
    let tip = fixture.tip();
    let builder = fixture.build(tip);
    let snapshot = builder.snapshot().expect("the tip is stored");

    assert!(matches!(
        builder.clone().build_to(Height(tip.0 + 1)),
        Err(RecoveryTreeBuildError::AboveTip { .. })
    ));
    assert!(matches!(
        builder.clone().build_to(Height(u32::MAX)),
        Err(RecoveryTreeBuildError::AboveTip { .. })
    ));
    assert!(matches!(
        builder.build_to(Height(tip.0 - 1)),
        Err(RecoveryTreeBuildError::BelowNext { .. })
    ));

    let other_network = RecoveryTreeSnapshot {
        network: "Mainnet".to_string(),
        ..snapshot.clone()
    };
    assert!(matches!(
        RecoveryTreeBuilder::resume(fixture.db(), &other_network),
        Err(RecoveryTreeBuildError::SnapshotNetwork { .. })
    ));

    let other_chain = RecoveryTreeSnapshot {
        hash: block::Hash([7; 32]),
        ..snapshot.clone()
    };
    assert!(matches!(
        RecoveryTreeBuilder::resume(fixture.db(), &other_chain),
        Err(RecoveryTreeBuildError::SnapshotBlock { .. })
    ));

    let malformed = RecoveryTreeSnapshot {
        orchard: Some(vec![1; 8]),
        ..snapshot.clone()
    };
    assert!(matches!(
        RecoveryTreeBuilder::resume(fixture.db(), &malformed),
        Err(RecoveryTreeBuildError::SnapshotTree {
            pool: ShieldedPool::Orchard,
            ..
        })
    ));

    // The empty tree is well formed, so only the note count can catch it.
    let wrong_tree = RecoveryTreeSnapshot {
        orchard: Some(OrchardRecoveryTree::default().to_bytes()),
        ..snapshot
    };
    assert!(matches!(
        RecoveryTreeBuilder::resume(fixture.db(), &wrong_tree)
            .expect("the empty tree is well formed")
            .reports(),
        Err(RecoveryTreeBuildError::NoteCount {
            pool: ShieldedPool::Orchard,
            recovery: 0,
            ..
        })
    ));
}

/// A node that synced from checkpoints has no note commitment trees for most blocks, but it has
/// the blocks, so its recovery trees are the same.
#[test]
fn builds_from_a_checkpoint_synced_database() {
    let _init_guard = zakura_test::init();
    let chain = VctFastSyncedChain::generate();
    let node = chain.node(Config::ephemeral());
    let height = chain.absent_band_height();

    let reports = RecoveryTreeBuilder::new(
        node.state.db.clone(),
        &[ShieldedPool::Sapling, ShieldedPool::Orchard],
    )
    .expect("both pools are active")
    .build_to(height)
    .expect("every block is stored")
    .reports()
    .expect("there is no note commitment tree to compare with");

    let blocks: Vec<_> = (0..=height.0).map(|h| chain.block(Height(h))).collect();
    assert_eq!(sizes_and_roots(&reports), trees_from_blocks(&blocks)[..2],);
    assert!(reports.iter().all(|report| !report.notes_checked));
    assert_eq!(reports[0].notes, chain.legacy_sapling_tree(height).count());
    assert_eq!(reports[1].notes, chain.legacy_orchard_tree(height).count());
}

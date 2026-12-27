//! Tests that compare the fast reader of stored blocks with the one that reads them one at a time.

use std::{
    fs,
    num::NonZeroU32,
    ops::Range,
    path::{Path, PathBuf},
    sync::{Arc, LazyLock},
};

use tempfile::TempDir;

use zakura_chain::{
    block::{Block, Height},
    parameters::{HardcodedRecoveryTrees, RecoveryFrontier, RecoveryRoot},
    recovery_tree::{
        Ironwood, IronwoodRecoveryTree, Orchard, OrchardRecoveryTree, RecoveryLeaves, RecoveryPool,
        Sapling, SaplingRecoveryTree, CLOSED_POOL_DEPTH, IRONWOOD_DEPTH,
        RECOVERY_TREE_CONSTRUCTION,
    },
    shielded_pool::ShieldedPool,
    transaction::Transaction,
};

use super::{
    recovery_tree_build::{all_pools_network, network_with, tree_from_blocks, Fixture},
    rollback::{config_at, open_unchecked_db},
    static_file::plant_tx_by_loc_row,
};
use crate::{
    service::finalized_state::{
        disk_db::WriteDisk,
        recovery_tree_recompute::Recompute,
        recovery_tree_replay::{decode_batch, replay_blocks, replay_blocks_in_batches},
        recovery_tree_stored_blocks::{stored_blocks, RecoveryTreeBlockError},
        static_file::{BatchLimits, STATIC_FILE_DIR},
        zakura_db::static_file::STATIC_FILE_MOVE_THRESHOLD,
        DiskWriteBatch, FinalizedState, IntoDisk, RawBytes, RecoveryTreeBuildError,
        RecoveryTreeBuilder, RecoveryTreeSnapshot, ZakuraDb,
    },
    Config, TransactionLocation,
};

/// The last block in static files. Genesis never moves there.
const ARCHIVE_TIP: Height = Height(STATIC_FILE_MOVE_THRESHOLD);

/// A block in the static files, with several transactions and with notes.
const DAMAGED: Height = Height(23);

/// Header windows short enough that several of them end inside the static files.
const SHORT_WINDOW: NonZeroU32 = NonZeroU32::new(8).unwrap();

/// A chain with notes in every pool. It goes on after [`ARCHIVE_TIP`].
static BLOCKS: LazyLock<Vec<Arc<Block>>> = LazyLock::new(|| {
    let chain = Fixture::generate_chain(&Config::ephemeral(), 11, &[2, 0, 1, 3].repeat(13));
    let mut fixture = Fixture {
        state: FinalizedState::new(&Config::ephemeral(), &all_pools_network())
            .expect("opening a new database succeeds"),
        blocks: Vec::new(),
    };
    // The checkpoint fixture normally leaves the transaction root arbitrary.
    // Bind each header to its transactions and relink its child to the new hash.
    for mut block in chain.blocks {
        if let Some(parent) = fixture.blocks.last() {
            if fixture.state.db.history_tree().hash().is_some() {
                block = super::rollback::child_block_with_history_commitment(
                    parent,
                    block.transactions.clone(),
                    &all_pools_network(),
                    &fixture.state.db.history_tree(),
                );
            } else {
                Arc::make_mut(&mut Arc::make_mut(&mut block).header).previous_block_hash =
                    parent.hash();
            }
        }
        let root = block.transactions.iter().map(|tx| tx.hash()).collect();
        Arc::make_mut(&mut Arc::make_mut(&mut block).header).merkle_root = root;
        fixture.commit(block);
    }
    fixture.blocks
});

/// The leaves of one transaction in each pool.
type Leaves = (
    Vec<<Sapling as RecoveryPool>::Leaf>,
    Vec<<Orchard as RecoveryPool>::Leaf>,
    Vec<<Ironwood as RecoveryPool>::Leaf>,
);

/// The blocks that a scan returned, and the error that it ended with.
type Scan = (Vec<(Height, Vec<Leaves>)>, Option<String>);

fn collect_leaves(block: &mut Vec<Leaves>, tx: &Transaction) {
    block.push(leaves(tx));
}

fn leaves(transaction: &Transaction) -> Leaves {
    (
        Sapling::leaves(transaction).collect(),
        Orchard::leaves(transaction).collect(),
        Ironwood::leaves(transaction).collect(),
    )
}

/// Reads the blocks one at a time.
fn one_by_one(db: &ZakuraDb, heights: Range<Height>) -> Scan {
    let mut blocks = Vec::new();
    for block in stored_blocks(db, heights) {
        match block {
            Ok((height, transactions)) => {
                blocks.push((height, transactions.iter().map(leaves).collect()));
            }
            Err(error) => return (blocks, Some(format!("{error:?}"))),
        }
    }
    (blocks, None)
}

/// Reads the blocks in batches, and calls `on_block` with the height of each one.
fn in_batches(
    db: &ZakuraDb,
    heights: Range<Height>,
    limits: BatchLimits,
    mut on_block: impl FnMut(Height),
) -> Scan {
    let mut blocks = Vec::new();
    let result = replay_blocks_in_batches(
        db,
        heights,
        limits,
        collect_leaves,
        |height, transactions| {
            on_block(height);
            blocks.push((height, transactions));
            Ok(())
        },
    );
    (blocks, result.err().map(|error| format!("{error:?}")))
}

/// Returns limits that end batches for different reasons.
fn all_limits() -> [BatchLimits; 5] {
    let default = BatchLimits::DEFAULT;
    [
        default,
        BatchLimits {
            blocks: 1,
            ..default
        },
        BatchLimits {
            blocks: 7,
            ..default
        },
        BatchLimits {
            transactions: 9,
            ..default
        },
        BatchLimits {
            bytes: 20_000,
            ..default
        },
    ]
}

/// Checks that both readers return the same blocks and the same error, and returns them.
fn assert_same(db: &ZakuraDb, heights: Range<Height>) -> Scan {
    let expected = one_by_one(db, heights.clone());
    for limits in all_limits() {
        assert!(
            in_batches(db, heights.clone(), limits, |_| ()) == expected,
            "{heights:?} with {limits:?} is different, the error should be {:?}",
            expected.1
        );
    }
    expected
}

/// Checks that both readers stop at `height`, after every block before it, and returns the error.
fn assert_stops_at(db: &ZakuraDb, height: Height) -> String {
    let (blocks, error) = assert_same(db, Height(1)..tip_end());
    assert!(blocks
        .iter()
        .map(|(height, _)| *height)
        .eq((1..height.0).map(Height)));
    error.expect("the damaged block is an error")
}

/// Returns the height after the last block of the chain.
fn tip_end() -> Height {
    Height(u32::try_from(BLOCKS.len()).expect("the chain is short"))
}

/// Commits the chain to a new database in `dir`. Calls `before_move` when only the last block of the first
/// move is missing, so what it changes gets valid checksums in the static files.
fn archive_in(dir: &TempDir, before_move: impl FnOnce(&ZakuraDb)) -> ZakuraDb {
    let config = config_at(dir.path());
    // The format checks would find the damage when the database closes, so skip them.
    let state = FinalizedState::new_with_debug(&config, &all_pools_network(), true, false)
        .expect("opening a new database succeeds");
    let mut chain = Fixture {
        state,
        blocks: Vec::new(),
    };
    let (before, after) = BLOCKS.split_at(BLOCKS.len().min(ARCHIVE_TIP.0 as usize));
    for block in before {
        chain.commit(block.clone());
    }
    assert_eq!(chain.state.db.static_file_transactions_tip(), None);
    before_move(&chain.state.db);
    for block in after {
        chain.commit(block.clone());
    }
    drop(chain);

    let db = open_unchecked_db(&config, &all_pools_network());
    assert_eq!(db.static_file_transactions_tip(), Some(ARCHIVE_TIP));
    assert!(db.finalized_tip_height() > Some(ARCHIVE_TIP));
    db
}

/// Deletes the transaction at `location`, which is not in a static file yet.
fn delete_row(db: &ZakuraDb, location: TransactionLocation) {
    let tx_by_loc = db
        .db()
        .cf_handle("tx_by_loc")
        .expect("the column family exists");
    let mut batch = DiskWriteBatch::new();
    batch.zs_delete(&tx_by_loc, location);
    db.write_batch(batch).expect("the row is deleted");
}

fn temp_dir() -> TempDir {
    TempDir::new().expect("a temporary directory can be created")
}

/// Returns the static file of `db` with this extension. The transactions are in the one without any.
fn archive_file(db: &ZakuraDb, extension: Option<&str>) -> PathBuf {
    fs::read_dir(db.path().join(STATIC_FILE_DIR))
        .expect("the directory is readable")
        .map(|entry| entry.expect("the entry is readable").path())
        .find(|path| path.extension().and_then(|found| found.to_str()) == extension)
        .expect("the static file exists")
}

/// Returns how many bytes of the transaction file the blocks up to and including `height` take.
fn archived_bytes_to(height: Height) -> usize {
    BLOCKS[1..=height.0 as usize]
        .iter()
        .flat_map(|block| &block.transactions)
        .map(|transaction| transaction.as_bytes().len())
        .sum()
}

/// Changes the byte at `index` of the transaction file. Doing it again repairs the file.
fn flip_archived_byte(db: &ZakuraDb, index: usize) {
    let data = archive_file(db, None);
    let mut bytes = fs::read(&data).expect("the file is readable");
    bytes[index] ^= 1;
    fs::write(data, bytes).expect("the file is writable");
}

/// Changes a byte of the last transaction of the block at `height`. Doing it again repairs the block.
fn flip_byte_of(db: &ZakuraDb, height: Height) {
    flip_archived_byte(db, archived_bytes_to(height) - 1);
}

/// Changes the lock time of the first transaction of the block at `height`, and so the ID of that
/// transaction. Doing it again repairs the block.
fn flip_lock_time_of(db: &ZakuraDb, height: Height) {
    // The version, its group and the branch take four bytes each before the lock time.
    flip_archived_byte(db, archived_bytes_to(Height(height.0 - 1)) + 12);
}

/// Writes `row` as the first transaction row of the block at `height` to the block index at `path`.
fn set_first_row(path: &Path, height: Height, row: u64) {
    let mut bytes = fs::read(path).expect("the file is readable");
    // The index starts with one byte, and its first block is at height 1.
    let entry = 1 + 8 * (height.0 as usize - 1);
    bytes[entry..entry + 8].copy_from_slice(&row.to_le_bytes());
    fs::write(path, bytes).expect("the file is writable");
}

fn first_row(path: &Path, height: Height) -> u64 {
    let bytes = fs::read(path).expect("the file is readable");
    let entry = 1 + 8 * (height.0 as usize - 1);
    u64::from_le_bytes(bytes[entry..entry + 8].try_into().expect("8 bytes"))
}

#[test]
fn without_a_decoder_pool_blocks_are_decoded_on_the_calling_thread() {
    let _init_guard = zakura_test::init();
    let dir = temp_dir();
    let db = archive_in(&dir, |_| ());
    let batch = db
        .static_file_batch(Height(1)..Height(4), BatchLimits::DEFAULT)
        .expect("the first three non-genesis blocks are archived");
    let caller = std::thread::current().id();
    let blocks = decode_batch(
        &db,
        &batch,
        &|block, tx| {
            assert_eq!(std::thread::current().id(), caller);
            collect_leaves(block, tx);
        },
        None,
    );

    let (expected, error) = one_by_one(&db, Height(1)..Height(4));
    assert_eq!(error, None);
    assert!(blocks
        .into_iter()
        .eq(expected.into_iter().map(|(_, leaves)| Some(leaves))));
}

/// Both readers return every block, wherever a scan starts and ends around the last block in a static file,
/// also in a process next to the node.
#[test]
fn a_replay_returns_the_blocks_of_a_chain() {
    let _init_guard = zakura_test::init();
    let dir = temp_dir();
    let primary = archive_in(&dir, |_| ());
    let (_read_state, secondary, _non_finalized) =
        crate::init_read_only(config_at(dir.path()), &all_pools_network())
            .expect("a secondary opens next to the node");
    let (tip, end) = (ARCHIVE_TIP.0, tip_end().0);

    for db in [&primary, &secondary] {
        for (start, end) in [
            (0, end),
            (1, end),
            (1, tip + 1),
            (tip - 3, tip),
            (tip - 3, tip + 1),
            (tip - 3, tip + 2),
            (tip, tip + 1),
            (tip + 1, end),
            (5, 5),
            (6, 5),
        ] {
            let (blocks, error) = assert_same(db, Height(start)..Height(end));
            assert_eq!(error, None);
            let expected = (start..end).map(|height| {
                let block = &BLOCKS[height as usize];
                let leaves = block.transactions.iter().map(|tx| leaves(tx));
                (Height(height), leaves.collect::<Vec<_>>())
            });
            assert!(blocks.into_iter().eq(expected), "{start}..{end}");
        }
    }

    // The scans above are only useful if the chain has notes in every pool on both sides.
    for blocks in [&BLOCKS[1..=tip as usize], &BLOCKS[tip as usize + 1..]] {
        let count = |notes: fn(&Leaves) -> usize| -> usize {
            let transactions = blocks.iter().flat_map(|block| &block.transactions);
            transactions.map(|tx| notes(&leaves(tx))).sum()
        };
        assert!(count(|(_, orchard, _)| orchard.len()) > 0);
        assert!(count(|(_, _, ironwood)| ironwood.len()) > 0);
    }
    let sapling = BLOCKS[1..=tip as usize]
        .iter()
        .flat_map(|block| &block.transactions)
        .map(|tx| leaves(tx).0.len());
    assert!(sapling.sum::<usize>() > 0);
}

/// A scan past the last stored block ends with the same error in both readers.
#[test]
fn a_replay_past_the_tip_is_an_error() {
    let _init_guard = zakura_test::init();
    let dir = temp_dir();
    let db = archive_in(&dir, |_| ());
    let (blocks, error) = assert_same(&db, Height(40)..Height(tip_end().0 + 5));
    assert_eq!(blocks.len(), BLOCKS.len() - 40);
    assert_eq!(error, Some(format!("MissingBlockBody({:?})", tip_end())));
}

/// Both users of the replay build the same trees as from the blocks themselves.
#[test]
fn the_trees_match_across_the_end_of_the_static_files() {
    let _init_guard = zakura_test::init();
    let last = Height(tip_end().0 - 1);
    let sapling: SaplingRecoveryTree = tree_from_blocks(&BLOCKS, last);
    let orchard: OrchardRecoveryTree = tree_from_blocks(&BLOCKS, last);
    let ironwood: IronwoodRecoveryTree = tree_from_blocks(&BLOCKS, last);
    let expected = [
        (sapling.size(), sapling.root().map(|root| root.to_bytes())),
        (orchard.size(), orchard.root().map(|root| root.to_bytes())),
        (ironwood.size(), ironwood.root().map(|root| root.to_bytes())),
    ];

    let dir = temp_dir();
    let db = archive_in(&dir, |_| ());
    let build = |pools: &[ShieldedPool]| -> Vec<_> {
        RecoveryTreeBuilder::new(db.clone(), pools, None)
            .expect("the pools are active")
            .build_to(last)
            .expect("every block is stored")
            .reports()
            .expect("the note counts match")
            .iter()
            .map(|report| (report.notes, report.root))
            .collect()
    };
    assert_eq!(build(&ShieldedPool::ALL), expected);
    for (pool, expected) in ShieldedPool::ALL.into_iter().zip(expected) {
        assert_eq!(build(&[pool]), [expected], "{pool}");
    }
    drop(db);

    let hash = BLOCKS[last.0 as usize].hash();
    let network = network_with(
        None,
        HardcodedRecoveryTrees {
            construction: RECOVERY_TREE_CONSTRUCTION,
            sapling: Some(RecoveryRoot::new(last, hash, &sapling)),
            orchard: Some(RecoveryFrontier::new(last, hash, &orchard)),
            ironwood: Some(RecoveryFrontier::new(last, hash, &ironwood)),
        },
    );
    let mut state =
        FinalizedState::new(&Config::ephemeral(), &network).expect("the database opens");
    super::recovery_tree::commit(&mut state, &BLOCKS);
    state.static_file_mover.wait();
    assert!(state.db.static_file_transactions_tip().is_some());

    fn recompute<P: RecoveryPool, const DEPTH: u8>(db: &ZakuraDb) -> (u64, Option<[u8; 32]>)
    where
        P::Leaf: Send,
    {
        let recompute = Recompute::<P, DEPTH>::new(db).expect("there is a value");
        recompute.add_blocks().expect("every block is stored");
        let stored = db
            .recomputed_recovery_tree::<P, DEPTH>()
            .expect("the tree is readable")
            .expect("the tree is stored");
        assert_eq!(stored.tip.height.0 as usize, BLOCKS.len() - 1);
        (
            stored.tree.size(),
            stored.tree.root().map(|root| root.to_bytes()),
        )
    }
    assert_eq!(
        [
            recompute::<Sapling, CLOSED_POOL_DEPTH>(&state.db),
            recompute::<Orchard, CLOSED_POOL_DEPTH>(&state.db),
            recompute::<Ironwood, IRONWOOD_DEPTH>(&state.db),
        ],
        expected
    );
}

/// A transaction with a wrong checksum stops the scan at its block.
#[test]
fn a_damaged_transaction_stops_the_replay() {
    let _init_guard = zakura_test::init();
    let dir = temp_dir();
    let primary = archive_in(&dir, |_| ());
    let (_read_state, secondary, _non_finalized) =
        crate::init_read_only(config_at(dir.path()), &all_pools_network())
            .expect("a secondary opens next to the node");
    // The error is for the first one.
    flip_byte_of(&primary, Height(DAMAGED.0 + 2));
    flip_byte_of(&primary, DAMAGED);

    for db in [&primary, &secondary] {
        let error = assert_stops_at(db, DAMAGED);
        assert!(error.starts_with("Unreadable"), "{error}");
        assert!(error.contains("checksum"), "{error}");
    }
}

/// If a block in a batch is damaged, but can be read again, the scan goes on with the rest of the batch. The
/// other blocks come from the batch and not from another read.
#[test]
fn a_block_that_fails_its_checksum_is_read_again() {
    let _init_guard = zakura_test::init();
    let dir = temp_dir();
    let db = archive_in(&dir, |_| ());
    let heights = Height(1)..Height(ARCHIVE_TIP.0 + 1);
    let expected = one_by_one(&db, heights.clone());
    let later = Height(DAMAGED.0 + 2);

    flip_byte_of(&db, DAMAGED);
    // All these blocks fit in one batch, which was read before the first call.
    let scan = in_batches(&db, heights, BatchLimits::DEFAULT, |height| {
        if height == Height(DAMAGED.0 - 1) {
            flip_byte_of(&db, DAMAGED);
            flip_byte_of(&db, later);
        }
    });

    assert!(scan == expected, "{:?}", scan.1);
    let error = assert_stops_at(&db, later);
    assert!(error.starts_with("Unreadable"), "{error}");
}

/// Damage in the index of the blocks gives the same error as without batches, and no panic.
#[test]
fn a_damaged_block_index_stops_the_replay() {
    let _init_guard = zakura_test::init();
    let dir = temp_dir();
    let db = archive_in(&dir, |_| ());
    let index = archive_file(&db, Some("blk"));
    let first = first_row(&index, DAMAGED);
    let before = first_row(&index, Height(DAMAGED.0 - 1));
    let after = first_row(&index, Height(DAMAGED.0 + 1));
    let rows = first_row(&index, Height(ARCHIVE_TIP.0 + 1));

    // The entry is also the end of the block before.
    for row in [
        0,
        before,
        first - 1,
        first + 1,
        after,
        rows,
        rows + 1,
        u64::MAX,
    ] {
        set_first_row(&index, DAMAGED, row);
        let error = assert_stops_at(&db, Height(DAMAGED.0 - 1));
        assert!(error.starts_with("Unreadable"), "row {row}: {error}");
    }
    set_first_row(&index, DAMAGED, first);
    assert_eq!(assert_same(&db, Height(1)..tip_end()).1, None);
}

/// Damage in the positions of the transactions gives the same error as without batches, and no panic.
#[test]
fn damaged_transaction_positions_stop_the_replay() {
    let _init_guard = zakura_test::init();
    let dir = temp_dir();
    let db = archive_in(&dir, |_| ());
    let index = archive_file(&db, Some("blk"));
    let positions = archive_file(&db, Some("off"));
    let original = fs::read(&positions).expect("the file is readable");
    // The second transaction of the block, so only this block is damaged.
    let row = usize::try_from(first_row(&index, DAMAGED) + 1).expect("the test has few rows");
    let entry = 1 + 8 * row;
    let position = u64::from_le_bytes(original[entry..entry + 8].try_into().expect("8 bytes"));

    for damaged in [0, position - 1, position + 1, u64::MAX] {
        let mut bytes = original.clone();
        bytes[entry..entry + 8].copy_from_slice(&damaged.to_le_bytes());
        fs::write(&positions, bytes).expect("the file is writable");
        let error = assert_stops_at(&db, DAMAGED);
        assert!(error.starts_with("Unreadable"), "{damaged}: {error}");
    }
}

/// Transactions that can't be decoded, or are missing, but have valid checksums.
#[test]
fn wrong_blocks_with_valid_checksums_stop_the_replay() {
    let _init_guard = zakura_test::init();
    let transactions = &BLOCKS[DAMAGED.0 as usize].transactions;
    let last = transactions.len() - 1;
    let encoded = transactions[last].as_bytes();
    let last = TransactionLocation::from_usize(DAMAGED, last);
    let first = TransactionLocation::from_usize(DAMAGED, 0);

    let mut wrong_version_group = encoded.clone();
    wrong_version_group[4] ^= 1;
    for damaged in [
        vec![0xff; 8],
        encoded[..encoded.len() - 1].to_vec(),
        encoded[..100].to_vec(),
        wrong_version_group,
        [encoded.as_slice(), &[0]].concat(),
    ] {
        let dir = temp_dir();
        let db = archive_in(&dir, |db| {
            plant_tx_by_loc_row(db, last, RawBytes::new_raw_bytes(damaged));
        });
        let error = assert_stops_at(&db, DAMAGED);
        assert!(error.starts_with("Undecodable"), "{error}");
    }

    for missing in [first, last] {
        let dir = temp_dir();
        let db = archive_in(&dir, |db| delete_row(db, missing));
        let error = assert_stops_at(&db, DAMAGED);
        assert_eq!(error, format!("MissingBlockBody({DAMAGED:?})"));
    }
}

/// The error of a block with missing transactions depends on whether the next block can be read.
#[test]
fn a_short_block_before_a_damaged_one_stops_the_replay() {
    let _init_guard = zakura_test::init();
    let last = BLOCKS[DAMAGED.0 as usize].transactions.len() - 1;
    let dir = temp_dir();
    let db = archive_in(&dir, |db| {
        delete_row(db, TransactionLocation::from_usize(DAMAGED, last));
    });
    let index = archive_file(&db, Some("blk"));
    let later = Height(DAMAGED.0 + 2);
    // This damages the block after the short one, and the one after that.
    set_first_row(&index, later, first_row(&index, later) + 1);

    let error = assert_stops_at(&db, DAMAGED);
    assert!(error.starts_with("Unreadable"), "{error}");
}

/// A static file can still have blocks that the node has pruned. Neither reader returns them.
#[test]
fn a_pruned_block_stops_the_replay() {
    let _init_guard = zakura_test::init();
    let dir = temp_dir();
    let db = archive_in(&dir, |_| ());
    let mut batch = DiskWriteBatch::new();
    batch.prepare_prune_batch(&db, Height(1), DAMAGED);
    db.write_batch(batch).expect("the batch is written");
    assert_eq!(db.lowest_retained_height(), Some(DAMAGED));

    let last_pruned = Height(DAMAGED.0 - 1);
    let (blocks, error) = assert_same(&db, last_pruned..tip_end());
    assert!(blocks.is_empty());
    assert_eq!(error, Some(format!("MissingBlockBody({last_pruned:?})")));
    assert_eq!(assert_same(&db, DAMAGED..tip_end()).1, None);
}

/// After an error, the caller gets no other block, and the call returns although the other thread still had
/// blocks to read.
#[test]
fn an_error_from_the_caller_ends_the_replay() {
    let _init_guard = zakura_test::init();
    let dir = temp_dir();
    let db = archive_in(&dir, |_| ());

    for limits in all_limits() {
        let mut calls = 0;
        let result =
            replay_blocks_in_batches(&db, Height(1)..tip_end(), limits, collect_leaves, |_, _| {
                calls += 1;
                Err(RecoveryTreeBlockError::MissingHash(Height(1)))
            });
        assert!(matches!(
            result,
            Err(RecoveryTreeBlockError::MissingHash(Height(1)))
        ));
        assert_eq!(calls, 1);
    }

    let result = replay_blocks(&db, Height(1)..tip_end(), collect_leaves, |_, _| Ok(()));
    assert!(result.is_ok());
}

#[test]
fn a_valid_transaction_from_another_block_fails_the_header_check() {
    let _init_guard = zakura_test::init();
    let dir = temp_dir();
    let db = archive_in(&dir, |db| {
        let other = BLOCKS[DAMAGED.0 as usize - 1].transactions[0].as_bytes();
        plant_tx_by_loc_row(
            db,
            TransactionLocation::from_usize(DAMAGED, 0),
            RawBytes::new_raw_bytes(other),
        );
    });
    let mut seen = Vec::new();
    let result = super::super::recovery_tree_replay::archive::replay_in_windows(
        &db,
        Height(3)..ARCHIVE_TIP,
        SHORT_WINDOW,
        &mut |height, _| {
            seen.push(height.0);
            Ok(())
        },
    );
    assert!(
        matches!(
            result,
            Err(RecoveryTreeBlockError::Undecodable {
                height: DAMAGED,
                ..
            })
        ),
        "{result:?}"
    );
    assert_eq!(seen, (3..DAMAGED.0).collect::<Vec<_>>());
}

#[test]
fn header_windows_of_any_size_return_the_same_notes() {
    let _init_guard = zakura_test::init();
    let dir = temp_dir();
    let db = archive_in(&dir, |_| ());
    // The range starts at genesis, which is never in a static file, and goes on after the static
    // files, into the blocks that the database still has.
    let heights = Height(0)..tip_end();
    let expected: Vec<(Height, RecoveryLeaves)> = stored_blocks(&db, heights.clone())
        .map(|block| {
            let (height, transactions) = block.expect("the chain is whole");
            (height, transactions.iter().collect())
        })
        .collect();
    assert!(expected
        .iter()
        .any(|(_, leaves)| !leaves.ironwood.is_empty()));

    for window in [1, 2, 7, 8, 4096] {
        let mut actual = Vec::new();
        super::super::recovery_tree_replay::archive::replay_in_windows(
            &db,
            heights.clone(),
            NonZeroU32::new(window).unwrap(),
            &mut |height, leaves| {
                actual.push((height, leaves));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(actual, expected, "header windows of {window} blocks");
    }
}

/// Returns the notes of each block in `heights`, read in batches with short header windows.
fn notes_in_batches(
    db: &ZakuraDb,
    heights: Range<Height>,
) -> Result<Vec<(Height, RecoveryLeaves)>, RecoveryTreeBlockError> {
    let mut notes = Vec::new();
    super::super::recovery_tree_replay::archive::replay_in_windows(
        db,
        heights,
        SHORT_WINDOW,
        &mut |height, leaves| {
            notes.push((height, leaves));
            Ok(())
        },
    )?;
    Ok(notes)
}

/// The batches check a block against its header. The complete rows check their checksums first,
/// and report damage as an unreadable block. So the error tells which of them read the block.
#[test]
fn a_scan_from_genesis_reads_archived_blocks_in_batches() {
    let _init_guard = zakura_test::init();
    let dir = temp_dir();
    let db = archive_in(&dir, |_| ());
    flip_lock_time_of(&db, DAMAGED);

    for start in [Height(0), Height(1)] {
        let result = notes_in_batches(&db, start..ARCHIVE_TIP);
        assert!(
            matches!(
                result,
                Err(RecoveryTreeBlockError::Undecodable {
                    height: DAMAGED,
                    ..
                })
            ),
            "from {start:?}: {result:?}"
        );
    }
}

/// The database keeps the planned file open, so the complete rows still come from it.
#[cfg(unix)]
#[test]
fn a_file_that_takes_the_place_of_the_archive_is_not_read() {
    let _init_guard = zakura_test::init();
    let dir = temp_dir();
    let db = archive_in(&dir, |_| ());
    let heights = Height(1)..ARCHIVE_TIP;
    let expected = notes_in_batches(&db, heights.clone()).unwrap();

    // A copy takes the path of the transaction file, and then one of its blocks changes.
    let data = archive_file(&db, None);
    let copy = data.with_extension("copy");
    fs::copy(&data, &copy).unwrap();
    fs::rename(&copy, &data).unwrap();
    flip_lock_time_of(&db, DAMAGED);

    assert_eq!(notes_in_batches(&db, heights).unwrap(), expected);
}

#[test]
fn the_combined_build_checks_the_last_header_against_the_finalized_hash() {
    let _init_guard = zakura_test::init();
    let dir = temp_dir();
    let db = archive_in(&dir, |_| ());
    let cf = db.db().cf_handle("block_header_by_height").unwrap();
    let mut header = *BLOCKS[ARCHIVE_TIP.0 as usize].header;
    header.merkle_root.0[0] ^= 1;
    let mut batch = DiskWriteBatch::new();
    batch.zs_insert(&cf, ARCHIVE_TIP, header);
    db.write_batch(batch).unwrap();
    let result = RecoveryTreeBuilder::new(db.clone(), &ShieldedPool::ALL, None)
        .unwrap()
        .build_to(ARCHIVE_TIP);
    assert!(matches!(
        result,
        Err(
            super::super::recovery_tree_build::RecoveryTreeBuildError::Block(
                RecoveryTreeBlockError::UnreadableHash {
                    height: ARCHIVE_TIP,
                    ..
                }
            )
        )
    ));
}

#[test]
fn a_saved_path_survives_resuming_inside_the_archive() {
    let _init_guard = zakura_test::init();
    let dir = temp_dir();
    let db = archive_in(&dir, |_| ());
    let last = Height(tip_end().0 - 1);
    let start = |pools: &[ShieldedPool]| {
        let mut builder = RecoveryTreeBuilder::new(db.clone(), pools, None).unwrap();
        builder.follow_note(ShieldedPool::Ironwood, 1).unwrap();
        builder
    };
    let reference = start(&[ShieldedPool::Ironwood]).build_to(last).unwrap();
    let saved = start(&ShieldedPool::ALL)
        .build_to(Height(23))
        .unwrap()
        .snapshot()
        .unwrap()
        .unwrap();
    let resumed = RecoveryTreeBuilder::resume(db.clone(), &saved, None)
        .unwrap()
        .build_to(last)
        .unwrap();
    assert!(reference.path().is_some());
    assert_eq!(resumed.path(), reference.path());
}

#[test]
fn recovery_headers_include_the_maximum_disk_height() {
    let _init_guard = zakura_test::init();
    let dir = temp_dir();
    let db = archive_in(&dir, |_| ());
    let cf = db.db().cf_handle("block_header_by_height").unwrap();
    let hashes = db.db().cf_handle("hash_by_height").unwrap();
    let last = super::super::MAX_ON_DISK_HEIGHT;
    let block = zakura_chain::block::genesis::bundled_genesis_block(
        &zakura_chain::parameters::Network::Mainnet,
    )
    .unwrap();
    assert_eq!(
        block.header.as_bytes().len(),
        zakura_chain::block::MAX_SERIALIZED_HEADER_BYTES
    );
    let mut batch = DiskWriteBatch::new();
    batch.zs_insert(
        &hashes,
        last.previous().unwrap(),
        block.header.previous_block_hash,
    );
    batch.zs_insert(&hashes, last, block.hash());
    batch.zs_insert(&cf, last, *block.header);
    db.write_batch(batch).unwrap();
    let roots = db
        .recovery_transaction_roots(last..Height(last.0 + 1))
        .unwrap();
    assert_eq!(roots, [block.header.merkle_root]);
}

#[test]
fn malformed_header_keys_stop_replay_without_panicking() {
    let _init_guard = zakura_test::init();
    let dir = temp_dir();
    let db = archive_in(&dir, |_| ());
    let cf = db.db().cf_handle("block_header_by_height").unwrap();
    // This key sorts between two consecutive heights but cannot be a height.
    let mut key = DAMAGED.as_bytes().to_vec();
    key.extend([0, 0]);
    let mut batch = DiskWriteBatch::new();
    batch.zs_insert(&cf, RawBytes::new_raw_bytes(key), *BLOCKS[1].header);
    db.write_batch(batch).unwrap();
    let result = super::super::recovery_tree_replay::archive::replay_in_windows(
        &db,
        DAMAGED..Height(DAMAGED.0 + 2),
        SHORT_WINDOW,
        &mut |_, _| panic!("invalid window released leaves"),
    );
    assert!(matches!(
        result,
        Err(RecoveryTreeBlockError::UnreadableHash { .. })
    ));
}

#[test]
fn a_damaged_index_stops_both_readers_at_the_first_unreadable_block() {
    let _init_guard = zakura_test::init();
    let dir = temp_dir();
    let db = archive_in(&dir, |_| ());
    let index = archive_file(&db, Some("blk"));
    set_first_row(&index, DAMAGED, u64::MAX);
    let mut applied = Vec::new();
    let result = super::super::recovery_tree_replay::archive::replay_in_windows(
        &db,
        Height(3)..ARCHIVE_TIP,
        SHORT_WINDOW,
        &mut |height, _| {
            applied.push(height.0);
            Ok(())
        },
    );
    assert!(result.is_err());
    // The damaged start is also the end of the previous block. The full
    // reader must apply the good prefix of the failed batch exactly once.
    assert_eq!(applied, (3..DAMAGED.0 - 1).collect::<Vec<_>>());
}

/// The selective reader reopens the file, but the complete reader keeps its
/// open handle. Rename it after the first save to force a real read failure.
fn build_with_snapshots(
    db: &ZakuraDb,
    force_fallback: bool,
) -> (
    Vec<RecoveryTreeSnapshot>,
    Result<(), RecoveryTreeBuildError>,
) {
    let file = archive_file(db, None);
    let moved = file.with_extension("away");
    let mut saved = Vec::new();
    let builder = RecoveryTreeBuilder::new(db.clone(), &ShieldedPool::ALL, None).unwrap();
    let interval = std::num::NonZeroU32::new(16).unwrap();
    let result = builder.build_with_saves(ARCHIVE_TIP, interval, |snapshot| {
        if force_fallback && saved.is_empty() {
            fs::rename(&file, &moved).unwrap();
        }
        saved.push(snapshot.clone());
        Ok(())
    });
    if force_fallback && !saved.is_empty() {
        fs::rename(&moved, &file).unwrap();
    }
    (saved, result.map(|_| ()))
}

#[test]
fn archive_fallback_saves_the_same_trees_as_selective_reads() {
    let _init_guard = zakura_test::init();
    let dir = temp_dir();
    let db = archive_in(&dir, |_| ());
    let (expected, normal) = build_with_snapshots(&db, false);
    normal.unwrap();
    let (actual, fallback) = build_with_snapshots(&db, true);
    fallback.unwrap();
    assert!(actual.len() > 1);
    assert_eq!(actual, expected);
}

#[test]
fn recovery_headers_reject_oversized_rows_before_collecting_a_window() {
    let _init_guard = zakura_test::init();
    let dir = temp_dir();
    let db = archive_in(&dir, |_| ());
    let cf = db.db().cf_handle("block_header_by_height").unwrap();
    let oversized = vec![0; zakura_chain::block::MAX_SERIALIZED_HEADER_BYTES + 1];
    let mut batch = DiskWriteBatch::new();
    batch.zs_insert(&cf, DAMAGED, RawBytes::new_raw_bytes(oversized));
    db.write_batch(batch).unwrap();
    let result = db.recovery_transaction_roots(Height(21)..Height(27));
    assert!(matches!(
        result,
        Err(RecoveryTreeBlockError::UnreadableHash {
            height: DAMAGED,
            ..
        })
    ));
}

#[test]
fn archive_fallback_checks_the_header_before_saving() {
    let _init_guard = zakura_test::init();
    let dir = temp_dir();
    let db = archive_in(&dir, |db| {
        // Preserve the note count and give the replacement a valid archive checksum.
        let other = BLOCKS[DAMAGED.0 as usize - 1].transactions[1].as_bytes();
        plant_tx_by_loc_row(
            db,
            TransactionLocation::from_usize(DAMAGED, 1),
            RawBytes::new_raw_bytes(other),
        );
    });
    let (saved, result) = build_with_snapshots(&db, true);
    assert_eq!(saved.len(), 1);
    assert_eq!(saved[0].height, Height(18));
    assert!(matches!(
        result,
        Err(RecoveryTreeBuildError::Block(
            RecoveryTreeBlockError::Undecodable {
                height: DAMAGED,
                ..
            }
        ))
    ));
}

#[test]
fn the_first_invalid_header_stops_the_window_before_a_later_bad_row() {
    let _init_guard = zakura_test::init();
    let dir = temp_dir();
    let db = archive_in(&dir, |_| ());
    let cf = db.db().cf_handle("block_header_by_height").unwrap();
    let mut truncated = BLOCKS[DAMAGED.0 as usize].header.as_bytes().to_vec();
    truncated.pop();
    let mut trailing = BLOCKS[DAMAGED.0 as usize].header.as_bytes().to_vec();
    trailing.push(0);
    let mut unlinked = *BLOCKS[DAMAGED.0 as usize].header;
    unlinked.previous_block_hash = BLOCKS[1].hash();
    for bytes in [truncated, trailing, unlinked.as_bytes().to_vec()] {
        let mut batch = DiskWriteBatch::new();
        batch.zs_insert(&cf, DAMAGED, RawBytes::new_raw_bytes(bytes));
        let oversized = vec![0; zakura_chain::block::MAX_SERIALIZED_HEADER_BYTES + 1];
        batch.zs_insert(
            &cf,
            Height(DAMAGED.0 + 1),
            RawBytes::new_raw_bytes(oversized),
        );
        db.write_batch(batch).unwrap();
        let result = super::super::recovery_tree_replay::archive::replay_in_windows(
            &db,
            Height(21)..Height(27),
            SHORT_WINDOW,
            &mut |_, _| panic!("invalid window released leaves"),
        );
        assert!(
            matches!(
                result,
                Err(RecoveryTreeBlockError::UnreadableHash {
                    height: DAMAGED,
                    ..
                })
            ),
            "{result:?}"
        );
    }
}

/// The primary can archive a block after the read-only builder took its database snapshot.
#[test]
fn a_lagging_builder_checks_blocks_discovered_on_retry() {
    use super::super::zakura_db::static_file::StaticFileMover;

    let _init_guard = zakura_test::init();
    for replace in [false, true] {
        let dir = temp_dir();
        let config = config_at(dir.path());
        let network = all_pools_network();
        let mut state = FinalizedState::new_with_debug(&config, &network, true, false).unwrap();
        // Keep the old transaction table so we can make its reads fail after the move.
        state.static_file_mover = Arc::new(StaticFileMover::with_file_delete_delay(
            std::time::Duration::from_secs(3600),
        ));
        let mut chain = Fixture {
            state,
            blocks: Vec::new(),
        };
        let (before, after) = BLOCKS.split_at(ARCHIVE_TIP.0 as usize);
        for block in before {
            chain.commit(block.clone());
        }
        let target = chain.tip();
        let builder =
            |db: &ZakuraDb| RecoveryTreeBuilder::new(db.clone(), &ShieldedPool::ALL, None).unwrap();
        let expected = builder(&chain.state.db)
            .build_to(target)
            .unwrap()
            .snapshot()
            .unwrap()
            .unwrap();
        chain
            .state
            .db
            .compact_raw_transaction_range(Height(0), ARCHIVE_TIP);
        let files = chain.state.db.live_sst_paths_for_test("tx_by_loc");
        assert!(!files.is_empty());
        let (_state, secondary, _nonfinal) = crate::init_read_only(config, &network).unwrap();
        if replace {
            plant_tx_by_loc_row(
                &chain.state.db,
                TransactionLocation::from_usize(DAMAGED, 1),
                RawBytes::new_raw_bytes(BLOCKS[DAMAGED.0 as usize - 1].transactions[1].as_bytes()),
            );
        }
        for block in after {
            chain.commit(block.clone());
        }
        assert_eq!(secondary.static_file_transactions_tip(), None);
        assert_eq!(
            chain.state.db.static_file_transactions_tip(),
            Some(ARCHIVE_TIP)
        );
        for path in files {
            let mut bytes = fs::read(&path).unwrap();
            let n = bytes.len() / 2;
            for byte in &mut bytes[..n] {
                *byte ^= 0xff;
            }
            fs::write(path, bytes).unwrap();
        }
        let cf = secondary.db().cf_handle("tx_by_loc").unwrap();
        let start = TransactionLocation::min_for_height(Height(3));
        assert!(secondary
            .db()
            .zs_try_get::<_, _, RawBytes>(&cf, &start)
            .is_err());

        let mut saved = None;
        let result = builder(&secondary).build_with_saves::<RecoveryTreeBuildError>(
            target,
            std::num::NonZeroU32::new(100).unwrap(),
            |snapshot| {
                saved = Some(snapshot.clone());
                Ok(())
            },
        );
        if replace {
            assert!(saved.is_none());
            assert!(matches!(
                result,
                Err(RecoveryTreeBuildError::Block(
                    RecoveryTreeBlockError::Undecodable {
                        height: DAMAGED,
                        ..
                    }
                ))
            ));
        } else {
            result.unwrap();
            assert_eq!(saved, Some(expected));
        }
    }
}

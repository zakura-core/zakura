//! Tests for computing the recovery trees again to check the hardcoded values.

use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use tempfile::TempDir;
use tokio::sync::watch;
use tracing::Level;

use zakura_chain::{
    block::{Block, Hash, Height},
    parameters::{HardcodedRecoveryTrees, Network, RecoveryRoot},
    recovery_tree::{
        Ironwood, Orchard, RecoveryPool, RecoveryTree, Sapling, SaplingRecoveryTree,
        CLOSED_POOL_DEPTH, IRONWOOD_DEPTH,
    },
    shielded_pool::ShieldedPool,
};
use zakura_node_services::sync_lifecycle::{
    HeaderRuntimeDetachedReason, HeaderRuntimeStatus, LifecycleEpoch,
};

use super::{
    recovery_tree::{
        assert_no_tree_is_used, assert_stopped, assert_trees, commit, create_db_without_the_trees,
        damage, delete_body, frontiers, logged, logged_errors, long_chain, network, open,
        open_read_only, replace_row, roll_back, stored_rows, with_recovery_trees, wrong_frontiers,
        IRONWOOD_FRONTIER, ORCHARD_FRONTIER, STORED_POOLS,
    },
    recovery_tree_build::{
        chain_past_recovery_activation, damage_files_of, index, network_with, tree_from_blocks,
        write_files_of, RECOVERY_ACTIVATION,
    },
    rollback::config_at,
};
use crate::{
    config::{PruningConfig, StorageMode},
    service::{
        finalized_state::{
            disk_db::WriteDisk,
            disk_format::shielded::{RecoveryTreeTip, RecoveryTreeWithTip},
            recovery_tree_recompute::{Recompute, RecomputeThreads, BLOCKS_PER_WRITE},
            rollback_finalized_state,
            vct_fast_sync_fixture::VctFastSyncedChain,
            zakura_db::recovery_tree::{
                hardcoded::HardcodedRecoveryTreeError, LATEST_RECOVERY_TREE,
            },
            DiskWriteBatch, FinalizedState, RawBytes, RecoveryTreeBlockError,
            RollbackFinalizedStateError, RollbackFinalizedStateOptions, StoredRecoveryTree,
            ZakuraDb,
        },
        non_finalized_state::NonFinalizedState,
        write::{BlockWriteSender, BlockWriteTaskExit, HeaderChainObservers},
        ChainTipSender,
    },
    BoxError, Config, TransactionLocation,
};

/// The last block of the hardcoded Sapling tree. The state doesn't check the freeze.
const LAST_SAPLING: Height = Height(16);

/// How long a test waits for another thread before it fails instead of hanging.
const TIMEOUT: Duration = Duration::from_secs(60);

fn wait_until(is_done: impl Fn() -> bool) {
    let deadline = Instant::now() + TIMEOUT;
    while !is_done() {
        assert!(Instant::now() < deadline, "another thread takes too long");
        thread::sleep(Duration::from_millis(1));
    }
}

/// Runs `work` on another thread, and returns its result.
fn run_with_timeout<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    let (sender, result) = mpsc::channel();
    // The test does not wait for the result any more if it has already failed.
    thread::spawn(move || sender.send(work()).ok());
    result.recv_timeout(TIMEOUT).expect("the work ends in time")
}

pub(super) fn with_recompute(config: Config) -> Config {
    Config {
        recompute_recovery_trees: true,
        ..config
    }
}

/// Waits until every tree was computed again.
pub(super) fn wait(state: &FinalizedState) {
    wait_until(|| {
        let threads = state.recovery_tree_recompute.threads();
        threads.iter().all(JoinHandle::is_finished)
    });
}

/// Adds the root of the Sapling `tree` at the end of the block at `height` to `trees`.
fn with_sapling(
    trees: HardcodedRecoveryTrees,
    blocks: &[Arc<Block>],
    height: Height,
    tree: &SaplingRecoveryTree,
) -> HardcodedRecoveryTrees {
    let hash = blocks[index(height)].hash();
    HardcodedRecoveryTrees {
        sapling: Some(RecoveryRoot::new(height, hash, tree)),
        ..trees
    }
}

pub(super) fn right_values(blocks: &[Arc<Block>]) -> HardcodedRecoveryTrees {
    let trees = frontiers(blocks, ORCHARD_FRONTIER, IRONWOOD_FRONTIER);
    let sapling = tree_from_blocks(blocks, LAST_SAPLING);
    with_sapling(trees, blocks, LAST_SAPLING, &sapling)
}

/// Returns values with as many notes as the right ones, but other roots.
pub(super) fn wrong_values(blocks: &[Arc<Block>]) -> HardcodedRecoveryTrees {
    let mut sapling = SaplingRecoveryTree::default();
    for block in blocks[..=index(LAST_SAPLING)].iter().rev() {
        sapling.append_block(block).expect("the notes fit");
    }
    with_sapling(wrong_frontiers(blocks), blocks, LAST_SAPLING, &sapling)
}

/// Returns the root of each recomputed tree, as far as it is.
fn recomputed(db: &ZakuraDb) -> [Option<RecoveryRoot>; 3] {
    fn root<P: RecoveryPool, const DEPTH: u8>(db: &ZakuraDb) -> Option<RecoveryRoot> {
        let RecoveryTreeWithTip { tip, tree } = db
            .recomputed_recovery_tree::<P, DEPTH>()
            .expect("the database is readable")?;
        Some(RecoveryRoot::new(tip.height, tip.hash, &tree))
    }
    [
        root::<Sapling, CLOSED_POOL_DEPTH>(db),
        root::<Orchard, CLOSED_POOL_DEPTH>(db),
        root::<Ironwood, IRONWOOD_DEPTH>(db),
    ]
}

fn recomputed_heights(db: &ZakuraDb) -> [Option<Height>; 3] {
    recomputed(db).map(|root| root.map(|root| root.height))
}

fn roots(values: &HardcodedRecoveryTrees) -> [Option<RecoveryRoot>; 3] {
    ShieldedPool::ALL.map(|pool| values.root(pool).copied())
}

/// Computes each tree on this thread, and compares it with the hardcoded value.
fn compare_all(db: &ZakuraDb) -> [Result<bool, BoxError>; 3] {
    fn compare<P: RecoveryPool, const DEPTH: u8>(db: &ZakuraDb) -> Result<bool, BoxError>
    where
        P::Leaf: Send,
    {
        Recompute::<P, DEPTH>::new(db)
            .expect("the pool has a value")
            .compare(&AtomicBool::new(false))
    }
    [
        compare::<Sapling, CLOSED_POOL_DEPTH>(db),
        compare::<Orchard, CLOSED_POOL_DEPTH>(db),
        compare::<Ironwood, IRONWOOD_DEPTH>(db),
    ]
}

fn assert_all_match(db: &ZakuraDb) {
    for result in compare_all(db) {
        assert!(matches!(result, Ok(true)), "{result:?}");
    }
}

fn assert_all_differ(db: &ZakuraDb) {
    for result in compare_all(db) {
        let error = result.expect_err("the value is wrong");
        let is_expected = matches!(
            error.downcast_ref(),
            Some(HardcodedRecoveryTreeError::Recomputed { .. })
        );
        assert!(is_expected, "{error}");
    }
}

/// Does the work of each thread on this one. It must not have to wait, unless it is `stopping`.
fn run_all(db: &ZakuraDb, stopping: bool) {
    fn run<P: RecoveryPool, const DEPTH: u8>(db: &ZakuraDb, stopping: bool)
    where
        P::Leaf: Send,
    {
        Recompute::<P, DEPTH>::new(db)
            .expect("the pool has a value")
            .run(&AtomicBool::new(stopping));
    }
    run::<Sapling, CLOSED_POOL_DEPTH>(db, stopping);
    run::<Orchard, CLOSED_POOL_DEPTH>(db, stopping);
    run::<Ironwood, IRONWOOD_DEPTH>(db, stopping);
}

/// A full recompute finds the hardcoded values. It only runs with its own option, and needs no other.
#[test]
fn a_recompute_matches_the_right_values() {
    let _init_guard = zakura_test::init();
    let blocks = chain_past_recovery_activation().blocks;
    let tip = Height(u32::try_from(blocks.len() - 1).expect("a test height fits"));
    let last = blocks.len() - 1;
    let values = right_values(&blocks);
    let network = network(&values);
    let dir = TempDir::new().expect("a temporary directory is created");
    let off = config_at(dir.path());

    commit(&mut open(&off, &network), &blocks[..last]);
    let state = open(&with_recovery_trees(off.clone()), &network);
    wait(&state);
    assert_eq!(recomputed(&state.db), [None; 3], "the option is off");
    drop(state);

    let state = open(&with_recompute(off.clone()), &network);
    wait(&state);
    assert_eq!(recomputed(&state.db), roots(&values));
    assert_eq!(stored_rows(&state.db), [0, 0, 3]);
    drop(state);

    // The trees that the node uses go on next to the recomputed ones.
    let mut state = open(&with_recovery_trees(off), &network);
    commit(&mut state, &blocks[last..]);
    assert_eq!(recomputed(&state.db), roots(&values));
    let last_orchard = Height(RECOVERY_ACTIVATION.0 - 1);
    assert_eq!(
        Orchard::tree(&state.db, last_orchard),
        Some(tree_from_blocks(&blocks, last_orchard))
    );
    assert_eq!(
        Ironwood::tree(&state.db, tip),
        Some(tree_from_blocks(&blocks, tip))
    );
}

/// Without a hardcoded value there is nothing to compare.
#[test]
fn a_recompute_needs_a_value() {
    let _init_guard = zakura_test::init();
    let blocks = chain_past_recovery_activation().blocks;
    let tip = Height(u32::try_from(blocks.len() - 1).expect("a test height fits"));
    let config = with_recompute(with_recovery_trees(Config::ephemeral()));
    let mut state = open(&config, &network(&HardcodedRecoveryTrees::NONE));
    commit(&mut state, &blocks);

    wait(&state);

    assert_eq!(recomputed(&state.db), [None; 3]);
    assert_trees(&state.db, &blocks, tip);
}

/// A recompute waits until the node has the block of the value, and says so. Then it continues with the
/// blocks that it had before a restart.
#[test]
fn a_recompute_continues_after_a_restart() {
    let _init_guard = zakura_test::init();
    let blocks = chain_past_recovery_activation().blocks;
    let values = right_values(&blocks);
    let tip = Height(12);
    let next = index(tip) + 1;
    let dir = TempDir::new().expect("a temporary directory is created");
    let config = with_recompute(config_at(dir.path()));

    // An earlier release has values for the tip, so every tree is computed that far.
    let earlier = with_sapling(
        frontiers(&blocks, tip, tip),
        &blocks,
        tip,
        &tree_from_blocks(&blocks, tip),
    );
    let mut state = open(&config, &network(&earlier));
    commit(&mut state, &blocks[..next]);
    wait(&state);
    assert_eq!(recomputed(&state.db), roots(&earlier));
    // A recompute from the start would need these blocks.
    let tx_by_loc = state
        .db
        .db()
        .cf_handle("tx_by_loc")
        .expect("the column family exists");
    let mut batch = DiskWriteBatch::new();
    batch.zs_delete_range(
        &tx_by_loc,
        TransactionLocation::min_for_height(Height(1)),
        TransactionLocation::min_for_height(Height(tip.0 + 1)),
    );
    state
        .db
        .write_batch(batch)
        .expect("deleting the blocks succeeds");
    drop(state);

    let network = network(&values);
    let state = open(&config, &network);
    let ((), messages) = logged(Level::INFO, || run_all(&state.db, true));
    assert_eq!(messages.len(), 3, "one for each pool: {messages:?}");
    assert!(
        messages.iter().all(|message| message.contains("waits")),
        "{messages:?}"
    );
    // A shutdown ends the threads, which wait for more blocks.
    run_with_timeout(move || drop(state));

    // This time the node commits the rest meanwhile.
    let mut state = open(&config, &network);
    commit(&mut state, &blocks[next..]);
    wait(&state);
    assert_eq!(recomputed(&state.db), roots(&values));
}

/// A thread only stops between two writes, so each one adds a limited number of blocks.
#[test]
fn a_write_adds_a_limited_number_of_blocks() {
    let _init_guard = zakura_test::init();
    let (chain, network) = long_chain();
    // Ironwood activates at height 11, so the tree needs two writes.
    let first = Height(11 + BLOCKS_PER_WRITE);
    let last = Height(first.0 + 5);
    let values = frontiers(&chain.blocks, Height(20), last);
    let network = network_with(network.recovery_activation_height(), values);
    let mut state = open(&Config::ephemeral(), &network);
    commit(&mut state, &chain.blocks);
    let recompute = Recompute::<Ironwood, IRONWOOD_DEPTH>::new(&state.db).expect("it has a value");

    for next in [first, Height(last.0 + 1)] {
        assert_eq!(recompute.add_blocks().expect("the blocks are stored"), next);
        let [_, _, ironwood] = recomputed_heights(&state.db);
        assert_eq!(ironwood, next.previous().ok());
    }
}

/// The only sign of a wrong Sapling value is the error in the log. It has both roots.
#[test]
fn a_recompute_logs_a_difference() {
    let _init_guard = zakura_test::init();
    let blocks = chain_past_recovery_activation().blocks;
    let dir = TempDir::new().expect("a temporary directory is created");
    let config = config_at(dir.path());
    let (right, wrong) = (right_values(&blocks), wrong_values(&blocks));
    let mut state = open(&config, &network(&right));
    commit(&mut state, &blocks);

    let ((), errors) = logged_errors(|| run_all(&state.db, false));
    assert_eq!(errors, Vec::<String>::new());
    drop(state);

    let state = open(&config, &network(&wrong));
    let ((), errors) = logged_errors(|| run_all(&state.db, false));
    assert_eq!(errors.len(), 3, "one for each pool: {errors:?}");
    for (pool, error) in ShieldedPool::ALL.into_iter().zip(&errors) {
        for values in [&right, &wrong] {
            let root = values.root(pool).and_then(|value| value.root);
            let root = hex::encode(root.expect("the tree has notes"));
            assert!(error.contains(&root), "{error}");
        }
    }
}

/// A thread that must stop does not start another write, and reports no match.
#[test]
fn a_recompute_that_must_stop_writes_nothing() {
    let _init_guard = zakura_test::init();
    let blocks = chain_past_recovery_activation().blocks;
    let mut state = open(&Config::ephemeral(), &network(&right_values(&blocks)));
    commit(&mut state, &blocks);

    let recompute = Recompute::<Ironwood, IRONWOOD_DEPTH>::new(&state.db).expect("it has a value");
    let result = recompute.compare(&AtomicBool::new(true));

    assert!(matches!(result, Ok(false)), "{result:?}");
    assert_eq!(recomputed(&state.db), [None; 3]);
}

/// A value that no chain can have is refused before the node has its block.
#[test]
fn a_recompute_does_not_wait_with_an_impossible_value() {
    let _init_guard = zakura_test::init();
    let blocks = chain_past_recovery_activation().blocks;
    // The Orchard value is for the block that activates recovery, which is not in the tree any more.
    let mut wrong = frontiers(&blocks, RECOVERY_ACTIVATION, IRONWOOD_FRONTIER);
    let ironwood = wrong.ironwood.as_mut().expect("there is a frontier");
    ironwood.hashes.to_mut()[0][0] ^= 1;
    let mut state = open(&Config::ephemeral(), &network(&wrong));
    commit(&mut state, &blocks[..index(Height(12))]);

    // A thread that waits for a block would stop without an error.
    let stopping = AtomicBool::new(true);
    let orchard = Recompute::<Orchard, CLOSED_POOL_DEPTH>::new(&state.db).expect("it has a value");
    let error = orchard.compare(&stopping).expect_err("the height is wrong");
    let is_expected = matches!(
        error.downcast_ref(),
        Some(HardcodedRecoveryTreeError::OutsideTree { .. })
    );
    assert!(is_expected, "{error}");
    let ironwood = Recompute::<Ironwood, IRONWOOD_DEPTH>::new(&state.db).expect("it has a value");
    let error = ironwood.compare(&stopping).expect_err("a hash is wrong");
    let is_expected = matches!(
        error.downcast_ref(),
        Some(HardcodedRecoveryTreeError::Malformed { .. })
    );
    assert!(is_expected, "{error}");
}

/// The hashes of a frontier can be wrong although its root is right. The block writer refuses it then, so
/// the recompute must not report a match.
#[test]
fn a_recompute_checks_the_hashes_of_a_frontier() {
    let _init_guard = zakura_test::init();
    let blocks = chain_past_recovery_activation().blocks;
    let mut wrong = right_values(&blocks);
    for frontier in [&mut wrong.orchard, &mut wrong.ironwood] {
        let frontier = frontier.as_mut().expect("there is a frontier");
        frontier.hashes.to_mut()[0][0] ^= 1;
    }
    let mut state = open(&Config::ephemeral(), &network(&wrong));
    commit(&mut state, &blocks);

    let [sapling, orchard, ironwood] = compare_all(&state.db);

    assert!(matches!(sapling, Ok(true)), "{sapling:?}");
    for result in [orchard, ironwood] {
        let error = result.expect_err("a hash is wrong");
        let is_expected = matches!(
            error.downcast_ref(),
            Some(HardcodedRecoveryTreeError::Malformed { .. })
        );
        assert!(is_expected, "{error}");
    }
}

/// A value for a block of another chain is refused before the recompute reads any blocks.
#[test]
fn a_recompute_checks_the_block_of_a_value_first() {
    let _init_guard = zakura_test::init();
    let blocks = chain_past_recovery_activation().blocks;
    let mut wrong = right_values(&blocks);
    wrong.sapling.as_mut().expect("there is a root").hash = Hash([1; 32]);
    for frontier in [&mut wrong.orchard, &mut wrong.ironwood] {
        frontier.as_mut().expect("there is a frontier").end.hash = Hash([1; 32]);
    }
    let mut state = open(&Config::ephemeral(), &network(&wrong));
    commit(&mut state, &blocks);

    for result in compare_all(&state.db) {
        let error = result.expect_err("the block is wrong");
        let is_expected = matches!(
            error.downcast_ref(),
            Some(HardcodedRecoveryTreeError::Block { .. })
        );
        assert!(is_expected, "{error}");
    }
    assert_eq!(recomputed(&state.db), [None; 3]);
}

/// After a rollback below a wrong value, the node still knows that it is wrong as soon as the block of the
/// value is back.
#[test]
fn a_rollback_keeps_a_finished_recompute() {
    let _init_guard = zakura_test::init();
    let blocks = chain_past_recovery_activation().blocks;
    let network = network(&wrong_values(&blocks));
    let dir = TempDir::new().expect("a temporary directory is created");
    let config = with_recovery_trees(config_at(dir.path()));
    let mut state = open(&config, &network);
    commit(&mut state, &blocks);
    assert_all_differ(&state.db);
    let finished = recomputed(&state.db);
    drop(state);
    let target = Height(12);
    roll_back(&config, &network, target);

    let state = open(&with_recompute(config.clone()), &network);
    // Give the threads the time for a write that they must not do.
    thread::sleep(Duration::from_millis(200));
    drop(state);

    // Without the option, nothing can find the difference again.
    let mut state = open(&config, &network);
    commit(&mut state, &blocks[index(target) + 1..]);
    assert_eq!(recomputed(&state.db), finished);
    assert_stopped(&state.db, &STORED_POOLS);
    assert_no_tree_is_used(&state.db);
}

/// Only a recompute can find a wrong value with the right number of notes. The value stays unused after
/// a restart, and a release with the right values recovers by itself.
#[test]
fn a_recompute_finds_wrong_values() {
    let _init_guard = zakura_test::init();
    let blocks = chain_past_recovery_activation().blocks;
    let tip = Height(u32::try_from(blocks.len() - 1).expect("a test height fits"));
    let wrong_network = network(&wrong_values(&blocks));
    let last = blocks.len() - 1;
    let dir = TempDir::new().expect("a temporary directory is created");
    let on = with_recovery_trees(config_at(dir.path()));

    // Nothing is wrong as far as the node can tell without the option.
    let mut state = open(&on, &wrong_network);
    commit(&mut state, &blocks[..last]);
    assert_stopped(&state.db, &[]);
    assert!(Orchard::tip(&state.db).is_some());
    assert!(Ironwood::tip(&state.db).is_some());
    drop(state);

    // The result counts at once, and the block writer does not take the same frontier again.
    let mut state = open(&with_recompute(on.clone()), &wrong_network);
    wait(&state);
    assert_no_tree_is_used(&state.db);
    commit(&mut state, &blocks[last..]);
    assert_stopped(&state.db, &STORED_POOLS);
    assert_no_tree_is_used(&state.db);
    drop(state);

    // The option is off again.
    let state = open(&on, &wrong_network);
    assert_no_tree_is_used(&state.db);
    drop(state);

    let right = network(&right_values(&blocks));
    roll_back(&on, &right, Height(tip.0 - 1));
    let mut state = open(&on, &right);
    commit(&mut state, &blocks[index(tip)..]);
    assert_stopped(&state.db, &[]);
    assert_eq!(
        Ironwood::tree(&state.db, tip),
        Some(tree_from_blocks(&blocks, tip))
    );
    let last_orchard = Height(RECOVERY_ACTIVATION.0 - 1);
    assert_eq!(
        Orchard::tree(&state.db, last_orchard),
        Some(tree_from_blocks(&blocks, last_orchard))
    );
}

/// The recompute of every pool ends with the comparison. This also holds if an earlier release had a
/// later value, so that the stored recompute goes past the block of this one.
#[test]
fn a_recompute_compares_every_value() {
    let _init_guard = zakura_test::init();
    let blocks = chain_past_recovery_activation().blocks;
    let last_below_activation = Height(RECOVERY_ACTIVATION.0 - 1);
    let later_sapling = Height(LAST_SAPLING.0 + 1);
    let later = with_sapling(
        frontiers(&blocks, last_below_activation, last_below_activation),
        &blocks,
        later_sapling,
        &tree_from_blocks(&blocks, later_sapling),
    );
    let right = right_values(&blocks);

    for has_later_recompute in [false, true] {
        let dir = TempDir::new().expect("a temporary directory is created");
        let config = config_at(dir.path());
        let mut state = open(&config, &network(&later));
        commit(&mut state, &blocks);
        if has_later_recompute {
            assert_all_match(&state.db);
            assert_eq!(recomputed(&state.db), roots(&later));
        }
        drop(state);

        let state = open(&config, &network(&wrong_values(&blocks)));
        assert_all_differ(&state.db);
        drop(state);
        let state = open(&config, &network(&right));
        assert_all_match(&state.db);
        assert_eq!(recomputed(&state.db), roots(&right));
    }
}

/// A node that has no note commitment trees can't compare the note counts, but a recompute can.
#[test]
fn a_recompute_finds_wrong_note_counts() {
    let _init_guard = zakura_test::init();
    let blocks = chain_past_recovery_activation().blocks;
    let mut wrong = right_values(&blocks);
    wrong.sapling.as_mut().expect("there is a root").notes += 1;
    let synced = VctFastSyncedChain::from_blocks(network(&wrong), blocks);
    let node = synced.node(Config::ephemeral());

    let [sapling, orchard, ironwood] = compare_all(&node.state.db);

    let error = sapling.expect_err("the count is wrong");
    let is_expected = matches!(
        error.downcast_ref(),
        Some(HardcodedRecoveryTreeError::Recomputed { .. })
    );
    assert!(is_expected, "{error}");
    assert!(matches!(orchard, Ok(true)), "{orchard:?}");
    assert!(matches!(ironwood, Ok(true)), "{ironwood:?}");
}

/// A hardcoded value can be for a block before the first note of its pool. Then it has no root, and it is
/// wrong if the blocks have a note by then.
#[test]
fn a_recompute_compares_values_without_notes() {
    let _init_guard = zakura_test::init();
    let blocks = chain_past_recovery_activation().blocks;
    // The last block before the first note of each pool.
    let sapling = last_without_notes::<Sapling, CLOSED_POOL_DEPTH>(&blocks);
    let right = with_sapling(
        frontiers(
            &blocks,
            last_without_notes::<Orchard, CLOSED_POOL_DEPTH>(&blocks),
            last_without_notes::<Ironwood, IRONWOOD_DEPTH>(&blocks),
        ),
        &blocks,
        sapling,
        &RecoveryTree::default(),
    );
    for value in roots(&right).into_iter().flatten() {
        assert_eq!((value.notes, value.root), (0, None));
    }
    let dir = TempDir::new().expect("a temporary directory is created");
    let config = config_at(dir.path());
    let mut state = open(&config, &network(&right));
    commit(&mut state, &blocks);
    assert_all_match(&state.db);
    assert_eq!(recomputed(&state.db), roots(&right));
    drop(state);

    // The recompute for a later value continues the stored tree without notes.
    let with_notes = right_values(&blocks);
    let state = open(&config, &network(&with_notes));
    assert_all_match(&state.db);
    assert_eq!(recomputed(&state.db), roots(&with_notes));

    let mut wrong = with_notes;
    let frontiers = [&mut wrong.orchard, &mut wrong.ironwood];
    for frontier in frontiers.into_iter().flatten() {
        frontier.hashes = Vec::new().into();
        (frontier.end.notes, frontier.end.root) = (0, None);
    }
    let sapling = wrong.sapling.as_mut().expect("there is a root");
    (sapling.notes, sapling.root) = (0, None);
    // This node has no note commitment trees, so only the recompute can find the notes.
    let synced = VctFastSyncedChain::from_blocks(network(&wrong), blocks);
    assert_all_differ(&synced.node(Config::ephemeral()).state.db);
}

/// Returns the last block before the first note of the pool `P`.
pub(super) fn last_without_notes<P: RecoveryPool, const DEPTH: u8>(
    blocks: &[Arc<Block>],
) -> Height {
    (0_u32..)
        .map(Height)
        .take(blocks.len())
        .take_while(|height| tree_from_blocks::<P, DEPTH>(blocks, *height).size() == 0)
        .last()
        .expect("the genesis block has no notes")
}

/// A recomputed tree that can't be decoded, or that another version hashed differently, counts as missing.
/// So the recompute starts again.
#[test]
fn a_damaged_recompute_starts_again() {
    let _init_guard = zakura_test::init();
    let blocks = chain_past_recovery_activation().blocks;
    let values = right_values(&blocks);
    let mut state = open(&Config::ephemeral(), &network(&values));
    commit(&mut state, &blocks);
    assert_all_match(&state.db);

    let truncate = |value: &mut Vec<u8>| value.truncate(value.len() - 1);
    let rename_construction = |value: &mut Vec<u8>| value[0] ^= 1;
    for change in [&truncate as &dyn Fn(&mut Vec<u8>), &rename_construction] {
        let rows = state
            .db
            .raw_column_family_entries_for_test(LATEST_RECOVERY_TREE);
        assert_eq!(rows.len(), 3);
        for (key, value) in rows {
            let mut value = value.to_vec();
            change(&mut value);
            damage(
                &state.db,
                LATEST_RECOVERY_TREE,
                RawBytes::new_raw_bytes(key.to_vec()),
                value,
            );
        }

        assert_eq!(recomputed(&state.db), [None; 3]);
        assert_all_match(&state.db);
        assert_eq!(recomputed(&state.db), roots(&values));
    }
}

/// A damaged recompute no longer shows that a value is wrong, so the node says that when it starts.
#[test]
fn a_node_warns_about_a_damaged_recompute() {
    let _init_guard = zakura_test::init();
    let blocks = chain_past_recovery_activation().blocks;
    let values = wrong_values(&blocks);
    let all = network(&values);
    let dir = TempDir::new().expect("a temporary directory is created");
    let config = config_at(dir.path());
    let warnings = |network: &Network| {
        let (state, warnings) = logged(Level::WARN, || open(&config, network));
        let count = warnings
            .iter()
            .filter(|warning| warning.contains("the recomputed recovery tree is damaged"))
            .count();
        (state, count)
    };
    let mut state = open(&config, &all);
    commit(&mut state, &blocks);
    assert_all_differ(&state.db);
    drop(state);

    let (state, count) = warnings(&all);
    assert_eq!(count, 0);
    for (key, _tree) in state
        .db
        .raw_column_family_entries_for_test(LATEST_RECOVERY_TREE)
    {
        let key = RawBytes::new_raw_bytes(key.to_vec());
        damage(&state.db, LATEST_RECOVERY_TREE, key, vec![1]);
    }
    drop(state);

    // A release only needs the results for the values it ships.
    assert_eq!(warnings(&network(&HardcodedRecoveryTrees::NONE)).1, 0);
    let sapling_only = HardcodedRecoveryTrees {
        sapling: values.sapling,
        ..HardcodedRecoveryTrees::NONE
    };
    assert_eq!(warnings(&network(&sapling_only)).1, 1);

    let (_state, count) = warnings(&all);
    assert_eq!(count, 3, "one for each pool");
}

/// If a recomputed tree can't be read, the node can't tell whether the frontier is right. Then it does not use
/// the trees that continue it. It keeps them, and the chain goes on.
#[test]
fn a_recompute_that_can_not_be_read_stops_the_trees() {
    let _init_guard = zakura_test::init();
    let blocks = chain_past_recovery_activation().blocks;
    let last = blocks.len() - 1;
    let network = network(&right_values(&blocks));
    let values = [LAST_SAPLING, ORCHARD_FRONTIER, IRONWOOD_FRONTIER];

    for is_hash_damaged in [true, false] {
        let dir = TempDir::new().expect("a temporary directory is created");
        let config = with_recovery_trees(config_at(dir.path()));
        let mut state = open(&config, &network);
        commit(&mut state, &blocks[..last]);
        assert_all_match(&state.db);
        let rows = stored_rows(&state.db);
        let hashes = "hash_by_height";
        if is_hash_damaged {
            for height in values {
                replace_row(&state.db, hashes, height, Some(vec![1; 31]));
            }
        } else {
            write_files_of(&state.db, LATEST_RECOVERY_TREE);
            damage_files_of(&state.db, LATEST_RECOVERY_TREE);
        }
        drop(state);

        // A rollback would delete trees that the node can't use, but here it can't tell.
        let options = RollbackFinalizedStateOptions {
            target_height: Height(u32::try_from(last - 2).expect("a test height fits")),
            keep_rolled_back_blocks: false,
            max_checkpoint_height: None,
        };
        let error = rollback_finalized_state(config.clone(), &network, options)
            .expect_err("the recompute can't be read");
        assert!(
            matches!(error, RollbackFinalizedStateError::RecoveryTree(_)),
            "{error}"
        );

        let mut state = open(&config, &network);
        assert!(Orchard::usable(&state.db).is_err());
        assert!(Ironwood::usable(&state.db).is_err());
        for result in compare_all(&state.db) {
            let error = result.expect_err("the recompute can't be read");
            let is_expected = matches!(
                error.downcast_ref(),
                Some(HardcodedRecoveryTreeError::Unreadable(_))
            );
            assert!(is_expected, "{error}");
        }
        assert_no_tree_is_used(&state.db);
        commit(&mut state, &blocks[last..]);
        assert_stopped(&state.db, &STORED_POOLS);

        if is_hash_damaged {
            for height in values {
                let hash = blocks[index(height)].hash().0.to_vec();
                replace_row(&state.db, hashes, height, Some(hash));
            }
        } else {
            // This repairs them.
            damage_files_of(&state.db, LATEST_RECOVERY_TREE);
        }
        drop(state);
        let state = open(&config, &network);
        assert_eq!(stored_rows(&state.db), rows);
        assert!(Ironwood::tip(&state.db).is_some());
        assert_all_match(&state.db);
    }
}

/// A recompute that finds a missing block keeps the blocks before it, even in the middle of a write.
#[test]
fn a_recompute_keeps_the_blocks_before_a_missing_one() {
    let _init_guard = zakura_test::init();
    let blocks = chain_past_recovery_activation().blocks;
    let mut state = open(&Config::ephemeral(), &network(&right_values(&blocks)));
    commit(&mut state, &blocks);
    // Every pool is active, and has its value later.
    let missing = Height(13);
    delete_body(&state.db, missing);

    for result in compare_all(&state.db) {
        let error = result.expect_err("a block is missing");
        let is_expected = matches!(
            error.downcast_ref(),
            Some(RecoveryTreeBlockError::MissingBlockBody(height)) if *height == missing
        );
        assert!(is_expected, "{error}");
    }

    assert_eq!(recomputed_heights(&state.db), [missing.previous().ok(); 3]);
}

/// If the hash of a block is missing or can't be read, its notes are not in the stored tree.
#[test]
fn a_recompute_keeps_the_blocks_before_one_without_a_hash() {
    let _init_guard = zakura_test::init();
    let blocks = chain_past_recovery_activation().blocks;
    let mut state = open(&Config::ephemeral(), &network(&right_values(&blocks)));
    commit(&mut state, &blocks);
    let hashes = "hash_by_height";
    let first = Height(21);
    let recompute = Recompute::<Ironwood, IRONWOOD_DEPTH>::new(&state.db).expect("it has a value");
    let original = replace_row(&state.db, hashes, first, None);

    for replacement in [None, Some(vec![1; 31])] {
        replace_row(&state.db, hashes, first, replacement);
        let error = recompute.add_blocks().expect_err("the hash is not usable");
        let is_expected = matches!(
            error.downcast_ref(),
            Some(RecoveryTreeBlockError::UnreadableHash { height, .. }) if *height == first
        );
        assert!(is_expected, "{error}");

        let stored = state
            .db
            .recomputed_recovery_tree::<Ironwood, IRONWOOD_DEPTH>()
            .expect("the tree is readable")
            .expect("the blocks before are stored");
        let last = Height(first.0 - 1);
        assert_eq!(stored.tip.height, last);
        assert_eq!(stored.tree, tree_from_blocks(&blocks, last));
    }
    assert!(blocks[index(first)].ironwood_note_commitments().count() > 0);
    replace_row(&state.db, hashes, first, original);
    assert_all_match(&state.db);
}

/// A recomputed tree from another chain says nothing about this one.
#[test]
fn a_recomputed_tree_from_another_chain_is_ignored() {
    let _init_guard = zakura_test::init();
    let blocks = chain_past_recovery_activation().blocks;
    let values = right_values(&blocks);
    let mut state = open(&Config::ephemeral(), &network(&values));
    commit(&mut state, &blocks);
    let tip = RecoveryTreeTip {
        height: IRONWOOD_FRONTIER,
        hash: Hash([1; 32]),
        frontier: None,
    };
    let tree = RecoveryTree::<Ironwood, IRONWOOD_DEPTH>::default();
    let mut batch = DiskWriteBatch::new();
    batch.insert_recomputed_recovery_tree(&state.db, &RecoveryTreeWithTip { tip, tree });
    state
        .db
        .write_batch(batch)
        .expect("writing the tree succeeds");

    assert_eq!(recomputed(&state.db), [None; 3]);
    assert_all_match(&state.db);
    assert_eq!(recomputed(&state.db), roots(&values));
}

/// A pruned node lacks blocks, so it refuses the option when it starts.
#[test]
fn a_recompute_needs_an_archive() {
    let archive = with_recompute(Config::ephemeral());
    archive
        .validate_storage_mode(&Network::Mainnet)
        .expect("an archive has every block");

    let pruned = Config {
        storage_mode: StorageMode::Pruned(PruningConfig::default()),
        ..archive
    };
    let error = pruned
        .validate_storage_mode(&Network::Mainnet)
        .expect_err("a pruned node lacks blocks")
        .to_string();
    assert!(error.contains("recompute_recovery_trees"), "{error}");
    assert!(error.contains("archive"), "{error}");
}

/// A read-only node changes nothing in the database of the node that it follows.
#[test]
fn a_read_only_node_does_not_recompute() {
    let _init_guard = zakura_test::init();
    let blocks = chain_past_recovery_activation().blocks;
    let network = network(&right_values(&blocks));
    let dir = TempDir::new().expect("a temporary directory is created");
    let off = config_at(dir.path());
    commit(&mut open(&off, &network), &blocks);

    let state = FinalizedState::new_with_debug(&with_recompute(off), &network, true, true)
        .expect("the database opens");

    assert!(state.recovery_tree_recompute.threads().is_empty());

    // The database can also be from a version that doesn't know the trees.
    let dir = TempDir::new().expect("a temporary directory is created");
    let config = config_at(dir.path());
    drop(create_db_without_the_trees(&config, &network));
    assert_eq!(recomputed(&open_read_only(&config, &network)), [None; 3]);
}

/// The database, and the files of a temporary one, must stay until the threads have ended. This is how
/// a node closes it, and also before a forced exit at a configured height.
#[test]
fn a_shutdown_stops_the_threads_before_the_database() {
    let _init_guard = zakura_test::init();
    let network = Network::new_regtest(Default::default());
    let mut state = open(&Config::ephemeral(), &network);
    let files = state.db.path().to_owned();
    assert!(files.exists());
    let (sender, had_files_at_the_end) = mpsc::channel();
    let mut threads = RecomputeThreads::default();
    threads.spawn("recovery-tree-test".to_owned(), move |stopping| {
        while !stopping.load(Ordering::Relaxed) {
            thread::park();
        }
        sender
            .send(files.exists())
            .expect("the test waits for the result");
    });
    state.recovery_tree_recompute = Arc::new(threads);

    let non_finalized_state = NonFinalizedState::new(&network);
    let (chain_tip_sender, _latest_tip, _tip_change) = ChainTipSender::new(None, &network);
    // The block writer ends early if nobody reads what it reports, so keep the receivers.
    let (blocks, _resets, _updates, _repairs, _commits, _failure, task) = BlockWriteSender::spawn(
        state,
        non_finalized_state.clone(),
        chain_tip_sender,
        watch::channel(non_finalized_state).0,
        true,
        None,
        HeaderChainObservers::new(
            watch::channel(None).0,
            watch::channel(None).0,
            watch::channel(None).0,
            watch::channel(HeaderRuntimeStatus::Detached {
                epoch: LifecycleEpoch::INITIAL,
                reason: HeaderRuntimeDetachedReason::AttachmentPending,
            })
            .0,
        ),
    );

    // The block writer ends when nothing can send it a block any more.
    drop(blocks);
    let task = Arc::into_inner(task.expect("the block writer runs"))
        .expect("the test has the only handle");
    let exit = run_with_timeout(move || task.join().expect("the block writer does not panic"));

    assert!(matches!(exit, BlockWriteTaskExit::Completed));
    assert_eq!(had_files_at_the_end.recv(), Ok(true));
}

/// Each tree has its own thread, and a shutdown waits for all of them.
#[test]
fn a_shutdown_waits_for_every_thread() {
    let running = Arc::new(());
    let mut threads = RecomputeThreads::default();
    for index in 0..3 {
        let running = running.clone();
        threads.spawn(format!("recovery-tree-test-{index}"), move |stopping| {
            while !stopping.load(Ordering::Relaxed) {
                thread::yield_now();
            }
            // The last write of each thread takes longer than the one of the thread before.
            thread::sleep(Duration::from_millis(100) * index);
            drop(running);
        });
    }

    drop(threads);

    assert_eq!(Arc::strong_count(&running), 1, "a thread still runs");
}

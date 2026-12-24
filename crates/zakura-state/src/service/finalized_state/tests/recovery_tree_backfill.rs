//! Tests for filling the Ironwood recovery tree from stored blocks, handing it over to the block
//! writer, and keeping it for blocks that are not final yet.

use std::{
    collections::HashMap,
    sync::{
        atomic::AtomicBool,
        mpsc::{self, RecvTimeoutError, SyncSender},
        Arc, Mutex,
    },
    thread,
    time::Duration,
};

use metrics::{
    Counter, Gauge, GaugeFn, Histogram, Key, KeyName, Metadata, Recorder, SharedString, Unit,
};
use tempfile::TempDir;

use zakura_chain::{
    amount::Amount,
    at_least_one,
    block::{Block, Hash, Height},
    history_tree::HistoryTree,
    ironwood,
    parameters::{Network, NetworkUpgrade},
    recovery_tree::IronwoodRecoveryTree,
    transaction::{LockTime, Transaction},
    transparent::Address,
};

use super::{
    recovery_tree::{
        assert_tree_matches_blocks, chain_with_a_late_first_note, commit,
        create_db_without_the_tree, index, ironwood_activation, open, open_read_only, stored_rows,
        with_recovery_trees,
    },
    recovery_tree_build::Fixture,
    rollback::{child_block_with_history_commitment, coinbase_tx, config_at, ironwood_v6_tx},
    static_file::plant_tx_by_loc_row,
};
use crate::{
    config::{PruningConfig, StorageMode},
    constants::MAX_PRUNE_HEIGHTS_PER_COMMIT,
    request::{CheckpointVerifiedBlock, SemanticallyVerifiedBlock},
    service::{
        finalized_state::{
            disk_format::RawBytes,
            recovery_tree_backfill::{Backfill, RecoveryTreeBackfill},
            zakura_db::recovery_tree::{IronwoodRecoveryTreeUpdate, RecoveryTreeOwner},
            DiskWriteBatch, FinalizedState, ZakuraDb,
        },
        non_finalized_state::{Chain, NonFinalizedState},
        write::finalize_best_chain_root,
    },
    Config, TransactionLocation,
};

/// Commits `blocks` without the tree, and reopens the database with it.
fn reopen_with_tree(dir: &TempDir, network: &Network, blocks: &[Arc<Block>]) -> FinalizedState {
    let off = config_at(dir.path());
    commit(&mut open(&off, network), blocks);
    open(&with_recovery_trees(off), network)
}

fn backfill(db: &ZakuraDb, handover_blocks: u32) {
    // Two blocks per write, so that every backfill in these tests needs several.
    RecoveryTreeBackfill::start_with(db, handover_blocks, 2).wait();
}

/// Starts a backfill that never gets anywhere, so it runs until it is stopped.
fn start_endless_backfill(db: &ZakuraDb) -> RecoveryTreeBackfill {
    RecoveryTreeBackfill::start_with(db, 0, 0)
}

/// How long a test waits for another thread before it fails instead of hanging.
const TIMEOUT: Duration = Duration::from_secs(60);

/// Runs `work` on another thread, and returns its result.
fn run_with_timeout<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    let (sender, result) = mpsc::channel();
    // The test does not wait for the result any more if it has already failed.
    thread::spawn(move || sender.send(work()).ok());
    result.recv_timeout(TIMEOUT).expect("the work ends in time")
}

/// Returns `config` with a tree, and with only the last `tx_retention` block bodies. That can be
/// fewer than a real node must keep, so open it with [`open_pruned`].
fn pruned(config: Config, tx_retention: u32) -> Config {
    with_recovery_trees(Config {
        storage_mode: StorageMode::Pruned(PruningConfig { tx_retention }),
        ..config
    })
}

fn open_pruned(config: &Config, network: &Network) -> FinalizedState {
    FinalizedState::new_with_debug_without_storage_validation(config, network, false, false)
        .expect("the disposable database opens")
}

/// Opens an archive with the pruned `config` during checkpoint sync, far below the last checkpoint.
/// So the node deletes its old blocks and stores no new ones.
fn open_draining(config: &Config, network: &Network) -> FinalizedState {
    open_pruned(config, network).with_checkpoint_raw_tx_retention(Height(1_000), config)
}

/// Deletes the body of the block at `height`.
fn delete_body(db: &ZakuraDb, height: Height) {
    let mut batch = DiskWriteBatch::new();
    batch.prepare_prune_batch(db, height, Height(height.0 + 1));
    db.write_batch(batch)
        .expect("deleting a block body succeeds");
}

/// Adds the stored blocks below `end` in one write, like a backfill that is killed after it.
fn add_blocks_before(db: &ZakuraDb, end: Height) {
    let mut batch = DiskWriteBatch::new();
    let mut update =
        IronwoodRecoveryTreeUpdate::new(db, &mut batch, ironwood_activation(&db.network()));
    update
        .add_stored_blocks_before(end)
        .expect("every block is stored");
    update.finish();
    db.write_batch(batch).expect("writing the tree succeeds");
}

#[test]
fn a_backfill_hands_the_tree_over_to_the_block_writer() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();
    let network = chain.state.network();
    let last = chain.blocks.len() - 1;

    for handover_blocks in [0, 1, 2] {
        let dir = TempDir::new().expect("a temporary directory is created");
        let mut state = reopen_with_tree(&dir, &network, &chain.blocks[..last]);
        assert_eq!(stored_rows(&state.db), [0; 3]);

        backfill(&state.db, handover_blocks);
        assert_eq!(
            state.db.recovery_tree_owner(),
            RecoveryTreeOwner::BlockWriter
        );
        let handover = Height(chain.tip().0 - 1 - handover_blocks);
        assert_tree_matches_blocks(&state.db, &chain.blocks, handover);

        commit(&mut state, &chain.blocks[last..]);
        assert_tree_matches_blocks(&state.db, &chain.blocks, chain.tip());
    }
}

/// Every write of the backfill leaves a tree that the next start continues.
#[test]
fn an_interrupted_backfill_continues() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();
    let network = chain.state.network();

    for stop in (ironwood_activation(&network).0 + 1..=chain.tip().0).map(Height) {
        let dir = TempDir::new().expect("a temporary directory is created");
        let state = reopen_with_tree(&dir, &network, &chain.blocks);
        add_blocks_before(&state.db, stop);
        assert_eq!(state.db.ironwood_recovery_tip(), stop.previous().ok());
        drop(state);

        let state = open(&with_recovery_trees(config_at(dir.path())), &network);
        backfill(&state.db, 0);
        assert_tree_matches_blocks(&state.db, &chain.blocks, chain.tip());
    }
}

/// The node starts the backfill by itself when there are many blocks to add.
#[test]
fn a_node_fills_the_tree_when_it_starts() {
    let _init_guard = zakura_test::init();
    let chain = Fixture::with_blocks_before_notes(130, &[1, 3, 0, 2]);
    let network = chain.state.network();
    let dir = TempDir::new().expect("a temporary directory is created");
    let last = chain.blocks.len() - 1;

    let mut state = reopen_with_tree(&dir, &network, &chain.blocks[..last]);
    Arc::get_mut(&mut state.recovery_tree_backfill)
        .expect("the state was not cloned")
        .wait();
    assert_eq!(
        state.db.recovery_tree_owner(),
        RecoveryTreeOwner::BlockWriter
    );
    // The block writer gets the last 100 blocks.
    assert_eq!(
        state.db.ironwood_recovery_tip(),
        Some(Height(chain.tip().0 - 1 - 100))
    );

    commit(&mut state, &chain.blocks[last..]);
    assert_tree_matches_blocks(&state.db, &chain.blocks, chain.tip());
}

/// A read-only node leaves the tree to the node that it follows.
#[test]
fn a_read_only_node_does_not_start_a_backfill() {
    let _init_guard = zakura_test::init();
    let chain = Fixture::with_blocks_before_notes(130, &[1]);
    let network = chain.state.network();
    let dir = TempDir::new().expect("a temporary directory is created");
    let off = config_at(dir.path());
    commit(&mut open(&off, &network), &chain.blocks);

    let state = FinalizedState::new_with_debug(&with_recovery_trees(off), &network, true, true)
        .expect("the database opens");

    // Starting a backfill changes the owner, and this one could never hand the tree over again.
    assert_eq!(
        state.db.recovery_tree_owner(),
        RecoveryTreeOwner::BlockWriter
    );
    assert_eq!(stored_rows(&state.db), [0; 3]);
}

/// The block writer does not touch the tree from the moment that a backfill starts, and a shutdown
/// ends the backfill even if it has blocks left.
#[test]
fn a_backfill_has_the_tree_to_itself_until_it_is_stopped() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();
    let network = chain.state.network();
    let dir = TempDir::new().expect("a temporary directory is created");
    let last = chain.blocks.len() - 1;
    let mut state = reopen_with_tree(&dir, &network, &chain.blocks[..last]);

    let backfill = start_endless_backfill(&state.db);
    assert_eq!(state.db.recovery_tree_owner(), RecoveryTreeOwner::Backfill);
    commit(&mut state, &chain.blocks[last..]);
    assert_eq!(stored_rows(&state.db), [0; 3]);

    run_with_timeout(move || drop(backfill));
    assert_eq!(state.db.recovery_tree_owner(), RecoveryTreeOwner::Stopped);
}

/// A node that stops at a configured height exits right after this.
#[test]
fn a_forced_exit_stops_the_backfill_first() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();
    let dir = TempDir::new().expect("a temporary directory is created");
    let mut state = reopen_with_tree(&dir, &chain.state.network(), &chain.blocks);
    state.recovery_tree_backfill = Arc::new(start_endless_backfill(&state.db));

    // Dropping the state would stop the backfill too, so keep it.
    let state = run_with_timeout(move || {
        state.shutdown_before_exit();
        state
    });

    assert_eq!(state.db.recovery_tree_owner(), RecoveryTreeOwner::Stopped);
}

/// The database can only close after the thread is gone.
#[test]
fn dropping_a_backfill_waits_until_it_has_ended() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();
    let dir = TempDir::new().expect("a temporary directory is created");
    let state = reopen_with_tree(&dir, &chain.state.network(), &chain.blocks);

    drop(RecoveryTreeBackfill::start_with(&state.db, 0, 2));

    // The thread gives the tree up as the last thing that it does.
    assert_ne!(state.db.recovery_tree_owner(), RecoveryTreeOwner::Backfill);
}

/// The block writer leaves the tree alone while the backfill has it.
#[test]
fn blocks_that_commit_during_a_backfill_are_added_by_it() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();
    let network = chain.state.network();
    let dir = TempDir::new().expect("a temporary directory is created");
    let middle = chain.blocks.len() - 3;
    let mut state = reopen_with_tree(&dir, &network, &chain.blocks[..middle]);

    state
        .db
        .set_recovery_tree_owner(RecoveryTreeOwner::Backfill);
    add_blocks_before(&state.db, Height(chain.tip().0 - 4));
    let rows = stored_rows(&state.db);
    commit(&mut state, &chain.blocks[middle..]);
    assert_eq!(stored_rows(&state.db), rows);
    assert_eq!(
        state.db.ironwood_recovery_tip(),
        Some(Height(chain.tip().0 - 5))
    );

    backfill(&state.db, 0);
    assert_tree_matches_blocks(&state.db, &chain.blocks, chain.tip());
}

/// A tree never continues past a block that is missing, and the chain goes on without it.
#[test]
fn a_missing_block_stops_the_tree_but_not_the_chain() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();
    let network = chain.state.network();
    let last = chain.blocks.len() - 1;
    let missing = Height(ironwood_activation(&network).0 + 7);

    for is_backfill in [true, false] {
        let dir = TempDir::new().expect("a temporary directory is created");
        let mut state = reopen_with_tree(&dir, &network, &chain.blocks[..last]);
        delete_body(&state.db, missing);

        if is_backfill {
            backfill(&state.db, 0);
            assert_eq!(state.db.recovery_tree_owner(), RecoveryTreeOwner::Stopped);
        }
        commit(&mut state, &chain.blocks[last..]);

        assert_eq!(state.db.finalized_tip_height(), Some(chain.tip()));
        assert_eq!(state.db.recovery_tree_owner(), RecoveryTreeOwner::Stopped);
        assert_tree_matches_blocks(&state.db, &chain.blocks, Height(missing.0 - 1));
    }
}

/// Reading a damaged transaction panics. That ends the tree, but nothing else.
#[test]
fn a_damaged_block_stops_the_tree_and_pruning_goes_on() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();
    let network = chain.state.network();
    let dir = TempDir::new().expect("a temporary directory is created");
    let last = chain.blocks.len() - 1;
    let off = config_at(dir.path());
    commit(&mut open(&off, &network), &chain.blocks[..last]);
    let mut state = open_pruned(&pruned(off, 2), &network);
    let activation = ironwood_activation(&network);
    plant_tx_by_loc_row(
        &state.db,
        TransactionLocation::from_index(Height(activation.0 + 5), 0),
        RawBytes::new_raw_bytes(vec![0xff; 8]),
    );

    backfill(&state.db, 0);

    assert_eq!(state.db.recovery_tree_owner(), RecoveryTreeOwner::Stopped);
    // The write that would have added the damaged block and the one before it did not happen.
    assert_tree_stops_at(&state.db, Height(activation.0 + 3));

    commit(&mut state, &chain.blocks[last..]);
    assert_eq!(state.db.finalized_tip_height(), Some(chain.tip()));
    assert!(state.db.lowest_retained_height().is_some());
    assert_tree_stops_at(&state.db, Height(activation.0 + 3));
}

fn assert_tree_stops_at(db: &ZakuraDb, tip: Height) {
    assert_eq!(db.ironwood_recovery_tip(), Some(tip));
    assert!(db.ironwood_recovery_tree(tip).is_some());
    assert_eq!(db.ironwood_recovery_tree(Height(tip.0 + 1)), None);
}

/// Pruning waits until the backfill has read the blocks.
#[test]
fn pruning_does_not_overtake_the_backfill() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();
    let network = chain.state.network();
    let dir = TempDir::new().expect("a temporary directory is created");
    let middle = chain.blocks.len() - 2;
    commit(
        &mut open(&config_at(dir.path()), &network),
        &chain.blocks[..middle],
    );

    let mut state = open_pruned(&pruned(config_at(dir.path()), 2), &network);

    state
        .db
        .set_recovery_tree_owner(RecoveryTreeOwner::Backfill);
    commit(&mut state, &chain.blocks[middle..=middle]);
    assert_eq!(state.db.lowest_retained_height(), None);

    backfill(&state.db, 0);
    commit(&mut state, &chain.blocks[middle + 1..]);
    assert!(state.db.lowest_retained_height().is_some());
    assert_tree_matches_blocks(&state.db, &chain.blocks, chain.tip());
}

/// Pruning waits for a single block that the backfill has yet to read, but not longer.
#[test]
fn pruning_waits_for_the_last_block_that_the_backfill_needs() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();
    let network = chain.state.network();
    let tx_retention = 2;
    let middle = chain.blocks.len() - 2;
    let height = Height(chain.tip().0 - 1);
    // The first block that stays when the block at `height` commits.
    let prune_end = Height(height.0 - tx_retention + 1);

    for (unread_blocks, expected) in [(0, Some(prune_end)), (1, None)] {
        let dir = TempDir::new().expect("a temporary directory is created");
        let off = config_at(dir.path());
        commit(&mut open(&off, &network), &chain.blocks[..middle]);
        let mut state = open_pruned(&pruned(off, tx_retention), &network);

        state
            .db
            .set_recovery_tree_owner(RecoveryTreeOwner::Backfill);
        add_blocks_before(&state.db, Height(prune_end.0 - unread_blocks));
        commit(&mut state, &chain.blocks[middle..=middle]);
        assert_eq!(
            state.db.lowest_retained_height(),
            expected,
            "with {unread_blocks} unread blocks"
        );

        backfill(&state.db, 0);
        commit(&mut state, &chain.blocks[middle + 1..]);
        assert_eq!(
            state.db.lowest_retained_height(),
            Some(Height(prune_end.0 + 1))
        );
        assert_tree_matches_blocks(&state.db, &chain.blocks, chain.tip());
    }
}

/// An archive node that is switched to pruned storage during checkpoint sync deletes its old blocks
/// and stops storing new ones. Both wait for the backfill too.
#[test]
fn checkpoint_sync_does_not_drain_an_archive_before_the_backfill() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();
    let network = chain.state.network();
    let dir = TempDir::new().expect("a temporary directory is created");
    let middle = chain.blocks.len() - 2;
    let off = config_at(dir.path());
    commit(&mut open(&off, &network), &chain.blocks[..middle]);
    let config = pruned(off, 2);
    let last_checkpoint = Height(chain.tip().0 + 10);
    let mut state =
        open_pruned(&config, &network).with_checkpoint_raw_tx_retention(last_checkpoint, &config);

    state
        .db
        .set_recovery_tree_owner(RecoveryTreeOwner::Backfill);
    commit(&mut state, &chain.blocks[middle..=middle]);
    assert_eq!(state.db.lowest_retained_height(), Some(Height(1)));

    // This also reads the block that was committed during the backfill.
    backfill(&state.db, 0);
    assert_tree_matches_blocks(&state.db, &chain.blocks, Height(chain.tip().0 - 1));

    commit(&mut state, &chain.blocks[middle + 1..]);
    assert_eq!(
        state.db.lowest_retained_height(),
        Some(Height(chain.tip().0 + 1))
    );
    assert!(!state.has_checkpoint_raw_tx_archive_backlog());
    assert_tree_matches_blocks(&state.db, &chain.blocks, chain.tip());
}

/// An archive is drained in steps. A step waits for a single block that the backfill has yet to read,
/// but not until the backfill has ended.
#[test]
fn draining_an_archive_waits_for_the_last_block_that_the_backfill_needs() {
    let _init_guard = zakura_test::init();
    // More blocks than one step deletes, but too few for the node to start a backfill by itself.
    let chain = Fixture::with_blocks_before_notes(106, &[1, 3, 0, 2]);
    let network = chain.state.network();
    let last = chain.blocks.len() - 1;
    // The first block that stays after the first step.
    let drain_end = Height(1 + MAX_PRUNE_HEIGHTS_PER_COMMIT);

    for (unread_blocks, expected) in [(0, drain_end), (1, Height(1))] {
        let dir = TempDir::new().expect("a temporary directory is created");
        let off = config_at(dir.path());
        commit(&mut open(&off, &network), &chain.blocks[..last]);
        let mut state = open_draining(&pruned(off, 2), &network);

        state
            .db
            .set_recovery_tree_owner(RecoveryTreeOwner::Backfill);
        add_blocks_before(&state.db, Height(drain_end.0 - unread_blocks));
        commit(&mut state, &chain.blocks[last..]);
        assert_eq!(
            state.db.lowest_retained_height(),
            Some(expected),
            "with {unread_blocks} unread blocks"
        );

        backfill(&state.db, 0);
        assert_tree_matches_blocks(&state.db, &chain.blocks, chain.tip());
    }
}

/// Blocks commit between and during the writes of a backfill, in every storage mode.
#[test]
fn blocks_commit_while_a_backfill_runs() {
    const BLOCKS_PER_WRITE: u32 = 4;

    let _init_guard = zakura_test::init();
    let notes: Vec<_> = [1, 3, 0, 2].into_iter().cycle().take(52).collect();
    let chain = Fixture::with_blocks_before_notes(100, &notes);
    let network = chain.state.network();
    // Too few blocks for the node to start a backfill by itself.
    let stored = 110;
    let last = chain.blocks.len() - 1;
    let tip = chain.tip().0;
    let archive = |config| open(&with_recovery_trees(config), &network);
    let online_pruning = |config| open_pruned(&pruned(config, 2), &network);
    let draining = |config| open_draining(&pruned(config, 2), &network);
    let modes: [(&dyn Fn(Config) -> FinalizedState, _); 3] = [
        (&archive, None),
        (&online_pruning, Some(Height(tip - 1))),
        // Checkpoint sync does not store the last block either.
        (&draining, Some(Height(tip + 1))),
    ];

    for (reopen, lowest_retained) in modes {
        let dir = TempDir::new().expect("a temporary directory is created");
        let off = config_at(dir.path());
        commit(&mut open(&off, &network), &chain.blocks[..stored]);
        let mut state = reopen(off);

        // The backfill waits after each write until this thread takes the new height of the tree.
        // So it can't end before blocks commit beside it.
        let (reports, tree_heights) = mpsc::sync_channel(0);
        let work = Backfill::new(&state.db, 2, BLOCKS_PER_WRITE).expect("there are blocks to add");
        state
            .db
            .set_recovery_tree_owner(RecoveryTreeOwner::Backfill);
        thread::spawn(move || {
            let recorder = GaugeRecorder {
                reports: Some(reports),
                ..GaugeRecorder::default()
            };
            metrics::with_local_recorder(&recorder, || work.run(&AtomicBool::new(false)));
        });
        // Returns `None` after the backfill has ended.
        let next_height = || match tree_heights.recv_timeout(TIMEOUT) {
            Ok(height) => Some(height),
            Err(RecvTimeoutError::Disconnected) => None,
            Err(RecvTimeoutError::Timeout) => panic!("the backfill hangs"),
        };

        let mut heights = vec![next_height().expect("the backfill writes to the tree")];
        assert_eq!(state.db.recovery_tree_owner(), RecoveryTreeOwner::Backfill);
        for block in &chain.blocks[stored..last] {
            commit(&mut state, std::slice::from_ref(block));
            heights.extend(next_height());
        }
        heights.extend(std::iter::from_fn(next_height));

        assert_eq!(
            state.db.recovery_tree_owner(),
            RecoveryTreeOwner::BlockWriter
        );
        assert!(
            heights
                .windows(2)
                .all(|pair| pair[1] - pair[0] <= f64::from(BLOCKS_PER_WRITE)),
            "something else added blocks during the backfill: {heights:?}"
        );
        commit(&mut state, &chain.blocks[last..]);
        assert_eq!(state.db.lowest_retained_height(), lowest_retained);
        assert_tree_matches_blocks(&state.db, &chain.blocks, chain.tip());
    }
}

/// The old blocks of an archive are also deleted if the backfill only ends after checkpoint sync has
/// reached the blocks that it keeps, and after a restart.
#[test]
fn an_archive_is_drained_after_checkpoint_sync_reaches_the_retention_start() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();
    let network = chain.state.network();
    let dir = TempDir::new().expect("a temporary directory is created");
    let middle = chain.blocks.len() - 3;
    let last = chain.blocks.len() - 1;
    let off = config_at(dir.path());
    commit(&mut open(&off, &network), &chain.blocks[..middle]);
    // The node keeps the last two blocks, so only the block at `middle` is before those.
    let config = pruned(off, 2);
    let open_during_checkpoint_sync =
        || open_pruned(&config, &network).with_checkpoint_raw_tx_retention(chain.tip(), &config);

    let mut state = open_during_checkpoint_sync();
    state
        .db
        .set_recovery_tree_owner(RecoveryTreeOwner::Backfill);
    commit(&mut state, &chain.blocks[middle..last]);
    assert_eq!(state.db.lowest_retained_height(), Some(Height(1)));
    drop(state);

    let mut state = open_during_checkpoint_sync();
    backfill(&state.db, 0);
    commit(&mut state, &chain.blocks[last..]);

    let lowest_retained = Height(chain.tip().0 - 1);
    assert_eq!(state.db.lowest_retained_height(), Some(lowest_retained));
    assert!(!state
        .db
        .raw_transactions_exist_in_range(Height(1), lowest_retained));
    assert_tree_matches_blocks(&state.db, &chain.blocks, chain.tip());
}

/// Keeps the last value of each gauge.
#[derive(Default)]
struct GaugeRecorder {
    values: Arc<Mutex<HashMap<String, f64>>>,
    /// Also gets each reported height of the tree, if a test takes them.
    reports: Option<SyncSender<f64>>,
}

struct RecordedGauge {
    name: String,
    values: Arc<Mutex<HashMap<String, f64>>>,
    reports: Option<SyncSender<f64>>,
}

impl GaugeFn for RecordedGauge {
    fn increment(&self, _value: f64) {}

    fn decrement(&self, _value: f64) {}

    fn set(&self, value: f64) {
        self.values
            .lock()
            .expect("no test panics while it holds this lock")
            .insert(self.name.clone(), value);
        if let Some(reports) = &self.reports {
            // The test does not take them any more if it has already failed.
            let _ = reports.send(value);
        }
    }
}

impl Recorder for GaugeRecorder {
    fn describe_counter(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

    fn describe_gauge(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

    fn describe_histogram(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

    fn register_counter(&self, _key: &Key, _metadata: &Metadata<'_>) -> Counter {
        Counter::noop()
    }

    fn register_gauge(&self, key: &Key, _metadata: &Metadata<'_>) -> Gauge {
        Gauge::from_arc(Arc::new(RecordedGauge {
            name: key.name().to_owned(),
            values: self.values.clone(),
            reports: self
                .reports
                .clone()
                .filter(|_| key.name() == "state.finalized.ironwood_recovery_tree.height"),
        }))
    }

    fn register_histogram(&self, _key: &Key, _metadata: &Metadata<'_>) -> Histogram {
        Histogram::noop()
    }
}

impl GaugeRecorder {
    /// Returns the last reported height of the tree, how many blocks it is behind, and whether it
    /// is ready. Each is `None` if it was never reported.
    fn tree(&self) -> [Option<f64>; 3] {
        let values = self
            .values
            .lock()
            .expect("no test panics while it holds this lock");
        ["height", "blocks_behind", "ready"].map(|name| {
            values
                .get(&format!("state.finalized.ironwood_recovery_tree.{name}"))
                .copied()
        })
    }
}

/// Returns the metrics of a tree that ends at `height` and lacks `blocks_behind` blocks.
fn tree_metrics(height: u32, blocks_behind: u32) -> [Option<f64>; 3] {
    let ready = if blocks_behind == 0 { 1.0 } else { 0.0 };
    [
        Some(f64::from(height)),
        Some(f64::from(blocks_behind)),
        Some(ready),
    ]
}

#[test]
fn metrics_show_the_tree_when_a_node_starts() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();
    let network = chain.state.network();
    let tip = chain.tip().0;
    let activation = ironwood_activation(&network).0;
    let dir = TempDir::new().expect("a temporary directory is created");
    let off = config_at(dir.path());
    let on = with_recovery_trees(off.clone());
    commit(&mut open(&off, &network), &chain.blocks);
    let metrics_after_opening = |config: &Config| {
        let recorder = GaugeRecorder::default();
        metrics::with_local_recorder(&recorder, || drop(open(config, &network)));
        recorder.tree()
    };

    // There are too few blocks for a backfill, so only the start can report these.
    assert_eq!(metrics_after_opening(&off), [None; 3]);
    let empty = tree_metrics(0, tip - activation + 1);
    assert_eq!(metrics_after_opening(&on), empty);
    add_blocks_before(&open(&on, &network).db, Height(tip - 1));
    assert_eq!(metrics_after_opening(&on), tree_metrics(tip - 2, 2));
    add_blocks_before(&open(&on, &network).db, Height(tip + 1));
    assert_eq!(metrics_after_opening(&on), tree_metrics(tip, 0));
}

#[test]
fn metrics_follow_a_backfill_until_it_ends() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();
    let network = chain.state.network();
    let tip = chain.tip().0;
    let activation = ironwood_activation(&network).0;

    for (missing, expected) in [
        (None, tree_metrics(tip, 0)),
        // The backfill keeps the blocks before a missing one, if there are any.
        (
            Some(activation + 6),
            tree_metrics(activation + 5, tip - activation - 5),
        ),
        (Some(activation), tree_metrics(0, tip - activation + 1)),
    ] {
        let dir = TempDir::new().expect("a temporary directory is created");
        let state = reopen_with_tree(&dir, &network, &chain.blocks);
        if let Some(missing) = missing {
            delete_body(&state.db, Height(missing));
        }

        // A local recorder only sees this thread, so don't start another one.
        let recorder = GaugeRecorder::default();
        metrics::with_local_recorder(&recorder, || {
            Backfill::new(&state.db, 0, 2)
                .expect("there are blocks to add")
                .run(&AtomicBool::new(false));
        });

        assert_eq!(recorder.tree(), expected, "without block {missing:?}");
    }
}

/// The metrics never say that the tree has a block that is not stored yet.
#[test]
fn metrics_change_after_a_block_is_written() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();
    let network = chain.state.network();
    let tip = chain.tip().0;
    let last = chain.blocks.len() - 1;
    let mut state = open(&with_recovery_trees(Config::ephemeral()), &network);
    let recorder = GaugeRecorder::default();

    metrics::with_local_recorder(&recorder, || {
        commit(&mut state, &chain.blocks[..last]);
        assert_eq!(recorder.tree(), tree_metrics(tip - 1, 0));

        state
            .commit_finalized_direct_with(
                CheckpointVerifiedBlock::from(chain.blocks[last].clone()).into(),
                None,
                None,
                "recovery tree test",
                |db, batch, _proof| {
                    assert_eq!(recorder.tree(), tree_metrics(tip - 1, 0));
                    db.write_batch(batch).expect("writing the block succeeds");
                    Ok(())
                },
            )
            .expect("the block is a valid child of the tip");
        assert_eq!(recorder.tree(), tree_metrics(tip, 0));
    });
}

/// Returns a child of `parent` with one Ironwood note for each of `notes`, which must be unique in
/// a chain.
fn child(
    network: &Network,
    parent: &Arc<Block>,
    history_tree: &HistoryTree,
    notes: &[u8],
) -> Arc<Block> {
    let height = Height(parent.coinbase_height().expect("the block has a height").0 + 1);
    let address = Address::from_script_hash(network.kind(), [0; 20]);
    let coinbase = coinbase_tx(height, Amount::zero(), &address);
    // Older transaction versions can't be in a non-finalized block.
    let coinbase = Arc::new(Transaction::V5 {
        network_upgrade: NetworkUpgrade::current(network, height),
        lock_time: LockTime::unlocked(),
        expiry_height: height,
        inputs: coinbase.inputs().to_vec(),
        outputs: coinbase.outputs().to_vec(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    });
    let transactions = std::iter::once(coinbase)
        .chain(notes.iter().map(|note| {
            let mut transaction = ironwood_v6_tx(height).0;
            let Transaction::V6 {
                ironwood_shielded_data: Some(data),
                ..
            } = Arc::make_mut(&mut transaction)
            else {
                unreachable!("the helper returns a transaction with an Ironwood note");
            };
            data.shared_anchor = ironwood::tree::NoteCommitmentTree::default().root();
            let mut action = data.actions.first().clone();
            let mut nullifier = [0; 32];
            nullifier[0] = *note;
            action.action.nullifier = nullifier
                .try_into()
                .expect("a small number is a valid field element");
            data.actions = at_least_one![action];
            transaction
        }))
        .collect();

    child_block_with_history_commitment(parent, transactions, network, history_tree)
}

/// Two competing chains on top of a finalized chain that has no Ironwood notes yet.
struct Forks {
    dir: TempDir,
    finalized: Vec<Arc<Block>>,
    /// Every block that was committed to the non-finalized state.
    extended: Vec<Arc<Block>>,
    state: FinalizedState,
    non_finalized: NonFinalizedState,
}

impl Forks {
    fn new() -> Self {
        let chain = chain_with_a_late_first_note();
        let blocks = chain.blocks.len() - 4;
        Self::on_finalized_blocks(chain, blocks)
    }

    /// Finalizes the first `blocks` blocks of `chain`, which must not have Ironwood notes.
    fn on_finalized_blocks(mut chain: Fixture, blocks: usize) -> Self {
        chain.blocks.truncate(blocks);
        let network = chain.state.network();
        let dir = TempDir::new().expect("a temporary directory is created");
        let mut state = open(&with_recovery_trees(config_at(dir.path())), &network);
        commit(&mut state, &chain.blocks);

        Self {
            dir,
            finalized: chain.blocks,
            extended: Vec::new(),
            state,
            non_finalized: NonFinalizedState::new(&network),
        }
    }

    /// Commits a child of `parent` with these notes to the non-finalized state.
    fn extend(&mut self, parent: &Arc<Block>, notes: &[u8]) -> Arc<Block> {
        let network = self.state.network();
        let is_first = parent.hash() == self.state.db.finalized_tip_hash();
        let history_tree = if is_first {
            self.state.db.history_tree()
        } else {
            self.non_finalized
                .chain_iter()
                .find_map(|chain| chain.history_tree(parent.hash().into()))
                .expect("a chain has the parent")
        };
        let block = child(&network, parent, &history_tree, notes);
        let prepared = SemanticallyVerifiedBlock::from(block.clone());
        if is_first {
            self.non_finalized
                .commit_new_chain(prepared, &self.state.db)
        } else {
            self.non_finalized.commit_block(prepared, &self.state.db)
        }
        .expect("the block extends a chain");
        self.extended.push(block.clone());
        block
    }

    /// Grows two chains that share their first two blocks. The second one becomes the best chain.
    fn grow(&mut self) {
        let parent = self
            .finalized
            .last()
            .expect("the chain is not empty")
            .clone();
        let first = self.extend(&parent, &[1]);
        let fork = self.extend(&first, &[2, 3]);
        let side = self.extend(&fork, &[4]);
        self.extend(&side, &[]);
        let best = self.extend(&fork, &[5, 6, 7]);
        let best = self.extend(&best, &[]);
        self.extend(&best, &[8]);

        let lengths: Vec<_> = self
            .non_finalized
            .chain_iter()
            .map(|chain| chain.blocks.len())
            .collect();
        assert_eq!(lengths, [5, 4]);
    }

    fn finalize(&mut self) {
        let root = self
            .non_finalized
            .best_chain()
            .expect("there is a chain")
            .non_finalized_root_hash();
        finalize_best_chain_root(None, &mut self.state, &mut self.non_finalized, None)
            .expect("the best chain is valid");
        self.finalized.push(self.extended_block(root));
    }

    fn extended_block(&self, hash: Hash) -> Arc<Block> {
        self.extended
            .iter()
            .find(|block| block.hash() == hash)
            .expect("the block was committed to the non-finalized state")
            .clone()
    }

    /// Invalidates the first block of every chain, and reconsiders it. Returns the restored chain.
    fn invalidate_and_reconsider_root(&mut self) -> Arc<Chain> {
        let root = self
            .non_finalized
            .best_chain()
            .expect("there is a chain")
            .non_finalized_root_hash();
        self.non_finalized
            .invalidate_block(root)
            .expect("a chain has the block");
        assert_eq!(self.non_finalized.chain_iter().count(), 0);

        self.non_finalized
            .reconsider_block(root, &self.state.db)
            .expect("the block was valid before");
        self.non_finalized
            .best_chain()
            .expect("the chain is back")
            .clone()
    }

    fn assert_no_chain_has_trees(&self) {
        assert!(self.non_finalized.chain_iter().count() > 0);
        for chain in self.non_finalized.chain_iter() {
            assert!(chain.ironwood_recovery_trees_by_height.is_empty());
        }
    }

    /// Checks that `chain` has the right tree after each of its blocks from the activation of the
    /// pool on, and no other trees.
    fn assert_trees_match_blocks(&self, chain: &Chain) {
        let activation = ironwood_activation(&self.state.network());
        let mut expected = IronwoodRecoveryTree::default();
        for block in self.finalized.iter().skip(index(activation)) {
            expected.append_block(block).expect("the notes fit");
        }

        for (height, block) in chain.blocks.range(..) {
            expected.append_block(&block.block).expect("the notes fit");
            assert_eq!(
                chain
                    .ironwood_recovery_trees_by_height
                    .get(height)
                    .map(Arc::as_ref),
                (*height >= activation).then_some(&expected),
                "wrong tree at {height:?}"
            );
        }
        assert!(expected.size() > 0, "no notes to test with");
        // The tree of the finalized tip can stay until the first block of the chain is finalized.
        let parent = Height(chain.non_finalized_root_height().0 - 1);
        assert!(chain
            .ironwood_recovery_trees_by_height
            .range(..)
            .all(|(height, _)| *height == parent || chain.blocks.contains_key(height)));
    }

    fn assert_all_trees_match_blocks(&self) {
        for chain in self.non_finalized.chain_iter() {
            self.assert_trees_match_blocks(chain);
        }
    }
}

#[test]
fn competing_chains_have_their_own_trees() {
    let _init_guard = zakura_test::init();
    let mut forks = Forks::new();
    forks.grow();
    forks.assert_all_trees_match_blocks();

    // The third block belongs only to the best chain, so finalizing it drops the other one.
    for remaining_chains in [2, 2, 1] {
        forks.finalize();
        assert_eq!(forks.non_finalized.chain_iter().count(), remaining_chains);
        forks.assert_all_trees_match_blocks();
        let tip = Height(u32::try_from(forks.finalized.len() - 1).expect("a small height"));
        assert_tree_matches_blocks(&forks.state.db, &forks.finalized, tip);
    }
}

#[test]
fn invalidating_a_block_removes_its_tree_and_the_later_ones() {
    let _init_guard = zakura_test::init();
    let mut forks = Forks::new();
    forks.grow();
    let best = forks.non_finalized.best_chain().expect("there is a chain");
    let invalid = Height(best.non_finalized_tip_height().0 - 1);
    let hash = best.blocks[&invalid].hash;

    forks
        .non_finalized
        .invalidate_block(hash)
        .expect("the best chain has the block");

    assert_eq!(forks.non_finalized.chain_iter().count(), 2);
    forks.assert_all_trees_match_blocks();
}

#[test]
fn a_reconsidered_chain_has_its_trees() {
    let _init_guard = zakura_test::init();
    let mut forks = Forks::new();
    forks.grow();

    let chain = forks.invalidate_and_reconsider_root();

    assert_eq!(chain.blocks.len(), 5);
    forks.assert_trees_match_blocks(&chain);
}

/// A chain that was created before the pool activated starts the tree itself.
#[test]
fn a_chain_can_start_before_the_tree() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();
    let activation = ironwood_activation(&chain.state.network());
    // The first non-finalized block is the last one before the activation.
    let mut forks = Forks::on_finalized_blocks(chain, index(activation) - 1);
    let mut tip = forks
        .finalized
        .last()
        .expect("the chain is not empty")
        .clone();
    for notes in [&[][..], &[1], &[2, 3], &[4]] {
        tip = forks.extend(&tip, notes);
    }
    forks.assert_all_trees_match_blocks();

    for _ in 0..3 {
        forks.finalize();
        forks.assert_all_trees_match_blocks();
    }
    let finalized_tip = Height(activation.0 + 1);
    assert_tree_matches_blocks(&forks.state.db, &forks.finalized, finalized_tip);
}

/// Chains that were created during a backfill get their trees when the block writer takes over.
#[test]
fn a_handover_adds_the_trees_of_competing_chains() {
    let _init_guard = zakura_test::init();
    let mut forks = Forks::new();

    // Start again with the same blocks and without a tree.
    let dir = TempDir::new().expect("a temporary directory is created");
    let network = forks.state.network();
    forks.state = reopen_with_tree(&dir, &network, &forks.finalized);
    forks.dir = dir;
    forks
        .state
        .db
        .set_recovery_tree_owner(RecoveryTreeOwner::Backfill);
    forks.grow();
    forks.finalize();
    forks.assert_no_chain_has_trees();

    // The backfill leaves blocks to the block writer, so the chains can't have their trees yet.
    backfill(&forks.state.db, 2);
    forks
        .non_finalized
        .fill_ironwood_recovery_trees(&forks.state.db);
    forks.assert_no_chain_has_trees();

    forks.finalize();
    assert_eq!(forks.non_finalized.chain_iter().count(), 2);
    forks.assert_all_trees_match_blocks();

    // Later blocks extend the trees that were filled in.
    let tip = forks
        .non_finalized
        .best_chain()
        .expect("there is a chain")
        .non_finalized_tip_hash();
    let tip = forks.extended_block(tip);
    forks.extend(&tip, &[9]);
    forks.assert_all_trees_match_blocks();
}

/// This also holds for a node that built the tree before, and still has it at its finalized tip.
#[test]
fn chains_have_no_trees_unless_the_node_is_configured_to() {
    let _init_guard = zakura_test::init();
    let mut forks = Forks::new();
    let network = forks.state.network();
    // Close the database before opening it again.
    forks.state = open(&Config::ephemeral(), &network);
    forks.state = open(&config_at(forks.dir.path()), &network);
    let rows = stored_rows(&forks.state.db);
    assert_ne!(rows, [0; 3]);

    forks.grow();
    forks.assert_no_chain_has_trees();
    forks.invalidate_and_reconsider_root();
    forks.assert_no_chain_has_trees();
    forks.finalize();
    forks.assert_no_chain_has_trees();
    assert_eq!(stored_rows(&forks.state.db), rows);
}

/// A read-only node can follow a node of a version that doesn't know the tree.
#[test]
fn a_read_only_node_adds_chains_to_a_database_without_the_column_families() {
    let _init_guard = zakura_test::init();

    for recovery_trees in [false, true] {
        let mut forks = Forks::new();
        let network = forks.state.network();
        let dir = TempDir::new().expect("a temporary directory is created");
        let off = config_at(dir.path());
        forks.state = open(&Config::ephemeral(), &network);
        forks.state.db = create_db_without_the_tree(&off, &network);
        commit(&mut forks.state, &forks.finalized);
        forks.state = open(&Config::ephemeral(), &network);
        forks.state.db = open_read_only(
            &Config {
                recovery_trees,
                ..off
            },
            &network,
        );
        forks.dir = dir;

        forks.grow();
        forks.assert_no_chain_has_trees();
        forks.invalidate_and_reconsider_root();
        forks.assert_no_chain_has_trees();
    }
}

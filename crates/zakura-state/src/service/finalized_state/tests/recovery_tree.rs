//! Tests for storing the recovery trees of the finalized chain.

use std::{
    collections::HashMap,
    fmt, slice,
    sync::{Arc, Mutex},
};

use metrics::{
    Counter, Gauge, GaugeFn, Histogram, Key, KeyName, Metadata, Recorder, SharedString, Unit,
};
use tempfile::TempDir;
use tracing::{
    field::{Field, Visit},
    span, Event, Level, Subscriber,
};

use zakura_chain::{
    amount::Amount,
    block::{Block, Hash, Height},
    parameters::{HardcodedRecoveryTrees, Network, RecoveryFrontier, RecoveryRoot},
    recovery_tree::{
        Ironwood, IronwoodRecoveryTree, Orchard, RecoveryPool, RecoveryTree, CLOSED_POOL_DEPTH,
        IRONWOOD_DEPTH,
    },
    shielded_pool::ShieldedPool,
    transparent::Address,
};

use super::{
    recovery_tree_build::{
        chain_past_recovery_activation, damage_files_of, index, network_with, tree_from_blocks,
        write_files_of, Fixture, RECOVERY_ACTIVATION,
    },
    rollback::{coinbase_tx, config_at, open_unchecked_db},
    static_file::plant_tx_by_loc_row,
};
use crate::{
    config::{PruningConfig, StorageMode},
    constants::{state_database_format_version_in_code, STATE_DATABASE_KIND},
    request::CheckpointVerifiedBlock,
    service::finalized_state::{
        disk_db::WriteDisk,
        disk_format::{
            shielded::{RecoveryTreeTip, RecoveryTreeWithTip},
            FromDisk, IntoDisk, RawBytes,
        },
        preview_rollback_finalized_state,
        recovery_tree_stored_blocks::append_stored_blocks,
        rollback_finalized_state,
        vct_fast_sync_fixture::VctFastSyncedChain,
        zakura_db::recovery_tree::STORED_BLOCKS_PER_COMMIT,
        DiskWriteBatch, FinalizedState, RollbackFinalizedStateOptions, StoredRecoveryTree,
        ZakuraDb, IRONWOOD_RECOVERY_ANCHORS, IRONWOOD_RECOVERY_TREE, LATEST_RECOVERY_TREE,
        MAX_ON_DISK_HEIGHT, STATE_COLUMN_FAMILIES_IN_CODE,
    },
    CommitBlockError, Config, TransactionLocation,
};

/// The pools whose trees a node stores.
pub(super) const STORED_POOLS: [ShieldedPool; 2] = [ShieldedPool::Orchard, ShieldedPool::Ironwood];

/// The heights of the hardcoded frontiers in most tests. There are notes before and after both.
pub(super) const ORCHARD_FRONTIER: Height = Height(18);
pub(super) const IRONWOOD_FRONTIER: Height = Height(21);

pub(super) fn with_recovery_trees(config: Config) -> Config {
    Config {
        recovery_trees: true,
        ..config
    }
}

/// Returns `config` with the trees, and with only the last `tx_retention` block bodies. That can be
/// fewer than a real node must keep, so open it with [`open_pruned`].
fn pruned(config: Config, tx_retention: u32) -> Config {
    with_recovery_trees(Config {
        storage_mode: StorageMode::Pruned(PruningConfig { tx_retention }),
        ..config
    })
}

pub(super) fn open(config: &Config, network: &Network) -> FinalizedState {
    FinalizedState::new(config, network).expect("the disposable database opens")
}

fn open_pruned(config: &Config, network: &Network) -> FinalizedState {
    FinalizedState::new_with_debug_without_storage_validation(config, network, false, false)
        .expect("the disposable database opens")
}

pub(super) fn commit(state: &mut FinalizedState, blocks: &[Arc<Block>]) {
    for block in blocks {
        state
            .commit_finalized_direct(
                CheckpointVerifiedBlock::from(block.clone()).into(),
                None,
                None,
                "recovery tree test",
            )
            .expect("the block is a valid child of the tip");
    }
}

/// Commits `blocks` without the trees, and opens the database again with them.
pub(super) fn reopen_with_trees(
    dir: &TempDir,
    network: &Network,
    blocks: &[Arc<Block>],
) -> FinalizedState {
    let off = config_at(dir.path());
    commit(&mut open(&off, network), blocks);
    open(&with_recovery_trees(off), network)
}

fn height(index: usize) -> Height {
    Height(u32::try_from(index).expect("a test height fits"))
}

/// Returns a network where recovery activates as in [`chain_past_recovery_activation`].
pub(super) fn network(trees: &HardcodedRecoveryTrees) -> Network {
    network_with(Some(RECOVERY_ACTIVATION), trees.clone())
}

fn frontier<P: RecoveryPool, const DEPTH: u8>(
    blocks: &[Arc<Block>],
    height: Height,
) -> RecoveryFrontier {
    let tree = tree_from_blocks::<P, DEPTH>(blocks, height);
    RecoveryFrontier::new(height, blocks[index(height)].hash(), &tree)
}

/// Returns the right frontiers at these heights.
pub(super) fn frontiers(
    blocks: &[Arc<Block>],
    orchard: Height,
    ironwood: Height,
) -> HardcodedRecoveryTrees {
    HardcodedRecoveryTrees {
        orchard: Some(frontier::<Orchard, CLOSED_POOL_DEPTH>(blocks, orchard)),
        ironwood: Some(frontier::<Ironwood, IRONWOOD_DEPTH>(blocks, ironwood)),
        ..HardcodedRecoveryTrees::NONE
    }
}

/// Returns frontiers at the usual heights that have the right number of notes, in another order.
pub(super) fn wrong_frontiers(blocks: &[Arc<Block>]) -> HardcodedRecoveryTrees {
    fn wrong<P: RecoveryPool, const DEPTH: u8>(
        blocks: &[Arc<Block>],
        height: Height,
    ) -> RecoveryFrontier {
        let mut tree = RecoveryTree::<P, DEPTH>::default();
        for block in blocks[..=index(height)].iter().rev() {
            tree.append_block(block).expect("the notes fit");
        }
        assert_ne!(tree, tree_from_blocks(blocks, height), "the order matters");
        RecoveryFrontier::new(height, blocks[index(height)].hash(), &tree)
    }
    HardcodedRecoveryTrees {
        orchard: Some(wrong::<Orchard, CLOSED_POOL_DEPTH>(
            blocks,
            ORCHARD_FRONTIER,
        )),
        ironwood: Some(wrong::<Ironwood, IRONWOOD_DEPTH>(blocks, IRONWOOD_FRONTIER)),
        ..HardcodedRecoveryTrees::NONE
    }
}

/// Returns the number of rows in every recovery tree column family.
pub(super) fn stored_rows(db: &ZakuraDb) -> [usize; 3] {
    [
        IRONWOOD_RECOVERY_TREE,
        IRONWOOD_RECOVERY_ANCHORS,
        LATEST_RECOVERY_TREE,
    ]
    .map(|name| db.raw_column_family_entries_for_test(name).len())
}

/// Stores `tree` in place of the last one of its pool.
pub(super) fn store_tree<P: RecoveryPool, const DEPTH: u8>(
    db: &ZakuraDb,
    tip: RecoveryTreeTip,
    tree: RecoveryTree<P, DEPTH>,
) {
    let trees = db
        .db()
        .cf_handle(LATEST_RECOVERY_TREE)
        .expect("the column family exists");
    let mut batch = DiskWriteBatch::new();
    batch.zs_insert(
        &trees,
        RawBytes::new_raw_bytes(P::TAG.to_vec()),
        RawBytes::new_raw_bytes(RecoveryTreeWithTip { tip, tree }.to_bytes()),
    );
    db.write_batch(batch).expect("writing the tree succeeds");
}

/// Returns the first and the last block of the tree of `pool` that a node stores when its chain ends
/// at `tip`, or `None` if it stores none.
fn expected_blocks(network: &Network, pool: ShieldedPool, tip: Height) -> Option<(Height, Height)> {
    let frontier = network
        .recovery_trees()
        .frontier(pool)
        .map(|frontier| frontier.end.height);
    // Orchard activates at height 7 and Ironwood at height 11.
    let (activation, end) = match pool {
        ShieldedPool::Orchard => (
            network.recovery_activation_height().map(|_| Height(7)),
            network.recovery_activation_height(),
        ),
        ShieldedPool::Ironwood => (Some(Height(11)), None),
        ShieldedPool::Sapling => (None, None),
    };
    let first = frontier.or(activation)?;
    let last = end.map_or(tip, |end| tip.min(Height(end.0 - 1)));

    // A node takes a frontier together with the block after it.
    (last >= first && (frontier.is_none() || tip > first)).then_some((first, last))
}

/// Checks everything that is stored for the tree of the pool `P` against one that is built from
/// `blocks`. `expected` is its first and last block.
fn assert_tree<P: StoredRecoveryTree<DEPTH>, const DEPTH: u8>(
    db: &ZakuraDb,
    blocks: &[Arc<Block>],
    expected: Option<(Height, Height)>,
) {
    assert_eq!(P::tip(db), expected.map(|(_, last)| last), "{}", P::POOL);
    let is_ironwood = P::POOL == ShieldedPool::Ironwood;
    let mut rows = 0;
    let mut roots = 0;

    if let Some((first, last)) = expected {
        let mut tree = tree_from_blocks::<P, DEPTH>(blocks, first.previous().expect("not 0"));
        for height in (first.0..=last.0).map(Height) {
            let added = tree
                .append_block(&blocks[index(height)])
                .expect("the notes fit");
            // The only Orchard tree is the last one.
            let is_stored = is_ironwood || height == last;
            assert_eq!(
                P::tree(db, height).as_ref(),
                is_stored.then_some(&tree),
                "wrong {} tree at {height:?}",
                P::POOL
            );
            if is_ironwood && (height == first || added > 0) {
                rows += 1;
                // The tree has no root before the first note.
                if let Some(root) = tree.root() {
                    roots += 1;
                    let anchor = db
                        .raw_column_family_entries_for_test(IRONWOOD_RECOVERY_ANCHORS)
                        .into_iter()
                        .find(|(key, _)| *key == root.to_bytes())
                        .map(|(_, first_height)| Height::from_bytes(first_height));
                    assert_eq!(anchor, Some(height), "an anchor has its first height");
                }
            }
        }
        assert_eq!(P::tree(db, first.previous().expect("not 0")), None);
        assert_eq!(P::tree(db, Height(last.0 + 1)), None);
    }

    if is_ironwood {
        assert_eq!(stored_rows(db)[..2], [rows, roots], "there are other rows");
    }
}

/// Checks both trees when `blocks` were committed up to `tip`.
pub(super) fn assert_trees(db: &ZakuraDb, blocks: &[Arc<Block>], tip: Height) {
    let network = db.network();
    let orchard = expected_blocks(&network, ShieldedPool::Orchard, tip);
    let ironwood = expected_blocks(&network, ShieldedPool::Ironwood, tip);
    assert_tree::<Orchard, _>(db, blocks, orchard);
    assert_tree::<Ironwood, _>(db, blocks, ironwood);
    let trees = usize::from(orchard.is_some()) + usize::from(ironwood.is_some());
    assert_eq!(stored_rows(db)[2], trees);
}

pub(super) fn assert_no_tree_is_used(db: &ZakuraDb) {
    assert_eq!(Orchard::tip(db), None);
    assert_eq!(Ironwood::tip(db), None);
    for height in (0..40).map(Height) {
        assert_eq!(Orchard::tree(db, height), None);
        assert_eq!(Ironwood::tree(db, height), None);
    }
}

pub(super) fn assert_stopped(db: &ZakuraDb, stopped: &[ShieldedPool]) {
    for pool in STORED_POOLS {
        assert_eq!(
            db.is_recovery_tree_stopped(pool),
            stopped.contains(&pool),
            "{pool}"
        );
    }
}

/// Generates a chain with so many blocks that a node needs several commits to add them all. Returns
/// it with a network where recovery activates close to its tip.
pub(super) fn long_chain() -> (Fixture, Network) {
    let activation = Height(2 * STORED_BLOCKS_PER_COMMIT + 15);
    let network = network_with(Some(activation), HardcodedRecoveryTrees::NONE);
    let chain = Fixture::generate_chain_on(
        &network,
        &Config::ephemeral(),
        index(activation) + 5,
        &[1, 3, 0, 2, 1, 1],
    );
    (chain, network)
}

/// Deletes the body of the block at `height`.
pub(super) fn delete_body(db: &ZakuraDb, height: Height) {
    let mut batch = DiskWriteBatch::new();
    batch.prepare_prune_batch(db, height, Height(height.0 + 1));
    db.write_batch(batch)
        .expect("deleting a block body succeeds");
}

/// Replaces the last transaction of a stored block, or deletes it. Returns the original.
fn replace_last_transaction(
    db: &ZakuraDb,
    height: Height,
    replacement: Option<RawBytes>,
) -> (TransactionLocation, RawBytes) {
    let (key, original) = db
        .raw_column_family_entries_for_test("tx_by_loc")
        .into_iter()
        .rfind(|(key, _)| TransactionLocation::from_bytes(key).height == height)
        .expect("the block is stored");
    let location = TransactionLocation::from_bytes(key);
    assert!(
        location > TransactionLocation::from_index(height, 0),
        "the block has several transactions"
    );
    match replacement {
        Some(raw) => plant_tx_by_loc_row(db, location, raw),
        None => {
            let tx_by_loc = db
                .db()
                .cf_handle("tx_by_loc")
                .expect("the column family exists");
            let mut batch = DiskWriteBatch::new();
            batch.zs_delete(&tx_by_loc, location);
            db.write_batch(batch)
                .expect("deleting a transaction succeeds");
        }
    }
    (location, RawBytes::new_raw_bytes(original))
}

/// Makes the database unable to say how many transactions the block at `height` has, and opens it
/// again with `open`, so that it has not read the files yet. Also returns what repairs them.
///
/// The database often knows that a hash is absent without reading the file. So this removes the last
/// transaction, whose hash is present, and then damages the files with the hashes.
fn make_transaction_count_unreadable(
    state: FinalizedState,
    height: Height,
    open: &dyn Fn() -> FinalizedState,
) -> (FinalizedState, impl FnOnce(&ZakuraDb)) {
    let db = &state.db;
    let (location, original) = replace_last_transaction(db, height, None);
    let hashes = db
        .db()
        .cf_handle("hash_by_tx_loc")
        .expect("the column family exists");
    db.db().zs_compact_range(
        &hashes,
        TransactionLocation::min_for_height(Height(0)),
        TransactionLocation::min_for_height(Height(height.0 + 1)),
    );
    let files: Vec<_> = db
        .live_sst_paths_for_test("hash_by_tx_loc")
        .into_iter()
        .map(|path| {
            let bytes = std::fs::read(&path).expect("the database file is readable");
            (path, bytes)
        })
        .collect();
    assert!(!files.is_empty(), "the compaction writes the hashes");
    drop(state);
    for (path, bytes) in &files {
        let mut damaged = bytes.clone();
        let half = damaged.len() / 2;
        damaged[..half].iter_mut().for_each(|byte| *byte ^= 0xff);
        std::fs::write(path, damaged).expect("the database file is writable");
    }

    let repair = move |db: &ZakuraDb| {
        for (path, bytes) in files {
            std::fs::write(path, bytes).expect("the database file is writable");
        }
        plant_tx_by_loc_row(db, location, original);
    };
    (open(), repair)
}

/// Keeps the messages of one level that are logged on one thread, see [`logged`].
#[derive(Clone)]
struct MessageLog {
    level: Level,
    messages: Arc<Mutex<Vec<String>>>,
}

impl Subscriber for MessageLog {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == self.level
    }

    fn event(&self, event: &Event<'_>) {
        struct Text(String);
        impl Visit for Text {
            fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
                self.0 += &format!("{field}={value:?} ");
            }
            fn record_error(&mut self, field: &Field, error: &(dyn std::error::Error + 'static)) {
                self.0 += &format!("{field}={error} ");
            }
        }

        let mut text = Text(String::new());
        event.record(&mut text);
        self.messages
            .lock()
            .expect("no test panics while it holds this lock")
            .push(text.0);
    }

    fn new_span(&self, _span: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }
    fn record(&self, _span: &span::Id, _values: &span::Record<'_>) {}
    fn record_follows_from(&self, _span: &span::Id, _follows: &span::Id) {}
    fn enter(&self, _span: &span::Id) {}
    fn exit(&self, _span: &span::Id) {}
}

/// Runs `work`, and returns its result and the errors that this thread logged meanwhile.
pub(super) fn logged_errors<T>(work: impl FnOnce() -> T) -> (T, Vec<String>) {
    logged(Level::ERROR, work)
}

/// Runs `work`, and returns its result and what this thread logged with this `level` meanwhile.
pub(super) fn logged<T>(level: Level, work: impl FnOnce() -> T) -> (T, Vec<String>) {
    let log = MessageLog {
        level,
        messages: Arc::default(),
    };
    let result = tracing::subscriber::with_default(log.clone(), work);
    let messages = log
        .messages
        .lock()
        .expect("nothing panicked with this lock")
        .clone();
    (result, messages)
}

/// Keeps the last value of each gauge.
#[derive(Default)]
struct GaugeRecorder(Arc<Mutex<HashMap<String, f64>>>);

struct RecordedGauge {
    name: String,
    values: Arc<Mutex<HashMap<String, f64>>>,
}

impl GaugeFn for RecordedGauge {
    fn increment(&self, _value: f64) {}

    fn decrement(&self, _value: f64) {}

    fn set(&self, value: f64) {
        self.values
            .lock()
            .expect("no test panics while it holds this lock")
            .insert(self.name.clone(), value);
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
            values: self.0.clone(),
        }))
    }

    fn register_histogram(&self, _key: &Key, _metadata: &Metadata<'_>) -> Histogram {
        Histogram::noop()
    }
}

impl GaugeRecorder {
    /// Returns the last reported height of the tree of `pool`, how many blocks it is behind, and
    /// whether it is ready. Each is `None` if it was never reported.
    fn tree(&self, pool: ShieldedPool) -> [Option<f64>; 3] {
        let values = self
            .0
            .lock()
            .expect("no test panics while it holds this lock");
        ["height", "blocks_behind", "ready"].map(|name| {
            values
                .get(&format!("state.finalized.{pool}_recovery_tree.{name}"))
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

/// Every block after a restart starts from the stored trees. The Orchard tree ends when recovery
/// activates. A node takes a hardcoded frontier when it gets there.
#[test]
fn committed_blocks_extend_the_trees_across_restarts() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();

    for trees in [
        HardcodedRecoveryTrees::NONE,
        frontiers(&chain.blocks, ORCHARD_FRONTIER, IRONWOOD_FRONTIER),
    ] {
        let network = network(&trees);
        let dir = TempDir::new().expect("a temporary directory is created");
        let config = with_recovery_trees(config_at(dir.path()));
        for (index, block) in chain.blocks.iter().enumerate() {
            let mut state = open(&config, &network);
            commit(&mut state, slice::from_ref(block));
            assert_trees(&state.db, &chain.blocks, height(index));
        }

        let orchard = Orchard::tip(&open(&config, &network).db);
        assert_eq!(orchard, Some(Height(RECOVERY_ACTIVATION.0 - 1)));
    }
}

/// Pruned storage and checkpoint sync don't change the trees, although checkpoint sync skips the note
/// commitment trees.
#[test]
fn every_kind_of_node_has_the_same_trees() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();

    for trees in [
        HardcodedRecoveryTrees::NONE,
        frontiers(&chain.blocks, ORCHARD_FRONTIER, IRONWOOD_FRONTIER),
    ] {
        let network = network(&trees);
        let mut state = open_pruned(&pruned(Config::ephemeral(), 2), &network);
        commit(&mut state, &chain.blocks);
        assert_eq!(
            state.db.lowest_retained_height(),
            Some(Height(chain.tip().0 - 1))
        );
        assert_trees(&state.db, &chain.blocks, chain.tip());

        let synced = VctFastSyncedChain::from_blocks(network, chain.blocks.clone());
        let node = synced.node(with_recovery_trees(Config::ephemeral()));
        for skipped in [ORCHARD_FRONTIER, Height(RECOVERY_ACTIVATION.0 - 1)] {
            assert!(node.state.vct_tree_absent(skipped));
        }
        assert_trees(&node.state.db, &chain.blocks, chain.tip());
    }
}

/// The trees are written together with the block, so a block that isn't written leaves no trace of
/// itself in them.
#[test]
fn a_block_that_is_not_written_does_not_change_the_trees() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let mut state = open(
        &with_recovery_trees(Config::ephemeral()),
        &chain.state.network(),
    );

    for (index, block) in chain.blocks.iter().enumerate() {
        state
            .commit_finalized_direct_with(
                CheckpointVerifiedBlock::from(block.clone()).into(),
                None,
                None,
                "recovery tree test",
                |_db, _batch, _proof| Err(CommitBlockError::WriteTaskExited.into()),
            )
            .expect_err("the batch is not written");
        match index.checked_sub(1) {
            Some(previous) => assert_trees(&state.db, &chain.blocks, height(previous)),
            None => assert_eq!(stored_rows(&state.db), [0; 3]),
        }

        commit(&mut state, slice::from_ref(block));
    }
}

/// Without the option, a node neither starts the trees nor changes the ones that it has.
#[test]
fn nothing_is_stored_unless_the_node_is_configured_to() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let network = chain.state.network();
    assert!(!Config::default().recovery_trees);
    assert_eq!(stored_rows(&chain.state.db), [0; 3]);

    let dir = TempDir::new().expect("a temporary directory is created");
    let off = config_at(dir.path());
    let on = with_recovery_trees(off.clone());
    commit(&mut open(&on, &network), &chain.blocks[..20]);
    let mut state = open(&off, &network);
    let rows = |db: &ZakuraDb| {
        [
            LATEST_RECOVERY_TREE,
            IRONWOOD_RECOVERY_TREE,
            IRONWOOD_RECOVERY_ANCHORS,
        ]
        .map(|name| db.raw_column_family_entries_for_test(name))
    };
    let before = rows(&state.db);
    commit(&mut state, &chain.blocks[20..]);
    assert_eq!(rows(&state.db), before);
}

/// The Orchard tree has no last root unless recovery activates, so it is not built from the activation
/// of the pool then. A hardcoded frontier starts a tree that never ends.
#[test]
fn the_orchard_tree_needs_an_end_or_a_frontier() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let none = HardcodedRecoveryTrees::NONE;
    let trees = frontiers(&chain.blocks, ORCHARD_FRONTIER, IRONWOOD_FRONTIER);

    for (activation, trees, last) in [
        (None, &none, None),
        (None, &trees, Some(chain.tip())),
        (Some(RECOVERY_ACTIVATION), &none, Some(Height(23))),
        // The pool never has a note, so its tree has no blocks.
        (Some(Height(7)), &none, None),
        (Some(Height(1)), &none, None),
    ] {
        let network = network_with(activation, trees.clone());
        let mut state = open(&with_recovery_trees(Config::ephemeral()), &network);
        commit(&mut state, &chain.blocks);

        let first = trees.orchard.as_ref().map_or(Height(7), |f| f.end.height);
        assert_tree::<Orchard, _>(&state.db, &chain.blocks, last.map(|last| (first, last)));
        assert_tree::<Ironwood, _>(
            &state.db,
            &chain.blocks,
            expected_blocks(&network, ShieldedPool::Ironwood, chain.tip()),
        );
        assert_stopped(&state.db, &[]);
    }
}

/// A node can start to build the trees at any height, or do without them for some blocks. A frontier
/// can be anywhere between the activation of its pool and the last block of its tree.
#[test]
fn the_next_block_adds_the_blocks_that_the_trees_missed() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let mut releases = vec![HardcodedRecoveryTrees::NONE];
    releases.extend([11, 17, 22, 23].map(|at| frontiers(&chain.blocks, Height(at), Height(at))));

    for trees in releases {
        let network = network(&trees);
        for (off_from, on_from) in [
            (0, 2),
            (0, 9),
            (0, 18),
            (0, 23),
            (0, 24),
            (0, 25),
            (0, chain.blocks.len() - 1),
            (15, 18),
            (20, 26),
        ] {
            let dir = TempDir::new().expect("a temporary directory is created");
            let off = config_at(dir.path());
            let on = with_recovery_trees(off.clone());
            commit(&mut open(&on, &network), &chain.blocks[..off_from]);
            commit(&mut open(&off, &network), &chain.blocks[off_from..on_from]);

            let mut state = open(&on, &network);
            commit(&mut state, &chain.blocks[on_from..=on_from]);
            assert_trees(&state.db, &chain.blocks, height(on_from));
            commit(&mut state, &chain.blocks[on_from + 1..]);
            assert_trees(&state.db, &chain.blocks, chain.tip());
        }
    }
}

/// On a network with recovery payments the writer must catch up even without new commits.
#[test]
fn startup_restores_both_trees_in_batches_or_reports_the_missing_block() {
    let _guard = zakura_test::init();
    let (chain, original) = long_chain();
    let activation = original.recovery_activation_height();
    let network = super::recovery_tree_build::network_with_nu9(
        activation,
        HardcodedRecoveryTrees::NONE,
        Some(chain.tip().next().unwrap()),
    );
    let dir = TempDir::new().unwrap();
    let config = config_at(dir.path());
    // Model an archive from before the node required recovery trees.
    let mut archive =
        FinalizedState::new_with_debug_without_storage_validation(&config, &network, false, false)
            .unwrap();
    commit(&mut archive, &chain.blocks);
    drop(archive);
    let config = with_recovery_trees(config);

    // Lose the last transaction of a recent block after the database's own integrity checks.
    let db = open_unchecked_db(&config, &network);
    let missing = chain.tip();
    let (location, original) = replace_last_transaction(&db, missing, None);
    let error = db.catch_up_recovery_trees().unwrap_err();
    let crate::StateInitError::RecoveryTree { pool, source } = error else {
        panic!("expected the missing block, got {error}");
    };
    assert_eq!(pool, ShieldedPool::Ironwood);
    assert!(
        source.to_string().contains(&format!("block {}", missing.0)),
        "{source}"
    );
    // The closed Orchard tree and the first two Ironwood batches survive.
    assert_eq!(Orchard::tip(&db), activation.unwrap().previous().ok());
    assert_eq!(
        Ironwood::tip(&db),
        Some(Height(11 + 2 * STORED_BLOCKS_PER_COMMIT - 1))
    );
    plant_tx_by_loc_row(&db, location, original);
    drop(db);
    for _ in 0..2 {
        let state = open(&config, &network);
        assert_trees(&state.db, &chain.blocks, chain.tip());
    }
}

/// There is no block to replay when the hardcoded frontier itself ends at the tip.
#[test]
fn startup_stores_the_frontiers_at_the_finalized_tip() {
    let _guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let tip = RECOVERY_ACTIVATION.previous().unwrap();
    let trees = frontiers(&chain.blocks, tip, tip);
    let network = super::recovery_tree_build::network_with_nu9(
        Some(RECOVERY_ACTIVATION),
        trees,
        Some(RECOVERY_ACTIVATION),
    );
    let dir = TempDir::new().unwrap();
    let config = with_recovery_trees(config_at(dir.path()));
    commit(&mut open(&config, &network), &chain.blocks[..=index(tip)]);
    let state = open(&config, &network);
    assert_eq!(Orchard::tip(&state.db), Some(tip));
    assert_eq!(Ironwood::tip(&state.db), Some(tip));
}

/// However many blocks are left, one commit only adds a limited number of them. The next one
/// continues there, also after a restart.
#[test]
fn a_commit_adds_a_limited_number_of_stored_blocks() {
    let _init_guard = zakura_test::init();
    let (chain, network) = long_chain();
    let stored = chain.blocks.len() - 4;

    for is_restarted in [false, true] {
        let dir = TempDir::new().expect("a temporary directory is created");
        let config = with_recovery_trees(config_at(dir.path()));
        let mut state = reopen_with_trees(&dir, &network, &chain.blocks[..stored]);
        assert_eq!(stored_rows(&state.db), [0; 3]);

        for commits in 1..=2 {
            let next = stored + commits - 1;
            commit(&mut state, &chain.blocks[next..=next]);
            let added = u32::try_from(commits).expect("small") * STORED_BLOCKS_PER_COMMIT;
            for (pool, first) in [(ShieldedPool::Orchard, 7), (ShieldedPool::Ironwood, 11)] {
                let last = Height(first + added - 1);
                let expected = Some((Height(first), last));
                if pool == ShieldedPool::Orchard {
                    assert_tree::<Orchard, _>(&state.db, &chain.blocks, expected);
                } else {
                    assert_tree::<Ironwood, _>(&state.db, &chain.blocks, expected);
                }
            }
            if is_restarted {
                drop(state);
                state = open(&config, &network);
            }
        }

        commit(&mut state, &chain.blocks[stored + 2..stored + 3]);
        assert_trees(&state.db, &chain.blocks, Height(chain.tip().0 - 1));
        commit(&mut state, &chain.blocks[stored + 3..]);
        assert_trees(&state.db, &chain.blocks, chain.tip());
    }
}

/// A tree never continues past a block that is missing or damaged. The chain goes on, and so does
/// pruning, because the blocks after that one don't help. The trees have nothing to do with each other,
/// so a block that only one of them needs does not stop the other one.
#[test]
fn an_unusable_block_only_stops_the_trees_that_need_it() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let next = chain.blocks.len() - 2;
    let from_activation = network(&HardcodedRecoveryTrees::NONE);
    let trees = frontiers(&chain.blocks, ORCHARD_FRONTIER, ORCHARD_FRONTIER);
    let from_frontiers = network(&trees);

    for (network, height, stopped) in [
        // Only the Orchard tree has blocks below 11, and only the Ironwood tree has blocks above 23.
        (&from_activation, 8, &[ShieldedPool::Orchard][..]),
        (&from_activation, 15, &STORED_POOLS),
        (&from_activation, 25, &[ShieldedPool::Ironwood]),
        // The first block that can be needed after the frontiers is 19. Without it, no tree is stored.
        (&from_frontiers, 17, &[]),
        (&from_frontiers, 19, &STORED_POOLS),
        (&from_frontiers, 20, &STORED_POOLS),
    ] {
        for is_missing in [true, false] {
            let height = Height(height);
            let dir = TempDir::new().expect("a temporary directory is created");
            let off = config_at(dir.path());
            commit(&mut open(&off, network), &chain.blocks[..next]);
            let config = pruned(off, 4);
            let mut state = open_pruned(&config, network);
            if is_missing {
                delete_body(&state.db, height);
            } else {
                let first = TransactionLocation::from_index(height, 0);
                plant_tx_by_loc_row(&state.db, first, RawBytes::new_raw_bytes(vec![0xff; 8]));
            }
            let tree_end = Height(height.0 - 1);
            let has_frontier = network.recovery_trees() != &HardcodedRecoveryTrees::NONE;

            let check = |db: &ZakuraDb| {
                let expected = |pool| {
                    let blocks = expected_blocks(network, pool, chain.tip());
                    if stopped.contains(&pool) {
                        blocks
                            .map(|(first, _)| (first, tree_end))
                            .filter(|(first, last)| {
                                last > first || (last == first && !has_frontier)
                            })
                    } else {
                        blocks
                    }
                };
                let orchard = expected(ShieldedPool::Orchard);
                assert_tree::<Orchard, _>(db, &chain.blocks, orchard);
                let ironwood = expected(ShieldedPool::Ironwood);
                assert_tree::<Ironwood, _>(db, &chain.blocks, ironwood);
            };
            let retained = state.db.lowest_retained_height();
            let ((), errors) = logged_errors(|| commit(&mut state, &chain.blocks[next..=next]));
            assert_eq!(errors.len(), stopped.len(), "{errors:?}");
            assert_stopped(&state.db, stopped);
            // The commit that stops a tree still waits for it, and the next one does not.
            assert_eq!(state.db.lowest_retained_height(), retained);
            commit(&mut state, &chain.blocks[next + 1..]);
            assert_eq!(
                state.db.lowest_retained_height(),
                Some(Height(chain.tip().0 - 3))
            );
            assert_eq!(state.db.finalized_tip_height(), Some(chain.tip()));
            check(&state.db);

            drop(state);
            assert_stopped(&open_pruned(&config, network).db, &[]);
        }
    }
}

/// Damaged database files don't become good again. So a block that can't be read stops the trees, like one
/// that is missing, and pruning goes on. The same goes for a block without a hash, or with a damaged one.
#[test]
fn an_unreadable_block_stops_the_trees() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let network = chain.state.network();
    // Both trees get notes from this block, and it has several transactions.
    let failing = (12..RECOVERY_ACTIVATION.0)
        .map(Height)
        .find(|height| {
            let block = &chain.blocks[index(*height)];
            block.orchard_note_commitments().next().is_some()
                && block.ironwood_note_commitments().next().is_some()
        })
        .expect("a block has notes of both pools");
    let next = chain.blocks.len() - 2;

    for (hash, message) in [
        (None, "can't read the transactions"),
        (Some(None), "`hash_by_height` is missing"),
        (Some(Some(vec![1; 31])), "can't read the hash"),
    ] {
        let dir = TempDir::new().expect("a temporary directory is created");
        let off = config_at(dir.path());
        commit(&mut open(&off, &network), &chain.blocks[..next]);
        let config = pruned(off, 2);
        let open = || open_pruned(&config, &network);

        let (mut state, repair): (_, Box<dyn FnOnce(&ZakuraDb)>) = if let Some(hash) = hash {
            let state = open();
            let original = replace_row(&state.db, "hash_by_height", failing, hash);
            let repair = move |db: &ZakuraDb| {
                replace_row(db, "hash_by_height", failing, original);
            };
            (state, Box::new(repair))
        } else {
            let (state, repair) = make_transaction_count_unreadable(open(), failing, &open);
            (state, Box::new(repair))
        };
        let ((), errors) = logged_errors(|| commit(&mut state, &chain.blocks[next..=next]));
        assert_eq!(errors.len(), 2, "one for each pool: {errors:?}");
        assert!(
            errors.iter().all(|error| error.contains(message)),
            "{errors:?}"
        );
        assert_stopped(&state.db, &STORED_POOLS);
        assert_eq!(state.db.lowest_retained_height(), None);
        commit(&mut state, &chain.blocks[next + 1..]);
        let retained = Height(chain.tip().0 - 1);
        assert_eq!(state.db.lowest_retained_height(), Some(retained));

        // The trees hold the notes before that block, and none of its own.
        repair(&state.db);
        let last = Height(failing.0 - 1);
        assert_tree::<Orchard, _>(&state.db, &chain.blocks, Some((Height(7), last)));
        assert_tree::<Ironwood, _>(&state.db, &chain.blocks, Some((Height(11), last)));
    }
}

/// Replaces the row for the block at `height` in `column_family`, or deletes it. Returns the original.
pub(super) fn replace_row(
    db: &ZakuraDb,
    column_family: &str,
    height: Height,
    replacement: Option<Vec<u8>>,
) -> Option<Vec<u8>> {
    let original = db
        .raw_column_family_entries_for_test(column_family)
        .into_iter()
        .find(|(key, _)| Height::from_bytes(key) == height)
        .map(|(_, value)| value);
    match replacement {
        Some(value) => damage(db, column_family, height, value),
        None => {
            let rows = db
                .db()
                .cf_handle(column_family)
                .expect("the column family exists");
            let mut batch = DiskWriteBatch::new();
            batch.zs_delete(&rows, height);
            db.write_batch(batch).expect("deleting the row succeeds");
        }
    }
    original
}

/// If the node can't tell whether a stored tree is right, that tree stops. It does not start over, because
/// the tree can be right. The node still starts, and the chain goes on.
#[test]
fn a_tree_that_can_not_be_checked_stops() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let network = chain.state.network();
    let last = chain.blocks.len() - 1;
    // The trees are behind the chain, so nothing else needs the hash of their last block.
    let tree_tip = Height(15);
    let right_hash = chain.blocks[index(tree_tip)].hash().0.to_vec();

    // The hash of the last block is damaged or missing, or the tree is in a damaged file.
    for hash in [Some(Some(vec![1; 31])), Some(None), None] {
        let is_hash_damaged = hash.is_some();
        let dir = TempDir::new().expect("a temporary directory is created");
        let off = config_at(dir.path());
        let on = with_recovery_trees(off.clone());
        let next = index(tree_tip) + 1;
        commit(&mut open(&on, &network), &chain.blocks[..next]);
        let mut state = open(&off, &network);
        commit(&mut state, &chain.blocks[next..last]);
        let rows = stored_rows(&state.db);

        if let Some(hash) = hash {
            replace_row(&state.db, "hash_by_height", tree_tip, hash);
        } else {
            write_files_of(&state.db, LATEST_RECOVERY_TREE);
            damage_files_of(&state.db, LATEST_RECOVERY_TREE);
        }
        drop(state);

        let mut state = open(&on, &network);
        assert_no_tree_is_used(&state.db);
        let ((), errors) = logged_errors(|| commit(&mut state, &chain.blocks[last..]));
        assert_eq!(errors.len(), 2, "one for each pool: {errors:?}");
        let message = "can't check the stored recovery tree";
        assert!(
            errors.iter().all(|error| error.contains(message)),
            "{errors:?}"
        );
        assert_stopped(&state.db, &STORED_POOLS);
        assert_no_tree_is_used(&state.db);
        assert_eq!(state.db.finalized_tip_height(), Some(chain.tip()));
        if is_hash_damaged {
            replace_row(
                &state.db,
                "hash_by_height",
                tree_tip,
                Some(right_hash.clone()),
            );
        } else {
            // This repairs them.
            damage_files_of(&state.db, LATEST_RECOVERY_TREE);
        }
        drop(state);

        // The trees are still there.
        let state = open(&on, &network);
        assert_eq!(stored_rows(&state.db), rows);
        assert_eq!(Orchard::tip(&state.db), Some(tree_tip));
        assert_eq!(Ironwood::tip(&state.db), Some(tree_tip));
    }
}

/// A tree whose last block is above the finalized tip is not in this chain, so the node starts over.
#[test]
fn a_tree_above_the_chain_is_replaced() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let last = chain.blocks.len() - 1;
    let mut state = open(
        &with_recovery_trees(Config::ephemeral()),
        &chain.state.network(),
    );
    commit(&mut state, &chain.blocks[..last]);
    let above = Height(chain.tip().0 + 1);

    let RecoveryTreeWithTip { mut tip, tree } = stored::<Ironwood, IRONWOOD_DEPTH>(&state.db);
    tip.height = above;
    store_tree(&state.db, tip, tree);
    assert_eq!(Ironwood::tip(&state.db), None);

    commit(&mut state, &chain.blocks[last..]);
    assert_stopped(&state.db, &[]);
    assert_trees(&state.db, &chain.blocks, chain.tip());
}

/// A frontier is refused while the chain has no block to compare it with. The block writer waits for that
/// block, so this adds a later one directly.
#[test]
fn a_frontier_above_the_chain_is_refused() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let trees = frontiers(&chain.blocks, ORCHARD_FRONTIER, IRONWOOD_FRONTIER);
    let mut state = open(&with_recovery_trees(Config::ephemeral()), &network(&trees));
    commit(&mut state, &chain.blocks[..index(ORCHARD_FRONTIER)]);

    let next = Height(ORCHARD_FRONTIER.0 + 1);
    let block = &chain.blocks[index(next)];
    let mut batch = DiskWriteBatch::new();
    let ((), errors) = logged_errors(|| {
        batch.prepare_recovery_trees_batch(&state.db, next, block.hash(), block);
    });

    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("which has no hash"), "{errors:?}");
    assert_stopped(&state.db, &[ShieldedPool::Orchard]);
}

/// Returns the row for the note commitment tree at the end of the block at `height`, and the block that
/// it was stored for.
pub(super) fn note_commitment_tree_row(
    db: &ZakuraDb,
    table: &str,
    height: Height,
) -> (Height, Vec<u8>) {
    db.raw_column_family_entries_for_test(table)
        .into_iter()
        .map(|(key, value)| (Height::from_bytes(key), value))
        .rfind(|(changed_at, _)| *changed_at <= height)
        .expect("the first block has a tree")
}

/// Changes a stored note commitment tree with notes, but not its length: the cached root at the end is no
/// field element.
pub(super) fn damage_root(row: &mut [u8]) {
    let (_, root) = row
        .split_last_chunk_mut::<32>()
        .expect("the row has a root");
    *root = [0xff; 32];
}

/// Like [`damage_root`], but the position of the last note does not fit the number of hashes.
pub(super) fn damage_position(row: &mut [u8]) {
    assert_eq!(row[0], 1, "the tree has notes");
    row[1] ^= 1;
}

/// The node only reads the note count of the note commitment tree at a frontier. If the rest of that tree is
/// damaged, that does not matter. If the count is, the frontier is refused.
#[test]
fn a_damaged_note_commitment_tree_does_not_stop_the_chain() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    // The later blocks have notes, so the chain itself does not need the damaged rows any more.
    let last = chain.blocks.len() - 1;
    let trees = frontiers(&chain.blocks, ORCHARD_FRONTIER, IRONWOOD_FRONTIER);
    let network = network(&trees);

    for (damage_row, is_refused) in [
        (damage_root as fn(&mut [u8]), false),
        (damage_position, true),
    ] {
        let dir = TempDir::new().expect("a temporary directory is created");
        let mut state = reopen_with_trees(&dir, &network, &chain.blocks[..last]);
        let originals = [
            ("orchard_note_commitment_tree", ORCHARD_FRONTIER),
            ("ironwood_note_commitment_tree", IRONWOOD_FRONTIER),
        ]
        .map(|(table, frontier)| {
            let (height, original) = note_commitment_tree_row(&state.db, table, frontier);
            let mut damaged = original.clone();
            damage_row(&mut damaged);
            damage(&state.db, table, height, damaged);
            (table, height, original)
        });

        let ((), errors) = logged_errors(|| commit(&mut state, &chain.blocks[last..]));

        assert_eq!(state.db.finalized_tip_height(), Some(chain.tip()));
        if is_refused {
            assert_eq!(errors.len(), 2, "one for each pool: {errors:?}");
            assert!(
                errors.iter().all(|error| error.contains("notes")),
                "{errors:?}"
            );
            assert_stopped(&state.db, &STORED_POOLS);
            assert_eq!(stored_rows(&state.db), [0; 3]);
        } else {
            assert_eq!(errors, Vec::<String>::new());
            assert_trees(&state.db, &chain.blocks, chain.tip());
        }

        // The node checks the format when it closes the database.
        for (table, height, original) in originals {
            damage(&state.db, table, height, original);
        }
    }
}

/// A frontier is not used if the node can't compare it with its chain.
#[test]
fn a_frontier_that_can_not_be_checked_is_refused() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    // The later blocks have notes, so the chain itself does not need the damaged rows any more.
    let last = chain.blocks.len() - 1;
    let trees = frontiers(&chain.blocks, ORCHARD_FRONTIER, IRONWOOD_FRONTIER);
    let network = network(&trees);

    let trees = [
        "orchard_note_commitment_tree",
        "ironwood_note_commitment_tree",
    ];
    for (tables, value, message) in [
        (
            trees,
            Some(vec![0xff; 8]),
            "_note_commitment_tree` is damaged",
        ),
        (
            ["hash_by_height"; 2],
            Some(vec![1; 31]),
            "`hash_by_height` is damaged",
        ),
        (["hash_by_height"; 2], None, "`hash_by_height` is missing"),
    ] {
        let dir = TempDir::new().expect("a temporary directory is created");
        let mut state = reopen_with_trees(&dir, &network, &chain.blocks[..last]);
        let rows = [
            (tables[0], ORCHARD_FRONTIER),
            (tables[1], IRONWOOD_FRONTIER),
        ];
        let originals =
            rows.map(|(table, height)| replace_row(&state.db, table, height, value.clone()));

        let ((), errors) = logged_errors(|| commit(&mut state, &chain.blocks[last..]));

        assert_eq!(errors.len(), 2, "one for each pool: {errors:?}");
        assert!(
            errors.iter().all(|error| error.contains(message)),
            "{errors:?}"
        );
        assert_stopped(&state.db, &STORED_POOLS);
        assert_eq!(stored_rows(&state.db), [0; 3]);
        assert_eq!(state.db.finalized_tip_height(), Some(chain.tip()));

        // The node checks the format when it closes the database.
        for ((table, height), original) in rows.into_iter().zip(originals) {
            replace_row(&state.db, table, height, original);
        }
    }
}

/// Notes that don't fit stop the tree at the previous block. The chain and the other tree go on.
#[test]
fn a_full_tree_does_not_stop_the_chain() {
    fn check<P: StoredRecoveryTree<DEPTH>, const DEPTH: u8>(chain: &Fixture) {
        let count = |block: &Arc<Block>| {
            let mut tree = RecoveryTree::<P, DEPTH>::default();
            tree.append_block(block).expect("the notes fit")
        };
        let end = match P::POOL {
            ShieldedPool::Orchard => index(RECOVERY_ACTIVATION),
            _ => chain.blocks.len(),
        };
        let (full, notes) = chain.blocks[..end]
            .iter()
            .map(count)
            .enumerate()
            .rfind(|(_height, notes)| *notes > 0)
            .expect("the pool has notes");
        // Leave room for one note less than the block has.
        let size = RecoveryTree::<P, DEPTH>::CAPACITY - (notes - 1);
        // The last leaf, and one node for each completed subtree beside it.
        let nodes = 1 + usize::try_from((size - 1).count_ones()).expect("a bit count fits");
        let mut encoded = size.to_le_bytes().to_vec();
        encoded.resize(encoded.len() + 32 * nodes, 7);
        let nearly_full =
            RecoveryTree::<P, DEPTH>::from_bytes(&encoded).expect("the tree is well formed");
        let previous = RecoveryTreeTip {
            height: height(full - 1),
            hash: chain.blocks[full - 1].hash(),
            frontier: None,
        };

        let config = with_recovery_trees(Config::ephemeral());
        let mut state = open(&config, &chain.state.network());
        commit(&mut state, &chain.blocks[..full]);
        store_tree(&state.db, previous, nearly_full.clone());
        commit(&mut state, &chain.blocks[full..]);

        assert_eq!(state.db.finalized_tip_height(), Some(chain.tip()));
        assert_stopped(&state.db, &[P::POOL]);
        assert_eq!(P::tip(&state.db), Some(previous.height));
        assert_eq!(P::tree(&state.db, previous.height), Some(nearly_full));
        assert_eq!(P::tree(&state.db, chain.tip()), None);
        let other_tip = match P::POOL {
            ShieldedPool::Orchard => Ironwood::tip(&state.db),
            _ => Orchard::tip(&state.db),
        };
        assert!(other_tip >= Some(Height(RECOVERY_ACTIVATION.0 - 1)));
    }

    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    check::<Orchard, _>(&chain);
    check::<Ironwood, _>(&chain);
}

/// Pruning waits until both trees have the blocks that it deletes, but not longer.
#[test]
fn pruning_waits_until_the_trees_have_the_blocks() {
    let _init_guard = zakura_test::init();
    let (chain, network) = long_chain();
    let stored = chain.blocks.len() - 6;
    let dir = TempDir::new().expect("a temporary directory is created");
    let off = config_at(dir.path());
    commit(&mut open(&off, &network), &chain.blocks[..stored]);
    let config = pruned(off, 2);

    // The third commit completes the trees. A commit decides what to prune before it adds blocks.
    let mut lowest_retained = Vec::new();
    for index in stored..chain.blocks.len() {
        let mut state = open_pruned(&config, &network);
        commit(&mut state, &chain.blocks[index..=index]);
        lowest_retained.push(state.db.lowest_retained_height().map(|height| height.0));
    }
    let end = chain.tip().0 - 1;
    assert_eq!(
        lowest_retained,
        [None, None, None, Some(end - 2), Some(end - 1), Some(end)]
    );
    let state = open_pruned(&config, &network);
    assert_trees(&state.db, &chain.blocks, chain.tip());
}

/// The node keeps a block as long as any tree needs it, and not longer.
#[test]
fn a_block_is_kept_for_every_tree_that_needs_it() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let network = chain.state.network();

    for tree_tip in [14, 20].map(Height) {
        let dir = TempDir::new().expect("a temporary directory is created");
        let off = config_at(dir.path());
        let on = with_recovery_trees(off.clone());
        let next = index(tree_tip) + 1;
        commit(&mut open(&on, &network), &chain.blocks[..next]);
        commit(&mut open(&off, &network), &chain.blocks[next..]);

        let next = Height(tree_tip.0 + 1);
        let state = open(&on, &network);
        assert!(!state.db.recovery_trees_need_blocks_below(next));
        assert!(state
            .db
            .recovery_trees_need_blocks_below(Height(next.0 + 1)));
        drop(state);
        assert!(!open(&off, &network)
            .db
            .recovery_trees_need_blocks_below(Height(next.0 + 1)));

        // One of the trees is up to date.
        let complete = Height(RECOVERY_ACTIVATION.0 - 1);
        let tip = |height: Height| RecoveryTreeTip {
            height,
            hash: chain.blocks[index(height)].hash(),
            frontier: None,
        };
        let state = open(&on, &network);
        let ironwood = tree_from_blocks::<Ironwood, IRONWOOD_DEPTH>(&chain.blocks, chain.tip());
        store_tree(&state.db, tip(chain.tip()), ironwood);
        assert!(state
            .db
            .recovery_trees_need_blocks_below(Height(next.0 + 1)));
        let orchard = tree_from_blocks::<Orchard, CLOSED_POOL_DEPTH>(&chain.blocks, complete);
        store_tree(&state.db, tip(complete), orchard);
        assert!(!state.db.recovery_trees_need_blocks_below(Height::MAX));
        let ironwood = tree_from_blocks::<Ironwood, IRONWOOD_DEPTH>(&chain.blocks, tree_tip);
        store_tree(&state.db, tip(tree_tip), ironwood);
        assert!(!state.db.recovery_trees_need_blocks_below(next));
        assert!(state
            .db
            .recovery_trees_need_blocks_below(Height(next.0 + 1)));
    }
}

/// An archive node that is switched to pruned storage during checkpoint sync deletes its old blocks
/// and stops storing new ones. Both wait for the trees, also if checkpoint sync reaches the blocks that
/// the node keeps before that, and after a restart.
#[test]
fn checkpoint_sync_drains_an_archive_after_the_trees_have_its_blocks() {
    let _init_guard = zakura_test::init();
    let (chain, network) = long_chain();
    let stored = chain.blocks.len() - 6;
    let tip = chain.tip().0;

    for (last_checkpoint, retained) in [
        // The node is far below the blocks that it keeps, so it doesn't store the last one either.
        (Height(1_000), Height(tip + 1)),
        // Only the first block is before the ones that it keeps.
        (Height(tip - 3), Height(tip - 1)),
    ] {
        let dir = TempDir::new().expect("a temporary directory is created");
        let off = config_at(dir.path());
        commit(&mut open(&off, &network), &chain.blocks[..stored]);
        let config = pruned(off, 2);
        let open = || {
            open_pruned(&config, &network)
                .with_checkpoint_raw_tx_retention(last_checkpoint, &config)
        };

        let mut state = open();
        commit(&mut state, &chain.blocks[stored..=stored]);
        assert_eq!(state.db.lowest_retained_height(), Some(Height(1)));
        assert!(state.has_checkpoint_raw_tx_archive_backlog());
        for index in stored + 1..chain.blocks.len() {
            drop(state);
            state = open();
            commit(&mut state, &chain.blocks[index..=index]);
        }

        assert_eq!(state.db.lowest_retained_height(), Some(retained));
        assert!(!state.has_checkpoint_raw_tx_archive_backlog());
        assert!(!state
            .db
            .raw_transactions_exist_in_range(Height(1), retained));
        assert_trees(&state.db, &chain.blocks, chain.tip());
    }
}

/// Rolling back removes the blocks above the target from the Ironwood tree. An Orchard tree that has
/// such blocks is removed, because its earlier states are not stored. A tree is also removed if it is cut
/// below its frontier. The next block completes both again.
#[test]
fn the_trees_follow_a_rollback() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();

    for (trees, ironwood_start) in [
        (HardcodedRecoveryTrees::NONE, Height(11)),
        (
            frontiers(&chain.blocks, ORCHARD_FRONTIER, IRONWOOD_FRONTIER),
            IRONWOOD_FRONTIER,
        ),
    ] {
        let network = network(&trees);
        for target in (10..chain.tip().0).map(Height) {
            let dir = TempDir::new().expect("a temporary directory is created");
            let config = with_recovery_trees(config_at(dir.path()));
            commit(&mut open(&config, &network), &chain.blocks);

            roll_back(&config, &network, target);

            let mut state = open(&config, &network);
            let orchard = expected_blocks(&network, ShieldedPool::Orchard, chain.tip())
                .filter(|(_, last)| *last <= target);
            assert_tree::<Orchard, _>(&state.db, &chain.blocks, orchard);
            let ironwood = (target >= ironwood_start).then_some((ironwood_start, target));
            assert_tree::<Ironwood, _>(&state.db, &chain.blocks, ironwood);

            let next = index(target) + 1;
            commit(&mut state, &chain.blocks[next..=next]);
            assert_trees(&state.db, &chain.blocks, height(next));
            commit(&mut state, &chain.blocks[next + 1..]);
            assert_trees(&state.db, &chain.blocks, chain.tip());
        }
    }
}

/// A rollback only changes a tree that has blocks above its target, even if this release can't use that
/// tree or the node no longer builds it.
#[test]
fn a_rollback_keeps_a_tree_below_its_target() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let own = network(&HardcodedRecoveryTrees::NONE);
    let newer = network(&frontiers(&chain.blocks, Height(22), IRONWOOD_FRONTIER));
    let stop = Height(20);

    for (network, has_option) in [(&newer, true), (&own, false)] {
        let dir = TempDir::new().expect("a temporary directory is created");
        let off = config_at(dir.path());
        let on = with_recovery_trees(off.clone());
        commit(&mut open(&on, &own), &chain.blocks[..=index(stop)]);
        commit(&mut open(&off, &own), &chain.blocks[index(stop) + 1..]);
        let config = if has_option { &on } else { &off };

        for target in [Height(stop.0 + 1), stop] {
            roll_back(config, network, target);
            assert_trees(&open_read_only(&on, &own), &chain.blocks, stop);
        }
        roll_back(config, network, Height(stop.0 - 1));
        assert_eq!(Orchard::tip(&open_read_only(&on, &own)), None);

        // The next block continues or replaces what is left.
        let mut state = open(&on, network);
        commit(&mut state, &chain.blocks[index(stop)..]);
        assert_trees(&state.db, &chain.blocks, chain.tip());
    }
}

/// A node that is rolled back below the frontier of a new release waits for the frontier, and does not
/// keep any blocks for it.
#[test]
fn a_node_below_its_frontier_waits_for_it() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let network = network(&frontiers(&chain.blocks, Height(22), IRONWOOD_FRONTIER));
    let target = Height(20);
    let earlier = Height(target.0 - 2);

    for old in [
        HardcodedRecoveryTrees::NONE,
        frontiers(&chain.blocks, earlier, earlier),
    ] {
        let dir = TempDir::new().expect("a temporary directory is created");
        let config = with_recovery_trees(config_at(dir.path()));
        commit(&mut open(&config, &self::network(&old)), &chain.blocks);

        roll_back(&config, &network, target);
        let mut state = open_pruned(&pruned(config, 2), &network);
        for index in index(target) + 1..chain.blocks.len() {
            commit(&mut state, &chain.blocks[index..=index]);
            let tip = height(index);
            let expected = expected_blocks(&network, ShieldedPool::Orchard, tip);
            assert_tree::<Orchard, _>(&state.db, &chain.blocks, expected);
            let expected = expected_blocks(&network, ShieldedPool::Ironwood, tip);
            assert_eq!(Ironwood::tip(&state.db), expected.map(|(_, last)| last));
            assert_eq!(
                state.db.lowest_retained_height(),
                Some(Height(tip.0 - 1)),
                "pruning does not wait"
            );
        }
        assert_stopped(&state.db, &[]);
        assert_trees(&state.db, &chain.blocks, chain.tip());
    }
}

/// A stored tree only counts if it started where this release says and has no block after its end. The
/// next block replaces any other tree and all of its rows, and starts over from there.
#[test]
fn a_tree_from_another_start_is_replaced() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let blocks = &chain.blocks;
    let last = blocks.len() - 1;
    let activation = Some(RECOVERY_ACTIVATION);
    let none = HardcodedRecoveryTrees::NONE;
    let right = frontiers(blocks, ORCHARD_FRONTIER, IRONWOOD_FRONTIER);
    let wrong = wrong_frontiers(blocks);
    let earlier = frontiers(blocks, Height(16), Height(20));
    let later = frontiers(blocks, Height(20), Height(23));

    for (old, new, orchard_only) in [
        // A wrong frontier is corrected at the same height, or with another one.
        ((activation, &wrong), (activation, &right), false),
        ((activation, &wrong), (activation, &earlier), false),
        ((activation, &wrong), (activation, &later), false),
        ((activation, &wrong), (activation, &none), false),
        // Right frontiers move, or are added or removed.
        ((activation, &right), (activation, &later), false),
        ((activation, &none), (activation, &right), false),
        ((activation, &right), (activation, &none), false),
        // Recovery activates earlier, so the Orchard tree has notes that don't belong in it.
        ((activation, &none), (Some(Height(23)), &none), true),
        ((activation, &right), (Some(Height(22)), &right), true),
    ] {
        let old = network_with(old.0, old.1.clone());
        let new = network_with(new.0, new.1.clone());
        let dir = TempDir::new().expect("a temporary directory is created");
        let config = with_recovery_trees(config_at(dir.path()));
        commit(&mut open(&config, &old), &blocks[..last]);

        let mut state = open(&config, &new);
        assert_eq!(Orchard::tip(&state.db), None);
        assert_eq!(Ironwood::tip(&state.db).is_some(), orchard_only);
        assert!(state.db.recovery_trees_need_blocks_below(chain.tip()));
        commit(&mut state, &blocks[last..]);
        assert_trees(&state.db, blocks, chain.tip());
    }
}

/// A version that doesn't know the trees can roll the chain back and follow another one. The trees of
/// the abandoned chain are not used, although this chain has grown past them.
#[test]
fn a_tree_from_another_chain_is_replaced() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let network = chain.state.network();
    let last = chain.blocks.len() - 1;
    let dir = TempDir::new().expect("a temporary directory is created");
    let config = with_recovery_trees(config_at(dir.path()));
    commit(&mut open(&config, &network), &chain.blocks[..last]);
    {
        // The same heights as in this chain, with another block.
        let db = open_unchecked_db(&config, &network);
        let (orchard, ironwood) = (stored(&db), stored(&db));
        let hash = Hash([1; 32]);
        let RecoveryTreeWithTip::<Orchard, CLOSED_POOL_DEPTH> { tip, tree } = orchard;
        store_tree(&db, RecoveryTreeTip { hash, ..tip }, tree);
        let RecoveryTreeWithTip::<Ironwood, IRONWOOD_DEPTH> { tip, tree } = ironwood;
        store_tree(&db, RecoveryTreeTip { hash, ..tip }, tree);
        assert_no_tree_is_used(&db);
    }

    let mut state = open(&config, &network);
    commit(&mut state, &chain.blocks[last..]);
    assert_trees(&state.db, &chain.blocks, chain.tip());
}

fn stored<P: RecoveryPool, const DEPTH: u8>(db: &ZakuraDb) -> RecoveryTreeWithTip<P, DEPTH> {
    db.stored_recovery_tree()
        .expect("the database is readable")
        .expect("the tree is stored")
}

/// There can be a row for every block of a replaced tree, so the block writer deletes them without
/// reading them. A damaged row shows that, because reading it panics.
#[test]
fn a_replaced_tree_is_not_read() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let last = chain.blocks.len() - 1;
    let dir = TempDir::new().expect("a temporary directory is created");
    let config = with_recovery_trees(config_at(dir.path()));
    let mut state = open(&config, &network(&wrong_frontiers(&chain.blocks)));
    commit(&mut state, &chain.blocks[..last]);
    let rows = state
        .db
        .db()
        .cf_handle(IRONWOOD_RECOVERY_TREE)
        .expect("the column family exists");
    let mut batch = DiskWriteBatch::new();
    // The last row that is possible is outside a range that ends with it.
    for height in [IRONWOOD_FRONTIER, MAX_ON_DISK_HEIGHT] {
        batch.zs_insert(&rows, height, RawBytes::new_raw_bytes(vec![1]));
    }
    state
        .db
        .write_batch(batch)
        .expect("damaging the rows succeeds");
    drop(state);

    let right = frontiers(&chain.blocks, ORCHARD_FRONTIER, IRONWOOD_FRONTIER);
    let mut state = open(&config, &network(&right));
    commit(&mut state, &chain.blocks[last..]);
    assert_trees(&state.db, &chain.blocks, chain.tip());
}

/// Replaces the stored value at `key`.
pub(super) fn damage(
    db: &ZakuraDb,
    column_family: &str,
    key: impl IntoDisk + fmt::Debug,
    value: Vec<u8>,
) {
    let rows = db
        .db()
        .cf_handle(column_family)
        .expect("the column family exists");
    let mut batch = DiskWriteBatch::new();
    batch.zs_insert(&rows, key, RawBytes::new_raw_bytes(value));
    db.write_batch(batch).expect("damaging the row succeeds");
}

/// Stored trees that can't be used: one is too short, one lacks hashes, and one has the name of another tree
/// construction.
fn damaged_trees(db: &ZakuraDb, pool: ShieldedPool) -> [Vec<u8>; 3] {
    let mut bytes = match pool {
        ShieldedPool::Orchard => stored::<Orchard, CLOSED_POOL_DEPTH>(db).to_bytes(),
        _ => stored::<Ironwood, IRONWOOD_DEPTH>(db).to_bytes(),
    };
    let mut renamed = bytes.clone();
    renamed[0] ^= 1;
    bytes.truncate(bytes.len() - 32);
    [vec![1], bytes, renamed]
}

/// A tree that can't be decoded, or that another version hashed differently, counts as missing. The next
/// block replaces it, or stops it if the node lacks the blocks for that.
#[test]
fn a_damaged_tree_does_not_stop_the_chain() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let next = chain.blocks.len() - 1;
    let network = chain.state.network();

    for pool in STORED_POOLS {
        for (kind, is_body_missing) in [(0, false), (1, false), (2, false), (0, true)] {
            let mut state = open(&with_recovery_trees(Config::ephemeral()), &network);
            commit(&mut state, &chain.blocks[..next]);
            let tag = match pool {
                ShieldedPool::Orchard => Orchard::TAG,
                _ => Ironwood::TAG,
            };
            let value = damaged_trees(&state.db, pool)[kind].clone();
            let key = RawBytes::new_raw_bytes(tag.to_vec());
            damage(&state.db, LATEST_RECOVERY_TREE, key, value);
            state.db.report_recovery_trees();
            let tip = height(next - 1);
            match pool {
                ShieldedPool::Orchard => assert_eq!(Orchard::tree(&state.db, tip), None),
                _ => assert_eq!(Ironwood::tree(&state.db, tip), None),
            }

            if is_body_missing {
                // Both trees need this block.
                delete_body(&state.db, Height(12));
                commit(&mut state, &chain.blocks[next..]);
                assert_stopped(&state.db, &[pool]);
            } else {
                commit(&mut state, &chain.blocks[next..]);
                assert_stopped(&state.db, &[]);
                assert_trees(&state.db, &chain.blocks, chain.tip());
            }
            assert_eq!(state.db.finalized_tip_height(), Some(chain.tip()));
        }
    }
}

/// A rollback also works if a stored tree can't be decoded. No root of a removed block stays behind.
#[test]
fn a_rollback_goes_past_a_damaged_tree() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let network = chain.state.network();
    let target = Height(chain.tip().0 - 3);
    let orchard = RawBytes::new_raw_bytes(Orchard::TAG.to_vec());
    let ironwood = RawBytes::new_raw_bytes(Ironwood::TAG.to_vec());

    // The latest trees, all Ironwood trees above the target, and all of them up to it.
    let damages: [&dyn Fn(&ZakuraDb); 4] = [
        &|db| damage(db, LATEST_RECOVERY_TREE, &orchard, vec![1]),
        &|db| damage(db, LATEST_RECOVERY_TREE, &ironwood, vec![1]),
        &|db| {
            for height in (target.0 + 1..=chain.tip().0).map(Height) {
                damage(db, IRONWOOD_RECOVERY_TREE, height, vec![1]);
            }
        },
        &|db| {
            for height in (11..=target.0).map(Height) {
                damage(db, IRONWOOD_RECOVERY_TREE, height, vec![1]);
            }
        },
    ];
    for (case, damage) in damages.into_iter().enumerate() {
        let dir = TempDir::new().expect("a temporary directory is created");
        let config = with_recovery_trees(config_at(dir.path()));
        let mut state = open(&config, &network);
        commit(&mut state, &chain.blocks);
        damage(&state.db);
        assert_eq!(state.db.finalized_tip_height(), Some(chain.tip()));
        drop(state);

        roll_back(&config, &network, target);

        let mut state = open(&config, &network);
        let ironwood_tip = [Some(target), None, Some(target), None][case];
        assert_eq!(Ironwood::tip(&state.db), ironwood_tip, "case {case}");
        if ironwood_tip.is_some() {
            let blocks = expected_blocks(&network, ShieldedPool::Ironwood, target);
            assert_tree::<Ironwood, _>(&state.db, &chain.blocks, blocks);
        }
        commit(&mut state, &chain.blocks[index(target) + 1..]);
        assert_trees(&state.db, &chain.blocks, chain.tip());
    }
}

/// A rollback fails if it can't read the earlier trees. It must not take that for a tree without them, and
/// delete everything. The preview fails in the same way.
#[test]
fn a_rollback_keeps_trees_that_it_can_not_read() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let network = chain.state.network();
    let dir = TempDir::new().expect("a temporary directory is created");
    let config = with_recovery_trees(config_at(dir.path()));
    let mut state = open(&config, &network);
    commit(&mut state, &chain.blocks);
    let rows = stored_rows(&state.db);
    write_files_of(&state.db, IRONWOOD_RECOVERY_TREE);
    // Damage only the rows. A read-only database ignores a file that it can't open.
    let files = state.db.live_sst_paths_for_test(IRONWOOD_RECOVERY_TREE);
    let flip_first_byte = || {
        for path in &files {
            let mut bytes = std::fs::read(path).expect("the database file is readable");
            bytes[0] ^= 0xff;
            std::fs::write(path, bytes).expect("the database file is writable");
        }
    };
    drop(state);
    flip_first_byte();

    let options = RollbackFinalizedStateOptions {
        target_height: Height(12),
        keep_rolled_back_blocks: false,
        max_checkpoint_height: None,
    };
    for result in [
        preview_rollback_finalized_state(config.clone(), &network, options.clone()),
        rollback_finalized_state(config.clone(), &network, options),
    ] {
        let error = result.expect_err("the trees can't be read").to_string();
        // It says what is wrong, and what to do.
        assert!(
            error.contains("the state database can't be read"),
            "{error}"
        );
        assert!(error.contains("sync again"), "{error}");
    }

    // This repairs them.
    flip_first_byte();
    let state = open(&config, &network);
    assert_eq!(stored_rows(&state.db), rows);
    assert_trees(&state.db, &chain.blocks, chain.tip());
}

/// A frontier can come before the first note. It has no root, and so does every block until that note. The
/// node continues it like any other.
#[test]
fn a_frontier_without_notes_is_continued() {
    let _init_guard = zakura_test::init();
    let generated = network_with(None, HardcodedRecoveryTrees::NONE);
    let blocks =
        Fixture::generate_chain_on(&generated, &Config::ephemeral(), 14, &[0, 0, 2, 0, 1]).blocks;
    let first = Height(12);
    let trees = HardcodedRecoveryTrees {
        ironwood: Some(frontier::<Ironwood, IRONWOOD_DEPTH>(&blocks, first)),
        ..HardcodedRecoveryTrees::NONE
    };
    let end = trees.root(ShieldedPool::Ironwood).expect("it was just set");
    assert_eq!((end.notes, end.root), (0, None));

    for trees in [HardcodedRecoveryTrees::NONE, trees] {
        let network = network_with(None, trees);
        let dir = TempDir::new().expect("a temporary directory is created");
        let config = with_recovery_trees(config_at(dir.path()));
        for (index, block) in blocks.iter().enumerate() {
            let mut state = open(&config, &network);
            commit(&mut state, slice::from_ref(block));
            assert_trees(&state.db, &blocks, height(index));
        }
    }
}

/// If a node lacks the first block to start over, it keeps the tree that it can't use for a later release.
#[test]
fn a_tree_stays_if_the_node_can_not_start_over() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let last = chain.blocks.len() - 1;
    let right = frontiers(&chain.blocks, ORCHARD_FRONTIER, IRONWOOD_FRONTIER);
    let with_frontiers = network(&right);
    let without = network(&HardcodedRecoveryTrees::NONE);

    for (old, new, missing) in [
        (&with_frontiers, &without, 1..ORCHARD_FRONTIER.0),
        // The first blocks after the frontiers.
        (&without, &with_frontiers, 19..23),
    ] {
        let dir = TempDir::new().expect("a temporary directory is created");
        let config = with_recovery_trees(config_at(dir.path()));
        let mut state = open(&config, old);
        commit(&mut state, &chain.blocks[..last]);
        for height in missing {
            delete_body(&state.db, Height(height));
        }
        let rows = stored_rows(&state.db);
        drop(state);

        let config = pruned(config, 1_000);
        let mut state = open_pruned(&config, new);
        commit(&mut state, &chain.blocks[last..]);
        assert_stopped(&state.db, &STORED_POOLS);
        assert_no_tree_is_used(&state.db);
        assert_eq!(stored_rows(&state.db), rows);
        drop(state);

        let state = open_pruned(&config, old);
        assert_eq!(Orchard::tip(&state.db), Some(Height(23)));
        assert_eq!(Ironwood::tip(&state.db), chain.tip().previous().ok());
    }
}

/// A frontier that can't be right is not used. The node follows the chain without that tree, and does
/// not keep blocks for it.
#[test]
fn a_frontier_that_does_not_fit_the_chain_is_refused() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let right = frontiers(&chain.blocks, ORCHARD_FRONTIER, IRONWOOD_FRONTIER);
    let with_ends = |change: fn(&mut RecoveryRoot)| {
        let mut values = right.clone();
        for frontier in [&mut values.orchard, &mut values.ironwood] {
            change(&mut frontier.as_mut().expect("there is a frontier").end);
        }
        values
    };
    // Well-formed trees of earlier blocks, so with other note counts.
    let mut other_notes = frontiers(&chain.blocks, Height(14), Height(20));
    for (other, right) in [
        (&mut other_notes.orchard, &right.orchard),
        (&mut other_notes.ironwood, &right.ironwood),
    ] {
        let other = &mut other.as_mut().expect("there is a frontier").end;
        let right = &right.as_ref().expect("there is a frontier").end;
        assert_ne!(other.notes, right.notes, "no notes to test with");
        (other.height, other.hash) = (right.height, right.hash);
    }

    for (values, message) in [
        (with_ends(|end| end.root = Some([1; 32])), "is malformed"),
        (with_ends(|end| end.hash = Hash([1; 32])), "is for block"),
        (other_notes, "but the note commitment tree has"),
        // Every pool activates after this.
        (
            with_ends(|end| end.height = Height(2)),
            "but the pool activates at",
        ),
    ] {
        let network = network(&values);
        let (state, errors) = logged_errors(|| {
            let mut state = open_pruned(&pruned(Config::ephemeral(), 2), &network);
            commit(&mut state, &chain.blocks);
            state
        });

        assert_eq!(errors.len(), 2, "one for each pool: {errors:?}");
        assert!(
            errors.iter().all(|error| error.contains(message)),
            "{errors:?}"
        );
        assert_eq!(state.db.finalized_tip_height(), Some(chain.tip()));
        let retained = Height(chain.tip().0 - 1);
        assert_eq!(state.db.lowest_retained_height(), Some(retained));
        assert_stopped(&state.db, &STORED_POOLS);
        assert_no_tree_is_used(&state.db);
        assert_eq!(stored_rows(&state.db), [0; 3]);
    }
}

/// Recovery can't activate at or below a frontier. It does not end the Ironwood tree, but nodes need every
/// Ironwood root from the last block before the activation on.
#[test]
fn recovery_activates_above_the_frontiers() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let trees = frontiers(&chain.blocks, ORCHARD_FRONTIER, IRONWOOD_FRONTIER);

    for (activation, refused) in [
        (15, &STORED_POOLS[..]),
        (18, &STORED_POOLS),
        (19, &[ShieldedPool::Ironwood]),
        (21, &[ShieldedPool::Ironwood]),
        (22, &[]),
    ] {
        let network = network_with(Some(Height(activation)), trees.clone());
        let mut state = open(&with_recovery_trees(Config::ephemeral()), &network);
        let ((), errors) = logged_errors(|| commit(&mut state, &chain.blocks));

        assert_eq!(errors.len(), refused.len(), "{errors:?}");
        for pool in refused {
            let (height, pool_activation) = match pool {
                ShieldedPool::Orchard => (18, 7),
                _ => (21, 11),
            };
            let message = format!(
                "the hardcoded {pool} recovery tree ends at height {height}, but the pool activates at \
                 {pool_activation} and recovery activates at {activation}"
            );
            assert!(
                errors.iter().any(|error| error.contains(&message)),
                "{errors:?}"
            );
        }
        assert_stopped(&state.db, refused);
        let orchard = (!refused.contains(&ShieldedPool::Orchard))
            .then_some((ORCHARD_FRONTIER, Height(activation - 1)));
        assert_tree::<Orchard, _>(&state.db, &chain.blocks, orchard);
        let ironwood = refused
            .is_empty()
            .then_some((IRONWOOD_FRONTIER, chain.tip()));
        assert_tree::<Ironwood, _>(&state.db, &chain.blocks, ironwood);
    }
}

/// The metrics never say that a tree has a block that is not stored yet. The Orchard tree is ready when
/// it has the last block before recovery activates, and stays so.
#[test]
fn metrics_follow_the_trees() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let last_orchard = RECOVERY_ACTIVATION.0 - 1;
    let config = with_recovery_trees(Config::ephemeral());
    let mut state = open(&config, &chain.state.network());
    let recorder = GaugeRecorder::default();

    metrics::with_local_recorder(&recorder, || {
        for (height, block) in (0_u32..).zip(&chain.blocks) {
            let check = |height: u32| {
                if height >= 11 {
                    let orchard = recorder.tree(ShieldedPool::Orchard);
                    assert_eq!(orchard, tree_metrics(height.min(last_orchard), 0));
                    let ironwood = recorder.tree(ShieldedPool::Ironwood);
                    assert_eq!(ironwood, tree_metrics(height, 0));
                }
            };
            state
                .commit_finalized_direct_with(
                    CheckpointVerifiedBlock::from(block.clone()).into(),
                    None,
                    None,
                    "recovery tree test",
                    |db, batch, _proof| {
                        check(height.saturating_sub(1));
                        db.write_batch(batch).expect("writing the block succeeds");
                        Ok(())
                    },
                )
                .expect("the block is a valid child of the tip");
            check(height);
        }
    });
}

/// A node reports its trees when it starts, before the next block. A tree without blocks lacks only the
/// ones that belong in it.
#[test]
fn metrics_show_the_trees_when_a_node_starts() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let blocks = &chain.blocks;
    let tip = chain.tip().0;
    let last_orchard = RECOVERY_ACTIVATION.0 - 1;
    let network = chain.state.network();
    let metrics_after_opening = |config: &Config, network: &Network| {
        let recorder = GaugeRecorder::default();
        metrics::with_local_recorder(&recorder, || drop(open(config, network)));
        STORED_POOLS.map(|pool| recorder.tree(pool))
    };

    // The trees stopped after this many blocks.
    for (with_trees, expected) in [
        (
            0,
            [
                tree_metrics(0, last_orchard - 7 + 1),
                tree_metrics(0, tip - 11 + 1),
            ],
        ),
        (
            index(RECOVERY_ACTIVATION) - 1,
            [
                tree_metrics(last_orchard - 1, 1),
                tree_metrics(last_orchard - 1, tip - last_orchard + 1),
            ],
        ),
    ] {
        let dir = TempDir::new().expect("a temporary directory is created");
        let off = config_at(dir.path());
        let on = with_recovery_trees(off.clone());
        commit(&mut open(&on, &network), &blocks[..with_trees]);
        commit(&mut open(&off, &network), &blocks[with_trees..]);

        assert_eq!(metrics_after_opening(&off, &network), [[None; 3]; 2]);
        assert_eq!(metrics_after_opening(&on, &network), expected);

        // A node below its frontier waits for it, and is not behind. It does not check the frontier yet.
        let mut above = frontiers(blocks, ORCHARD_FRONTIER, chain.tip());
        let ironwood = above.ironwood.as_mut().expect("there is a frontier");
        ironwood.end.height = Height(tip + 1);
        let above = self::network(&above);
        let [orchard, ironwood] = metrics_after_opening(&on, &above);
        assert_eq!(orchard, tree_metrics(0, last_orchard - ORCHARD_FRONTIER.0));
        assert_eq!(ironwood, [Some(0.0); 3]);
    }
}

/// A read-only node can open a database from a version that doesn't know the trees. It also changes
/// nothing in the database of the node that it follows.
#[test]
fn a_read_only_node_needs_no_trees() {
    let _init_guard = zakura_test::init();
    let network = network(&HardcodedRecoveryTrees::NONE);
    let dir = TempDir::new().expect("a temporary directory is created");
    let config = with_recovery_trees(config_at(dir.path()));
    drop(create_db_without_the_trees(&config, &network));
    assert_no_tree_is_used(&open_read_only(&config, &network));

    let chain = chain_past_recovery_activation();
    let dir = TempDir::new().expect("a temporary directory is created");
    let off = config_at(dir.path());
    commit(&mut open(&off, &network), &chain.blocks);
    let on = with_recovery_trees(off);
    let state = FinalizedState::new_with_debug(&on, &network, true, true)
        .expect("a read-only database opens");
    assert_eq!(stored_rows(&state.db), [0; 3]);
}

/// A block at the last height that fits in the database is added like any other.
#[test]
fn the_last_stored_height_is_added() {
    let _init_guard = zakura_test::init();
    // The database holds nothing below this block, which the format checks would refuse.
    let state = FinalizedState::new_with_debug(
        &Config::ephemeral(),
        &network(&HardcodedRecoveryTrees::NONE),
        true,
        false,
    )
    .expect("the disposable database opens");
    let last = MAX_ON_DISK_HEIGHT;
    let address = Address::from_script_hash(state.network().kind(), [0; 20]);
    let coinbase = coinbase_tx(last, Amount::zero(), &address);
    let first_transaction = TransactionLocation::min_for_height(last);
    let raw = RawBytes::new_raw_bytes(coinbase.as_bytes());
    plant_tx_by_loc_row(&state.db, first_transaction, raw);
    let hashes = state
        .db
        .db()
        .cf_handle("hash_by_height")
        .expect("the column family exists");
    let mut batch = DiskWriteBatch::new();
    batch.zs_insert(&hashes, last, Hash([1; 32]));
    state.db.write_batch(batch).expect("the hash is stored");

    let mut added = Vec::new();
    append_stored_blocks(
        &state.db,
        &mut IronwoodRecoveryTree::default(),
        last..Height(last.0 + 1),
        |height, hash, _tree, _is_changed| added.push((height, hash)),
    )
    .expect("the block is stored");
    assert_eq!(added, [(last, Hash([1; 32]))]);
}

/// Creates a database like a version of the node that doesn't know the trees, which has no column
/// families for them.
pub(super) fn create_db_without_the_trees(config: &Config, network: &Network) -> ZakuraDb {
    let recovery_families = [
        LATEST_RECOVERY_TREE,
        IRONWOOD_RECOVERY_TREE,
        IRONWOOD_RECOVERY_ANCHORS,
    ];
    let older = STATE_COLUMN_FAMILIES_IN_CODE
        .iter()
        .copied()
        .filter(|name| !recovery_families.contains(name))
        .collect();
    let db = open_db(config, network, older, false);
    db.update_format_version_on_disk(&state_database_format_version_in_code())
        .expect("the test can write the version file");
    db
}

/// Opens an existing database like a process that follows a running node.
pub(super) fn open_read_only(config: &Config, network: &Network) -> ZakuraDb {
    open_db(
        config,
        network,
        STATE_COLUMN_FAMILIES_IN_CODE.to_vec(),
        true,
    )
}

fn open_db(
    config: &Config,
    network: &Network,
    column_families: Vec<&str>,
    read_only: bool,
) -> ZakuraDb {
    ZakuraDb::new(
        config,
        STATE_DATABASE_KIND,
        &state_database_format_version_in_code(),
        network,
        true,
        column_families.into_iter().map(ToString::to_string),
        read_only,
    )
    .expect("the database opens")
}

pub(super) fn roll_back(config: &Config, network: &Network, target_height: Height) {
    rollback_finalized_state(
        config.clone(),
        network,
        RollbackFinalizedStateOptions {
            target_height,
            keep_rolled_back_blocks: false,
            max_checkpoint_height: None,
        },
    )
    .expect("the rollback succeeds");
}

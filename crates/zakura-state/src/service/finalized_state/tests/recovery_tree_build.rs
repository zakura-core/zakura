//! Tests for building recovery trees from stored blocks.

use std::{error::Error, iter, num::NonZeroU32, sync::Arc};

use proptest::{
    strategy::{Strategy, ValueTree},
    test_runner::TestRunner,
};
use tempfile::TempDir;

use zakura_chain::{
    amount::Amount,
    block::{self, Block, Height},
    parameters::{
        testnet::{
            self, ConfiguredActivationHeights, ConfiguredCheckpoints, ParametersBuilder,
            RegtestParameters,
        },
        HardcodedRecoveryTrees, Network, RecoveryFrontier, RecoveryRoot,
    },
    recovery_tree::{
        Ironwood, IronwoodRecoveryTree, Node, Orchard, OrchardRecoveryTree, RecoveryPool,
        RecoveryTree, RecoveryTreeDecodeError, RecoveryTreeError, Sapling, SaplingRecoveryTree,
        CLOSED_POOL_DEPTH, IRONWOOD_DEPTH, RECOVERY_TREE_CONSTRUCTION,
    },
    shielded_pool::ShieldedPool,
    transaction::Transaction,
    transparent::Address,
};

use super::{
    recovery_tree::{damage_position, damage_root, note_commitment_tree_row, replace_row},
    rollback::{
        child_block_with_history_commitment, coinbase_tx, config_at, ironwood_v6_tx,
        open_unchecked_db,
    },
};
use crate::{
    request::CheckpointVerifiedBlock,
    service::finalized_state::{
        disk_db::WriteDisk,
        recovery_tree_stored_blocks::{stored_blocks, RecoveryTreeBlockError},
        vct_fast_sync_fixture::{valid_commitment_chain_strategy, VctFastSyncedChain},
        zakura_db::block::{StoredRowError, StoredTransactionsError},
        DiskWriteBatch, FinalizedState, RawBytes, RecoveryPathReport, RecoveryTreeBuildError,
        RecoveryTreeBuilder, RecoveryTreeOmission, RecoveryTreeReport, RecoveryTreeSnapshot,
        SavedRecoveryTree, ZakuraDb, MAX_ON_DISK_HEIGHT,
    },
    Config, TransactionLocation,
};

/// A database whose blocks create notes in every pool.
pub(super) struct Fixture {
    pub(super) state: FinalizedState,
    pub(super) blocks: Vec<Arc<Block>>,
}

impl Fixture {
    pub(super) fn generate() -> Self {
        Self::generate_in(&Config::ephemeral())
    }

    fn generate_in(config: &Config) -> Self {
        Self::generate_chain(config, 11, &[2, 3, 0, 1])
    }

    pub(super) fn generate_chain(
        config: &Config,
        blocks_without_notes: usize,
        note_counts: &[usize],
    ) -> Self {
        Self::generate_chain_on(
            &all_pools_network(),
            config,
            blocks_without_notes,
            note_counts,
        )
    }

    /// Generates a chain with notes in every pool on `network`, which must have the activation
    /// heights of [`all_pools_network`].
    ///
    /// The blocks ignore the heights at which pools close. The state does not check that rule.
    pub(super) fn generate_chain_on(
        network: &Network,
        config: &Config,
        blocks_without_notes: usize,
        note_counts: &[usize],
    ) -> Self {
        let state = FinalizedState::new(config, network).expect("opening a new database succeeds");
        let mut fixture = Self {
            state,
            blocks: Vec::new(),
        };

        // The empty-tree tests need an active Orchard block before the first note.
        let activation = all_pools_activation_heights()
            .nu5
            .expect("Orchard activates");
        let blocks = valid_commitment_chain_strategy(network, blocks_without_notes)
            .prop_filter("Orchard starts without notes", move |blocks| {
                blocks
                    .get(index(Height(activation)))
                    .is_none_or(|block| block.orchard_note_commitments().next().is_none())
            })
            .new_tree(&mut TestRunner::deterministic())
            .expect("the fixture chain starts with an empty Orchard tree")
            .current();
        for block in blocks {
            fixture.commit(block);
        }
        // The generated transactions have no Ironwood notes, so add blocks that do. They all have an
        // Orchard note too.
        for &note_count in note_counts {
            let height = Height(fixture.tip().0 + 1);
            let transactions = iter::once(coinbase_tx(
                height,
                Amount::zero(),
                &Address::from_script_hash(network.kind(), [0; 20]),
            ))
            .chain(iter::once(orchard_tx(height)))
            .chain(iter::repeat_with(|| ironwood_v6_tx(height).0).take(note_count))
            .collect();
            let block = child_block_with_history_commitment(
                fixture.blocks.last().expect("the chain is not empty"),
                transactions,
                network,
                &fixture.state.db.history_tree(),
            );
            fixture.commit(block);
        }

        fixture
    }

    /// Commits the same blocks to another database.
    fn copy(&self) -> Self {
        let state = FinalizedState::new(&Config::ephemeral(), &all_pools_network())
            .expect("opening a new database succeeds");
        let mut copy = Self {
            state,
            blocks: Vec::new(),
        };
        for block in &self.blocks {
            copy.commit(block.clone());
        }
        copy
    }

    pub(super) fn commit(&mut self, block: Arc<Block>) {
        self.state
            .commit_finalized_direct(
                CheckpointVerifiedBlock::from(block.clone()).into(),
                None,
                None,
                "recovery tree test",
            )
            .expect("the block is a valid child of the tip");
        // Without this, the heights that are in static files would depend on the timing.
        self.state.static_file_mover.wait();
        self.blocks.push(block);
    }

    /// Deletes the body of the transaction at `index` in the block at `height`.
    fn delete_transaction(&self, height: Height, index: u16) {
        let tx_by_loc = self
            .state
            .db
            .db()
            .cf_handle("tx_by_loc")
            .expect("the column family exists");
        let mut batch = DiskWriteBatch::new();
        batch.zs_delete(&tx_by_loc, TransactionLocation::from_index(height, index));
        self.state
            .db
            .write_batch(batch)
            .expect("deleting a transaction succeeds");
    }

    fn db(&self) -> ZakuraDb {
        self.state.db.clone()
    }

    pub(super) fn tip(&self) -> Height {
        self.state
            .db
            .finalized_tip_height()
            .expect("the fixture has blocks")
    }

    /// Builds every pool up to `height` without stopping.
    fn build(&self, height: Height) -> RecoveryTreeBuilder {
        RecoveryTreeBuilder::new(self.db(), &ShieldedPool::ALL, None)
            .expect("every pool is active")
            .build_to(height)
            .expect("every block is stored")
    }
}

/// Returns a transaction with one Orchard Action.
fn orchard_tx(expiry_height: Height) -> Arc<Transaction> {
    let (mut transaction, _nullifier) = ironwood_v6_tx(expiry_height);
    let Transaction::V6 {
        orchard_shielded_data,
        ironwood_shielded_data,
        ..
    } = Arc::make_mut(&mut transaction)
    else {
        panic!("the transaction has version 6");
    };
    // Both pools have the same Actions.
    *orchard_shielded_data = ironwood_shielded_data.take().map(Box::new);
    transaction
}

/// Creates a database in `dir`, and opens it again without the format checks, so that a test can damage it.
fn unchecked_db_in(dir: &TempDir) -> (Config, ZakuraDb) {
    let config = config_at(dir.path());
    drop(Fixture::generate_in(&config));
    let db = open_unchecked_db(&config, &all_pools_network());
    (config, db)
}

/// Writes the rows of `family` to database files.
pub(super) fn write_files_of(db: &ZakuraDb, family: &str) {
    let handle = db.db().cf_handle(family).expect("the column family exists");
    let [first, last] = [vec![], vec![0xff; 64]].map(RawBytes::new_raw_bytes);
    db.db().zs_compact_range(&handle, first, last);
    assert!(!db.live_sst_paths_for_test(family).is_empty());
}

/// Damages the files of `family`. This fails the reads, like a deleted file that was never opened.
/// Doing it again repairs the files.
pub(super) fn damage_files_of(db: &ZakuraDb, family: &str) {
    for path in db.live_sst_paths_for_test(family) {
        let mut bytes = std::fs::read(&path).expect("the database file is readable");
        let damaged = bytes.len() / 2;
        bytes[..damaged].iter_mut().for_each(|byte| *byte ^= 0xFF);
        std::fs::write(path, bytes).expect("the database file is writable");
    }
}

/// Returns heights that activate Sapling at 3, Orchard at 7 and Ironwood at 11.
pub(super) fn all_pools_activation_heights() -> ConfiguredActivationHeights {
    ConfiguredActivationHeights {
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
    }
}

pub(super) fn all_pools_network() -> Network {
    ParametersBuilder::default()
        .with_activation_heights(all_pools_activation_heights())
        .expect("the activation heights are ordered")
        .extend_funding_streams()
        .to_network()
        .expect("the network parameters are valid")
}

/// The first height without ordinary Orchard Actions in [`chain_past_recovery_activation`].
pub(super) const RECOVERY_ACTIVATION: Height = Height(24);

/// The height at which the Sapling pool is frozen. The state doesn't check that rule.
const SAPLING_FREEZE: Height = Height(17);

/// Returns a Regtest network with [`all_pools_activation_heights`].
pub(super) fn network_with(activation: Option<Height>, trees: HardcodedRecoveryTrees) -> Network {
    network_with_nu9(activation, trees, None)
}

/// Schedule NU9 independently of the recovery tree cutoff for payment checks.
pub(super) fn network_with_nu9(
    activation: Option<Height>,
    trees: HardcodedRecoveryTrees,
    nu9: Option<Height>,
) -> Network {
    // A network that activates Canopy after genesis must have a checkpoint before it. These tests
    // commit blocks without the verifiers that would use it.
    let checkpoints = ConfiguredCheckpoints::HeightsAndHashes(vec![
        (
            Height(0),
            Network::new_regtest(Default::default()).genesis_hash(),
        ),
        (Height(5), block::Hash([5; 32])),
    ]);
    let mut parameters = testnet::Parameters::new_regtest(RegtestParameters {
        activation_heights: ConfiguredActivationHeights {
            nu9: nu9.map(|height| height.0),
            ..all_pools_activation_heights()
        },
        // The synthetic funding blocks do not follow the issuance schedule.
        initial_nsm_value_balance: nu9.map(|_| zakura_chain::amount::Amount::zero()),
        checkpoints: Some(checkpoints),
        ..Default::default()
    })
    .expect("the parameters are valid")
    .with_recovery_trees(trees)
    .expect("these are Regtest parameters");
    if let Some(activation) = activation {
        parameters = parameters
            .with_recovery_activation_height(activation)
            .expect("these are Regtest parameters");
    }
    Network::new_configured_testnet(parameters)
}

/// Generates a chain with notes in every pool on a network where recovery activates. The Ironwood notes
/// start at height 20. The state does not check that there are no later Orchard Actions.
pub(super) fn chain_past_recovery_activation() -> Fixture {
    let network = network_with(Some(RECOVERY_ACTIVATION), HardcodedRecoveryTrees::NONE);
    let chain = Fixture::generate_chain_on(
        &network,
        &Config::ephemeral(),
        20,
        &[1, 3, 0, 2, 1, 1, 0, 3, 0, 2],
    );

    // Without these notes, the tests would not see a tree that ends at the wrong block.
    let last = index(RECOVERY_ACTIVATION) - 1;
    for block in &chain.blocks[last..=last + 1] {
        assert!(block.orchard_note_commitments().count() > 0);
    }
    chain
}

/// Returns the index of the block at `height` in a chain that starts with the genesis block.
pub(super) fn index(height: Height) -> usize {
    usize::try_from(height.0).expect("a test height fits")
}

/// Returns the tree with the notes of `blocks` up to the one at `last`.
pub(super) fn tree_from_blocks<P: RecoveryPool, const DEPTH: u8>(
    blocks: &[Arc<Block>],
    last: Height,
) -> RecoveryTree<P, DEPTH> {
    let mut tree = RecoveryTree::default();
    for block in &blocks[..=index(last)] {
        tree.append_block(block).expect("the notes fit");
    }
    tree
}

/// Returns the size and root of every pool's tree, built from `blocks` without a database.
fn trees_from_blocks<'a>(
    blocks: impl IntoIterator<Item = &'a Arc<Block>>,
) -> [(u64, Option<[u8; 32]>); 3] {
    let mut sapling = SaplingRecoveryTree::default();
    let mut orchard = OrchardRecoveryTree::default();
    let mut ironwood = IronwoodRecoveryTree::default();
    for block in blocks {
        sapling.append_block(block).expect("the notes fit");
        orchard.append_block(block).expect("the notes fit");
        ironwood.append_block(block).expect("the notes fit");
    }

    [
        (sapling.size(), sapling.root().map(Node::to_bytes)),
        (orchard.size(), orchard.root().map(Node::to_bytes)),
        (ironwood.size(), ironwood.root().map(Node::to_bytes)),
    ]
}

fn sizes_and_roots(reports: &[RecoveryTreeReport]) -> Vec<(u64, Option<[u8; 32]>)> {
    reports
        .iter()
        .map(|report| (report.notes, report.root))
        .collect()
}

/// A build starts at the first block that can have a note in one of its pools.
#[test]
fn build_starts_at_the_first_activation() {
    let _init_guard = zakura_test::init();
    let state = FinalizedState::new(&Config::ephemeral(), &all_pools_network())
        .expect("opening an ephemeral database succeeds");

    // These are the heights in `all_pools_activation_heights`.
    for (pools, activation) in [
        (&[ShieldedPool::Sapling][..], 3),
        (&[ShieldedPool::Orchard], 7),
        (&[ShieldedPool::Ironwood], 11),
        (&[ShieldedPool::Ironwood, ShieldedPool::Orchard], 7),
        (&ShieldedPool::ALL, 3),
    ] {
        let builder =
            RecoveryTreeBuilder::new(state.db.clone(), pools, None).expect("every pool is active");
        assert_eq!(builder.next_height(), Height(activation), "{pools:?}");
    }

    assert!(matches!(
        RecoveryTreeBuilder::new(state.db.clone(), &[], None),
        Err(RecoveryTreeBuildError::NoActivePool)
    ));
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
    let first = RecoveryTreeBuilder::new(fixture.db(), &ShieldedPool::ALL, None)
        .expect("every pool is active")
        .next_height();
    for stop in first.0 - 1..=fixture.tip().0 {
        let snapshot = fixture
            .build(Height(stop))
            .snapshot()
            .expect("the database is readable")
            .expect("the block at the stop height is stored");
        let saved = serde_json::to_string(&snapshot).expect("a snapshot can be saved");
        let loaded = serde_json::from_str(&saved).expect("a saved snapshot can be loaded");
        assert_eq!(snapshot, loaded);

        let resumed = RecoveryTreeBuilder::resume(fixture.db(), &loaded, None)
            .expect("the snapshot is from this database")
            .build_to(fixture.tip())
            .expect("every block is stored");

        assert_eq!(
            sizes_and_roots(&resumed.reports().expect("the note counts match")),
            expected,
            "stopped at height {stop}"
        );
        assert_eq!(
            resumed.snapshot().expect("the database is readable"),
            whole.snapshot().expect("the database is readable")
        );
    }
}

/// A build that fails partway leaves its last save, and a build that continues from it gives the
/// same roots as one that was never interrupted.
#[test]
fn failed_build_continues_from_its_last_save() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::generate();
    let interval = NonZeroU32::new(3).expect("three is not zero");
    let whole = fixture.build(fixture.tip());

    // The same chain, in a database that lost a transaction of one block.
    let damaged = fixture.copy();
    damaged.delete_transaction(Height(13), 0);
    let mut saves = Vec::new();
    let failed = RecoveryTreeBuilder::new(damaged.db(), &ShieldedPool::ALL, None)
        .expect("every pool is active")
        .build_with_saves(damaged.tip(), interval, |snapshot| {
            saves.push(snapshot.clone());
            Ok::<_, RecoveryTreeBuildError>(())
        });

    assert!(matches!(
        failed,
        Err(RecoveryTreeBuildError::Block(
            RecoveryTreeBlockError::MissingBlockBody(Height(13))
        ))
    ));
    // The build starts at height 3, and the next save would have been at height 14.
    assert_eq!(
        saves.iter().map(|save| save.height).collect::<Vec<_>>(),
        [Height(5), Height(8), Height(11)]
    );

    let last_save = saves.last().expect("there are three saves");
    let resumed = RecoveryTreeBuilder::resume(fixture.db(), last_save, None)
        .expect("both databases have the same chain");
    let reports = resumed.reports().expect("the note counts match");
    assert_eq!(
        sizes_and_roots(&reports),
        trees_from_blocks(&fixture.blocks[..=11])
    );
    assert!(
        reports.iter().all(|report| report.notes > 0),
        "every saved tree has notes"
    );

    // Two blocks at a time, the last save is after a single block.
    let mut heights = Vec::new();
    let (_, snapshot, reports) = resumed
        .build_with_saves(
            fixture.tip(),
            NonZeroU32::new(2).expect("two is not zero"),
            |snapshot| {
                heights.push(snapshot.height.0);
                Ok::<_, RecoveryTreeBuildError>(())
            },
        )
        .expect("every block is stored");
    assert_eq!(heights, [13, 14]);
    assert_eq!(
        Some(snapshot),
        whole.snapshot().expect("the database is readable")
    );
    assert_eq!(
        sizes_and_roots(&reports),
        trees_from_blocks(&fixture.blocks)
    );
}

#[test]
fn missing_block_hash_stops_before_saving() {
    let _init_guard = zakura_test::init();
    let dir = TempDir::new().expect("a temporary directory can be created");
    let (_config, db) = unchecked_db_in(&dir);
    let hashes = db
        .db()
        .cf_handle("hash_by_height")
        .expect("the column family exists");
    let mut batch = DiskWriteBatch::new();
    batch.zs_delete(&hashes, Height(8));
    db.write_batch(batch).expect("the hash is removed");

    let mut saved = Vec::new();
    let result = RecoveryTreeBuilder::new(db.clone(), &ShieldedPool::ALL, None)
        .expect("every pool is active")
        .build_with_saves(
            Height(11),
            NonZeroU32::new(3).expect("three is not zero"),
            |snapshot| {
                saved.push(snapshot.height);
                Ok::<_, RecoveryTreeBuildError>(())
            },
        );
    assert!(matches!(
        result,
        Err(RecoveryTreeBuildError::Unreadable(StoredRowError::Missing(
            "hash_by_height"
        )))
    ));
    assert_eq!(saved, [Height(5)]);
}

/// A save is only made of trees that have the right number of notes. A build could not continue from
/// any other one.
#[test]
fn a_tree_with_a_wrong_note_count_is_not_saved() {
    let _init_guard = zakura_test::init();
    let dir = TempDir::new().expect("a temporary directory can be created");
    let (_config, db) = unchecked_db_in(&dir);
    let tip = db.finalized_tip_height().expect("there are blocks");
    // The node's own tree is wrong from height 7 on, which the build can't tell from a tree that is
    // wrong itself.
    let trees = db
        .db()
        .cf_handle("sapling_note_commitment_tree")
        .expect("the column family exists");
    let mut batch = DiskWriteBatch::new();
    for height in 7..=tip.0 {
        batch.zs_insert(
            &trees,
            Height(height),
            zakura_chain::sapling::tree::NoteCommitmentTree::default(),
        );
    }
    db.write_batch(batch).expect("the trees are written");

    for (interval, saves) in [(3, &[5][..]), (100, &[])] {
        let mut saved = Vec::new();
        let failed = RecoveryTreeBuilder::new(db.clone(), &ShieldedPool::ALL, None)
            .expect("every pool is active")
            .build_with_saves(
                tip,
                NonZeroU32::new(interval).expect("the interval is not zero"),
                |snapshot| {
                    saved.push(snapshot.height.0);
                    Ok::<_, RecoveryTreeBuildError>(())
                },
            );
        assert!(matches!(
            failed,
            Err(RecoveryTreeBuildError::NoteCount {
                pool: ShieldedPool::Sapling,
                ..
            })
        ));
        assert_eq!(saved, saves);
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
            let mut builder = RecoveryTreeBuilder::new(fixture.db(), &[report.pool], None)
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
                report.root.expect("the tree has the note")
            );
        }
    }

    let mut builder = fixture.build(fixture.tip());
    assert!(matches!(
        builder.follow_note(ShieldedPool::Ironwood, 0),
        Err(RecoveryTreeBuildError::WitnessPosition { position: 0, .. })
    ));
    let mut sapling = RecoveryTreeBuilder::new(fixture.db(), &[ShieldedPool::Sapling], None)
        .expect("every pool is active");
    assert!(matches!(
        sapling.follow_note(ShieldedPool::Orchard, 0),
        Err(RecoveryTreeBuildError::WitnessPool(ShieldedPool::Orchard))
    ));
}

#[test]
fn only_positions_that_fit_the_tree_can_be_followed() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::generate();
    for (pool, capacity) in [
        (ShieldedPool::Sapling, SaplingRecoveryTree::CAPACITY),
        (ShieldedPool::Orchard, OrchardRecoveryTree::CAPACITY),
        (ShieldedPool::Ironwood, IronwoodRecoveryTree::CAPACITY),
    ] {
        let mut builder = fixture.build(fixture.tip());
        let mut saved = builder
            .snapshot()
            .expect("the database is readable")
            .expect("the tip is stored");
        assert!(builder.follow_note(pool, capacity).is_err());
        assert_eq!(
            builder
                .snapshot()
                .expect("the database is readable")
                .as_ref(),
            Some(&saved)
        );
        saved.awaited_note = Some((pool, capacity));
        assert!(RecoveryTreeBuilder::resume(fixture.db(), &saved, None).is_err());
        builder
            .follow_note(pool, capacity - 1)
            .expect("the last position fits");
    }
}

#[test]
fn following_another_note_cannot_replace_the_selected_path() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::generate();
    let mut builder = RecoveryTreeBuilder::new(fixture.db(), &ShieldedPool::ALL, None)
        .expect("every pool is active");
    builder
        .follow_note(ShieldedPool::Ironwood, 0)
        .expect("the build is starting");
    assert!(matches!(
        builder.follow_note(ShieldedPool::Orchard, 0),
        Err(RecoveryTreeBuildError::AlreadyFollowing {
            pool: ShieldedPool::Ironwood,
            position: 0
        })
    ));
    assert!(builder.path().is_none());
    let mut builder = builder.build_to(Height(11)).expect("every block is stored");
    let first = builder
        .path()
        .expect("the first Ironwood note is in block 11");
    assert_eq!((first.pool, first.position), (ShieldedPool::Ironwood, 0));
    assert!(builder.follow_note(ShieldedPool::Ironwood, 2).is_err());
    assert!(builder
        .follow_note(ShieldedPool::Sapling, 1_000_000)
        .is_err());
    builder
        .follow_note(ShieldedPool::Ironwood, 0)
        .expect("the same request is harmless");
    assert_eq!(builder.path(), Some(first));
}

/// A build can be interrupted before the followed note, and then continue without naming the note again.
#[test]
fn a_note_is_still_followed_after_a_save_before_it() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::generate();
    let start = || {
        let mut builder = RecoveryTreeBuilder::new(fixture.db(), &ShieldedPool::ALL, None)
            .expect("every pool is active");
        builder
            .follow_note(ShieldedPool::Ironwood, 1)
            .expect("the build is starting");
        builder
    };
    let whole = start()
        .build_to(fixture.tip())
        .expect("every block is stored");
    assert!(whole.path().is_some());

    // The first Ironwood notes are in block 11.
    let before = start().build_to(Height(10)).expect("every block is stored");
    assert!(before.path().is_none());
    let snapshot = before
        .snapshot()
        .expect("the database is readable")
        .expect("the block is stored");
    let saved = serde_json::to_vec(&snapshot).expect("a snapshot can be saved");
    let mut loaded: RecoveryTreeSnapshot =
        serde_json::from_slice(&saved).expect("a saved snapshot can be loaded");
    let resumed = RecoveryTreeBuilder::resume(fixture.db(), &loaded, None)
        .expect("the snapshot is from this database")
        .build_to(fixture.tip())
        .expect("every block is stored");
    assert_eq!(resumed.path(), whole.path());
    assert_eq!(
        resumed.snapshot().expect("the database is readable"),
        whole.snapshot().expect("the database is readable")
    );

    // A note that is already in the tree can't be waited for.
    loaded.awaited_note = Some((ShieldedPool::Sapling, 0));
    assert!(matches!(
        RecoveryTreeBuilder::resume(fixture.db(), &loaded, None),
        Err(RecoveryTreeBuildError::WitnessPosition { position: 0, .. })
    ));
}

#[test]
fn saved_paths_resume_only_with_the_matching_tree() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::generate();
    for pool in ShieldedPool::ALL {
        let mut builder =
            RecoveryTreeBuilder::new(fixture.db(), &[pool], None).expect("the pool is active");
        builder.follow_note(pool, 0).expect("the build is starting");
        let partial = builder.build_to(Height(11)).expect("every block is stored");
        let snapshot = partial
            .snapshot()
            .expect("the database is readable")
            .expect("the block is stored");
        let encoded = serde_json::to_vec(&snapshot).expect("the path serializes");
        let mut loaded: RecoveryTreeSnapshot =
            serde_json::from_slice(&encoded).expect("the path deserializes");
        assert_eq!(loaded, snapshot);
        let mut resumed = RecoveryTreeBuilder::resume(fixture.db(), &loaded, None)
            .expect("the saved path matches");
        resumed
            .follow_note(pool, 0)
            .expect("the same note can be requested on restart");
        assert_eq!(
            resumed
                .build_to(fixture.tip())
                .expect("every block is stored")
                .path(),
            partial
                .build_to(fixture.tip())
                .expect("every block is stored")
                .path()
        );

        // Even the same note cannot be both pending and already witnessed.
        loaded.awaited_note = Some((pool, 0));
        assert!(matches!(
            RecoveryTreeBuilder::resume(fixture.db(), &loaded, None),
            Err(RecoveryTreeBuildError::ConflictingSnapshotNotes)
        ));
        loaded.awaited_note = None;

        let saved = loaded
            .witness
            .as_mut()
            .expect("every pool has notes by block 11");
        let last = saved.path.last_mut().expect("the path has siblings");
        assert_eq!(last.replace([1; 32]), None);
        assert!(matches!(
            RecoveryTreeBuilder::resume(fixture.db(), &loaded, None),
            Err(RecoveryTreeBuildError::SnapshotWitness(p)) if p == pool
        ));
        loaded.witness = snapshot.witness;
        loaded
            .witness
            .as_mut()
            .expect("the original note is present")
            .leaf
            .clear();
        assert!(matches!(
            RecoveryTreeBuilder::resume(fixture.db(), &loaded, None),
            Err(RecoveryTreeBuildError::SnapshotWitness(p)) if p == pool
        ));
    }
}

/// Hashes an exported path from the leaf up.
fn root_of_path<P: RecoveryPool>(path: &RecoveryPathReport) -> [u8; 32]
where
    for<'a> P::Leaf: TryFrom<&'a [u8]>,
{
    let Ok(leaf) = P::Leaf::try_from(&path.leaf) else {
        panic!("the leaf has the wrong length for its pool");
    };
    let position = u32::try_from(path.position).expect("a position has 32 bits");

    path.path
        .iter()
        .zip(0..)
        .fold(
            Node::<P>::leaf(position, &leaf),
            |node, (sibling, level)| {
                let sibling = sibling.map(Node::from_bytes);
                if position >> level & 1 == 0 {
                    Node::parent(level, position, &node, sibling.as_ref())
                } else {
                    let left = sibling.expect("a right child has a left sibling");
                    Node::parent(level, position, &left, Some(&node))
                }
            },
        )
        .to_bytes()
}

/// A pruned database can't be replayed, and says which block is missing.
#[test]
fn missing_block_stops_the_build() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::generate();
    let missing = Height(12);
    let mut batch = DiskWriteBatch::new();
    batch.prepare_prune_batch(&fixture.state.db, missing, Height(missing.0 + 2));
    fixture
        .state
        .db
        .write_batch(batch)
        .expect("deleting block bodies succeeds");

    let before = RecoveryTreeBuilder::new(fixture.db(), &ShieldedPool::ALL, None)
        .expect("every pool is active")
        .build_to(Height(missing.0 - 1))
        .expect("the blocks before the missing one are stored");

    assert_eq!(
        sizes_and_roots(&before.reports().expect("the note counts match")),
        trees_from_blocks(&fixture.blocks[..usize::try_from(missing.0).expect("a small height")])
    );
    assert!(matches!(
        before.build_to(fixture.tip()),
        Err(RecoveryTreeBuildError::Block(RecoveryTreeBlockError::MissingBlockBody(height))) if height == missing
    ));
}

/// A block with only some of its transactions stops the build, whichever ones are missing.
#[test]
fn incomplete_block_stops_the_build() {
    let _init_guard = zakura_test::init();
    let incomplete = Height(12);

    for deleted in [&[0][..], &[1], &[4], &[1, 2, 3, 4]] {
        let fixture = Fixture::generate();
        assert_eq!(fixture.blocks[12].transactions.len(), 5);
        for index in deleted {
            fixture.delete_transaction(incomplete, *index);
        }

        assert!(
            matches!(
                RecoveryTreeBuilder::new(fixture.db(), &ShieldedPool::ALL, None)
                    .expect("every pool is active")
                    .build_to(fixture.tip()),
                Err(RecoveryTreeBuildError::Block(RecoveryTreeBlockError::MissingBlockBody(height))) if height == incomplete
            ),
            "without the transactions {deleted:?}"
        );

        // The error comes after the whole blocks, and nothing comes after the error.
        let db = fixture.db();
        let mut blocks = stored_blocks(&db, Height(11)..Height(14));
        assert!(matches!(blocks.next(), Some(Ok((Height(11), _)))));
        assert!(matches!(
            blocks.next(),
            Some(Err(RecoveryTreeBlockError::MissingBlockBody(height))) if height == incomplete
        ));
        assert!(blocks.next().is_none());
    }
}

#[test]
fn stored_blocks_returns_every_block_in_the_range() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::generate();
    let db = fixture.db();

    let blocks: Vec<_> = stored_blocks(&db, Height(0)..Height(fixture.tip().0 + 1))
        .map(|block| block.expect("every block is stored"))
        .collect();
    assert_eq!(blocks.len(), fixture.blocks.len());
    for ((height, transactions), block) in blocks.iter().zip(&fixture.blocks) {
        assert_eq!(Some(*height), block.coinbase_height());
        assert!(transactions
            .iter()
            .eq(block.transactions.iter().map(AsRef::as_ref)));
    }

    // An empty range, an inverted range, and an empty range above the tip.
    for (start, end) in [(5, 5), (6, 5), (100, 100)] {
        assert!(stored_blocks(&db, Height(start)..Height(end))
            .next()
            .is_none());
    }
    assert!(matches!(
        stored_blocks(&db, Height(100)..Height(101)).next(),
        Some(Err(RecoveryTreeBlockError::MissingBlockBody(Height(100))))
    ));
}

#[test]
fn stored_blocks_includes_the_last_height_that_fits_on_disk() {
    let _init_guard = zakura_test::init();
    let network = all_pools_network();
    let state = FinalizedState::new(&Config::ephemeral(), &network).expect("the database opens");
    let db = &state.db;
    let height = MAX_ON_DISK_HEIGHT;
    let coinbase = coinbase_tx(
        height,
        Amount::zero(),
        &Address::from_script_hash(network.kind(), [0; 20]),
    );
    let tx_by_loc = db
        .db()
        .cf_handle("tx_by_loc")
        .expect("the column family exists");
    let mut batch = DiskWriteBatch::new();
    batch.zs_insert(
        &tx_by_loc,
        TransactionLocation::min_for_height(height),
        &coinbase,
    );
    db.write_batch(batch).expect("the transaction is stored");

    let mut blocks = stored_blocks(db, height..Height(height.0 + 1));
    let (found, transactions) = blocks
        .next()
        .expect("one height")
        .expect("the block is stored");
    assert_eq!(found, height);
    assert_eq!(transactions, std::slice::from_ref(coinbase.as_ref()));
    assert!(blocks.next().is_none());
}

/// If the transactions of a block can't be read, the scan ends with an error that says so, and not with
/// a missing block or a panic.
#[test]
fn unreadable_transactions_stop_the_build() {
    let _init_guard = zakura_test::init();
    let dir = TempDir::new().expect("a temporary directory can be created");
    let (config, primary) = unchecked_db_in(&dir);
    write_files_of(&primary, "tx_by_loc");
    // Reopen after compaction so reads cannot use blocks cached before the damage.
    drop(primary);
    let primary = open_unchecked_db(&config, &all_pools_network());
    let (_read_state, secondary, _non_finalized) =
        crate::init_read_only(config, &all_pools_network())
            .expect("a secondary opens next to the node");
    damage_files_of(&primary, "tx_by_loc");

    // The damaged prefix contains the first transaction. Later heights can fall
    // outside that prefix depending on the generated transaction sizes.
    for db in [primary, secondary] {
        let mut blocks = stored_blocks(&db, Height(0)..Height(6));
        let Some(Err(RecoveryTreeBlockError::Unreadable { height, source })) = blocks.next() else {
            panic!("the first block can't be read");
        };
        assert_eq!(height, Height(0));
        assert!(matches!(source, StoredTransactionsError::Database(_)));
        assert!(blocks.next().is_none());
    }
}

/// The build compares the note counts before each save, and reads the hash of the last block for it. If the
/// database can't be read, it stops with an error, and saves nothing.
#[test]
fn unreadable_rows_stop_the_build_before_a_save() {
    let _init_guard = zakura_test::init();

    let dir = TempDir::new().expect("a temporary directory can be created");
    let (config, primary) = unchecked_db_in(&dir);
    write_files_of(&primary, "sapling_note_commitment_tree");
    let (_read_state, secondary, _non_finalized) =
        crate::init_read_only(config, &all_pools_network())
            .expect("a secondary opens next to the node");
    damage_files_of(&primary, "sapling_note_commitment_tree");

    let other_dir = TempDir::new().expect("a temporary directory can be created");
    let (_config, with_damaged_hash) = unchecked_db_in(&other_dir);
    let first = Height(3);
    with_damaged_hash.insert_raw_entry_for_test(
        "hash_by_height",
        &first.0.to_be_bytes()[1..],
        &[1; 31],
    );

    for db in [secondary, with_damaged_hash] {
        let builder =
            RecoveryTreeBuilder::new(db, &ShieldedPool::ALL, None).expect("the pools are active");
        assert_eq!(builder.next_height(), first);
        let mut saves = 0;

        let result = builder.build_with_saves(Height(12), NonZeroU32::MIN, |_builder| {
            saves += 1;
            Ok::<_, RecoveryTreeBuildError>(())
        });

        assert!(matches!(result, Err(RecoveryTreeBuildError::Unreadable(_))));
        assert_eq!(saves, 0);
    }
}

/// A row that every database has is reported as missing, not as damaged.
#[test]
fn missing_rows_are_errors() {
    let _init_guard = zakura_test::init();
    let dir = TempDir::new().expect("a temporary directory can be created");
    let (_config, db) = unchecked_db_in(&dir);
    let last = Height(12);
    let builder = RecoveryTreeBuilder::new(db.clone(), &ShieldedPool::ALL, None)
        .expect("the pools are active")
        .build_to(last)
        .expect("every block is stored");
    assert!(matches!(builder.snapshot(), Ok(Some(_))));

    replace_row(&db, "hash_by_height", last, None);
    assert!(matches!(
        builder.snapshot(),
        Err(RecoveryTreeBuildError::Unreadable(StoredRowError::Missing(
            "hash_by_height"
        )))
    ));

    for (table, pool) in [
        ("sapling_note_commitment_tree", ShieldedPool::Sapling),
        ("orchard_note_commitment_tree", ShieldedPool::Orchard),
        ("ironwood_note_commitment_tree", ShieldedPool::Ironwood),
    ] {
        for height in (0..=last.0).map(Height) {
            replace_row(&db, table, height, None);
        }
        assert!(
            matches!(
                db.note_count(pool, last),
                Err(StoredRowError::Missing(missing)) if missing == table
            ),
            "{pool}"
        );
    }
}

/// The build only reads the note counts of the note commitment trees. It does not notice other damage in
/// them, and it stops with an error if a count is wrong.
#[test]
fn damaged_note_commitment_trees_do_not_panic() {
    let _init_guard = zakura_test::init();
    let target = Height(12);

    for (table, pool) in [
        ("sapling_note_commitment_tree", ShieldedPool::Sapling),
        ("orchard_note_commitment_tree", ShieldedPool::Orchard),
        ("ironwood_note_commitment_tree", ShieldedPool::Ironwood),
    ] {
        for (damage_row, is_refused) in [
            (damage_root as fn(&mut [u8]), false),
            (damage_position, true),
        ] {
            let dir = TempDir::new().expect("a temporary directory can be created");
            let (_config, db) = unchecked_db_in(&dir);
            let (height, mut row) = note_commitment_tree_row(&db, table, target);
            damage_row(&mut row);
            db.insert_raw_entry_for_test(table, &height.0.to_be_bytes()[1..], &row);

            let result = RecoveryTreeBuilder::new(db, &[pool], None)
                .expect("the pool is active")
                .build_with_saves(target, NonZeroU32::MIN, |_builder| {
                    Ok::<_, RecoveryTreeBuildError>(())
                });

            if is_refused {
                assert!(
                    matches!(
                        result,
                        Err(RecoveryTreeBuildError::NoteCount { pool: refused, .. })
                            if refused == pool
                    ),
                    "{pool}"
                );
            } else {
                assert!(result.is_ok(), "{pool}");
            }
        }
    }
}

#[test]
fn trailing_bytes_after_a_stored_transaction_stop_the_build() {
    let _init_guard = zakura_test::init();
    let dir = TempDir::new().expect("a temporary directory can be created");
    let (_config, db) = unchecked_db_in(&dir);
    let location = TransactionLocation::from_index(Height(12), 1);
    let (_, raw) = db
        .raw_transactions_by_location_range(location..=location)
        .next()
        .expect("the transaction is stored");
    let mut bytes = raw.raw_bytes().clone();
    bytes.push(0);
    let tx_by_loc = db
        .db()
        .cf_handle("tx_by_loc")
        .expect("the column family exists");
    let mut batch = DiskWriteBatch::new();
    batch.zs_insert(&tx_by_loc, location, RawBytes::new_raw_bytes(bytes));
    db.write_batch(batch).expect("the row is written");

    let mut blocks = stored_blocks(&db, Height(12)..Height(14));
    assert!(matches!(
        blocks.next(),
        Some(Err(RecoveryTreeBlockError::Undecodable {
            height: Height(12),
            ..
        }))
    ));
    assert!(blocks.next().is_none());
}

/// A damaged transaction ends the scan with an error for its own block, whichever one it is.
#[test]
fn undecodable_transaction_stops_the_build() {
    let _init_guard = zakura_test::init();
    let damaged = Height(12);

    for index in [0, 1, 3] {
        let dir = TempDir::new().expect("a temporary directory can be created");
        let (_config, db) = unchecked_db_in(&dir);
        let tx_by_loc = db
            .db()
            .cf_handle("tx_by_loc")
            .expect("the column family exists");
        let mut batch = DiskWriteBatch::new();
        batch.zs_insert(
            &tx_by_loc,
            TransactionLocation::from_index(damaged, index),
            RawBytes::new_raw_bytes(vec![0xff; 8]),
        );
        db.write_batch(batch).expect("the row is written");

        let mut blocks = stored_blocks(&db, Height(11)..Height(14));
        assert!(matches!(blocks.next(), Some(Ok((Height(11), _)))));
        assert!(matches!(
            blocks.next(),
            Some(Err(RecoveryTreeBlockError::Undecodable { height, .. })) if height == damaged
        ));
        assert!(blocks.next().is_none());
    }
}

/// A read-only database next to a running node can lose a file that the node replaced. If it then
/// can't say whether a block has more transactions, the build does not assume that it has them all.
#[test]
fn unreadable_transaction_count_stops_the_build() {
    let _init_guard = zakura_test::init();
    let dir = tempfile::tempdir().expect("a temporary directory can be created");
    let config = Config {
        cache_dir: dir.path().to_owned(),
        ephemeral: false,
        ..Config::default()
    };
    let fixture = Fixture::generate_in(&config);
    let incomplete = Height(12);
    // The database often knows that a hash is absent without reading the file, so look up one that
    // is present.
    fixture.delete_transaction(incomplete, 3);

    write_files_of(&fixture.db(), "hash_by_tx_loc");
    let (_read_state, secondary, _non_finalized) =
        crate::init_read_only(config, &all_pools_network())
            .expect("a secondary opens next to the node");
    damage_files_of(&fixture.db(), "hash_by_tx_loc");

    assert!(matches!(
        RecoveryTreeBuilder::new(secondary, &ShieldedPool::ALL, None)
            .expect("every pool is active")
            .build_to(fixture.tip()),
        Err(RecoveryTreeBuildError::Block(RecoveryTreeBlockError::Unreadable { height, .. })) if height == incomplete
    ));
}

#[test]
fn refuses_heights_and_snapshots_that_do_not_fit_the_database() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::generate();
    let tip = fixture.tip();
    let builder = fixture.build(tip);
    let snapshot = builder
        .snapshot()
        .expect("the database is readable")
        .expect("the tip is stored");

    let above_tip = Height(tip.0 + 1);
    assert_eq!(
        builder
            .clone()
            .build_to(above_tip)
            .expect_err("the block is not stored")
            .to_string(),
        "can't build to height 15, the finalized tip is 14"
    );
    assert!(matches!(
        builder.clone().build_to(Height(u32::MAX)),
        Err(RecoveryTreeBuildError::AboveTip { .. })
    ));
    assert!(matches!(
        fixture.build(Height(tip.0 - 1)).build_with_saves(
            above_tip,
            NonZeroU32::MIN,
            |_| -> Result<(), RecoveryTreeBuildError> { panic!("the target is checked first") }
        ),
        Err(RecoveryTreeBuildError::AboveTip { .. })
    ));
    assert!(matches!(
        builder.build_to(Height(tip.0 - 1)),
        Err(RecoveryTreeBuildError::BelowNext { .. })
    ));

    let ironwood = RecoveryTreeBuilder::new(fixture.db(), &[ShieldedPool::Ironwood], None)
        .expect("every pool is active");
    assert!(matches!(
        ironwood.build_to(Height(9)),
        Err(RecoveryTreeBuildError::NotActiveYet {
            height: Height(9),
            activation: Height(11),
        })
    ));

    let empty = FinalizedState::new(&Config::ephemeral(), &all_pools_network())
        .expect("opening an ephemeral database succeeds");
    assert!(matches!(
        RecoveryTreeBuilder::new(empty.db.clone(), &ShieldedPool::ALL, None)
            .expect("every pool is active")
            .build_to(Height(0)),
        Err(RecoveryTreeBuildError::EmptyDatabase)
    ));

    // The hashes don't show that another version made them, so the snapshot has to say it.
    let other_construction = RecoveryTreeSnapshot {
        construction: "another_hash".to_string(),
        ..snapshot.clone()
    };
    assert!(matches!(
        RecoveryTreeBuilder::resume(fixture.db(), &other_construction, None),
        Err(RecoveryTreeBuildError::SnapshotConstruction { snapshot }) if snapshot == "another_hash"
    ));
    let mut unnamed = serde_json::to_value(&snapshot).expect("a snapshot can be saved");
    let fields = unnamed.as_object_mut().expect("a snapshot has fields");
    assert!(fields.remove("construction").is_some());
    let error = serde_json::from_value::<RecoveryTreeSnapshot>(unnamed)
        .expect_err("a snapshot without the name is refused");
    assert!(error.to_string().contains("missing field `construction`"));

    let other_network = RecoveryTreeSnapshot {
        network: "Mainnet".to_string(),
        ..snapshot.clone()
    };
    assert!(matches!(
        RecoveryTreeBuilder::resume(fixture.db(), &other_network, None),
        Err(RecoveryTreeBuildError::SnapshotNetwork { .. })
    ));

    let other_chain = RecoveryTreeSnapshot {
        hash: block::Hash([7; 32]),
        ..snapshot.clone()
    };
    assert!(matches!(
        RecoveryTreeBuilder::resume(fixture.db(), &other_chain, None),
        Err(RecoveryTreeBuildError::SnapshotBlock { .. })
    ));

    let without_trees = RecoveryTreeSnapshot {
        sapling: None,
        orchard: None,
        ironwood: None,
        ..snapshot.clone()
    };
    assert!(matches!(
        RecoveryTreeBuilder::resume(fixture.db(), &without_trees, None),
        Err(RecoveryTreeBuildError::EmptySnapshot)
    ));

    let malformed = RecoveryTreeSnapshot {
        orchard: Some(SavedRecoveryTree {
            last_height: Some(tip),
            tree: vec![1; 8],
            section_roots: Vec::new(),
        }),
        ..snapshot.clone()
    };
    assert!(matches!(
        RecoveryTreeBuilder::resume(fixture.db(), &malformed, None),
        Err(RecoveryTreeBuildError::SnapshotTree {
            pool: ShieldedPool::Orchard,
            ..
        })
    ));

    // The empty tree is well formed, so only the note count can catch it, before the build goes on.
    let wrong_tree = RecoveryTreeSnapshot {
        orchard: Some(SavedRecoveryTree {
            last_height: Some(tip),
            tree: OrchardRecoveryTree::default().to_bytes(),
            section_roots: Vec::new(),
        }),
        ..snapshot
    };
    assert!(matches!(
        RecoveryTreeBuilder::resume(fixture.db(), &wrong_tree, None),
        Err(RecoveryTreeBuildError::NoteCount {
            pool: ShieldedPool::Orchard,
            recovery: 0,
            ..
        })
    ));
}

/// A snapshot whose tree ends at another block is refused, and the error names the height to check.
#[test]
fn a_snapshot_with_another_last_block_names_the_height_to_check() {
    let _init_guard = zakura_test::init();
    let fixture = Fixture::generate();
    let snapshot = fixture
        .build(fixture.tip())
        .snapshot()
        .expect("the database is readable")
        .expect("the tip is stored");

    let trees: [(
        fn(&mut RecoveryTreeSnapshot) -> &mut Option<SavedRecoveryTree>,
        _,
    ); 3] = [
        (
            |snapshot| &mut snapshot.sapling,
            "up to height 14: check that the snapshot was made with the same freeze height",
        ),
        (
            |snapshot| &mut snapshot.orchard,
            "up to height 14: check that the snapshot was made with the same activation height of \
             recovery",
        ),
        // Nothing can end this tree.
        (|snapshot| &mut snapshot.ironwood, "up to height 14"),
    ];
    for (tree, expected) in trees {
        let mut snapshot = snapshot.clone();
        tree(&mut snapshot)
            .as_mut()
            .expect("the snapshot has every pool")
            .last_height = Some(Height(13));
        let error = RecoveryTreeBuilder::resume(fixture.db(), &snapshot, None)
            .expect_err("the tree ends too early")
            .to_string();
        assert!(error.ends_with(expected), "{error}");
    }
}

/// The command prints an error and then its causes, so an error must not repeat its cause.
#[test]
fn errors_do_not_repeat_their_cause() {
    let full = RecoveryTreeError::Full { size: 1, added: 2 };
    for error in [
        RecoveryTreeBuildError::Block(RecoveryTreeBlockError::Append {
            pool: ShieldedPool::Sapling,
            height: Height(3),
            source: full,
        }),
        RecoveryTreeBuildError::SnapshotTree {
            pool: ShieldedPool::Sapling,
            source: RecoveryTreeDecodeError::Length(8),
        },
    ] {
        let cause = error.source().expect("the error has a cause").to_string();
        assert!(!error.to_string().contains(&cause), "{error}");
    }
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
        None,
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

/// Each tree ends with its last block, and the values for a release are the trees up to there.
#[test]
fn the_offline_values_are_right() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let blocks = &chain.blocks;
    let build = |pools: &[ShieldedPool], freeze, height| {
        RecoveryTreeBuilder::new(chain.db(), pools, freeze)
            .expect("the pools are active")
            .build_to(height)
            .expect("every block is stored")
    };

    let frozen_before_activation = build(&[ShieldedPool::Sapling], Some(Height(1)), chain.tip());
    let (values, omissions) = frozen_before_activation
        .hardcoded_values()
        .expect("the database is readable");
    assert_eq!(values, HardcodedRecoveryTrees::NONE);
    assert!(matches!(
        omissions.as_slice(),
        [RecoveryTreeOmission::NoSaplingBlocks]
    ));

    for height in (7..=chain.tip().0).map(Height) {
        let builder = build(&ShieldedPool::ALL, Some(SAPLING_FREEZE), height);
        // A build that is saved and loaded finds the same values.
        let snapshot = builder
            .snapshot()
            .expect("the database is readable")
            .expect("the block is stored");
        let resumed = RecoveryTreeBuilder::resume(chain.db(), &snapshot, Some(SAPLING_FREEZE))
            .expect("the snapshot is from this database");

        let last_orchard = height.min(Height(RECOVERY_ACTIVATION.0 - 1));
        let hash = |height| blocks[index(height)].hash();
        let expected = HardcodedRecoveryTrees {
            construction: RECOVERY_TREE_CONSTRUCTION,
            // This chain is too short to establish a final Sapling freeze.
            sapling: None,
            orchard: Some(RecoveryFrontier::new(
                last_orchard,
                hash(last_orchard),
                &tree_from_blocks::<Orchard, CLOSED_POOL_DEPTH>(blocks, last_orchard),
            )),
            // Ironwood activates at height 11, and nodes can't start after recovery activates.
            ironwood: (Height(11)..RECOVERY_ACTIVATION)
                .contains(&height)
                .then(|| {
                    RecoveryFrontier::new(
                        height,
                        hash(height),
                        &tree_from_blocks::<Ironwood, IRONWOOD_DEPTH>(blocks, height),
                    )
                }),
        };
        for builder in [&builder, &resumed] {
            let (values, omissions) = builder
                .hardcoded_values()
                .expect("the database is readable");
            assert_eq!(values, expected, "{height:?}");
            let skipped_ironwood = omissions.iter().any(|why| {
                matches!(why, RecoveryTreeOmission::IronwoodAfterActivation(h) if *h == RECOVERY_ACTIVATION)
            });
            assert_eq!(skipped_ironwood, height >= RECOVERY_ACTIVATION);
            let reports = builder.reports().expect("the note counts match");
            let last = height.min(Height(SAPLING_FREEZE.0 - 1));
            assert_eq!(reports[0].last_height, Some(last));
            assert_eq!(reports[1].last_height, Some(last_orchard));
            assert_eq!(
                reports[2].last_height,
                (height >= Height(11)).then_some(height)
            );
            let sapling: SaplingRecoveryTree = tree_from_blocks(blocks, last);
            assert_eq!(reports[0].root, sapling.root().map(|root| root.to_bytes()));
            assert!(reports.iter().all(|report| report.notes_checked));
        }

        // Without a freeze height, the Sapling pool has no final root.
        let open_pool = build(&[ShieldedPool::Sapling], None, height);
        let (values, omissions) = open_pool
            .hardcoded_values()
            .expect("the database is readable");
        assert_eq!(values, HardcodedRecoveryTrees::NONE);
        assert!(matches!(
            omissions.as_slice(),
            [RecoveryTreeOmission::NoFreeze]
        ));
    }
}

/// Even when the offline build ends before the freeze, the database must prove it was followed.
#[test]
fn sapling_constants_require_a_complete_freeze_window() {
    let _init_guard = zakura_test::init();
    let network = all_pools_network();
    let mut chain = Fixture::generate_chain(&Config::ephemeral(), 20, &[]);
    let last = chain.tip();
    let freeze = Height(last.0 + 1);
    let builder = RecoveryTreeBuilder::new(chain.db(), &[ShieldedPool::Sapling], Some(freeze))
        .expect("Sapling is active")
        .build_to(last)
        .expect("the blocks are stored");
    let tree: SaplingRecoveryTree = tree_from_blocks(&chain.blocks, last);
    assert!(tree.size() > 0);
    let expected = RecoveryRoot::new(last, chain.blocks[index(last)].hash(), &tree);

    // The same chain violates an earlier freeze. Do not scan it until the window is complete.
    let used = (4..=last.0)
        .map(Height)
        .find(|h| {
            chain.blocks[index(*h)]
                .transactions
                .iter()
                .any(|tx| tx.uses_shielded_pool(ShieldedPool::Sapling))
        })
        .expect("the chain uses Sapling");
    let early = RecoveryTreeBuilder::new(chain.db(), &[ShieldedPool::Sapling], Some(used))
        .expect("Sapling is active")
        .build_to(Height(used.0 - 1))
        .expect("the blocks are stored");
    assert!(matches!(
        early
            .hardcoded_values()
            .expect("the database is readable")
            .1
            .as_slice(),
        [RecoveryTreeOmission::Pending(..)]
    ));

    let final_at = Height(freeze.0 + 1_000);
    let address = Address::from_script_hash(network.kind(), [0; 20]);
    for height in (freeze.0..=final_at.0).map(Height) {
        if height == final_at {
            let (values, omissions) = builder
                .hardcoded_values()
                .expect("the database is readable");
            assert_eq!(values.sapling, None);
            assert!(
                matches!(omissions.as_slice(), [RecoveryTreeOmission::Pending(h, tip)] if *h == final_at && *tip == chain.tip())
            );
        }
        chain.commit(child_block_with_history_commitment(
            chain.blocks.last().expect("the chain is not empty"),
            vec![coinbase_tx(height, Amount::zero(), &address)],
            &network,
            &chain.state.db.history_tree(),
        ));
    }
    let (values, omissions) = builder
        .hardcoded_values()
        .expect("the database is readable");
    assert!(omissions.is_empty(), "{omissions:?}");
    assert_eq!(values.sapling, Some(expected));
    assert!(
        matches!(early.hardcoded_values().expect("the database is readable").1.as_slice(), [RecoveryTreeOmission::SaplingUse(h)] if *h == used)
    );

    chain.delete_transaction(final_at, 0);
    let (values, omissions) = builder
        .hardcoded_values()
        .expect("the database is readable");
    assert_eq!(values.sapling, None);
    assert!(matches!(
        omissions.as_slice(),
        [RecoveryTreeOmission::Unverified(_)]
    ));
}

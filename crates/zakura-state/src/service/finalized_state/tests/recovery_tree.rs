//! Tests for storing the Ironwood recovery tree as blocks commit.

use std::sync::Arc;

use tempfile::TempDir;

use zakura_chain::{
    block::{Block, Height},
    parameters::{Network, NetworkUpgrade},
    recovery_tree::IronwoodRecoveryTree,
};

use super::{
    recovery_tree_build::Fixture,
    rollback::{config_at, open_unchecked_db},
};
use crate::{
    constants::{state_database_format_version_in_code, STATE_DATABASE_KIND},
    request::CheckpointVerifiedBlock,
    service::finalized_state::{
        rollback_finalized_state, vct_fast_sync_fixture::VctFastSyncedChain, DiskWriteBatch,
        FinalizedState, RollbackFinalizedStateOptions, ZakuraDb, IRONWOOD_RECOVERY_ANCHORS,
        IRONWOOD_RECOVERY_TIP, IRONWOOD_RECOVERY_TREE, STATE_COLUMN_FAMILIES_IN_CODE,
    },
    CommitBlockError, Config,
};

pub(super) fn with_recovery_trees(config: Config) -> Config {
    Config {
        recovery_trees: true,
        ..config
    }
}

/// Generates a chain whose first Ironwood notes come a few blocks after the pool activates.
pub(super) fn chain_with_a_late_first_note() -> Fixture {
    Fixture::with_ironwood_notes(&[1, 3, 0, 2])
}

pub(super) fn open(config: &Config, network: &Network) -> FinalizedState {
    FinalizedState::new(config, network).expect("the disposable database opens")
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

pub(super) fn index(height: Height) -> usize {
    usize::try_from(height.0).expect("a test height fits in usize")
}

pub(super) fn ironwood_activation(network: &Network) -> Height {
    NetworkUpgrade::Nu6_3
        .activation_height(network)
        .expect("the test network activates Ironwood")
}

/// Returns the number of rows in every recovery tree column family.
pub(super) fn stored_rows(db: &ZakuraDb) -> [usize; 3] {
    [
        db.ironwood_recovery_tree_cf()
            .zs_items_in_range_ordered(..)
            .len(),
        db.ironwood_recovery_anchors_cf()
            .zs_forward_range_iter(..)
            .count(),
        usize::from(db.ironwood_recovery_tip_cf().zs_get(&()).is_some()),
    ]
}

/// Checks the stored tree at every height against one that is built from `blocks`, which are all
/// the blocks up to `tip`.
pub(super) fn assert_tree_matches_blocks(db: &ZakuraDb, blocks: &[Arc<Block>], tip: Height) {
    let activation = ironwood_activation(&db.network());
    let mut expected = IronwoodRecoveryTree::default();
    let mut rows = 0;

    assert_eq!(db.ironwood_recovery_tip(), Some(tip));
    assert_eq!(
        db.ironwood_recovery_tree(Height(activation.0 - 1)),
        None,
        "the tree starts at the activation of the pool"
    );
    for height in (activation.0..=tip.0).map(Height) {
        let added = expected
            .append_block(&blocks[index(height)])
            .expect("the notes fit");

        assert_eq!(
            db.ironwood_recovery_tree(height).as_ref(),
            Some(&expected),
            "wrong tree at {height:?}"
        );
        if height == activation || added > 0 {
            rows += 1;
            assert_eq!(
                db.ironwood_recovery_anchors_cf().zs_get(&expected.root()),
                Some(height),
                "an anchor has the first height that ends with it"
            );
        }
    }
    assert!(expected.size() > 0, "no notes to test with");
    assert_eq!(db.ironwood_recovery_tree(Height(tip.0 + 1)), None);
    assert_eq!(stored_rows(db), [rows, rows, 1], "there are no other rows");
}

#[test]
fn committed_blocks_extend_the_tree_across_restarts() {
    let _init_guard = zakura_test::init();
    let chain = Fixture::generate();
    let network = chain.state.network();
    let dir = TempDir::new().expect("a temporary directory is created");
    let config = with_recovery_trees(config_at(dir.path()));

    // Every block after a restart starts from the stored tree.
    for (height, block) in (0..).map(Height).zip(&chain.blocks) {
        let mut state = open(&config, &network);
        commit(&mut state, std::slice::from_ref(block));

        if height < ironwood_activation(&network) {
            assert_eq!(stored_rows(&state.db), [0; 3]);
        }
    }

    let state = open(&config, &network);
    assert_tree_matches_blocks(&state.db, &chain.blocks, chain.tip());
}

/// The tree is written together with the block, so a block that isn't written leaves no trace of
/// itself in the tree.
#[test]
fn a_block_that_is_not_written_does_not_change_the_tree() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();
    let mut state = open(
        &with_recovery_trees(Config::ephemeral()),
        &chain.state.network(),
    );
    let stored = |db: &ZakuraDb| {
        (
            db.finalized_tip_height(),
            db.ironwood_recovery_tip_cf().zs_get(&()),
            db.ironwood_recovery_tree_cf().zs_items_in_range_ordered(..),
            stored_rows(db),
        )
    };

    for block in &chain.blocks {
        let before = stored(&state.db);
        state
            .commit_finalized_direct_with(
                CheckpointVerifiedBlock::from(block.clone()).into(),
                None,
                None,
                "recovery tree test",
                |_db, _batch, _proof| Err(CommitBlockError::WriteTaskExited.into()),
            )
            .expect_err("the batch is not written");
        assert_eq!(
            stored(&state.db),
            before,
            "at {:?}",
            block.coinbase_height()
        );

        commit(&mut state, std::slice::from_ref(block));
    }

    assert_tree_matches_blocks(&state.db, &chain.blocks, chain.tip());
}

/// Checkpoint sync skips the note commitment trees, but not the recovery tree.
#[test]
fn checkpoint_sync_extends_the_tree() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();
    let synced = VctFastSyncedChain::from_blocks(chain.state.network(), chain.blocks.clone());
    let node = synced.node(with_recovery_trees(Config::ephemeral()));

    assert!(
        node.state.vct_tree_absent(synced.absent_band_height()),
        "the node skipped the note commitment trees"
    );
    assert!(synced.absent_band_height() > ironwood_activation(&chain.state.network()));
    assert_tree_matches_blocks(&node.state.db, &chain.blocks, chain.tip());
}

#[test]
fn nothing_is_stored_unless_the_node_is_configured_to() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();

    assert!(!Config::default().recovery_trees);
    assert_eq!(stored_rows(&chain.state.db), [0; 3]);
    assert_eq!(chain.state.db.ironwood_recovery_tip(), None);
}

/// The block writer first adds a few blocks that were stored without the tree.
#[test]
fn the_block_writer_adds_blocks_that_the_tree_missed() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();
    let network = chain.state.network();
    let activation = index(ironwood_activation(&network));

    // The tree is off for the blocks from `off_from` until `on_from`.
    for (off_from, on_from) in [
        // After it started.
        (activation + 5, activation + 8),
        // From the beginning, until after the pool activated.
        (0, activation + 6),
    ] {
        let dir = TempDir::new().expect("a temporary directory is created");
        let off = config_at(dir.path());
        let on = with_recovery_trees(off.clone());
        commit(&mut open(&on, &network), &chain.blocks[..off_from]);
        commit(&mut open(&off, &network), &chain.blocks[off_from..on_from]);

        let mut state = open(&on, &network);
        commit(&mut state, &chain.blocks[on_from..=on_from]);
        assert_tree_matches_blocks(
            &state.db,
            &chain.blocks,
            Height(u32::try_from(on_from).expect("a test height fits in 32 bits")),
        );
        commit(&mut state, &chain.blocks[on_from + 1..]);
        assert_tree_matches_blocks(&state.db, &chain.blocks, chain.tip());
    }
}

/// Notes that don't fit stop the tree at the previous block, and the chain goes on.
#[test]
fn a_full_tree_does_not_stop_the_chain() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();
    let network = chain.state.network();
    let dir = TempDir::new().expect("a temporary directory is created");
    let config = with_recovery_trees(config_at(dir.path()));
    let mut state = open(&config, &network);

    // The last block creates two notes, so leave room for one.
    let last = chain.blocks.len() - 1;
    commit(&mut state, &chain.blocks[..last]);
    let size = IronwoodRecoveryTree::CAPACITY - 1;
    // The number of notes, the last leaf, and one node for each completed subtree beside it.
    let nodes = 1 + usize::try_from((size - 1).count_ones()).expect("a bit count fits in usize");
    let nearly_full = [&size.to_le_bytes()[..], &vec![7; nodes * 32]].concat();
    let nearly_full =
        IronwoodRecoveryTree::from_bytes(&nearly_full).expect("the tree is well formed");
    let previous = Height(chain.tip().0 - 1);
    let mut batch = DiskWriteBatch::new();
    let _ = state
        .db
        .ironwood_recovery_tree_cf()
        .with_batch_for_writing(&mut batch)
        .zs_insert(&previous, &nearly_full);
    state
        .db
        .write_batch(batch)
        .expect("writing the test tree succeeds");

    commit(&mut state, &chain.blocks[last..]);

    assert_eq!(state.db.finalized_tip_height(), Some(chain.tip()));
    assert_eq!(state.db.ironwood_recovery_tip(), Some(previous));
    assert_eq!(state.db.ironwood_recovery_tree(previous), Some(nearly_full));
    assert_eq!(state.db.ironwood_recovery_tree(chain.tip()), None);
}

/// Rolling back removes exactly the blocks above the target, and the tree continues from there.
#[test]
fn rollback_truncates_the_tree() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();
    let network = chain.state.network();
    let activation = ironwood_activation(&network);

    for target in (activation.0 - 1..chain.tip().0).map(Height) {
        let dir = TempDir::new().expect("a temporary directory is created");
        let config = with_recovery_trees(config_at(dir.path()));
        commit(&mut open(&config, &network), &chain.blocks);

        roll_back(&config, &network, target);

        let mut state = open(&config, &network);
        assert_eq!(state.db.finalized_tip_height(), Some(target));
        if target < activation {
            assert_eq!(stored_rows(&state.db), [0; 3]);
        } else {
            assert_eq!(state.db.ironwood_recovery_tip(), Some(target));
            assert!(state
                .db
                .ironwood_recovery_anchors_cf()
                .zs_forward_range_iter(..)
                .all(|(_root, height)| height <= target));
        }

        commit(&mut state, &chain.blocks[index(target) + 1..]);
        assert_tree_matches_blocks(&state.db, &chain.blocks, chain.tip());
    }
}

/// A tree that a rollback didn't know about belongs to another chain, and is not used.
#[test]
fn a_tree_from_another_chain_is_replaced() {
    let _init_guard = zakura_test::init();
    let abandoned = Fixture::with_ironwood_notes(&[2, 0, 1, 1]);
    let chain = chain_with_a_late_first_note();
    let network = chain.state.network();
    assert_ne!(
        abandoned.blocks.last().map(|block| block.hash()),
        chain.blocks.last().map(|block| block.hash()),
        "the chains have different notes"
    );
    let dir = TempDir::new().expect("a temporary directory is created");
    let config = with_recovery_trees(config_at(dir.path()));
    commit(&mut open(&config, &network), &chain.blocks[..1]);

    let tip = copy_abandoned_tree(&abandoned, &config);
    {
        let db = open_unchecked_db(&config, &network);
        assert_eq!(db.ironwood_recovery_tip(), None);
        assert_eq!(db.ironwood_recovery_tree(tip), None);
    }

    let mut state = open(&config, &network);
    commit(&mut state, &chain.blocks[1..]);
    assert_tree_matches_blocks(&state.db, &chain.blocks, chain.tip());
}

/// A tree from another chain is not used either when this chain has grown past its last block.
#[test]
fn a_tree_from_another_chain_is_not_used_at_the_same_height() {
    let _init_guard = zakura_test::init();
    // The abandoned chain is two blocks shorter.
    let abandoned = Fixture::with_ironwood_notes(&[2, 1]);
    let chain = chain_with_a_late_first_note();
    let network = chain.state.network();
    let activation = ironwood_activation(&network);
    let shared = abandoned
        .blocks
        .iter()
        .zip(&chain.blocks)
        .take_while(|(abandoned, block)| abandoned.hash() == block.hash())
        .count();
    let fork = chain.blocks[shared - 1]
        .coinbase_height()
        .expect("every block has a height");
    assert!(fork >= activation, "the chains share the first tree");

    for rolled_back in [false, true] {
        // A version that doesn't know the tree rolled the abandoned chain back, and then committed
        // this chain up to the same height.
        let dir = TempDir::new().expect("a temporary directory is created");
        let off = config_at(dir.path());
        let on = with_recovery_trees(off.clone());
        let mut stored = index(abandoned.tip()) + 1;
        commit(&mut open(&off, &network), &chain.blocks[..stored]);
        assert_eq!(copy_abandoned_tree(&abandoned, &off), abandoned.tip());

        {
            let db = open_unchecked_db(&on, &network);
            assert_ne!(stored_rows(&db), [0; 3]);
            assert_eq!(db.ironwood_recovery_tip(), None);
            for height in (0..=chain.tip().0).map(Height) {
                assert_eq!(db.ironwood_recovery_tree(height), None, "at {height:?}");
            }
        }

        // A rollback by this version removes the abandoned rows, even the ones below the target.
        if rolled_back {
            roll_back(&on, &network, fork);
            assert_eq!(stored_rows(&open_unchecked_db(&on, &network)), [0; 3]);
            stored = index(fork) + 1;
        }

        // The next block replaces the abandoned tree with one that is built from this chain.
        let mut state = open(&on, &network);
        commit(&mut state, &chain.blocks[stored..=stored]);
        assert_tree_matches_blocks(
            &state.db,
            &chain.blocks,
            Height(u32::try_from(stored).expect("a test height fits in 32 bits")),
        );
    }
}

/// A rollback keeps a tree that stopped at or below the target, and shortens one that stopped
/// above it, even if the node no longer builds the tree.
#[test]
fn rollback_of_a_stopped_tree() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();
    let network = chain.state.network();
    // Stop after a block with notes, so that a shortened tree differs from the stopped one.
    let stop = Height(chain.tip().0 - 2);

    for target in [stop.0 + 1, stop.0, stop.0 - 1].map(Height) {
        let dir = TempDir::new().expect("a temporary directory is created");
        let off = config_at(dir.path());
        let on = with_recovery_trees(off.clone());
        commit(&mut open(&on, &network), &chain.blocks[..=index(stop)]);
        commit(&mut open(&off, &network), &chain.blocks[index(stop) + 1..]);

        roll_back(&off, &network, target);

        let mut state = open(&on, &network);
        let last = stop.min(target);
        assert_eq!(state.db.finalized_tip_height(), Some(target));
        assert_tree_matches_blocks(&state.db, &chain.blocks, last);

        // The next block continues the tree, after the blocks that it missed.
        commit(&mut state, &chain.blocks[index(target) + 1..]);
        assert_tree_matches_blocks(&state.db, &chain.blocks, chain.tip());
    }
}

/// A read-only node can open a database from a version that doesn't know the tree.
#[test]
fn a_read_only_database_without_the_column_families_has_no_tree() {
    let _init_guard = zakura_test::init();
    let dir = TempDir::new().expect("a temporary directory is created");
    let config = with_recovery_trees(config_at(dir.path()));
    let network = Network::Mainnet;
    drop(create_db_without_the_tree(&config, &network));

    let db = open_read_only(&config, &network);

    assert_eq!(db.ironwood_recovery_tip(), None);
    assert_eq!(db.ironwood_recovery_tree(Height(0)), None);
}

/// Creates a database like a version of the node that doesn't know the tree, which has no column
/// families for it.
pub(super) fn create_db_without_the_tree(config: &Config, network: &Network) -> ZakuraDb {
    let recovery_families = [
        IRONWOOD_RECOVERY_TREE,
        IRONWOOD_RECOVERY_ANCHORS,
        IRONWOOD_RECOVERY_TIP,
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

/// Copies the recovery tree of the `abandoned` chain to the database at `config`, as if a version
/// of the node that doesn't know the tree had rolled that chain back. Returns the last block of
/// the tree.
fn copy_abandoned_tree(abandoned: &Fixture, config: &Config) -> Height {
    let network = abandoned.state.network();
    let mut source = open(&with_recovery_trees(Config::ephemeral()), &network);
    commit(&mut source, &abandoned.blocks);
    let db = open_unchecked_db(config, &network);
    let mut batch = DiskWriteBatch::new();

    for (height, tree) in source
        .db
        .ironwood_recovery_tree_cf()
        .zs_items_in_range_ordered(..)
    {
        let _ = db
            .ironwood_recovery_tree_cf()
            .with_batch_for_writing(&mut batch)
            .zs_insert(&height, &tree);
        let _ = db
            .ironwood_recovery_anchors_cf()
            .with_batch_for_writing(&mut batch)
            .zs_insert(&tree.root(), &height);
    }
    let tip = source
        .db
        .ironwood_recovery_tip_cf()
        .zs_get(&())
        .expect("the abandoned chain has a tree");
    let _ = db
        .ironwood_recovery_tip_cf()
        .with_batch_for_writing(&mut batch)
        .zs_insert(&(), &tip);
    db.write_batch(batch)
        .expect("writing the abandoned rows succeeds");

    tip.height
}

fn roll_back(config: &Config, network: &Network, target_height: Height) {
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

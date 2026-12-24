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
    request::CheckpointVerifiedBlock,
    service::finalized_state::{
        rollback_finalized_state, vct_fast_sync_fixture::VctFastSyncedChain, DiskWriteBatch,
        FinalizedState, RollbackFinalizedStateOptions, ZakuraDb,
    },
    Config,
};

fn with_recovery_trees(config: Config) -> Config {
    Config {
        recovery_trees: true,
        ..config
    }
}

/// Generates a chain whose first Ironwood notes come a few blocks after the pool activates.
fn chain_with_a_late_first_note() -> Fixture {
    Fixture::with_ironwood_notes(&[1, 3, 0, 2])
}

fn open(config: &Config, network: &Network) -> FinalizedState {
    FinalizedState::new(config, network).expect("the disposable database opens")
}

fn commit(state: &mut FinalizedState, blocks: &[Arc<Block>]) {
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

fn index(height: Height) -> usize {
    usize::try_from(height.0).expect("a test height fits in usize")
}

fn ironwood_activation(network: &Network) -> Height {
    NetworkUpgrade::Nu6_3
        .activation_height(network)
        .expect("the test network activates Ironwood")
}

/// Returns the number of rows in every recovery tree column family.
fn stored_rows(db: &ZakuraDb) -> [usize; 3] {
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
fn assert_tree_matches_blocks(db: &ZakuraDb, blocks: &[Arc<Block>], tip: Height) {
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

/// A tree that misses a block can't continue, and doesn't stop the chain.
#[test]
fn a_gap_is_never_skipped() {
    let _init_guard = zakura_test::init();
    let chain = chain_with_a_late_first_note();
    let network = chain.state.network();
    let activation = ironwood_activation(&network);
    let on_dir = TempDir::new().expect("a temporary directory is created");
    let late_dir = TempDir::new().expect("a temporary directory is created");

    // Turned off for one block after it started.
    let off = config_at(on_dir.path());
    let on = with_recovery_trees(off.clone());
    let stop = index(activation) + 5;
    commit(&mut open(&on, &network), &chain.blocks[..stop]);
    commit(&mut open(&off, &network), &chain.blocks[stop..=stop]);
    let mut state = open(&on, &network);
    commit(&mut state, &chain.blocks[stop + 1..]);
    assert_eq!(state.db.finalized_tip_height(), Some(chain.tip()));
    assert_eq!(
        state.db.ironwood_recovery_tip(),
        chain.blocks[stop - 1].coinbase_height()
    );

    // Turned on after the pool activated.
    let off = config_at(late_dir.path());
    let started = index(activation) + 1;
    commit(&mut open(&off, &network), &chain.blocks[..started]);
    let mut state = open(&with_recovery_trees(off), &network);
    commit(&mut state, &chain.blocks[started..]);
    assert_eq!(state.db.finalized_tip_height(), Some(chain.tip()));
    assert_eq!(stored_rows(&state.db), [0; 3]);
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

    // Copy the rows of the abandoned chain, as if only the blocks had been rolled back.
    let mut other = open(&with_recovery_trees(Config::ephemeral()), &network);
    commit(&mut other, &abandoned.blocks);
    {
        let db = open_unchecked_db(&config, &network);
        let mut batch = DiskWriteBatch::new();
        for (height, tree) in other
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
        let tip = other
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
        assert_eq!(db.ironwood_recovery_tip(), None);
        assert_eq!(db.ironwood_recovery_tree(tip.height), None);
    }

    let mut state = open(&config, &network);
    commit(&mut state, &chain.blocks[1..]);
    assert_tree_matches_blocks(&state.db, &chain.blocks, chain.tip());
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

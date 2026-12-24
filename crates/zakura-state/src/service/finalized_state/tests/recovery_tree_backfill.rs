//! Tests for filling the Ironwood recovery tree from stored blocks, handing it over to the block
//! writer, and keeping it for blocks that are not final yet.

use std::sync::Arc;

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
        assert_tree_matches_blocks, chain_with_a_late_first_note, commit, index,
        ironwood_activation, open, stored_rows, with_recovery_trees,
    },
    recovery_tree_build::Fixture,
    rollback::{child_block_with_history_commitment, coinbase_tx, config_at, ironwood_v6_tx},
};
use crate::{
    config::{PruningConfig, StorageMode},
    request::SemanticallyVerifiedBlock,
    service::{
        finalized_state::{
            recovery_tree_backfill::RecoveryTreeBackfill,
            zakura_db::recovery_tree::{IronwoodRecoveryTreeUpdate, RecoveryTreeOwner},
            DiskWriteBatch, FinalizedState, ZakuraDb,
        },
        non_finalized_state::{Chain, NonFinalizedState},
        write::finalize_best_chain_root,
    },
    Config,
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
        let mut batch = DiskWriteBatch::new();
        batch.prepare_prune_batch(&state.db, missing, Height(missing.0 + 1));
        state
            .db
            .write_batch(batch)
            .expect("deleting a block body succeeds");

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

    // Too short for a real node, so this skips the check of the configured value.
    let config = with_recovery_trees(Config {
        storage_mode: StorageMode::Pruned(PruningConfig { tx_retention: 2 }),
        ..config_at(dir.path())
    });
    let mut state =
        FinalizedState::new_with_debug_without_storage_validation(&config, &network, false, false)
            .expect("the disposable database opens");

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
        let mut chain = chain_with_a_late_first_note();
        chain.blocks.truncate(chain.blocks.len() - 4);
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

    /// Checks that `chain` has the right tree after each of its blocks, and no other trees.
    fn assert_trees_match_blocks(&self, chain: &Chain) {
        let activation = index(ironwood_activation(&self.state.network()));
        let mut expected = IronwoodRecoveryTree::default();
        for block in &self.finalized[activation..] {
            expected.append_block(block).expect("the notes fit");
        }

        for (height, block) in chain.blocks.range(..) {
            expected.append_block(&block.block).expect("the notes fit");
            assert_eq!(
                chain
                    .ironwood_recovery_trees_by_height
                    .get(height)
                    .map(Arc::as_ref),
                Some(&expected),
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
    assert!(forks
        .non_finalized
        .chain_iter()
        .all(|chain| chain.ironwood_recovery_trees_by_height.is_empty()));

    // The backfill leaves blocks to the block writer, so the chains can't have their trees yet.
    backfill(&forks.state.db, 2);
    forks
        .non_finalized
        .fill_ironwood_recovery_trees(&forks.state.db);
    assert!(forks
        .non_finalized
        .chain_iter()
        .all(|chain| chain.ironwood_recovery_trees_by_height.is_empty()));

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

#[test]
fn chains_have_no_trees_unless_the_node_is_configured_to() {
    let _init_guard = zakura_test::init();
    let mut forks = Forks::new();
    forks.state = {
        let mut state = open(&Config::ephemeral(), &forks.state.network());
        commit(&mut state, &forks.finalized);
        state
    };
    forks.grow();
    forks.finalize();

    assert!(forks
        .non_finalized
        .chain_iter()
        .all(|chain| chain.ironwood_recovery_trees_by_height.is_empty()));
    assert_eq!(stored_rows(&forks.state.db), [0; 3]);
}

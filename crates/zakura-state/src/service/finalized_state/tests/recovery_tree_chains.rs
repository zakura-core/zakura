//! Tests for the recovery trees of blocks that are not final yet.

use std::{
    collections::HashSet,
    ops::Range,
    sync::{Arc, LazyLock},
};

use tempfile::TempDir;

use zakura_chain::{
    amount::Amount,
    at_least_one,
    block::{Block, Hash, Height},
    history_tree::HistoryTree,
    ironwood, orchard,
    parameters::{HardcodedRecoveryTrees, Network, NetworkUpgrade},
    recovery_tree::{Ironwood, Orchard, RecoveryTree, CLOSED_POOL_DEPTH, IRONWOOD_DEPTH},
    shielded_pool::ShieldedPool,
    transaction::{LockTime, Transaction},
    transparent::Address,
};

use super::{
    issuance_accounting::child_block_with_history_commitment,
    recovery_tree::{
        assert_trees, commit, create_db_without_the_trees, frontiers, long_chain, open,
        open_read_only, reopen_with_trees, replace_row, stored_rows, with_recovery_trees,
        wrong_frontiers, IRONWOOD_FRONTIER, ORCHARD_FRONTIER,
    },
    recovery_tree_build::{
        chain_past_recovery_activation, index, network_with, tree_from_blocks, RECOVERY_ACTIVATION,
    },
    recovery_tree_recompute::{wait, with_recompute},
    rollback::{coinbase_tx, config_at, ironwood_v6_tx},
};
use crate::{
    error::ValidateContextError,
    request::SemanticallyVerifiedBlock,
    service::{
        finalized_state::{FinalizedState, StoredRecoveryTree, ZakuraDb},
        non_finalized_state::{Chain, ChainRecoveryPool, NonFinalizedState},
        read::recovery_tree::recovery_tree,
        write::finalize_best_chain_root,
    },
    Config,
};

/// A transaction with an Ironwood note. It is random, so the blocks of [`child`] share one: the same notes
/// on the same parent are always the same block.
static NOTE: LazyLock<Arc<Transaction>> = LazyLock::new(|| ironwood_v6_tx(Height(0)).0);

/// Returns a child of `parent` with one Orchard and one Ironwood note for each of `notes`, which must be
/// unique in a chain, followed by `transactions`. The state does not check that Orchard notes are
/// still allowed.
fn child(
    network: &Network,
    parent: &Arc<Block>,
    history_tree: &HistoryTree,
    notes: &[u8],
    transactions: &[Arc<Transaction>],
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
            let mut transaction = NOTE.clone();
            *Arc::make_mut(&mut transaction).expiry_height_mut() = height;
            let Transaction::V6 {
                orchard_shielded_data,
                ironwood_shielded_data: Some(data),
                ..
            } = Arc::make_mut(&mut transaction)
            else {
                unreachable!("the helper returns a transaction with an Ironwood note");
            };
            data.shared_anchor = ironwood::tree::NoteCommitmentTree::default().root();
            let mut action = data.actions.first().clone();
            action.action.cm_x = u64::from(*note).into();
            action.action.nullifier = ironwood_nullifier(*note);
            data.actions = at_least_one![action.clone()];
            // Both pools have the same kind of bundle, but they spend different notes.
            let mut orchard_data = data.clone();
            action.action.nullifier = orchard_nullifier(*note);
            orchard_data.actions = at_least_one![action];
            *orchard_shielded_data = Some(Box::new(orchard_data));
            transaction
        }))
        .chain(transactions.iter().cloned())
        .collect();

    child_block_with_history_commitment(parent, transactions, network, history_tree)
}

/// Returns a transaction that moves `zatoshis` from the Orchard pool into the Ironwood pool and
/// creates the note `number` in each, which must be unique in a chain. The state does not check
/// that Orchard notes are still allowed.
pub(super) fn ironwood_deposit(number: u8, zatoshis: i64) -> Arc<Transaction> {
    let mut transaction = NOTE.clone();
    let Transaction::V6 {
        orchard_shielded_data,
        ironwood_shielded_data: Some(data),
        ..
    } = Arc::make_mut(&mut transaction)
    else {
        unreachable!("the helper returns a transaction with an Ironwood note");
    };
    data.shared_anchor = ironwood::tree::NoteCommitmentTree::default().root();
    let mut action = data.actions.first().clone();
    action.action.cm_x = u64::from(number).into();
    action.action.nullifier = ironwood_nullifier(number);
    data.actions = at_least_one![action.clone()];
    // A positive balance takes value out of a pool, and a negative one puts it in.
    let mut orchard_data = data.clone();
    action.action.nullifier = orchard_nullifier(number);
    orchard_data.actions = at_least_one![action];
    orchard_data.value_balance = Amount::try_from(zatoshis).expect("the value is an amount");
    data.value_balance = Amount::try_from(-zatoshis).expect("the value is an amount");
    *orchard_shielded_data = Some(Box::new(orchard_data));
    transaction
}

/// The nullifier of the Ironwood note that [`child`] spends to make the note `number`.
pub(super) fn ironwood_nullifier(number: u8) -> ironwood::Nullifier {
    nullifier([number, 0])
}

/// The nullifier of the Orchard note that [`child`] spends to make the note `number`.
pub(super) fn orchard_nullifier(number: u8) -> orchard::Nullifier {
    nullifier([number, 1])
}

fn nullifier(start: [u8; 2]) -> orchard::Nullifier {
    let mut nullifier = [0; 32];
    nullifier[..2].copy_from_slice(&start);
    nullifier
        .try_into()
        .expect("a small number is a valid field element")
}

/// Two competing chains on top of a finalized chain.
pub(super) struct Forks {
    pub(super) dir: TempDir,
    pub(super) finalized: Vec<Arc<Block>>,
    /// Every block that was committed to the non-finalized state.
    extended: Vec<Arc<Block>>,
    pub(super) state: FinalizedState,
    pub(super) non_finalized: NonFinalizedState,
}

impl Forks {
    /// Returns a finalized chain that ends before recovery activates, without other chains, on a
    /// network with these hardcoded `trees`.
    pub(super) fn new(trees: HardcodedRecoveryTrees) -> Self {
        // The two chains of `grow` share two blocks, so they have different last Orchard blocks.
        let blocks = &chain_past_recovery_activation().blocks[..index(RECOVERY_ACTIVATION) - 3];
        Self::on_network(&network_with(Some(RECOVERY_ACTIVATION), trees), blocks)
    }

    /// Finalizes `blocks` on a `network` that they are valid on.
    pub(super) fn on_network(network: &Network, blocks: &[Arc<Block>]) -> Self {
        let dir = TempDir::new().expect("a temporary directory is created");
        let mut state = open(&with_recovery_trees(config_at(dir.path())), network);
        commit(&mut state, blocks);
        Self::with_state(dir, state, blocks)
    }

    /// Like [`Self::on_network`], but the finalized trees lack every one of the `blocks`.
    pub(super) fn on_blocks_without_trees(network: &Network, blocks: &[Arc<Block>]) -> Self {
        let dir = TempDir::new().expect("a temporary directory is created");
        let state = reopen_with_trees(&dir, network, blocks);
        Self::with_state(dir, state, blocks)
    }

    fn with_state(dir: TempDir, state: FinalizedState, blocks: &[Arc<Block>]) -> Self {
        Self {
            dir,
            finalized: blocks.to_vec(),
            extended: Vec::new(),
            non_finalized: NonFinalizedState::new(&state.network()),
            state,
        }
    }

    fn finalized_tip(&self) -> Height {
        Height(u32::try_from(self.finalized.len() - 1).expect("a test height fits"))
    }

    /// Opens the finalized state again with `config`.
    pub(super) fn reopen(&mut self, config: &Config) {
        let network = self.state.network();
        // Close the database before opening it again.
        self.state = open(&with_recovery_trees(Config::ephemeral()), &network);
        self.state = open(config, &network);
    }

    /// Commits a child of `parent` with these notes to the non-finalized state.
    pub(super) fn extend(&mut self, parent: &Arc<Block>, notes: &[u8]) -> Arc<Block> {
        self.try_extend(parent, notes, &[])
            .expect("the block extends a chain")
    }

    /// Commits a child of `parent` with these notes and these other transactions to the
    /// non-finalized state, the way the node commits a block that the verifiers accepted. Returns
    /// the error if the state refuses the block.
    pub(super) fn try_extend(
        &mut self,
        parent: &Arc<Block>,
        notes: &[u8],
        transactions: &[Arc<Transaction>],
    ) -> Result<Arc<Block>, ValidateContextError> {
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
        let block = child(&network, parent, &history_tree, notes, transactions);
        let prepared = SemanticallyVerifiedBlock::from(block.clone());
        if is_first {
            self.non_finalized
                .commit_new_chain(prepared, &self.state.db)
        } else {
            self.non_finalized.commit_block(prepared, &self.state.db)
        }?;
        self.extended.push(block.clone());
        Ok(block)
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

    pub(super) fn finalize(&mut self) {
        let root = self
            .non_finalized
            .best_chain()
            .expect("there is a chain")
            .non_finalized_root_hash();
        finalize_best_chain_root(None, &mut self.state, &mut self.non_finalized, None)
            .expect("the best chain is valid");
        self.finalized.push(to_block(&self.extended, root));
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
            assert_eq!(Orchard::chain_trees(chain).heights().count(), 0);
            assert_eq!(Ironwood::chain_trees(chain).heights().count(), 0);
        }
    }

    /// Returns the blocks that `chain` can have a tree of `pool` for.
    fn expected_blocks(&self, pool: ShieldedPool) -> Range<Height> {
        let network = self.state.network();
        let activation = network.recovery_activation_height();
        // Orchard activates at height 7 and Ironwood at height 11.
        let blocks = match pool {
            ShieldedPool::Orchard => Height(7)..activation.unwrap_or(Height(7)),
            _ => Height(11)..Height::MAX,
        };
        match network.recovery_trees().frontier(pool) {
            None => blocks,
            // The node takes a frontier when the block after it is final.
            Some(frontier) if self.finalized_tip() > frontier.end.height => {
                Height(frontier.end.height.0 + 1)
                    ..activation
                        .filter(|_| pool == ShieldedPool::Orchard)
                        .unwrap_or(Height::MAX)
            }
            Some(_) => Height(0)..Height(0),
        }
    }

    /// Checks that `chain` has the right tree of the pool `P` after each of its blocks that belongs in
    /// it, and no other trees.
    fn assert_pool_matches_blocks<P: ChainRecoveryPool<DEPTH>, const DEPTH: u8>(
        &self,
        chain: &Arc<Chain>,
    ) {
        let blocks = self.expected_blocks(P::POOL);
        let network = self.state.network();
        let starts_empty =
            !blocks.is_empty() && network.recovery_trees().frontier(P::POOL).is_none();
        // The notes after the end of the tree are only in blocks that have no tree.
        let mut expected: RecoveryTree<P, DEPTH> =
            tree_from_blocks(&self.finalized, self.finalized_tip());
        let mut heights = HashSet::new();
        for (height, block) in chain.blocks.range(..) {
            let belongs = blocks.contains(height);
            // Before the first block of a tree that starts empty, readers get the empty tree.
            let is_before = starts_empty && *height < blocks.start;
            if belongs {
                expected
                    .append_block(&to_block(&self.extended, block.hash))
                    .expect("the notes fit");
                heights.insert(*height);
            }
            assert_eq!(
                P::chain_trees(chain).tree(*height).map(Arc::as_ref),
                belongs.then_some(&expected),
            );
            assert_eq!(
                recovery_tree(Some(chain), &self.state.db, *height).as_ref(),
                (belongs || is_before).then_some(&expected),
                "wrong {} tree at {height:?}",
                P::POOL
            );
        }
        // The tree of the finalized tip can stay until the first block of the chain is finalized.
        let trees: HashSet<_> = P::chain_trees(chain)
            .heights()
            .filter(|height| *height != self.finalized_tip())
            .collect();
        assert_eq!(trees, heights);
    }

    fn assert_trees_match_blocks(&self, chain: &Arc<Chain>) {
        self.assert_pool_matches_blocks::<Orchard, _>(chain);
        self.assert_pool_matches_blocks::<Ironwood, _>(chain);
    }

    fn assert_all_trees_match_blocks(&self) {
        for chain in self.non_finalized.chain_iter() {
            self.assert_trees_match_blocks(chain);
        }
    }
}

fn to_block(blocks: &[Arc<Block>], hash: Hash) -> Arc<Block> {
    blocks
        .iter()
        .find(|block| block.hash() == hash)
        .expect("the block was committed to the non-finalized state")
        .clone()
}

/// The finalized trees can start from the activation, or from frontiers at or below the finalized tip or
/// in the competing chains.
#[test]
fn competing_chains_have_their_own_trees() {
    let _init_guard = zakura_test::init();
    let mut forks = Forks::new(HardcodedRecoveryTrees::NONE);
    forks.grow();
    forks.finalize();
    let blocks = forks.finalized;
    let tip = Height(u32::try_from(blocks.len() - 1).expect("a test height fits"));

    let mut releases = vec![HardcodedRecoveryTrees::NONE];
    releases.extend([tip.0 - 3, tip.0 - 1, tip.0].map(|at| {
        let at = Height(at);
        frontiers(&blocks, at, at)
    }));
    for trees in releases {
        let network = network_with(Some(RECOVERY_ACTIVATION), trees);
        let mut forks = Forks::on_network(&network, &blocks[..index(tip)]);
        forks.grow();
        forks.assert_all_trees_match_blocks();

        // The third block belongs only to the best chain, so finalizing it drops the other one.
        for remaining_chains in [2, 2, 1, 1] {
            forks.finalize();
            assert_eq!(forks.non_finalized.chain_iter().count(), remaining_chains);
            forks.assert_all_trees_match_blocks();
            assert_trees(&forks.state.db, &forks.finalized, forks.finalized_tip());
        }
        assert_eq!(
            forks.finalized[index(tip)].hash(),
            blocks[index(tip)].hash()
        );
        assert_eq!(forks.finalized_tip(), RECOVERY_ACTIVATION);
        assert!(Orchard::tip(&forks.state.db) < Some(RECOVERY_ACTIVATION));
    }
}

/// The last block before activation can be replaced as long as it is not final, and with it the final
/// root of the Orchard tree. The tree of the chain that became final is the one that stays.
#[test]
fn a_reorg_across_activation_changes_the_final_orchard_tree() {
    let _init_guard = zakura_test::init();
    let mut forks = Forks::new(HardcodedRecoveryTrees::NONE);
    let last = Height(RECOVERY_ACTIVATION.0 - 1);
    let mut parent = forks
        .finalized
        .last()
        .expect("the chain is not empty")
        .clone();
    while parent.coinbase_height() < last.previous().ok() {
        parent = forks.extend(&parent, &[]);
    }
    let best_chain_tree = |forks: &Forks| {
        let chain = forks
            .non_finalized
            .best_chain()
            .expect("there is a best chain");
        Orchard::chain_trees(chain)
            .tree(last)
            .expect("the chain has the tree")
            .clone()
    };

    // The best chain goes past activation. Its later blocks do not change the tree.
    let old = forks.extend(&parent, &[1]);
    let old_tree = best_chain_tree(&forks);
    let at_activation = forks.extend(&old, &[2]);
    assert_eq!(at_activation.coinbase_height(), Some(RECOVERY_ACTIVATION));
    assert_eq!(best_chain_tree(&forks), old_tree);

    // Another chain with as many notes replaces it.
    let new = forks.extend(&parent, &[3]);
    let new = forks.extend(&new, &[4]);
    forks.extend(&new, &[]);
    let new_tree = best_chain_tree(&forks);
    assert_eq!(new_tree.size(), old_tree.size());
    assert_ne!(new_tree.root(), old_tree.root());
    forks.assert_all_trees_match_blocks();

    // The tree is the same once it is final, also after the block at activation and a restart.
    while forks.state.db.finalized_tip_height() < Some(RECOVERY_ACTIVATION) {
        forks.finalize();
        if forks.finalized_tip() < last {
            assert_eq!(best_chain_tree(&forks), new_tree);
        } else {
            assert_eq!(
                Orchard::tree(&forks.state.db, last).as_ref(),
                Some(new_tree.as_ref())
            );
        }
        forks.assert_all_trees_match_blocks();
    }
    forks.reopen(&with_recovery_trees(config_at(forks.dir.path())));
    assert_eq!(
        Orchard::tree(&forks.state.db, last).as_ref(),
        Some(new_tree.as_ref())
    );
    assert_trees(&forks.state.db, &forks.finalized, RECOVERY_ACTIVATION);
}

#[test]
fn invalidating_a_block_removes_its_tree_and_the_later_ones() {
    let _init_guard = zakura_test::init();
    let mut forks = Forks::new(HardcodedRecoveryTrees::NONE);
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
    let mut forks = Forks::new(HardcodedRecoveryTrees::NONE);
    forks.grow();

    let chain = forks.invalidate_and_reconsider_root();

    assert_eq!(chain.blocks.len(), 5);
    forks.assert_trees_match_blocks(&chain);
}

/// Finalizing the winning fork leaves the losing fork's tree storage empty.
#[test]
fn finalizing_the_best_chain_leaves_the_side_chain_without_trees() {
    let _init_guard = zakura_test::init();
    let forks = Forks::new(HardcodedRecoveryTrees::NONE);
    let mut forks = Forks::on_blocks_without_trees(&forks.state.network(), &forks.finalized);
    forks.grow();
    forks.assert_no_chain_has_trees();
    let side = forks
        .non_finalized
        .chain_iter()
        .last()
        .expect("there are two chains")
        .clone();
    while forks.non_finalized.chain_iter().count() > 1 {
        forks.finalize();
    }

    // This is the first block that the chains don't share.
    let last = Height(RECOVERY_ACTIVATION.0 - 1);
    let db = &forks.state.db;
    assert_eq!(db.finalized_tip_height(), Some(last));
    assert_ne!(db.hash(last), Some(side.blocks[&last].hash));
    assert!(Orchard::tree(db, last).is_some());
    assert!(Ironwood::tree(db, last).is_some());
    assert_eq!(Orchard::chain_trees(&side).tree(last), None);
    assert_eq!(Ironwood::chain_trees(&side).tree(last), None);
    assert_eq!(recovery_tree::<Orchard, _>(Some(&side), db, last), None);
    assert_eq!(recovery_tree::<Ironwood, _>(Some(&side), db, last), None);
}

/// A chain that was created before the pool activated starts the tree itself.
#[test]
fn a_chain_can_start_before_the_tree() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    // The first non-finalized block is the last one before the activation of Ironwood.
    let mut forks = Forks::on_network(&chain.state.network(), &chain.blocks[..10]);
    let mut tip = forks.finalized[9].clone();
    for notes in [&[][..], &[1], &[2, 3], &[], &[4]] {
        tip = forks.extend(&tip, notes);
    }
    forks.assert_all_trees_match_blocks();

    for _ in 0..4 {
        forks.finalize();
        forks.assert_all_trees_match_blocks();
        assert_trees(&forks.state.db, &forks.finalized, forks.finalized_tip());
    }
}

/// Without an Orchard cutoff or frontier, only Ironwood tracks the competing chains.
#[test]
fn ironwood_alone_shares_its_tree_across_blocks_without_notes() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let network = network_with(None, HardcodedRecoveryTrees::NONE);
    let mut forks = Forks::on_network(&network, &chain.blocks[..21]);
    let tip = forks.finalized_tip();
    forks.grow();
    forks.finalize();
    assert_eq!(forks.non_finalized.chain_iter().count(), 2);
    forks.assert_all_trees_match_blocks();
    for chain in forks.non_finalized.chain_iter() {
        assert_eq!(Orchard::chain_trees(chain), &Default::default());
        let trees = Ironwood::chain_trees(chain);
        // The fourth block on each fork has no notes.
        let before = trees
            .tree(Height(tip.0 + 3))
            .expect("the third block has notes");
        let after = trees
            .tree(Height(tip.0 + 4))
            .expect("the fourth block has a tree");
        assert!(Arc::ptr_eq(before, after));
    }
}

#[test]
fn competing_chains_share_the_finalized_tree_after_catch_up() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let mut forks = Forks::on_blocks_without_trees(&chain.state.network(), &chain.blocks[..21]);
    forks.grow();
    forks.assert_no_chain_has_trees();
    forks.finalize();
    forks.assert_all_trees_match_blocks();

    let parents: Vec<_> = forks
        .non_finalized
        .chain_iter()
        .map(|chain| {
            Ironwood::chain_trees(chain)
                .tree(forks.finalized_tip())
                .expect("each fork has the finalized parent tree")
        })
        .collect();
    assert_eq!(parents.len(), 2);
    assert!(Arc::ptr_eq(parents[0], parents[1]));
}

/// Chains that were created while the finalized trees lacked blocks get their trees once those have
/// caught up.
#[test]
fn chains_get_their_trees_when_the_finalized_trees_have_caught_up() {
    let _init_guard = zakura_test::init();
    let (chain, network) = long_chain();
    let activation = index(
        network
            .recovery_activation_height()
            .expect("the network has one"),
    );
    let blocks = &chain.blocks[..activation - 3];
    let mut forks = Forks::on_blocks_without_trees(&network, blocks);
    forks.grow();
    // Two commits are not enough to add every stored block.
    let best = forks.non_finalized.best_chain().expect("there is a chain");
    let tip = to_block(&forks.extended, best.non_finalized_tip_hash());
    for _ in 0..2 {
        forks.assert_no_chain_has_trees();
        forks.finalize();
    }
    forks.assert_no_chain_has_trees();
    assert_eq!(forks.non_finalized.chain_iter().count(), 2);

    forks.finalize();
    forks.assert_all_trees_match_blocks();
    assert_trees(&forks.state.db, &forks.finalized, forks.finalized_tip());

    // Later blocks extend the trees that were filled in.
    forks.extend(&tip, &[9]);
    forks.assert_all_trees_match_blocks();
}

/// This also holds for a node that built the trees before, and still has them at its finalized tip.
#[test]
fn chains_have_no_trees_unless_the_node_is_configured_to() {
    let _init_guard = zakura_test::init();
    let mut forks = Forks::new(HardcodedRecoveryTrees::NONE);
    forks.reopen(&config_at(forks.dir.path()));
    let rows = stored_rows(&forks.state.db);
    assert_ne!(rows, [0; 3]);

    forks.grow();
    forks.assert_no_chain_has_trees();
    // The node did not even look up what it would need for the trees.
    for chain in forks.non_finalized.chain_iter() {
        assert_eq!(Orchard::chain_trees(chain), &Default::default());
        assert_eq!(Ironwood::chain_trees(chain), &Default::default());
    }
    forks.invalidate_and_reconsider_root();
    forks.assert_no_chain_has_trees();
    forks.finalize();
    forks.assert_no_chain_has_trees();
    assert_eq!(stored_rows(&forks.state.db), rows);
}

/// Both the writer and the follower learn that the cached trees started from wrong frontiers.
#[test]
fn recompute_refutes_the_frontiers_of_cached_trees() {
    let _init_guard = zakura_test::init();
    let blocks = chain_past_recovery_activation().blocks;
    // Without an activation height, the Orchard tree does not end.
    let network = network_with(None, wrong_frontiers(&blocks));
    let mut forks = Forks::on_network(&network, &blocks);
    forks.grow();
    let config = with_recompute(with_recovery_trees(config_at(forks.dir.path())));
    let follower = open_read_only(&config, &network);
    let best = forks
        .non_finalized
        .best_chain()
        .expect("there is a chain")
        .clone();
    let tip = best.non_finalized_tip_height();
    assert!(Orchard::chain_trees(&best).tree(tip).is_some());
    assert!(Ironwood::chain_trees(&best).tree(tip).is_some());
    let refuted = |db: &ZakuraDb| {
        [
            db.is_recovery_frontier_refuted::<Orchard, CLOSED_POOL_DEPTH>()
                .expect("the Orchard result is readable"),
            db.is_recovery_frontier_refuted::<Ironwood, IRONWOOD_DEPTH>()
                .expect("the Ironwood result is readable"),
        ]
    };
    assert_eq!(refuted(&forks.state.db), [false; 2]);
    assert_eq!(refuted(&follower), [false; 2]);

    forks.reopen(&config);
    wait(&forks.state);
    follower
        .try_catch_up_with_primary()
        .expect("the follower reads the new rows");

    assert_eq!(refuted(&forks.state.db), [true; 2]);
    assert_eq!(refuted(&follower), [true; 2]);

    let table = "hash_by_height";
    for height in [ORCHARD_FRONTIER, IRONWOOD_FRONTIER] {
        let hash = replace_row(&forks.state.db, table, height, Some(vec![1; 31]));
        if height == ORCHARD_FRONTIER {
            assert!(forks
                .state
                .db
                .is_recovery_frontier_refuted::<Orchard, CLOSED_POOL_DEPTH>()
                .is_err());
        } else {
            assert!(forks
                .state
                .db
                .is_recovery_frontier_refuted::<Ironwood, IRONWOOD_DEPTH>()
                .is_err());
        }
        replace_row(&forks.state.db, table, height, hash);
    }
}

/// Nobody can read a tree of a block that is not final if it continues a frontier that a recompute found to
/// be wrong. The chains themselves keep it, and a node that only follows the database never changes them.
#[test]
fn chains_do_not_show_trees_from_a_wrong_frontier() {
    let _init_guard = zakura_test::init();
    let blocks = chain_past_recovery_activation().blocks;
    // Without an activation height, the Orchard tree does not end.
    let network = network_with(None, wrong_frontiers(&blocks));
    let mut forks = Forks::on_network(&network, &blocks);
    forks.grow();
    let config = with_recompute(with_recovery_trees(config_at(forks.dir.path())));
    let follower = open_read_only(&config, &network);
    let best = forks
        .non_finalized
        .best_chain()
        .expect("there is a chain")
        .clone();
    let tip = best.non_finalized_tip_height();
    let has_trees = |db: &ZakuraDb| {
        let orchard = recovery_tree::<Orchard, _>(Some(&best), db, tip).is_some();
        let ironwood = recovery_tree::<Ironwood, _>(Some(&best), db, tip).is_some();
        [orchard, ironwood]
    };
    assert_eq!(has_trees(&forks.state.db), [true; 2]);
    assert_eq!(has_trees(&follower), [true; 2]);

    forks.reopen(&config);
    wait(&forks.state);
    follower
        .try_catch_up_with_primary()
        .expect("the follower reads the new rows");

    assert_eq!(has_trees(&forks.state.db), [false; 2]);
    assert_eq!(has_trees(&follower), [false; 2]);

    // It is the same if the node can't read whether the frontier is wrong.
    let table = "hash_by_height";
    for height in [ORCHARD_FRONTIER, IRONWOOD_FRONTIER] {
        let hash = replace_row(&forks.state.db, table, height, Some(vec![1; 31]));
        assert_eq!(has_trees(&forks.state.db), [false; 2]);
        replace_row(&forks.state.db, table, height, hash);
    }
}

/// A read-only node can follow a node of a version that doesn't know the trees.
#[test]
fn a_read_only_node_adds_chains_to_a_database_without_the_column_families() {
    let _init_guard = zakura_test::init();
    let forks = Forks::new(HardcodedRecoveryTrees::NONE);
    let (network, blocks) = (forks.state.network(), forks.finalized);

    for recovery_trees in [false, true] {
        let dir = TempDir::new().expect("a temporary directory is created");
        let off = config_at(dir.path());
        let mut state = open(&Config::ephemeral(), &network);
        state.db = create_db_without_the_trees(&off, &network);
        commit(&mut state, &blocks);
        let config = Config {
            recovery_trees,
            ..off
        };
        state = open(&Config::ephemeral(), &network);
        state.db = open_read_only(&config, &network);

        let mut forks = Forks::with_state(dir, state, &blocks);
        forks.grow();
        forks.assert_no_chain_has_trees();
        forks.invalidate_and_reconsider_root();
        forks.assert_no_chain_has_trees();
    }
}

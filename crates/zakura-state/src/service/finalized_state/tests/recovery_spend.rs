//! Tests for reading the recovery trees of the best chain, and for the checks of a PQ shielded proof
//! that depend on the chain.

use std::sync::Arc;

use tempfile::TempDir;
use tower::ServiceExt;
use zakura_chain::{
    block::{self, Block, Height},
    parameters::{HardcodedRecoveryTrees, Network, RecoveryFrontier, RecoveryRoot},
    recovery_tree::{
        Ironwood, IronwoodRecoveryTree, Node, Orchard, OrchardRecoveryTree, RecoveryPool,
        RecoveryTree, Sapling, SaplingRecoveryTree, CLOSED_POOL_DEPTH,
    },
    sapling,
    serialization::ZcashDeserialize,
    shielded_pool::ShieldedPool,
    transaction::Transaction,
};

use super::{
    recovery_tree::{
        commit, create_db_without_the_trees, damage, logged_errors, network, open, open_read_only,
        replace_row, store_tree, with_recovery_trees,
    },
    recovery_tree_build::{
        chain_past_recovery_activation, index, network_with, tree_from_blocks, RECOVERY_ACTIVATION,
    },
    recovery_tree_chains::{ironwood_deposit, ironwood_nullifier, orchard_nullifier, Forks},
    recovery_tree_recompute::{
        last_without_notes, right_values, wait, with_recompute, wrong_values,
    },
    rollback::config_at,
};
use crate::{
    error::{RecoverySpendError, ValidateContextError},
    init_read_only,
    service::{
        check::recovery::{
            best_chain_recovery_spend, recovery_spend, transaction as check_payment, RecoverySpend,
        },
        finalized_state::{
            FinalizedState, StoredRecoveryTree, ZakuraDb, IRONWOOD_RECOVERY_ANCHORS,
        },
        non_finalized_state::{Chain, NonFinalizedState},
        read::recovery_tree_state,
    },
    Config, ReadRequest, ReadResponse,
};

/// Spends notes that are not on the chain.
fn unspent(tree: &IronwoodRecoveryTree) -> RecoverySpend {
    ironwood_spend(tree, &[100, 101])
}

/// Returns the anchor for a proof with this `root` of a tree. A tree without notes has none, so then
/// the proof has a made-up one.
fn anchor<P: RecoveryPool>(root: Option<Node<P>>) -> Node<P> {
    root.unwrap_or(Node::from_bytes([0; 32]))
}

fn ironwood_spend(tree: &IronwoodRecoveryTree, notes: &[u8]) -> RecoverySpend {
    RecoverySpend::Ironwood {
        anchor: anchor(tree.root()),
        nullifiers: notes.iter().copied().map(ironwood_nullifier).collect(),
    }
}

/// Checks a spend in the next block of the best chain.
fn check(forks: &Forks, spend: &RecoverySpend) -> Result<(), RecoverySpendError> {
    recovery_spend(&forks.state.db, forks.non_finalized.best_chain(), spend)
}

fn check_finalized(db: &ZakuraDb, spend: &RecoverySpend) -> Result<(), RecoverySpendError> {
    recovery_spend(db, None, spend)
}

const UNKNOWN_IRONWOOD_ANCHOR: Result<(), RecoverySpendError> =
    Err(RecoverySpendError::UnknownAnchor {
        pool: ShieldedPool::Ironwood,
    });

const NO_IRONWOOD_TREE: Result<(), RecoverySpendError> = Err(RecoverySpendError::TreeUnavailable {
    pool: ShieldedPool::Ironwood,
});

/// The height at which the Ironwood pool activates in these tests.
const IRONWOOD_ACTIVATION: Height = Height(11);

/// The tip of the finalized chain that most tests here start with.
const BASE: Height = Height(19);

/// Returns the height of a block after [`BASE`].
fn after_base(blocks: u32) -> Height {
    Height(BASE.0 + blocks)
}

/// Returns a finalized chain up to [`BASE`] without Ironwood notes, on a network where recovery activates
/// at `activation`.
fn forks_with(activation: Option<Height>, trees: HardcodedRecoveryTrees) -> Forks {
    let blocks = &chain_past_recovery_activation().blocks[..=index(BASE)];
    Forks::on_network(&network_with(activation, trees), blocks)
}

/// The recovery trees can be configured on a chain that has not reached NU9.
#[test]
fn a_recovery_envelope_waits_for_nu9_even_with_an_active_tree() {
    let _guard = zakura_test::init();
    let forks = forks_with(Some(after_base(1)), HardcodedRecoveryTrees::NONE);
    assert_eq!(
        check_payment(&forks.state.db, None, &ironwood_payment()),
        Err(RecoverySpendError::NotActive)
    );
}

/// A chain of five blocks with Ironwood notes on top of a finalized chain that has none.
struct IronwoodChain {
    forks: Forks,
    /// The height of the finalized tip before the five blocks.
    base: u32,
    /// The Ironwood recovery tree at the end of that block, and of each block after it.
    trees: Vec<IronwoodRecoveryTree>,
    /// The last of the five blocks.
    tip: Arc<Block>,
}

impl IronwoodChain {
    /// Returns the chain on top of [`BASE`], on a network where recovery activates at `activation`.
    fn new(activation: Height) -> Self {
        Self::with_hardcoded(activation, HardcodedRecoveryTrees::NONE)
    }

    /// Returns the same chain on a node that has these hardcoded values.
    fn with_hardcoded(activation: Height, trees: HardcodedRecoveryTrees) -> Self {
        Self::on(forks_with(Some(activation), trees))
    }

    /// Adds the five blocks to `forks`, which has no Ironwood notes and no other blocks that are not
    /// final.
    fn on(mut forks: Forks) -> Self {
        let mut tip = forks.finalized.last().expect("there are blocks").clone();
        let base = height(&tip).0;
        let mut trees = vec![IronwoodRecoveryTree::default()];
        for notes in [&[1][..], &[2, 3], &[], &[4], &[]] {
            tip = forks.extend(&tip, notes);
            let mut tree = trees.last().expect("there is a tree").clone();
            tree.append_block(&tip).expect("the notes fit");
            trees.push(tree);
        }
        Self {
            forks,
            base,
            trees,
            tip,
        }
    }

    /// Finalizes a block, and returns every block up to it.
    fn finalize(&mut self) -> &[Arc<Block>] {
        self.forks.finalize();
        &self.forks.finalized
    }

    /// Returns what a wallet can read of the Ironwood tree at the end of a block of the best chain.
    fn read(&self, block: u32) -> Option<IronwoodRecoveryTree> {
        recovery_tree_state(
            self.forks.non_finalized.best_chain(),
            &self.forks.state.db,
            self.height(block).into(),
        )
        .expect("the block is in the best chain")
        .ironwood
    }

    /// The height of the block that ends with `trees[block]`.
    fn height(&self, block: u32) -> Height {
        Height(self.base + block)
    }
}

fn height(block: &Arc<Block>) -> Height {
    block.coinbase_height().expect("the block has a height")
}

#[test]
fn an_ironwood_anchor_is_a_root_since_the_block_before_activation() {
    let _init_guard = zakura_test::init();
    // The third block has no notes. So the root that it ends with first appeared a block earlier.
    let mut chain = IronwoodChain::new(after_base(4));

    // The answers must not depend on how many of the blocks are final.
    for finalized in 0..5 {
        for (block, is_valid) in [false, false, true, true, true, true]
            .into_iter()
            .enumerate()
        {
            let expected = if is_valid {
                Ok(())
            } else {
                UNKNOWN_IRONWOOD_ANCHOR
            };
            assert_eq!(
                check(&chain.forks, &unspent(&chain.trees[block])),
                expected,
                "block {block} with {finalized} finalized blocks"
            );
        }

        let wrong_root = RecoverySpend::Ironwood {
            anchor: Node::from_bytes([7; 32]),
            nullifiers: vec![ironwood_nullifier(100)],
        };
        assert_eq!(check(&chain.forks, &wrong_root), UNKNOWN_IRONWOOD_ANCHOR);

        if finalized < 4 {
            chain.forks.finalize();
        }
    }

    // A node without non-finalized blocks gives the same answers for its shorter chain.
    let db = &chain.forks.state.db;
    assert_eq!(db.finalized_tip_height(), Some(chain.height(4)));
    for (block, expected) in [(1, UNKNOWN_IRONWOOD_ANCHOR), (2, Ok(())), (4, Ok(()))] {
        assert_eq!(
            check_finalized(db, &unspent(&chain.trees[block])),
            expected,
            "block {block}"
        );
    }
}

#[test]
fn a_recovery_proof_must_wait_for_activation() {
    let _init_guard = zakura_test::init();
    // The tip is the fifth block, so the next block is the sixth. The network parameter is the only
    // thing that activates recovery.
    for (activation, expected) in [
        (Some(after_base(6)), Ok(())),
        (Some(after_base(7)), Err(RecoverySpendError::NotActive)),
        (None, Err(RecoverySpendError::NotActive)),
    ] {
        let chain = IronwoodChain::on(forks_with(activation, HardcodedRecoveryTrees::NONE));
        assert_eq!(
            check(&chain.forks, &unspent(&chain.trees[5])),
            expected,
            "{activation:?}"
        );
    }
}

/// The request uses the best chain, including the blocks that are not final.
#[tokio::test]
async fn the_read_service_checks_a_recovery_proof() {
    let _init_guard = zakura_test::init();
    let mut chain = IronwoodChain::new(after_base(6));
    chain.finalize();
    let config = with_recovery_trees(config_at(chain.forks.dir.path()));
    let (service, _db, non_finalized) = init_read_only(config, &chain.forks.state.network())
        .expect("the database opens a second time");
    non_finalized.send_replace(chain.forks.non_finalized.clone());

    // Both the root and the spend of note 4 are only in blocks that are not final.
    let request = |notes: &[u8]| {
        let spend = ironwood_spend(&chain.trees[5], notes);
        service
            .clone()
            .oneshot(ReadRequest::CheckRecoverySpend(spend))
    };
    let response = request(&[100]).await.expect("the proof fits the chain");
    assert!(matches!(response, ReadResponse::ValidRecoverySpend));
    let error = request(&[4]).await.expect_err("the note is spent");
    let error = error
        .downcast_ref::<RecoverySpendError>()
        .expect("a recovery spend error");
    assert!(matches!(error, RecoverySpendError::AlreadySpent(_)));
    assert!(error.is_rejection());
}

#[test]
fn only_definitive_spend_errors_are_rejections() {
    let pool = ShieldedPool::Orchard;
    assert!(!RecoverySpendError::ChainChanged.is_rejection());
    assert!(!RecoverySpendError::TreeUnavailable { pool }.is_rejection());
    assert!(RecoverySpendError::NotActive.is_rejection());
    assert!(RecoverySpendError::UnknownAnchor { pool }.is_rejection());
    assert!(RecoverySpendError::RepeatedNullifier.is_rejection());
}

#[tokio::test]
async fn the_read_service_returns_recovery_trees_across_finalization() {
    let _init_guard = zakura_test::init();
    let mut chain = IronwoodChain::new(after_base(6));
    chain.finalize();
    let config = with_recovery_trees(config_at(chain.forks.dir.path()));
    let (service, _db, non_finalized) = init_read_only(config, &chain.forks.state.network())
        .expect("the database opens a second time");
    non_finalized.send_replace(chain.forks.non_finalized.clone());

    for block in [1, 5, 6] {
        let height = chain.height(block);
        let response = service
            .clone()
            .oneshot(ReadRequest::RecoveryTreeState(height.into()))
            .await
            .expect("the read succeeds");
        let ReadResponse::RecoveryTreeState(state) = response else {
            panic!("expected a recovery tree response");
        };
        if block == 6 {
            assert_eq!(state, None);
        } else {
            let state = state.expect("the block is on the best chain");
            assert_eq!(state.height, height);
            assert_eq!(state.ironwood.as_ref(), chain.trees.get(block as usize));
        }
    }
}

#[test]
fn an_anchor_of_a_competing_chain_is_unknown() {
    let _init_guard = zakura_test::init();
    let mut forks = forks_with(Some(after_base(1)), HardcodedRecoveryTrees::NONE);
    let base = forks.finalized.last().expect("there are blocks").clone();
    let mut tree = IronwoodRecoveryTree::default();
    let fork = forks.extend(&base, &[1]);
    tree.append_block(&fork).expect("the notes fit");

    let side = forks.extend(&fork, &[2]);
    let mut side_tree = tree.clone();
    side_tree.append_block(&side).expect("the notes fit");

    let best = forks.extend(&fork, &[3, 4]);
    assert_ne!(best.hash(), side.hash());
    let mut best_tree = tree.clone();
    best_tree.append_block(&best).expect("the notes fit");
    forks.extend(&best, &[]);

    assert_eq!(check(&forks, &unspent(&tree)), Ok(()));
    assert_eq!(check(&forks, &unspent(&best_tree)), Ok(()));
    assert_eq!(check(&forks, &unspent(&side_tree)), UNKNOWN_IRONWOOD_ANCHOR);
    // The note of the competing chain is not spent on this one.
    assert_eq!(check(&forks, &ironwood_spend(&tree, &[2])), Ok(()));

    // A reader can still have the chain that lost, when the blocks of the other one are final.
    let lost = forks
        .non_finalized
        .chain_iter()
        .find(|chain| chain.non_finalized_tip_hash() == side.hash())
        .expect("there are two chains")
        .clone();
    forks.finalize();
    // Finalizing the shared parent still lets a reader check either fork.
    for (tree, expected) in [
        (&tree, Ok(())),
        (&side_tree, Ok(())),
        (&best_tree, UNKNOWN_IRONWOOD_ANCHOR),
    ] {
        assert_eq!(
            recovery_spend(&forks.state.db, Some(&lost), &unspent(tree)),
            expected
        );
    }

    let spend = ironwood_spend(&side_tree, &[3]);
    let db = &forks.state.db;
    assert_eq!(recovery_spend(db, Some(&lost), &spend), Ok(()));
    forks.finalize();
    let db = &forks.state.db;

    // Only the winner spent note 3. Its nullifier must not count against the losing root.
    assert_eq!(
        recovery_spend(db, Some(&lost), &spend),
        Err(RecoverySpendError::ChainChanged)
    );
    assert_eq!(check(&forks, &spend), UNKNOWN_IRONWOOD_ANCHOR);

    // A fresh snapshot can settle the check. Two stale snapshots exhaust the retry.
    let winner = forks.non_finalized.best_chain().cloned();
    for (second, expected) in [
        (winner, UNKNOWN_IRONWOOD_ANCHOR),
        (Some(lost.clone()), Err(RecoverySpendError::ChainChanged)),
    ] {
        let mut snapshots = [Some(lost.clone()), second].into_iter();
        let latest = || snapshots.next().expect("at most two attempts");
        assert_eq!(best_chain_recovery_spend(db, latest, &spend), expected);
        assert_eq!(snapshots.len(), 0);
    }

    // Looking up the winner by hash must never return the loser's tree at the same height.
    let read = |id| recovery_tree_state(Some(&lost), db, id);
    assert_eq!(read(side.hash().into()), None);
    let state = recovery_tree_state(forks.non_finalized.best_chain(), db, best.hash().into())
        .expect("the winning block is final");
    assert_eq!(state.hash, best.hash());
    assert_eq!(state.ironwood, Some(best_tree));
    assert_eq!(read(best.hash().into()), Some(state.clone()));
    assert_eq!(read(state.height.into()), Some(state));
}

#[test]
fn a_note_can_only_be_recovered_once() {
    let _init_guard = zakura_test::init();
    let mut chain = IronwoodChain::new(after_base(1));
    chain.forks.finalize();

    let spend = |notes: &[u8]| ironwood_spend(&chain.trees[5], notes);
    let check = |notes: &[u8]| check(&chain.forks, &spend(notes));
    assert_eq!(check(&[100, 101]), Ok(()));
    assert_eq!(
        check(&[100, 100]),
        Err(RecoverySpendError::RepeatedNullifier)
    );
    // The first note was spent in a finalized block, and the fourth in a later one.
    for spent in [1, 4] {
        let result = check(&[100, spent]);
        assert!(
            matches!(result, Err(RecoverySpendError::AlreadySpent(_))),
            "note {spent}: {result:?}"
        );
    }
}

/// A node that lacks a root must not call it wrong, because the proof can be valid.
#[test]
fn a_node_without_every_root_does_not_judge_an_anchor() {
    let _init_guard = zakura_test::init();
    // Recovery can also activate before the pool, or together with it.
    for activation in [Height(0), IRONWOOD_ACTIVATION, after_base(3)] {
        let mut chain = IronwoodChain::new(activation);
        for _ in 0..4 {
            chain.forks.finalize();
        }
        let spend = unspent(&chain.trees[2]);
        assert_eq!(check(&chain.forks, &spend), Ok(()), "{activation:?}");

        // A node that does not build the trees has none.
        let mut state = open(&Config::ephemeral(), &chain.forks.state.network());
        commit(&mut state, &chain.forks.finalized);
        assert_eq!(
            check_finalized(&state.db, &spend),
            NO_IRONWOOD_TREE,
            "{activation:?}"
        );
    }
}

/// A node that starts from a hardcoded frontier lacks the roots before it, and some of those can still
/// be valid.
#[test]
fn a_node_does_not_judge_an_anchor_from_before_its_frontier() {
    let _init_guard = zakura_test::init();
    let mut chain = IronwoodChain::new(after_base(3));
    chain.finalize();
    let blocks = chain.finalize();
    let frontier = blocks.last().expect("there are blocks");
    let frontier = RecoveryFrontier::new(height(frontier), frontier.hash(), &chain.trees[2]);
    assert_eq!(frontier.end.height, chain.height(2));

    // The first valid root is the one of the block before activation. A frontier that lacks it is refused,
    // so the node has trees only in the last case.
    for activation in 0..4 {
        let mut chain = IronwoodChain::with_hardcoded(
            after_base(activation),
            HardcodedRecoveryTrees {
                ironwood: Some(frontier.clone()),
                ..HardcodedRecoveryTrees::NONE
            },
        );
        for finalized in 0..5 {
            // A node takes a frontier together with the block after it.
            let has_frontier = activation == 3 && finalized >= 3;
            for (block, tree) in chain.trees.iter().enumerate() {
                let expected = match (has_frontier, block) {
                    (false, _) => NO_IRONWOOD_TREE,
                    (true, 0 | 1) => UNKNOWN_IRONWOOD_ANCHOR,
                    (true, _) => Ok(()),
                };
                assert_eq!(
                    check(&chain.forks, &unspent(tree)),
                    expected,
                    "{activation} {finalized} {block}"
                );
            }

            for block in 0..6 {
                let expected =
                    (has_frontier && block >= 2).then(|| &chain.trees[index(Height(block))]);
                assert_eq!(chain.read(block).as_ref(), expected, "{finalized} {block}");
            }

            if finalized < 4 {
                chain.finalize();
            }
        }
    }
}

/// The tree of the finalized chain can end before the first tree of the blocks after it: a node can follow
/// the database of another one, which stops building the trees.
#[test]
fn a_node_with_a_gap_between_its_trees_does_not_judge_an_anchor() {
    let _init_guard = zakura_test::init();
    // The first valid root is the one before the pool, the first one with a note, and one in the gap.
    for activation in [Height(0), after_base(2), after_base(4)] {
        let mut chain = IronwoodChain::new(activation);
        for _ in 0..4 {
            chain.finalize();
        }
        let db = &chain.forks.state.db;
        assert_eq!(check(&chain.forks, &unspent(&chain.trees[5])), Ok(()));

        // The best chain still has the tree of the last block.
        let mut tip = Ironwood::usable(db)
            .expect("the database is readable")
            .expect("the tree has blocks")
            .tip;
        tip.height = chain.height(1);
        tip.hash = db.hash(tip.height).expect("the block is final");
        store_tree(db, tip, chain.trees[1].clone());

        for (block, tree) in (0..).zip(&chain.trees) {
            let expected = (block <= 1 || block == 5).then_some(tree);
            assert_eq!(chain.read(block).as_ref(), expected, "{block}");
            assert_eq!(
                check(&chain.forks, &unspent(tree)),
                NO_IRONWOOD_TREE,
                "{activation:?} {block}"
            );
        }
    }
}

/// The trees of the blocks that are not final continue the finalized tree, so they are wrong if that
/// one started from a wrong hardcoded frontier.
#[test]
fn a_node_with_a_wrong_frontier_does_not_judge_an_anchor() {
    let _init_guard = zakura_test::init();
    let mut chain = IronwoodChain::new(after_base(3));
    chain.finalize();
    let last = chain.finalize().last().expect("there are blocks").clone();
    let mut tree = IronwoodRecoveryTree::default();
    tree.append(&[[1; 64]; 3]).expect("the tree has room");
    assert_eq!(tree.size(), chain.trees[2].size());
    let wrong = RecoveryFrontier::new(height(&last), last.hash(), &tree);

    // The third block has no notes, so it ends with the root of the frontier.
    for activation in [after_base(3), after_base(4)] {
        let mut chain = IronwoodChain::with_hardcoded(
            activation,
            HardcodedRecoveryTrees {
                ironwood: Some(wrong.clone()),
                ..HardcodedRecoveryTrees::NONE
            },
        );
        // The node takes the frontier with the block after it.
        for _ in 0..3 {
            chain.finalize();
        }
        let wrong_root = RecoverySpend::Ironwood {
            anchor: Node::from_bytes(wrong.end.root.expect("the frontier has notes")),
            nullifiers: vec![ironwood_nullifier(100)],
        };
        let right_root = unspent(&chain.trees[2]);
        assert_eq!(check(&chain.forks, &wrong_root), Ok(()));
        // Without a recompute, the node can't know that these trees are wrong.
        assert!((2..6).all(|block| chain.read(block).is_some()));

        let config = with_recovery_trees(config_at(chain.forks.dir.path()));
        chain.forks.reopen(&with_recompute(config));
        wait(&chain.forks.state);
        assert_eq!(Ironwood::tip(&chain.forks.state.db), None);

        for block in 0..6 {
            assert_eq!(chain.read(block), None, "{block}");
        }
        for spend in [&wrong_root, &right_root] {
            assert_eq!(
                check(&chain.forks, spend),
                NO_IRONWOOD_TREE,
                "{activation:?}"
            );
        }
    }
}

/// A node that follows the database of another one can have a chain without trees, although the tree of
/// the finalized chain is complete.
#[test]
fn a_node_without_the_trees_of_new_blocks_does_not_judge_an_anchor() {
    let _init_guard = zakura_test::init();
    let with_trees = forks_with(Some(after_base(1)), HardcodedRecoveryTrees::NONE);
    let forks = Forks::on_blocks_without_trees(&with_trees.state.network(), &with_trees.finalized);
    let mut chain = IronwoodChain::on(forks);
    chain.forks.state = with_trees.state;

    let db = &chain.forks.state.db;
    assert_eq!(Ironwood::tip(db), db.finalized_tip_height());
    assert_eq!(chain.read(0).as_ref(), Some(&chain.trees[0]));
    for tree in &chain.trees {
        assert_eq!(check(&chain.forks, &unspent(tree)), NO_IRONWOOD_TREE);
    }
}

/// Recovery can activate before the pool. Until the pool has a note, no anchor is right, and the node
/// knows that.
#[test]
fn there_is_no_anchor_before_the_pool_activates() {
    let _init_guard = zakura_test::init();
    let network = network_with(Some(Height(1)), HardcodedRecoveryTrees::NONE);
    let blocks = index(IRONWOOD_ACTIVATION) - 1;
    let mut state = open(&with_recovery_trees(Config::ephemeral()), &network);
    commit(
        &mut state,
        &chain_past_recovery_activation().blocks[..blocks],
    );
    assert_eq!(Ironwood::tip(&state.db), None);

    let mut other = IronwoodRecoveryTree::default();
    other.append(&[[1; 64]]).expect("the tree has room");
    for tree in [IronwoodRecoveryTree::default(), other] {
        assert_eq!(
            check_finalized(&state.db, &unspent(&tree)),
            UNKNOWN_IRONWOOD_ANCHOR
        );
    }
}

/// A chain in which the pool activates has every tree itself, so it needs none from the database.
#[test]
fn the_pool_can_activate_in_a_block_that_is_not_final() {
    let _init_guard = zakura_test::init();
    let pool = IRONWOOD_ACTIVATION;
    let blocks = &chain_past_recovery_activation().blocks[..index(pool)];

    // There is no root before the first note, which is in the first block.
    for (activation, first_valid) in [(Height(1), 1), (Height(pool.0 + 2), 2)] {
        let network = network_with(Some(activation), HardcodedRecoveryTrees::NONE);
        let mut chain = IronwoodChain::on(Forks::on_network(&network, blocks));
        assert_eq!(chain.height(1), pool);

        for finalized in 0..5 {
            for (block, tree) in (0..).zip(&chain.trees) {
                assert_eq!(
                    chain.read(block).as_ref(),
                    Some(tree),
                    "{finalized} {block}"
                );
                let expected = if block < first_valid {
                    UNKNOWN_IRONWOOD_ANCHOR
                } else {
                    Ok(())
                };
                assert_eq!(
                    check(&chain.forks, &unspent(tree)),
                    expected,
                    "{activation:?} {finalized} {block}"
                );
            }
            if finalized < 4 {
                chain.finalize();
            }
        }
    }
}

/// A block before the first note has no root, so it adds no anchor, whether the block is final or not.
#[test]
fn a_new_block_before_the_first_note_adds_no_anchor() {
    let _init_guard = zakura_test::init();

    for activation in (0..4).map(after_base) {
        let mut forks = forks_with(Some(activation), HardcodedRecoveryTrees::NONE);
        let mut tip = forks.finalized.last().expect("there are blocks").clone();
        for notes in [&[][..], &[], &[1]] {
            tip = forks.extend(&tip, notes);
        }
        let mut tree = IronwoodRecoveryTree::default();
        tree.append_block(&tip).expect("the notes fit");

        for finalized in 0..3 {
            assert_eq!(
                check(&forks, &unspent(&IronwoodRecoveryTree::default())),
                UNKNOWN_IRONWOOD_ANCHOR,
                "{activation:?} {finalized}"
            );
            assert_eq!(check(&forks, &unspent(&tree)), Ok(()));
            if finalized < 2 {
                forks.finalize();
            }
        }
    }
}

/// A root can stay in the database after its block has left the chain.
#[test]
fn a_root_above_the_last_block_of_the_tree_is_unknown() {
    let _init_guard = zakura_test::init();
    let mut chain = IronwoodChain::new(after_base(1));
    for _ in 0..4 {
        chain.forks.finalize();
    }
    let db = &chain.forks.state.db;
    let tip = Ironwood::tip(db).expect("the tree has blocks");
    let anchor = Node::from_bytes([7; 32]);
    let spend = RecoverySpend::Ironwood {
        anchor,
        nullifiers: vec![ironwood_nullifier(100)],
    };

    for (height, expected) in [(tip, Ok(())), (Height(tip.0 + 1), UNKNOWN_IRONWOOD_ANCHOR)] {
        db.ironwood_recovery_anchors_cf()
            .new_batch_for_writing()
            .zs_insert(&anchor, &height)
            .write_batch()
            .expect("the database is writable");
        assert_eq!(check_finalized(db, &spend), expected, "{height:?}");
    }
}

/// A node that can't read whether it has a root says so, and does not call the anchor wrong.
#[test]
fn a_root_that_can_not_be_read_is_not_judged() {
    let _init_guard = zakura_test::init();
    let mut chain = IronwoodChain::new(after_base(1));
    for _ in 0..4 {
        chain.forks.finalize();
    }
    let db = &chain.forks.state.db;
    let root = chain.trees[2].root().expect("the tree has notes");
    damage(db, IRONWOOD_RECOVERY_ANCHORS, root, vec![1; 2]);

    let expected = [
        UNKNOWN_IRONWOOD_ANCHOR,
        Ok(()),
        NO_IRONWOOD_TREE,
        NO_IRONWOOD_TREE,
        Ok(()),
    ];
    for (block, expected) in expected.into_iter().enumerate() {
        let spend = unspent(&chain.trees[block]);
        assert_eq!(check_finalized(db, &spend), expected, "{block}");
    }
}

/// If the node can't tell whether its tree is right, looking up an anchor is an error. It is not an answer.
#[test]
fn an_anchor_is_not_looked_up_in_a_tree_that_can_not_be_checked() {
    let _init_guard = zakura_test::init();
    let mut chain = IronwoodChain::new(after_base(1));
    for _ in 0..4 {
        chain.forks.finalize();
    }
    let db = &chain.forks.state.db;
    let tip = Ironwood::tip(db).expect("the tree has blocks");
    let root = chain.trees[2].root().expect("the tree has notes");
    assert!(matches!(
        db.ironwood_recovery_anchor_height(&root),
        Ok(Some(_))
    ));

    let hash = replace_row(db, "hash_by_height", tip, Some(vec![1; 31]));
    assert!(db.ironwood_recovery_anchor_height(&root).is_err());
    // The node checks the format when it closes the database.
    replace_row(db, "hash_by_height", tip, hash);
}

/// A database from a version that doesn't know the recovery trees has no table for a recomputed tree. A
/// read-only node that follows it can still use the hardcoded Sapling root, also without the trees option.
#[test]
fn a_read_only_node_without_the_tables_uses_the_sapling_root() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let root = right_values(&chain.blocks)
        .sapling
        .expect("Sapling is frozen");
    let network = network_with_sapling_root(Some(root));
    let dir = TempDir::new().expect("a temporary directory is created");
    let off = config_at(dir.path());
    let mut state = open(&Config::ephemeral(), &network);
    state.db = create_db_without_the_trees(&off, &network);
    commit(&mut state, &chain.blocks);
    drop(state);

    for config in [off.clone(), with_recovery_trees(off)] {
        let db = open_read_only(&config, &network);
        let trees = recovery_tree_state(None, &db, chain.tip().into()).expect("the block exists");
        assert_eq!(trees.sapling, Some(root));
        assert_eq!(check_finalized(&db, &sapling_spend(&root)), Ok(()));
    }
}

/// Returns a node whose trees end with the block at `built`, and which has finalized all but the last of
/// `blocks`. It catches up with the next one.
fn node_with_trees_up_to(
    dir: &TempDir,
    network: &Network,
    blocks: &[Arc<Block>],
    built: Height,
) -> FinalizedState {
    let off = config_at(dir.path());
    let on = with_recovery_trees(off.clone());
    let next = index(built) + 1;
    commit(&mut open(&on, network), &blocks[..next]);
    commit(&mut open(&off, network), &blocks[next..blocks.len() - 1]);
    let state = open(&on, network);
    assert_eq!(Ironwood::tip(&state.db), Some(built));
    state
}

#[test]
fn a_node_that_still_builds_the_tree_does_not_judge_an_anchor() {
    let _init_guard = zakura_test::init();
    let blocks = chain_past_recovery_activation().blocks;
    let network = network_with(Some(IRONWOOD_ACTIVATION), HardcodedRecoveryTrees::NONE);
    let built = Height(IRONWOOD_ACTIVATION.0 + 2);
    let spend = unspent(&tree_from_blocks(&blocks, tip_of(&blocks)));

    let dir = TempDir::new().expect("a temporary directory is created");
    let mut state = node_with_trees_up_to(&dir, &network, &blocks, built);
    assert_eq!(check_finalized(&state.db, &spend), NO_IRONWOOD_TREE);

    commit(&mut state, &blocks[blocks.len() - 1..]);
    assert_eq!(check_finalized(&state.db, &spend), Ok(()));
}

const NO_SAPLING_ROOT: Result<(), RecoverySpendError> = Err(RecoverySpendError::TreeUnavailable {
    pool: ShieldedPool::Sapling,
});

const UNKNOWN_SAPLING_ANCHOR: Result<(), RecoverySpendError> =
    Err(RecoverySpendError::UnknownAnchor {
        pool: ShieldedPool::Sapling,
    });

/// Spends notes that are not on the chain, with the hardcoded root as the anchor.
fn sapling_spend(root: &RecoveryRoot) -> RecoverySpend {
    sapling_spend_of(root, vec![sapling::Nullifier::from([9; 32])])
}

fn sapling_spend_of(root: &RecoveryRoot, nullifiers: Vec<sapling::Nullifier>) -> RecoverySpend {
    RecoverySpend::Sapling {
        anchor: anchor(root.root.map(Node::from_bytes)),
        nullifiers,
    }
}

/// Returns a network that has only a hardcoded Sapling root, and where recovery is always active.
fn network_with_sapling_root(root: Option<RecoveryRoot>) -> Network {
    network_with(
        Some(Height(1)),
        HardcodedRecoveryTrees {
            sapling: root,
            ..HardcodedRecoveryTrees::NONE
        },
    )
}

/// A node that can't compare the hardcoded root with its chain does not use it, and logs that once.
#[test]
fn a_sapling_root_that_can_not_be_checked_is_not_used() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let root = right_values(&chain.blocks)
        .sapling
        .expect("Sapling is frozen");
    let network = network_with_sapling_root(Some(root));

    for hash in [Some(vec![1; 31]), None] {
        let mut state = open(&Config::ephemeral(), &network);
        commit(&mut state, &chain.blocks);
        let original = replace_row(&state.db, "hash_by_height", root.height, hash);

        let ((), errors) = logged_errors(|| {
            let trees =
                recovery_tree_state(None, &state.db, chain.tip().into()).expect("the block exists");
            assert_eq!(trees.sapling, None);
            assert_eq!(
                check_finalized(&state.db, &sapling_spend(&root)),
                NO_SAPLING_ROOT
            );
        });

        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(!state.db.is_recovery_tree_stopped(ShieldedPool::Sapling));
        replace_row(&state.db, "hash_by_height", root.height, Some(vec![1; 32]));
        let ((), errors) = logged_errors(|| {
            assert_eq!(state.db.sapling_recovery_root(), None);
            assert_eq!(state.db.sapling_recovery_root(), None);
        });
        assert_eq!(errors.len(), 1, "{errors:?}");
        replace_row(&state.db, "hash_by_height", root.height, original);
        assert_eq!(state.db.sapling_recovery_root(), Some(root));
    }
}

/// The hardcoded root is the only Sapling anchor. It does not need the recovery trees option.
#[test]
fn sapling_has_one_anchor() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let root = right_values(&chain.blocks)
        .sapling
        .expect("Sapling is frozen");
    let earlier = (0..root.height.0)
        .rev()
        .map(|height| {
            let tree: SaplingRecoveryTree = tree_from_blocks(&chain.blocks, Height(height));
            RecoveryRoot::new(root.height, root.hash, &tree)
        })
        .find(|earlier| earlier.root != root.root)
        .expect("the tree was empty once");

    let mut state = open(&Config::ephemeral(), &network_with_sapling_root(Some(root)));
    for block in &chain.blocks {
        commit(&mut state, std::slice::from_ref(block));
        let tip = height(block);
        let (right, other) = if tip < root.height {
            (NO_SAPLING_ROOT, NO_SAPLING_ROOT)
        } else {
            (Ok(()), UNKNOWN_SAPLING_ANCHOR)
        };
        let check = |root| check_finalized(&state.db, &sapling_spend(root));
        assert_eq!(check(&root), right, "{tip:?}");
        assert_eq!(check(&earlier), other, "{tip:?}");
    }

    // A spent note stays spent, and one proof can't spend a note twice.
    let spent = *chain
        .blocks
        .iter()
        .flat_map(|block| block.sapling_nullifiers())
        .next()
        .expect("the chain spends a Sapling note");
    let check = |nullifiers| check_finalized(&state.db, &sapling_spend_of(&root, nullifiers));
    let result = check(vec![spent]);
    assert!(
        matches!(result, Err(RecoverySpendError::AlreadySpent(_))),
        "{result:?}"
    );
    assert_eq!(
        check(vec![sapling::Nullifier::from([9; 32]); 2]),
        Err(RecoverySpendError::RepeatedNullifier)
    );

    // The notes are looked up before the anchor, which can need a replay of the Sapling history.
    // So a spent or repeated note is refused whatever the anchor is.
    let check = |nullifiers| check_finalized(&state.db, &sapling_spend_of(&earlier, nullifiers));
    let result = check(vec![spent]);
    assert!(
        matches!(result, Err(RecoverySpendError::AlreadySpent(_))),
        "{result:?}"
    );
    assert_eq!(
        check(vec![sapling::Nullifier::from([9; 32]); 2]),
        Err(RecoverySpendError::RepeatedNullifier)
    );
}

/// The block of the root can be in the best chain before it is final.
#[test]
fn a_sapling_root_must_be_final() {
    let _init_guard = zakura_test::init();
    let mut chain = IronwoodChain::new(Height(1));
    let blocks = chain.finalize();
    let last = height(blocks.last().expect("there are blocks"));
    let tree: SaplingRecoveryTree = tree_from_blocks(blocks, last);
    let root = RecoveryRoot::new(last, blocks[index(last)].hash(), &tree);

    let mut chain = IronwoodChain::with_hardcoded(
        Height(1),
        HardcodedRecoveryTrees {
            sapling: Some(root),
            ..HardcodedRecoveryTrees::NONE
        },
    );
    let spend = sapling_spend(&root);
    assert_eq!(check(&chain.forks, &spend), NO_SAPLING_ROOT);
    chain.finalize();
    assert_eq!(check(&chain.forks, &spend), Ok(()));
}

/// A Sapling or Orchard note can also be spent in a block that is not final yet.
#[test]
fn a_spend_in_a_new_block_counts() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let trees = right_values(&chain.blocks);
    let root = trees.sapling.expect("Sapling is frozen");
    let mut forks = Forks::on_network(&network(&trees), &chain.blocks);
    let sapling_note = sapling::Nullifier::from([9; 32]);
    let spends = [
        sapling_spend_of(&root, vec![sapling_note]),
        orchard_spend(&chain.blocks, LAST_ORCHARD, &[1]),
    ];
    for spend in &spends {
        assert_eq!(check(&forks, spend), Ok(()));
    }

    forks.extend(chain.blocks.last().expect("there are blocks"), &[1]);
    let best = forks.non_finalized.best_chain().expect("there is a chain");
    let mut best = Chain::clone(best);
    // The transaction of the helper spends an Orchard note. Let it spend the Sapling note as well.
    let spent_in = &best.orchard_nullifiers[&orchard_nullifier(1)];
    best.sapling_nullifiers = [(sapling_note, *spent_in)].into_iter().collect();
    let best = Arc::new(best);
    for spend in &spends {
        let result = recovery_spend(&forks.state.db, Some(&best), spend);
        assert!(
            matches!(result, Err(RecoverySpendError::AlreadySpent(_))),
            "{spend:?}: {result:?}"
        );
    }
}

/// Without a root that it can use, a node can't tell whether an anchor is right.
#[test]
fn a_node_without_a_right_sapling_root_does_not_judge_an_anchor() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let right = right_values(&chain.blocks)
        .sapling
        .expect("Sapling is frozen");
    let wrong = wrong_values(&chain.blocks)
        .sapling
        .expect("there is a root");

    let mut state = open(&Config::ephemeral(), &network_with_sapling_root(None));
    commit(&mut state, &chain.blocks);
    assert_eq!(
        check_finalized(&state.db, &sapling_spend(&right)),
        NO_SAPLING_ROOT
    );

    // The hardcoded root belongs to another chain, or can't be the final one.
    let mut other_block = right;
    other_block.hash = chain.blocks[0].hash();
    let mut other_count = right;
    other_count.notes += 1;
    for root in [other_block, other_count] {
        let network = network_with_sapling_root(Some(root));
        let mut state = open(&Config::ephemeral(), &network);
        commit(&mut state, &chain.blocks);
        let (result, errors) = logged_errors(|| check_finalized(&state.db, &sapling_spend(&root)));
        assert_eq!(result, NO_SAPLING_ROOT);
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(errors[0].contains("the hardcoded Sapling recovery root is unavailable"));
        assert!(!state.db.is_recovery_tree_stopped(ShieldedPool::Sapling));
    }

    // The node computes the root again from its blocks, and finds that the hardcoded one is wrong.
    let dir = TempDir::new().expect("a temporary directory is created");
    let network = network_with_sapling_root(Some(wrong));
    commit(&mut open(&config_at(dir.path()), &network), &chain.blocks);
    let state = open(&with_recompute(config_at(dir.path())), &network);
    wait(&state);
    for root in [&right, &wrong] {
        assert_eq!(
            check_finalized(&state.db, &sapling_spend(root)),
            NO_SAPLING_ROOT
        );
    }
    let trees = recovery_tree_state(None, &state.db, chain.tip().into()).expect("the block exists");
    assert_eq!(trees.sapling, None);
}

/// The last block of the Orchard recovery tree.
const LAST_ORCHARD: Height = Height(RECOVERY_ACTIVATION.0 - 1);

const NO_ORCHARD_TREE: Result<(), RecoverySpendError> = Err(RecoverySpendError::TreeUnavailable {
    pool: ShieldedPool::Orchard,
});

/// Spends notes with the root of the Orchard recovery tree at the end of the block at `tip`.
fn orchard_spend(blocks: &[Arc<Block>], tip: Height, notes: &[u8]) -> RecoverySpend {
    let tree = tree_from_blocks::<Orchard, CLOSED_POOL_DEPTH>(blocks, tip.min(LAST_ORCHARD));
    RecoverySpend::Orchard {
        anchor: anchor(tree.root()),
        nullifiers: notes.iter().copied().map(orchard_nullifier).collect(),
    }
}

#[test]
fn orchard_has_one_anchor() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let blocks = &chain.blocks;
    let last = orchard_spend(blocks, LAST_ORCHARD, &[100]);
    let mut earlier = Height(LAST_ORCHARD.0 - 1);
    while orchard_spend(blocks, earlier, &[100]) == last {
        earlier = Height(earlier.0 - 1);
    }
    let earlier = orchard_spend(blocks, earlier, &[100]);

    let mut state = open(
        &with_recovery_trees(Config::ephemeral()),
        &chain.state.network(),
    );
    for block in blocks {
        commit(&mut state, std::slice::from_ref(block));
        let tip = height(block);
        let (right, other) = if tip < LAST_ORCHARD {
            let not_active = Err(RecoverySpendError::NotActive);
            (not_active.clone(), not_active)
        } else {
            let pool = ShieldedPool::Orchard;
            (Ok(()), Err(RecoverySpendError::UnknownAnchor { pool }))
        };
        assert_eq!(check_finalized(&state.db, &last), right);
        assert_eq!(check_finalized(&state.db, &earlier), other);
    }

    // A spent note stays spent, and one proof can't spend a note twice.
    let spent = *blocks
        .iter()
        .flat_map(|block| block.orchard_nullifiers())
        .next()
        .expect("the chain spends an Orchard note");
    let mut spend = last;
    if let RecoverySpend::Orchard { nullifiers, .. } = &mut spend {
        *nullifiers = vec![spent];
    }
    let result = check_finalized(&state.db, &spend);
    assert!(
        matches!(result, Err(RecoverySpendError::AlreadySpent(_))),
        "{result:?}"
    );
    assert_eq!(
        check_finalized(&state.db, &orchard_spend(blocks, LAST_ORCHARD, &[100, 100])),
        Err(RecoverySpendError::RepeatedNullifier)
    );
}

#[test]
fn orchard_needs_an_activation_height_and_a_tree() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let spend = orchard_spend(&chain.blocks, LAST_ORCHARD, &[100]);

    let network = network_with(None, HardcodedRecoveryTrees::NONE);
    let mut state = open(&with_recovery_trees(Config::ephemeral()), &network);
    commit(&mut state, &chain.blocks);
    assert_eq!(
        check_finalized(&state.db, &spend),
        Err(RecoverySpendError::NotActive)
    );

    let mut state = open(&Config::ephemeral(), &chain.state.network());
    commit(&mut state, &chain.blocks);
    assert_eq!(check_finalized(&state.db, &spend), NO_ORCHARD_TREE);
}

#[test]
fn orchard_cannot_have_an_anchor_if_recovery_closes_it_before_its_first_block() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let spend = orchard_spend(&chain.blocks, LAST_ORCHARD, &[100]);
    let pool = ShieldedPool::Orchard;
    let first = chain
        .state
        .network()
        .recovery_tree_blocks(pool)
        .expect("Orchard activates")
        .start;
    for activation in [first.previous().expect("after genesis"), first] {
        let network = network_with(Some(activation), HardcodedRecoveryTrees::NONE);
        let mut state = open(&Config::ephemeral(), &network);
        commit(&mut state, &chain.blocks[..index(activation)]);
        assert_eq!(
            check_finalized(&state.db, &spend),
            Err(RecoverySpendError::UnknownAnchor { pool })
        );
    }
}

/// Only the final tree can be used, not one that a node has built halfway.
#[test]
fn the_orchard_tree_is_unavailable_until_it_is_complete() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let tip = chain.tip();
    let tree = tree_from_blocks(&chain.blocks, LAST_ORCHARD);
    let spend = orchard_spend(&chain.blocks, tip, &[100]);

    let dir = TempDir::new().expect("a temporary directory is created");
    // The tree ends a few blocks before recovery activates.
    let built = Height(RECOVERY_ACTIVATION.0 - 5);
    let blocks = &chain.blocks;
    let mut state = node_with_trees_up_to(&dir, &chain.state.network(), blocks, built);
    let read = |db: &ZakuraDb| {
        let tip = db.finalized_tip_height().expect("there are blocks");
        recovery_tree_state(None, db, tip.into())
            .expect("the block exists")
            .orchard
    };
    assert_eq!(read(&state.db), None);
    assert_eq!(check_finalized(&state.db, &spend), NO_ORCHARD_TREE);

    commit(&mut state, &blocks[blocks.len() - 1..]);
    assert_eq!(read(&state.db), Some(tree));
    assert_eq!(check_finalized(&state.db, &spend), Ok(()));
}

/// A pool that closes before its first note has a complete tree without a root. So the node knows that no
/// anchor is right.
#[test]
fn a_pool_that_closed_without_a_note_has_no_anchor() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let end = last_without_notes::<Orchard, CLOSED_POOL_DEPTH>(&chain.blocks);
    let hash = chain.blocks[index(end)].hash();
    let frontier = RecoveryFrontier::new(end, hash, &OrchardRecoveryTree::default());
    let last_sapling = last_without_notes::<Sapling, CLOSED_POOL_DEPTH>(&chain.blocks);
    let sapling = RecoveryRoot::new(
        last_sapling,
        chain.blocks[index(last_sapling)].hash(),
        &SaplingRecoveryTree::default(),
    );

    // The Orchard tree is either built from the blocks, or starts from a frontier without notes.
    for orchard in [None, Some(frontier)] {
        let network = network_with(
            end.next().ok(),
            HardcodedRecoveryTrees {
                sapling: Some(sapling),
                orchard,
                ..HardcodedRecoveryTrees::NONE
            },
        );
        let mut state = open(&with_recovery_trees(Config::ephemeral()), &network);
        commit(&mut state, &chain.blocks);

        let trees =
            recovery_tree_state(None, &state.db, chain.tip().into()).expect("the block exists");
        assert_eq!(trees.sapling, Some(sapling));
        assert_eq!(trees.orchard, Some(RecoveryTree::default()));
        assert_eq!(
            check_finalized(&state.db, &sapling_spend(&sapling)),
            UNKNOWN_SAPLING_ANCHOR
        );
        for tip in [end, LAST_ORCHARD] {
            assert_eq!(
                check_finalized(&state.db, &orchard_spend(&chain.blocks, tip, &[100])),
                Err(RecoverySpendError::UnknownAnchor {
                    pool: ShieldedPool::Orchard
                }),
                "{tip:?}"
            );
        }
    }
}

#[test]
fn recovery_trees_are_read_from_final_and_newer_blocks() {
    let _init_guard = zakura_test::init();
    let mut chain = IronwoodChain::on(forks_with(None, HardcodedRecoveryTrees::NONE));
    for finalized in 0..5 {
        let best = chain.forks.non_finalized.best_chain();
        let read = |id| recovery_tree_state(best, &chain.forks.state.db, id);
        for (block, tree) in (0..).zip(&chain.trees) {
            let height = chain.height(block);
            let state = read(height.into()).expect("the block is in the best chain");
            assert_eq!(state.height, height);
            assert_eq!(state.ironwood.as_ref(), Some(tree), "{finalized} {block}");
            // Recovery does not activate on this network, and it has no hardcoded Sapling root.
            assert_eq!((&state.sapling, &state.orchard), (&None, &None));
            assert_eq!(read(state.hash.into()), Some(state));
        }
        assert_eq!(read(chain.height(6).into()), None);

        if finalized < 4 {
            chain.forks.finalize();
        }
    }
}

/// A node with hardcoded values has the same final Orchard tree as one without them, and also the
/// Sapling root.
#[test]
fn final_trees_are_read_from_their_last_block_on() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let hardcoded = right_values(&chain.blocks);
    let root = hardcoded.sapling.expect("Sapling is frozen");
    assert!(root.height < LAST_ORCHARD && LAST_ORCHARD < chain.tip());

    for (trees, root) in [
        (HardcodedRecoveryTrees::NONE, None),
        (hardcoded, Some(root)),
    ] {
        let config = with_recovery_trees(Config::ephemeral());
        let mut state = open(&config, &network(&trees));
        commit(&mut state, &chain.blocks);

        for block in &chain.blocks {
            let height = height(block);
            let trees =
                recovery_tree_state(None, &state.db, height.into()).expect("the block exists");
            let orchard =
                (height >= LAST_ORCHARD).then(|| tree_from_blocks(&chain.blocks, LAST_ORCHARD));
            assert_eq!(trees.orchard, orchard, "{height:?}");
            assert_eq!(
                trees.sapling,
                root.filter(|root| root.height <= height),
                "{height:?}"
            );
        }
    }
}

/// Until the last block before activation is final, another one can replace it, and with it the only
/// valid Orchard root. Then a proof with the old root must be made again.
#[test]
fn a_reorg_across_activation_changes_the_orchard_anchor() {
    let _init_guard = zakura_test::init();
    let mut forks = Forks::new(HardcodedRecoveryTrees::NONE);
    let mut parent = forks.finalized.last().expect("there are blocks").clone();
    while height(&parent).next().ok() < Some(LAST_ORCHARD) {
        parent = forks.extend(&parent, &[]);
    }
    let before = forks.finalized.clone();
    let spend_on = |last: &Arc<Block>| {
        let mut tree = tree_from_blocks::<Orchard, CLOSED_POOL_DEPTH>(&before, tip_of(&before));
        tree.append_block(last).expect("the notes fit");
        let spend = RecoverySpend::Orchard {
            anchor: anchor(tree.root()),
            nullifiers: vec![ironwood_nullifier(100)],
        };
        (tree, spend)
    };
    let read = |forks: &Forks, height: Height| {
        recovery_tree_state(
            forks.non_finalized.best_chain(),
            &forks.state.db,
            height.into(),
        )
        .expect("the block is in the best chain")
        .orchard
    };

    let old = forks.extend(&parent, &[1]);
    let (old_tree, old_spend) = spend_on(&old);
    // The next block is the one at activation, so it can already have a proof.
    assert_eq!(check(&forks, &old_spend), Ok(()));
    assert_eq!(read(&forks, LAST_ORCHARD).as_ref(), Some(&old_tree));
    assert_eq!(read(&forks, height(&parent)), None);
    // The notes of the block at activation are not in the tree.
    forks.extend(&old, &[2]);
    assert_eq!(check(&forks, &old_spend), Ok(()));
    assert_eq!(read(&forks, RECOVERY_ACTIVATION), Some(old_tree));

    let new = forks.extend(&parent, &[3]);
    let (new_tree, new_spend) = spend_on(&new);
    let next = forks.extend(&new, &[4]);
    forks.extend(&next, &[]);
    assert_new_anchor(&forks, &old_spend, &new_spend);
    assert_eq!(read(&forks, RECOVERY_ACTIVATION).as_ref(), Some(&new_tree));

    // The answers stay the same when the blocks become final, and after a restart.
    while forks.state.db.finalized_tip_height() < Some(RECOVERY_ACTIVATION) {
        forks.finalize();
        assert_new_anchor(&forks, &old_spend, &new_spend);
        assert_eq!(read(&forks, RECOVERY_ACTIVATION).as_ref(), Some(&new_tree));
    }
    let config = with_recovery_trees(config_at(forks.dir.path()));
    forks.reopen(&config);
    forks.non_finalized = NonFinalizedState::new(&forks.state.network());
    assert_new_anchor(&forks, &old_spend, &new_spend);
}

fn tip_of(blocks: &[Arc<Block>]) -> Height {
    height(blocks.last().expect("there are blocks"))
}

/// Checks that the best chain accepts `new` and refuses `old`, because of its anchor.
fn assert_new_anchor(forks: &Forks, old: &RecoverySpend, new: &RecoverySpend) {
    let pool = ShieldedPool::Orchard;
    assert_eq!(check(forks, new), Ok(()));
    assert_eq!(
        check(forks, old),
        Err(RecoverySpendError::UnknownAnchor { pool })
    );
}

/// A node that starts from a hardcoded Orchard frontier has the same anchor as one that built the whole
/// tree. If it refuses the frontier, it has no tree, so it can't judge an anchor.
#[test]
fn an_orchard_anchor_can_rest_on_a_hardcoded_frontier() {
    let _init_guard = zakura_test::init();
    let chain = chain_past_recovery_activation();
    let spend = orchard_spend(&chain.blocks, LAST_ORCHARD, &[100]);
    let right = right_values(&chain.blocks);
    let mut refused = right.clone();
    refused
        .orchard
        .as_mut()
        .expect("there is a frontier")
        .end
        .hash = block::Hash([1; 32]);

    for (trees, expected) in [(right, Ok(())), (refused, NO_ORCHARD_TREE)] {
        let config = with_recovery_trees(Config::ephemeral());
        let mut state = open(&config, &network(&trees));
        commit(&mut state, &chain.blocks);
        assert_eq!(check_finalized(&state.db, &spend), expected);
    }
}

/// A PQ shielded transaction of the test vectors, which spends two Ironwood notes and creates two.
const IRONWOOD_PAYMENT: &[u8] =
    include_bytes!("../../../../../zakura-chain/src/transaction/v7/tests/payment-2x2.bin");

/// Returns [`IRONWOOD_PAYMENT`] as the node decodes it.
fn ironwood_payment() -> Arc<Transaction> {
    Arc::new(Transaction::zcash_deserialize(IRONWOOD_PAYMENT).expect("the test vector is valid"))
}

/// Returns [`IRONWOOD_PAYMENT`] changed to spend from the Ironwood recovery tree with this `root`.
///
/// Its proofs no longer verify. That is for the transaction verifier: the state only checks the
/// root and the spent notes.
fn ironwood_payment_from(root: Node<Ironwood>) -> Arc<Transaction> {
    let payment_anchor = |tx: &Transaction| {
        let checked = tx.checked_pq_shielded().unwrap().unwrap();
        let zakura_chain::transaction::v7::PqShieldedOperation::Payment(payment) =
            checked.operation()
        else {
            panic!("the test vector is a Bonsai payment")
        };
        payment.anchor()
    };
    let anchor = payment_anchor(&ironwood_payment());
    let mut bytes = IRONWOOD_PAYMENT.to_vec();
    let mut places =
        (0..=bytes.len() - anchor.len()).filter(|&at| bytes[at..].starts_with(&anchor));
    let at = places.next().expect("the payment has its root");
    assert_eq!(places.next(), None, "the root is in the payment once");
    bytes[at..at + anchor.len()].copy_from_slice(&root.to_bytes());

    let payment = Transaction::zcash_deserialize(bytes.as_slice())
        .expect("a payment with another root has the same format");
    assert_eq!(payment_anchor(&payment), root.to_bytes());
    Arc::new(payment)
}

/// The first payment after a restart can commit without another block finalizing first.
#[test]
fn startup_repairs_a_lagging_ironwood_tree_before_the_first_payment() {
    let _guard = zakura_test::init();
    let blocks = &chain_past_recovery_activation().blocks[..=index(BASE)];
    let activation = after_base(7);
    let network = super::recovery_tree_build::network_with_nu9(
        Some(activation),
        HardcodedRecoveryTrees::NONE,
        Some(activation),
    );
    let mut forks = Forks::on_network(&network, blocks);

    // Leave the tree one block behind the archive. Both blocks precede the first note.
    let db = &forks.state.db;
    let mut tip = Ironwood::usable(db).unwrap().unwrap().tip;
    tip.height = BASE.previous().unwrap();
    tip.hash = db.hash(tip.height).unwrap();
    store_tree(db, tip, IronwoodRecoveryTree::default());
    assert_eq!(Ironwood::tip(db), BASE.previous().ok());

    let config = with_recovery_trees(config_at(forks.dir.path()));
    forks.reopen(&config);
    let mut chain = IronwoodChain::on(forks);
    let funded = chain
        .forks
        .try_extend(&chain.tip, &[], &[ironwood_deposit(200, 1_000_000)])
        .unwrap();
    let mut tree = chain.trees[5].clone();
    tree.append_block(&funded).unwrap();
    let payment = ironwood_payment_from(tree.root().unwrap());
    chain
        .forks
        .try_extend(&funded, &[], &[payment])
        .expect("the restored tree covers the payment's anchor");
    assert_eq!(chain.forks.state.db.finalized_tip_height(), Some(BASE));
}

/// A PQ shielded transaction goes through the checks of the state for a block and for the mempool. The state
/// accepts it only from a root of its own chain, records the notes that it spends, and keeps competing
/// chains apart.
#[test]
fn a_recovery_payment_is_checked_and_recorded_with_its_block() {
    let _init_guard = zakura_test::init();
    let blocks = &chain_past_recovery_activation().blocks[..=index(BASE)];
    // The five blocks that fund the tree precede NU9. The next block permits payments.
    let network = super::recovery_tree_build::network_with_nu9(
        Some(after_base(1)),
        HardcodedRecoveryTrees::NONE,
        Some(after_base(6)),
    );
    let mut chain = IronwoodChain::on(Forks::on_network(&network, blocks));
    // The mempool asks this about the next block of the best chain.
    let check = |forks: &Forks, payment: &Transaction| {
        check_payment(&forks.state.db, forks.non_finalized.best_chain(), payment)
    };
    let tip = chain.tip.clone();

    // The payment of the test vectors spends from a tree that this chain never had.
    let foreign = ironwood_payment();
    assert_eq!(check(&chain.forks, &foreign), UNKNOWN_IRONWOOD_ANCHOR);
    assert_eq!(
        chain.forks.try_extend(&tip, &[], &[foreign]),
        Err(ValidateContextError::InvalidRecoverySpend(Box::new(
            RecoverySpendError::UnknownAnchor {
                pool: ShieldedPool::Ironwood
            }
        )))
    );

    // A payment takes its fee out of the Ironwood pool, which has no value on this chain yet.
    let payment = ironwood_payment_from(chain.trees[5].root().expect("the tree has notes"));
    assert_eq!(check(&chain.forks, &payment), Ok(()));
    assert!(matches!(
        chain.forks.try_extend(&tip, &[], &[payment]),
        Err(ValidateContextError::AddValuePool { .. })
    ));

    let funded = chain
        .forks
        .try_extend(&tip, &[], &[ironwood_deposit(200, 1_000_000)])
        .expect("the state accepts a deposit");
    let mut tree = chain.trees[5].clone();
    tree.append_block(&funded).expect("the note fits");
    let payment = ironwood_payment_from(tree.root().expect("the tree has notes"));
    assert_eq!(check(&chain.forks, &payment), Ok(()));
    let paid = chain
        .forks
        .try_extend(&funded, &[], std::slice::from_ref(&payment))
        .expect("the state accepts a payment from a root of its chain");

    // The block adds both notes that the payment creates to the tree.
    let notes_before = tree.size();
    tree.append_block(&paid).expect("the notes fit");
    assert_eq!(tree.size(), notes_before + 2);
    let stored = recovery_tree_state(
        chain.forks.non_finalized.best_chain(),
        &chain.forks.state.db,
        height(&paid).into(),
    )
    .expect("the block is in the best chain")
    .ironwood;
    assert_eq!(stored, Some(tree));

    // Its notes are spent now, for the mempool and for the next block.
    assert!(matches!(
        check(&chain.forks, &payment),
        Err(RecoverySpendError::AlreadySpent(_))
    ));
    assert!(matches!(
        chain
            .forks
            .try_extend(&paid, &[], std::slice::from_ref(&payment)),
        Err(ValidateContextError::InvalidRecoverySpend(reason))
            if matches!(*reason, RecoverySpendError::AlreadySpent(_))
    ));

    // A competing chain that leaves out the block with the payment has not spent them.
    chain
        .forks
        .try_extend(&funded, &[9], std::slice::from_ref(&payment))
        .expect("the notes are unspent on a competing chain");

    // Both branches spend these notes. Once the block is final the database
    // alone must reject the payment, even without a non-finalized tip.
    while chain.forks.state.db.finalized_tip_height() < Some(height(&paid)) {
        chain.forks.finalize();
    }
    assert!(matches!(
        check_payment(&chain.forks.state.db, None, &payment),
        Err(RecoverySpendError::AlreadySpent(_))
    ));
}

/// A block with a payment that the node can't check is neither accepted nor rejected. The error
/// says what the node lacks, and the block is retried instead of blamed on a peer.
#[test]
fn a_block_with_a_payment_stays_undecided_without_a_usable_root() {
    let _init_guard = zakura_test::init();
    let blocks = &chain_past_recovery_activation().blocks[..=index(BASE)];
    // The block of the pinned root is not final yet, so the node can't tell whether the root
    // belongs to its chain.
    let pin = RecoveryRoot {
        height: after_base(5),
        hash: block::Hash([7; 32]),
        notes: 2,
        root: Some([1; 32]),
    };
    let network = super::recovery_tree_build::network_with_nu9(
        Some(after_base(1)),
        HardcodedRecoveryTrees {
            sapling: Some(pin),
            ..HardcodedRecoveryTrees::NONE
        },
        Some(after_base(6)),
    );
    let mut chain = IronwoodChain::on(Forks::on_network(&network, blocks));
    let tip = chain.tip.clone();

    let withdrawal = Arc::new(
        Transaction::zcash_deserialize(
            include_bytes!("../../../../../zakura-chain/src/transaction/v7/tests/sapling-one.bin")
                .as_slice(),
        )
        .expect("the test vector is a transaction"),
    );
    assert_eq!(
        check_payment(
            &chain.forks.state.db,
            chain.forks.non_finalized.best_chain(),
            &withdrawal
        ),
        NO_SAPLING_ROOT
    );
    let undecided = chain
        .forks
        .try_extend(&tip, &[], &[withdrawal])
        .expect_err("the state can't check the payment");
    assert_eq!(
        undecided,
        ValidateContextError::UndecidedRecoverySpend(Box::new(
            RecoverySpendError::TreeUnavailable {
                pool: ShieldedPool::Sapling
            }
        ))
    );
    assert!(matches!(
        undecided.body_verification_class(),
        zakura_header_chain::BodyVerificationClass::Retryable(_)
    ));
    let commit_error = crate::error::CommitBlockError::ValidateContextError(Box::new(undecided));
    assert_eq!(commit_error.misbehavior_score(), 0);
}

/// The mempool read only supplies the root. The block check verifies the proof
/// itself because it must use the root of the selected parent.
#[tokio::test]
async fn sapling_withdrawals_require_the_selected_forks_root_and_proof() {
    let _guard = zakura_test::init();
    let activation = Height(24);
    let network = super::recovery_tree_build::network_with_nu9(
        Some(activation),
        HardcodedRecoveryTrees::NONE,
        Some(activation),
    );
    let dir = TempDir::new().unwrap();
    let config = with_recovery_trees(config_at(dir.path()));
    let fixture = super::recovery_tree_build::Fixture::generate_chain_on(
        &network,
        &config,
        20,
        &[1, 3, 0, 2],
    );
    let (service, db, _sender) = init_read_only(config, &network).unwrap();
    let height = activation.previous().unwrap();
    let mut root = RecoveryRoot {
        height,
        hash: fixture.blocks[index(height)].hash(),
        notes: 2,
        // The wallet fixture has a different tree from this synthetic chain.
        root: Some(
            hex::decode("97f5175ad26a24e0a847be53efd2abe3feff78db2fa74950ed296dfd384b281b")
                .unwrap()
                .try_into()
                .unwrap(),
        ),
    };
    let bytes =
        include_bytes!("../../../../../zakura-chain/src/transaction/v7/tests/sapling-one.bin");
    let tx = Transaction::zcash_deserialize(bytes.as_slice()).unwrap();
    // Stand in for the wallet fixture's replay at this parent.
    *db.replayed_sapling.lock().unwrap() = Some(root);
    assert_eq!(check_payment(&db, None, &tx), Ok(()));
    let mut damaged = bytes.to_vec();
    *damaged.last_mut().unwrap() ^= 1;
    let damaged = Transaction::zcash_deserialize(damaged.as_slice()).unwrap();
    // A best-chain read returns the same root for either authorization. Only the
    // caller verifies the proof, including the block check against its own parent.
    for payment in [&tx, &damaged] {
        let response = service
            .clone()
            .oneshot(ReadRequest::CheckBestChainTipNullifiersAndAnchors(
                payment.into(),
            ))
            .await
            .unwrap();
        assert_eq!(
            response,
            ReadResponse::SaplingWithdrawalRoot(root.root.unwrap())
        );
    }
    assert_eq!(
        check_payment(&db, None, &damaged),
        Err(RecoverySpendError::InvalidPayment)
    );

    // A cached root for another fork must give way to the actual archived blocks.
    root.hash = block::Hash([7; 32]);
    *db.replayed_sapling.lock().unwrap() = Some(root);
    assert_eq!(
        check_payment(&db, None, &tx),
        Err(RecoverySpendError::UnknownAnchor {
            pool: ShieldedPool::Sapling
        })
    );
}

#[test]
fn sapling_includes_every_block_before_both_activations() {
    use zakura_chain::parameters::{testnet, Magic};

    let _guard = zakura_test::init();
    let last = Height(23);
    let regtest = |recovery, nu9| {
        super::recovery_tree_build::network_with_nu9(
            Some(Height(recovery)),
            HardcodedRecoveryTrees::NONE,
            Some(Height(nu9)),
        )
    };
    let private = testnet::Parameters::build()
        .with_network_magic(Magic(*b"test"))
        .unwrap()
        .with_activation_heights(testnet::ConfiguredActivationHeights {
            nu9: Some(21),
            ..super::recovery_tree_build::all_pools_activation_heights()
        })
        .unwrap()
        // The synthetic chain has no scheduled funding or lockbox payments.
        .with_initial_nsm_value_balance(zakura_chain::amount::Amount::zero())
        .with_lockbox_disbursements(Vec::new())
        .clear_funding_streams()
        .to_network()
        .unwrap();
    let private = Network::new_configured_testnet(
        (*private.parameters().unwrap())
            .clone()
            .with_recovery_activation_height(Height(24))
            .unwrap(),
    );
    for network in [regtest(21, 24), regtest(24, 21), regtest(24, 24), private] {
        let recovery = network.recovery_activation_height().unwrap().0;
        let fixture = super::recovery_tree_build::Fixture::generate_chain_on(
            &network,
            &with_recovery_trees(Config::ephemeral()),
            20,
            &[1, 3, 0, 2],
        );
        let blocks = &fixture.blocks;
        let tree = tree_from_blocks::<Sapling, CLOSED_POOL_DEPTH>(blocks, last);
        let root = RecoveryRoot::new(last, blocks[index(last)].hash(), &tree);
        assert!(root.root.is_some());
        let read =
            |height: Height| recovery_tree_state(None, &fixture.state.db, height.into()).unwrap();
        assert_eq!(read(Height(22)).sapling, None);
        assert_eq!(read(last).sapling.as_ref(), Some(&root));
        assert_eq!(
            check_finalized(&fixture.state.db, &sapling_spend(&root)),
            Ok(())
        );
        let orchard = tree_from_blocks::<Orchard, CLOSED_POOL_DEPTH>(blocks, Height(recovery - 1));
        assert_eq!(read(last).orchard, Some(orchard));
    }
}

/// The node checks each recovery payment against the recovery trees. Without them it could neither
/// accept nor reject a block with a payment, so it does not start.
#[test]
fn a_node_does_not_start_without_the_trees_that_payments_need() {
    use zakura_chain::parameters::testnet::{ConfiguredActivationHeights, Parameters};

    let network = |nu9: Option<u32>, recovery: Option<Height>| {
        let heights = ConfiguredActivationHeights {
            nu9,
            ..Default::default()
        };
        let mut parameters =
            Parameters::new_regtest(heights.into()).expect("the Regtest parameters are valid");
        if let Some(height) = recovery {
            parameters = parameters
                .with_recovery_activation_height(height)
                .expect("these are Regtest parameters");
        }
        Network::new_configured_testnet(parameters)
    };
    let without_trees = Config::default();
    let with_trees = with_recovery_trees(Config::default());

    let recovering = network(Some(1), Some(Height(100)));
    let error = without_trees
        .validate_storage_mode(&recovering)
        .expect_err("payments can be valid on this network");
    assert!(error.to_string().contains("recovery_trees"), "{error}");
    assert!(with_trees.validate_storage_mode(&recovering).is_ok());

    let pruned = Config {
        storage_mode: crate::StorageMode::Pruned(crate::PruningConfig::default()),
        ..with_trees
    };
    let error = pruned.validate_storage_mode(&recovering).unwrap_err();
    assert!(error.to_string().contains("Sapling recovery"), "{error}");

    // Without NU9 no payment is ever valid, and without a recovery height none is either.
    for no_payments in [
        network(None, Some(Height(100))),
        network(Some(1), None),
        Network::Mainnet,
    ] {
        assert!(pruned.validate_storage_mode(&no_payments).is_ok());
        assert!(
            without_trees.validate_storage_mode(&no_payments).is_ok(),
            "{no_payments}"
        );
    }
}

/// A Sapling withdrawal of the test vectors, which takes one note out of the Sapling pool.
const SAPLING_WITHDRAWAL: &[u8] =
    include_bytes!("../../../../../zakura-chain/src/transaction/v7/tests/sapling-one.bin");

/// A key switch of the test vectors that spends Orchard notes.
const ORCHARD_KEY_SWITCH: &[u8] =
    include_bytes!("../../../../../zakura-chain/src/transaction/v7/tests/orchard-switch.bin");

/// A key switch of the test vectors that only spends Ironwood notes.
const IRONWOOD_KEY_SWITCH: &[u8] =
    include_bytes!("../../../../../zakura-chain/src/transaction/v7/tests/ironwood-switch.bin");

/// Returns a transaction of the test vectors as the node decodes it.
fn decoded(bytes: &[u8]) -> Arc<Transaction> {
    Arc::new(Transaction::zcash_deserialize(bytes).expect("the test vector is a transaction"))
}

/// Returns the bytes of a transaction with the recovery root `from` changed to `to`.
///
/// Its proofs no longer verify. That is for the transaction verifier: the state only checks the
/// proof of a Sapling withdrawal.
fn with_root(bytes: &[u8], from: [u8; 32], to: [u8; 32]) -> Vec<u8> {
    let mut bytes = bytes.to_vec();
    let mut places = (0..=bytes.len() - from.len()).filter(|&at| bytes[at..].starts_with(&from));
    let at = places.next().expect("the transaction has the root");
    assert_eq!(places.next(), None, "the root is in the transaction once");
    bytes[at..at + from.len()].copy_from_slice(&to);
    bytes
}

/// Returns the Ironwood root of a key switch, and its Orchard root if it spends Orchard notes.
fn key_switch_roots(key_switch: &Transaction) -> ([u8; 32], Option<[u8; 32]>) {
    let checked = key_switch.checked_pq_shielded().unwrap().unwrap();
    let zakura_chain::transaction::v7::PqShieldedOperation::KeySwitch { ironwood, orchard } =
        checked.operation()
    else {
        panic!("the test vector is a key switch")
    };
    (ironwood.anchor(), orchard.map(|orchard| orchard.anchor()))
}

/// A finalized chain whose next block is the first with recovery and NU9 active, on a network
/// without hardcoded roots. Its Orchard and Ironwood recovery trees have notes. Its Orchard pool
/// has value, and its Sapling and Ironwood pools have none.
struct ChainBeforeRecovery {
    forks: Forks,
    /// The last block of the chain, which is also the last one of the Sapling and Orchard
    /// recovery trees.
    tip: Arc<Block>,
    /// The root of the Orchard recovery tree, which is final.
    orchard_root: [u8; 32],
    /// The root of the Ironwood recovery tree at the end of `tip`.
    ironwood_root: [u8; 32],
}

impl ChainBeforeRecovery {
    fn new() -> Self {
        let blocks = &chain_past_recovery_activation().blocks[..index(RECOVERY_ACTIVATION)];
        let network = super::recovery_tree_build::network_with_nu9(
            Some(RECOVERY_ACTIVATION),
            HardcodedRecoveryTrees::NONE,
            Some(RECOVERY_ACTIVATION),
        );
        let orchard: OrchardRecoveryTree = tree_from_blocks(blocks, LAST_ORCHARD);
        let ironwood: IronwoodRecoveryTree = tree_from_blocks(blocks, LAST_ORCHARD);
        Self {
            forks: Forks::on_network(&network, blocks),
            tip: blocks.last().expect("there are blocks").clone(),
            orchard_root: orchard.root().expect("the tree has notes").to_bytes(),
            ironwood_root: ironwood.root().expect("the tree has notes").to_bytes(),
        }
    }

    /// Makes the root of [`SAPLING_WITHDRAWAL`] the final Sapling root of this chain. The
    /// withdrawal spends from the tree of a wallet, which this synthetic chain does not have, so
    /// this stands in for the replay of the Sapling history.
    fn use_the_sapling_root_of_the_withdrawal(&self) {
        let withdrawal = decoded(SAPLING_WITHDRAWAL);
        let checked = withdrawal.checked_pq_shielded().unwrap().unwrap();
        let zakura_chain::transaction::v7::PqShieldedOperation::SaplingWithdrawal(statement) =
            checked.operation()
        else {
            panic!("the test vector is a Sapling withdrawal")
        };
        *self.forks.state.db.replayed_sapling.lock().unwrap() = Some(RecoveryRoot {
            height: height(&self.tip),
            hash: self.tip.hash(),
            notes: 2,
            root: Some(statement.anchor()),
        });
    }

    /// Commits a block with these transactions on top of `parent`, the way the node commits a
    /// block that the verifiers accepted.
    fn commit(
        &mut self,
        parent: &Arc<Block>,
        transactions: &[Arc<Transaction>],
    ) -> Result<Arc<Block>, ValidateContextError> {
        self.forks.try_extend(parent, &[], transactions)
    }
}

/// On a network without a hardcoded Sapling root, only the state knows the root of the parent of
/// a block. So committing the block is what checks the proof of a Sapling withdrawal.
#[test]
fn a_block_with_a_sapling_withdrawal_whose_proof_fails_is_not_committed() {
    let _guard = zakura_test::init();
    let mut chain = ChainBeforeRecovery::new();
    chain.use_the_sapling_root_of_the_withdrawal();
    let tip = chain.tip.clone();

    // Change only the authorization, leaving the root and the spent notes intact.
    let mut damaged = SAPLING_WITHDRAWAL.to_vec();
    *damaged.last_mut().unwrap() ^= 1;
    let rejected = chain
        .commit(&tip, &[decoded(&damaged)])
        .expect_err("the proof fails");
    assert_eq!(
        rejected,
        ValidateContextError::InvalidRecoverySpend(Box::new(RecoverySpendError::InvalidPayment))
    );
    assert!(matches!(
        rejected.body_verification_class(),
        zakura_header_chain::BodyVerificationClass::ConsensusInvalid(_)
    ));

    // The withdrawal as it was signed passes the same check, and fails a later one: this chain
    // has no value in its Sapling pool.
    let result = chain.commit(&tip, &[decoded(SAPLING_WITHDRAWAL)]);
    assert!(
        matches!(
            result,
            Err(ValidateContextError::AddValuePool {
                value_balance_error: zakura_chain::value_balance::ValueBalanceError::Sapling(_),
                ..
            })
        ),
        "{result:?}"
    );
}

/// A withdrawal can't take more out of the Sapling pool than the chain put into it.
#[test]
fn a_block_that_withdraws_more_than_the_sapling_pool_holds_is_not_committed() {
    use zakura_chain::{
        amount::{Amount, NonNegative},
        value_balance::ValueBalanceError,
    };

    let _guard = zakura_test::init();
    let mut chain = ChainBeforeRecovery::new();
    chain.use_the_sapling_root_of_the_withdrawal();
    let tip = chain.tip.clone();
    assert_eq!(
        chain.forks.state.db.finalized_value_pool().sapling_amount(),
        Amount::<NonNegative>::zero()
    );

    // The root, the spent notes and the proof of the withdrawal are all valid.
    let withdrawal = decoded(SAPLING_WITHDRAWAL);
    assert_eq!(
        check_payment(&chain.forks.state.db, None, &withdrawal),
        Ok(())
    );
    let result = chain.commit(&tip, &[withdrawal]);
    assert!(
        matches!(
            result,
            Err(ValidateContextError::AddValuePool {
                value_balance_error: ValueBalanceError::Sapling(_),
                ..
            })
        ),
        "{result:?}"
    );
}

/// A key switch spends Orchard notes from the final Orchard recovery tree of its chain, and from
/// no other tree.
#[test]
fn a_block_with_a_key_switch_from_another_orchard_root_is_not_committed() {
    let _guard = zakura_test::init();
    let mut chain = ChainBeforeRecovery::new();
    let tip = chain.tip.clone();

    // The key switch of the test vectors spends from the trees of a wallet. Give it the Ironwood
    // root of this chain, so that only its Orchard root is foreign.
    let (ironwood_root, orchard_root) = key_switch_roots(&decoded(ORCHARD_KEY_SWITCH));
    let orchard_root = orchard_root.expect("the key switch spends Orchard notes");
    let foreign = with_root(ORCHARD_KEY_SWITCH, ironwood_root, chain.ironwood_root);
    assert_eq!(
        chain.commit(&tip, &[decoded(&foreign)]),
        Err(ValidateContextError::InvalidRecoverySpend(Box::new(
            RecoverySpendError::UnknownAnchor {
                pool: ShieldedPool::Orchard
            }
        )))
    );

    // The same key switch from the Orchard root of this chain is committed.
    let own = with_root(&foreign, orchard_root, chain.orchard_root);
    chain
        .commit(&tip, &[decoded(&own)])
        .expect("the state accepts a key switch from the roots of its chain");
}

/// A proof refers to a root of the chain that ends with the parent of its block. So a root that
/// includes the notes of a key switch can be used from the next block on, and not in the block of
/// the key switch. The payment here spends other notes: only its root is the later one.
#[test]
fn a_payment_can_not_use_a_root_that_a_key_switch_creates_in_the_same_block() {
    let _guard = zakura_test::init();
    let mut chain = ChainBeforeRecovery::new();
    let tip = chain.tip.clone();

    // A key switch and a payment both take their fee out of the Ironwood pool.
    let funded = chain
        .commit(&tip, &[ironwood_deposit(200, 1_000_000)])
        .expect("the state accepts a deposit");
    let (ironwood_root, orchard_root) = key_switch_roots(&decoded(IRONWOOD_KEY_SWITCH));
    assert_eq!(orchard_root, None);
    let key_switch = decoded(&with_root(
        IRONWOOD_KEY_SWITCH,
        ironwood_root,
        chain.ironwood_root,
    ));

    // The root that includes the notes of the key switch is the same wherever the payment is,
    // because the payment comes after the key switch.
    let switched = chain
        .commit(&funded, std::slice::from_ref(&key_switch))
        .expect("the state accepts a key switch from a root of its chain");
    let mut tree: IronwoodRecoveryTree = tree_from_blocks(&chain.forks.finalized, height(&tip));
    let notes_before = tree.size();
    for block in [&funded, &switched] {
        tree.append_block(block).expect("the notes fit");
    }
    assert!(
        tree.size() > notes_before + 1,
        "the key switch creates notes"
    );
    let payment = ironwood_payment_from(tree.root().expect("the tree has notes"));

    assert_eq!(
        chain.commit(&funded, &[key_switch, payment.clone()]),
        Err(ValidateContextError::InvalidRecoverySpend(Box::new(
            RecoverySpendError::UnknownAnchor {
                pool: ShieldedPool::Ironwood
            }
        )))
    );
    chain
        .commit(&switched, &[payment])
        .expect("the state accepts the payment in the block after the key switch");
}

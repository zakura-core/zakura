//! Reading the recovery trees of the best chain, see `docs/design/pq-recovery-trees.md`.

use std::sync::Arc;

use zakura_chain::{
    block::{self, Height},
    parameters::RecoveryRoot,
    recovery_tree::{Ironwood, IronwoodRecoveryTree, Orchard, OrchardRecoveryTree, RecoveryTree},
};

use crate::{
    service::{
        finalized_state::ZakuraDb,
        non_finalized_state::{Chain, ChainRecoveryPool},
    },
    HashOrHeight,
};

use super::{chain_extending_finalized_tip, hash_by_height, height_by_hash};

/// The recovery trees that a wallet can use at the end of a block, as far as this node has them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveryTreeState {
    /// The hash of the block.
    pub hash: block::Hash,

    /// The height of the block.
    pub height: Height,

    /// The final root of the Sapling recovery tree, or `None` if this node has none that it can use,
    /// or if this block is before the last one in the tree. The node does not store the tree.
    pub sapling: Option<RecoveryRoot>,

    /// The complete Orchard recovery tree of this chain, from the end of the block before recovery
    /// activates on.
    pub orchard: Option<OrchardRecoveryTree>,

    /// The Ironwood recovery tree at the end of this block.
    pub ironwood: Option<IronwoodRecoveryTree>,
}

/// Returns the recovery trees at the end of a block, or `None` if it is not in the best chain.
pub fn recovery_tree_state(
    chain: Option<&Arc<Chain>>,
    db: &ZakuraDb,
    hash_or_height: HashOrHeight,
) -> Option<RecoveryTreeState> {
    let height = hash_or_height.height_or_else(|hash| height_by_hash(chain, db, hash))?;
    // The hash lookup may have found a newly finalized block on a competing fork.
    // Discard the losing chain before looking up both the block and its trees.
    let chain = chain_extending_finalized_tip(chain, db.tip());
    let hash = hash_by_height(chain, db, height)?;
    if hash_or_height
        .hash()
        .is_some_and(|requested| requested != hash)
    {
        return None;
    }

    Some(RecoveryTreeState {
        hash,
        height,
        sapling: db
            .sapling_recovery_root()
            .filter(|end| end.height <= height),
        orchard: final_orchard_recovery_tree(chain, db, height),
        ironwood: recovery_tree::<Ironwood, _>(chain, db, height),
    })
}

/// Returns the Orchard recovery tree at the end of the block before recovery activates, or `None` if
/// that block comes after the one at `height`, or if this node does not have the tree.
pub(in crate::service) fn final_orchard_recovery_tree(
    chain: Option<&Arc<Chain>>,
    db: &ZakuraDb,
    height: Height,
) -> Option<OrchardRecoveryTree> {
    let activation = db.network().recovery_activation_height()?;
    let last = activation.previous().ok()?;

    (last <= height)
        .then(|| recovery_tree::<Orchard, _>(chain, db, last))
        .flatten()
}

/// Returns the recovery tree of the pool `P` at the end of the block at `height`, in the non-finalized
/// `chain` or in the finalized chain of `db`. Returns `None` if this node has none that it can use.
///
/// Before the first block of a tree that starts empty, this is the empty tree.
///
/// For a block of `chain`, this never looks in `db`. Its blocks can be final by now, on this fork or on
/// another one, whose tree would be the wrong answer. It still asks `db` whether a recompute showed that
/// the trees started from a wrong frontier, because `chain` keeps the ones that it has. If that can't be
/// read, there is no tree that it can use.
pub(in crate::service) fn recovery_tree<P: ChainRecoveryPool<DEPTH>, const DEPTH: u8>(
    chain: Option<&Arc<Chain>>,
    db: &ZakuraDb,
    height: Height,
) -> Option<RecoveryTree<P, DEPTH>> {
    let blocks = P::blocks(db)?;
    let starts_empty = db.network().recovery_trees().frontier(P::POOL).is_none();
    if starts_empty && height < blocks.start {
        return Some(RecoveryTree::default());
    }

    match chain.filter(|chain| chain.blocks.contains_key(&height)) {
        Some(chain) => P::chain_trees(chain)
            .tree(height)
            .filter(|_tree| matches!(db.is_recovery_frontier_refuted::<P, DEPTH>(), Ok(false)))
            .map(|tree| RecoveryTree::clone(tree)),
        None => P::tree(db, height),
    }
}

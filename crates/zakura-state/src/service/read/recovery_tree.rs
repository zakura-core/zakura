//! Reading the recovery trees of the best chain, see `docs/design/pq-recovery-trees.md`.

use std::sync::Arc;

use zakura_chain::{block::Height, recovery_tree::RecoveryTree};

use crate::service::{
    finalized_state::ZakuraDb,
    non_finalized_state::{Chain, ChainRecoveryPool},
};

/// Returns the recovery tree of the pool `P` at the end of the block at `height`, in the non-finalized
/// `chain` or in the finalized chain of `db`. Returns `None` if this node has none that it can use.
///
/// For a block of `chain`, this never looks in `db`. Its blocks can be final by now, on this fork or on
/// another one, whose tree would be the wrong answer. It still asks `db` whether a recompute showed that
/// the trees started from a wrong frontier, because `chain` keeps the ones that it has. If that can't be
/// read, there is no tree that it can use.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the node has no request for the recovery trees yet"
    )
)]
pub(in crate::service) fn recovery_tree<P: ChainRecoveryPool<DEPTH>, const DEPTH: u8>(
    chain: Option<&Arc<Chain>>,
    db: &ZakuraDb,
    height: Height,
) -> Option<RecoveryTree<P, DEPTH>> {
    match chain.filter(|chain| chain.blocks.contains_key(&height)) {
        Some(chain) => P::chain_trees(chain)
            .tree(height)
            .filter(|_tree| matches!(db.is_recovery_frontier_refuted::<P, DEPTH>(), Ok(false)))
            .map(|tree| RecoveryTree::clone(tree)),
        None => P::tree(db, height),
    }
}

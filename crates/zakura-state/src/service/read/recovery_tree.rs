//! Reading the recovery trees of the best chain, see `docs/design/pq-recovery-trees.md`.

use std::sync::Arc;

use zakura_chain::{
    block::{self, Height},
    parameters::{NetworkUpgrade, RecoveryRoot},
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
        sapling: final_sapling_root(chain, db, height),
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

/// Without a pinned Sapling root, replay the selected fork up to Sapling closure.
///
/// The replay reads every block since Sapling activated. Its result is kept in memory for the
/// last Sapling block that it ended with, so a node replays once per run, and again if another
/// fork replaces that block. Callers wait on one lock, so that those that arrive during a replay
/// share its result instead of reading the history again. That suits Regtest and short private
/// Testnets. A network with a long history needs a pinned root.
pub(in crate::service) fn final_sapling_root(
    chain: Option<&Arc<Chain>>,
    db: &ZakuraDb,
    tip: Height,
) -> Option<RecoveryRoot> {
    if let Some(root) = db.sapling_recovery_root() {
        return (root.height <= tip).then_some(root);
    }
    if db
        .network()
        .recovery_trees()
        .root(zakura_chain::shielded_pool::ShieldedPool::Sapling)
        .is_some()
    {
        return None;
    }
    // Sapling stays open until both recovery and NU9 have activated.
    // Orchard has its own cutoff at the configured recovery height.
    let activation = db
        .network()
        .recovery_activation_height()?
        .max(NetworkUpgrade::Nu9.activation_height(&db.network())?);
    if !db.network().recovery_active(activation) {
        return None;
    }
    let end = activation.previous().ok()?;
    if end > tip {
        return None;
    }
    let hash = hash_by_height(chain, db, end)?;
    let mut cached = db
        .replayed_sapling
        .lock()
        .expect("Sapling root cache is not poisoned");
    if let Some(root) = cached.filter(|root| root.hash == hash) {
        return Some(root);
    }
    let start = db
        .network()
        .recovery_tree_blocks(zakura_chain::shielded_pool::ShieldedPool::Sapling)?
        .start;
    let replay_start = std::time::Instant::now();
    let mut tree = zakura_chain::recovery_tree::SaplingRecoveryTree::default();
    for h in start.0..=end.0 {
        let block = super::block(chain, db, Height(h).into()).ok()??;
        use zakura_chain::recovery_tree::{RecoveryPool, Sapling};
        for tx in block.transactions() {
            for leaf in Sapling::leaves(tx.as_ref()) {
                tree.append(&[leaf]).ok()?;
            }
        }
    }
    // Do not cache a mixed view if finalization overtook the replay.
    if hash_by_height(chain, db, end)? != hash {
        return None;
    }
    tracing::info!(
        from = ?start,
        to = ?end,
        notes = tree.size(),
        elapsed = ?replay_start.elapsed(),
        "replayed the Sapling recovery tree, because this network has no pinned root"
    );
    *cached = Some(RecoveryRoot::new(end, hash, &tree));
    *cached
}

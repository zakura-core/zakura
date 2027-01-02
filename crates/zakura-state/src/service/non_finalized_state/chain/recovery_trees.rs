//! The recovery trees of a chain that is not final, see `docs/design/pq-recovery-trees.md`.

use std::{
    ops::{
        Bound::{Excluded, Unbounded},
        Range,
    },
    sync::Arc,
};

use zakura_chain::{
    block::{BlockRef, Height},
    recovery_tree::{
        Ironwood, Orchard, RecoveryPool, RecoveryTree, CLOSED_POOL_DEPTH, IRONWOOD_DEPTH,
    },
};

use crate::{
    service::finalized_state::{StoredRecoveryTree, ZakuraDb},
    ContextuallyVerifiedBlock,
};

use super::{Chain, HeightMap, RevertPosition};

/// The recovery tree of the pool `P` after each block of a [`Chain`], from the first block that this
/// node has it for.
///
/// Until the first block of the chain is finalized, this can also hold the tree of its parent, which
/// that block extends.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::service) struct ChainRecoveryTrees<P: RecoveryPool, const DEPTH: u8> {
    /// The blocks that this node adds to the tree, or `None` if it does not build the tree. Forks and
    /// clones keep the setting.
    blocks: Option<Range<Height>>,
    /// Whether the tree is empty before those blocks. If not, it starts from the hardcoded frontier.
    starts_empty: bool,
    by_height: HeightMap<Arc<RecoveryTree<P, DEPTH>>>,
}

impl<P: RecoveryPool, const DEPTH: u8> Default for ChainRecoveryTrees<P, DEPTH> {
    fn default() -> Self {
        Self {
            blocks: None,
            starts_empty: false,
            by_height: Default::default(),
        }
    }
}

impl<P: StoredRecoveryTree<DEPTH>, const DEPTH: u8> ChainRecoveryTrees<P, DEPTH> {
    /// Returns the trees of a new chain, whose first block will be a child of `finalized_tip`.
    ///
    /// They continue the tree in `finalized_state` at that block. If the database does not have it yet,
    /// they are added later by [`Self::fill`]. If this node doesn't build the tree, this never reads the
    /// stored one.
    pub(super) fn new(finalized_state: &ZakuraDb, finalized_tip: Height) -> Self {
        let Some(blocks) = P::blocks(finalized_state) else {
            return Self::default();
        };
        let mut trees = Self {
            blocks: Some(blocks),
            starts_empty: finalized_state
                .network()
                .recovery_trees()
                .frontier(P::POOL)
                .is_none(),
            by_height: Default::default(),
        };
        if let Some(tree) = P::tree(finalized_state, finalized_tip) {
            trees.by_height.insert(finalized_tip, Arc::new(tree));
        }
        trees
    }

    /// Adds the tree after `block` at `height`, if that block belongs in the tree and this has the tree
    /// of the previous block.
    pub(super) fn add_block(&mut self, height: Height, block: &BlockRef) {
        let Some(blocks) = self
            .blocks
            .as_ref()
            .filter(|blocks| blocks.contains(&height))
        else {
            return;
        };
        let previous = if height == blocks.start && self.starts_empty {
            Arc::default()
        } else {
            let previous = height.previous().ok();
            let Some(tree) = previous.and_then(|height| self.by_height.get(&height)) else {
                return;
            };
            tree.clone()
        };

        let leaves: Vec<_> = block.transactions().flat_map(P::leaves).collect();
        if leaves.is_empty() {
            self.by_height.insert(height, previous);
            return;
        }

        let mut tree = RecoveryTree::clone(&previous);
        match tree.append(&leaves) {
            Ok(_) => {
                self.by_height.insert(height, Arc::new(tree));
            }
            // The chain goes on without the tree. No block becomes valid or invalid for that,
            // but a later payment that needs this tree stays undecided on this node.
            Err(error) => tracing::error!(
                pool = %P::POOL,
                ?height,
                %error,
                "a non-finalized block does not fit in the recovery tree"
            ),
        }
    }

    /// Removes the tree of a block that leaves the chain at `position`.
    pub(super) fn remove(&mut self, position: RevertPosition, height: Height) {
        if self.blocks.is_none() {
            return;
        }
        match position {
            // This also removes the tree of the finalized tip that the chain started from.
            RevertPosition::Root => self.by_height.remove_through(height),
            RevertPosition::Tip => {
                self.by_height.remove(&height);
            }
        }
    }

    /// Returns whether a chain that starts with the block at `root` should have the tree after that
    /// block, but does not, because the finalized chain did not have its tree when that block was
    /// pushed.
    fn lacks_trees(&self, root: Height) -> bool {
        self.blocks
            .as_ref()
            .is_some_and(|blocks| blocks.contains(&root))
            && !self.by_height.contains_key(&root)
    }

    /// Adds the trees of `blocks`, which are every block of the chain, given the tree at the `parent` of
    /// the first one.
    fn fill(
        &mut self,
        parent: Height,
        parent_tree: Arc<RecoveryTree<P, DEPTH>>,
        blocks: &HeightMap<Arc<ContextuallyVerifiedBlock>>,
    ) {
        self.by_height.insert(parent, parent_tree);
        for (height, block) in blocks.range(..) {
            self.add_block(*height, &block.load_block());
        }
    }

    /// Returns the tree after the block at `height`, if this has it.
    pub(in crate::service) fn tree(&self, height: Height) -> Option<&Arc<RecoveryTree<P, DEPTH>>> {
        self.by_height.get(&height)
    }

    /// Returns the trees after the blocks above `height`. Blocks without notes share the tree of the block
    /// before them.
    pub(in crate::service) fn trees_after(
        &self,
        height: Height,
    ) -> impl Iterator<Item = &Arc<RecoveryTree<P, DEPTH>>> {
        self.by_height
            .range((Excluded(height), Unbounded))
            .map(|(_height, tree)| tree)
    }

    /// Returns the heights that this has a tree for, even if the node can't use them any more.
    #[cfg(test)]
    pub(in crate::service) fn heights(&self) -> impl Iterator<Item = Height> + '_ {
        self.by_height.iter().map(|(height, _tree)| *height)
    }
}

/// A pool whose recovery trees a [`Chain`] holds.
pub(in crate::service) trait ChainRecoveryPool<const DEPTH: u8>:
    StoredRecoveryTree<DEPTH>
{
    /// Returns the trees that `chain` holds for this pool.
    fn chain_trees(chain: &Chain) -> &ChainRecoveryTrees<Self, DEPTH>;

    /// Like [`Self::chain_trees`], but mutable.
    fn chain_trees_mut(chain: &mut Chain) -> &mut ChainRecoveryTrees<Self, DEPTH>;
}

impl ChainRecoveryPool<CLOSED_POOL_DEPTH> for Orchard {
    fn chain_trees(chain: &Chain) -> &ChainRecoveryTrees<Self, CLOSED_POOL_DEPTH> {
        &chain.orchard_recovery_trees
    }

    fn chain_trees_mut(chain: &mut Chain) -> &mut ChainRecoveryTrees<Self, CLOSED_POOL_DEPTH> {
        &mut chain.orchard_recovery_trees
    }
}

impl ChainRecoveryPool<IRONWOOD_DEPTH> for Ironwood {
    fn chain_trees(chain: &Chain) -> &ChainRecoveryTrees<Self, IRONWOOD_DEPTH> {
        &chain.ironwood_recovery_trees
    }

    fn chain_trees_mut(chain: &mut Chain) -> &mut ChainRecoveryTrees<Self, IRONWOOD_DEPTH> {
        &mut chain.ironwood_recovery_trees
    }
}

impl Chain {
    /// Start both trees empty at the first fixture block, independent of network activation.
    #[cfg(test)]
    pub(in crate::service) fn start_test_recovery_trees(&mut self, start: Height) {
        assert!(self.blocks.is_empty());
        let blocks = start..Height::MAX;
        self.orchard_recovery_trees.blocks = Some(blocks.clone());
        self.orchard_recovery_trees.starts_empty = true;
        self.ironwood_recovery_trees.blocks = Some(blocks);
        self.ironwood_recovery_trees.starts_empty = true;
    }

    /// Returns this chain with a recovery tree for each block that it adds, for each pool whose tree this
    /// node builds, see [`ChainRecoveryTrees::new`].
    ///
    /// Call this before pushing any blocks.
    pub(in crate::service) fn building_recovery_trees(
        mut self,
        finalized_state: &ZakuraDb,
        finalized_tip: Height,
    ) -> Self {
        assert!(
            self.blocks.is_empty(),
            "the trees of blocks that were already pushed would be missing",
        );
        self.orchard_recovery_trees = ChainRecoveryTrees::new(finalized_state, finalized_tip);
        self.ironwood_recovery_trees = ChainRecoveryTrees::new(finalized_state, finalized_tip);
        self
    }

    /// Returns whether this chain lacks trees of the pool `P`, see [`ChainRecoveryTrees::lacks_trees`].
    pub(in crate::service) fn lacks_recovery_trees<P: ChainRecoveryPool<DEPTH>, const DEPTH: u8>(
        &self,
    ) -> bool {
        P::chain_trees(self).lacks_trees(self.non_finalized_root_height())
    }

    /// Adds the recovery trees of every block in this chain, given the tree at the parent of its first
    /// block.
    pub(in crate::service) fn fill_recovery_trees<P: ChainRecoveryPool<DEPTH>, const DEPTH: u8>(
        &mut self,
        finalized_tree: Arc<RecoveryTree<P, DEPTH>>,
    ) {
        let parent = self
            .non_finalized_root_height()
            .previous()
            .expect("the genesis block is always finalized, so this chain has a parent");
        let blocks = self.blocks.clone();
        P::chain_trees_mut(self).fill(parent, finalized_tree, &blocks);
    }
}

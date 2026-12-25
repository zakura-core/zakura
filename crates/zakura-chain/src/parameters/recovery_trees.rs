//! The values of the post-quantum recovery trees that are hardcoded for each network.
//!
//! No block header commits to a recovery tree, see `docs/design/pq-recovery-trees.md`. So a node
//! that does not have every old block takes these values from its own source code. They are Rust
//! constants in this file, and never come from the config, the environment, a file or a peer.
//!
//! `zakurad build-recovery-trees` prints the constants for a network. A node that has every block
//! can compute them again with `state.recompute_recovery_trees`.

use std::{borrow::Cow, ops::Range};

use thiserror::Error;

use crate::{
    block::{self, Height},
    recovery_tree::{
        RecoveryPool, RecoveryTree, RecoveryTreeDecodeError, RECOVERY_TREE_CONSTRUCTION,
    },
    shielded_pool::ShieldedPool,
};

use super::{Network, NetworkUpgrade};

#[cfg(test)]
mod tests;

/// The values for Mainnet. None are computed yet.
static MAINNET: HardcodedRecoveryTrees = HardcodedRecoveryTrees::NONE;

/// The values for the public Testnet. None are computed yet.
pub(in crate::parameters) const TESTNET: HardcodedRecoveryTrees = HardcodedRecoveryTrees::NONE;

/// What a recovery tree holds at the end of one block.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct RecoveryRoot {
    /// The height of the block.
    pub height: Height,
    /// The hash of the block.
    pub hash: block::Hash,
    /// The number of notes in the tree.
    pub notes: u64,
    /// The root of the tree, or `None` if it has no notes.
    pub root: Option<[u8; 32]>,
}

impl RecoveryRoot {
    /// Returns the root of `tree`, which ends with the block that has this `height` and `hash`.
    pub fn new<P: RecoveryPool, const DEPTH: u8>(
        height: Height,
        hash: block::Hash,
        tree: &RecoveryTree<P, DEPTH>,
    ) -> Self {
        Self {
            height,
            hash,
            notes: tree.size(),
            root: tree.root().map(|root| root.to_bytes()),
        }
    }
}

/// A recovery tree at the end of one block, with what is needed to add the notes of later blocks.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveryFrontier {
    /// The block that the tree ends with, and the root there.
    pub end: RecoveryRoot,
    /// The hash of the last leaf, and then the hashes of the completed subtrees to its left, from
    /// the smallest to the largest. A tree without notes has none.
    pub hashes: Cow<'static, [[u8; 32]]>,
}

impl RecoveryFrontier {
    /// Returns the frontier of `tree`, which ends with the block that has this `height` and `hash`.
    pub fn new<P: RecoveryPool, const DEPTH: u8>(
        height: Height,
        hash: block::Hash,
        tree: &RecoveryTree<P, DEPTH>,
    ) -> Self {
        Self {
            end: RecoveryRoot::new(height, hash, tree),
            hashes: tree.frontier_hashes().into(),
        }
    }

    /// Returns the tree, if the hashes fit the number of notes and have the root.
    pub fn tree<P: RecoveryPool, const DEPTH: u8>(
        &self,
    ) -> Result<RecoveryTree<P, DEPTH>, RecoveryFrontierError> {
        let tree = RecoveryTree::from_frontier_hashes(self.end.notes, &self.hashes)?;
        if tree.root().map(|root| root.to_bytes()) != self.end.root {
            return Err(RecoveryFrontierError::Root);
        }
        Ok(tree)
    }
}

/// Why a [`RecoveryFrontier`] is not a tree.
#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum RecoveryFrontierError {
    /// The number of hashes does not fit the number of notes.
    #[error(transparent)]
    Hashes(#[from] RecoveryTreeDecodeError),

    /// The hashes belong to a tree with another root.
    #[error("the hashes of the frontier do not have its root")]
    Root,
}

/// The values of the recovery trees that are hardcoded for one network.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HardcodedRecoveryTrees {
    /// The [`RECOVERY_TREE_CONSTRUCTION`] of the version that computed the values. A Sapling root does not
    /// show that it is from another one, and neither do the hashes of a frontier.
    pub construction: &'static str,
    /// The final root of the Sapling tree, at the last block before the pool is frozen.
    pub sapling: Option<RecoveryRoot>,
    /// The Orchard tree that nodes start from, see [`Network::hardcoded_recovery_tree_blocks`].
    pub orchard: Option<RecoveryFrontier>,
    /// The Ironwood tree that nodes start from, see [`Network::hardcoded_recovery_tree_blocks`].
    pub ironwood: Option<RecoveryFrontier>,
}

impl HardcodedRecoveryTrees {
    /// No values.
    pub const NONE: Self = Self {
        construction: RECOVERY_TREE_CONSTRUCTION,
        sapling: None,
        orchard: None,
        ironwood: None,
    };

    /// Returns the tree that nodes start from for `pool`. The Sapling pool only has a final root.
    pub fn frontier(&self, pool: ShieldedPool) -> Option<&RecoveryFrontier> {
        match pool {
            ShieldedPool::Sapling => None,
            ShieldedPool::Orchard => self.orchard.as_ref(),
            ShieldedPool::Ironwood => self.ironwood.as_ref(),
        }
    }

    /// Returns the hardcoded root of the tree of `pool`.
    pub fn root(&self, pool: ShieldedPool) -> Option<&RecoveryRoot> {
        match pool {
            ShieldedPool::Sapling => self.sapling.as_ref(),
            ShieldedPool::Orchard | ShieldedPool::Ironwood => {
                self.frontier(pool).map(|frontier| &frontier.end)
            }
        }
    }
}

impl Network {
    /// Returns the recovery tree values that are hardcoded for this network.
    ///
    /// Only Regtest can have other values than the ones in this file, and only from code.
    pub fn recovery_trees(&self) -> &HardcodedRecoveryTrees {
        match self {
            Network::Mainnet => &MAINNET,
            Network::Testnet(parameters) => parameters.recovery_trees(),
        }
    }

    /// Returns the blocks whose notes belong in the recovery tree of `pool`, or `None` if the pool never
    /// activates.
    ///
    /// The Orchard tree ends when recovery activates. That can be before the pool activates, and then
    /// there are no blocks. Freeze heights are not part of the network, so the Sapling blocks have no
    /// end here.
    pub fn recovery_tree_blocks(&self, pool: ShieldedPool) -> Option<Range<Height>> {
        let (start, end) = match pool {
            ShieldedPool::Sapling => (NetworkUpgrade::Sapling, None),
            ShieldedPool::Orchard => (NetworkUpgrade::Nu5, self.recovery_activation_height()),
            ShieldedPool::Ironwood => (NetworkUpgrade::Nu6_3, None),
        };
        Some(start.activation_height(self)?..end.unwrap_or(Height::MAX))
    }

    /// Returns the blocks that the hardcoded value of `pool` can be for, or `None` if the pool never
    /// activates.
    ///
    /// Every node that checks anchors needs the Ironwood root at the end of the block before recovery
    /// activates, and every later one. So the Ironwood frontier can't be later than that block, although
    /// its tree goes on.
    pub fn hardcoded_recovery_tree_blocks(&self, pool: ShieldedPool) -> Option<Range<Height>> {
        let blocks = self.recovery_tree_blocks(pool)?;
        let end = match pool {
            ShieldedPool::Sapling | ShieldedPool::Orchard => blocks.end,
            ShieldedPool::Ironwood => self.recovery_activation_height().unwrap_or(blocks.end),
        };
        Some(blocks.start..end)
    }
}

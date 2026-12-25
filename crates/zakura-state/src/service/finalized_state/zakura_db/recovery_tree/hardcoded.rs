//! Checks the hardcoded recovery tree values against this node's chain before it uses them.
//!
//! No block header commits to a recovery tree, so the chain can only show that a value belongs to it
//! and has the right number of notes.

use thiserror::Error;

use zakura_chain::{
    block::{self, Height},
    parameters::{RecoveryFrontier, RecoveryFrontierError, RecoveryRoot},
    recovery_tree::{RecoveryPool, RecoveryTree},
    shielded_pool::ShieldedPool,
};

use crate::service::finalized_state::zakura_db::{block::StoredRowError, ZakuraDb};

/// Why a hardcoded recovery tree value is not used.
#[derive(Debug, Error)]
pub(super) enum HardcodedRecoveryTreeError {
    /// The frontier is not a tree with the hardcoded root.
    #[error("the hardcoded {pool} recovery tree is malformed")]
    Malformed {
        /// The pool.
        pool: ShieldedPool,
        /// What is wrong with it.
        source: RecoveryFrontierError,
    },

    /// The value can't be for this block, see
    /// [`Network::hardcoded_recovery_tree_blocks`](zakura_chain::parameters::Network::hardcoded_recovery_tree_blocks).
    #[error(
        "the hardcoded {pool} recovery tree ends at height {}, but the pool activates at {}{}",
        height.0,
        activation.0,
        end.map_or(String::new(), |end| {
            format!(" and recovery activates at {}", end.0)
        })
    )]
    OutsideTree {
        /// The pool.
        pool: ShieldedPool,
        /// The height of the value.
        height: Height,
        /// The height at which the pool activates.
        activation: Height,
        /// The height at which recovery activates, if the value must be below it.
        end: Option<Height>,
    },

    /// The database can't tell whether the value is right.
    #[error("can't check the hardcoded recovery tree: {0}")]
    Unreadable(#[from] StoredRowError),

    /// The hash of the value's block is not stored.
    #[error("the hardcoded {pool} recovery tree is for block {}, which has no hash", height.0)]
    MissingHash {
        /// The pool.
        pool: ShieldedPool,
        /// The height of the value.
        height: Height,
    },

    /// The value is for a block of another chain.
    #[error(
        "the hardcoded {pool} recovery tree is for block {hardcoded} at height {}, but this chain \
         has block {stored} there",
        height.0
    )]
    Block {
        /// The pool.
        pool: ShieldedPool,
        /// The height of the value.
        height: Height,
        /// The hash of the value's block.
        hardcoded: block::Hash,
        /// The hash of the block in this chain.
        stored: block::Hash,
    },

    /// The note commitment tree of the pool has another number of notes.
    #[error(
        "the hardcoded {pool} recovery tree has {hardcoded} notes at height {}, but the note \
         commitment tree has {original}",
        height.0
    )]
    NoteCount {
        /// The pool.
        pool: ShieldedPool,
        /// The height of the value.
        height: Height,
        /// The number of notes in the value.
        hardcoded: u64,
        /// The number of notes in the note commitment tree.
        original: u64,
    },
}

impl ZakuraDb {
    /// Returns the tree of the hardcoded `frontier`, or an error if it can't be right for this chain.
    pub(super) fn hardcoded_recovery_tree<P: RecoveryPool, const DEPTH: u8>(
        &self,
        frontier: &RecoveryFrontier,
    ) -> Result<RecoveryTree<P, DEPTH>, HardcodedRecoveryTreeError> {
        let tree = frontier
            .tree()
            .map_err(|source| HardcodedRecoveryTreeError::Malformed {
                pool: P::POOL,
                source,
            })?;
        self.check_hardcoded_recovery_root(P::POOL, &frontier.end)?;
        Ok(tree)
    }

    /// Checks a hardcoded value of `pool` against the network, and against the block of the value, which
    /// must be final.
    fn check_hardcoded_recovery_root(
        &self,
        pool: ShieldedPool,
        hardcoded: &RecoveryRoot,
    ) -> Result<(), HardcodedRecoveryTreeError> {
        let height = hardcoded.height;

        // Nothing can be compared for a pool that never activates.
        let blocks = self
            .network()
            .hardcoded_recovery_tree_blocks(pool)
            .unwrap_or(Height::MAX..Height::MAX);
        if !blocks.contains(&height) {
            return Err(HardcodedRecoveryTreeError::OutsideTree {
                pool,
                height,
                activation: blocks.start,
                end: Some(blocks.end).filter(|end| *end < Height::MAX),
            });
        }

        let stored = self
            .try_hash(height)?
            .ok_or(HardcodedRecoveryTreeError::MissingHash { pool, height })?;
        if stored != hardcoded.hash {
            return Err(HardcodedRecoveryTreeError::Block {
                pool,
                height,
                hardcoded: hardcoded.hash,
                stored,
            });
        }
        if let Some(original) = self
            .note_count(pool, height)?
            .filter(|original| *original != hardcoded.notes)
        {
            return Err(HardcodedRecoveryTreeError::NoteCount {
                pool,
                height,
                hardcoded: hardcoded.notes,
                original,
            });
        }
        Ok(())
    }
}

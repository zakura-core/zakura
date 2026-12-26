//! Checks the hardcoded recovery tree values against this node's chain before it uses them.
//!
//! No block header commits to a recovery tree, so the chain can only show that a value belongs to it
//! and has the right number of notes. A node that computed the tree again from its blocks also
//! compares the root, see
//! [`recovery_tree_recompute`](crate::service::finalized_state::recovery_tree_recompute).

use thiserror::Error;

use zakura_chain::{
    block::{self, Height},
    parameters::{RecoveryFrontier, RecoveryFrontierError, RecoveryRoot},
    recovery_tree::{
        Ironwood, Orchard, RecoveryPool, RecoveryTree, Sapling, CLOSED_POOL_DEPTH, IRONWOOD_DEPTH,
    },
    shielded_pool::ShieldedPool,
};

use crate::service::finalized_state::{
    disk_db::DiskWriteBatch,
    disk_format::shielded::RecoveryTreeWithTip,
    zakura_db::{block::StoredRowError, ZakuraDb},
    RawBytes,
};

/// Why a hardcoded recovery tree value is not used.
#[derive(Debug, Error)]
pub(in crate::service::finalized_state) enum HardcodedRecoveryTreeError {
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

    /// This node computed another tree from its blocks.
    #[error(
        "the hardcoded {pool} recovery tree is wrong: at height {} it has {} notes and {}, but the \
         blocks of this node have {} notes and {}",
        hardcoded.height.0,
        hardcoded.notes,
        describe_root(&hardcoded.root),
        recomputed.notes,
        describe_root(&recomputed.root)
    )]
    Recomputed {
        /// The pool.
        pool: ShieldedPool,
        /// The hardcoded value.
        hardcoded: Box<RecoveryRoot>,
        /// The value that this node computed.
        recomputed: Box<RecoveryRoot>,
    },
}

/// Describes a root in an error. A tree without notes has none.
fn describe_root(root: &Option<[u8; 32]>) -> String {
    root.map_or("no root".to_owned(), |root| {
        format!("the root {}", hex::encode(root))
    })
}

/// Returns the tree of the hardcoded `frontier`, without a look at any chain.
pub(in crate::service::finalized_state) fn decode_frontier<P: RecoveryPool, const DEPTH: u8>(
    frontier: &RecoveryFrontier,
) -> Result<RecoveryTree<P, DEPTH>, HardcodedRecoveryTreeError> {
    frontier
        .tree()
        .map_err(|source| HardcodedRecoveryTreeError::Malformed {
            pool: P::POOL,
            source,
        })
}

impl ZakuraDb {
    /// Returns the tree of the hardcoded `frontier`, or an error if it can't be right for this chain.
    pub(in crate::service::finalized_state) fn hardcoded_recovery_tree<
        P: RecoveryPool,
        const DEPTH: u8,
    >(
        &self,
        frontier: &RecoveryFrontier,
    ) -> Result<RecoveryTree<P, DEPTH>, HardcodedRecoveryTreeError> {
        let tree = decode_frontier(frontier)?;
        self.check_hardcoded_recovery_root(P::POOL, &frontier.end)?;
        self.check_recomputed_recovery_root::<P, DEPTH>(&frontier.end)?;
        Ok(tree)
    }

    /// Checks a hardcoded value of `pool` against the network, and against the block of the value, which
    /// must be final.
    pub(in crate::service::finalized_state) fn check_hardcoded_recovery_root(
        &self,
        pool: ShieldedPool,
        hardcoded: &RecoveryRoot,
    ) -> Result<(), HardcodedRecoveryTreeError> {
        let height = hardcoded.height;
        self.check_hardcoded_recovery_height(pool, height)?;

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

    /// Checks that a hardcoded value of `pool` can be for the block at `height`. This needs no block.
    pub(in crate::service::finalized_state) fn check_hardcoded_recovery_height(
        &self,
        pool: ShieldedPool,
        height: Height,
    ) -> Result<(), HardcodedRecoveryTreeError> {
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
        Ok(())
    }

    /// Checks a hardcoded value of the pool `P` against the tree that this node computed again from its
    /// blocks. Returns whether that tree is finished, because nothing is compared before.
    pub(in crate::service::finalized_state) fn check_recomputed_recovery_root<
        P: RecoveryPool,
        const DEPTH: u8,
    >(
        &self,
        hardcoded: &RecoveryRoot,
    ) -> Result<bool, HardcodedRecoveryTreeError> {
        let recomputed = self
            .recomputed_recovery_tree::<P, DEPTH>()?
            .filter(|stored| stored.tip.height == hardcoded.height)
            .map(|stored| RecoveryRoot::new(hardcoded.height, stored.tip.hash, &stored.tree));

        match recomputed {
            Some(recomputed) if recomputed != *hardcoded => {
                Err(HardcodedRecoveryTreeError::Recomputed {
                    pool: P::POOL,
                    hardcoded: Box::new(*hardcoded),
                    recomputed: Box::new(recomputed),
                })
            }
            recomputed => Ok(recomputed.is_some()),
        }
    }

    /// Returns whether this node computed the tree of the pool `P` again, and found that the frontier
    /// that it starts from is wrong. Then nothing that continues the frontier may be used. It is an error if
    /// that result can't be read.
    pub(in crate::service) fn is_recovery_frontier_refuted<P: RecoveryPool, const DEPTH: u8>(
        &self,
    ) -> Result<bool, StoredRowError> {
        let network = self.network();
        let Some(frontier) = network.recovery_trees().frontier(P::POOL) else {
            return Ok(false);
        };
        match self.check_recomputed_recovery_root::<P, DEPTH>(&frontier.end) {
            Ok(_is_finished) => Ok(false),
            Err(HardcodedRecoveryTreeError::Unreadable(error)) => Err(error),
            Err(_is_wrong) => Ok(true),
        }
    }

    /// Returns the tree that this node computed again from its blocks for the pool `P`, as far as it is.
    /// It is `None` if it is damaged or from another version, or holds a block that is no longer in the
    /// chain. Then the next recompute starts again. It is an error if the database can't be read.
    pub(in crate::service::finalized_state) fn recomputed_recovery_tree<
        P: RecoveryPool,
        const DEPTH: u8,
    >(
        &self,
    ) -> Result<Option<RecoveryTreeWithTip<P, DEPTH>>, StoredRowError> {
        let stored = self.latest_recovery_tree_row(&recomputed_key::<P>())?;
        let Some(stored) = stored.and_then(|row| RecoveryTreeWithTip::from_bytes(row.raw_bytes()))
        else {
            return Ok(None);
        };
        let is_in_chain = self.try_hash(stored.tip.height)? == Some(stored.tip.hash);
        Ok(is_in_chain.then_some(stored))
    }

    /// Warns about damaged or incompatible recomputed trees for pools with a hardcoded value.
    ///
    /// This is only for the start of the node: every block looks at these trees, and a damaged one stays
    /// until the next recompute.
    pub(in crate::service::finalized_state) fn report_unusable_recomputed_recovery_trees(&self) {
        self.report_unusable_recomputed_recovery_tree::<Sapling, CLOSED_POOL_DEPTH>();
        self.report_unusable_recomputed_recovery_tree::<Orchard, CLOSED_POOL_DEPTH>();
        self.report_unusable_recomputed_recovery_tree::<Ironwood, IRONWOOD_DEPTH>();
    }

    fn report_unusable_recomputed_recovery_tree<P: RecoveryPool, const DEPTH: u8>(&self) {
        if self.network().recovery_trees().root(P::POOL).is_none() {
            return;
        }
        // Whoever needs the tree reports a read error.
        let Ok(Some(row)) = self.latest_recovery_tree_row(&recomputed_key::<P>()) else {
            return;
        };
        if RecoveryTreeWithTip::<P, DEPTH>::from_bytes(row.raw_bytes()).is_none() {
            tracing::warn!(
                pool = %P::POOL,
                "the recomputed recovery tree is damaged or from another version, so the node does not know \
                 any more whether the hardcoded value is wrong; recompute the tree to find out"
            );
        }
    }
}

/// Returns the key of the recomputed tree of the pool `P`, next to the tree that the node uses.
fn recomputed_key<P: RecoveryPool>() -> RawBytes {
    RawBytes::new_raw_bytes([&P::TAG[..], b"recomputed"].concat())
}

impl DiskWriteBatch {
    /// Replaces the recomputed tree of the pool `P`.
    pub(in crate::service::finalized_state) fn insert_recomputed_recovery_tree<
        P: RecoveryPool,
        const DEPTH: u8,
    >(
        &mut self,
        zakura_db: &ZakuraDb,
        stored: &RecoveryTreeWithTip<P, DEPTH>,
    ) {
        let _ = zakura_db
            .latest_recovery_tree_cf()
            .with_batch_for_writing(self)
            .zs_insert(
                &recomputed_key::<P>(),
                &RawBytes::new_raw_bytes(stored.to_bytes()),
            );
    }
}

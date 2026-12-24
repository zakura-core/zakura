//! Stores the Ironwood recovery tree of the finalized chain.
//!
//! The recovery tree holds the notes of the Ironwood pool under a hash that stays safe when
//! discrete logarithms are easy to find, see `docs/design/pq-recovery-trees.md`. A node only
//! builds it when [`Config::recovery_trees`](crate::Config::recovery_trees) is set.
//!
//! The tree is never needed to commit a block. If it can't follow the chain it stops at the last
//! block that it holds, and blocks keep committing without it.
//!
//! The block writer adds each block in the same write as the block. On a node that is far past the
//! last block in the tree, a background task adds the stored blocks first, see
//! [`recovery_tree_backfill`](crate::service::finalized_state::recovery_tree_backfill).

use std::ops::Bound::{Excluded, Unbounded};

use zakura_chain::{
    block::{self, BlockRef, Height},
    parameters::NetworkUpgrade,
    recovery_tree::{Ironwood, IronwoodRecoveryTree, Node, RecoveryPool},
    shielded_pool::ShieldedPool,
};

use crate::service::finalized_state::{
    disk_db::DiskWriteBatch,
    disk_format::shielded::RecoveryTreeTip,
    recovery_tree_build::{stored_blocks, RecoveryTreeBuildError},
    zakura_db::ZakuraDb,
    TypedColumnFamily,
};

/// The name of the column family with the Ironwood recovery tree at the end of each block that
/// changed it.
pub const IRONWOOD_RECOVERY_TREE: &str = "ironwood_recovery_tree";

/// The type for reading Ironwood recovery trees from the database.
pub type IronwoodRecoveryTreeCf<'cf> = TypedColumnFamily<'cf, Height, IronwoodRecoveryTree>;

/// The name of the column family with every root of the Ironwood recovery tree, and the first
/// block that ended with it.
///
/// A root only counts while [`ZakuraDb::ironwood_recovery_tip`] returns its height or a later one.
/// Otherwise it can belong to a block that is no longer in the chain.
pub const IRONWOOD_RECOVERY_ANCHORS: &str = "ironwood_recovery_anchors";

/// The type for reading Ironwood recovery anchors from the database.
pub type IronwoodRecoveryAnchorsCf<'cf> = TypedColumnFamily<'cf, Node<Ironwood>, Height>;

/// The name of the column family with the last block that the Ironwood recovery tree holds.
pub const IRONWOOD_RECOVERY_TIP: &str = "ironwood_recovery_tip";

/// The type for reading the last block in the Ironwood recovery tree from the database.
pub type IronwoodRecoveryTipCf<'cf> = TypedColumnFamily<'cf, (), RecoveryTreeTip>;

/// Who adds blocks to the stored Ironwood recovery tree.
///
/// There is never more than one, so that a block is never added twice or left out.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(in crate::service::finalized_state) enum RecoveryTreeOwner {
    /// The block writer, in the same write as each block.
    #[default]
    BlockWriter,

    /// The background task that adds the blocks which were stored before.
    Backfill,

    /// Nobody, because a block could not be added or the backfill ended early. The node tries again
    /// when it restarts.
    Stopped,
}

impl ZakuraDb {
    // Column family convenience methods

    /// Returns a typed handle to the Ironwood recovery tree column family.
    pub(crate) fn ironwood_recovery_tree_cf(&self) -> IronwoodRecoveryTreeCf<'_> {
        IronwoodRecoveryTreeCf::new(&self.db, IRONWOOD_RECOVERY_TREE)
            .expect("column family was created when database was created")
    }

    /// Returns a typed handle to the Ironwood recovery anchors column family.
    pub(crate) fn ironwood_recovery_anchors_cf(&self) -> IronwoodRecoveryAnchorsCf<'_> {
        IronwoodRecoveryAnchorsCf::new(&self.db, IRONWOOD_RECOVERY_ANCHORS)
            .expect("column family was created when database was created")
    }

    /// Returns a typed handle to the Ironwood recovery tip column family.
    pub(crate) fn ironwood_recovery_tip_cf(&self) -> IronwoodRecoveryTipCf<'_> {
        IronwoodRecoveryTipCf::new(&self.db, IRONWOOD_RECOVERY_TIP)
            .expect("column family was created when database was created")
    }

    // Configuration and ownership

    /// Returns the first block of the Ironwood recovery tree, which is the activation of the pool,
    /// or `None` if this node does not build the tree.
    pub(crate) fn ironwood_recovery_start(&self) -> Option<Height> {
        self.config()
            .recovery_trees
            .then(|| NetworkUpgrade::Nu6_3.activation_height(&self.network()))
            .flatten()
    }

    /// Returns who adds blocks to the stored Ironwood recovery tree.
    pub(in crate::service::finalized_state) fn recovery_tree_owner(&self) -> RecoveryTreeOwner {
        *self
            .recovery_tree_owner
            .lock()
            .expect("the lock is only held to copy a value, which can't panic")
    }

    /// Hands the stored Ironwood recovery tree over to `owner`.
    ///
    /// Only the current owner can call this, after its last write to the tree.
    pub(in crate::service::finalized_state) fn set_recovery_tree_owner(
        &self,
        owner: RecoveryTreeOwner,
    ) {
        *self
            .recovery_tree_owner
            .lock()
            .expect("the lock is only held to copy a value, which can't panic") = owner;
    }

    /// Returns whether a running backfill of the Ironwood recovery tree has yet to read a block
    /// below `height`, which must not be pruned before that.
    pub(in crate::service::finalized_state) fn recovery_tree_needs_blocks_below(
        &self,
        height: Height,
    ) -> bool {
        self.recovery_tree_owner() == RecoveryTreeOwner::Backfill
            && self
                .ironwood_recovery_tip()
                .is_none_or(|tip| tip.0 + 1 < height.0)
    }

    /// Updates the metrics for how far the stored Ironwood recovery tree has followed the finalized
    /// chain, if this node builds the tree.
    ///
    /// This reads the database, so call it after a write, not while preparing one.
    pub(in crate::service::finalized_state) fn report_ironwood_recovery_tree(&self) {
        // Check this first, so that a node without the tree does not read the database.
        let Some(start) = self.ironwood_recovery_start() else {
            return;
        };
        let Some(finalized_tip) = self.finalized_tip_height() else {
            return;
        };
        let tree_tip = self.ironwood_recovery_tip();
        let next = self.next_ironwood_recovery_height(start);
        let blocks_behind = (finalized_tip.0 + 1).saturating_sub(next.0);
        let is_ready = tree_tip == Some(finalized_tip);

        // The genesis block is never in the tree, so 0 means that the tree is empty.
        metrics::gauge!("state.finalized.ironwood_recovery_tree.height")
            .set(tree_tip.map_or(0.0, |tip| f64::from(tip.0)));
        metrics::gauge!("state.finalized.ironwood_recovery_tree.blocks_behind")
            .set(f64::from(blocks_behind));
        metrics::gauge!("state.finalized.ironwood_recovery_tree.ready").set(if is_ready {
            1.0
        } else {
            0.0
        });
    }

    // Read methods

    /// Returns the last block that the Ironwood recovery tree holds.
    ///
    /// Returns `None` if there is no tree, or if it holds a block that is no longer in the chain.
    /// That happens when a version of the node that doesn't know the tree rolls the chain back.
    pub fn ironwood_recovery_tip(&self) -> Option<Height> {
        // A read-only database keeps the column families that it was written with, and versions
        // that don't know the tree didn't create any for it.
        if self.db.is_read_only_secondary() && self.db.cf_handle(IRONWOOD_RECOVERY_TIP).is_none() {
            return None;
        }

        let RecoveryTreeTip { height, hash } = self.ironwood_recovery_tip_cf().zs_get(&())?;

        (self.hash(height) == Some(hash)).then_some(height)
    }

    /// Returns the next block to add to the Ironwood recovery tree, which begins with the block at
    /// `start`.
    pub(in crate::service::finalized_state) fn next_ironwood_recovery_height(
        &self,
        start: Height,
    ) -> Height {
        self.ironwood_recovery_tip()
            .map_or(start, |tip| Height(tip.0 + 1))
    }

    /// Returns the Ironwood recovery tree at the end of the block at `height`, or `None` if the
    /// tree does not hold that block.
    pub fn ironwood_recovery_tree(&self, height: Height) -> Option<IronwoodRecoveryTree> {
        if height > self.ironwood_recovery_tip()? {
            return None;
        }

        // The first block of the tree always has a row, so there is no row only below it.
        self.ironwood_recovery_tree_cf()
            .zs_prev_key_value_back_from(&height)
            .map(|(_changed_at, tree)| tree)
    }
}

impl DiskWriteBatch {
    /// Adds the notes of the finalized `block`, which has this `height` and `hash`, to the Ironwood
    /// recovery tree, if this node builds it and the block writer owns it.
    ///
    /// If the tree does not hold the previous block, this adds the stored blocks before `height`
    /// first. The backfill leaves only a few of them.
    pub fn prepare_ironwood_recovery_tree_batch(
        &mut self,
        zakura_db: &ZakuraDb,
        height: Height,
        hash: block::Hash,
        block: &BlockRef,
    ) {
        let Some(start) = zakura_db.ironwood_recovery_start() else {
            return;
        };
        if height < start || zakura_db.recovery_tree_owner() != RecoveryTreeOwner::BlockWriter {
            return;
        }

        let mut update = IronwoodRecoveryTreeUpdate::new(zakura_db, self, start);
        let result = update.add_stored_blocks_before(height).and_then(|()| {
            let leaves = block.transactions().flat_map(Ironwood::leaves);
            update.add_block(height, hash, leaves.collect())
        });
        update.finish();

        if let Err(error) = result {
            zakura_db.set_recovery_tree_owner(RecoveryTreeOwner::Stopped);
            log_stopped_ironwood_recovery_tree(&error);
        }
    }

    /// Inserts the Ironwood recovery tree at `height`, and its root.
    fn insert_ironwood_recovery_tree(
        &mut self,
        zakura_db: &ZakuraDb,
        height: Height,
        tree: &IronwoodRecoveryTree,
    ) {
        let _ = zakura_db
            .ironwood_recovery_tree_cf()
            .with_batch_for_writing(self)
            .zs_insert(&height, tree);
        let _ = zakura_db
            .ironwood_recovery_anchors_cf()
            .with_batch_for_writing(self)
            .zs_insert(&tree.root(), &height);
    }

    /// Records the last block that the Ironwood recovery tree holds.
    fn update_ironwood_recovery_tip(
        &mut self,
        zakura_db: &ZakuraDb,
        height: Height,
        hash: block::Hash,
    ) {
        let _ = zakura_db
            .ironwood_recovery_tip_cf()
            .with_batch_for_writing(self)
            .zs_insert(&(), &RecoveryTreeTip { height, hash });
    }

    /// Removes the blocks above `target` from the Ironwood recovery tree, when the chain is rolled
    /// back to it.
    pub(crate) fn rollback_ironwood_recovery_tree(&mut self, zakura_db: &ZakuraDb, target: Height) {
        // A tree that is below the target already is still correct.
        if zakura_db
            .ironwood_recovery_tip()
            .is_some_and(|tip| tip <= target)
        {
            return;
        }

        let remaining = zakura_db
            .ironwood_recovery_tree(target)
            .and_then(|_tree| zakura_db.hash(target));
        match remaining {
            Some(hash) => {
                self.delete_ironwood_recovery_trees_after(zakura_db, Some(target));
                self.update_ironwood_recovery_tip(zakura_db, target, hash);
            }
            None => self.delete_ironwood_recovery_trees_after(zakura_db, None),
        }
    }

    /// Deletes the stored Ironwood recovery trees after `last`, and their roots. If `last` is
    /// `None`, deletes everything, including the last block that the tree holds.
    fn delete_ironwood_recovery_trees_after(&mut self, zakura_db: &ZakuraDb, last: Option<Height>) {
        let removed = (last.map_or(Unbounded, Excluded), Unbounded);
        for (height, tree) in zakura_db
            .ironwood_recovery_tree_cf()
            .zs_forward_range_iter(removed)
        {
            let _ = zakura_db
                .ironwood_recovery_tree_cf()
                .with_batch_for_writing(self)
                .zs_delete(&height);
            let _ = zakura_db
                .ironwood_recovery_anchors_cf()
                .with_batch_for_writing(self)
                .zs_delete(&tree.root());
        }

        if last.is_none() {
            let _ = zakura_db
                .ironwood_recovery_tip_cf()
                .with_batch_for_writing(self)
                .zs_delete(&());
        }
    }
}

/// Adds consecutive blocks to the stored Ironwood recovery tree in one database write.
///
/// The caller must own the tree, see [`RecoveryTreeOwner`], and must call [`Self::finish`] even if
/// a block could not be added.
pub(in crate::service::finalized_state) struct IronwoodRecoveryTreeUpdate<'a> {
    zakura_db: &'a ZakuraDb,
    batch: &'a mut DiskWriteBatch,
    /// The first block of the tree.
    start: Height,
    tree: IronwoodRecoveryTree,
    /// The next block to add.
    next: Height,
    /// The last block that this write added.
    added: Option<RecoveryTreeTip>,
}

impl<'a> IronwoodRecoveryTreeUpdate<'a> {
    /// Continues the stored tree, or starts a new one at `start` if there is none for this chain.
    pub(in crate::service::finalized_state) fn new(
        zakura_db: &'a ZakuraDb,
        batch: &'a mut DiskWriteBatch,
        start: Height,
    ) -> Self {
        let next = zakura_db.next_ironwood_recovery_height(start);
        let stored = next
            .previous()
            .ok()
            .and_then(|tip| zakura_db.ironwood_recovery_tree(tip));
        let (tree, next) = stored.map(|tree| (tree, next)).unwrap_or_else(|| {
            // Rows can only be here if a chain that they belong to was rolled back by a version of
            // the node that doesn't know them.
            batch.delete_ironwood_recovery_trees_after(zakura_db, None);
            (IronwoodRecoveryTree::default(), start)
        });

        Self {
            zakura_db,
            batch,
            start,
            tree,
            next,
            added: None,
        }
    }

    /// Returns the next block to add.
    pub(in crate::service::finalized_state) fn next_height(&self) -> Height {
        self.next
    }

    /// Adds the blocks of the database that are below `end` and not in the tree yet.
    pub(in crate::service::finalized_state) fn add_stored_blocks_before(
        &mut self,
        end: Height,
    ) -> Result<(), RecoveryTreeBuildError> {
        let zakura_db = self.zakura_db;

        for block in stored_blocks(zakura_db, self.next..end) {
            let (height, transactions) = block?;
            let hash = zakura_db
                .hash(height)
                .expect("a block with stored transactions has a hash");
            let leaves = transactions.iter().flat_map(Ironwood::leaves).collect();
            self.add_block(height, hash, leaves)?;
        }

        Ok(())
    }

    /// Adds the next block, which has these `leaves`.
    fn add_block(
        &mut self,
        height: Height,
        hash: block::Hash,
        leaves: Vec<<Ironwood as RecoveryPool>::Leaf>,
    ) -> Result<(), RecoveryTreeBuildError> {
        assert_eq!(
            height, self.next,
            "a recovery tree never leaves out a block"
        );

        let added = self
            .tree
            .append(&leaves)
            .map_err(|source| RecoveryTreeBuildError::Append {
                pool: ShieldedPool::Ironwood,
                height,
                source,
            })?;
        if height == self.start || added > 0 {
            self.batch
                .insert_ironwood_recovery_tree(self.zakura_db, height, &self.tree);
        }
        self.added = Some(RecoveryTreeTip { height, hash });
        self.next = Height(height.0 + 1);

        Ok(())
    }

    /// Records the last block that was added, if any.
    pub(in crate::service::finalized_state) fn finish(self) {
        if let Some(RecoveryTreeTip { height, hash }) = self.added {
            self.batch
                .update_ironwood_recovery_tip(self.zakura_db, height, hash);
        }
    }
}

/// Logs that the Ironwood recovery tree can't follow the chain any more.
pub(in crate::service::finalized_state) fn log_stopped_ironwood_recovery_tree(
    error: &(dyn std::error::Error + 'static),
) {
    tracing::error!(
        error,
        "the Ironwood recovery tree is unavailable: it stops at the last block that was added"
    );
}

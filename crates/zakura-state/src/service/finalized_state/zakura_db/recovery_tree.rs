//! Stores the Ironwood recovery tree of the finalized chain.
//!
//! The recovery tree holds the notes of the Ironwood pool under a hash that stays safe when
//! discrete logarithms are easy to find, see `docs/design/pq-recovery-trees.md`. A node only
//! builds it when [`Config::recovery_trees`](crate::Config::recovery_trees) is set.
//!
//! The tree is never needed to commit a block. If it can't follow the chain it stops at the last
//! block that it holds, and blocks keep committing without it.

use std::ops::Bound::{Excluded, Unbounded};

use zakura_chain::{
    block::{self, BlockRef, Height},
    parameters::NetworkUpgrade,
    recovery_tree::{Ironwood, IronwoodRecoveryTree, Node},
};

use crate::service::finalized_state::{
    disk_db::DiskWriteBatch, disk_format::shielded::RecoveryTreeTip, zakura_db::ZakuraDb,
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
    /// recovery tree, if this node builds it.
    ///
    /// The tree starts at the activation of the pool. After that this does nothing unless the
    /// tree holds the previous block, so a gap is never skipped.
    pub fn prepare_ironwood_recovery_tree_batch(
        &mut self,
        zakura_db: &ZakuraDb,
        height: Height,
        hash: block::Hash,
        block: &BlockRef,
    ) {
        let activation = NetworkUpgrade::Nu6_3.activation_height(&zakura_db.network());
        if !zakura_db.config().recovery_trees || activation.is_none_or(|first| height < first) {
            return;
        }

        let is_first = activation == Some(height);
        let mut tree = if is_first {
            // Rows can only be here if a chain that they belong to was rolled back by a version of
            // the node that doesn't know them.
            self.delete_ironwood_recovery_trees_after(zakura_db, None);
            IronwoodRecoveryTree::default()
        } else {
            let previous = height.previous().ok();
            let Some(tree) = previous.and_then(|height| zakura_db.ironwood_recovery_tree(height))
            else {
                return;
            };
            tree
        };

        match tree.append_block(block) {
            Ok(added) => {
                if is_first || added > 0 {
                    self.insert_ironwood_recovery_tree(zakura_db, height, &tree);
                }
                self.update_ironwood_recovery_tip(zakura_db, height, hash);
                metrics::gauge!("state.finalized.ironwood_recovery_tree.height")
                    .set(f64::from(height.0));
            }
            // Later blocks find that the tree doesn't hold this one, so this is only logged once.
            Err(error) => tracing::error!(
                ?height,
                %error,
                "the Ironwood recovery tree stops at the previous block"
            ),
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

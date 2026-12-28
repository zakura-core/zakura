//! Stores the recovery trees of the finalized chain.
//!
//! A recovery tree holds the notes of a shielded pool under a hash that stays safe when discrete
//! logarithms are easy to find, see `docs/design/pq-recovery-trees.md`. A node only builds them
//! when [`Config::recovery_trees`](crate::Config::recovery_trees) is set.
//!
//! If a tree falls behind, ordinary blocks can still commit. Checking a recovery spend requires
//! the corresponding anchor to be available.
//!
//! The block writer adds each block in the same write as the block. If the tree lacks earlier
//! blocks, each block also adds a limited number of stored ones, until the tree has caught up.
//! On networks that schedule recovery payments the writer first catches up at startup.
//!
//! A tree starts from the frontier that is hardcoded for the network, see [`hardcoded`]. Without
//! one, it starts at the first block of its pool.
//!
//! The Ironwood tree is also stored for every block that changed it, because each of its roots can
//! be an anchor. The only Orchard anchor is the root at the end of the last block in the tree, so
//! nothing earlier is stored. Sapling uses a pinned root or replays archived blocks. Only an
//! explicit recompute stores its tree, see [`hardcoded`].

use std::ops::{
    Bound::{Excluded, Unbounded},
    Range,
};

use thiserror::Error;

use zakura_chain::{
    block::{self, BlockRef, Height},
    parameters::RecoveryRoot,
    recovery_tree::{
        Ironwood, IronwoodRecoveryTree, Node, Orchard, RecoveryPool, RecoveryTree, Sapling,
        CLOSED_POOL_DEPTH, IRONWOOD_DEPTH,
    },
    shielded_pool::ShieldedPool,
};

use crate::service::finalized_state::{
    disk_db::DiskWriteBatch,
    disk_format::{
        block::{HEIGHT_DISK_BYTES, MAX_ON_DISK_HEIGHT},
        shielded::{RecoveryTreeTip, RecoveryTreeWithTip},
        FromDisk,
    },
    recovery_tree_blocks::stored_recovery_tree_blocks,
    recovery_tree_stored_blocks::{append_stored_blocks, RecoveryTreeBlockError},
    zakura_db::{block::StoredRowError, ZakuraDb},
    RawBytes, TypedColumnFamily,
};

pub(in crate::service::finalized_state) mod hardcoded;

use hardcoded::HardcodedRecoveryTreeError;

/// The name of the column family with each recovery tree at the end of the last block that it holds.
/// The key is the tag of the pool. A tree that the node computed again to check a hardcoded value has a
/// longer key, see [`hardcoded`].
///
/// A stored tree is only its frontier: the last note, the hashes on its path and the number of notes, not
/// every note.
pub const LATEST_RECOVERY_TREE: &str = "latest_recovery_tree";

/// The type for reading the latest recovery trees from the database. The values are encoded, because a
/// damaged one must not stop the node.
type LatestRecoveryTreeCf<'cf> = TypedColumnFamily<'cf, RawBytes, RawBytes>;

/// The name of the column family with the Ironwood recovery tree at the end of each block that
/// changed it.
pub const IRONWOOD_RECOVERY_TREE: &str = "ironwood_recovery_tree";

/// The type for reading Ironwood recovery trees from the database. The values are encoded, see
/// [`LatestRecoveryTreeCf`].
pub type IronwoodRecoveryTreeCf<'cf> = TypedColumnFamily<'cf, Height, RawBytes>;

/// The name of the column family with every root of the Ironwood recovery tree, and the first
/// block that ended with it. The blocks before the first note have no root.
///
/// A root only counts while [`StoredRecoveryTree::tip`] returns its height or a later one.
/// Otherwise it can belong to a block that is no longer in the chain.
pub const IRONWOOD_RECOVERY_ANCHORS: &str = "ironwood_recovery_anchors";

/// The type for reading Ironwood recovery anchors from the database.
pub type IronwoodRecoveryAnchorsCf<'cf> = TypedColumnFamily<'cf, Node<Ironwood>, Height>;

/// The most stored blocks that one commit adds to a recovery tree that has to catch up.
///
/// Adding 100 stored blocks of 50 kB takes about 12 ms, and 100 blocks of 2 MB take less than a
/// second. So a commit stays much shorter than the time between two blocks, and a tree that is a year
/// behind still catches up in about four days.
pub(in crate::service::finalized_state) const STORED_BLOCKS_PER_COMMIT: u32 = 100;

/// Why the block writer can't add to a recovery tree.
#[derive(Debug, Error)]
enum RecoveryTreeUpdateError {
    /// The node can't tell whether it can continue the stored tree.
    #[error("can't check the stored recovery tree: {0}")]
    Stored(#[from] StoredRowError),

    /// The hardcoded frontier can't be right.
    #[error(transparent)]
    Hardcoded(#[from] HardcodedRecoveryTreeError),

    /// A block can't be added.
    #[error(transparent)]
    Block(#[from] RecoveryTreeBlockError),
}

/// A pool whose recovery tree the node stores. `DEPTH` is the depth of that tree.
pub(in crate::service) trait StoredRecoveryTree<const DEPTH: u8>:
    RecoveryPool
{
    /// Stores what the node keeps for each block that changes the tree.
    fn insert_block(
        _batch: &mut DiskWriteBatch,
        _zakura_db: &ZakuraDb,
        _height: Height,
        _tree: &RecoveryTree<Self, DEPTH>,
    ) {
    }

    /// Deletes what [`Self::insert_block`] stored for every block, without reading it. The block
    /// writer calls this, and there can be a row for every block.
    fn clear_blocks(_batch: &mut DiskWriteBatch, _zakura_db: &ZakuraDb) {}

    /// Deletes what [`Self::insert_block`] stored for the blocks above `target`.
    fn delete_blocks_above(_batch: &mut DiskWriteBatch, _zakura_db: &ZakuraDb, _target: Height) {}

    /// Returns the tree that [`Self::insert_block`] stored for the end of the block at `height`.
    /// It is `None` if the tree starts after that, if the node keeps no earlier trees, or if the row is
    /// damaged. It is an error if the database can't be read.
    fn earlier_tree(
        _zakura_db: &ZakuraDb,
        _height: Height,
    ) -> Result<Option<RecoveryTree<Self, DEPTH>>, StoredRowError> {
        Ok(None)
    }

    /// Returns the blocks that this node adds to the tree, or `None` if it does not store the tree.
    fn blocks(zakura_db: &ZakuraDb) -> Option<Range<Height>> {
        zakura_db
            .config()
            .recovery_trees
            .then(|| stored_recovery_tree_blocks(&zakura_db.network(), Self::POOL))
            .flatten()
    }

    /// Returns the stored tree, or `None` if there is none that this node can use.
    ///
    /// A stored tree only counts if this version builds trees in the same way, if its last block is in
    /// this chain and belongs in the tree, and if it started where this release says: from the same
    /// hardcoded frontier, or at the first block of the pool if there is none. It does not count if a
    /// recompute showed that the frontier is wrong. The node replaces any other tree, but not before it has
    /// checked the frontier again.
    ///
    /// If the database can't tell, this is an error, and the node must not replace the tree.
    fn usable(
        zakura_db: &ZakuraDb,
    ) -> Result<Option<RecoveryTreeWithTip<Self, DEPTH>>, StoredRowError> {
        let network = zakura_db.network();
        let Some(blocks) = stored_recovery_tree_blocks(&network, Self::POOL) else {
            return Ok(None);
        };
        let Some(stored) = zakura_db.stored_recovery_tree::<Self, DEPTH>()? else {
            return Ok(None);
        };

        let is_in_chain = zakura_db.try_hash(stored.tip.height)? == Some(stored.tip.hash);
        let belongs_in_tree = stored.tip.height < blocks.end;
        let start = network.recovery_trees().root(Self::POOL);
        let is_usable = is_in_chain && belongs_in_tree && stored.tip.frontier.as_ref() == start;
        let is_refuted = zakura_db.is_recovery_frontier_refuted::<Self, DEPTH>()?;
        Ok((is_usable && !is_refuted).then_some(stored))
    }

    /// Returns the height of the last block that the tree holds, see [`Self::usable`]. It is `None` if
    /// the tree can't be read. The block writer logs that and stops the tree.
    fn tip(zakura_db: &ZakuraDb) -> Option<Height> {
        let stored = Self::usable(zakura_db).ok().flatten()?;
        Some(stored.tip.height)
    }

    /// Returns the tree at the end of the block at `height`, or `None` if the node has none that it can
    /// use or read.
    fn tree(zakura_db: &ZakuraDb, height: Height) -> Option<RecoveryTree<Self, DEPTH>> {
        Self::try_tree(zakura_db, height).ok().flatten()
    }

    /// Returns the same tree as [`Self::tree`], but an error if the database can't be read.
    fn try_tree(
        zakura_db: &ZakuraDb,
        height: Height,
    ) -> Result<Option<RecoveryTree<Self, DEPTH>>, StoredRowError> {
        match Self::usable(zakura_db)? {
            Some(last) if height == last.tip.height => Ok(Some(last.tree)),
            Some(last) if height < last.tip.height => Self::earlier_tree(zakura_db, height),
            _ => Ok(None),
        }
    }
}

impl StoredRecoveryTree<CLOSED_POOL_DEPTH> for Orchard {}

impl StoredRecoveryTree<IRONWOOD_DEPTH> for Ironwood {
    fn insert_block(
        batch: &mut DiskWriteBatch,
        zakura_db: &ZakuraDb,
        height: Height,
        tree: &IronwoodRecoveryTree,
    ) {
        let _ = zakura_db
            .ironwood_recovery_tree_cf()
            .with_batch_for_writing(batch)
            .zs_insert(&height, &RawBytes::new_raw_bytes(tree.to_bytes()));
        if let Some(root) = tree.root() {
            let _ = zakura_db
                .ironwood_recovery_anchors_cf()
                .with_batch_for_writing(batch)
                .zs_insert(&root, &height);
        }
    }

    fn clear_blocks(batch: &mut DiskWriteBatch, zakura_db: &ZakuraDb) {
        // A range does not include its end, so the last possible key needs its own deletion.
        let (first, last) = (Height::MIN, MAX_ON_DISK_HEIGHT);
        let _ = zakura_db
            .ironwood_recovery_tree_cf()
            .with_batch_for_writing(batch)
            .zs_delete_range(&first, &last)
            .zs_delete(&last);
        let (first, last) = (Node::from_bytes([0; 32]), Node::from_bytes([0xff; 32]));
        let _ = zakura_db
            .ironwood_recovery_anchors_cf()
            .with_batch_for_writing(batch)
            .zs_delete_range(&first, &last)
            .zs_delete(&last);
    }

    fn delete_blocks_above(batch: &mut DiskWriteBatch, zakura_db: &ZakuraDb, target: Height) {
        for (height, _tree) in zakura_db
            .ironwood_recovery_tree_cf()
            .zs_forward_range_iter((Excluded(target), Unbounded))
        {
            let _ = zakura_db
                .ironwood_recovery_tree_cf()
                .with_batch_for_writing(batch)
                .zs_delete(&height);
        }
        // This looks at every root, and not only at those of the trees above, because one of them can be
        // damaged. Its root would count again once the tree is past that height.
        for (root, _height) in zakura_db
            .ironwood_recovery_anchors_cf()
            .zs_forward_range_iter(..)
            .filter(|(_root, height)| *height > target)
        {
            let _ = zakura_db
                .ironwood_recovery_anchors_cf()
                .with_batch_for_writing(batch)
                .zs_delete(&root);
        }
    }

    fn earlier_tree(
        zakura_db: &ZakuraDb,
        height: Height,
    ) -> Result<Option<IronwoodRecoveryTree>, StoredRowError> {
        let Some(trees) = zakura_db.db.cf_handle(IRONWOOD_RECOVERY_TREE) else {
            return Ok(None);
        };
        // The first block of the tree always has a row, so there is no row only below it.
        let row: Option<(Height, RawBytes)> = zakura_db
            .db
            .zs_try_prev_key_value_back_from(&trees, &height)?;
        Ok(row.and_then(|(_changed_at, tree)| RecoveryTree::from_bytes(tree.raw_bytes()).ok()))
    }
}

/// Returns the next block to add, starting at the pool's first configured block if no tree is stored.
fn next_recovery_height(start: Height, tip: Option<Height>) -> Height {
    tip.map_or(start, |height| Height(height.0 + 1))
}

/// Returns the key of the stored tree of the pool `P`.
fn recovery_tree_key<P: RecoveryPool>() -> RawBytes {
    RawBytes::new_raw_bytes(P::TAG.to_vec())
}

impl ZakuraDb {
    // Column family convenience methods

    /// Returns a typed handle to the latest recovery tree column family.
    fn latest_recovery_tree_cf(&self) -> LatestRecoveryTreeCf<'_> {
        LatestRecoveryTreeCf::new(&self.db, LATEST_RECOVERY_TREE)
            .expect("column family was created when database was created")
    }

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

    // Stopped trees

    /// Returns whether nothing is added to the recovery tree of `pool` until the node restarts.
    pub(in crate::service::finalized_state) fn is_recovery_tree_stopped(
        &self,
        pool: ShieldedPool,
    ) -> bool {
        self.stopped_recovery_trees
            .lock()
            .expect("the lock is only held to look up a value, which can't panic")
            .contains(&pool)
    }

    /// Stops adding to the recovery tree of `pool` because of `error`. The node tries again when it
    /// restarts, but its stored blocks can't help with that. So pruning goes on.
    fn stop_recovery_tree(&self, pool: ShieldedPool, error: &(dyn std::error::Error + 'static)) {
        self.stopped_recovery_trees
            .lock()
            .expect("the lock is only held to look up a value, which can't panic")
            .insert(pool);
        tracing::error!(
            error,
            %pool,
            "a recovery tree is unavailable, and the node goes on without it"
        );
    }

    /// Returns whether a stored block below `height` has yet to be added to a recovery tree, and must
    /// not be pruned before that.
    pub(in crate::service::finalized_state) fn recovery_trees_need_blocks_below(
        &self,
        height: Height,
    ) -> bool {
        self.recovery_tree_needs_blocks_below::<Orchard, _>(height)
            || self.recovery_tree_needs_blocks_below::<Ironwood, _>(height)
    }

    fn recovery_tree_needs_blocks_below<P: StoredRecoveryTree<DEPTH>, const DEPTH: u8>(
        &self,
        height: Height,
    ) -> bool {
        let Some(blocks) = P::blocks(self) else {
            return false;
        };
        if self.is_recovery_tree_stopped(P::POOL) {
            return false;
        }
        // The block writer does not read the block that it commits from the database.
        let first_missing = self
            .finalized_tip_height()
            .map_or(Height::MIN, |tip| Height(tip.0 + 1));
        let next = next_recovery_height(blocks.start, P::tip(self));
        next < height.min(first_missing).min(blocks.end)
    }

    /// Restore the trees before accepting blocks. A payment can otherwise block the very
    /// finalization that would let its tree catch up. Each completed batch survives a restart.
    pub(in crate::service::finalized_state) fn catch_up_recovery_trees(
        &self,
    ) -> Result<(), crate::StateInitError> {
        let Some(tip) = self.finalized_tip_height() else {
            return Ok(());
        };
        self.catch_up_recovery_tree::<Orchard, _>(tip)?;
        self.catch_up_recovery_tree::<Ironwood, _>(tip)
    }

    fn catch_up_recovery_tree<P: StoredRecoveryTree<DEPTH>, const DEPTH: u8>(
        &self,
        tip: Height,
    ) -> Result<(), crate::StateInitError> {
        let Some(blocks) = P::blocks(self) else {
            return Ok(());
        };
        let end = blocks.end.min(Height(tip.0 + 1));
        // A hardcoded frontier can itself be the last required block.
        let first = self
            .network()
            .recovery_trees()
            .frontier(P::POOL)
            .map_or(blocks.start, |frontier| frontier.end.height);
        if first >= end {
            return Ok(());
        }
        let failed = |source| crate::StateInitError::RecoveryTree {
            pool: P::POOL,
            source,
        };
        let mut next = next_recovery_height(first, P::tip(self));
        while next < end {
            let mut batch = DiskWriteBatch::new();
            next = batch
                .extend_recovery_tree::<P, DEPTH>(self, blocks.clone(), end, None)
                .map_err(|error| failed(Box::new(error)))?;
            self.write_batch(batch)
                .map_err(|error| failed(Box::new(error)))?;
        }
        Ok(())
    }

    /// Updates the metrics for how far each stored recovery tree that this node builds has followed
    /// the finalized chain.
    ///
    /// This reads the database, so call it after a write, not while preparing one.
    pub(in crate::service::finalized_state) fn report_recovery_trees(&self) {
        self.report_recovery_tree::<Orchard, _>();
        self.report_recovery_tree::<Ironwood, _>();
    }

    /// Updates the metrics of one tree, see [`Self::report_recovery_trees`].
    fn report_recovery_tree<P: StoredRecoveryTree<DEPTH>, const DEPTH: u8>(&self) {
        // Check this first, so that a node without the tree does not read the database.
        let Some(blocks) = P::blocks(self) else {
            return;
        };
        let Some(finalized_tip) = self.finalized_tip_height() else {
            return;
        };
        let tree_tip = P::tip(self);
        let next = next_recovery_height(blocks.start, tree_tip);
        // A tree that ends is complete once it holds its last block.
        let end = blocks.end.0.min(finalized_tip.0 + 1);
        let is_ready = tree_tip.is_some() && next.0 == end;

        let gauge =
            |name| metrics::gauge!(format!("state.finalized.{}_recovery_tree.{name}", P::POOL));
        // The genesis block is never in a tree, so 0 means that the tree is empty.
        gauge("height").set(tree_tip.map_or(0.0, |tip| f64::from(tip.0)));
        gauge("blocks_behind").set(f64::from(end.saturating_sub(next.0)));
        gauge("ready").set(if is_ready { 1.0 } else { 0.0 });
    }

    // Read methods

    /// Returns the row of [`LATEST_RECOVERY_TREE`] with this `key`.
    fn latest_recovery_tree_row(&self, key: &RawBytes) -> Result<Option<RawBytes>, StoredRowError> {
        // A read-only database keeps the column families that it was written with, and versions that
        // don't know the recovery trees didn't create any for them.
        let trees = self.db.cf_handle(LATEST_RECOVERY_TREE);
        if self.db.is_read_only_secondary() && trees.is_none() {
            return Ok(None);
        }
        let trees = trees.expect("column family was created when database was created");
        Ok(self.db.zs_try_get(&trees, key)?)
    }

    /// Returns the first block that ended with the Ironwood recovery root `anchor`, or `None` if no
    /// block of the finalized chain did, as far as the tree holds it. It is an error if the database can't
    /// tell.
    #[allow(clippy::unwrap_in_result)]
    pub(crate) fn ironwood_recovery_anchor_height(
        &self,
        anchor: &Node<Ironwood>,
    ) -> Result<Option<Height>, StoredRowError> {
        let Some(RecoveryTreeWithTip { tip, .. }) = Ironwood::usable(self)? else {
            return Ok(None);
        };

        let anchors = self
            .db
            .cf_handle(IRONWOOD_RECOVERY_ANCHORS)
            .expect("the anchors column family was created with the Ironwood recovery tree");
        let row: Option<RawBytes> = self.db.zs_try_get(&anchors, anchor)?;
        let Some(row) = row else {
            return Ok(None);
        };
        if row.raw_bytes().len() != HEIGHT_DISK_BYTES {
            return Err(StoredRowError::Damaged(IRONWOOD_RECOVERY_ANCHORS));
        }
        let height = Height::from_bytes(row.raw_bytes());
        Ok(Some(height).filter(|height| *height <= tip.height))
    }

    /// Returns the final root of the Sapling recovery tree, or `None` if this release has none, if its
    /// block is not final yet, or if this node found out that it is wrong, or can't check it.
    ///
    /// Each kind of failure is logged once, but every read checks the root again.
    pub(crate) fn sapling_recovery_root(&self) -> Option<RecoveryRoot> {
        let pool = ShieldedPool::Sapling;
        let root = *self.network().recovery_trees().root(pool)?;
        // Until then, the node can't tell whether the root belongs to its chain.
        if self.finalized_tip_height()? < root.height {
            return None;
        }

        let checked = self
            .check_hardcoded_recovery_root(pool, &root)
            .and_then(|()| {
                self.check_recomputed_recovery_root::<Sapling, CLOSED_POOL_DEPTH>(&root)
            });
        if let Err(error) = &checked {
            let first = self
                .logged_sapling_errors
                .lock()
                .expect("only error kinds are inserted while holding the lock")
                .insert(std::mem::discriminant(error));
            if first {
                tracing::error!(%error, "the hardcoded Sapling recovery root is unavailable");
            }
        }
        checked.is_ok().then_some(root)
    }

    /// Returns the stored tree of the pool `P`, even if the node can't use it, see
    /// [`StoredRecoveryTree::usable`]. A damaged tree, or one with another
    /// [`RECOVERY_TREE_CONSTRUCTION`](zakura_chain::recovery_tree::RECOVERY_TREE_CONSTRUCTION), counts as
    /// if there were none. It is an error if the database can't be read.
    pub(in crate::service::finalized_state) fn stored_recovery_tree<
        P: RecoveryPool,
        const DEPTH: u8,
    >(
        &self,
    ) -> Result<Option<RecoveryTreeWithTip<P, DEPTH>>, StoredRowError> {
        let Some(stored) = self.latest_recovery_tree_row(&recovery_tree_key::<P>())? else {
            return Ok(None);
        };
        let tree = RecoveryTreeWithTip::from_bytes(stored.raw_bytes());
        // A stopped tree is not replaced, and every block would repeat this.
        if tree.is_none() && !self.is_recovery_tree_stopped(P::POOL) {
            tracing::warn!(
                pool = %P::POOL,
                "the stored recovery tree is damaged or from another version, so it is not used"
            );
        }
        Ok(tree)
    }
}

impl DiskWriteBatch {
    /// Adds the notes of the finalized `block`, which has this `height` and `hash`, to each recovery
    /// tree that this node builds.
    ///
    /// A tree that can't follow the chain never makes the block fail.
    pub(in crate::service::finalized_state) fn prepare_recovery_trees_batch(
        &mut self,
        zakura_db: &ZakuraDb,
        height: Height,
        hash: block::Hash,
        block: &BlockRef,
    ) {
        self.prepare_recovery_tree_batch::<Orchard, _>(zakura_db, height, hash, block);
        self.prepare_recovery_tree_batch::<Ironwood, _>(zakura_db, height, hash, block);
    }

    fn prepare_recovery_tree_batch<P: StoredRecoveryTree<DEPTH>, const DEPTH: u8>(
        &mut self,
        zakura_db: &ZakuraDb,
        height: Height,
        hash: block::Hash,
        block: &BlockRef,
    ) {
        let Some(blocks) = P::blocks(zakura_db) else {
            return;
        };
        // Before its first block, a tree has nothing to add, and its frontier may not be final.
        if height < blocks.start || zakura_db.is_recovery_tree_stopped(P::POOL) {
            return;
        }

        if let Err(error) =
            self.extend_recovery_tree::<P, DEPTH>(zakura_db, blocks, height, Some((hash, block)))
        {
            zakura_db.stop_recovery_tree(P::POOL, &error);
        }
    }

    /// Replay up to one batch of stored blocks below `height`. During finalization, also add
    /// the incoming block at that height if caught up. Return the next height to process.
    ///
    /// This keeps the blocks that were added before an error.
    fn extend_recovery_tree<P: StoredRecoveryTree<DEPTH>, const DEPTH: u8>(
        &mut self,
        zakura_db: &ZakuraDb,
        blocks: Range<Height>,
        height: Height,
        incoming: Option<(block::Hash, &BlockRef)>,
    ) -> Result<Height, RecoveryTreeUpdateError> {
        let network = zakura_db.network();
        let frontier = network.recovery_trees().frontier(P::POOL);
        let stored = P::usable(zakura_db)?;
        let starts_over = stored.is_none();
        let mut next =
            next_recovery_height(blocks.start, stored.as_ref().map(|row| row.tip.height));
        let mut tree = match (stored, frontier) {
            (Some(stored), _) => stored.tree,
            (None, None) => RecoveryTree::default(),
            (None, Some(frontier)) => zakura_db.hardcoded_recovery_tree(frontier)?,
        };
        let mut rows = RecoveryTreeRows::<P, DEPTH> {
            batch: self,
            zakura_db,
            frontier: frontier.map(|frontier| frontier.end),
            new_start: starts_over.then(|| tree.clone()),
            tip: None,
        };

        let stored_end = Height(next.0.saturating_add(STORED_BLOCKS_PER_COMMIT))
            .min(height)
            .min(blocks.end);
        let mut result = append_stored_blocks(
            zakura_db,
            &mut tree,
            next..stored_end,
            |height, hash, tree, is_changed| {
                rows.add_block(height, hash, tree, is_changed);
                next = Height(height.0 + 1);
            },
        );
        if let Some((hash, block)) = incoming.filter(|_| next == height && blocks.contains(&height))
        {
            let leaves: Vec<_> = block.transactions().flat_map(P::leaves).collect();
            result = tree
                .append(&leaves)
                .map(|added| {
                    rows.add_block(height, hash, &tree, added > 0);
                    next = Height(height.0 + 1);
                })
                .map_err(|source| RecoveryTreeBlockError::Append {
                    pool: P::POOL,
                    height,
                    source,
                });
        }
        if result.is_ok() {
            // No block belongs in the tree after a frontier right before its end.
            rows.start_over();
        }
        rows.finish(tree);

        result?;
        Ok(next)
    }

    /// Removes the blocks above `target` from each recovery tree, when the chain is rolled back to
    /// it. This does not change a tree that has no such blocks, even if the node can't use it.
    pub(crate) fn rollback_recovery_trees(
        &mut self,
        zakura_db: &ZakuraDb,
        target: Height,
    ) -> Result<(), StoredRowError> {
        self.rollback_recovery_tree::<Orchard, _>(zakura_db, target)?;
        self.rollback_recovery_tree::<Ironwood, _>(zakura_db, target)
    }

    /// Ends the tree of the pool `P` at `target` if the node stores it there, or deletes it.
    ///
    /// The row must not stay: it would count again as soon as the same blocks are committed again.
    fn rollback_recovery_tree<P: StoredRecoveryTree<DEPTH>, const DEPTH: u8>(
        &mut self,
        zakura_db: &ZakuraDb,
        target: Height,
    ) -> Result<(), StoredRowError> {
        let Some(stored) = zakura_db
            .stored_recovery_tree::<P, DEPTH>()?
            .filter(|stored| stored.tip.height > target)
        else {
            return Ok(());
        };
        // If the node can't read whether it has a tree that it can use, this must not delete the tree.
        let remaining = P::try_tree(zakura_db, target)?.zip(zakura_db.hash(target));
        let Some((tree, hash)) = remaining else {
            P::clear_blocks(self, zakura_db);
            let _ = zakura_db
                .latest_recovery_tree_cf()
                .with_batch_for_writing(self)
                .zs_delete(&recovery_tree_key::<P>());
            return Ok(());
        };

        P::delete_blocks_above(self, zakura_db, target);
        let tip = RecoveryTreeTip {
            height: target,
            hash,
            ..stored.tip
        };
        self.insert_recovery_tree(zakura_db, tip, tree);
        Ok(())
    }

    /// Stores `tree` with the last block that it holds.
    fn insert_recovery_tree<P: RecoveryPool, const DEPTH: u8>(
        &mut self,
        zakura_db: &ZakuraDb,
        tip: RecoveryTreeTip,
        tree: RecoveryTree<P, DEPTH>,
    ) {
        let _ = zakura_db
            .latest_recovery_tree_cf()
            .with_batch_for_writing(self)
            .zs_insert(
                &recovery_tree_key::<P>(),
                &RawBytes::new_raw_bytes(RecoveryTreeWithTip { tip, tree }.to_bytes()),
            );
    }
}

/// Writes the rows of one recovery tree while the block writer adds blocks to it.
struct RecoveryTreeRows<'a, P: RecoveryPool, const DEPTH: u8> {
    batch: &'a mut DiskWriteBatch,
    zakura_db: &'a ZakuraDb,
    /// The hardcoded frontier that the tree started from, if any.
    frontier: Option<RecoveryRoot>,
    /// The tree before its first block, if it starts over and no block was added yet. Until then the
    /// stored rows stay, because a later release may be able to use them if this node can't start over.
    new_start: Option<RecoveryTree<P, DEPTH>>,
    /// The last block that was added.
    tip: Option<RecoveryTreeTip>,
}

impl<P: StoredRecoveryTree<DEPTH>, const DEPTH: u8> RecoveryTreeRows<'_, P, DEPTH> {
    /// Stores that the tree holds the block with this `height` and `hash`, and is `tree` then.
    fn add_block(
        &mut self,
        height: Height,
        hash: block::Hash,
        tree: &RecoveryTree<P, DEPTH>,
        is_changed: bool,
    ) {
        // The first row is the frontier, or the first block if there is none.
        let is_first_row = self.new_start.is_some() && self.frontier.is_none();
        self.start_over();
        if is_first_row || is_changed {
            P::insert_block(self.batch, self.zakura_db, height, tree);
        }
        self.tip = Some(RecoveryTreeTip {
            height,
            hash,
            frontier: self.frontier,
        });
    }

    /// Replaces every stored row with the hardcoded frontier, if the tree starts over and this was not
    /// done yet.
    fn start_over(&mut self) {
        let Some(tree) = self.new_start.take() else {
            return;
        };
        P::clear_blocks(self.batch, self.zakura_db);
        if let Some(frontier) = self.frontier {
            P::insert_block(self.batch, self.zakura_db, frontier.height, &tree);
            self.tip = Some(RecoveryTreeTip {
                height: frontier.height,
                hash: frontier.hash,
                frontier: self.frontier,
            });
        }
    }

    /// Stores `tree` with the last block that it holds, if this changed it.
    fn finish(self, tree: RecoveryTree<P, DEPTH>) {
        if let Some(tip) = self.tip {
            self.batch.insert_recovery_tree(self.zakura_db, tip, tree);
        }
    }
}

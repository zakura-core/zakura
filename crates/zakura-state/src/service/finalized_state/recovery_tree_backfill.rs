//! Adds the blocks that a node stored before it built the Ironwood recovery tree.
//!
//! This runs on its own thread, so the node starts and commits blocks as usual meanwhile. It stops
//! a little below the finalized tip and hands the tree over to the block writer, which adds the
//! remaining blocks with the next one that it commits. A block that is committed during the
//! backfill is only added to the tree later, from the database.
//!
//! Every write adds whole blocks and records the last of them, so a restart continues from there.

use std::{
    panic::{catch_unwind, AssertUnwindSafe},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread::JoinHandle,
};

use zakura_chain::block::Height;

use crate::{
    service::finalized_state::{
        disk_db::DiskWriteBatch,
        zakura_db::recovery_tree::{
            log_stopped_ironwood_recovery_tree, IronwoodRecoveryTreeUpdate, RecoveryTreeOwner,
        },
        RecoveryTreeBuildError, ZakuraDb,
    },
    BoxError,
};

/// How many blocks the backfill leaves to the block writer.
///
/// The block writer adds them while it commits one block, so there must be few of them. But the
/// backfill must be able to get this close while blocks keep committing.
const HANDOVER_BLOCKS: u32 = 100;

/// The most blocks that one database write adds to the tree. The thread can only stop between
/// writes, so this also bounds how long a shutdown waits.
const BLOCKS_PER_WRITE: u32 = 100;

/// The thread that adds stored blocks to the Ironwood recovery tree.
///
/// Dropping this stops the thread after its current write.
#[derive(Debug, Default)]
pub(crate) struct RecoveryTreeBackfill {
    worker: Option<Worker>,
}

#[derive(Debug)]
struct Worker {
    stopping: Arc<AtomicBool>,
    handle: JoinHandle<()>,
}

impl RecoveryTreeBackfill {
    /// Starts the thread, if this node builds the tree and the block writer would have too many
    /// stored blocks to add.
    ///
    /// The caller must not commit blocks to `db` until this returns.
    pub(crate) fn start(db: &ZakuraDb) -> Self {
        Self::start_with(db, HANDOVER_BLOCKS, BLOCKS_PER_WRITE)
    }

    /// Like [`Self::start`], with other values for [`HANDOVER_BLOCKS`] and [`BLOCKS_PER_WRITE`].
    pub(crate) fn start_with(db: &ZakuraDb, handover_blocks: u32, blocks_per_write: u32) -> Self {
        let Some(backfill) = Backfill::new(db, handover_blocks, blocks_per_write) else {
            return Self::default();
        };

        // Set this before the first commit, so that the block writer never adds a block meanwhile.
        db.set_recovery_tree_owner(RecoveryTreeOwner::Backfill);
        let stopping = Arc::new(AtomicBool::new(false));
        let thread_stopping = stopping.clone();
        let handle = std::thread::Builder::new()
            .name("recovery-tree-backfill".to_owned())
            .spawn(move || backfill.run(&thread_stopping))
            .expect("the OS can start one more thread at state startup");

        Self {
            worker: Some(Worker { stopping, handle }),
        }
    }

    /// Blocks until the thread has handed the tree over, or stopped because it can't continue.
    #[cfg(test)]
    pub(crate) fn wait(&mut self) {
        if let Some(worker) = self.worker.take() {
            worker.handle.join().expect("the backfill does not panic");
        }
    }
}

impl Drop for RecoveryTreeBackfill {
    fn drop(&mut self) {
        let Some(worker) = self.worker.take() else {
            return;
        };
        worker.stopping.store(true, Ordering::Relaxed);
        if worker.handle.join().is_err() {
            tracing::error!("the recovery tree backfill thread panicked");
        }
    }
}

/// The work of the backfill thread.
pub(super) struct Backfill {
    db: ZakuraDb,
    /// The first block of the tree.
    start: Height,
    handover_blocks: u32,
    blocks_per_write: u32,
}

impl Backfill {
    /// Returns the work that is left for `db`, or `None` if this node does not build the tree or
    /// the block writer can add the remaining blocks.
    pub(super) fn new(db: &ZakuraDb, handover_blocks: u32, blocks_per_write: u32) -> Option<Self> {
        let start = db.ironwood_recovery_start()?;
        let backfill = Self {
            db: db.clone(),
            start,
            handover_blocks,
            blocks_per_write,
        };

        (!backfill.is_near_tip(db.next_ironwood_recovery_height(start))).then_some(backfill)
    }

    /// Adds blocks until the block writer can take over, and then gives it the tree.
    ///
    /// If this ends in any other way, nobody owns the tree until the node restarts. So pruning,
    /// which waits for a running backfill, goes on.
    pub(super) fn run(self, stopping: &AtomicBool) {
        // Reading a damaged row of the database panics. Nothing here is used after that, except the
        // database, which other threads use at the same time anyway.
        let result = catch_unwind(AssertUnwindSafe(|| {
            self.add_blocks_until_near_tip(stopping)
        }))
        .unwrap_or_else(|_panic| Err("the recovery tree backfill panicked".into()));
        let owner = match result {
            Ok(true) => {
                tracing::info!("the block writer now adds to the Ironwood recovery tree");
                RecoveryTreeOwner::BlockWriter
            }
            Ok(false) => RecoveryTreeOwner::Stopped,
            Err(error) => {
                log_stopped_ironwood_recovery_tree(&*error);
                RecoveryTreeOwner::Stopped
            }
        };
        self.db.set_recovery_tree_owner(owner);
    }

    /// Adds blocks until the block writer can add the rest. Returns `false` if the node shuts down
    /// before that.
    fn add_blocks_until_near_tip(&self, stopping: &AtomicBool) -> Result<bool, BoxError> {
        tracing::info!(
            from = ?self.db.ironwood_recovery_tip(),
            tip = ?self.db.finalized_tip_height(),
            "adding stored blocks to the Ironwood recovery tree"
        );

        while !stopping.load(Ordering::Relaxed) {
            let next = self.add_blocks()?;
            if self.is_near_tip(next) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Adds the next stored blocks in one database write, and returns the block after them.
    fn add_blocks(&self) -> Result<Height, BoxError> {
        let mut batch = DiskWriteBatch::new();
        let mut update = IronwoodRecoveryTreeUpdate::new(&self.db, &mut batch, self.start);
        let end = update
            .next_height()
            .0
            .saturating_add(self.blocks_per_write)
            .min(self.handover_height().0);
        let result = update.add_stored_blocks_before(Height(end));
        let next = update.next_height();
        update.finish();
        // A corrupt transaction invalidates the pending write, as a damaged database
        // row does. For missing blocks, keep the complete prefix before the gap.
        if let Err(error @ RecoveryTreeBuildError::InvalidTransaction { .. }) = result {
            return Err(error.into());
        }
        self.db.write_batch(batch)?;
        self.db.report_ironwood_recovery_tree();
        result?;

        Ok(next)
    }

    /// Returns the first block that is left to the block writer.
    fn handover_height(&self) -> Height {
        let next = self.db.finalized_tip_height().map_or(0, |tip| tip.0 + 1);
        Height(next.saturating_sub(self.handover_blocks))
    }

    /// Returns whether a tree that `next` is the next block of has so few blocks left to add that
    /// the block writer can add them.
    fn is_near_tip(&self, next: Height) -> bool {
        next >= self.handover_height()
    }
}

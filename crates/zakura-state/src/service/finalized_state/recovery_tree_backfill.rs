//! Adds the blocks that a node stored before it built the Ironwood recovery tree.
//!
//! This runs on its own thread, so the node starts and commits blocks as usual meanwhile. It stops
//! a little below the finalized tip and hands the tree over to the block writer, which adds the
//! remaining blocks with the next one that it commits. A block that is committed during the
//! backfill is only added to the tree later, from the database.
//!
//! Every write adds whole blocks and records the last of them, so a restart continues from there.

use std::{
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
            log_stopped_ironwood_recovery_tree, report_ironwood_recovery_tree,
            IronwoodRecoveryTreeUpdate, RecoveryTreeOwner,
        },
        ZakuraDb,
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
        let Some(start) = db.ironwood_recovery_start() else {
            return Self::default();
        };
        let backfill = Backfill {
            db: db.clone(),
            start,
            handover_blocks,
            blocks_per_write,
        };
        let next = db
            .ironwood_recovery_tip()
            .map_or(start, |tip| Height(tip.0 + 1));
        if backfill.is_near_tip(next) {
            return Self::default();
        }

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
struct Backfill {
    db: ZakuraDb,
    /// The first block of the tree.
    start: Height,
    handover_blocks: u32,
    blocks_per_write: u32,
}

impl Backfill {
    /// Adds blocks until the block writer can take over.
    fn run(self, stopping: &AtomicBool) {
        tracing::info!(
            from = ?self.db.ironwood_recovery_tip(),
            tip = ?self.db.finalized_tip_height(),
            "adding stored blocks to the Ironwood recovery tree"
        );

        loop {
            // The tree still belongs to this thread, and the next start continues it.
            if stopping.load(Ordering::Relaxed) {
                return;
            }

            match self.add_blocks() {
                Ok(next) if self.is_near_tip(next) => {
                    self.db
                        .set_recovery_tree_owner(RecoveryTreeOwner::BlockWriter);
                    tracing::info!(
                        ?next,
                        "the block writer now adds to the Ironwood recovery tree"
                    );
                    return;
                }
                Ok(_) => {}
                Err(error) => {
                    self.db.set_recovery_tree_owner(RecoveryTreeOwner::Stopped);
                    log_stopped_ironwood_recovery_tree(&*error);
                    return;
                }
            }
        }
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
        let tree_tip = update.finish();
        // If a block is missing, keep the blocks before it.
        self.db.write_batch(batch)?;
        result?;

        if let Some(finalized_tip) = self.db.finalized_tip_height() {
            report_ironwood_recovery_tree(finalized_tip, tree_tip);
        }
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

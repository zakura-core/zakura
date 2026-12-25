//! Computes the recovery trees again from every stored block, to check the hardcoded values.
//!
//! This only runs with [`Config::recompute_recovery_trees`](crate::Config). Each tree has its own
//! thread, which waits until the node has the block of the hardcoded value. Then it adds every block from
//! the first one of the pool to that one. It never touches the tree that the node stores for its own
//! use. Every write adds whole blocks and records the last of them, so a restart continues from there.
//!
//! The finished tree stays in the database. Whoever uses a hardcoded value compares it with that
//! tree first, see [`ZakuraDb::check_recomputed_recovery_root`]. So a wrong value stays unused after
//! a restart, and a corrected one in a later release is used without any other step.

use std::{
    marker::PhantomData,
    ops::Range,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use zakura_chain::{
    block::Height,
    parameters::RecoveryRoot,
    recovery_tree::{
        Ironwood, Orchard, RecoveryPool, RecoveryTree, Sapling, CLOSED_POOL_DEPTH, IRONWOOD_DEPTH,
    },
};

use crate::{
    service::finalized_state::{
        disk_db::DiskWriteBatch,
        disk_format::shielded::{RecoveryTreeTip, RecoveryTreeWithTip},
        recovery_tree_stored_blocks::append_stored_blocks,
        zakura_db::recovery_tree::hardcoded::{decode_frontier, HardcodedRecoveryTreeError},
        ZakuraDb,
    },
    BoxError,
};

/// How long a thread waits before it looks for new finalized blocks, if the node does not have the block
/// of the hardcoded value yet.
const NEW_BLOCKS_INTERVAL: Duration = Duration::from_secs(1);

/// How often a thread logs how far it is.
const PROGRESS_INTERVAL: Duration = Duration::from_secs(60);

/// The most blocks that one database write adds. A thread only stops between two writes, so this
/// bounds how long a shutdown waits: 100 blocks of 2 MB take less than a second.
pub(super) const BLOCKS_PER_WRITE: u32 = 100;

/// The threads that compute the trees. They stop when this is dropped, each after its current write.
#[derive(Debug, Default)]
pub(super) struct RecomputeThreads {
    stopping: Arc<AtomicBool>,
    threads: Vec<JoinHandle<()>>,
}

impl RecomputeThreads {
    /// Starts a thread for each tree with a hardcoded value, if the node is configured to check them.
    pub(super) fn start(db: &ZakuraDb) -> Self {
        let mut threads = Self::default();
        if db.config().recompute_recovery_trees {
            threads.start_tree::<Sapling, CLOSED_POOL_DEPTH>(db);
            threads.start_tree::<Orchard, CLOSED_POOL_DEPTH>(db);
            threads.start_tree::<Ironwood, IRONWOOD_DEPTH>(db);
        }
        threads
    }

    /// Starts the thread for one tree, if there is a value to check.
    fn start_tree<P: RecoveryPool, const DEPTH: u8>(&mut self, db: &ZakuraDb) {
        let Some(recompute) = Recompute::<P, DEPTH>::new(db) else {
            tracing::info!(
                pool = %P::POOL,
                "not recomputing a recovery tree, because this release has no value to compare it with"
            );
            return;
        };

        self.spawn(
            format!("{}-recovery-tree-recompute", P::POOL),
            move |stopping| recompute.run(stopping),
        );
    }

    /// Runs `work` in a thread. It must return soon after its argument becomes true, and must check
    /// that again whenever it is unparked.
    pub(super) fn spawn(&mut self, name: String, work: impl FnOnce(&AtomicBool) + Send + 'static) {
        let stopping = self.stopping.clone();
        let thread = thread::Builder::new()
            .name(name)
            .spawn(move || work(&stopping))
            .expect("the OS can start a few more threads at state startup");
        self.threads.push(thread);
    }

    /// Returns the threads, including those that have ended by themselves.
    #[cfg(test)]
    pub(super) fn threads(&self) -> &[JoinHandle<()>] {
        &self.threads
    }
}

impl Drop for RecomputeThreads {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::Relaxed);
        for thread in &self.threads {
            thread.thread().unpark();
        }
        for thread in self.threads.drain(..) {
            if thread.join().is_err() {
                tracing::error!("a thread that recomputes a recovery tree panicked");
            }
        }
    }
}

/// The work of the thread for one tree.
pub(super) struct Recompute<P, const DEPTH: u8> {
    db: ZakuraDb,
    /// The blocks from the activation of the pool to the block of the hardcoded value.
    blocks: Range<Height>,
    hardcoded: RecoveryRoot,
    pool: PhantomData<P>,
}

impl<P: RecoveryPool, const DEPTH: u8> Recompute<P, DEPTH> {
    /// Returns the work for `db`, or `None` if its network has no hardcoded value for the pool.
    pub(super) fn new(db: &ZakuraDb) -> Option<Self> {
        let network = db.network();
        let hardcoded = *network.recovery_trees().root(P::POOL)?;
        let blocks = network.recovery_tree_blocks(P::POOL)?;

        Some(Self {
            db: db.clone(),
            blocks: blocks.start..Height(hardcoded.height.0 + 1),
            hardcoded,
            pool: PhantomData,
        })
    }

    /// Computes the tree and compares it with the hardcoded value, unless the node shuts down first.
    pub(super) fn run(self, stopping: &AtomicBool) {
        match self.compare(stopping) {
            Ok(true) => tracing::info!(
                pool = %P::POOL,
                height = ?self.hardcoded.height,
                notes = self.hardcoded.notes,
                "the recomputed recovery tree matches the hardcoded value"
            ),
            Ok(false) => {}
            Err(error) => tracing::error!(
                pool = %P::POOL,
                error = &*error as &(dyn std::error::Error + 'static),
                "the check of a hardcoded recovery tree failed"
            ),
        }
    }

    /// Returns whether the tree was compared. A difference is an error.
    pub(super) fn compare(&self, stopping: &AtomicBool) -> Result<bool, BoxError> {
        // Find what is wrong without any block before waiting for one.
        self.db
            .check_hardcoded_recovery_height(P::POOL, self.hardcoded.height)?;
        if let Some(frontier) = self.db.network().recovery_trees().frontier(P::POOL) {
            decode_frontier::<P, DEPTH>(frontier)?;
        }

        // Without the block, the node can't tell whether a computed tree is from its chain. So a finished
        // one also stays as it is after a rollback, until the block is back.
        if !self.has_last_block() {
            tracing::info!(
                pool = %P::POOL,
                height = ?self.hardcoded.height,
                "the recompute of a recovery tree waits for the block of the hardcoded value"
            );
        }
        while !self.has_last_block() {
            if stopping.load(Ordering::Relaxed) {
                return Ok(false);
            }
            thread::park_timeout(NEW_BLOCKS_INTERVAL);
        }

        tracing::info!(
            pool = %P::POOL,
            until = ?self.hardcoded.height,
            "recomputing a recovery tree"
        );
        let mut last_progress = Instant::now();
        while !stopping.load(Ordering::Relaxed) {
            // The first check finds a value that can't be right before this reads any blocks.
            if self.check()? {
                return Ok(true);
            }
            let next = self.add_blocks()?;
            if last_progress.elapsed() >= PROGRESS_INTERVAL {
                last_progress = Instant::now();
                tracing::info!(
                    pool = %P::POOL,
                    ?next,
                    until = ?self.hardcoded.height,
                    "still recomputing a recovery tree"
                );
            }
        }
        Ok(false)
    }

    /// Returns whether the node has the block of the hardcoded value, or another one at its height.
    fn has_last_block(&self) -> bool {
        self.db
            .finalized_tip_height()
            .is_some_and(|tip| tip >= self.hardcoded.height)
    }

    /// Checks the value like a node that uses it. Returns whether that included the comparison with the
    /// computed tree, which must be finished for that.
    fn check(&self) -> Result<bool, HardcodedRecoveryTreeError> {
        let network = self.db.network();
        match network.recovery_trees().frontier(P::POOL) {
            // This also checks the hashes of the frontier, which are not in `self.hardcoded`.
            Some(frontier) => {
                self.db.hardcoded_recovery_tree::<P, DEPTH>(frontier)?;
            }
            None => self
                .db
                .check_hardcoded_recovery_root(P::POOL, &self.hardcoded)?,
        }
        self.db
            .check_recomputed_recovery_root::<P, DEPTH>(&self.hardcoded)
    }

    /// Adds the next stored blocks in one database write, and returns the block after them. The node must
    /// have the block of the hardcoded value.
    pub(super) fn add_blocks(&self) -> Result<Height, BoxError> {
        // Start again if the tree goes past the hardcoded value, which can move to a lower height in
        // a later release.
        let (mut tree, start) = self
            .db
            .recomputed_recovery_tree::<P, DEPTH>()?
            .filter(|stored| self.blocks.contains(&stored.tip.height))
            .map_or((RecoveryTree::default(), self.blocks.start), |stored| {
                (stored.tree, Height(stored.tip.height.0 + 1))
            });
        let end = Height(start.0.saturating_add(BLOCKS_PER_WRITE)).min(self.blocks.end);

        let mut tip = None;
        let result = append_stored_blocks(
            &self.db,
            &mut tree,
            start..end,
            |height, hash, _tree, _is_changed| {
                tip = Some(RecoveryTreeTip {
                    height,
                    hash,
                    frontier: None,
                });
            },
        );

        // If a block can't be added, keep the blocks before it.
        let mut next = start;
        if let Some(tip) = tip {
            let mut batch = DiskWriteBatch::new();
            batch.insert_recomputed_recovery_tree(&self.db, &RecoveryTreeWithTip { tip, tree });
            self.db.write_batch(batch)?;
            next = Height(tip.height.0 + 1);
        }
        result?;

        Ok(next)
    }
}

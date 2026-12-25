//! Reads many stored blocks quickly, to compute a recovery tree from all of them.
//!
//! One thread reads batches of adjacent blocks from the static files. While it reads the next batch,
//! other threads check and decode the blocks of the current one, and keep only what the caller needs of
//! each transaction. The caller gets the blocks one at a time, in chain order.
//!
//! The batches only ever give whole and undamaged blocks. For everything else, this reads the block again
//! with [`stored_blocks`], which retries where that helps and says what is wrong. So a scan gives the same
//! blocks as that reader, and stops at the first block that has an error.
//!
//! Blocks that are not in a static file yet also come from that reader, one at a time. On an archive node,
//! those are genesis and the latest blocks. The batches end at the first block that they can't start with,
//! so a scan that starts at genesis, or meets a static file that can't be read, is slow from there on. The
//! next scan tries batches again.

use std::{
    ops::Range,
    sync::{
        mpsc::{self, Receiver},
        LazyLock,
    },
    thread::{self, Scope},
};

use rayon::prelude::*;

use zakura_chain::{block::Height, serialization::ZcashDeserialize, transaction::Transaction};

use crate::service::finalized_state::{
    recovery_tree_stored_blocks::{is_whole_block, stored_blocks, RecoveryTreeBlockError},
    static_file::{BatchLimits, BlockBatch},
    ZakuraDb,
};

/// The most threads that decode blocks at the same time. This leaves CPUs for the node on larger machines,
/// because a recompute runs next to it.
const MAX_DECODE_THREADS: usize = 8;

/// The threads that decode blocks, for all scans of the process together. Up to three trees are recomputed at
/// the same time, next to a running node. A separate pool keeps that work out of the way of block
/// verification, which uses the global one.
///
/// This is `None` if the OS can't start the threads. Scans then use the global pool.
static DECODE_POOL: LazyLock<Option<rayon::ThreadPool>> = LazyLock::new(|| {
    rayon::ThreadPoolBuilder::new()
        .num_threads(decode_threads())
        .thread_name(|index| format!("recovery-decode-{index}"))
        .build()
        .inspect_err(|error| tracing::warn!(?error, "can't start threads to decode blocks"))
        .ok()
});

/// Returns the number of threads in [`DECODE_POOL`]: one for each CPU, up to [`MAX_DECODE_THREADS`].
fn decode_threads() -> usize {
    thread::available_parallelism().map_or(1, |cpus| cpus.get().min(MAX_DECODE_THREADS))
}

/// Calls `apply` with each block in `heights`, in chain order: its height, and what `extract` returns for
/// each of its transactions.
///
/// This ends with the first error, from `apply` or because the database does not have every transaction of
/// a block, or can't read or decode one. A block is never skipped.
///
/// Memory is bounded. One batch is being decoded while at most one other is being read or waits, so with
/// [`BatchLimits::DEFAULT`] a scan holds about 34 MiB of encoded transactions and their positions. In
/// addition, each decoding thread holds one decoded block, and the scan holds what `extract` returned for
/// one batch.
pub(super) fn replay_blocks<T: Send>(
    db: &ZakuraDb,
    heights: Range<Height>,
    extract: impl Fn(&Transaction) -> T + Sync,
    apply: impl FnMut(Height, Vec<T>) -> Result<(), RecoveryTreeBlockError>,
) -> Result<(), RecoveryTreeBlockError> {
    replay_blocks_in_batches(db, heights, BatchLimits::DEFAULT, extract, apply)
}

/// Does the work of [`replay_blocks`], with batches of any size.
pub(super) fn replay_blocks_in_batches<T: Send>(
    db: &ZakuraDb,
    heights: Range<Height>,
    limits: BatchLimits,
    extract: impl Fn(&Transaction) -> T + Sync,
    mut apply: impl FnMut(Height, Vec<T>) -> Result<(), RecoveryTreeBlockError>,
) -> Result<(), RecoveryTreeBlockError> {
    let mut next = heights.start;
    let one_by_one = |heights| {
        stored_blocks(db, heights).map(|block| {
            block.map(|(height, transactions)| {
                (
                    height,
                    transactions.iter().map(&extract).collect::<Vec<_>>(),
                )
            })
        })
    };

    thread::scope(|scope| {
        // An error drops this receiver. Then the reading thread ends after its current batch, and the
        // scope waits for that.
        for batch in read_batches(scope, db, heights.clone(), limits) {
            for (height, block) in batch.heights().zip(decode_batch(db, &batch, &extract)) {
                // The range goes on after this block, because the error of a block can depend on that.
                let transactions = match block {
                    Some(transactions) => transactions,
                    None => {
                        one_by_one(height..heights.end)
                            .next()
                            .expect("the range starts with this block")?
                            .1
                    }
                };
                apply(height, transactions)?;
            }
            next = batch.end();
        }
        Ok::<_, RecoveryTreeBlockError>(())
    })?;

    for block in one_by_one(next..heights.end) {
        let (height, transactions) = block?;
        apply(height, transactions)?;
    }
    Ok(())
}

/// Starts a thread that reads the blocks in `heights` from static files, up to the first one that it can't
/// read. It is at most one batch ahead of the receiver.
fn read_batches<'scope>(
    scope: &'scope Scope<'scope, '_>,
    db: &'scope ZakuraDb,
    heights: Range<Height>,
    limits: BatchLimits,
) -> Receiver<BlockBatch> {
    // Without a buffer, the thread only reads another batch when the receiver has taken the last one. The
    // memory bound of a scan depends on this.
    let (sender, batches) = mpsc::sync_channel(0);
    let read = move || {
        let mut next = heights.start;
        while let Some(batch) = db.static_file_batch(next..heights.end, limits) {
            next = batch.end();
            if sender.send(batch).is_err() {
                return;
            }
        }
    };

    let thread = thread::Builder::new().name("recovery-read".to_owned());
    if let Err(error) = thread.spawn_scoped(scope, read) {
        // This also dropped the sender, so there are no batches.
        tracing::warn!(?error, "can't start a thread to read blocks ahead");
    }
    batches
}

/// Returns what `extract` returns for the transactions of each block in `batch`, or `None` for a block that
/// is damaged or not whole.
fn decode_batch<T: Send>(
    db: &ZakuraDb,
    batch: &BlockBatch,
    extract: &(impl Fn(&Transaction) -> T + Sync),
) -> Vec<Option<Vec<T>>> {
    let decode_block = |height| {
        let encoded = batch.transactions(height)?;
        let transactions = encoded
            .iter()
            .map(|bytes| {
                let transaction = Transaction::zcash_deserialize_from_slice(&mut &**bytes).ok()?;
                Some(extract(&transaction))
            })
            .collect::<Option<Vec<_>>>()?;
        is_whole_block(db, height, encoded.len())
            .is_ok_and(|is_whole| is_whole)
            .then_some(transactions)
    };
    let decode = || {
        let heights: Vec<_> = batch.heights().collect();
        heights.into_par_iter().map(decode_block).collect()
    };

    match &*DECODE_POOL {
        Some(pool) => pool.install(decode),
        None => decode(),
    }
}

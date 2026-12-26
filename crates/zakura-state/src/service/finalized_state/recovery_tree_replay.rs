//! Reads many stored blocks quickly, to compute a recovery tree from all of them.
//!
//! Independent pool checks and partial builds use the ordinary reader below.
//! The all-pool builder uses [`archive`] for both selective and complete reads
//! so that archived blocks are checked against their headers on either path.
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

pub(super) mod archive;

use std::{
    ops::Range,
    sync::{
        mpsc::{self, Receiver},
        LazyLock,
    },
    thread::{self, Scope},
};

use rayon::prelude::*;

use zakura_chain::{block::Height, transaction::Transaction};

use crate::service::finalized_state::{
    recovery_tree_stored_blocks::{
        decode_transaction, is_whole_block, stored_blocks, RecoveryTreeBlockError,
    },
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
/// This is `None` if the OS can't start the threads. Each scan then decodes on its own thread.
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

/// Calls `apply` with each block in `heights`, in chain order: its height and the result of
/// accumulating its transactions into one value with `extract`.
///
/// This ends with the first error, from `apply` or because the database does not have every transaction of
/// a block, or can't read or decode one. A block is never skipped.
///
/// Memory is bounded. One batch is being decoded while at most one other is being read or waits, so with
/// [`BatchLimits::DEFAULT`] a scan holds about 34 MiB of encoded transactions and their positions. In
/// addition, each decoding thread holds one decoded block, and the scan holds the extracted values for
/// one batch.
pub(super) fn replay_blocks<T: Default + Send>(
    db: &ZakuraDb,
    heights: Range<Height>,
    extract: impl Fn(&mut T, &Transaction) + Sync,
    apply: impl FnMut(Height, T) -> Result<(), RecoveryTreeBlockError>,
) -> Result<(), RecoveryTreeBlockError> {
    replay_blocks_in_batches(db, heights, BatchLimits::DEFAULT, extract, apply)
}

/// Does the work of [`replay_blocks`], with batches of any size.
pub(super) fn replay_blocks_in_batches<T: Default + Send>(
    db: &ZakuraDb,
    heights: Range<Height>,
    limits: BatchLimits,
    extract: impl Fn(&mut T, &Transaction) + Sync,
    mut apply: impl FnMut(Height, T) -> Result<(), RecoveryTreeBlockError>,
) -> Result<(), RecoveryTreeBlockError> {
    let mut next = heights.start;
    let one_by_one = |heights| {
        stored_blocks(db, heights).map(|block| {
            block.map(|(height, transactions)| {
                let mut output = T::default();
                for transaction in &transactions {
                    extract(&mut output, transaction);
                }
                (height, output)
            })
        })
    };

    if let Some(first) = db.static_file_batch(heights.clone(), limits) {
        thread::scope(|scope| {
            // Most recompute writes fit in one batch and need no reader thread.
            let rest = first.end()..heights.end;
            let ahead = (!rest.is_empty()).then(|| read_batches(scope, db, rest, limits));
            for batch in std::iter::once(first).chain(ahead.into_iter().flatten()) {
                let blocks = decode_batch(db, &batch, &extract, DECODE_POOL.as_ref());
                for (height, block) in batch.heights().zip(blocks) {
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
    }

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

/// Returns the accumulated value for each block in `batch`, or `None` for a block that
/// is damaged or not whole.
pub(super) fn decode_batch<T: Default + Send>(
    db: &ZakuraDb,
    batch: &BlockBatch,
    extract: &(impl Fn(&mut T, &Transaction) + Sync),
    pool: Option<&rayon::ThreadPool>,
) -> Vec<Option<T>> {
    let decode_block = |height| {
        let encoded = batch.transactions(height)?;
        if !is_whole_block(db, height, encoded.len()).ok()? {
            return None;
        }
        let mut output = T::default();
        for bytes in encoded {
            extract(&mut output, &decode_transaction(bytes).ok()?);
        }
        Some(output)
    };

    decode_heights(pool, batch.first()..batch.end(), decode_block)
}

/// Both readers return blocks in height order and stay off the global pool.
fn decode_heights<T: Send>(
    pool: Option<&rayon::ThreadPool>,
    heights: Range<Height>,
    decode: impl Fn(Height) -> T + Send + Sync,
) -> Vec<T> {
    let range = heights.start.0..heights.end.0;
    match pool {
        Some(pool) => pool.install(|| range.into_par_iter().map(Height).map(decode).collect()),
        None => range.map(Height).map(decode).collect(),
    }
}

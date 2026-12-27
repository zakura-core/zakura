//! Verified replay for all three trees. Headers and transaction bytes can
//! arrive independently, but only the owner of the trees may append leaves.

use super::super::recovery_tree_stored_blocks::stored_blocks;
use super::super::static_file::{BatchPlan, EffectBatch};
use super::{decode_heights, Height, RecoveryTreeBlockError, ZakuraDb, DECODE_POOL};
use std::{
    collections::VecDeque,
    num::NonZeroU32,
    ops::Range,
    sync::mpsc::{sync_channel, SyncSender},
    thread,
};
use zakura_chain::recovery_tree::RecoveryLeaves;

/// How many headers one window checks against the finalized hashes at its ends.
const WINDOW: NonZeroU32 = NonZeroU32::new(4096).expect("the window is not empty");
// At most eight 16 MiB batches in flight, one queued and one decoding.
const MAX_READS: usize = 8;
type Error = RecoveryTreeBlockError;

/// Clip the inclusive archive tip to the requested exclusive end.
fn archive_end(tip: Height, end: Height) -> Height {
    end.min(Height(tip.0.saturating_add(1)))
}

#[test]
fn an_extreme_archive_tip_cannot_shorten_the_verified_range() {
    assert_eq!(archive_end(Height(8), Height(12)), Height(9));
    assert_eq!(archive_end(Height(12), Height(12)), Height(12));
    assert_eq!(archive_end(Height(u32::MAX), Height(12)), Height(12));
}

fn window_end(start: Height, end: Height, window: NonZeroU32) -> Height {
    Height(start.0.saturating_add(window.get()).min(end.0))
}

/// Each reader owns one plan at a time. Queue receivers in submission order,
/// so a later failure cannot overtake an earlier block. Closing the output
/// drops the job senders. A reader can always finish its one pending reply.
fn produce(db: &ZakuraDb, range: Range<Height>, window: NonZeroU32, out: SyncSender<EffectBatch>) {
    thread::scope(|scope| {
        let mut idle = Vec::new();
        for i in 0..MAX_READS {
            let (submit, jobs) = sync_channel::<BatchPlan>(1);
            let (reply, result) = sync_channel(1);
            let worker = thread::Builder::new()
                .name(format!("recovery-file-{i}"))
                .spawn_scoped(scope, move || {
                    for plan in jobs {
                        if reply.send(plan.read_effects()).is_err() {
                            return;
                        }
                    }
                });
            if let Err(error) = worker {
                tracing::warn!(?error, "can't start a thread to read archived blocks");
                break;
            }
            idle.push((submit, result));
        }
        let mut pending = VecDeque::new();
        let mut next = range.start;
        let mut end = window_end(next, range.end, window);
        loop {
            while next < range.end && !idle.is_empty() {
                if next == end {
                    end = window_end(next, range.end, window);
                }
                let Some(plan) = db.plan_recovery_batch(next..end) else {
                    next = range.end;
                    break;
                };
                next = plan.end();
                let (submit, result) = idle.pop().expect("a reader is available");
                if submit.send(plan).is_err() {
                    return;
                }
                pending.push_back((submit, result));
            }
            let Some((submit, result)) = pending.pop_front() else {
                return;
            };
            let batch = match result.recv() {
                Ok(Ok(batch)) => batch,
                Ok(Err(error)) => {
                    tracing::warn!(?error, "can't read a batch of archived blocks");
                    return;
                }
                // The reader ended without a reply.
                Err(_) => return,
            };
            idle.push((submit, result));
            if out.send(batch).is_err() {
                return;
            }
        }
    });
}

/// Checks every archived block against its header, even if a reader cannot start or a file read
/// fails.
///
/// Genesis and the recent blocks that are still in the database are not checked against their
/// headers. They are decoded in full from the database, which holds the headers as well.
pub(in super::super) fn replay(
    db: &ZakuraDb,
    range: Range<Height>,
    apply: &mut impl FnMut(Height, RecoveryLeaves) -> Result<(), Error>,
) -> Result<(), Error> {
    replay_in_windows(db, range, WINDOW, apply)
}

/// Does the work of [`replay`], with header windows of any size.
pub(in super::super) fn replay_in_windows(
    db: &ZakuraDb,
    range: Range<Height>,
    window: NonZeroU32,
    apply: &mut impl FnMut(Height, RecoveryLeaves) -> Result<(), Error>,
) -> Result<(), Error> {
    if range.is_empty() {
        return Ok(());
    }
    let mut next = range.start;
    if next == Height(0) {
        // Genesis never moves to an archive file and has no preceding header to check it
        // against. It is read on its own, so the batches can start right after it.
        for block in stored_blocks(db, next..Height(1)) {
            let (height, transactions) = block?;
            apply(height, transactions.iter().collect())?;
        }
        next = Height(1);
    }
    if next == range.end {
        return Ok(());
    }
    let recorded = db.static_file_transactions_tip();
    if let Some(tip) = recorded.filter(|&tip| tip >= next) {
        let end = archive_end(tip, range.end);
        next = replay_batches(db, next..end, window, apply)?;
        if next < end {
            // The rest is still checked against the headers, but far more slowly.
            tracing::warn!(
                first_block = next.0,
                archive_end = end.0,
                "can't read archived blocks in batches, so the rest are read one at a time"
            );
        }
    }
    if next == range.end {
        return Ok(());
    }

    let mut roots = VecDeque::new();
    // Genesis is already applied, so each of these blocks has a preceding header.
    for block in stored_blocks(db, next..range.end) {
        let (height, transactions) = block?;
        // A read-only node can discover newly archived rows while retrying
        // this very read. Check the file tip after fetching the block.
        if roots.is_empty() {
            if let Some(tip) = recorded
                .max(db.archive_tip_on_disk())
                .filter(|&tip| tip >= height)
            {
                let end = window_end(height, archive_end(tip, range.end), window);
                roots = db.recovery_transaction_roots(height..end)?.into();
            }
        }
        let leaves = match roots.pop_front() {
            Some(root) => RecoveryLeaves::from_finalized_transactions(root, &transactions)
                .map_err(|source| Error::Undecodable { height, source })?,
            // This block is not archived yet, so there is no header check for it.
            None => transactions.iter().collect(),
        };
        apply(height, leaves)?;
    }
    Ok(())
}

/// Stop at the first unread batch. Authentication and application errors propagate.
fn replay_batches(
    db: &ZakuraDb,
    range: Range<Height>,
    window: NonZeroU32,
    apply: &mut impl FnMut(Height, RecoveryLeaves) -> Result<(), Error>,
) -> Result<Height, Error> {
    thread::scope(|scope| {
        let (headers, windows) = sync_channel(2);
        let (batches, body) = sync_channel(1);
        let mut next = range.start;
        let end = range.end;
        let header_worker = thread::Builder::new()
            .name("recovery-headers".into())
            .spawn_scoped(scope, move || {
                let mut start = range.start;
                while start < end {
                    let stop = window_end(start, end, window);
                    let result = db.recovery_transaction_roots(start..stop);
                    let failed = result.is_err();
                    if headers.send(result).is_err() || failed {
                        return;
                    }
                    start = stop;
                }
            });
        if let Err(error) = header_worker {
            tracing::warn!(?error, "can't start a thread to read block headers");
            return Ok(next);
        }
        let reader = thread::Builder::new()
            .name("recovery-prefetch".into())
            .spawn_scoped(scope, move || produce(db, next..end, window, batches));
        if let Err(error) = reader {
            tracing::warn!(?error, "can't start a thread to read archived blocks ahead");
            return Ok(next);
        }
        for roots in windows {
            let roots = roots?;
            let first = next;
            // A window has at most `window` roots, and that is a `u32`.
            let stop = Height(first.0 + roots.len() as u32);
            while next < stop {
                let Ok(batch) = body.recv() else {
                    return Ok(next);
                };
                if batch.first() != next || batch.end() <= next || batch.end() > stop {
                    return Err(Error::MissingBlockBody(next));
                }
                let blocks = decode_heights(DECODE_POOL.as_ref(), next..batch.end(), |height| {
                    // The height is in this window, so the difference is an index into its roots.
                    let root = roots[(height.0 - first.0) as usize];
                    batch.verified_leaves(height, root)
                });
                for leaves in blocks {
                    let leaves = leaves.map_err(|source| Error::Undecodable {
                        height: next,
                        source,
                    })?;
                    apply(next, leaves)?;
                    next = Height(next.0 + 1);
                }
            }
        }
        Ok(next)
    })
}

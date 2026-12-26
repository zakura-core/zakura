//! Verified replay for all three trees. Headers and transaction bytes can
//! arrive independently, but only the owner of the trees may append leaves.

use super::super::recovery_tree_stored_blocks::stored_blocks;
use super::super::static_file::{BatchPlan, EffectBatch};
use super::super::zakura_db::block::StoredRowError;
use super::{decode_heights, Height, RecoveryTreeBlockError, ZakuraDb, DECODE_POOL};
use std::{
    collections::VecDeque,
    ops::Range,
    sync::mpsc::{sync_channel, SyncSender},
    thread,
};
use zakura_chain::{block, recovery_tree::RecoveryLeaves, serialization::ZcashDeserialize};

// Exercise window boundaries in the short archive fixtures.
const WINDOW: u32 = if cfg!(test) { 8 } else { 4096 };
// At most eight 16 MiB batches in flight, one queued and one decoding.
const MAX_READS: usize = 8;
type Error = RecoveryTreeBlockError;
type Roots = Vec<block::merkle::Root>;

/// Bounded windows release RocksDB iterators before waiting for the consumer.
/// Link the entire window to the finalized hash index at both ends.
fn roots(db: &ZakuraDb, range: Range<Height>) -> Result<Roots, Error> {
    let first = range.start;
    let last = Height(range.end.0 - 1);
    let unreadable = |height, source| Error::UnreadableHash { height, source };
    let damaged = |height| unreadable(height, StoredRowError::Damaged("block_header_by_height"));
    let indexed = |height| {
        db.try_hash(height)
            .map_err(|source| unreadable(height, source))?
            .ok_or(Error::MissingHash(height))
    };
    let mut previous = indexed(Height(first.0 - 1))?;
    let mut roots = Vec::new();
    let headers = db
        .recovery_headers(range)
        .map_err(|(height, source)| unreadable(height, source))?;
    for raw in headers {
        let expected = Height(first.0 + roots.len() as u32);
        let mut bytes = raw.raw_bytes().as_slice();
        let header = block::Header::zcash_deserialize_from_slice(&mut bytes)
            .map_err(|_| damaged(expected))?;
        if !bytes.is_empty() || header.previous_block_hash != previous {
            return Err(damaged(expected));
        }
        previous = header.hash();
        roots.push(header.merkle_root);
    }
    if indexed(last)? != previous {
        return Err(damaged(last));
    }
    Ok(roots)
}

fn window_end(start: Height, end: Height) -> Height {
    Height(start.0.saturating_add(WINDOW).min(end.0))
}

/// Each reader owns one plan at a time. Queue receivers in submission order,
/// so a later failure cannot overtake an earlier block. Closing the output
/// drops the job senders. A reader can always finish its one pending reply.
fn produce(db: &ZakuraDb, range: Range<Height>, out: SyncSender<EffectBatch>) {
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
            if worker.is_err() {
                break;
            }
            idle.push((submit, result));
        }
        let mut pending = VecDeque::new();
        let mut next = range.start;
        let mut end = window_end(next, range.end);
        loop {
            while next < range.end && !idle.is_empty() {
                if next == end {
                    end = window_end(next, range.end);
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
            let Ok(Ok(batch)) = result.recv() else {
                return;
            };
            idle.push((submit, result));
            if out.send(batch).is_err() {
                return;
            }
        }
    });
}

/// Verify every archived block, even if a reader cannot start or a file read fails.
/// The caller handles the recent blocks beyond the archive tip.
pub(in super::super) fn replay(
    db: &ZakuraDb,
    range: Range<Height>,
    apply: &mut impl FnMut(Height, RecoveryLeaves) -> Result<(), Error>,
) -> Result<(), Error> {
    // Genesis has no preceding hash and never moves to an archive file.
    if range.start.0 == 0 || range.is_empty() {
        return Ok(());
    }
    let Some(tip) = db
        .static_file_transactions_tip()
        .filter(|&tip| tip >= range.start)
    else {
        return Ok(());
    };
    let range = range.start..range.end.min(Height(tip.0 + 1));
    let mut next = replay_batches(db, range.clone(), apply)?;

    // Full rows have checksums, but a valid checksum alone does not bind
    // a transaction to its finalized header.
    while next < range.end {
        let end = window_end(next, range.end);
        let expected = roots(db, next..end)?;
        for (block, root) in stored_blocks(db, next..end).zip(expected) {
            let (height, transactions) = block?;
            let leaves = RecoveryLeaves::from_finalized_transactions(root, &transactions)
                .map_err(|source| Error::Undecodable { height, source })?;
            apply(height, leaves)?;
        }
        next = end;
    }
    Ok(())
}

/// Stop at the first unread batch. Authentication and application errors propagate.
fn replay_batches(
    db: &ZakuraDb,
    range: Range<Height>,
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
                    let stop = window_end(start, end);
                    let result = roots(db, start..stop);
                    let failed = result.is_err();
                    if headers.send(result).is_err() || failed {
                        return;
                    }
                    start = stop;
                }
            });
        if header_worker.is_err() {
            return Ok(next);
        }
        let reader = thread::Builder::new()
            .name("recovery-prefetch".into())
            .spawn_scoped(scope, move || produce(db, next..end, batches));
        if reader.is_err() {
            return Ok(next);
        }
        for roots in windows {
            let roots = roots?;
            let first = next;
            let stop = Height(first.0 + roots.len() as u32);
            while next < stop {
                let Ok(batch) = body.recv() else {
                    return Ok(next);
                };
                if batch.first() != next || batch.end() <= next || batch.end() > stop {
                    return Err(Error::MissingBlockBody(next));
                }
                let blocks = decode_heights(DECODE_POOL.as_ref(), next..batch.end(), |height| {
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

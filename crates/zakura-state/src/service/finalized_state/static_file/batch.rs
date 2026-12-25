//! Read adjacent blocks together for recovery replay. The reader bounds the file
//! ranges before allocating, and workers verify the checksums before decoding.

use super::{
    corrupt, io_error, read_entries, read_exact_at, row_checksum, Height, Jar, RangeInclusive,
    StaticFileError, StaticFiles, Transaction, TrustedPreallocate, MAX_BLOCK_BYTES,
};

// Sparse stretches can fit many blocks in one read. Bound both index lookahead
// and body bytes so even corrupt counts cannot size an unbounded allocation.
const MAX_BLOCKS: u32 = 256;
const MAX_ROWS: u64 = 65_536;
const TARGET_BYTES: u64 = 16 * 1024 * 1024;

/// The checked indexes and open file for one read. Planning a second batch does
/// not depend on the first batch's transaction bytes.
pub(in super::super) struct BatchPlan {
    jar: Jar,
    first: Height,
    blocks: Vec<u64>,
    offsets: Vec<u64>,
    checksums: Vec<u64>,
}

impl BatchPlan {
    /// One past the last height. Recovery callers supply an exclusive upper bound.
    pub(in super::super) fn end(&self) -> Height {
        Height(self.first.0 + (self.blocks.len() - 1) as u32)
    }

    fn byte_len(&self) -> usize {
        (self.offsets[self.offsets.len() - 1] - self.offsets[0]) as usize
    }

    /// At 128 KiB per block, a 16 MiB read holds half the 256-block limit.
    /// Use the actual bytes per block so short sparse tails stay single-reader.
    fn is_dense(&self) -> bool {
        self.byte_len() >= (self.blocks.len() - 1) * 128 * 1024
    }

    pub(in super::super) fn read(self) -> Result<BlockBatch, StaticFileError> {
        let mut data = vec![0; self.byte_len()];
        read_exact_at(&self.jar.files.data, &mut data, self.offsets[0])
            .map_err(io_error(&self.jar.files.base))?;
        Ok(BlockBatch { plan: self, data })
    }
}

/// Whole blocks from a single committed file, in height order.
pub(in super::super) struct BlockBatch {
    plan: BatchPlan,
    data: Vec<u8>,
}

impl BlockBatch {
    pub(in super::super) fn end(&self) -> Height {
        self.plan.end()
    }

    /// Verify the whole block before handing out slices. A checksum mismatch
    /// sends this block through the ordinary read path, including secondary retries.
    pub(in super::super) fn transactions(
        &self,
        height: Height,
    ) -> Option<impl ExactSizeIterator<Item = &[u8]> + '_> {
        let plan = &self.plan;
        let index = (height.0 - plan.first.0) as usize;
        let start = (plan.blocks[index] - plan.blocks[0]) as usize;
        let end = (plan.blocks[index + 1] - plan.blocks[0]) as usize;
        let rows = plan.offsets[start..=end].windows(2).map(|pair| {
            &self.data[(pair[0] - plan.offsets[0]) as usize..(pair[1] - plan.offsets[0]) as usize]
        });
        for (i, bytes) in rows.clone().enumerate() {
            if row_checksum(height.0, i as u64, (end - start) as u64, bytes)
                != plan.checksums[start + i]
            {
                return None;
            }
        }
        Some(rows)
    }
}

impl StaticFiles {
    /// Plans a prefix of the requested range without crossing a file boundary.
    pub(in super::super) fn plan_batch(
        &self,
        heights: RangeInclusive<Height>,
    ) -> Result<Option<BatchPlan>, StaticFileError> {
        if heights.is_empty() {
            return Ok(None);
        }
        let first = *heights.start();
        let Some(jar) = self.jar_for(first.0) else {
            return Ok(None);
        };
        let last = heights
            .end()
            .0
            .min(jar.config.last_block().expect("the jar contains first"));
        jar.batch(first, (last - first.0 + 1).min(MAX_BLOCKS), TARGET_BYTES)
            .map(Some)
    }
}

impl Jar {
    fn batch(self, first: Height, limit: u32, target: u64) -> Result<BatchPlan, StaticFileError> {
        let index = u64::from(first.0 - self.config.first_block);
        let mut blocks = read_entries(
            &self.files.blk,
            &self.blk_path(),
            index,
            u64::from(limit) + 1,
        )?;
        let base = blocks[0];
        let mut count = 0;
        for pair in blocks.windows(2) {
            if pair[1] <= pair[0]
                || pair[1] > self.config.rows
                || pair[1] - pair[0] > Transaction::max_allocation()
            {
                return Err(corrupt(&self.blk_path(), "invalid block row range"));
            }
            // Always permit a single valid block, even if it exceeds the batch target.
            if count > 0 && pair[1] - base > MAX_ROWS {
                break;
            }
            count += 1;
        }
        let mut offsets = read_entries(
            &self.files.off,
            &self.off_path(),
            base,
            blocks[count] - base + 1,
        )?;
        let start = offsets[0];
        let mut used = 0;
        let mut included = 0;
        for &end in &blocks[1..=count] {
            let row = (end - base) as usize;
            let block = &offsets[used..=row];
            if block.windows(2).any(|p| p[0] >= p[1])
                || offsets[row] > self.config.data_len
                || offsets[row] - offsets[used] > MAX_BLOCK_BYTES
            {
                return Err(corrupt(&self.off_path(), "invalid transaction offsets"));
            }
            if used > 0 && offsets[row] - start > target {
                break;
            }
            used = row;
            included += 1;
        }
        blocks.truncate(included + 1);
        offsets.truncate(used + 1);
        let checksums = read_entries(&self.files.sum, &self.sum_path(), base, used as u64)?;
        Ok(BatchPlan {
            jar: self,
            first,
            blocks,
            offsets,
            checksums,
        })
    }
}

/// Read the next dense batch alongside the current one. The producer forwards
/// the earlier result first, even if the second read finishes first. A failed
/// read closes the stream so replay can retry from the first missing block.
pub(in super::super) fn prefetch(
    plans: impl Iterator<Item = BatchPlan>,
    send: std::sync::mpsc::SyncSender<BlockBatch>,
) {
    use std::{cell::LazyCell, sync::mpsc::sync_channel, thread};

    thread::scope(|scope| {
        // Keep one helper for this replay, and only start it for a dense pair.
        // If the thread cannot start, leave all reads on the producer.
        let helper = LazyCell::new(|| {
            let (submit, jobs) = sync_channel::<BatchPlan>(0);
            let (reply, results) = sync_channel(0);
            thread::Builder::new()
                .name("recovery-prefetch-2".into())
                .spawn_scoped(scope, move || {
                    for job in jobs {
                        if reply.send(job.read()).is_err() {
                            break;
                        }
                    }
                })
                .ok()
                .map(|_| (submit, results))
        });
        let mut plans = plans.peekable();
        while let Some(plan) = plans.next() {
            let second = if plan.is_dense() && plans.peek().is_some_and(BatchPlan::is_dense) {
                helper.as_ref()
            } else {
                None
            };
            if let Some((submit, _)) = second {
                let next = plans.next().expect("peeked a second batch");
                if submit.send(next).is_err() {
                    return;
                }
            }

            let Ok(batch) = plan.read() else { return };
            if send.send(batch).is_err() {
                return;
            }
            if let Some((_, results)) = second {
                let Ok(Ok(batch)) = results.recv() else {
                    return;
                };
                if send.send(batch).is_err() {
                    return;
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::service::finalized_state::RawBytes;

    #[test]
    fn byte_budget_keeps_whole_blocks_and_stops_at_the_file_boundary() {
        let dir = tempfile::tempdir().unwrap();
        let files = StaticFiles::open(dir.path().to_owned(), true, 1_000).unwrap();
        files.repair().unwrap();
        let blocks: Vec<_> = (997..1002)
            .map(|h| {
                let len = if h == 999 { 20 } else { 3 };
                (
                    Height(h),
                    vec![
                        RawBytes::new_raw_bytes(vec![1; len]),
                        RawBytes::new_raw_bytes(vec![2]),
                    ],
                )
            })
            .collect();
        files.append_blocks(&blocks).unwrap();
        let jar = files.jar_for(997).unwrap();
        let small = jar
            .clone()
            .batch(Height(997), 3, 8)
            .unwrap()
            .read()
            .unwrap();
        assert_eq!(small.end(), Height(999));
        assert_eq!(small.data.len(), 8);
        assert_eq!(
            small.transactions(Height(998)).unwrap().collect::<Vec<_>>(),
            [&[1, 1, 1][..], &[2][..]]
        );
        let large = jar.batch(Height(999), 1, 8).unwrap().read().unwrap();
        assert_eq!(large.end(), Height(1000));
        assert_eq!(large.data.len(), 21);
        let first = files
            .plan_batch(Height(998)..=Height(1001))
            .unwrap()
            .unwrap();
        assert_eq!(first.end(), Height(1000));
        let second = files
            .plan_batch(first.end()..=Height(1000))
            .unwrap()
            .unwrap();
        assert_eq!(second.end(), Height(1001));
    }

    /// The next two reads can overlap, but the consumer always sees a checked
    /// prefix. In particular, it must not hang if it stops before the reply.
    #[test]
    fn prefetch_switches_density_and_preserves_the_prefix_on_read_failure() {
        use std::sync::mpsc::sync_channel;

        let dir = tempfile::tempdir().unwrap();
        let files = StaticFiles::open(dir.path().to_owned(), true, 1_000).unwrap();
        files.repair().unwrap();
        let dense = 128 * 1024;
        let lengths = [dense - 1, dense, dense, 1, dense, dense, dense];
        let blocks: Vec<_> = lengths
            .iter()
            .enumerate()
            .map(|(h, &n)| {
                (
                    Height(h as u32),
                    vec![RawBytes::new_raw_bytes(vec![h as u8; n])],
                )
            })
            .collect();
        files.append_blocks(&blocks).unwrap();
        let plans = || (0..7).map(|h| files.plan_batch(Height(h)..=Height(h)).unwrap().unwrap());
        assert_eq!(
            plans().map(|plan| plan.is_dense()).collect::<Vec<_>>(),
            [false, true, true, false, true, true, true]
        );
        // Two blocks with almost 256 KiB in total still fall below the
        // per-block threshold. The next two blocks meet it exactly.
        assert!(!files
            .plan_batch(Height(0)..=Height(1))
            .unwrap()
            .unwrap()
            .is_dense());
        assert!(files
            .plan_batch(Height(1)..=Height(2))
            .unwrap()
            .unwrap()
            .is_dense());

        let read = || {
            let (send, receive) = sync_channel(7);
            prefetch(plans(), send);
            receive
                .into_iter()
                .map(|batch| {
                    let height = batch.plan.first;
                    assert_eq!(
                        batch.transactions(height).unwrap().next().unwrap(),
                        blocks[height.0 as usize].1[0].raw_bytes()
                    );
                    height
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(read(), (0..7).map(Height).collect::<Vec<_>>());

        let (send, receive) = sync_channel(0);
        drop(receive);
        prefetch(plans().skip(1), send);

        // Simulate a file becoming unavailable after planning. First fail the
        // helper's read and then the primary read of the same pair.
        let jar = files.jar_for(0).unwrap();
        let data = std::fs::OpenOptions::new()
            .write(true)
            .open(&jar.files.base)
            .unwrap();
        for keep in [5, 4] {
            data.set_len(lengths[..keep].iter().sum::<usize>() as u64)
                .unwrap();
            assert_eq!(read(), (0..keep as u32).map(Height).collect::<Vec<_>>());
        }
    }
}

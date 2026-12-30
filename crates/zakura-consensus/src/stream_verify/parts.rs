//! Speculate on equal transaction lengths in private Plain blocks.
//!
//! The division predicts boundaries only. Each bounded deserializer must consume
//! exactly its slice. Finish checks every source against the final stripe set and
//! restores the wire order before the canonical verifier sees the transactions.

use std::{collections::VecDeque, sync::Arc};

use super::{StreamBlockCoding, UnminedTx};

/// A batch of 512 spends gives each of 16 workers one 32-transaction task.
pub(super) const TARGET_BATCH: usize = 512;

/// Two full waves keep the workers busy without growing one task to the entire block.
pub(super) const MAX_CHUNK: usize = 2 * TARGET_BATCH;

/// Bound the extra indexing to at most 62,500 transactions in a 256 MB body.
const MIN_WIDTH: usize = 4096;

pub(super) struct ParseBatch {
    pub(super) parts: Vec<Arc<[u8]>>,
    pub(super) ranges: Vec<(usize, usize)>,
    /// Nonempty for source batches only. Keep each position with its parsed transaction.
    pub(super) ordinals: Vec<usize>,
}

pub(super) struct SourcePlan {
    width: usize,
    part_bytes: usize,
    body_bytes: usize,
    sources: Vec<Option<Arc<[u8]>>>,
    present: usize,
    ready: VecDeque<usize>,
    completed: Vec<usize>,
    pub(super) peer_sources: usize,
}

impl SourcePlan {
    /// Each transaction can cross at most one part boundary.
    pub(super) fn new(coding: StreamBlockCoding) -> Option<Self> {
        let count = coding.tx_count.checked_sub(1)?;
        let width = coding.body_bytes.checked_div(count)?;
        if width < MIN_WIDTH || width > coding.part_bytes || width * count != coding.body_bytes {
            return None;
        }
        Some(Self {
            width,
            part_bytes: coding.part_bytes,
            body_bytes: coding.body_bytes,
            sources: vec![None; coding.body_bytes.div_ceil(coding.part_bytes)],
            present: 0,
            ready: VecDeque::with_capacity(count),
            completed: Vec::with_capacity(count),
            peer_sources: 0,
        })
    }

    pub(super) fn peer_source(&mut self, index: usize, bytes: Arc<[u8]>) -> bool {
        self.peer_sources += 1;
        self.record(index, bytes)
    }

    /// A transaction becomes ready exactly once, when its last part arrives.
    fn record(&mut self, index: usize, bytes: Arc<[u8]>) -> bool {
        let Some(source) = self.sources.get_mut(index) else {
            return false;
        };
        if bytes.len() != self.part_bytes {
            return false;
        }
        if let Some(previous) = source {
            return Arc::ptr_eq(previous, &bytes) || *previous == bytes;
        }
        *source = Some(bytes);
        self.present += 1;
        let start = index * self.part_bytes;
        let end = (start + self.part_bytes).min(self.body_bytes);
        for ordinal in start / self.width..end.div_ceil(self.width) {
            let first = ordinal * self.width / self.part_bytes;
            let last = ((ordinal + 1) * self.width - 1) / self.part_bytes;
            if self.sources[first].is_some() && self.sources[last].is_some() {
                self.ready.push_back(ordinal);
            }
        }
        true
    }

    /// Start the last quarter on the finish pool while delivery continues.
    pub(super) fn drain_ready(&self) -> bool {
        self.present >= self.sources.len() - self.sources.len() / 4
    }

    /// Final stripes include zero padding. The caller validates that padding separately.
    pub(super) fn stripe(&mut self, stripe: usize, parts: Vec<Arc<[u8]>>) -> bool {
        let start = stripe * parts.len();
        for (index, bytes) in (start..self.sources.len()).zip(parts) {
            if !self.record(index, bytes) {
                return false;
            }
        }
        true
    }

    pub(super) fn batch(&mut self, finish: bool, chunks: bool) -> Option<ParseBatch> {
        if self.ready.is_empty() || (!finish && self.ready.len() < TARGET_BATCH) {
            return None;
        }
        let count = if chunks {
            self.ready.len().min(MAX_CHUNK)
        } else {
            self.ready.len()
        };
        let mut batch = ParseBatch {
            parts: Vec::with_capacity(count * 2),
            ranges: Vec::with_capacity(count),
            ordinals: self.ready.drain(..count).collect(),
        };
        for &ordinal in &batch.ordinals {
            let start = ordinal * self.width;
            let first = start / self.part_bytes;
            let last = (start + self.width - 1) / self.part_bytes;
            let offset = batch.parts.len() * self.part_bytes + start % self.part_bytes;
            batch.ranges.push((offset, self.width));
            for source in &self.sources[first..=last] {
                batch.parts.push(source.clone().expect("both parts ready"));
            }
        }
        Some(batch)
    }

    /// The coordinator appends transactions in completion order.
    pub(super) fn complete(&mut self, ordinals: Vec<usize>) {
        self.completed.extend(ordinals);
    }

    /// Move each result to its original position without copying transactions.
    /// Fail closed on duplicate, out-of-range or missing positions.
    pub(super) fn restore_order(self, txs: &mut [UnminedTx]) -> bool {
        let mut order = self.completed;
        if order.len() != txs.len() {
            return false;
        }
        for i in 0..order.len() {
            while order[i] != i {
                let target = order[i];
                if target >= order.len() || order[target] == target {
                    return false;
                }
                order.swap(i, target);
                txs.swap(i, target);
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drain_counts_unique_usable_sources_only() {
        let mut plan = SourcePlan::new(StreamBlockCoding {
            stripes: 3,
            k: 3,
            part_bytes: MIN_WIDTH,
            body_bytes: 8 * MIN_WIDTH,
            tx_count: 9,
            max_block_bytes: 256_000_000,
        })
        .unwrap();
        let bytes: Arc<[u8]> = vec![0; MIN_WIDTH].into();
        assert!(plan.stripe(2, vec![bytes.clone(); 3]));
        assert!(plan.stripe(0, vec![bytes.clone(); 3]));
        for _ in 0..10 {
            assert!(plan.peer_source(0, bytes.clone()));
        }
        assert!(!plan.peer_source(8, bytes.clone()));
        assert!(!plan.peer_source(4, Arc::from([0; 1])));
        assert!(!plan.peer_source(0, vec![1; MIN_WIDTH].into()));
        assert!(!plan.drain_ready());
        assert!(plan.peer_source(5, bytes));
        assert!(plan.drain_ready());
    }

    #[test]
    fn bounded_chunks_keep_ready_positions_until_the_next_slot_or_finish() {
        let count = 2 * MAX_CHUNK + 1;
        let coding = StreamBlockCoding {
            stripes: 1,
            k: count,
            part_bytes: MIN_WIDTH,
            body_bytes: count * MIN_WIDTH,
            tx_count: count + 1,
            max_block_bytes: 256_000_000,
        };
        let mut plan = SourcePlan::new(coding).unwrap();
        let bytes: Arc<[u8]> = vec![0; MIN_WIDTH].into();
        for i in (0..count).rev() {
            assert!(plan.peer_source(i, bytes.clone()));
        }
        for i in 0..2 {
            let batch = plan.batch(false, true).unwrap();
            assert_eq!(batch.parts.len(), MAX_CHUNK);
            assert_eq!(batch.ranges.len(), MAX_CHUNK);
            assert_eq!(batch.ordinals[0], count - 1 - i * MAX_CHUNK);
        }
        assert!(plan.batch(false, true).is_none());
        assert_eq!(plan.batch(true, true).unwrap().ordinals, vec![0]);
        assert!(plan.batch(true, true).is_none());
    }
}

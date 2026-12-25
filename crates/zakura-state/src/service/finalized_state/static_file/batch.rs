//! Reads the transactions of adjacent blocks together, for scans over many blocks.

use std::ops::RangeInclusive;

use zakura_chain::{
    block::{Height, MAX_BLOCK_BYTES},
    serialization::TrustedPreallocate,
    transaction::Transaction,
};

use super::{corrupt, io_error, read_entries, read_exact_at, row_checksum};
use super::{Jar, StaticFileError, StaticFiles};

/// How much one [`BlockBatch`] holds. It always holds at least one block.
#[derive(Clone, Copy, Debug)]
pub(in super::super) struct BatchLimits {
    /// The most blocks. This is what ends a batch of blocks with few transactions.
    pub(in super::super) blocks: u32,
    /// The most transactions, unless the first block alone has more.
    pub(in super::super) transactions: u64,
    /// The most bytes of transactions, unless the first block alone has more.
    pub(in super::super) bytes: u64,
}

impl BatchLimits {
    /// No block is larger than the byte limit or has more transactions than the transaction limit. So
    /// a batch takes at most 16 MiB for the transactions, and 1 MiB for their offsets and checksums. Blocks
    /// are at most 2 MB, so 16 MiB are at least eight blocks, one for each decoding thread. 256
    /// small blocks are enough work to share between the threads.
    pub(in super::super) const DEFAULT: Self = Self {
        blocks: 256,
        transactions: 65_536,
        bytes: 16 * 1024 * 1024,
    };
}

/// The transactions of adjacent whole blocks from one static file.
#[derive(Debug)]
pub(in super::super) struct BlockBatch {
    first: Height,
    /// The index in `offsets` where each block starts, and where the last one ends.
    block_starts: Vec<usize>,
    /// Where each transaction starts in `data`, and where the last one ends.
    offsets: Vec<usize>,
    /// The stored checksum of each transaction.
    checksums: Vec<u64>,
    data: Vec<u8>,
}

impl BlockBatch {
    /// Returns the first block, and then every later one.
    pub(in super::super) fn heights(&self) -> impl Iterator<Item = Height> {
        (self.first.0..self.end().0).map(Height)
    }

    /// Returns the height after the last block.
    pub(in super::super) fn end(&self) -> Height {
        // A batch has at most `BatchLimits::blocks` blocks, and that is a `u32`.
        Height(self.first.0 + (self.block_starts.len() - 1) as u32)
    }

    /// Returns the transactions of the block at `height`, or `None` if the block is not in this batch,
    /// or if one of its transactions does not have its stored checksum.
    pub(in super::super) fn transactions(&self, height: Height) -> Option<Vec<&[u8]>> {
        let block = usize::try_from(height.0.checked_sub(self.first.0)?).ok()?;
        let (start, end) = (
            *self.block_starts.get(block)?,
            *self.block_starts.get(block + 1)?,
        );
        // A `usize` has at most 64 bits on every supported target, so these casts keep the value.
        let count = (end - start) as u64;

        self.offsets[start..=end]
            .windows(2)
            .zip(&self.checksums[start..end])
            .zip(0..)
            .map(|((pair, checksum), index)| {
                let transaction = &self.data[pair[0]..pair[1]];
                (row_checksum(height.0, index, count, transaction) == *checksum)
                    .then_some(transaction)
            })
            .collect()
    }
}

impl StaticFiles {
    /// Reads the first blocks of `heights`, as many as fit in `limits` and are in the same static file.
    /// Returns `None` if the first block is not in a static file.
    ///
    /// This checks the positions of the transactions, and [`BlockBatch::transactions`] checks their
    /// bytes. So several threads can share the slower check.
    pub(in super::super) fn read_batch(
        &self,
        heights: RangeInclusive<Height>,
        limits: BatchLimits,
    ) -> Result<Option<BlockBatch>, StaticFileError> {
        if heights.is_empty() {
            return Ok(None);
        }
        let (first, last) = (heights.start().0, heights.end().0);
        let Some(jar) = self.jar_for(first) else {
            return Ok(None);
        };
        let last = jar.config.last_block().map_or(first, |end| end.min(last));
        // The jar has `first`, so `last` is not below it.
        let blocks = (last - first).saturating_add(1).min(limits.blocks.max(1));
        jar.read_batch(first, blocks, limits).map(Some)
    }
}

impl Jar {
    /// Reads up to `blocks` committed blocks from `first`, as many as fit in `limits`.
    fn read_batch(
        &self,
        first: u32,
        blocks: u32,
        limits: BatchLimits,
    ) -> Result<BlockBatch, StaticFileError> {
        // The first transaction row of each block, and the end of the last one.
        let index = u64::from(first - self.config.first_block);
        let mut rows = read_entries(
            &self.files.blk,
            &self.blk_path(),
            index,
            u64::from(blocks) + 1,
        )?;
        let is_damaged = |pair: &[u64]| {
            pair[0] >= pair[1]
                || pair[1] > self.config.rows
                || pair[1] - pair[0] > Transaction::max_allocation()
        };
        if rows.windows(2).any(is_damaged) {
            return Err(corrupt(&self.blk_path(), "a block has impossible rows"));
        }
        rows.truncate(blocks_within(&rows, limits.transactions) + 1);
        let first_row = rows[0];
        let count = rows[rows.len() - 1] - first_row;

        let mut offsets = read_entries(&self.files.off, &self.off_path(), first_row, count + 1)?;
        // Every transaction has bytes, so offsets strictly increase.
        if offsets.windows(2).any(|pair| pair[0] >= pair[1])
            || offsets[offsets.len() - 1] > self.config.data_len
        {
            return Err(corrupt(&self.off_path(), "impossible transaction offsets"));
        }
        let mut block_starts = relative_to_first(&rows);
        let block_offsets: Vec<_> = block_starts.iter().map(|start| offsets[*start]).collect();
        if block_offsets
            .windows(2)
            .any(|pair| pair[1] - pair[0] > MAX_BLOCK_BYTES)
        {
            return Err(corrupt(&self.off_path(), "a block is too large"));
        }
        block_starts.truncate(blocks_within(&block_offsets, limits.bytes) + 1);
        let transactions = block_starts[block_starts.len() - 1];
        offsets.truncate(transactions + 1);

        let first_offset = offsets[0];
        let offsets = relative_to_first(&offsets);
        let mut data = vec![0; offsets[transactions]];
        read_exact_at(&self.files.data, &mut data, first_offset)
            .map_err(io_error(&self.files.base))?;
        // A `usize` has at most 64 bits on every supported target, so this cast keeps the value.
        let transactions = transactions as u64;
        let checksums = read_entries(&self.files.sum, &self.sum_path(), first_row, transactions)?;

        Ok(BlockBatch {
            first: Height(first),
            block_starts,
            offsets,
            checksums,
            data,
        })
    }
}

/// Returns how many of the first blocks fit in `limit`, but at least one. The increasing `positions` are
/// where each block starts, and where the last one ends.
fn blocks_within(positions: &[u64], limit: u64) -> usize {
    let fitting = positions.partition_point(|position| position - positions[0] <= limit);
    // The start of the first block always fits, and is not the end of a block.
    (fitting - 1).max(1)
}

/// Returns how far each of the increasing `positions` is from the first one.
fn relative_to_first(positions: &[u64]) -> Vec<usize> {
    positions
        .iter()
        // Callers pass the rows or bytes of one batch. The checks above bound them far below `u32::MAX`,
        // so this cast keeps the value.
        .map(|position| (position - positions[0]) as usize)
        .collect()
}

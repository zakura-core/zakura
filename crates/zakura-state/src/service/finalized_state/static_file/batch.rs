//! Reads the transactions of adjacent blocks together, for scans over many blocks.

use std::ops::RangeInclusive;

use zakura_chain::{
    block::{merkle, Height, MAX_BLOCK_BYTES},
    recovery_tree::RecoveryLeaves,
    serialization::{SerializationError, TrustedPreallocate},
    transaction::Transaction,
};

use super::{
    corrupt, io_error, read_entries, read_exact_at, row_checksum, Jar, StaticFileError, StaticFiles,
};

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

/// The validated positions of complete blocks in a single open jar.
/// Separating the indexes from the read keeps both readers on the same bounds.
#[derive(Debug)]
pub(in super::super) struct BatchPlan {
    jar: Jar,
    first: Height,
    /// The row of the first transaction in the checksum file.
    first_row: u64,
    /// The index in `offsets` where each block starts, and where the last one ends.
    block_starts: Vec<usize>,
    /// Where each transaction starts in the data file, and where the last one ends.
    offsets: Vec<u64>,
}

impl BatchPlan {
    /// Returns the height after the last block.
    pub(in super::super) fn end(&self) -> Height {
        // A batch has at most `BatchLimits::blocks` blocks, and that is a `u32`.
        Height(self.first.0 + (self.block_starts.len() - 1) as u32)
    }

    /// Returns how many bytes the transactions take in the data file.
    fn byte_len(&self) -> usize {
        self.buffer_index(self.offsets[self.offsets.len() - 1])
    }

    /// Returns where the file `offset` is in a buffer that holds the batch.
    fn buffer_index(&self, offset: u64) -> usize {
        // The plan holds at most `BatchLimits::bytes`, or one block, and its offsets increase.
        // Both limits are far below `u32::MAX`, so this cast keeps the value.
        (offset - self.offsets[0]) as usize
    }

    /// Returns the index in `offsets` of the first transaction of the block at `height`, and the
    /// bytes of each of its transactions in `data`, or `None` if the block is not in this batch.
    fn rows<'a>(
        &'a self,
        height: Height,
        data: &'a [u8],
    ) -> Option<(usize, impl ExactSizeIterator<Item = &'a [u8]> + 'a)> {
        let block = usize::try_from(height.0.checked_sub(self.first.0)?).ok()?;
        let start = *self.block_starts.get(block)?;
        let end = *self.block_starts.get(block + 1)?;
        let rows = self.offsets[start..=end]
            .windows(2)
            .map(move |pair| &data[self.buffer_index(pair[0])..self.buffer_index(pair[1])]);
        Some((start, rows))
    }

    /// Reads every byte of the batch, and the checksum of each transaction.
    fn read(self) -> Result<BlockBatch, StaticFileError> {
        let mut data = vec![0; self.byte_len()];
        let jar = &self.jar;
        read_exact_at(&jar.files.data, &mut data, self.offsets[0])
            .map_err(io_error(&jar.files.base))?;
        let checksums = read_entries(
            &jar.files.sum,
            &jar.sum_path(),
            self.first_row,
            // A `usize` has at most 64 bits on every supported target, so this cast keeps the value.
            (self.offsets.len() - 1) as u64,
        )?;
        Ok(BlockBatch {
            plan: self,
            checksums,
            data,
        })
    }

    /// Reads the batch without its large proofs and signatures, which stay zero.
    ///
    /// This opens the data file again, so the advice for sparse reads stays off the handle that
    /// the node shares. The read fails if another file has taken the path since the plan was made,
    /// because the planned positions are only valid in the planned file.
    pub(in super::super) fn read_effects(self) -> Result<EffectBatch, StaticFileError> {
        let files = &self.jar.files;
        let path = &files.base;
        let file = super::open_regular_file(path, false).map_err(io_error(path))?;
        #[cfg(unix)]
        check_same_file(&files.data, &file).map_err(io_error(path))?;
        let mut data = vec![0; self.byte_len()];
        super::effects::read(&file, &self.offsets, &mut data).map_err(io_error(path))?;
        Ok(EffectBatch { plan: self, data })
    }
}

/// Returns an error unless `reopened` is the file that `planned` has open.
///
/// Other systems have no stable way to compare two open files. There the header check still
/// rejects the rows of a file that took the place of the planned one.
#[cfg(unix)]
fn check_same_file(planned: &std::fs::File, reopened: &std::fs::File) -> std::io::Result<()> {
    use std::os::unix::fs::MetadataExt;

    let (planned, reopened) = (planned.metadata()?, reopened.metadata()?);
    if (planned.dev(), planned.ino()) == (reopened.dev(), reopened.ino()) {
        return Ok(());
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        "another file took the place of the planned static file",
    ))
}

/// Full transaction bytes. Each row must match its checksum.
#[derive(Debug)]
pub(in super::super) struct BlockBatch {
    plan: BatchPlan,
    checksums: Vec<u64>,
    data: Vec<u8>,
}

impl BlockBatch {
    /// Returns the height of the first block.
    pub(in super::super) fn first(&self) -> Height {
        self.plan.first
    }

    /// Returns the first block, and then every later one.
    pub(in super::super) fn heights(&self) -> impl Iterator<Item = Height> {
        (self.first().0..self.end().0).map(Height)
    }

    /// Returns the height after the last block.
    pub(in super::super) fn end(&self) -> Height {
        self.plan.end()
    }

    /// Returns the transactions of the block at `height`, or `None` if the block is not in this batch,
    /// or if one of its transactions does not have its stored checksum.
    pub(in super::super) fn transactions(&self, height: Height) -> Option<Vec<&[u8]>> {
        let (start, rows) = self.plan.rows(height, &self.data)?;
        // A `usize` has at most 64 bits on every supported target, so these casts keep the value.
        let count = rows.len() as u64;
        rows.enumerate()
            .map(|(index, bytes)| {
                (row_checksum(height.0, index as u64, count, bytes)
                    == self.checksums[start + index])
                    .then_some(bytes)
            })
            .collect()
    }
}

/// Skipped authorization ranges leave holes. Only release verified recovery leaves.
pub(in super::super) struct EffectBatch {
    plan: BatchPlan,
    data: Vec<u8>,
}
impl EffectBatch {
    /// Returns the height of the first block.
    pub(in super::super) fn first(&self) -> Height {
        self.plan.first
    }

    /// Returns the height after the last block.
    pub(in super::super) fn end(&self) -> Height {
        self.plan.end()
    }

    /// Returns the notes of the block at `height`, after checking its transactions against `root`,
    /// the transaction root of its header.
    pub(in super::super) fn verified_leaves(
        &self,
        height: Height,
        root: merkle::Root,
    ) -> Result<RecoveryLeaves, SerializationError> {
        let (_, rows) = self
            .plan
            .rows(height, &self.data)
            .ok_or(SerializationError::Parse("block outside recovery batch"))?;
        RecoveryLeaves::from_finalized_block(root, rows)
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
        self.plan_batch(heights, limits)?
            .map(BatchPlan::read)
            .transpose()
    }

    pub(in super::super) fn plan_batch(
        &self,
        heights: RangeInclusive<Height>,
        limits: BatchLimits,
    ) -> Result<Option<BatchPlan>, StaticFileError> {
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
        jar.plan_batch(first, blocks, limits).map(Some)
    }
}

impl Jar {
    /// Plans up to `blocks` committed blocks from `first`, as many as fit in `limits`.
    fn plan_batch(
        self,
        first: u32,
        blocks: u32,
        limits: BatchLimits,
    ) -> Result<BatchPlan, StaticFileError> {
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

        Ok(BatchPlan {
            jar: self,
            first: Height(first),
            first_row,
            block_starts,
            offsets,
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

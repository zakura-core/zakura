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

/// Whole blocks from a single committed file, in height order.
pub(in super::super) struct BlockBatch {
    first: Height,
    blocks: Vec<u64>,
    offsets: Vec<u64>,
    checksums: Vec<u64>,
    data: Vec<u8>,
}

impl BlockBatch {
    /// One past the last height. Recovery callers supply an exclusive upper bound.
    pub(in super::super) fn end(&self) -> Height {
        Height(self.first.0 + (self.blocks.len() - 1) as u32)
    }

    /// Verify the whole block before handing out slices. A checksum mismatch
    /// sends this block through the ordinary read path, including secondary retries.
    pub(in super::super) fn transactions(
        &self,
        height: Height,
    ) -> Option<impl ExactSizeIterator<Item = &[u8]> + '_> {
        let index = (height.0 - self.first.0) as usize;
        let start = (self.blocks[index] - self.blocks[0]) as usize;
        let end = (self.blocks[index + 1] - self.blocks[0]) as usize;
        let rows = self.offsets[start..=end].windows(2).map(|pair| {
            &self.data[(pair[0] - self.offsets[0]) as usize..(pair[1] - self.offsets[0]) as usize]
        });
        for (i, bytes) in rows.clone().enumerate() {
            if row_checksum(height.0, i as u64, (end - start) as u64, bytes)
                != self.checksums[start + i]
            {
                return None;
            }
        }
        Some(rows)
    }
}

impl StaticFiles {
    /// Reads a prefix of the requested range without crossing a file boundary.
    pub(in super::super) fn block_batch(
        &self,
        heights: RangeInclusive<Height>,
    ) -> Result<Option<BlockBatch>, StaticFileError> {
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
    fn batch(&self, first: Height, limit: u32, target: u64) -> Result<BlockBatch, StaticFileError> {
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
        let mut data = vec![0; (offsets[used] - start) as usize];
        read_exact_at(&self.files.data, &mut data, start).map_err(io_error(&self.files.base))?;
        let checksums = read_entries(&self.files.sum, &self.sum_path(), base, used as u64)?;
        Ok(BlockBatch {
            first,
            blocks,
            offsets,
            checksums,
            data,
        })
    }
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
        let small = jar.batch(Height(997), 3, 8).unwrap();
        assert_eq!(small.end(), Height(999));
        assert_eq!(small.data.len(), 8);
        assert_eq!(
            small.transactions(Height(998)).unwrap().collect::<Vec<_>>(),
            [&[1, 1, 1][..], &[2][..]]
        );
        let large = jar.batch(Height(999), 1, 8).unwrap();
        assert_eq!(large.end(), Height(1000));
        assert_eq!(large.data.len(), 21);
        let first = files
            .block_batch(Height(998)..=Height(1001))
            .unwrap()
            .unwrap();
        assert_eq!(first.end(), Height(1000));
        let second = files
            .block_batch(first.end()..=Height(1000))
            .unwrap()
            .unwrap();
        assert_eq!(second.end(), Height(1001));
    }
}

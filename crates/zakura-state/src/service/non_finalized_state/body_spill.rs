//! Witness-stripping flat-file spill store for non-finalized blocks past
//! [`NON_FINALIZED_IN_MEMORY_BODY_DEPTH`].
//!
//! At 128 MB/block (97.5% PQ unlock scripts), retaining 1,000 decoded blocks in
//! `NonFinalizedState` requires ~128 GiB of RAM and guarantees OOM on 16 GiB hosts.
//! Once a block passes semantic and contextual validation, consensus never re-reads
//! its unlock scripts during normal tip progression, UTXO/nullifier validation, or
//! reorgs — only `block_sync`, RPC `getblock`/`getrawtransaction`, backup, and
//! finalization need the raw body.
//!
//! This module retains full decoded [`BlockHandle`]s in RAM for tip-adjacent
//! blocks and spills older blocks asynchronously to append-only rotating flat files,
//! serving concurrent readers lock-free via positioned `pread` (`FileExt::read_exact_at`)
//! with zero `WriteBlockWorkerTask` contention.
//!
//! # Failures
//!
//! A body that can't be written stays in memory, and the spill thread tries it again with the
//! next block. So a full disk costs memory but no blocks.
//!
//! A spill file has the only copy of a spilled body. Reading a body that is unreadable or
//! damaged panics, like a failed database read.

use std::{
    collections::VecDeque,
    fs::File,
    io,
    ops::Range,
    path::{Path, PathBuf},
    sync::{mpsc, Arc, OnceLock, RwLock, Weak},
};

#[cfg(unix)]
use std::os::unix::fs::FileExt;
#[cfg(windows)]
use std::os::windows::fs::FileExt;

use rayon::prelude::*;

use zakura_chain::{
    block::{Block, BlockRef},
    common::TempFile,
    ironwood, orchard, sapling,
    serialization::{CompactSizeMessage, ZcashDeserialize, ZcashSerialize},
    sprout,
    transaction::Transaction,
};
use zakura_node_services::block_memory::{BlockHandle, TransactionHandle};

use crate::service::check::utxo::{
    check_transaction_ranges, transactions_in, TRANSACTIONS_PER_TASK,
};

#[cfg(test)]
mod tests;

/// Number of tip-adjacent blocks per chain whose full decoded bodies remain resident in RAM.
/// Older blocks spill to flat files so non-finalized RSS stays bounded across deep chains.
///
/// At all private caps, the recent bodies hold at most 1,024,000,000 serialized bytes.
pub(crate) const NON_FINALIZED_IN_MEMORY_BODY_DEPTH: u32 =
    match zakura_chain::block::MAX_BLOCK_BYTES {
        256_000_000 => 4,
        128_000_000 => 8,
        _ => 16,
    };

/// Rotate to a fresh spill segment file after this many spilled bytes (or blocks), because a
/// segment keeps its disk space until every chain drops all of its blocks.
const MAX_SEGMENT_BYTES: u64 = 512 * 1024 * 1024;
const MAX_SEGMENT_BLOCKS: usize = 16;

const SPILL_CHECKSUM_PERSONALIZATION: &[u8; 16] = b"ZakuraNFSpill001";

/// The parts of a block's shielded data that a chain needs after it adds the block.
///
/// A chain keeps them in memory, so it can revert or finalize a spilled block without reading
/// its body.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct BlockShieldedNullifiers {
    /// Is there a JoinSplit or a Sapling, Orchard or Ironwood bundle in this block?
    ///
    /// Every note commitment and nullifier belongs to one of them, so a block without them
    /// changes no note commitment tree and no nullifier set.
    pub(crate) has_shielded_data: bool,
    pub(crate) sprout: Vec<sprout::Nullifier>,
    pub(crate) sapling: Vec<sapling::Nullifier>,
    pub(crate) orchard: Vec<orchard::Nullifier>,
    pub(crate) ironwood: Vec<ironwood::Nullifier>,
}

impl BlockShieldedNullifiers {
    /// Returns the shielded data of `block`, and the total size of its serialized transactions.
    ///
    /// The state calls this while it commits the block. So it visits each transaction once, and
    /// reads a large block in parallel.
    pub(crate) fn from_block_with_transactions_size(block: &BlockRef) -> (Self, usize) {
        let ranges = check_transaction_ranges(block.transactions().len(), |range| {
            let (mut shielded, mut size) = (Self::default(), 0);
            for (_, tx) in transactions_in(block, range) {
                shielded.add_transaction(tx);
                size += tx.zcash_serialized_size();
            }
            (shielded, size)
        });
        ranges
            .into_iter()
            .reduce(|(shielded, size), (next, next_size)| {
                (shielded.followed_by(next), size + next_size)
            })
            .unwrap_or_default()
    }

    fn add_transaction(&mut self, tx: &Transaction) {
        use zakura_chain::shielded_pool::ShieldedPool::{Ironwood, Orchard, Sapling};
        if tx.has_sprout_joinsplit_data()
            || tx.uses_shielded_pool(Sapling)
            || tx.uses_shielded_pool(Orchard)
            || tx.uses_shielded_pool(Ironwood)
        {
            self.has_shielded_data = true;
            self.sprout.extend(tx.sprout_nullifiers());
            self.sapling.extend(tx.sapling_nullifiers());
            self.orchard.extend(tx.orchard_nullifiers());
            self.ironwood.extend(tx.ironwood_nullifiers());
        }
    }

    /// Returns the shielded data of these transactions and then `next`'s, in block order.
    fn followed_by(mut self, next: Self) -> Self {
        self.has_shielded_data |= next.has_shielded_data;
        self.sprout.extend(next.sprout);
        self.sapling.extend(next.sapling);
        self.orchard.extend(next.orchard);
        self.ironwood.extend(next.ironwood);
        self
    }
}

/// Consecutive bytes of a spilled block that are read and checked together.
#[derive(Debug)]
struct SpillRecord {
    /// The end of this record in the serialized block. It starts where the previous one ends.
    end: u32,
    checksum: u32,
}

impl SpillRecord {
    fn check(&self, bytes: &[u8]) -> io::Result<()> {
        if self.checksum == checksum(bytes) {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "the bytes of a spilled block don't match their checksum",
            ))
        }
    }
}

/// Immutable flat-file descriptor for one spilled non-finalized block.
///
/// Multiple reader threads concurrently call `FileExt::read_exact_at` (`pread`) on `file`
/// with zero userspace locks and zero file-offset mutation.
#[derive(Debug)]
pub(crate) struct SpilledBlockBody {
    file: Arc<File>,
    block_offset: u64,
    /// The header and the transaction count, then each transaction. So reading one transaction
    /// (~8 KiB) doesn't read the rest of the block (128 MiB).
    records: Box<[SpillRecord]>,
}

#[cold]
fn spill_read_failure<T>(error: io::Error) -> T {
    tracing::error!(%error, "Cannot read a non-finalized block from temporary storage. Check the state disk and restart zakurad to fetch recent blocks again.");
    panic!("failed to read a spilled block: {error}")
}

impl SpilledBlockBody {
    pub(crate) fn serialized_size(&self) -> usize {
        self.record_range(self.records.len() - 1).end
    }

    /// Returns the position of record `index` in the serialized block.
    fn record_range(&self, index: usize) -> Range<usize> {
        // `u32` fits in `usize` on every supported platform.
        let end = |index: usize| self.records[index].end as usize;
        index.checked_sub(1).map_or(0, end)..end(index)
    }

    /// Reads the exact consensus-serialized block bytes concurrently via lock-free `pread`,
    /// and checks them.
    pub(crate) fn read_raw_block(&self) -> io::Result<Vec<u8>> {
        let mut buf = vec![0u8; self.serialized_size()];
        read_exact_at(&self.file, &mut buf, self.block_offset)?;
        self.records
            .par_iter()
            .enumerate()
            .with_min_len(TRANSACTIONS_PER_TASK)
            .try_for_each(|(index, record)| record.check(&buf[self.record_range(index)]))?;
        Ok(buf)
    }

    /// Reads and decodes the full block concurrently via lock-free `pread`.
    fn read_block(&self) -> io::Result<Block> {
        let raw = self.read_raw_block()?;
        Block::zcash_deserialize(&raw[..])
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))
    }

    /// Reads and decodes the full block, like [`Self::read_block`].
    ///
    /// # Panics
    ///
    /// If the file can't be read, or its bytes changed. The file has the only copy of the
    /// block, so this is as serious as a failed database read.
    pub(crate) fn load_block(&self) -> Block {
        self.read_block().unwrap_or_else(spill_read_failure)
    }

    /// Reads, checks and decodes ONLY transaction `tx_index` via a single positioned `pread`,
    /// avoiding reading or decoding the rest of a 32–128 MB block.
    pub(crate) fn read_transaction(&self, tx_index: usize) -> io::Result<Option<Transaction>> {
        // The first record holds the header.
        let index = tx_index + 1;
        let Some(record) = self.records.get(index) else {
            return Ok(None);
        };
        let range = self.record_range(index);
        let mut buf = vec![0u8; range.len()];
        // `usize` fits in `u64` on every supported platform.
        read_exact_at(&self.file, &mut buf, self.block_offset + range.start as u64)?;
        record.check(&buf)?;
        let tx = Transaction::zcash_deserialize(&buf[..])
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
        Ok(Some(tx))
    }
}

/// Resident or witness-stripped flat-file-backed body of a [`crate::ContextuallyVerifiedBlock`].
#[derive(Clone, Debug)]
pub(crate) enum StoredBlockBody {
    InMemory(BlockHandle),
    Spilled(Arc<SpilledBlockBody>),
}

/// Shared interior-mutable body cell so spilling a block past that depth immediately releases
/// its 32–128 MB [`BlockHandle`] across ALL chain forks and published snapshots that share
/// the same `Arc<ContextuallyVerifiedBlock>`.
#[derive(Clone, Debug)]
pub(crate) struct StoredBlockBodyCell(Arc<RwLock<StoredBlockBody>>);

impl StoredBlockBodyCell {
    pub(crate) fn new(block: BlockHandle) -> Self {
        Self(Arc::new(RwLock::new(StoredBlockBody::InMemory(block))))
    }

    /// Returns a cloned [`BlockHandle`] if currently resident in RAM, or `None` if spilled.
    pub(crate) fn in_memory(&self) -> Option<BlockHandle> {
        let guard = self
            .0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match &*guard {
            StoredBlockBody::InMemory(handle) => Some(handle.clone()),
            StoredBlockBody::Spilled(_) => None,
        }
    }

    /// Returns `true` if the block body has been spilled to flat file and stripped from RAM.
    pub(crate) fn is_spilled(&self) -> bool {
        let guard = self
            .0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        matches!(&*guard, StoredBlockBody::Spilled(_))
    }

    /// Returns the full [`BlockHandle`], transparently reading and decoding via lock-free
    /// `pread` if spilled.
    pub(crate) fn load_block(&self) -> BlockHandle {
        let spilled = {
            let guard = self
                .0
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match &*guard {
                StoredBlockBody::InMemory(handle) => return handle.clone(),
                StoredBlockBody::Spilled(spilled) => Arc::clone(spilled),
            }
        };
        Arc::new(spilled.load_block()).into()
    }

    /// Returns the [`SpilledBlockBody`] handle if spilled, or the resident [`BlockHandle`].
    pub(crate) fn snapshot(&self) -> StoredBlockBody {
        self.0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Returns the consensus-serialized block bytes (via direct `pread` if spilled,
    /// avoiding re-serialization).
    pub(crate) fn load_raw_block(&self) -> Vec<u8> {
        match self.snapshot() {
            StoredBlockBody::InMemory(handle) => handle
                .zcash_serialize_to_vec()
                .expect("serializing a verified block to a Vec cannot fail"),
            StoredBlockBody::Spilled(spilled) => {
                spilled.read_raw_block().unwrap_or_else(spill_read_failure)
            }
        }
    }

    /// Returns transaction `tx_index` (via O(1) single-transaction `pread` if spilled).
    pub(crate) fn load_transaction(&self, tx_index: usize) -> Option<TransactionHandle> {
        match self.snapshot() {
            StoredBlockBody::InMemory(handle) => handle.transaction(tx_index),
            StoredBlockBody::Spilled(spilled) => spilled
                .read_transaction(tx_index)
                .unwrap_or_else(spill_read_failure)
                .map(|tx| Arc::new(tx).into()),
        }
    }
}

/// The spill file that the next block goes to.
///
/// The file has no name in its directory. So the operating system frees its space when the last
/// user closes it, even if this process crashes.
struct ActiveSegment {
    file: Arc<File>,
    write_offset: u64,
    blocks: usize,
}

struct SpillWriter {
    dir: PathBuf,
    active: Option<ActiveSegment>,
}

enum SpillJob {
    Spill(StoredBlockBodyCell),
    #[cfg(test)]
    Flush(mpsc::SyncSender<()>),
}

struct SpillWorker {
    tx: mpsc::SyncSender<SpillJob>,
}

/// Append-only rotating flat-file spill store shared by a non-finalized chain and its clones.
///
/// Lazily starts its background spill worker on the first spill past depth
/// [`NON_FINALIZED_IN_MEMORY_BODY_DEPTH`], so shallow chains allocate zero
/// threads and touch zero files.
#[derive(Default)]
pub(crate) struct SpillStore {
    /// The directory of the spill files. Without one, every body stays in memory.
    dir: Option<PathBuf>,
    worker: OnceLock<SpillWorker>,
}

impl std::fmt::Debug for SpillStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpillStore")
            .field("dir", &self.dir)
            .field("initialized", &self.worker.get().is_some())
            .finish()
    }
}

impl SpillStore {
    /// Creates a spill store that writes its files to the existing directory `dir`.
    ///
    /// Use a directory on a disk, because a full chain can spill more than 100 GB.
    pub(crate) fn new(dir: PathBuf) -> Self {
        Self {
            dir: Some(dir),
            worker: OnceLock::new(),
        }
    }

    fn worker(&self, dir: &Path) -> &SpillWorker {
        self.worker.get_or_init(|| {
            let mut writer = SpillWriter {
                dir: dir.to_owned(),
                active: None,
            };
            // Bounded to 4 in-flight blocks so rapid block bursts exert natural backpressure
            // instead of letting unspilled bodies accumulate unboundedly in RAM.
            let (tx, rx) = mpsc::sync_channel::<SpillJob>(4);
            let spawned = std::thread::Builder::new()
                .name("nf-body-spill".to_owned())
                .spawn(move || {
                    let mut scratch = Vec::new();
                    // Holds more than one body only after a failed write.
                    let mut unspilled = VecDeque::new();
                    loop {
                        let job = if scratch.capacity() > 0 {
                            match rx.recv_timeout(std::time::Duration::from_millis(250)) {
                                Ok(job) => job,
                                Err(mpsc::RecvTimeoutError::Timeout) => {
                                    scratch.clear();
                                    scratch.shrink_to_fit();
                                    continue;
                                }
                                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                            }
                        } else {
                            match rx.recv() {
                                Ok(job) => job,
                                Err(_) => break,
                            }
                        };
                        match job {
                            SpillJob::Spill(cell) => {
                                unspilled.push_back(Arc::downgrade(&cell.0));
                                drop(cell);
                                spill_in_order(&mut unspilled, &mut writer, &mut scratch);
                            }
                            #[cfg(test)]
                            SpillJob::Flush(done) => {
                                scratch.clear();
                                scratch.shrink_to_fit();
                                let _ = done.send(());
                            }
                        }
                    }
                });
            if let Err(error) = spawned {
                tracing::error!(
                    %error,
                    "couldn't start the spill thread, so non-finalized block bodies stay in memory"
                );
            }
            SpillWorker { tx }
        })
    }

    /// Enqueues `cell` for off-thread flat-file spilling so `WriteBlockWorkerTask` /
    /// `Chain::push` does not block on disk I/O during normal tip progression.
    ///
    /// Waits while 4 other bodies are queued, so blocks that arrive faster than the disk can
    /// write them don't fill the memory.
    pub(crate) fn enqueue_spill(&self, cell: StoredBlockBodyCell) {
        let Some(dir) = &self.dir else {
            return;
        };
        if cell.is_spilled() {
            return;
        }
        // The worker is gone only if its thread didn't start. The body then stays in memory.
        let _ = self.worker(dir).tx.send(SpillJob::Spill(cell));
    }

    /// Blocks until every previously enqueued spill has completed on the background worker.
    /// No-op if no spills have been enqueued.
    #[cfg(test)]
    pub(crate) fn flush(&self) {
        if let Some(worker) = self.worker.get() {
            let (done_tx, done_rx) = mpsc::sync_channel(1);
            if worker.tx.send(SpillJob::Flush(done_tx)).is_ok() {
                let _ = done_rx.recv();
            }
        }
    }
}

/// Spills `unspilled` in order, and stops at the first body that can't be written.
///
/// That body stays in memory, and the next call tries it again. So a full disk costs memory
/// only until the disk has space.
fn spill_in_order(
    unspilled: &mut VecDeque<Weak<RwLock<StoredBlockBody>>>,
    writer: &mut SpillWriter,
    scratch: &mut Vec<u8>,
) {
    while let Some(body) = unspilled.front() {
        // A body that every chain dropped needs no spill.
        if let Some(body) = body.upgrade() {
            if let Err(error) = spill_cell(&StoredBlockBodyCell(body), writer, scratch) {
                tracing::warn!(
                    %error,
                    unspilled = unspilled.len(),
                    "couldn't spill non-finalized block bodies, so they stay in memory until \
                     the next block"
                );
                return;
            }
        }
        unspilled.pop_front();
    }
}

fn spill_cell(
    cell: &StoredBlockBodyCell,
    writer: &mut SpillWriter,
    scratch: &mut Vec<u8>,
) -> io::Result<bool> {
    let Some(handle) = cell.in_memory() else {
        return Ok(false);
    };
    let spilled = writer.write_block(&handle, scratch)?;
    let old = {
        let mut guard = cell
            .0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if matches!(&*guard, StoredBlockBody::Spilled(_)) {
            return Ok(false);
        }
        std::mem::replace(&mut *guard, StoredBlockBody::Spilled(Arc::new(spilled)))
    };
    drop(old);
    Ok(true)
}

impl SpillWriter {
    fn write_block(
        &mut self,
        block: &BlockHandle,
        scratch: &mut Vec<u8>,
    ) -> io::Result<SpilledBlockBody> {
        let records = serialize_block(block, scratch)?;
        // `usize` fits in `u64` on every supported platform.
        let block_len = scratch.len() as u64;

        let segment = self.segment_for(block_len)?;
        let block_offset = segment.write_offset;
        // If this write fails part way, the next block overwrites its bytes, because
        // `write_offset` doesn't move. A restart discards every spill file, so no fsync is needed.
        write_all_at(&segment.file, scratch, block_offset)?;
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            let fd = segment.file.as_raw_fd();
            // The writer owns this open segment. Flush the completed range before advising eviction.
            #[allow(unsafe_code)]
            let status = unsafe {
                libc::sync_file_range(
                    fd,
                    block_offset as i64,
                    block_len as i64,
                    libc::SYNC_FILE_RANGE_WAIT_BEFORE
                        | libc::SYNC_FILE_RANGE_WRITE
                        | libc::SYNC_FILE_RANGE_WAIT_AFTER,
                )
            };
            if status != 0 {
                return Err(io::Error::last_os_error());
            }
            // This hint leaves the file readable through its existing handles.
            #[allow(unsafe_code)]
            let status = unsafe {
                libc::posix_fadvise(
                    fd,
                    block_offset as i64,
                    block_len as i64,
                    libc::POSIX_FADV_DONTNEED,
                )
            };
            if status != 0 {
                metrics::counter!("state.spill.advice_failed").increment(1);
            }
        }
        segment.write_offset += block_len;
        segment.blocks += 1;

        Ok(SpilledBlockBody {
            file: Arc::clone(&segment.file),
            block_offset,
            records,
        })
    }

    /// Returns the segment for a block with `block_len` bytes, and starts a new one if the
    /// active one is full.
    fn segment_for(&mut self, block_len: u64) -> io::Result<&mut ActiveSegment> {
        let active = self.active.take().filter(|segment| {
            segment.blocks < MAX_SEGMENT_BLOCKS
                && segment.write_offset + block_len <= MAX_SEGMENT_BYTES
        });
        let segment = match active {
            Some(segment) => segment,
            None => {
                let named = TempFile::new_in(&self.dir, "nf-body-spill-")?;
                // Dropping `named` removes the file from the directory. The clone keeps it open.
                ActiveSegment {
                    file: Arc::new(named.as_file().try_clone()?),
                    write_offset: 0,
                    blocks: 0,
                }
            }
        };
        Ok(self.active.insert(segment))
    }
}

/// Serializes `block` in Zcash wire format into `buf`, and returns its records.
fn serialize_block(block: &BlockHandle, buf: &mut Vec<u8>) -> io::Result<Box<[SpillRecord]>> {
    let view = block.view();
    buf.clear();
    buf.reserve(block.zcash_serialized_size());
    let mut records = Vec::with_capacity(1 + view.transactions().len());

    view.header().zcash_serialize(&mut *buf)?;
    CompactSizeMessage::try_from(view.transactions().len())
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?
        .zcash_serialize(&mut *buf)?;
    records.push(next_record(buf, 0)?);

    for tx in view.transactions() {
        let start = buf.len();
        tx.zcash_serialize(&mut *buf)?;
        records.push(next_record(buf, start)?);
    }
    Ok(records.into_boxed_slice())
}

/// Returns the record of the bytes that `buf` gained since its length was `start`.
fn next_record(buf: &[u8], start: usize) -> io::Result<SpillRecord> {
    Ok(SpillRecord {
        end: u32::try_from(buf.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "block exceeds u32 length"))?,
        checksum: checksum(&buf[start..]),
    })
}

fn checksum(bytes: &[u8]) -> u32 {
    let hash = blake2b_simd::Params::new()
        .hash_length(size_of::<u32>())
        .personal(SPILL_CHECKSUM_PERSONALIZATION)
        .hash(bytes);
    u32::from_le_bytes(
        hash.as_bytes()
            .try_into()
            .expect("the hash has the length of the checksum"),
    )
}

#[cfg(unix)]
fn write_all_at(file: &File, bytes: &[u8], offset: u64) -> io::Result<()> {
    file.write_all_at(bytes, offset)
}

#[cfg(windows)]
fn write_all_at(file: &File, mut bytes: &[u8], mut offset: u64) -> io::Result<()> {
    while !bytes.is_empty() {
        let written = file.seek_write(bytes, offset)?;
        if written == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        bytes = &bytes[written..];
        // `usize` fits in `u64` on every supported platform.
        offset += written as u64;
    }
    Ok(())
}

#[cfg(unix)]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    file.read_exact_at(buf, offset)
}

#[cfg(windows)]
fn read_exact_at(file: &File, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
    while !buf.is_empty() {
        let read = file.seek_read(buf, offset)?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "unexpected EOF in non-finalized spill file",
            ));
        }
        buf = &mut buf[read..];
        offset = offset.saturating_add(read as u64);
    }
    Ok(())
}

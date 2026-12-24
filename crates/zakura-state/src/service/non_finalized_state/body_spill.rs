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
//! This module retains full decoded [`BlockHandle`]s in RAM for the top 16 tip-adjacent
//! blocks and spills older blocks asynchronously to append-only rotating flat files,
//! serving concurrent readers lock-free via positioned `pread` (`FileExt::read_exact_at`)
//! with zero `WriteBlockWorkerTask` contention and automatic segment deletion on drop.

use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        mpsc, Arc, Mutex, OnceLock, RwLock,
    },
};

#[cfg(unix)]
use std::os::unix::fs::FileExt;
#[cfg(windows)]
use std::os::windows::fs::FileExt;

use zakura_chain::{
    block::Block,
    ironwood, orchard, sapling,
    serialization::{CompactSizeMessage, ZcashDeserialize, ZcashSerialize},
    sprout,
    transaction::Transaction,
};
use zakura_node_services::block_memory::{BlockHandle, TransactionHandle};

/// Number of tip-adjacent blocks per chain whose full decoded bodies remain resident in RAM.
/// Older blocks spill to flat files so non-finalized RSS stays bounded across deep chains.
pub(crate) const NON_FINALIZED_IN_MEMORY_BODY_DEPTH: u32 = 16;

/// Rotate to a fresh spill segment file after this many spilled bytes (or blocks) so old
/// finalized/orphaned segments are unlinked promptly by [`SpillSegmentGuard::drop`].
const MAX_SEGMENT_BYTES: u64 = 512 * 1024 * 1024;
const MAX_SEGMENT_BLOCKS: usize = 16;

const SPILL_CHECKSUM_PERSONALIZATION: &[u8; 16] = b"ZakuraNFSpill001";

static NEXT_STORE_ID: AtomicU64 = AtomicU64::new(1);

/// Shielded nullifiers and presence flag extracted once at commit time so
/// `Chain::revert_chain_with` can unwind or finalize spilled blocks with ZERO disk I/O,
/// and `Chain::update_chain_tip_with_block_parallel` can skip note commitment scans on
/// transparent/PQ-only blocks.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct BlockShieldedNullifiers {
    pub(crate) has_shielded_data: bool,
    pub(crate) sprout: Vec<sprout::Nullifier>,
    pub(crate) sapling: Vec<sapling::Nullifier>,
    pub(crate) orchard: Vec<orchard::Nullifier>,
    pub(crate) ironwood: Vec<ironwood::Nullifier>,
}

impl BlockShieldedNullifiers {
    pub(crate) fn from_block(block: &BlockHandle) -> Self {
        let mut out = Self::default();
        for tx in block.view().transactions() {
            let (
                joinsplit_data,
                sapling_per_anchor,
                sapling_shared_anchor,
                orchard_data,
                ironwood_data,
            ) = match tx {
                Transaction::V4 {
                    joinsplit_data,
                    sapling_shielded_data,
                    ..
                } => (
                    joinsplit_data.as_deref(),
                    sapling_shielded_data.as_deref(),
                    None,
                    None,
                    None,
                ),
                Transaction::V5 {
                    sapling_shielded_data,
                    orchard_shielded_data,
                    ..
                } => (
                    None,
                    None,
                    sapling_shielded_data.as_deref(),
                    orchard_shielded_data.as_deref(),
                    None,
                ),
                Transaction::V6 {
                    sapling_shielded_data,
                    orchard_shielded_data,
                    ironwood_shielded_data,
                    ..
                } => (
                    None,
                    None,
                    sapling_shielded_data.as_deref(),
                    orchard_shielded_data.as_deref(),
                    ironwood_shielded_data.as_ref(),
                ),
                Transaction::V7 {
                    sapling_shielded_data,
                    orchard_shielded_data,
                    ironwood_shielded_data,
                    ..
                } => (
                    None,
                    None,
                    sapling_shielded_data.as_deref(),
                    orchard_shielded_data.as_deref(),
                    ironwood_shielded_data.as_deref(),
                ),
                Transaction::V1 { .. } | Transaction::V2 { .. } | Transaction::V3 { .. } => {
                    continue
                }
            };

            if joinsplit_data.is_none()
                && sapling_per_anchor.is_none()
                && sapling_shared_anchor.is_none()
                && orchard_data.is_none()
                && ironwood_data.is_none()
            {
                continue;
            }

            out.has_shielded_data = true;
            if let Some(js) = joinsplit_data {
                out.sprout.extend(js.nullifiers().copied());
            }
            if let Some(sapling) = sapling_per_anchor {
                out.sapling.extend(sapling.nullifiers().copied());
            }
            if let Some(sapling) = sapling_shared_anchor {
                out.sapling.extend(sapling.nullifiers().copied());
            }
            if let Some(orchard) = orchard_data {
                out.orchard.extend(orchard.nullifiers().copied());
            }
            if let Some(ironwood) = ironwood_data {
                out.ironwood.extend(ironwood.nullifiers().copied());
            }
        }
        out
    }
}

/// Deletes a spill segment file once the writer has rotated past it AND every spilled
/// block snapshot referencing it has dropped.
#[derive(Debug)]
struct SpillSegmentGuard {
    path: PathBuf,
}

impl Drop for SpillSegmentGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

/// Deletes an ephemeral spill directory once the [`SpillStore`] and all its segments drop.
#[derive(Debug)]
struct SpillDirGuard {
    dir: PathBuf,
}

impl Drop for SpillDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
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
    block_len: u32,
    /// Relative `(offset_within_block, byte_len)` for every transaction in the block,
    /// enabling O(1) single-transaction `pread` (~8 KiB instead of 128 MiB).
    tx_extents: Box<[(u32, u32)]>,
    checksum: u64,
    _segment_guard: Arc<SpillSegmentGuard>,
    _dir_guard: Arc<SpillDirGuard>,
}

impl SpilledBlockBody {
    pub(crate) fn serialized_size(&self) -> usize {
        self.block_len as usize
    }

    /// Reads the exact consensus-serialized block bytes concurrently via lock-free `pread`,
    /// verifying the 64-bit keyed BLAKE2b checksum.
    pub(crate) fn read_raw_block(&self) -> io::Result<Vec<u8>> {
        let mut buf = vec![0u8; self.block_len as usize];
        read_exact_at(&self.file, &mut buf, self.block_offset)?;
        let actual = block_checksum(&buf);
        if actual != self.checksum {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "non-finalized spill checksum mismatch: expected {:#018x}, got {actual:#018x}",
                    self.checksum
                ),
            ));
        }
        Ok(buf)
    }

    /// Reads and decodes the full block concurrently via lock-free `pread`.
    pub(crate) fn read_block(&self) -> io::Result<Block> {
        let raw = self.read_raw_block()?;
        Block::zcash_deserialize(&raw[..])
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))
    }

    /// Reads and decodes ONLY transaction `tx_index` via a single positioned `pread`,
    /// avoiding reading or decoding the rest of a 32–128 MB block.
    pub(crate) fn read_transaction(&self, tx_index: usize) -> io::Result<Option<Transaction>> {
        let Some(&(rel_off, tx_len)) = self.tx_extents.get(tx_index) else {
            return Ok(None);
        };
        let mut buf = vec![0u8; tx_len as usize];
        read_exact_at(
            &self.file,
            &mut buf,
            self.block_offset.saturating_add(u64::from(rel_off)),
        )?;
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

/// Shared interior-mutable body cell so spilling a block past depth 16 immediately releases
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
        let block = spilled
            .read_block()
            .expect("spilled non-finalized block must be readable and intact");
        Arc::new(block).into()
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
            StoredBlockBody::Spilled(spilled) => spilled
                .read_raw_block()
                .expect("spilled non-finalized raw block must be readable and intact"),
        }
    }

    /// Returns transaction `tx_index` (via O(1) single-transaction `pread` if spilled).
    pub(crate) fn load_transaction(&self, tx_index: usize) -> Option<TransactionHandle> {
        match self.snapshot() {
            StoredBlockBody::InMemory(handle) => handle.transaction(tx_index),
            StoredBlockBody::Spilled(spilled) => spilled
                .read_transaction(tx_index)
                .expect("spilled non-finalized transaction must be readable and intact")
                .map(|tx| Arc::new(tx).into()),
        }
    }
}

struct ActiveSegment {
    file: Arc<File>,
    write_offset: u64,
    blocks: usize,
    guard: Arc<SpillSegmentGuard>,
}

struct SpillWriterState {
    dir_guard: Arc<SpillDirGuard>,
    next_segment_id: u64,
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
/// Lazily creates its segment directory and background spill worker on the first spill past
/// depth [`NON_FINALIZED_IN_MEMORY_BODY_DEPTH`], so shallow chains (depth `<= 16`) allocate
/// zero threads and touch zero files.
#[derive(Default)]
pub(crate) struct SpillStore {
    base_dir: Option<PathBuf>,
    writer: OnceLock<Arc<Mutex<SpillWriterState>>>,
    worker: OnceLock<SpillWorker>,
}

impl std::fmt::Debug for SpillStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpillStore")
            .field("base_dir", &self.base_dir)
            .field("initialized", &self.writer.get().is_some())
            .finish()
    }
}

impl SpillStore {
    /// Creates a spill store that writes flat files under `base_dir` (e.g. alongside the
    /// finalized RocksDB volume so large spills never fill a RAM-backed `/tmp` `tmpfs`),
    /// falling back to `std::env::temp_dir()` when `base_dir` is `None`.
    pub(crate) fn with_base_dir(base_dir: Option<PathBuf>) -> Self {
        Self {
            base_dir,
            writer: OnceLock::new(),
            worker: OnceLock::new(),
        }
    }

    fn writer_state(&self) -> io::Result<&Arc<Mutex<SpillWriterState>>> {
        if let Some(state) = self.writer.get() {
            return Ok(state);
        }
        let pid = std::process::id();
        let id = NEXT_STORE_ID.fetch_add(1, Ordering::Relaxed);
        let leaf = format!("zakura-nf-spill-{pid}-{id}");
        let dir = match &self.base_dir {
            Some(base) => {
                let candidate = base.join(&leaf);
                if fs::create_dir_all(&candidate).is_ok() {
                    candidate
                } else {
                    let fallback = std::env::temp_dir().join(&leaf);
                    fs::create_dir_all(&fallback)?;
                    fallback
                }
            }
            None => {
                let fallback = std::env::temp_dir().join(&leaf);
                fs::create_dir_all(&fallback)?;
                fallback
            }
        };
        let state = Arc::new(Mutex::new(SpillWriterState {
            dir_guard: Arc::new(SpillDirGuard { dir }),
            next_segment_id: 0,
            active: None,
        }));
        let _ = self.writer.set(state);
        Ok(self.writer.get().expect("just initialized"))
    }

    fn worker(&self) -> io::Result<&SpillWorker> {
        if let Some(worker) = self.worker.get() {
            return Ok(worker);
        }
        let writer = Arc::clone(self.writer_state()?);
        // Bounded to 4 in-flight blocks so rapid block bursts exert natural backpressure
        // instead of letting unspilled bodies accumulate unboundedly in RAM.
        let (tx, rx) = mpsc::sync_channel::<SpillJob>(4);
        let _ = std::thread::Builder::new()
            .name("nf-body-spill".to_owned())
            .spawn(move || {
                let mut scratch = Vec::new();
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
                            if let Err(err) = spill_cell_with_writer(&cell, &writer, &mut scratch) {
                                tracing::warn!(
                                    ?err,
                                    "failed to spill aged non-finalized block body; keeping in memory"
                                );
                            }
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
        let _ = self.worker.set(SpillWorker { tx });
        Ok(self.worker.get().expect("just initialized"))
    }

    /// Enqueues `cell` for off-thread flat-file spilling so `WriteBlockWorkerTask` /
    /// `Chain::push` does not block on disk I/O during normal tip progression.
    pub(crate) fn enqueue_spill(&self, cell: StoredBlockBodyCell) {
        if cell.is_spilled() {
            return;
        }
        if let Ok(worker) = self.worker() {
            let _ = worker.tx.send(SpillJob::Spill(cell));
        }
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

fn spill_cell_with_writer(
    cell: &StoredBlockBodyCell,
    writer: &Arc<Mutex<SpillWriterState>>,
    scratch: &mut Vec<u8>,
) -> io::Result<bool> {
    let Some(handle) = cell.in_memory() else {
        return Ok(false);
    };
    let spilled = write_block_with_writer(&handle, writer, scratch)?;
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

fn write_block_with_writer(
    block: &BlockHandle,
    writer: &Arc<Mutex<SpillWriterState>>,
    scratch: &mut Vec<u8>,
) -> io::Result<SpilledBlockBody> {
    let tx_extents = serialize_block_with_tx_extents(block, scratch)?;
    let block_len = u32::try_from(scratch.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "block exceeds u32 length"))?;
    let checksum = block_checksum(scratch);

    let mut state = writer
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    let needs_rotate = state.active.as_ref().is_none_or(|seg| {
        seg.blocks >= MAX_SEGMENT_BLOCKS
            || seg.write_offset.saturating_add(scratch.len() as u64) > MAX_SEGMENT_BYTES
    });

    if needs_rotate {
        let seg_id = state.next_segment_id;
        state.next_segment_id += 1;
        let path = state
            .dir_guard
            .dir
            .join(format!("nf_spill_{seg_id:08}.dat"));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)?;
        state.active = Some(ActiveSegment {
            file: Arc::new(file),
            write_offset: 0,
            blocks: 0,
            guard: Arc::new(SpillSegmentGuard { path }),
        });
    }

    let dir_guard = Arc::clone(&state.dir_guard);
    let seg = state.active.as_mut().expect("active segment initialized");
    let block_offset = seg.write_offset;
    // Append at `block_offset`. Non-finalized state is volatile across restarts, so no fsync
    // is needed — sequential page-cache write keeps background spilling fast.
    (&*seg.file).write_all(scratch)?;
    seg.write_offset = seg.write_offset.saturating_add(scratch.len() as u64);
    seg.blocks += 1;

    Ok(SpilledBlockBody {
        file: Arc::clone(&seg.file),
        block_offset,
        block_len,
        tx_extents,
        checksum,
        _segment_guard: Arc::clone(&seg.guard),
        _dir_guard: dir_guard,
    })
}

/// Serializes `block` in Zcash wire format into `buf` while recording each transaction's exact
/// `(relative_offset, byte_len)` inside the serialized byte buffer.
fn serialize_block_with_tx_extents(
    block: &BlockHandle,
    buf: &mut Vec<u8>,
) -> io::Result<Box<[(u32, u32)]>> {
    let view = block.view();
    let tx_count = view.transactions().len();
    let estimated = block.zcash_serialized_size();
    buf.clear();
    if buf.capacity() < estimated {
        buf.reserve(estimated - buf.capacity());
    }
    view.header().zcash_serialize(&mut *buf)?;
    CompactSizeMessage::try_from(tx_count)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?
        .zcash_serialize(&mut *buf)?;

    let mut extents = Vec::with_capacity(tx_count);
    for tx in view.transactions() {
        let start = buf.len();
        tx.zcash_serialize(&mut *buf)?;
        let len = buf.len() - start;
        extents.push((
            u32::try_from(start)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "tx offset exceeds u32"))?,
            u32::try_from(len)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "tx len exceeds u32"))?,
        ));
    }
    Ok(extents.into_boxed_slice())
}

fn block_checksum(bytes: &[u8]) -> u64 {
    let hash = blake2b_simd::Params::new()
        .hash_length(8)
        .personal(SPILL_CHECKSUM_PERSONALIZATION)
        .hash(bytes);
    u64::from_le_bytes(
        hash.as_bytes()
            .try_into()
            .expect("hash length is fixed at 8 bytes"),
    )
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

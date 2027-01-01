//! Incremental per-stripe plain v7 assembly and parent-bound PQ pre-verification.
//!
//! When enabled (`WAVE_STREAM_VERIFY=1` on private 256 MB builds), BPv1 feeds each
//! verified source stripe into a [`BlockStreamSession`] as soon as all `k` source
//! parts are available. As the contiguous stripe prefix advances, a zero-allocation
//! v7 boundary scanner slices complete transactions and dispatches coalesced batches:
//!
//! 1. Parallel Rayon deserialization + fused [`UnminedTx`] (`txid` + `auth_digest`).
//! 2. Incremental `ReadState::CheckParentInputs` lookup pinned to `header.previous_block_hash`.
//! 3. Parallel Rayon eligible 1-input v7 PQ script checks reusing [`MempoolChecked`].
//!
//! **Consensus Safety Invariants:**
//! - Speculative results live in a bounded per-block [`PreverifiedStore`] (never the
//!   global mempool `VerifiedInputs` table) keyed strictly by
//!   `(block_hash, parent_hash, height, time, NetworkUpgrade)`.
//! - Any failed check, intra-block spend, non-v7 tx, missing parent coin, or unready
//!   parent leaves that transaction `None` (never rejects early) so canonical
//!   `block::Verifier` produces the exact canonical verdict and error after checking
//!   Merkle binding, `auth_data_root`, `unique_spends`, `subsidy`, `sigops`, and fees.

mod batches;
mod drain;
mod fair;
mod parts;
use batches::Batches;
use parts::{ParseBatch, SourcePlan};

use std::{
    collections::{HashMap, HashSet, VecDeque},
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, OnceLock, RwLock,
    },
    time::{Duration, Instant},
};

use chrono::{DateTime, Utc};
use rayon::prelude::*;
use tokio::sync::{mpsc, oneshot};
use tower::{Service, ServiceExt};

use zakura_chain::{
    block::{self, Header, MAX_BLOCK_BYTES},
    parameters::{Network, NetworkUpgrade},
    serialization::{TrustedPreallocate, ZcashDeserialize},
    transaction::{
        self,
        v7::{scan_v7_tx_len_slices, V7TxScan},
        Transaction, UnminedTx, UnminedTxId,
    },
    transparent,
};
use zakura_state as zs;

use crate::{
    transaction::{CheckedTransaction, MempoolChecked},
    BoxError,
};

/// Maximum number of completed pre-verified blocks retained awaiting verifier intake.
const MAX_PREVERIFIED_BLOCKS: usize = 8;

/// Timeout for one incremental `ReadRequest::CheckParentInputs` call.
const STREAM_PARENT_CHECK_TIMEOUT: Duration = Duration::from_secs(5);

/// Coding parameters needed to scan and validate canonical `bpv1-42` block layout.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct StreamBlockCoding {
    /// Total stripe count.
    pub stripes: usize,
    /// Source parts per stripe (`k`).
    pub k: usize,
    /// Fixed byte length of each source part (`S`).
    pub part_bytes: usize,
    /// Unpadded serialized byte length of all non-coinbase transactions (`B'`).
    pub body_bytes: usize,
    /// Total transactions including coinbase (`1 + non-coinbase`).
    pub tx_count: usize,
    /// Profile block size cap.
    pub max_block_bytes: u64,
}

/// Speculative parent UTXOs and PQ check results for one collecting block, strictly
/// bound to exact `(block_hash, parent_hash, height, time, upgrade)`.
#[derive(Debug)]
pub struct PreverifiedBlock {
    /// Hash of the candidate block.
    pub block_hash: block::Hash,
    /// Committed parent hash against which every UTXO and PQ check ran.
    pub parent_hash: block::Hash,
    /// Coinbase height claimed by the candidate block.
    pub height: block::Height,
    /// Header timestamp used for lock-time checks.
    pub time: DateTime<Utc>,
    /// Network upgrade active at `height`.
    pub upgrade: NetworkUpgrade,
    /// Merged parent UTXOs returned as `ParentInputs::Unspent` by `zakura-state` for `parent_hash`.
    pub parent_utxos: Option<Arc<zs::ParentUtxos>>,
    /// Eligible 1-input v7 PQ transactions verified against state at `parent_hash`, recording
    /// their exact spent outpoint so `block::Verifier` confirms it is external (`!known_utxos`).
    pub(crate) checked: HashMap<UnminedTxId, (transparent::OutPoint, CheckedTransaction)>,
}

/// Bounded store handing [`PreverifiedBlock`]s from BPv1's streaming session to
/// `block::Verifier` without polluting global mempool caches.
#[derive(Clone, Debug, Default)]
pub struct PreverifiedStore {
    inner: Arc<Mutex<VecDeque<(block::Hash, Arc<PreverifiedBlock>)>>>,
    schedule: Option<Arc<fair::Schedule>>,
}

impl PreverifiedStore {
    /// Creates an empty bounded store.
    pub fn new() -> Self {
        let enabled = MAX_BLOCK_BYTES == 256_000_000
            && std::env::var_os("WAVE_STREAM_FAIR").as_deref() == Some(std::ffi::OsStr::new("1"));
        Self {
            schedule: enabled.then(|| {
                Arc::new(fair::Schedule::with_priority(
                    std::env::var_os("WAVE_STREAM_PRIORITY").as_deref()
                        == Some(std::ffi::OsStr::new("1")),
                ))
            }),
            ..Self::default()
        }
    }

    pub(crate) async fn canonical_stage(&self) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        self.schedule.as_ref()?.canonical_stage().await
    }

    /// Inserts `entry`, evicting the oldest entry if the store is full.
    pub fn insert(&self, entry: Arc<PreverifiedBlock>) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.retain(|(h, _)| *h != entry.block_hash);
        while guard.len() >= MAX_PREVERIFIED_BLOCKS {
            guard.pop_front();
        }
        guard.push_back((entry.block_hash, entry));
    }

    /// Borrow the parent map for an ordered coverage scan. The verifier
    /// still consumes the entry only after checking the body and header.
    pub(crate) fn parent_map(&self, hash: &block::Hash) -> Option<Arc<zs::ParentUtxos>> {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .iter()
            .find(|(h, _)| h == hash)?
            .1
            .parent_utxos
            .clone()
    }

    /// Consumes the pre-verified results for `block_hash`, if present.
    pub fn take(&self, block_hash: &block::Hash) -> Option<Arc<PreverifiedBlock>> {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let pos = guard.iter().position(|(h, _)| h == block_hash)?;
        guard.remove(pos).map(|(_, v)| v)
    }

    /// Drops any retained pre-verified results for `block_hash`.
    pub fn remove(&self, block_hash: &block::Hash) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.retain(|(h, _)| h != block_hash);
    }
}

/// Boxed future for async read-state parent UTXO queries.
pub type ParentReadFuture = Pin<Box<dyn Future<Output = zs::ParentInputs> + Send + 'static>>;

/// Type-erased read-only state handle for incremental `CheckParentInputs` lookups.
pub trait ParentInputsReader: Send + Sync + 'static {
    /// Checks `outpoints` against the UTXO set at `parent`.
    fn check_parent_inputs(
        &self,
        parent: block::Hash,
        outpoints: Arc<[transparent::OutPoint]>,
    ) -> ParentReadFuture;
}

/// Adapter wrapping any `ReadState` Tower service.
#[derive(Clone)]
pub struct ReadStateParentAdapter<R> {
    read_state: R,
}

impl<R> ReadStateParentAdapter<R> {
    /// Creates a parent-input reader backed by `read_state`.
    pub fn new(read_state: R) -> Self {
        Self { read_state }
    }
}

impl<R> ParentInputsReader for ReadStateParentAdapter<R>
where
    R: Service<zs::ReadRequest, Response = zs::ReadResponse, Error = BoxError>
        + Clone
        + Send
        + Sync
        + 'static,
    R::Future: Send + 'static,
{
    fn check_parent_inputs(
        &self,
        parent: block::Hash,
        outpoints: Arc<[transparent::OutPoint]>,
    ) -> ParentReadFuture {
        let read_state = self.read_state.clone();
        Box::pin(async move {
            let call = read_state.oneshot(zs::ReadRequest::CheckParentInputs { parent, outpoints });
            match tokio::time::timeout(STREAM_PARENT_CHECK_TIMEOUT, call).await {
                Ok(Ok(zs::ReadResponse::ParentInputs(inputs))) => inputs,
                _ => zs::ParentInputs::Inconclusive,
            }
        })
    }
}

/// Clonable factory held by `zakurad` to create one [`BlockStreamSession`] per
/// admitted BPv1 block when `WAVE_STREAM_VERIFY=1` is active.
#[derive(Clone)]
pub struct StreamBlockVerifier {
    network: Network,
    mempool_checked: MempoolChecked,
    preverified: PreverifiedStore,
    parent_reader: Arc<dyn ParentInputsReader>,
    stream_parts: bool,
    stream_chunks: bool,
    stream_six: bool,
    stream_fifo: bool,
    stream_groups: bool,
    stream_drain: bool,
    stream_auth_batch: bool,
    stream_checks_only: bool,
}

impl std::fmt::Debug for StreamBlockVerifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamBlockVerifier")
            .field("network", &self.network)
            .finish_non_exhaustive()
    }
}

impl StreamBlockVerifier {
    /// Creates a streaming verifier sharing `preverified` with `block::Verifier`.
    pub fn new(
        network: Network,
        mempool_checked: MempoolChecked,
        preverified: PreverifiedStore,
        parent_reader: Arc<dyn ParentInputsReader>,
    ) -> Self {
        let enabled = |name| std::env::var_os(name).as_deref() == Some(std::ffi::OsStr::new("1"));
        let stream_parts = MAX_BLOCK_BYTES == 256_000_000 && enabled("WAVE_STREAM_PARTS");
        Self {
            network,
            mempool_checked,
            preverified,
            parent_reader,
            stream_parts,
            stream_chunks: stream_parts && enabled("WAVE_STREAM_CHUNKS"),
            stream_six: stream_parts && enabled("WAVE_STREAM_SIX"),
            stream_fifo: stream_parts && enabled("WAVE_STREAM_FIFO"),
            stream_groups: stream_parts && enabled("WAVE_STREAM_GROUPS"),
            stream_drain: stream_parts && enabled("WAVE_STREAM_DRAIN"),
            stream_auth_batch: stream_parts && enabled("WAVE_STREAM_AUTH_BATCH"),
            stream_checks_only: MAX_BLOCK_BYTES == 256_000_000 && enabled("WAVE_STREAM_CHECKS_ONLY"),
        }
    }

    /// Returns the shared [`PreverifiedStore`] wired into `block::Verifier`.
    pub fn preverified_store(&self) -> PreverifiedStore {
        self.preverified.clone()
    }

    /// Starts an incremental streaming session for one admitted block, returning
    /// `None` if the header/coinbase cannot be parsed or the block has no body stripes.
    pub fn start_block(
        &self,
        block_id: block::Hash,
        header_bytes: Vec<u8>,
        coinbase_bytes: Vec<u8>,
        coding: StreamBlockCoding,
    ) -> Option<BlockStreamSession> {
        if coding.stripes == 0
            || coding.k == 0
            || coding.part_bytes == 0
            || coding.body_bytes == 0
            || coding.tx_count < 2
            || u64::try_from(coding.tx_count).ok()? > Transaction::max_allocation()
        {
            return None;
        }
        let count_len = compact_size_len(coding.tx_count);
        let total_len = header_bytes
            .len()
            .checked_add(count_len)?
            .checked_add(coinbase_bytes.len())?
            .checked_add(coding.body_bytes)?;
        if (total_len as u64) > coding.max_block_bytes || (total_len as u64) > MAX_BLOCK_BYTES {
            return None;
        }
        let header = parse_whole::<Header>(&header_bytes)?;
        let coinbase_tx = parse_whole::<Transaction>(&coinbase_bytes)?;
        let height = coinbase_tx.coinbase_height()?;
        let coinbase_unmined = UnminedTx::from_parsed(coinbase_tx, coinbase_bytes.len());
        let parent_hash = header.previous_block_hash;
        let time = header.time;
        let upgrade = NetworkUpgrade::current(&self.network, height);

        let (tx, rx) = mpsc::unbounded_channel();
        let rx_complete = Arc::new(AtomicBool::new(false));
        let verifier = self.clone();
        let rx_complete_task = Arc::clone(&rx_complete);
        tokio::spawn(async move {
            run_stream_coordinator(
                verifier,
                block_id,
                header,
                coinbase_unmined,
                parent_hash,
                height,
                time,
                upgrade,
                coding,
                rx,
                rx_complete_task,
            )
            .await;
        });

        Some(BlockStreamSession {
            block_id,
            tx,
            preverified: self.preverified.clone(),
            rx_complete,
            finished: AtomicBool::new(false),
        })
    }
}

/// Active handle for one block's incremental parse + pre-verification task.
pub struct BlockStreamSession {
    block_id: block::Hash,
    tx: mpsc::UnboundedSender<StreamCmd>,
    preverified: PreverifiedStore,
    rx_complete: Arc<AtomicBool>,
    finished: AtomicBool,
}

impl BlockStreamSession {
    /// Supplies a verified source part. The body index excludes parity slots.
    pub fn push_source(&self, ordinal: usize, payload: Arc<[u8]>) {
        let _ = self.tx.send(StreamCmd::Source { ordinal, payload });
    }

    /// Feeds one verified/decoded stripe's `k` source parts (padding slots zero-filled).
    pub fn push_stripe(&self, stripe: usize, sources: Vec<Arc<[u8]>>) {
        let _ = self.tx.send(StreamCmd::Stripe { stripe, sources });
    }

    /// Completes assembly and pre-verification once all stripes have arrived, returning
    /// `Some((header, unmined_txs))` on canonical match or `None` to fall back to the
    /// canonical whole-block parser.
    pub async fn finish(
        &self,
        stripe_sources: Vec<Vec<Arc<[u8]>>>,
    ) -> Option<(Header, Vec<UnminedTx>)> {
        // Let subsequent Rayon stages know that this block has all its sources.
        self.rx_complete.store(true, Ordering::Release);
        if let Some(schedule) = &self.preverified.schedule {
            schedule.finishing();
        }
        let (reply, rx) = oneshot::channel();
        if self
            .tx
            .send(StreamCmd::Finish {
                stripe_sources,
                reply,
            })
            .is_err()
        {
            return None;
        }
        let res = rx.await.ok().flatten();
        if res.is_some() {
            self.finished.store(true, Ordering::Release);
        }
        res
    }

    /// Run a recovered stripe parser on the same workers as speculative checks.
    pub fn schedule_parse(&self, job: Box<dyn FnOnce() + Send>) {
        stream_pool().spawn_fifo(job);
    }

    /// Submit already parsed missing transactions. The parity receiver owns
    /// assembly and uses only checks completed when it calls publish_partial.
    pub fn push_recovered(&self, transactions: Vec<UnminedTx>) {
        if !transactions.is_empty() {
            let _ = self.tx.send(StreamCmd::Recovered(transactions));
        }
    }

    /// Hand completed checks to the ordinary verifier without waiting for unfinished work.
    pub async fn publish_partial(&self) {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(StreamCmd::Partial(tx)).is_ok() && rx.await.is_ok() {
            self.finished.store(true, Ordering::Release);
        }
    }

    /// Cancels in-flight speculative work and drops any cached pre-verified results.
    pub fn abort(&self) {
        let _ = self.tx.send(StreamCmd::Abort);
        self.preverified.remove(&self.block_id);
    }
}

impl Drop for BlockStreamSession {
    fn drop(&mut self) {
        if !self.finished.load(Ordering::Acquire) {
            self.abort();
        }
    }
}

enum StreamCmd {
    Recovered(Vec<UnminedTx>),
    Partial(oneshot::Sender<()>),
    Source {
        ordinal: usize,
        payload: Arc<[u8]>,
    },
    Stripe {
        stripe: usize,
        sources: Vec<Arc<[u8]>>,
    },
    Finish {
        stripe_sources: Vec<Vec<Arc<[u8]>>>,
        reply: oneshot::Sender<Option<(Header, Vec<UnminedTx>)>>,
    },
    Abort,
}

struct BatchOutput {
    ordinals: Vec<usize>,
    txs: Vec<UnminedTx>,
    parent_utxos: Option<Arc<zs::ParentUtxos>>,
    checked: Vec<(UnminedTxId, transparent::OutPoint, CheckedTransaction)>,
}

#[allow(clippy::too_many_arguments)]
async fn run_stream_coordinator(
    verifier: StreamBlockVerifier,
    block_id: block::Hash,
    header: Header,
    coinbase: UnminedTx,
    parent_hash: block::Hash,
    height: block::Height,
    time: DateTime<Utc>,
    upgrade: NetworkUpgrade,
    coding: StreamBlockCoding,
    mut rx: mpsc::UnboundedReceiver<StreamCmd>,
    rx_complete: Arc<AtomicBool>,
) {
    let _session = verifier.preverified.schedule.as_ref().map(|s| s.register());
    let mut received: Vec<Option<Vec<Arc<[u8]>>>> = vec![None; coding.stripes];
    let mut source_plan = if verifier.stream_parts {
        SourcePlan::new(coding)
    } else {
        None
    };
    // The parity layout interleaves padded symbols across stripes. It cannot
    // use the contiguous byte scanner or its predicted transaction boundaries.
    let mut recovered: Option<VecDeque<UnminedTx>> = None;
    let mut contiguous_stripes: usize = 0;
    let mut cursor_offset: usize = 0;
    let mut total_scanned_txs: usize = 0;
    let expected_non_cb = coding.tx_count.saturating_sub(1);
    let mut fallback = false;
    let mut all_txs: Vec<UnminedTx> = Vec::with_capacity(coding.tx_count);
    let created_txids: Arc<RwLock<HashSet<transaction::Hash>>> = Arc::new(RwLock::new({
        let mut set = HashSet::with_capacity(coding.tx_count);
        set.insert(coinbase.id().mined_id());
        set
    }));
    all_txs.push(coinbase);
    let mut parent_utxo_merger = None;
    let mut checked_map: HashMap<UnminedTxId, (transparent::OutPoint, CheckedTransaction)> =
        HashMap::with_capacity(expected_non_cb);
    let chunks = verifier.stream_chunks && source_plan.is_some();
    let drain = (chunks
        && verifier.stream_fifo
        && verifier.stream_groups
        && verifier.stream_auth_batch
        && verifier.stream_drain
        && verifier.preverified.schedule.is_some())
    .then(|| tokio::sync::watch::channel(false).0);
    let mut pending = Batches::new(chunks);
    let mut batches_spawned: usize = 0;
    let mut peak_inflight = 0;
    let mut largest_batch = 0;

    let absorb =
        |batch: Option<BatchOutput>,
         source_plan: &mut Option<SourcePlan>,
         all_txs: &mut Vec<UnminedTx>,
         parent_utxo_merger: &mut Option<zs::ParentUtxosMerger>,
         checked_map: &mut HashMap<UnminedTxId, (transparent::OutPoint, CheckedTransaction)>,
         fallback: &mut bool| {
            let Some(batch) = batch else {
                *fallback = true;
                return;
            };
            if let Some(plan) = source_plan {
                if batch.ordinals.len() != batch.txs.len() {
                    *fallback = true;
                    return;
                }
                plan.complete(batch.ordinals);
            }
            all_txs.extend(batch.txs);
            if let Some(utxos) = batch.parent_utxos {
                let merger = parent_utxo_merger.get_or_insert_with(|| {
                    zs::ParentUtxosMerger::new(parent_hash, expected_non_cb)
                });
                let _ = merger.extend_same_parent(&utxos);
            }
            for (id, outpoint, checked) in batch.checked {
                checked_map.insert(id, (outpoint, checked));
            }
        };

    let mut finish_req: Option<(
        Vec<Vec<Arc<[u8]>>>,
        oneshot::Sender<Option<(Header, Vec<UnminedTx>)>>,
    )> = None;

    loop {
        let mut command = tokio::select! {
            biased;
            cmd = rx.recv() => Some(cmd.unwrap_or(StreamCmd::Abort)),
            joined = pending.join(), if pending.len() > 0 => {
                absorb(
                    joined,
                    &mut source_plan,
                    &mut all_txs,
                    &mut parent_utxo_merger,
                    &mut checked_map,
                    &mut fallback,
                );
                None
            }
        };
        // Merge commands already available without delaying the next batch.
        while let Some(cmd) = command.take().or_else(|| rx.try_recv().ok()) {
            match cmd {
                StreamCmd::Abort => return,
                StreamCmd::Partial(reply) => {
                    // The command branch wins ties over completed checks. Merge
                    // all immediately available results before retiring the rest.
                    use futures::FutureExt;
                    while pending.len() > 0 {
                        let Some(done) = pending.join().now_or_never() else {
                            break;
                        };
                        absorb(
                            done,
                            &mut source_plan,
                            &mut all_txs,
                            &mut parent_utxo_merger,
                            &mut checked_map,
                            &mut fallback,
                        );
                    }
                    tracing::info!(%block_id, completed=checked_map.len(), outstanding=pending.len(),
                        batches=batches_spawned, fallback, "compact_stream");
                    drop(pending);
                    if !fallback && !checked_map.is_empty() {
                        verifier.preverified.insert(Arc::new(PreverifiedBlock {
                            block_hash: block_id,
                            parent_hash,
                            height,
                            time,
                            upgrade,
                            parent_utxos: parent_utxo_merger.and_then(zs::ParentUtxosMerger::finish),
                            checked: checked_map,
                        }));
                    }
                    let _ = reply.send(());
                    return;
                }
                StreamCmd::Recovered(txs) => {
                    source_plan = None;
                    let queue = recovered.get_or_insert_with(VecDeque::new);
                    if total_scanned_txs + queue.len() + txs.len() > expected_non_cb {
                        fallback = true;
                    } else {
                        queue.extend(txs);
                    }
                }
                StreamCmd::Source { ordinal, payload } => {
                    if let Some(plan) = &mut source_plan {
                        fallback |= !plan.peer_source(ordinal, payload);
                    }
                }
                StreamCmd::Stripe { stripe, sources } => {
                    if stripe < coding.stripes && sources.len() == coding.k {
                        if let Some(plan) = &mut source_plan {
                            fallback |= !plan.stripe(stripe, sources);
                        } else {
                            received[stripe] = Some(sources);
                        }
                    }
                }
                StreamCmd::Finish {
                    stripe_sources,
                    reply,
                } => {
                    finish_req = Some((stripe_sources, reply));
                    break;
                }
            }
        }

        let mut finish = if let Some((stripe_sources, reply)) = finish_req.take() {
            let finish_start = Instant::now();
            rx_complete.store(true, Ordering::Release);
            if recovered.is_some() || fallback || !validate_final_stripes(&coding, &stripe_sources)
            {
                let _ = reply.send(None);
                return;
            }
            for (s, src) in stripe_sources.into_iter().enumerate() {
                if let Some(plan) = &mut source_plan {
                    if !plan.stripe(s, src) {
                        let _ = reply.send(None);
                        return;
                    }
                } else if received[s].is_none() {
                    received[s] = Some(src);
                }
            }
            contiguous_stripes = coding.stripes;
            Some((finish_start, reply))
        } else {
            while contiguous_stripes < coding.stripes && received[contiguous_stripes].is_some() {
                contiguous_stripes += 1;
            }
            None
        };
        if let Some(signal) = &drain {
            let sent = *signal.borrow();
            if !sent && !fallback && source_plan.as_ref().is_some_and(SourcePlan::drain_ready) {
                signal.send_replace(true);
                tracing::debug!(
                    target: "bpv1_stage",
                    %block_id,
                    scanned = total_scanned_txs,
                    merged = all_txs.len() - 1,
                    pending = pending.len(),
                    finishing = usize::from(finish.is_some()),
                    "stream_drain_ready"
                );
            }
        }
        let scanned_before_finish = total_scanned_txs;
        let completed_before_finish = all_txs.len() - 1;
        loop {
            // Drain ready sources up to the per-block limit. Every completed chunk
            // frees its own slot even if an earlier parent lookup still waits.
            while !fallback && pending.has_room(finish.is_some(), verifier.stream_six) {
                let before_batch = total_scanned_txs;
                let Some(task) = scan_batch(
                    &verifier,
                    &coding,
                    &received,
                    source_plan.as_mut(),
                    recovered.as_mut(),
                    finish.is_some(),
                    contiguous_stripes,
                    &mut cursor_offset,
                    &mut total_scanned_txs,
                    expected_non_cb,
                    &mut fallback,
                    parent_hash,
                    height,
                    time,
                    upgrade,
                    &created_txids,
                    &rx_complete,
                    drain.as_ref().map(|s| s.subscribe()),
                ) else {
                    break;
                };
                batches_spawned += 1;
                pending.push(task);
                peak_inflight = peak_inflight.max(pending.len());
                largest_batch = largest_batch.max(total_scanned_txs - before_batch);
                if !chunks {
                    break;
                }
            }

            let Some((start, reply)) = &mut finish else {
                break;
            };
            if pending.len() == 0 {
                break;
            }
            // Bound the entire chunk drain by one parent-read timeout. A stalled
            // reader must not cost one timeout per group of chunks.
            let joined = if chunks {
                let deadline = (*start + STREAM_PARENT_CHECK_TIMEOUT).into();
                tokio::select! {
                    _ = reply.closed() => return,
                    result = tokio::time::timeout_at(deadline, pending.join()) => {
                        let Ok(batch) = result else { return };
                        batch
                    }
                }
            } else {
                pending.join().await
            };
            absorb(
                joined,
                &mut source_plan,
                &mut all_txs,
                &mut parent_utxo_merger,
                &mut checked_map,
                &mut fallback,
            );
            if fallback && chunks {
                return;
            }
        }

        if let Some((finish_start, reply)) = finish {
            let final_txs = total_scanned_txs.saturating_sub(scanned_before_finish);
            let peer_sources = source_plan.as_ref().map_or(0, |p| p.peer_sources);
            if let Some(plan) = source_plan.take() {
                fallback |= !plan.restore_order(&mut all_txs[1..]);
            }
            let finish_wait_ms = finish_start.elapsed().as_secs_f64() * 1000.0;

            if fallback || cursor_offset != coding.body_bytes || all_txs.len() != coding.tx_count {
                let _ = reply.send(None);
                return;
            }

            let merge_start = Instant::now();
            let merged_parent_utxos = parent_utxo_merger.and_then(zs::ParentUtxosMerger::finish);
            let merge_ms = merge_start.elapsed().as_secs_f64() * 1000.0;
            let preverified = Arc::new(PreverifiedBlock {
                block_hash: block_id,
                parent_hash,
                height,
                time,
                upgrade,
                parent_utxos: merged_parent_utxos,
                checked: checked_map,
            });
            tracing::debug!(
                target: "bpv1_stage",
                %block_id,
                streamed_txs = all_txs.len(),
                preverified_pq = preverified.checked.len(),
                preverified_utxos = preverified.parent_utxos.as_ref().map_or(0, |u| u.len()),
                batches = batches_spawned,
                chunks = usize::from(chunks),
                peak_inflight,
                largest_batch,
                unmerged_txs = scanned_before_finish - completed_before_finish,
                peer_sources,
                final_txs,
                stream_threads = stream_pool().current_num_threads(),
                finish_wait_ms = format_args!("{finish_wait_ms:.3}"),
                merge_ms = format_args!("{merge_ms:.3}"),
                "stream_verify_finished"
            );
            verifier.preverified.insert(preverified);
            let _ = reply.send(Some((header, all_txs)));
            return;
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn scan_batch(
    verifier: &StreamBlockVerifier,
    coding: &StreamBlockCoding,
    received: &[Option<Vec<Arc<[u8]>>>],
    source_plan: Option<&mut SourcePlan>,
    recovered: Option<&mut VecDeque<UnminedTx>>,
    finish: bool,
    contiguous_stripes: usize,
    cursor_offset: &mut usize,
    total_scanned_txs: &mut usize,
    expected_non_cb: usize,
    fallback: &mut bool,
    parent_hash: block::Hash,
    height: block::Height,
    time: DateTime<Utc>,
    upgrade: NetworkUpgrade,
    known_created: &Arc<RwLock<HashSet<transaction::Hash>>>,
    rx_complete: &Arc<AtomicBool>,
    drain: Option<tokio::sync::watch::Receiver<bool>>,
) -> Option<impl Future<Output = Option<BatchOutput>> + Send + 'static> {
    let fifo = verifier.stream_fifo
        && verifier.stream_chunks
        && (source_plan.is_some() || recovered.is_some());
    let grouped = fifo && verifier.stream_auth_batch && verifier.stream_groups;
    let part_len = coding.part_bytes;
    enum Input {
        Parsed(Vec<UnminedTx>),
        Encoded(ParseBatch),
    }
    // Parity checks still read the pinned parent. In checks-only mode the
    // final verifier reads all external inputs once and rechecks coverage.
    let retain_parents = recovered.is_none() || !verifier.stream_checks_only;
    let input = if let Some(queue) = recovered {
        if queue.is_empty() {
            return None;
        }
        let count = queue.len().min(parts::MAX_CHUNK);
        *total_scanned_txs += count;
        Input::Parsed(queue.drain(..count).collect())
    } else if let Some(plan) = source_plan {
        let batch = plan.batch(finish, verifier.stream_chunks)?;
        *total_scanned_txs += batch.ranges.len();
        *cursor_offset += batch.ranges.iter().map(|(_, len)| len).sum::<usize>();
        Input::Encoded(batch)
    } else {
        Input::Encoded(scan_prefix(
            coding,
            received,
            contiguous_stripes,
            cursor_offset,
            total_scanned_txs,
            expected_non_cb,
            fallback,
        )?)
    };
    let verifier = verifier.clone();
    let created_shared = Arc::clone(known_created);
    let rx_done = Arc::clone(rx_complete);

    Some(async move {
        let (parsed, ordinals) = match input {
            Input::Parsed(txs) => (txs, Vec::new()),
            Input::Encoded(ParseBatch {
                parts: owned_parts,
                ranges,
                ordinals,
            }) => {
                let batch_auth = verifier.stream_auth_batch;
                let parsed = on_stream_rayon(&rx_done, &verifier.preverified, move || {
                    let refs: Vec<&[u8]> = owned_parts.iter().map(|p| p.as_ref()).collect();
                    let parse = |&(start, len): &(usize, usize)| {
                        let first = refs.get(start / part_len)?.get(start % part_len..)?;
                        let mut joined;
                        let mut input = if let Some(bytes) = first.get(..len) {
                            bytes
                        } else {
                            joined = Vec::with_capacity(len);
                            joined.extend_from_slice(first);
                            for part in refs.get(start / part_len + 1..)? {
                                joined
                                    .extend_from_slice(&part[..part.len().min(len - joined.len())]);
                                if joined.len() == len {
                                    break;
                                }
                            }
                            joined.get(..len)?
                        };
                        let tx = Transaction::zcash_deserialize_bounded(&mut input).ok()?;
                        input.is_empty().then_some((tx, len))
                    };
                    if !batch_auth {
                        return ranges
                            .par_iter()
                            .with_min_len(32)
                            .map(|range| {
                                let (tx, len) = parse(range)?;
                                Some(UnminedTx::from_parsed(tx, len))
                            })
                            .collect::<Option<Vec<_>>>();
                    }

                    if grouped {
                        return parse_groups(&ranges, parse);
                    }

                    // Keep the same minimum Rayon task size of 32 transactions.
                    let groups = ranges
                        .par_chunks(UnminedTx::AUTH_BATCH_SIZE)
                        .with_min_len(32 / UnminedTx::AUTH_BATCH_SIZE)
                        .map(|group| {
                            let parsed = group.iter().map(parse).collect::<Option<Vec<_>>>()?;
                            Some(UnminedTx::from_parsed_group(parsed))
                        })
                        .collect::<Option<Vec<_>>>()?;
                    Some(groups.into_iter().flatten().collect())
                })
                .await?;
                (parsed, ordinals)
            }
        };

        let mut outpoints = Vec::with_capacity(parsed.len());
        let mut seen_ops = HashSet::with_capacity(parsed.len());
        {
            let mut created_guard = created_shared
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for unmined in &parsed {
                let tx = unmined.transaction();
                if !tx.outputs().is_empty() || !tx.pq_outputs().is_empty() {
                    created_guard.insert(unmined.id().mined_id());
                }
                if upgrade >= NetworkUpgrade::Nu8
                    && tx.version() == 7
                    && tx.inputs().is_empty()
                    && tx.pq_inputs().len() == 1
                    && tx.scripted_pq_inputs() == Some(1)
                    && matches!(unmined.id(), UnminedTxId::Witnessed(_))
                {
                    let op = tx.pq_inputs()[0].outpoint;
                    if !created_guard.contains(&op.hash) && seen_ops.insert(op) {
                        outpoints.push(op);
                    }
                }
            }
        }

        if outpoints.is_empty() {
            return Some(BatchOutput {
                ordinals,
                txs: parsed,
                parent_utxos: None,
                checked: Vec::new(),
            });
        }

        // Stage 2: Incremental parent UTXO read pinned strictly to `parent_hash`.
        let parent_utxos = match verifier
            .parent_reader
            .check_parent_inputs(parent_hash, outpoints.into())
            .await
        {
            zs::ParentInputs::Unspent(utxos) => utxos,
            zs::ParentInputs::Missing(_)
            | zs::ParentInputs::ParentUnavailable
            | zs::ParentInputs::Inconclusive => {
                // Keep the already-parsed UnminedTxs; canonical verifier handles inputs/errors.
                return Some(BatchOutput {
                    ordinals,
                    txs: parsed,
                    parent_utxos: None,
                    checked: Vec::new(),
                });
            }
        };

        // Stage 3: Parallel Rayon PQ input verification against pinned `parent_utxos`.
        let checker = verifier.mempool_checked.clone();
        let utxos_for_check = Arc::clone(&parent_utxos);
        let check = move |parsed: &[UnminedTx], conflicts: &HashSet<transaction::Hash>| {
            let res = checker.check_stream_batch(
                height,
                time,
                &utxos_for_check,
                conflicts,
                parsed,
                fifo && !grouped,
            );
            let mut checked = Vec::with_capacity(res.len());
            for (unmined, item) in parsed.iter().zip(res) {
                if let Some((outpoint, checked_tx)) = item {
                    checked.push((unmined.id(), outpoint, checked_tx));
                }
            }
            checked
        };
        let (parsed, checked) = if grouped {
            check_groups(
                &rx_done,
                &verifier.preverified,
                parsed,
                &created_shared,
                drain,
                check,
            )
            .await?
        } else {
            on_stream_rayon(&rx_done, &verifier.preverified, move || {
                let conflicts = conflicting_creators(&parsed, &created_shared);
                let checked = check(&parsed, &conflicts);
                (parsed, checked)
            })
            .await
        };

        Some(BatchOutput {
            ordinals,
            txs: parsed,
            parent_utxos: retain_parents.then_some(parent_utxos),
            checked,
        })
    })
}

fn scan_prefix(
    coding: &StreamBlockCoding,
    received: &[Option<Vec<Arc<[u8]>>>],
    contiguous_stripes: usize,
    cursor_offset: &mut usize,
    total_scanned_txs: &mut usize,
    expected_non_cb: usize,
    fallback: &mut bool,
) -> Option<ParseBatch> {
    let limit = contiguous_stripes
        .saturating_mul(coding.k)
        .saturating_mul(coding.part_bytes)
        .min(coding.body_bytes);
    if *cursor_offset >= limit {
        return None;
    }

    // Build borrowed slice view only from the first part covering `cursor_offset` up to `limit`.
    let part_len = coding.part_bytes;
    let first_part = *cursor_offset / part_len;
    let last_part = (limit - 1) / part_len;
    let mut slice_refs: Vec<&[u8]> = Vec::with_capacity(last_part - first_part + 1);
    for p in first_part..=last_part {
        let stripe = p / coding.k;
        let slot = p % coding.k;
        let part = received
            .get(stripe)
            .and_then(|s| s.as_ref())
            .and_then(|s| s.get(slot))?;
        if part.len() != part_len {
            *fallback = true;
            return None;
        }
        slice_refs.push(part.as_ref());
    }

    let base_byte = first_part * part_len;
    let rel_limit = limit - base_byte;
    let mut rel_offset = *cursor_offset - base_byte;
    let mut ranges: Vec<(usize, usize)> = Vec::new();

    while rel_offset < rel_limit {
        match scan_v7_tx_len_slices(&slice_refs, part_len, rel_offset, rel_limit) {
            V7TxScan::Complete(len) => {
                ranges.push((rel_offset, len));
                rel_offset += len;
                *total_scanned_txs += 1;
                if *total_scanned_txs > expected_non_cb {
                    *fallback = true;
                    return None;
                }
            }
            V7TxScan::Incomplete => break,
            V7TxScan::Fallback => {
                *fallback = true;
                return None;
            }
        }
    }

    if ranges.is_empty() {
        return None;
    }
    *cursor_offset = base_byte + rel_offset;

    // Clone only the Arc<[u8]> handles touched by this batch (zero payload copies).
    let batch_last_part = (base_byte + rel_offset - 1) / part_len;
    let mut owned_parts: Vec<Arc<[u8]>> = Vec::with_capacity(batch_last_part - first_part + 1);
    for p in first_part..=batch_last_part {
        let stripe = p / coding.k;
        let slot = p % coding.k;
        owned_parts.push(Arc::clone(&received[stripe].as_ref()?[slot]));
    }

    Some(ParseBatch {
        parts: owned_parts,
        ranges,
        ordinals: Vec::new(),
    })
}

fn validate_final_stripes(coding: &StreamBlockCoding, stripe_sources: &[Vec<Arc<[u8]>>]) -> bool {
    if stripe_sources.len() != coding.stripes {
        return false;
    }
    let mut written_body = 0usize;
    for stripe in stripe_sources {
        if stripe.len() != coding.k {
            return false;
        }
        for part in stripe {
            if part.len() != coding.part_bytes {
                return false;
            }
            if written_body < coding.body_bytes {
                let take = (coding.body_bytes - written_body).min(coding.part_bytes);
                written_body += take;
                if take < coding.part_bytes && part[take..].iter().any(|&b| b != 0) {
                    return false;
                }
            } else if part.iter().any(|&b| b != 0) {
                return false;
            }
        }
    }
    written_body == coding.body_bytes
}

fn parse_whole<T: ZcashDeserialize>(mut bytes: &[u8]) -> Option<T> {
    let val = T::zcash_deserialize(&mut bytes).ok()?;
    bytes.is_empty().then_some(val)
}

fn compact_size_len(n: usize) -> usize {
    match n {
        0..=0xfc => 1,
        0xfd..=0xffff => 3,
        0x1_0000..=0xffff_ffff => 5,
        _ => 9,
    }
}

// Linux applies PRIO_PROCESS to the calling thread when who is zero.
// Leave the normal-priority finish pool and all other threads alone.
#[cfg(target_os = "linux")]
#[allow(unsafe_code)]
fn stream_niceness(worker: usize) {
    if MAX_BLOCK_BYTES != 256_000_000 {
        return;
    }
    let Some(nice) = std::env::var("WAVE_STREAM_NICE")
        .ok()
        .and_then(|s| s.parse::<i32>().ok())
        .filter(|n| (1..=10).contains(n))
    else {
        return;
    };
    // SAFETY: setpriority takes integer arguments and targets this live thread.
    let rc = unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, nice) };
    if rc != 0 {
        tracing::warn!(worker, nice, error = %std::io::Error::last_os_error(), "stream priority unchanged");
    } else if worker == 0 {
        tracing::info!(worker, nice, "stream worker priority");
    }
}

/// Dedicated CPU-budgeted Rayon pool used while QUIC/BPv1 is still receiving stripes,
/// reserving headroom for Tokio QUIC UDP I/O and BLAKE3 part verification.
fn stream_pool() -> &'static rayon::ThreadPool {
    static POOL: OnceLock<rayon::ThreadPool> = OnceLock::new();
    POOL.get_or_init(|| {
        let avail = std::thread::available_parallelism().map_or(4, usize::from);
        let threads = std::env::var("WAVE_STREAM_THREADS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&n| n >= 1)
            .unwrap_or_else(|| (avail.saturating_mul(3) / 4).clamp(2, 12))
            .min(avail.max(1));
        let builder = rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .thread_name(|i| format!("stream-verify-{i}"));
        #[cfg(target_os = "linux")]
        let builder = builder.start_handler(stream_niceness);
        builder.build().expect("stream verify rayon pool")
    })
}

/// Full-width pool for the final stripe and the optional late handoff.
fn finish_pool() -> &'static rayon::ThreadPool {
    static POOL: OnceLock<rayon::ThreadPool> = OnceLock::new();
    POOL.get_or_init(|| {
        let avail = std::thread::available_parallelism()
            .map_or(4, usize::from)
            .min(16);
        rayon::ThreadPoolBuilder::new()
            .num_threads(avail)
            .thread_name(|i| format!("stream-finish-{i}"))
            .build()
            .expect("stream finish rayon pool")
    })
}

// Two existing authorization groups give 16 spends per job. A 1,024-spend
// chunk submits at most 64 jobs to its existing pool.
const GROUP_SPENDS: usize = 2 * UnminedTx::AUTH_BATCH_SIZE;

type StreamCheck = (UnminedTxId, transparent::OutPoint, CheckedTransaction);

fn parse_groups(
    ranges: &[(usize, usize)],
    parse: impl Fn(&(usize, usize)) -> Option<(Transaction, usize)> + Copy + Sync + Send,
) -> Option<Vec<UnminedTx>> {
    let mut groups = vec![None; ranges.len().div_ceil(UnminedTx::AUTH_BATCH_SIZE)];
    rayon::scope_fifo(|scope| {
        for (jobs, slots) in ranges.chunks(GROUP_SPENDS).zip(groups.chunks_mut(2)) {
            scope.spawn_fifo(move |_| {
                for (group, slot) in jobs.chunks(UnminedTx::AUTH_BATCH_SIZE).zip(slots) {
                    let txs = group.iter().map(parse).collect::<Option<Vec<_>>>();
                    *slot = txs.map(UnminedTx::from_parsed_group);
                }
            });
        }
    });
    let groups = groups.into_iter().collect::<Option<Vec<_>>>()?;
    Some(groups.into_iter().flatten().collect())
}

// The checker queries only the single PQ input of each eligible transaction.
// Release the read lock before any parallel work can run another batch.
fn conflicting_creators(
    parsed: &[UnminedTx],
    created: &RwLock<HashSet<transaction::Hash>>,
) -> HashSet<transaction::Hash> {
    let created = created
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    parsed
        .iter()
        .filter_map(|tx| {
            let inputs = tx.transaction().pq_inputs();
            if inputs.len() != 1 {
                return None;
            }
            let hash = inputs[0].outpoint.hash;
            created.contains(&hash).then_some(hash)
        })
        .collect()
}

// Submit each slice independently. The async coordinator collects replies in
// order so a Rayon worker never has to wait for the other slices to return.
async fn check_groups(
    rx_complete: &AtomicBool,
    store: &PreverifiedStore,
    parsed: Vec<UnminedTx>,
    created: &RwLock<HashSet<transaction::Hash>>,
    drain: Option<tokio::sync::watch::Receiver<bool>>,
    check: impl Fn(&[UnminedTx], &HashSet<transaction::Hash>) -> Vec<StreamCheck>
        + Send
        + Sync
        + 'static,
) -> Option<(Vec<UnminedTx>, Vec<StreamCheck>)> {
    let (pool, admission) = stream_workers(rx_complete, store).await;
    let conflicts = conflicting_creators(&parsed, created);
    let count = parsed.len();
    let inputs = Arc::new((parsed, conflicts, check));
    // Each worker retains the admission guard through its CPU job, even if
    // the stream aborts. Release admission before awaiting the replies.
    let drain = drain
        .zip(store.schedule.as_deref())
        .filter(|_| admission.is_none() && std::ptr::eq(pool, stream_pool()));
    let mut jobs = VecDeque::new();
    let admission = Arc::new(admission);
    let mut replies = Vec::with_capacity(count.div_ceil(GROUP_SPENDS));
    for start in (0..count).step_by(GROUP_SPENDS) {
        let batch = Arc::clone(&inputs);
        let turn = Arc::clone(&admission);
        let (tx, rx) = oneshot::channel();
        let job = move || {
            if tx.is_closed() {
                return;
            }
            let (parsed, conflicts, check) = &*batch;
            let output = check(&parsed[start..(start + GROUP_SPENDS).min(count)], conflicts);
            drop(batch);
            drop(turn);
            let _ = tx.send(output);
        };
        if drain.is_some() {
            jobs.push_back(job);
        } else {
            pool.spawn_fifo(job);
        }
        replies.push(rx);
    }
    drop(admission);
    let collect = async move {
        let mut checked = Vec::with_capacity(count);
        for reply in replies {
            checked.extend(reply.await.ok()?);
        }
        let (parsed, _, _) = Arc::try_unwrap(inputs).ok()?;
        Some((parsed, checked))
    };
    if let Some((ready, schedule)) = drain {
        drain::run(pool, finish_pool, jobs, ready, schedule, collect).await
    } else {
        collect.await
    }
}

async fn stream_workers(
    rx_complete: &AtomicBool,
    store: &PreverifiedStore,
) -> (
    &'static rayon::ThreadPool,
    Option<tokio::sync::OwnedMutexGuard<()>>,
) {
    if let Some(schedule) = &store.schedule {
        schedule.yield_to_finish(rx_complete).await;
    }
    let finishing = rx_complete.load(Ordering::Acquire);
    let admission = match &store.schedule {
        Some(schedule) => schedule.stream_stage(finishing).await,
        None => None,
    };
    // A competing finish uses the same bounded workers as incoming streams.
    let pool = if finishing && admission.is_none() {
        finish_pool()
    } else {
        stream_pool()
    };
    (pool, admission)
}

async fn on_stream_rayon<T: Send + 'static>(
    rx_complete: &AtomicBool,
    store: &PreverifiedStore,
    job: impl FnOnce() -> T + Send + 'static,
) -> T {
    let (pool, admission) = stream_workers(rx_complete, store).await;
    let (tx, rx) = oneshot::channel();
    pool.spawn(move || {
        let result = job();
        drop(admission);
        let _ = tx.send(result);
    });
    rx.await.expect("rayon worker thread dropped result")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader};
    use tower::service_fn;
    use zakura_chain::{
        block::Block,
        parameters::testnet::{ConfiguredActivationHeights, RegtestParameters},
        serialization::{ZcashDeserializeInto, ZcashSerialize},
        transaction::{
            v7::{V7Fields, ValueDeltas},
            HashType, LockTime,
        },
        transparent::{
            self, Input, OrderedUtxo, OutPoint, Output, PqInput, PqLock, PqOutput, PqParameters,
            Script,
        },
    };
    use zcash_script::script::Code;
    use zcash_transparent::pq::{bonsai, output, single_key, ParameterSet};

    use crate::transaction::{BlockContext, Verifier as TxVerifier};

    const TEST_HEIGHT: block::Height = block::Height(10);

    fn test_network() -> Network {
        Network::new_regtest(RegtestParameters {
            activation_heights: ConfiguredActivationHeights {
                nu8: Some(TEST_HEIGHT.0),
                nu9: None,
                ..Default::default()
            },
            ..Default::default()
        })
    }

    fn push_bytes(bytes: &[u8]) -> Vec<u8> {
        let mut result = match bytes.len() {
            length @ 2..=0x4b => vec![u8::try_from(length).unwrap()],
            length @ 0x4c..=0xff => vec![0x4c, u8::try_from(length).unwrap()],
            length => {
                let mut prefix = vec![0x4d];
                prefix.extend_from_slice(&u16::try_from(length).unwrap().to_le_bytes());
                prefix
            }
        };
        result.extend_from_slice(bytes);
        result
    }

    fn signed_pq_only_spend(
        seed_byte: u8,
        outpoint: OutPoint,
        value: u64,
        corrupt_sig: bool,
    ) -> (Transaction, PqOutput) {
        let key = bonsai::SigningKey::from_seed(
            bonsai::KeyMode::Regular,
            &[seed_byte; bonsai::SEED_BYTES],
        );
        let script_body: Code = single_key::body(ParameterSet::Bonsai, &key.public_key()).unwrap();
        let commitment = *output::PqOutput::committing_to(ParameterSet::Bonsai, &script_body)
            .unwrap()
            .commitment();
        let prev = PqOutput {
            value: value.try_into().unwrap(),
            lock: PqLock {
                parameters: PqParameters::from(ParameterSet::Bonsai),
                commitment,
            },
        };
        let fee = 10_000u64;
        let out_val = value - fee;
        let mut tx = Transaction::V7 {
            network_upgrade: NetworkUpgrade::Nu8,
            inputs: Vec::new(),
            outputs: vec![Output {
                value: out_val.try_into().unwrap(),
                lock_script: Script::new(&[0x51]),
            }],
            lock_time: LockTime::unlocked(),
            expiry_height: block::Height(200),
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
            v7_fields: Box::new(V7Fields {
                value_deltas: ValueDeltas {
                    transparent: (fee as i64).try_into().unwrap(),
                    fee: (-(fee as i64)).try_into().unwrap(),
                    ..ValueDeltas::default()
                },
                coinbase: None,
                pq_inputs: vec![PqInput {
                    outpoint,
                    sequence: 0,
                    unlock_script: Script::new(&[]),
                }],
                pq_sighash_variant: transparent::PqSighashVariant::Individual,
                pq_outputs: vec![],
            }),
        };
        let digest = tx
            .v7_pq_input_sighash(&[], std::slice::from_ref(&prev), HashType::ALL, 0)
            .unwrap();
        let mut sig = key.sign(&digest.0, output::SIGNING_CONTEXT).unwrap();
        if corrupt_sig {
            sig[0] ^= 0xff;
        }
        let mut unlock = push_bytes(&sig);
        unlock.extend(push_bytes(&script_body.0));
        if let Transaction::V7 { v7_fields, .. } = &mut tx {
            v7_fields.pq_inputs[0].unlock_script = Script::new(&unlock);
        }
        let tx = tx
            .zcash_serialize_to_vec()
            .unwrap()
            .as_slice()
            .zcash_deserialize_into::<Transaction>()
            .unwrap();
        (tx, prev)
    }

    fn make_coinbase(height: block::Height) -> Transaction {
        Transaction::V4 {
            inputs: vec![Input::Coinbase {
                height,
                data: b"stream16".to_vec(),
                sequence: u32::MAX,
            }],
            outputs: vec![Output {
                value: 0u64.try_into().unwrap(),
                lock_script: Script::new(&[0x51]),
            }],
            lock_time: LockTime::Height(block::Height(0)),
            expiry_height: block::Height(0),
            joinsplit_data: None,
            sapling_shielded_data: None,
        }
    }

    struct MapParentReader {
        expected_parent: block::Hash,
        coins: Arc<HashMap<OutPoint, OrderedUtxo>>,
        unavailable: bool,
    }

    impl ParentInputsReader for MapParentReader {
        fn check_parent_inputs(
            &self,
            parent: block::Hash,
            outpoints: Arc<[OutPoint]>,
        ) -> ParentReadFuture {
            let expected = self.expected_parent;
            let coins = Arc::clone(&self.coins);
            let unavailable = self.unavailable;
            Box::pin(async move {
                if unavailable || parent != expected {
                    return zs::ParentInputs::ParentUnavailable;
                }
                let mut found = HashMap::with_capacity(outpoints.len());
                for &op in outpoints.iter() {
                    let Some(utxo) = coins.get(&op) else {
                        return zs::ParentInputs::Missing(op);
                    };
                    found.insert(op, utxo.clone());
                }
                zs::ParentInputs::Unspent(Arc::new(zs::ParentUtxos::new_for_test(parent, found)))
            })
        }
    }

    fn slice_body_into_stripes(
        body: &[u8],
        k: usize,
        part_bytes: usize,
    ) -> (StreamBlockCoding, Vec<Vec<Arc<[u8]>>>) {
        let stripe_bytes = k * part_bytes;
        let stripes = body.len().div_ceil(stripe_bytes).max(1);
        let mut padded = vec![0u8; stripes * stripe_bytes];
        padded[..body.len()].copy_from_slice(body);
        let mut out = Vec::with_capacity(stripes);
        for s in 0..stripes {
            let mut parts = Vec::with_capacity(k);
            for slot in 0..k {
                let start = (s * k + slot) * part_bytes;
                parts.push(Arc::from(&padded[start..start + part_bytes]));
            }
            out.push(parts);
        }
        (
            StreamBlockCoding {
                stripes,
                k,
                part_bytes,
                body_bytes: body.len(),
                tx_count: 0,
                max_block_bytes: MAX_BLOCK_BYTES,
            },
            out,
        )
    }

    fn make_checker(net: &Network) -> MempoolChecked {
        let state = service_fn(|_: zs::Request| async {
            Ok::<_, BoxError>(zs::Response::UnspentBestChainUtxo(None))
        });
        TxVerifier::new_for_tests(net, state).mempool_checked()
    }

    #[tokio::test]
    async fn stream_verify_matches_canonical_pq_checks_across_split_stripes() {
        let net = test_network();
        let checker = make_checker(&net);
        let mut header = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
            .zcash_deserialize_into::<Block>()
            .unwrap()
            .header
            .as_ref()
            .clone();
        let parent_hash = block::Hash([0x42; 32]);
        header.previous_block_hash = parent_hash;
        header.time = DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap();
        let header_bytes = header.zcash_serialize_to_vec().unwrap();
        let cb = make_coinbase(TEST_HEIGHT);
        let cb_bytes = cb.zcash_serialize_to_vec().unwrap();

        let mut coins = HashMap::new();
        let mut body = Vec::new();
        let mut txs = Vec::new();
        for i in 0..6u8 {
            let op = OutPoint {
                hash: transaction::Hash([i + 10; 32]),
                index: u32::from(i),
            };
            let (tx, prev) = signed_pq_only_spend(i + 1, op, 100_000, false);
            coins.insert(
                op,
                OrderedUtxo::new_pq(prev, block::Height(1), (i as usize) + 1),
            );
            body.extend_from_slice(&tx.zcash_serialize_to_vec().unwrap());
            txs.push(Arc::new(tx));
        }

        let (mut coding, stripes) = slice_body_into_stripes(&body, 4, 2048);
        coding.tx_count = txs.len() + 1;

        let store = PreverifiedStore::new();
        let reader = Arc::new(MapParentReader {
            expected_parent: parent_hash,
            coins: Arc::new(coins.clone()),
            unavailable: false,
        });
        let verifier =
            StreamBlockVerifier::new(net.clone(), checker.clone(), store.clone(), reader);
        let block_id = block::Hash([0xaa; 32]);
        let session = verifier
            .start_block(block_id, header_bytes, cb_bytes, coding)
            .unwrap();
        // Feed stripes out of order (stripe 1 before stripe 0) to prove contiguous prefix buffering.
        for s in (0..stripes.len()).rev() {
            session.push_stripe(s, stripes[s].clone());
        }
        let (out_header, out_txs) = session.finish(stripes).await.expect("stream finish");
        assert_eq!(out_header, header);
        assert_eq!(out_txs.len(), coding.tx_count);

        let pv = store.take(&block_id).expect("preverified block stored");
        assert_eq!(pv.checked.len(), txs.len());
        assert_eq!(pv.parent_utxos.as_ref().unwrap().len(), txs.len());

        // Compare against canonical check_batch AND check_batch_with_preverified.
        let ids: Vec<_> = out_txs[1..].iter().map(UnminedTx::id).collect();
        let block = Block {
            header: Arc::new(header),
            transactions: txs,
        };
        let ctx = BlockContext {
            height: TEST_HEIGHT,
            time: DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap(),
            known_utxos: Arc::default(),
            parent_utxos: Arc::new(zs::ParentUtxos::new_for_test(parent_hash, coins)),
        };
        let (canonical, c_fresh) = checker.check_batch(&ctx, &block, &ids, true).unwrap();
        let (reused, r_fresh) = checker
            .check_batch_with_preverified(&ctx, &block, &ids, true, Some(&pv.checked))
            .unwrap();
        assert_eq!(c_fresh, ids.len());
        assert_eq!(r_fresh, ids.len());
        assert_eq!(reused, canonical);
    }

    #[tokio::test]
    async fn recovered_transactions_publish_only_completed_valid_checks() {
        check_partial_handoff(false).await;
        check_partial_handoff(true).await;
    }

    async fn check_partial_handoff(checks_only: bool) {
        struct Gated {
            reader: MapParentReader,
            started: mpsc::UnboundedSender<u32>,
        }
        impl ParentInputsReader for Gated {
            fn check_parent_inputs(
                &self,
                parent: block::Hash,
                ops: Arc<[OutPoint]>,
            ) -> ParentReadFuture {
                self.started.send(ops[0].index).unwrap();
                if ops[0].index < 2 {
                    self.reader.check_parent_inputs(parent, ops)
                } else {
                    Box::pin(std::future::pending())
                }
            }
        }
        let header = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
            .zcash_deserialize_into::<Block>()
            .unwrap()
            .header;
        let mut coins = HashMap::new();
        let mut txs = Vec::<UnminedTx>::new();
        for i in 0..4u8 {
            let op = OutPoint {
                hash: transaction::Hash([i + 10; 32]),
                index: i.into(),
            };
            let (tx, prev) = signed_pq_only_spend(i + 1, op, 100_000, i == 1);
            coins.insert(
                op,
                OrderedUtxo::new_pq(prev, block::Height(1), i as usize + 1),
            );
            txs.push(tx.into());
        }
        let net = test_network();
        let checker = make_checker(&net);
        let store = PreverifiedStore::new();
        let (started, mut requests) = mpsc::unbounded_channel();
        let reader = Gated {
            reader: MapParentReader {
                expected_parent: header.previous_block_hash,
                coins: Arc::new(coins),
                unavailable: false,
            },
            started,
        };
        let mut verifier = StreamBlockVerifier::new(net, checker, store.clone(), Arc::new(reader));
        // Two ordered slots make admission of group three a completion
        // barrier for group one. The last two reads never return.
        verifier.stream_chunks = false;
        verifier.stream_checks_only = checks_only;
        let id = block::Hash([0x34; 32]);
        let session = verifier
            .start_block(
                id,
                header.zcash_serialize_to_vec().unwrap(),
                make_coinbase(TEST_HEIGHT).zcash_serialize_to_vec().unwrap(),
                StreamBlockCoding {
                    stripes: 1,
                    k: 64,
                    part_bytes: 8192,
                    tx_count: 5,
                    body_bytes: txs.iter().map(UnminedTx::size).sum(),
                    max_block_bytes: MAX_BLOCK_BYTES,
                },
            )
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            session.push_recovered(txs[..2].to_vec());
            assert_eq!(requests.recv().await, Some(0));
            for i in 2..4 {
                session.push_recovered(vec![txs[i].clone()]);
                assert_eq!(requests.recv().await, Some(i as u32));
            }
            session.publish_partial().await;
        })
        .await
        .unwrap();
        assert_eq!(store.parent_map(&id).is_none(), checks_only);
        let pv = store.take(&id).unwrap();
        assert_eq!(pv.parent_utxos.is_none(), checks_only);
        assert_eq!(pv.parent_hash, header.previous_block_hash);
        assert_eq!(pv.checked.len(), 1);
        assert!(pv.checked.contains_key(&txs[0].id()));
    }

    #[tokio::test]
    async fn source_batches_restore_order_and_reject_stale_or_misframed_bytes() {
        check_source_order(false, 6).await;
    }

    #[tokio::test]
    async fn partial_group_preserves_order_and_fallback_with_an_invalid_signature() {
        check_source_order(true, 35).await;
    }

    async fn check_source_order(grouped: bool, count: u8) {
        let net = test_network();
        let checker = make_checker(&net);
        let header = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
            .zcash_deserialize_into::<Block>()
            .unwrap()
            .header;
        let headers = header.zcash_serialize_to_vec().unwrap();
        let cb = make_coinbase(TEST_HEIGHT).zcash_serialize_to_vec().unwrap();
        let mut body = Vec::new();
        let mut coins = HashMap::new();
        let mut expected = Vec::new();
        for i in 0..count {
            let op = OutPoint {
                hash: transaction::Hash([i + 20; 32]),
                index: 0,
            };
            let (tx, prev) = signed_pq_only_spend(i + 2, op, 100_000, i == 3);
            coins.insert(op, OrderedUtxo::new_pq(prev, block::Height(1), 1));
            body.extend(tx.zcash_serialize_to_vec().unwrap());
            expected.push(tx.unmined_id());
        }
        let (mut coding, stripes) = slice_body_into_stripes(&body, 2, 10_000);
        coding.tx_count = expected.len() + 1;
        assert!(SourcePlan::new(coding).is_some());
        let store = PreverifiedStore::new();
        let mut verifier = StreamBlockVerifier::new(
            net,
            checker,
            store.clone(),
            Arc::new(MapParentReader {
                expected_parent: header.previous_block_hash,
                coins: Arc::new(coins),
                unavailable: false,
            }),
        );
        verifier.stream_parts = true;
        if grouped {
            verifier.stream_auth_batch = true;
            verifier.stream_chunks = true;
            verifier.stream_fifo = true;
            verifier.stream_groups = true;
        }
        let start = |n, coding| {
            verifier
                .start_block(block::Hash([n; 32]), headers.clone(), cb.clone(), coding)
                .unwrap()
        };

        let session = start(1, coding);
        // Source 2 arrives twice. Finish must supply the missing first stripe.
        for ordinal in [4, 2, 2, 3] {
            session.push_source(ordinal, stripes[ordinal / 2][ordinal % 2].clone());
        }
        session.push_stripe(1, stripes[1].clone());
        let (_, txs) = session.finish(stripes.clone()).await.unwrap();
        assert_eq!(
            txs[1..].iter().map(UnminedTx::id).collect::<Vec<_>>(),
            expected
        );
        let checks = store.take(&block::Hash([1; 32])).unwrap();
        assert_eq!(checks.checked.len(), usize::from(count) - 1);
        assert!(!checks.checked.contains_key(&expected[3]));

        let session = start(2, coding);
        session.push_source(1, stripes[0][0].clone());
        assert!(session.finish(stripes.clone()).await.is_none());
        assert!(store.take(&block::Hash([2; 32])).is_none());

        let session = start(3, coding);
        session.push_source(usize::MAX, stripes[0][0].clone());
        assert!(session.finish(stripes.clone()).await.is_none());
        assert!(store.take(&block::Hash([3; 32])).is_none());

        // Evenly divisible body length alone does not prove transaction boundaries.
        body.resize(body.len() + expected.len(), 0);
        let (mut bad, stripes) = slice_body_into_stripes(&body, 2, 10_000);
        bad.tx_count = coding.tx_count;
        assert!(SourcePlan::new(bad).is_some());
        assert!(start(4, bad).finish(stripes).await.is_none());
        assert!(store.take(&block::Hash([4; 32])).is_none());
        bad.body_bytes -= 1;
        assert!(SourcePlan::new(bad).is_none());
    }

    #[tokio::test]
    async fn chunked_finish_passes_a_stalled_lookup_and_restores_wire_order() {
        check_stalled_lookup(false, batches::CHUNK_LIMIT, false).await;
    }

    #[tokio::test]
    async fn six_chunks_pass_a_stalled_lookup_and_restore_wire_order() {
        check_stalled_lookup(true, batches::SIX_CHUNKS, false).await;
    }

    #[tokio::test]
    async fn grouped_chunks_progress_while_a_parent_read_waits() {
        check_stalled_lookup(true, batches::SIX_CHUNKS, true).await;
    }

    async fn check_stalled_lookup(six_chunks: bool, limit: usize, grouped: bool) {
        // Fill every slot. Releasing the second lookup must admit another
        // chunk even while the first lookup still waits.
        struct Gated(mpsc::UnboundedSender<(usize, oneshot::Sender<()>)>);
        impl ParentInputsReader for Gated {
            fn check_parent_inputs(
                &self,
                _: block::Hash,
                outpoints: Arc<[OutPoint]>,
            ) -> ParentReadFuture {
                let (send, recv) = oneshot::channel();
                self.0.send((outpoints[0].index as usize, send)).unwrap();
                Box::pin(async move {
                    let _ = recv.await;
                    zs::ParentInputs::Inconclusive
                })
            }
        }

        let mut expected = Vec::new();
        let mut body = Vec::new();
        let mut width = None;
        for i in 0..=limit {
            let op = OutPoint {
                hash: transaction::Hash([0x43; 32]),
                index: i as u32,
            };
            let (tx, _) = signed_pq_only_spend(i as u8 + 1, op, 100_000, false);
            let bytes = tx.zcash_serialize_to_vec().unwrap();
            assert_eq!(*width.get_or_insert(bytes.len()), bytes.len());
            // Repeated spends test assembly only. The reader supplies no coins.
            let count = if i == limit { 17 } else { parts::MAX_CHUNK };
            body.extend(bytes.repeat(count));
            expected.extend(std::iter::repeat_n(tx.unmined_id(), count));
        }
        let (mut coding, stripes) = slice_body_into_stripes(&body, 64, 65_536);
        coding.tx_count = expected.len() + 1;
        let (send, mut requests) = mpsc::unbounded_channel();
        let net = test_network();
        let checker = make_checker(&net);
        let store = PreverifiedStore::new();
        let mut verifier =
            StreamBlockVerifier::new(net, checker, store.clone(), Arc::new(Gated(send)));
        verifier.stream_parts = true;
        verifier.stream_chunks = true;
        verifier.stream_six = six_chunks;
        if grouped {
            verifier.stream_auth_batch = true;
            verifier.stream_fifo = true;
            verifier.stream_groups = true;
        }
        let id = block::Hash([0x27; 32]);
        let header = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
            .zcash_deserialize_into::<Block>()
            .unwrap()
            .header;
        let session = verifier
            .start_block(
                id,
                header.zcash_serialize_to_vec().unwrap(),
                make_coinbase(TEST_HEIGHT).zcash_serialize_to_vec().unwrap(),
                coding,
            )
            .unwrap();

        let release = async {
            let mut slots = HashMap::new();
            for _ in 0..limit {
                let (i, permit) = requests.recv().await.unwrap();
                assert!(i < limit);
                assert!(slots.insert(i, permit).is_none());
            }
            assert!(requests.try_recv().is_err());
            slots.remove(&1).unwrap().send(()).unwrap();
            let (last, permit) = requests.recv().await.unwrap();
            assert_eq!(last, limit);
            permit.send(()).unwrap();
            for (_, permit) in slots {
                permit.send(()).unwrap();
            }
        };
        let (finished, ()) = tokio::time::timeout(Duration::from_secs(8), async {
            tokio::join!(session.finish(stripes), release)
        })
        .await
        .unwrap();
        let (_, txs) = finished.unwrap();
        assert_eq!(
            txs[1..].iter().map(UnminedTx::id).collect::<Vec<_>>(),
            expected
        );
        assert!(store.take(&id).unwrap().checked.is_empty());
    }

    #[tokio::test]
    async fn stream_verify_skips_invalid_pq_sig_without_early_reject() {
        let net = test_network();
        let checker = make_checker(&net);
        let mut header = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
            .zcash_deserialize_into::<Block>()
            .unwrap()
            .header
            .as_ref()
            .clone();
        let parent_hash = block::Hash([0x43; 32]);
        header.previous_block_hash = parent_hash;
        header.time = DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap();
        let header_bytes = header.zcash_serialize_to_vec().unwrap();
        let cb_bytes = make_coinbase(TEST_HEIGHT).zcash_serialize_to_vec().unwrap();

        let mut coins = HashMap::new();
        let mut body = Vec::new();
        let mut txs = Vec::new();
        for (i, corrupt) in [(0u8, false), (1u8, true), (2u8, false), (3u8, false)] {
            let op = OutPoint {
                hash: transaction::Hash([i + 30; 32]),
                index: 0,
            };
            let (tx, prev) = signed_pq_only_spend(i + 5, op, 100_000, corrupt);
            coins.insert(
                op,
                OrderedUtxo::new_pq(prev, block::Height(1), (i as usize) + 1),
            );
            body.extend_from_slice(&tx.zcash_serialize_to_vec().unwrap());
            txs.push(Arc::new(tx));
        }

        let (mut coding, stripes) = slice_body_into_stripes(&body, 8, 4096);
        coding.tx_count = txs.len() + 1;
        let store = PreverifiedStore::new();
        let reader = Arc::new(MapParentReader {
            expected_parent: parent_hash,
            coins: Arc::new(coins.clone()),
            unavailable: false,
        });
        let mut verifier =
            StreamBlockVerifier::new(net.clone(), checker.clone(), store.clone(), reader);
        verifier.stream_auth_batch = true;
        let block_id = block::Hash([0xbb; 32]);
        let session = verifier
            .start_block(block_id, header_bytes, cb_bytes, coding)
            .unwrap();
        for (s, st) in stripes.iter().enumerate() {
            session.push_stripe(s, st.clone());
        }
        let (_, out_txs) = session
            .finish(stripes)
            .await
            .expect("must not reject early before Merkle binding");
        let pv = store.take(&block_id).unwrap();
        // The verifier skips the corrupted signature in the second transaction.
        assert_eq!(pv.checked.len(), 3);
        assert!(!pv.checked.contains_key(&out_txs[2].id()));

        // Canonical check_batch_with_preverified MUST return None for the invalid tx #1
        // (matching canonical check_batch so block::Verifier routes it to full tx::Verifier).
        let ids: Vec<_> = out_txs[1..].iter().map(UnminedTx::id).collect();
        let block = Block {
            header: Arc::new(header),
            transactions: txs,
        };
        let ctx = BlockContext {
            height: TEST_HEIGHT,
            time: DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap(),
            known_utxos: Arc::default(),
            parent_utxos: Arc::new(zs::ParentUtxos::new_for_test(parent_hash, coins)),
        };
        let (canonical, c_fresh) = checker.check_batch(&ctx, &block, &ids, true).unwrap();
        let (reused, r_fresh) = checker
            .check_batch_with_preverified(&ctx, &block, &ids, true, Some(&pv.checked))
            .unwrap();
        assert_eq!(c_fresh, 3);
        assert_eq!(r_fresh, 3);
        assert!(
            reused[0].is_some()
                && reused[1].is_none()
                && reused[2].is_some()
                && reused[3].is_some()
        );
        assert_eq!(reused, canonical);
    }

    #[tokio::test]
    async fn stream_verify_handles_unready_parent_nonzero_padding_and_eviction() {
        let net = test_network();
        let checker = make_checker(&net);
        let mut header = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
            .zcash_deserialize_into::<Block>()
            .unwrap()
            .header
            .as_ref()
            .clone();
        let parent_hash = block::Hash([0x44; 32]);
        header.previous_block_hash = parent_hash;
        header.time = DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap();
        let header_bytes = header.zcash_serialize_to_vec().unwrap();
        let cb_bytes = make_coinbase(TEST_HEIGHT).zcash_serialize_to_vec().unwrap();

        let op = OutPoint {
            hash: transaction::Hash([0x77; 32]),
            index: 0,
        };
        let (tx, prev) = signed_pq_only_spend(9, op, 100_000, false);
        let body = tx.zcash_serialize_to_vec().unwrap();
        let (mut coding, stripes) = slice_body_into_stripes(&body, 2, 4096);
        coding.tx_count = 2;

        // 1. Unready parent: still finishes UnminedTxs, stores 0 speculative PQ checks.
        let store = PreverifiedStore::new();
        let unready_reader = Arc::new(MapParentReader {
            expected_parent: parent_hash,
            coins: Arc::new(HashMap::from([(
                op,
                OrderedUtxo::new_pq(prev.clone(), block::Height(1), 1),
            )])),
            unavailable: true,
        });
        let verifier = StreamBlockVerifier::new(
            net.clone(),
            checker.clone(),
            store.clone(),
            unready_reader.clone(),
        );
        let bid1 = block::Hash([0xc1; 32]);
        let s1 = verifier
            .start_block(bid1, header_bytes.clone(), cb_bytes.clone(), coding)
            .unwrap();
        s1.push_stripe(0, stripes[0].clone());
        let (_, txs) = s1
            .finish(stripes.clone())
            .await
            .expect("parses without parent");
        assert_eq!(txs.len(), 2);
        let pv1 = store.take(&bid1).unwrap();
        assert!(pv1.parent_utxos.is_none());
        assert!(pv1.checked.is_empty());

        // 2. Non-zero padding byte past body_bytes -> finish returns None and inserts nothing.
        let mut bad_stripes = stripes.clone();
        let last_part = bad_stripes.last_mut().unwrap().last_mut().unwrap();
        let mut bytes = last_part.to_vec();
        *bytes.last_mut().unwrap() = 0x55;
        *last_part = Arc::from(bytes);
        let bid2 = block::Hash([0xc2; 32]);
        let s2 = verifier
            .start_block(bid2, header_bytes.clone(), cb_bytes.clone(), coding)
            .unwrap();
        assert!(s2.finish(bad_stripes).await.is_none());
        assert!(store.take(&bid2).is_none());

        // 3. Intra-block spend guard: if op is in known_utxos, check_batch_with_preverified refuses reuse.
        let mut fake_checked = HashMap::new();
        let tx_unmined = UnminedTx::from(tx.clone());
        fake_checked.insert(
            tx_unmined.id(),
            (
                op,
                CheckedTransaction {
                    miner_fee: 10_000u64.try_into().unwrap(),
                    sigops: 0,
                    pq_inputs: 1,
                },
            ),
        );
        let ctx_intra = BlockContext {
            height: TEST_HEIGHT,
            time: DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap(),
            known_utxos: Arc::new(HashMap::from([(
                op,
                OrderedUtxo::new_pq(prev, block::Height(1), 1),
            )])),
            parent_utxos: Arc::default(),
        };
        let block = Block {
            header: Arc::new(header.clone()),
            transactions: vec![Arc::new(tx)],
        };
        // Passing an intra-block outpoint in known_utxos MUST refuse to reuse fake_checked
        // and return None (fresh=0), keeping intra-block spends on the normal verifier path.
        let (res, fresh) = checker
            .check_batch_with_preverified(
                &ctx_intra,
                &block,
                &[tx_unmined.id()],
                true,
                Some(&fake_checked),
            )
            .unwrap();
        assert_eq!(fresh, 0);
        assert!(res[0].is_none());

        // 4. PreverifiedStore bounded eviction beyond MAX_PREVERIFIED_BLOCKS (8).
        for idx in 0..(MAX_PREVERIFIED_BLOCKS + 3) {
            store.insert(Arc::new(PreverifiedBlock {
                block_hash: block::Hash([idx as u8; 32]),
                parent_hash,
                height: TEST_HEIGHT,
                time: DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap(),
                upgrade: NetworkUpgrade::Nu8,
                parent_utxos: None,
                checked: HashMap::new(),
            }));
        }
        // Oldest 3 entries evicted; newest 8 retained.
        for idx in 0..3 {
            assert!(store.take(&block::Hash([idx as u8; 32])).is_none());
        }
        for idx in 3..(MAX_PREVERIFIED_BLOCKS + 3) {
            assert!(store.take(&block::Hash([idx as u8; 32])).is_some());
        }
    }

    /// Release-mode 32,039-spend Cold 11 benchmark comparing whole-block serial Plain,
    /// whole-block parallel Plain UnminedTx, burst StreamBlockSession (t=0), and live
    /// recorded WAN stripe arrival schedules from `SCHEDULES_JSON`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    #[ignore = "requires COLD_BATCHES and optional SCHEDULES_JSON fixtures"]
    async fn stream16_cold11_release_benchmark() {
        let base = std::path::PathBuf::from(std::env::var_os("COLD_BATCHES").unwrap());
        let mut coins = HashMap::new();
        let mut body = Vec::with_capacity(256_000_000);
        let mut count = 0usize;
        for i in 0..9 {
            let raw = std::fs::read_to_string(base.join(format!("{i}.fund"))).unwrap();
            let funding = hex::decode(raw.trim())
                .unwrap()
                .zcash_deserialize_into::<Transaction>()
                .unwrap();
            for (outpoint, coin) in transparent::new_transaction_ordered_outputs(
                &funding,
                funding.hash(),
                i + 1,
                block::Height(1),
            ) {
                assert!(coins.insert(outpoint, coin).is_none());
            }
            let file = std::fs::File::open(base.join(format!("{i}.hex"))).unwrap();
            for line in BufReader::new(file).lines().take(32_039 - count) {
                body.extend(hex::decode(line.unwrap()).unwrap());
                count += 1;
            }
        }
        assert_eq!(count, 32_039);
        assert_eq!(body.len(), 255_991_610);

        let net = test_network();
        let checker = make_checker(&net);
        let parent_hash = block::Hash([16; 32]);
        let mut header = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
            .zcash_deserialize_into::<Block>()
            .unwrap()
            .header
            .as_ref()
            .clone();
        header.previous_block_hash = parent_hash;
        header.time = DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap();
        let header_bytes = header.zcash_serialize_to_vec().unwrap();
        let cb_bytes = make_coinbase(TEST_HEIGHT).zcash_serialize_to_vec().unwrap();

        let (mut coding, stripes) = slice_body_into_stripes(&body, 64, 65_536);
        assert_eq!(coding.stripes, 62);
        coding.tx_count = count + 1;

        let parent_utxos_full = Arc::new(zs::ParentUtxos::new_for_test(parent_hash, coins.clone()));
        let context = BlockContext {
            height: TEST_HEIGHT,
            time: DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap(),
            known_utxos: Arc::default(),
            parent_utxos: Arc::clone(&parent_utxos_full),
        };

        // 1. Baseline: whole-block serial Plain deserialize + parallel UnminedId + check_batch
        let t0 = Instant::now();
        let mut cursor = body.as_slice();
        let serial_txs: Vec<Arc<Transaction>> = (0..count)
            .map(|_| Arc::new(Transaction::zcash_deserialize(&mut cursor).unwrap()))
            .collect();
        assert!(cursor.is_empty());
        let serial_parse_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let t1 = Instant::now();
        let serial_ids: Vec<_> = serial_txs.par_iter().map(|tx| tx.unmined_id()).collect();
        let serial_hash_ms = t1.elapsed().as_secs_f64() * 1000.0;
        let t2 = Instant::now();
        let serial_block = Block {
            header: Arc::new(header.clone()),
            transactions: serial_txs,
        };
        let (canonical_res, fresh) = checker
            .check_batch(&context, &serial_block, &serial_ids, true)
            .unwrap();
        assert_eq!(fresh, count);
        let serial_pq_ms = t2.elapsed().as_secs_f64() * 1000.0;
        let serial_total_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let canonical_pairs: Vec<(UnminedTxId, CheckedTransaction)> = serial_ids
            .iter()
            .copied()
            .zip(canonical_res.into_iter().map(Option::unwrap))
            .collect();
        println!(
            "BENCH mode=whole_serial_plain parse_ms={serial_parse_ms:.2} hash_ms={serial_hash_ms:.2} pq_ms={serial_pq_ms:.2} total_ms={serial_total_ms:.2}"
        );

        // 2. Layer 1: zero-alloc scan_v7_tx_len_slices + parallel fused UnminedTx + check_batch
        let flat_parts: Vec<&[u8]> = stripes
            .iter()
            .flat_map(|s| s.iter().map(|p| p.as_ref()))
            .collect();
        let t0 = Instant::now();
        let mut ranges = Vec::with_capacity(count);
        let mut off = 0usize;
        while off < coding.body_bytes {
            match scan_v7_tx_len_slices(&flat_parts, coding.part_bytes, off, coding.body_bytes) {
                V7TxScan::Complete(len) => {
                    ranges.push((off, len));
                    off += len;
                }
                other => panic!("unexpected scan {other:?} at {off}"),
            }
        }
        assert_eq!(ranges.len(), count);
        let scan_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let t1 = Instant::now();
        let par_unmined: Vec<UnminedTx> = ranges
            .par_iter()
            .with_min_len(32)
            .map(|&(start, len)| {
                let first = &flat_parts[start / coding.part_bytes][start % coding.part_bytes..];
                if let Some(bytes) = first.get(..len) {
                    let mut input = bytes;
                    let tx = Transaction::zcash_deserialize_bounded(&mut input).unwrap();
                    return UnminedTx::from_parsed(tx, len);
                }
                let mut joined = Vec::with_capacity(len);
                joined.extend_from_slice(first);
                for part in &flat_parts[start / coding.part_bytes + 1..] {
                    joined.extend_from_slice(&part[..part.len().min(len - joined.len())]);
                    if joined.len() == len {
                        let mut input = joined.as_slice();
                        let tx = Transaction::zcash_deserialize_bounded(&mut input).unwrap();
                        return UnminedTx::from_parsed(tx, len);
                    }
                }
                unreachable!()
            })
            .collect();
        let par_parse_hash_ms = t1.elapsed().as_secs_f64() * 1000.0;
        let par_ids: Vec<_> = par_unmined.iter().map(UnminedTx::id).collect();
        let par_txs: Vec<_> = par_unmined
            .iter()
            .map(|u| Arc::clone(u.transaction()))
            .collect();
        assert_eq!(par_ids, serial_ids);
        let t2 = Instant::now();
        let par_block = Block {
            header: Arc::new(header.clone()),
            transactions: par_txs,
        };
        let (par_res, par_fresh) = checker
            .check_batch(&context, &par_block, &par_ids, true)
            .unwrap();
        assert_eq!(par_fresh, count);
        let par_pq_ms = t2.elapsed().as_secs_f64() * 1000.0;
        let par_total_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let par_pairs: Vec<_> = par_ids
            .iter()
            .copied()
            .zip(par_res.into_iter().map(Option::unwrap))
            .collect();
        assert_eq!(par_pairs, canonical_pairs);
        println!(
            "BENCH mode=whole_parallel_plain scan_ms={scan_ms:.2} parse_hash_ms={par_parse_hash_ms:.2} pq_ms={par_pq_ms:.2} total_ms={par_total_ms:.2}"
        );

        // 3. Layer 2: StreamBlockSession — burst (t=0) AND real recorded stripe arrival schedules.
        let reader = Arc::new(MapParentReader {
            expected_parent: parent_hash,
            coins: Arc::new(coins),
            unavailable: false,
        });
        let mut schedules: Vec<(String, Vec<f64>)> = vec![("burst_t0".to_string(), vec![0.0; 62])];
        if let Some(sched_path) = std::env::var_os("SCHEDULES_JSON") {
            let text = std::fs::read_to_string(sched_path).unwrap();
            // Minimal parser for our known schedules.json format: `"name": { ... "times_ms": [ ... ] }`
            let mut rest = text.as_str();
            while let Some(pos) = rest.find("\"times_ms\"") {
                let prefix = &rest[..pos];
                let name = prefix
                    .rsplit("\"desc\"")
                    .nth(1)
                    .and_then(|s| s.rsplit('"').nth(1))
                    .unwrap_or("sched")
                    .to_string();
                let after = &rest[pos..];
                let lb = after.find('[').unwrap();
                let rb = after[lb..].find(']').unwrap() + lb;
                let mut times: Vec<f64> = after[lb + 1..rb]
                    .split(',')
                    .filter_map(|tok| tok.trim().parse::<f64>().ok())
                    .collect();
                assert_eq!(times.len(), 62);
                let extras = after[rb + 1..].split_once('}').unwrap().0;
                if let Some((_, part_times)) = extras.split_once(r#""part_times_ms""#) {
                    let parts = part_times
                        .split_once('[')
                        .unwrap()
                        .1
                        .split_once(']')
                        .unwrap()
                        .0;
                    times.extend(parts.split(',').map(|t| t.trim().parse::<f64>().unwrap()));
                    assert_eq!(
                        times.len(),
                        62 + coding.body_bytes.div_ceil(coding.part_bytes)
                    );
                }
                schedules.push((name, times));
                rest = &after[rb + 1..];
            }
        }

        for (idx, (name, raw_times)) in schedules.iter().enumerate() {
            let min_t = raw_times.iter().copied().fold(f64::INFINITY, f64::min);
            let max_t = raw_times.iter().copied().fold(f64::NEG_INFINITY, f64::max);
            let span_ms = (max_t - min_t).max(0.0);
            let mut order: Vec<(usize, f64)> = raw_times
                .iter()
                .enumerate()
                .map(|(s, &t)| (s, (t - min_t).max(0.0)))
                .collect();
            order.sort_by(|a, b| a.1.total_cmp(&b.1));

            let store = PreverifiedStore::new();
            let verifier = StreamBlockVerifier::new(
                net.clone(),
                checker.clone(),
                store.clone(),
                reader.clone(),
            );
            let bid = block::Hash([0x80 + idx as u8; 32]);
            let session = verifier
                .start_block(bid, header_bytes.clone(), cb_bytes.clone(), coding)
                .unwrap();

            let start = Instant::now();
            for (s, rel_ms) in order {
                if rel_ms > 0.0 {
                    let target = start + Duration::from_secs_f64(rel_ms / 1000.0);
                    let now = Instant::now();
                    if target > now {
                        tokio::time::sleep(target - now).await;
                    }
                }
                if s < coding.stripes {
                    session.push_stripe(s, stripes[s].clone());
                } else {
                    let ordinal = s - coding.stripes;
                    let stripe = ordinal / coding.k;
                    // Missing or late sources reach the session at stripe decode.
                    if verifier.stream_parts && raw_times[s] < raw_times[stripe] {
                        session
                            .push_source(ordinal, Arc::clone(&stripes[stripe][ordinal % coding.k]));
                    }
                }
            }
            let last_stripe_at = Instant::now();
            let (_h, streamed_txs) = session
                .finish(stripes.clone())
                .await
                .expect("stream finish");
            let finish_ms = last_stripe_at.elapsed().as_secs_f64() * 1000.0;

            let pv = store.take(&bid).expect("preverified stored");
            assert_eq!(pv.checked.len(), count);
            assert_eq!(pv.parent_utxos.as_ref().unwrap().len(), count);
            let streamed_ids: Vec<_> = streamed_txs[1..].iter().map(UnminedTx::id).collect();
            assert_eq!(streamed_ids, serial_ids);

            // Time canonical verifier reuse (`check_batch_with_preverified`) on the preverified block.
            let t_reuse = Instant::now();
            let reuse_txs: Vec<_> = streamed_txs[1..]
                .iter()
                .map(|u| Arc::clone(u.transaction()))
                .collect();
            let reuse_block = Block {
                header: Arc::new(header.clone()),
                transactions: reuse_txs,
            };
            let (reuse_res, reuse_fresh) = checker
                .check_batch_with_preverified(
                    &context,
                    &reuse_block,
                    &streamed_ids,
                    true,
                    Some(&pv.checked),
                )
                .unwrap();
            let reuse_ms = t_reuse.elapsed().as_secs_f64() * 1000.0;
            assert_eq!(reuse_fresh, count);
            let reuse_pairs: Vec<_> = streamed_ids
                .iter()
                .copied()
                .zip(reuse_res.into_iter().map(Option::unwrap))
                .collect();
            assert_eq!(reuse_pairs, canonical_pairs);
            let after_last_ms = finish_ms + reuse_ms;
            let total_ms = start.elapsed().as_secs_f64() * 1000.0;
            println!(
                "BENCH mode=stream_{name} span_ms={span_ms:.1} finish_ms={finish_ms:.2} reuse_ms={reuse_ms:.2} after_last_ms={after_last_ms:.2} total_ms={total_ms:.2} verified=32039"
            );
        }
    }
}

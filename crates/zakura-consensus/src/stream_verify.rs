//! BPv1 submits recovered transactions before it finishes assembly.
//! The receiver publishes only completed PQ checks. The block verifier checks
//! the header, transaction commitments, spent outpoint and parent coin before
//! reusing a result. It checks every missing or ineligible transaction normally.

mod fair;

use std::{
    collections::{HashMap, HashSet, VecDeque},
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, OnceLock, RwLock,
    },
    time::Duration,
};

use chrono::{DateTime, Utc};
#[cfg(test)]
use tokio::sync::mpsc;
use tokio::sync::{oneshot, Notify};
use tokio::task::JoinSet;
use tower::{Service, ServiceExt};

use zakura_chain::{
    block::{self, Header, MAX_BLOCK_BYTES},
    parameters::{Network, NetworkUpgrade},
    serialization::{TrustedPreallocate, ZcashDeserialize},
    transaction::{self, Transaction, UnminedTx, UnminedTxId},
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

/// Bounds from the admitted block descriptor.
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

/// Speculative PQ check results for one collecting block, strictly
/// bound to exact `(block_hash, parent_hash, height, time, upgrade)`.
#[derive(Debug)]
pub(crate) struct PreverifiedBlock {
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
    /// Eligible 1-input v7 PQ transactions verified against state at `parent_hash`, recording
    /// their exact spent outpoint so `block::Verifier` confirms it is external (`!known_utxos`).
    pub(crate) checked: HashMap<UnminedTxId, (transparent::OutPoint, CheckedTransaction)>,
}

/// Bounded store handing [`PreverifiedBlock`]s from BPv1's streaming session to
/// `block::Verifier` without polluting global mempool caches.
#[derive(Clone, Debug, Default)]
pub(crate) struct PreverifiedStore {
    inner: Arc<Mutex<VecDeque<(block::Hash, Arc<PreverifiedBlock>)>>>,
    schedule: Arc<fair::Schedule>,
}

impl PreverifiedStore {
    /// Creates an empty bounded store.
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) async fn canonical_stage(&self) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        self.schedule.canonical_stage().await
    }

    /// Inserts `entry`, evicting the oldest entry if the store is full.
    fn insert(&self, entry: Arc<PreverifiedBlock>) {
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

    /// Consumes the pre-verified results for `block_hash`, if present.
    pub(crate) fn take(&self, block_hash: &block::Hash) -> Option<Arc<PreverifiedBlock>> {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let pos = guard.iter().position(|(h, _)| h == block_hash)?;
        guard.remove(pos).map(|(_, v)| v)
    }
}

/// Boxed future for async read-state parent UTXO queries.
pub(crate) type ParentReadFuture = Pin<Box<dyn Future<Output = zs::ParentInputs> + Send + 'static>>;

/// Type-erased read-only state handle for incremental `CheckParentInputs` lookups.
pub(crate) trait ParentInputsReader: Send + Sync + 'static {
    /// Checks `outpoints` against the UTXO set at `parent`.
    fn check_parent_inputs(
        &self,
        parent: block::Hash,
        outpoints: Arc<[transparent::OutPoint]>,
    ) -> ParentReadFuture;
}

/// Adapter wrapping any `ReadState` Tower service.
#[derive(Clone)]
pub(crate) struct ReadStateParentAdapter<R> {
    read_state: R,
}

impl<R> ReadStateParentAdapter<R> {
    /// Creates a parent-input reader backed by `read_state`.
    pub(crate) fn new(read_state: R) -> Self {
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

/// Starts verification for an admitted BPv1 block.
#[derive(Clone)]
pub struct StreamBlockVerifier {
    network: Network,
    mempool_checked: MempoolChecked,
    preverified: PreverifiedStore,
    parent_reader: Arc<dyn ParentInputsReader>,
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
    pub(crate) fn new(
        network: Network,
        mempool_checked: MempoolChecked,
        preverified: PreverifiedStore,
        parent_reader: Arc<dyn ParentInputsReader>,
    ) -> Self {
        Self {
            network,
            mempool_checked,
            preverified,
            parent_reader,
        }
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

        let queue = Arc::new(Recovered::default());
        let (finish, done) = oneshot::channel();
        let session = PreverifiedBlock {
            block_hash: block_id,
            parent_hash,
            height,
            time,
            upgrade,
            checked: HashMap::new(),
        };
        tokio::spawn(run_stream_coordinator(
            self.clone(),
            session,
            coinbase_unmined.id().mined_id(),
            queue.clone(),
            done,
        ));
        Some(BlockStreamSession {
            queue,
            finish: Mutex::new(Some(finish)),
            remaining: std::sync::atomic::AtomicUsize::new(coding.tx_count - 1),
            preverified: self.preverified.clone(),
            aborted: AtomicBool::new(false),
        })
    }
}

// A session accepts at most the advertised number of non-coinbase
// transactions. Batch size and parent read concurrency do not limit admission.
#[derive(Default)]
struct Recovered {
    waiting: Mutex<VecDeque<UnminedTx>>,
    ready: Notify,
}

impl Recovered {
    fn push(&self, transactions: Vec<UnminedTx>) {
        self.waiting
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend(transactions);
        self.ready.notify_one();
    }

    async fn next(&self) -> Vec<UnminedTx> {
        loop {
            {
                let mut waiting = self
                    .waiting
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if !waiting.is_empty() {
                    let count = waiting.len().min(MAX_CHUNK);
                    return waiting.drain(..count).collect();
                }
            }
            self.ready.notified().await;
        }
    }
}

const MAX_BATCHES: usize = 6;
const MAX_CHUNK: usize = 1024;
type Finish = oneshot::Sender<oneshot::Sender<PreverifiedBlock>>;

/// The receiver owns one session for each admitted block.
pub struct BlockStreamSession {
    queue: Arc<Recovered>,
    finish: Mutex<Option<Finish>>,
    remaining: std::sync::atomic::AtomicUsize,
    preverified: PreverifiedStore,
    aborted: AtomicBool,
}

impl BlockStreamSession {
    /// Run a recovered stripe parser on the same workers as speculative checks.
    pub fn schedule_parse(&self, job: Box<dyn FnOnce() + Send>) {
        stream_pool().spawn_fifo(job);
    }

    /// Submit already parsed missing transactions. The parity receiver owns
    /// assembly and uses only checks completed when it calls publish_partial.
    pub fn push_recovered(&self, transactions: Vec<UnminedTx>) {
        if self
            .remaining
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                n.checked_sub(transactions.len())
            })
            .is_err()
        {
            return;
        }
        if !transactions.is_empty() {
            self.queue.push(transactions);
        }
    }

    fn take_finish(&self) -> Option<Finish> {
        self.finish
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    /// Publish completed checks without waiting for pending parent reads or jobs.
    pub async fn publish_partial(&self) {
        let Some(finish) = self.take_finish() else {
            return;
        };
        let (send, receive) = oneshot::channel();
        if finish.send(send).is_ok() {
            if let Ok(block) = receive.await {
                if !block.checked.is_empty() && !self.aborted.load(Ordering::Acquire) {
                    self.preverified.insert(Arc::new(block));
                }
            }
        }
    }

    /// Stop speculative work. Dropping the session also closes the finish channel.
    pub fn abort(&self) {
        self.aborted.store(true, Ordering::Release);
        self.take_finish();
    }
}

async fn run_stream_coordinator(
    verifier: StreamBlockVerifier,
    mut block: PreverifiedBlock,
    coinbase: transaction::Hash,
    queue: Arc<Recovered>,
    mut finish: oneshot::Receiver<oneshot::Sender<PreverifiedBlock>>,
) {
    let _session = verifier.preverified.schedule.register();
    let created = Arc::new(RwLock::new(HashSet::from([coinbase])));
    let mut pending = JoinSet::<Vec<StreamCheck>>::new();
    let mut absorb = |checks: Vec<StreamCheck>| {
        for (id, outpoint, checked) in checks {
            block.checked.insert(id, (outpoint, checked));
        }
    };
    loop {
        tokio::select! {
            biased;
            reply = &mut finish => {
                if let Ok(reply) = reply {
                    while let Some(result) = pending.try_join_next() {
                        if let Ok(checks) = result { absorb(checks); }
                    }
                    drop(pending);
                    let _ = reply.send(block);
                }
                return;
            }
            Some(result) = pending.join_next(), if !pending.is_empty() => {
                if let Ok(checks) = result { absorb(checks); }
            }
            batch = queue.next(), if pending.len() < MAX_BATCHES => {
                pending.spawn(check_batch(verifier.clone(), batch, created.clone(),
                    block.parent_hash, block.height, block.time, block.upgrade));
            }
        }
    }
}

async fn check_batch(
    verifier: StreamBlockVerifier,
    parsed: Vec<UnminedTx>,
    created_shared: Arc<RwLock<HashSet<transaction::Hash>>>,
    parent_hash: block::Hash,
    height: block::Height,
    time: DateTime<Utc>,
    upgrade: NetworkUpgrade,
) -> Vec<StreamCheck> {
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
            if upgrade >= NetworkUpgrade::Nu8 && MempoolChecked::direct_input(tx, &unmined.id()) {
                let op = tx.pq_inputs()[0].outpoint;
                if !created_guard.contains(&op.hash) && seen_ops.insert(op) {
                    outpoints.push(op);
                }
            }
        }
    }

    if outpoints.is_empty() {
        return Vec::new();
    }

    // Use only coins that state returned for the admitted parent.
    let parent_utxos = match verifier
        .parent_reader
        .check_parent_inputs(parent_hash, outpoints.into())
        .await
    {
        zs::ParentInputs::Unspent(utxos) if utxos.parent() == parent_hash => utxos,
        zs::ParentInputs::Unspent(_)
        | zs::ParentInputs::Missing(_)
        | zs::ParentInputs::ParentUnavailable
        | zs::ParentInputs::Inconclusive => {
            return Vec::new();
        }
    };
    let checker = verifier.mempool_checked.clone();
    let check = move |parsed: &[UnminedTx], conflicts: &HashSet<transaction::Hash>| {
        let res = checker.check_stream_batch(height, time, &parent_utxos, conflicts, parsed);
        let mut checked = Vec::with_capacity(res.len());
        for (unmined, item) in parsed.iter().zip(res) {
            if let Some((outpoint, checked_tx)) = item {
                checked.push((unmined.id(), outpoint, checked_tx));
            }
        }
        checked
    };
    check_groups(&verifier.preverified, parsed, &created_shared, check).await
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
#[cfg(target_os = "linux")]
#[allow(unsafe_code)]
fn stream_niceness(worker: usize) {
    let nice = 10;
    // SAFETY: setpriority takes integer arguments and targets this live thread.
    let rc = unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, nice) };
    if rc != 0 {
        tracing::warn!(worker, nice, error = %std::io::Error::last_os_error(), "stream priority unchanged");
    }
}

/// Dedicated CPU-budgeted Rayon pool used while QUIC/BPv1 is still receiving stripes,
/// reserving headroom for Tokio QUIC UDP I/O and BLAKE3 part verification.
fn stream_pool() -> &'static rayon::ThreadPool {
    static POOL: OnceLock<rayon::ThreadPool> = OnceLock::new();
    POOL.get_or_init(|| {
        let avail = std::thread::available_parallelism().map_or(4, usize::from);
        let threads = (avail / 2).clamp(1, 8);
        let builder = rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .thread_name(|i| format!("stream-verify-{i}"));
        #[cfg(target_os = "linux")]
        let builder = builder.start_handler(stream_niceness);
        builder.build().expect("stream verify rayon pool")
    })
}

// Two existing authorization groups give 16 spends per job. A 1,024-spend
// chunk submits at most 64 jobs to its existing pool.
const GROUP_SPENDS: usize = 2 * UnminedTx::AUTH_BATCH_SIZE;

type StreamCheck = (UnminedTxId, transparent::OutPoint, CheckedTransaction);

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
    store: &PreverifiedStore,
    parsed: Vec<UnminedTx>,
    created: &RwLock<HashSet<transaction::Hash>>,
    check: impl Fn(&[UnminedTx], &HashSet<transaction::Hash>) -> Vec<StreamCheck>
        + Send
        + Sync
        + 'static,
) -> Vec<StreamCheck> {
    store.schedule.stream_stage().await;
    let conflicts = conflicting_creators(&parsed, created);
    let count = parsed.len();
    let inputs = Arc::new((parsed, conflicts, check));
    let mut replies = Vec::with_capacity(count.div_ceil(GROUP_SPENDS));
    for start in (0..count).step_by(GROUP_SPENDS) {
        let batch = Arc::clone(&inputs);
        let (tx, rx) = oneshot::channel();
        let job = move || {
            if tx.is_closed() {
                return;
            }
            let (parsed, conflicts, check) = &*batch;
            let output = check(&parsed[start..(start + GROUP_SPENDS).min(count)], conflicts);
            drop(batch);
            let _ = tx.send(output);
        };
        stream_pool().spawn_fifo(job);
        replies.push(rx);
    }
    let mut checked = Vec::with_capacity(count);
    for reply in replies {
        if let Ok(group) = reply.await {
            checked.extend(group);
        }
    }
    checked
}

#[cfg(test)]
mod tests {
    use super::*;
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
                data: b"stream".to_vec(),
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

    fn make_checker(net: &Network) -> MempoolChecked {
        let state = service_fn(|_: zs::Request| async {
            Ok::<_, BoxError>(zs::Response::UnspentBestChainUtxo(None))
        });
        TxVerifier::new_for_tests(net, state).mempool_checked()
    }

    #[tokio::test]
    async fn recovered_transactions_publish_only_completed_valid_checks() {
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
        for i in 0..8u8 {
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
        let verifier = StreamBlockVerifier::new(net, checker, store.clone(), Arc::new(reader));
        // Seven requests fill six slots. Only the first read can complete,
        // so the seventh proves that the first batch finished.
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
                    tx_count: 9 + 17 * 64,
                    body_bytes: txs.iter().map(UnminedTx::size).sum(),
                    max_block_bytes: MAX_BLOCK_BYTES,
                },
            )
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            session.push_recovered(txs[..2].to_vec());
            assert_eq!(requests.recv().await, Some(0));
            for (i, tx) in txs.iter().enumerate().skip(2) {
                session.push_recovered(vec![tx.clone()]);
                assert_eq!(requests.recv().await, Some(i as u32));
            }
            // All six parent reads are stalled. Seventeen more stripes must
            // survive and coalesce into a full chunk and a final short one.
            for _ in 0..17 {
                session.push_recovered(vec![txs[0].clone(); 64]);
            }
            session.push_recovered(vec![txs[0].clone()]);
            assert_eq!(session.queue.next().await.len(), MAX_CHUNK);
            assert_eq!(session.queue.next().await.len(), 64);
            assert!(session.queue.waiting.lock().unwrap().is_empty());
            session.publish_partial().await;
        })
        .await
        .unwrap();
        let pv = store.take(&id).unwrap();
        assert_eq!(pv.parent_hash, header.previous_block_hash);
        assert_eq!(pv.checked.len(), 1);
        assert!(pv.checked.contains_key(&txs[0].id()));
    }

    #[tokio::test]
    async fn stream_excludes_intra_block_spends_and_bounds_retention() {
        let checker = make_checker(&test_network());
        let store = PreverifiedStore::new();
        let mut header = *zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
            .zcash_deserialize_into::<Block>()
            .unwrap()
            .header
            .as_ref();
        let parent_hash = block::Hash([0x44; 32]);
        header.previous_block_hash = parent_hash;
        header.time = DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap();
        let op = OutPoint {
            hash: transaction::Hash([0x77; 32]),
            index: 0,
        };
        let (tx, prev) = signed_pq_only_spend(9, op, 100_000, false);
        let mut fake_checked = HashMap::new();
        let tx_unmined = UnminedTx::from(tx.clone());
        fake_checked.insert(
            tx_unmined.id(),
            (
                op,
                CheckedTransaction {
                    miner_fee: 10_000u64.try_into().unwrap(),
                    sigops: 0,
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
            header: Arc::new(header),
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

        for idx in 0..(MAX_PREVERIFIED_BLOCKS + 3) {
            store.insert(Arc::new(PreverifiedBlock {
                block_hash: block::Hash([idx as u8; 32]),
                parent_hash,
                height: TEST_HEIGHT,
                time: DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap(),
                upgrade: NetworkUpgrade::Nu8,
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
}

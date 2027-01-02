//! Version 6 sessions share the BPv1 peer routine, path estimates and
//! framed QUIC streams. Symbol flow control is independent of demand feedback.
use super::super::{
    blocks::{BlockPhase, ClaimRelease, HeaderAdmissionResult, WorkId, VERIFY_DEADLINE},
    commitment::{
        check_block_commitments, commit_hash, commitment_script, verify_binding, CoinbaseBinding,
    },
    parity::{self as codec, Digest, Layout, Sources, Stripe, WIDTH},
    wire::Bpv1Message,
};
use super::*;
#[cfg(not(zakura_sim))]
use rayon::prelude::*;
use zakura_chain::transaction::{Transaction, UnminedTx};
use zakura_node_services::mempool::port::TxHint;
use zakura_rt::collections::HashMap as Map;
use zakura_rt::sync::oneshot;

#[cfg(test)]
mod lifecycle_tests;
mod recover;
mod relay;
mod transmit;
#[cfg(test)]
use codec::Roots;
use transmit::{Packet, Routes};

const K: usize = 64;
const PROFILE: u16 = 0xff05;
const MAX_STRIPES: usize = 512;
// Two consecutive packed symbols contain at least WIDTH bytes.
const PROFILE_STRIPES: usize = {
    let n = (2 * zakura_chain::block::MAX_BLOCK_BYTES as usize).div_ceil(K * WIDTH);
    if n > 512 {
        512
    } else {
        n
    }
};
const SYMBOL_QUEUE: usize = if PROFILE_STRIPES >= 256 {
    2048
} else {
    PROFILE_STRIPES * 8
};
const ANNOUNCE: u8 = 1;
const META: u8 = 2;
const SYMBOLS: u8 = 3;
const EARLY: u8 = 4;
const GRANT: u8 = 5;
const CANCEL: u8 = 6;
const NEED: u8 = 7;
const REPAIR: u8 = 8;
const FINISH: u8 = 9;
const OFFER: u8 = 11;
const FETCH: u8 = 12;

const CANCEL_MAP: u8 = 10;
const MESH_HELLO: u8 = 14;
const MESH_JOIN: u8 = 15;
const ROOTS: u8 = 16;
const MESH_RECEIPT: u8 = 17;

const TTL: Duration = Duration::from_secs(12);
const BATCH: usize = 8;
// The proposer sets the high bit on copies that must never trigger a relay.
const NO_FORWARD: u8 = 0x80;
const fn r() -> usize {
    68
}
fn record_size() -> usize {
    3 + WIDTH + 32 * r().next_power_of_two().ilog2() as usize
}
const MAX_ACTIVE: usize = 4;
pub(in crate::zakura::bpv1) const PREPARED: usize = 3;
const RECENT: usize = super::super::proposer::MAX_RECENT_COMMITMENTS;

/// Each active proposal queues at most one full pass and one direct repair per peer.
pub(in crate::zakura::bpv1) const SESSION_WRITES: u64 =
    (MAX_ACTIVE * PROFILE_STRIPES * (K + r()) * transmit::WRITE_BYTES) as u64;
const CONTROL_QUEUE: usize = 2048;
const PENDING: usize = 512;

/// Three cached proposals and one encode can coexist with four active blocks.
/// The receiver lease exceeds the proposal lease for every stripe count.
/// Allow an extra symbol queue for frames that precede the announcement.
pub(in crate::zakura::bpv1) const RESERVE: u64 = {
    let stripe = PROFILE_STRIPES * 68 * WIDTH;
    let receivers = MAX_ACTIVE as u64 * (5 * stripe as u64 + 16 * 1024 * 1024);
    let encoders =
        (PREPARED + 1) as u64 * ((PROFILE_STRIPES * 68 * (WIDTH + 128)) as u64 + 2 * 1024 * 1024);
    let symbols = (MAX_ACTIVE + 1) * SYMBOL_QUEUE * (BATCH * (WIDTH + 3 + 7 * 32) + 256);
    let controls = (MAX_ACTIVE * CONTROL_QUEUE + PENDING) * (PROFILE_STRIPES * 8 + 512);
    let metadata = MAX_ACTIVE * (600_000 + 2 * codec::MAX_BYTES + PROFILE_STRIPES * 32);
    receivers
        + encoders
        + (symbols + controls + metadata + RECENT * std::mem::size_of::<Issued>()) as u64
        + zakura_chain::block::MAX_BLOCK_BYTES
};

#[derive(Default)]
pub(super) struct State {
    pub(super) preparing: Mutex<()>,
    prepared: Mutex<PreparedCache>,
    active: Mutex<Map<block::Hash, Inbox>>,
    headers: Mutex<Option<watch::Sender<block::Hash>>>,
    #[cfg(any(test, zakura_sim))]
    recent: Mutex<VecDeque<(block::Hash, BlockPhase, Option<Coding>)>>,
    // A nearby receiver can request parity before the proposer reaches this relay.
    pending: Mutex<VecDeque<(Instant, block::Hash, Event)>>,
    work: AtomicU64,
    early_symbols: Mutex<VecDeque<(Instant, block::Hash, Event)>>,
    early_metadata: Mutex<VecDeque<(Instant, block::Hash, Event)>>,
    requested: Mutex<relay::Offers>,
    last_mesh: Mutex<Option<Instant>>,
}

#[derive(Clone)]
pub(super) struct Link {
    id: NodeId,
    gen: u64,
    ctrl: FramedSend,
    data: FramedSend,
    metadata: FramedSend,
    load: Option<watch::Receiver<ConnLoad>>,
    cancel: CancellationToken,
    mesh_hello: Arc<Mutex<Option<Instant>>>,
    // Slot numbers stay fixed for each connection generation.
    sent_slots: Arc<Mutex<Vec<NodeId>>>,
    import_delay_us: Arc<AtomicU64>,
    standing: Arc<Mutex<Option<(Instant, Vec<u8>)>>>,
}
impl Link {
    pub(super) fn new(
        id: NodeId,
        gen: u64,
        ctrl: FramedSend,
        data: FramedSend,
        metadata: FramedSend,
        load: Option<watch::Receiver<ConnLoad>>,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            id,
            gen,
            ctrl,
            data,
            metadata,
            load,
            cancel,
            mesh_hello: Arc::default(),
            sent_slots: Arc::default(),
            import_delay_us: Arc::default(),
            standing: Arc::default(),
        }
    }
}

// A miner may solve a previously issued template long after its symbols were evicted.
// Keep just the identities, roots and sizes needed to authenticate a restoration.
#[derive(Clone, Copy)]
struct Issued {
    commitment: Digest,
    identity: Digest,
    root: Digest,
    count: u32,
    bytes: u64,
}

#[derive(Default)]
struct PreparedCache {
    bodies: VecDeque<Arc<Prepared>>,
    issued: VecDeque<Issued>,
}

impl PreparedCache {
    fn remember(&mut self, entry: &Prepared) {
        let key = entry.commitment.commitment_hash;
        let root = entry.commitment.light_client_root;
        self.issued
            .retain(|p| p.commitment != key || p.root != root);
        if self.issued.len() == RECENT {
            self.issued.pop_back();
        }
        self.issued.push_front(Issued {
            commitment: key,
            identity: entry.identity,
            root,
            count: entry.commitment.coding.tx_count,
            bytes: entry.commitment.coding.body_bytes,
        });
    }
    fn insert(&mut self, entry: Arc<Prepared>) {
        if self.bodies.len() == PREPARED {
            self.bodies.pop_back();
        }
        self.remember(&entry);
        self.bodies.push_front(entry);
    }
}

struct Prepared {
    identity: Digest,
    commitment: PreparedCommitment,
    paths: TemplatePaths,
    sections: codec::sections::Sections,
    stripes: Vec<Stripe>,
    _lease: PoolLease,
}

fn binding_hash(
    chain_id: Digest,
    proposer_node: NodeId,
    coding: Coding,
    part_root: Digest,
) -> Digest {
    commit_hash(&CommitmentFields {
        chain_id,
        profile_id: PROFILE,
        coding,
        part_root,
        proposer_node,
        compact: None,
    })
}

fn coding(layout: &Layout) -> Coding {
    Coding {
        codec_id: PROFILE,
        body_bytes: layout.hints.iter().map(|(len, _)| *len as u64).sum(),
        tx_count: layout.hints.len() as u32 + 1,
        part_bytes: WIDTH as u32,
        stripes: layout.stripes as u32,
        k: K as u32,
        n: (layout.k + layout.r) as u32,
    }
}

pub(super) fn prepare(
    node: &SharedNode,
    light_client_root: Digest,
    identity: Digest,
    ids: &[UnminedTxId],
    body: &[u8],
    lengths: &[u32],
) -> Option<PreparedCommitment> {
    if ids.len() != lengths.len()
        || ids.is_empty()
        || ids.len() > codec::MAX_AFTER_COINBASE as usize
        || body.len() as u64 > zakura_chain::block::MAX_BLOCK_BYTES
    {
        return None;
    }
    let _guard = lock(&node.parity.preparing);
    {
        let mut cache = lock(&node.parity.prepared);
        if let Some(entry) = cache
            .bodies
            .iter()
            .find(|p| p.identity == identity && p.commitment.light_client_root == light_client_root)
            .cloned()
        {
            cache.remember(&entry);
            return Some(entry.commitment.clone());
        }
    }
    let entry = encode(node, light_client_root, identity, ids, body, lengths)?;
    let commitment = entry.commitment.clone();
    lock(&node.parity.prepared).insert(entry);
    Some(commitment)
}

fn encode(
    node: &SharedNode,
    light_client_root: Digest,
    identity: Digest,
    ids: &[UnminedTxId],
    body: &[u8],
    lengths: &[u32],
) -> Option<Arc<Prepared>> {
    let hints = ids
        .iter()
        .zip(lengths)
        .map(|(&id, &len)| (len as usize, TxHint::from(id).0))
        .collect();
    let layout = Layout::new(K, r(), hints, body.len())?;
    let coding = coding(&layout);
    if layout.stripes > PROFILE_STRIPES || coding.body_bytes != body.len() as u64 {
        return None;
    }
    let lease = node
        .memory
        .lease((layout.stripes * layout.r * (WIDTH + 128) + 2 * 1024 * 1024) as u64)?;
    let start = Instant::now();
    let mut offsets = Vec::with_capacity(ids.len());
    let mut offset = 0;
    for &len in lengths {
        offsets.push(offset);
        offset += len as usize;
    }
    let stripes: Vec<_> = codec::jobs(0..layout.stripes)
        .map(|s| {
            let source = (0..K)
                .map(|i| {
                    let mut symbol = vec![0; WIDTH];
                    if let Some(range) = layout.symbols.get(s + i * layout.stripes) {
                        for e in &layout.extents[range.clone()] {
                            let start = offsets[e.tx] + e.start;
                            symbol[e.offset..e.offset + e.len]
                                .copy_from_slice(&body[start..start + e.len]);
                        }
                    }
                    Some(symbol)
                })
                .collect();
            Stripe::encode(s, &source, layout.r)
        })
        .collect();
    let sections = codec::sections::Sections::new(&layout, &stripes)?;
    let part_root = sections.descriptor.root();
    let commitment_hash = binding_hash(node.chain_id, node.local_node, coding, part_root);
    let mut script = commitment_script(commitment_hash);
    script[4] = 4;
    let commitment = PreparedCommitment {
        commitment_hash,
        script,
        coding,
        part_root,
        light_client_root,
    };
    let (txid_siblings, auth_siblings) = template_paths(ids);
    let paths = TemplatePaths {
        txid_siblings,
        auth_siblings,
        tx_count: coding.tx_count,
        ..Default::default()
    };
    let entry = Arc::new(Prepared {
        identity,
        commitment: commitment.clone(),
        paths,
        sections,
        stripes,
        _lease: lease,
    });
    tracing::info!(
        stripes = coding.stripes,
        micros = start.elapsed().as_micros(),
        profile = PROFILE,
        parity_bytes = entry.sections.parity.len(),
        metadata_bytes = entry.sections.metadata.len(),
        mode = entry.sections.metadata[layout.stripes * 32 + 1],
        "parity_prepared"
    );
    Some(entry)
}

fn matches_header(block: &Block, entry: &Prepared) -> bool {
    let cb = &block.transactions[0];
    entry.paths.tx_count as usize == block.transactions.len()
        && check_txid_path(&block.header, cb, &entry.paths.txid_siblings).is_ok()
        && check_block_commitments(
            &block.header,
            cb,
            &entry.paths.auth_siblings,
            entry.commitment.light_client_root,
        )
        .is_ok()
}

fn cached(node: &SharedNode, block: &Block, key: Digest) -> Option<Arc<Prepared>> {
    let candidates: Vec<_> = lock(&node.parity.prepared)
        .bodies
        .iter()
        .filter(|p| p.commitment.commitment_hash == key)
        .cloned()
        .collect();
    candidates.into_iter().find(|p| matches_header(block, p))
}

fn restore(
    node: &SharedNode,
    block: &Block,
    key: Digest,
    server_transactions: Option<&[u8]>,
) -> Result<Arc<Prepared>, Bpv1PublishSkip> {
    use Bpv1PublishSkip::{CommitmentMismatch, EncodeFailed, NotPrepared, Serialize};
    // Serialize restores with template preparation. Never encode an unknown commitment.
    let _guard = lock(&node.parity.preparing);
    if let Some(entry) = cached(node, block, key) {
        return Ok(entry);
    }
    let issued: Vec<_> = lock(&node.parity.prepared)
        .issued
        .iter()
        .filter(|p| p.commitment == key)
        .copied()
        .collect();
    let first = issued.first().ok_or(NotPrepared)?;
    if first.count as usize != block.transactions.len() {
        return Err(CommitmentMismatch);
    }
    let cb = &block.transactions[0];
    let ids: Vec<_> = block.transactions[1..]
        .iter()
        .map(|tx| tx.unmined_id())
        .collect();
    let (txids, auth) = template_paths(&ids);
    check_txid_path(&block.header, cb, &txids).map_err(|_| CommitmentMismatch)?;
    let record = issued
        .iter()
        .find(|p| check_block_commitments(&block.header, cb, &auth, p.root).is_ok())
        .ok_or(CommitmentMismatch)?;
    let _scratch = node.memory.lease(record.bytes).ok_or(EncodeFailed)?;
    let coinbase = cb.zcash_serialize_to_vec().map_err(|_| Serialize)?;
    let server = server_transactions
        .and_then(|bytes| prepared_body_after_coinbase(bytes, block.transactions.len(), &coinbase))
        .filter(|bytes| {
            bytes.len() as u64 == record.bytes
                && compute_body_identity(record.count, bytes) == record.identity
        });
    let mut own = Vec::new();
    let mut lengths = Vec::with_capacity(ids.len());
    let mut total = 0u64;
    for tx in &block.transactions[1..] {
        let len = u32::try_from(tx.zcash_serialized_size()).map_err(|_| Serialize)?;
        total += u64::from(len);
        if total > record.bytes {
            return Err(CommitmentMismatch);
        }
        lengths.push(len);
    }
    if total != record.bytes {
        return Err(CommitmentMismatch);
    }
    let body = if let Some(bytes) = server {
        bytes
    } else {
        own.reserve_exact(record.bytes as usize);
        for tx in &block.transactions[1..] {
            tx.zcash_serialize(&mut own).map_err(|_| Serialize)?;
        }
        if compute_body_identity(record.count, &own) != record.identity {
            return Err(CommitmentMismatch);
        }
        &own
    };
    let entry =
        encode(node, record.root, record.identity, &ids, body, &lengths).ok_or(EncodeFailed)?;
    if entry.commitment.commitment_hash != key || !matches_header(block, &entry) {
        return Err(CommitmentMismatch);
    }
    lock(&node.parity.prepared).insert(entry.clone());
    Ok(entry)
}

pub(super) fn publish(
    node: &Arc<SharedNode>,
    block: &Block,
    id: block::Hash,
    key: Digest,
    header: Vec<u8>,
    server_transactions: Option<&[u8]>,
) -> Result<(), Bpv1PublishSkip> {
    let cb = &block.transactions[0];
    let prepared = match cached(node, block, key) {
        Some(entry) => entry,
        None => restore(node, block, key, server_transactions)?,
    };
    let binding = CoinbaseBinding {
        coinbase: cb
            .zcash_serialize_to_vec()
            .map_err(|_| Bpv1PublishSkip::Serialize)?,
        txid_siblings: prepared.paths.txid_siblings.clone(),
        auth_siblings: prepared.paths.auth_siblings.clone(),
        light_client_root: prepared.commitment.light_client_root,
    };
    let mut header = encode_frame(&Bpv1Message::HeaderMeta {
        header,
        binding,
        coding: prepared.commitment.coding,
        part_root: prepared.commitment.part_root,
        proposer_node: node.local_node,
        compact: None,
    })
    .map_err(|_| Bpv1PublishSkip::Serialize)?;
    prepared.sections.descriptor.append(&mut header.payload);
    if header.payload.len() + 33 > 600_000 {
        return Err(Bpv1PublishSkip::Serialize);
    }
    let (rx, _) = open(node, id, None).ok_or(Bpv1PublishSkip::NotPrepared)?;
    tracing::info!(block_id=%id,version=4,compact=true,"bpv1_proposer_form");
    let pause = node.tx_pause.begin(block.header.previous_block_hash, id);
    start(
        node,
        id,
        rx,
        Role::Proposer(prepared, header.payload, pause),
    );
    Ok(())
}

// A stalled setup can receive the same section from multiple connections.
// Only this path checks the committed digest before giving away a one-shot slot.
struct SectionFetch {
    descriptor: codec::sections::Descriptor,
    stripes: usize,
    suppliers: Vec<(NodeId, u64)>,
}

struct Inbox {
    events: mpsc::Sender<Event>,
    symbols: Option<mpsc::Sender<Event>>,
    owner: Option<(NodeId, u64)>,
    setup: bool,
    fetch: Option<Box<SectionFetch>>,
    // Keep identities only. A rejected announcement must not consume other suppliers' offers.
    alternatives: Vec<(NodeId, u64)>,
    metadata: Option<oneshot::Sender<Event>>,
    roots: Option<oneshot::Sender<Event>>,
    retirement: CancellationToken,
    // An idle proposer only waits for late sessions. Its slot can serve new work.
    idle_since: Option<Instant>,
    generation: u64,
    phase: Option<BlockPhase>,
    #[cfg(any(test, zakura_sim))]
    coding: Option<Coding>,
}

impl Inbox {
    fn section(&mut self, kind: u8) -> &mut Option<oneshot::Sender<Event>> {
        if kind == META {
            &mut self.metadata
        } else {
            &mut self.roots
        }
    }

    fn remember(&mut self, peer: NodeId, gen: u64) -> bool {
        if !self.setup
            || self.owner.is_some_and(|(id, _)| id == peer)
            || self
                .fetch
                .as_ref()
                .is_some_and(|fetch| fetch.suppliers.iter().any(|(id, _)| *id == peer))
            || self.alternatives.len() >= MAX_ACTIVE
            || self.alternatives.iter().any(|(id, _)| *id == peer)
        {
            return false;
        }
        self.alternatives.push((peer, gen));
        true
    }
}

impl State {
    fn header_updates(&self) -> watch::Receiver<block::Hash> {
        lock(&self.headers)
            .get_or_insert_with(|| watch::channel(block::Hash([0; 32])).0)
            .subscribe()
    }

    pub(super) fn header_admitted(&self, hash: block::Hash) {
        if let Some(sender) = lock(&self.headers).as_ref() {
            sender.send_replace(hash);
        }
    }

    fn transition(&self, id: block::Hash, phase: BlockPhase) -> Option<()> {
        let mut active = lock(&self.active);
        let inbox = active.get_mut(&id)?;
        if inbox.retirement.is_cancelled() {
            return None;
        }
        inbox.phase = Some(phase);
        // Keep one completed block per supplier available for relay repairs.
        // A newly verified block supersedes the previous repair window.
        let owner = inbox.owner;
        if phase == BlockPhase::Done {
            inbox.idle_since = Some(Instant::now());
            for (other, prior) in active.iter() {
                if *other != id && prior.phase == Some(BlockPhase::Done) && prior.owner == owner {
                    prior.retirement.cancel();
                }
            }
        }
        Some(())
    }

    #[cfg(any(test, zakura_sim))]
    pub(super) fn phase(&self, id: &block::Hash) -> Option<BlockPhase> {
        lock(&self.active)
            .get(id)
            .and_then(|inbox| inbox.phase)
            .or_else(|| {
                lock(&self.recent)
                    .iter()
                    .find(|(key, _, _)| key == id)
                    .map(|(_, p, _)| *p)
            })
    }

    #[cfg(any(test, zakura_sim))]
    pub(super) fn coding(&self, id: &block::Hash) -> Option<Coding> {
        lock(&self.active)
            .get(id)
            .and_then(|inbox| inbox.coding)
            .or_else(|| {
                lock(&self.recent)
                    .iter()
                    .find(|(key, _, _)| key == id)
                    .and_then(|(_, _, c)| *c)
            })
    }
    pub(super) fn committed(&self, id: block::Hash) {
        let mut active = lock(&self.active);
        if let Some(inbox) = active.get_mut(&id) {
            if inbox.owner.is_some() && matches!(inbox.phase, None | Some(BlockPhase::Collecting)) {
                inbox.phase = Some(BlockPhase::Retired);
                inbox.retirement.cancel();
            }
        }
        #[cfg(any(test, zakura_sim))]
        if let Some((_, phase, _)) = lock(&self.recent).iter_mut().find(|(key, _, _)| *key == id) {
            if *phase == BlockPhase::Fallback {
                *phase = BlockPhase::Retired;
            }
        }
    }

    fn set_idle(&self, id: block::Hash, generation: u64, idle: bool) -> Option<()> {
        let mut active = lock(&self.active);
        let inbox = active.get_mut(&id).filter(|p| p.generation == generation)?;
        if !idle {
            inbox.idle_since = None;
        } else {
            inbox.idle_since.get_or_insert_with(Instant::now);
        }
        Some(())
    }

    fn close(&self, id: block::Hash, generation: u64, mut retry: impl FnMut(NodeId, u64)) {
        let mut active = lock(&self.active);
        // A new solve may already have reopened the same block.
        if active
            .get(&id)
            .is_none_or(|inbox| inbox.generation != generation)
        {
            return;
        }
        let Some(inbox) = active.remove(&id) else {
            return;
        };
        #[cfg(any(test, zakura_sim))]
        if let Some(phase) = inbox.phase {
            let phase = match phase {
                BlockPhase::Collecting | BlockPhase::Verifying => BlockPhase::Fallback,
                other => other,
            };
            let mut recent = lock(&self.recent);
            recent.retain(|(key, _, _)| *key != id);
            recent.push_front((id, phase, inbox.coding));
            recent.truncate(64);
        }
        // Restore unused offers before another announcement can open this hash.
        if inbox.setup && !inbox.retirement.is_cancelled() {
            lock(&self.requested).failed(id, &inbox);
            for &(peer, gen) in &inbox.alternatives {
                retry(peer, gen);
            }
        }
        drop(active);
        drop(inbox);
    }

    fn retirement(&self, id: block::Hash) -> Option<CancellationToken> {
        Some(lock(&self.active).get(&id)?.retirement.clone())
    }

    pub(super) fn retire_failed_proposal(&self, id: block::Hash) {
        if let Some(inbox) = lock(&self.active).get(&id).filter(|i| i.owner.is_none()) {
            inbox.retirement.cancel();
        }
    }
}

struct Incoming {
    control: mpsc::Receiver<Event>,
    symbols: mpsc::Receiver<Event>,
    metadata: oneshot::Receiver<Event>,
    roots: oneshot::Receiver<Event>,
    batch: Vec<Event>,
    batch_limit: usize,
    batches: usize,
    frames: usize,
}

impl Incoming {
    async fn recv(&mut self) -> Option<Event> {
        if self.batch_limit == 1 {
            return zakura_rt::select! {
                event=self.control.recv()=>event,
                event=self.symbols.recv()=>event,
            };
        }
        if !self.batch.is_empty() {
            return self.control.try_recv().ok().or_else(|| self.batch.pop());
        }
        zakura_rt::select! {
            event=self.control.recv()=>event,
            n=self.symbols.recv_many(&mut self.batch,self.batch_limit)=>{
                if n==0 {return None;}
                self.batches+=1; self.frames+=n;
                self.batch.reverse();
                self.batch.pop()
            }
        }
    }
}

struct Event {
    peer: NodeId,
    gen: u64,
    kind: u8,
    bytes: Vec<u8>,
}
impl Event {
    fn body(&self) -> &[u8] {
        &self.bytes[33..]
    }
}

enum Role {
    Proposer(
        Arc<Prepared>,
        Vec<u8>,
        Option<crate::zakura::tx_relay::pause::Lease>,
    ),
    Receiver(Event, bool),
}

fn frame(id: block::Hash, kind: u8, body: &[u8]) -> Frame {
    let mut f = frame_with_capacity(id, kind, body.len());
    f.payload.extend_from_slice(body);
    f
}

fn stream_message(kind: u8) -> u16 {
    match kind {
        META => message_type::PARITY_METADATA,
        ANNOUNCE | ROOTS | SYMBOLS => message_type::PARITY_DATA,
        _ => message_type::PARITY_CONTROL,
    }
}

fn frame_with_capacity(id: block::Hash, kind: u8, body_len: usize) -> Frame {
    let mut payload = Vec::with_capacity(33 + body_len);
    payload.extend_from_slice(&id.0);
    payload.push(kind);
    Frame {
        message_type: stream_message(kind),
        flags: 0,
        payload,
    }
}

fn open(
    node: &SharedNode,
    id: block::Hash,
    owner: Option<(NodeId, u64)>,
) -> Option<(Incoming, bool)> {
    let mut active = lock(&node.parity.active);
    if let Some(inbox) = active.get_mut(&id) {
        if let Some((peer, gen)) = owner {
            // A late miner can supply repairs after a relay delivered the sections.
            if inbox.remember(peer, gen) || (!inbox.setup && inbox.owner.is_some()) {
                let _ = inbox.events.try_send(offer(id, peer, gen));
            }
        }
        return None;
    }
    // Count by identity so reconnecting cannot reserve every receive slot.
    if let Some((peer, _)) = owner {
        if active
            .values()
            .filter(|inbox| {
                inbox.phase != Some(BlockPhase::Done)
                    && inbox.owner.is_some_and(|(id, _)| id == peer)
            })
            .count()
            >= MAX_ACTIVE / 2
        {
            return None;
        }
    }
    let mut offers = owner.map(|_| lock(&node.parity.requested));
    let retry = match (&offers, owner) {
        (Some(pending), Some(source)) => pending.admit(id, source)?,
        _ => false,
    };
    if active.len() >= MAX_ACTIVE {
        let oldest = active
            .iter()
            .filter_map(|(key, inbox)| inbox.idle_since.map(|since| (since, *key)))
            .min_by_key(|(since, key)| (*since, key.0))?
            .1;
        // The oldest idle writer or completed receiver can yield its repair
        // slot. Removing this generation first protects a later reopen.
        let evicted = active.remove(&oldest)?;
        evicted.retirement.cancel();
        #[cfg(any(test, zakura_sim))]
        if evicted.phase == Some(BlockPhase::Done) {
            let mut recent = lock(&node.parity.recent);
            recent.retain(|(key, _, _)| *key != oldest);
            recent.push_front((oldest, BlockPhase::Done, evicted.coding));
            recent.truncate(64);
        }
    }
    let saved = offers
        .as_mut()
        .map(|pending| pending.take(id))
        .unwrap_or_default();
    drop(offers);
    let (tx, control) = mpsc::channel(CONTROL_QUEUE);
    let (data, symbols) = mpsc::channel(SYMBOL_QUEUE);
    let (meta, metadata) = oneshot::channel();
    let (parity, roots) = oneshot::channel();
    let mut metadata_slot = owner.map(|_| meta);
    if let Some(expected) = owner {
        let mut early = lock(&node.parity.early_metadata);
        early.retain(|(at, _, _)| at.elapsed() < TTL);
        if let Some(i) = early
            .iter()
            .position(|(_, key, e)| *key == id && (e.peer, e.gen) == expected)
        {
            let (_, _, event) = early.remove(i)?;
            let _ = metadata_slot.take()?.send(event);
        }
    }
    let mut inbox = Inbox {
        events: tx.clone(),
        symbols: owner.map(|_| data.clone()),
        owner,
        setup: owner.is_some(),
        fetch: None,
        alternatives: Vec::new(),
        metadata: metadata_slot,
        roots: owner.map(|_| parity),
        retirement: CancellationToken::new(),
        idle_since: None,
        generation: node.parity.work.fetch_add(1, Ordering::Relaxed),
        phase: None,
        #[cfg(any(test, zakura_sim))]
        coding: None,
    };
    for event in saved {
        if inbox.remember(event.peer, event.gen) {
            let _ = tx.try_send(event);
        }
    }
    active.insert(id, inbox);
    let mut pending = lock(&node.parity.pending);
    pending.retain(|(at, key, _)| *key == id || at.elapsed() < Duration::from_secs(1));
    while let Some(i) = pending.iter().position(|(_, key, _)| *key == id) {
        if let Some((_, _, event)) = pending.remove(i) {
            let _ = tx.try_send(event);
        }
    }
    if let Some((proposer, _)) = owner {
        let mut early = lock(&node.parity.early_symbols);
        let mut count = 0;
        let mut rest = VecDeque::new();
        for (at, key, event) in early.drain(..) {
            if at.elapsed() >= TTL {
                continue;
            }
            if key != id {
                rest.push_back((at, key, event));
            } else if event.peer != proposer {
                count += event.body().len() / record_size();
                let _ = data.try_send(event);
            }
        }
        *early = rest;
        if count > 0 {
            tracing::info!(block_id=%id, count, "parity_before_announce");
        }
    }
    Some((
        Incoming {
            control,
            symbols,
            metadata,
            roots,
            batch: Vec::new(),
            batches: 0,
            frames: 0,
            batch_limit: if owner.is_some() { 4 } else { 1 },
        },
        retry,
    ))
}

fn offer(id: block::Hash, peer: NodeId, gen: u64) -> Event {
    Event {
        peer,
        gen,
        kind: OFFER,
        bytes: frame(id, OFFER, &[]).payload,
    }
}

pub(super) fn receive(
    node: &Arc<SharedNode>,
    peer: NodeId,
    gen: u64,
    f: Frame,
) -> Option<BoxFuture<'static, ()>> {
    if f.payload.len() < 33 || f.flags != 0 {
        return None;
    }
    let kind = f.payload[32];
    if !(ANNOUNCE..=MESH_RECEIPT).contains(&kind) || stream_message(kind) != f.message_type {
        return None;
    }
    let len = f.payload.len() - 33;
    if !match kind {
        ANNOUNCE => (codec::sections::DESCRIPTOR_BYTES..=599_967).contains(&len),
        ROOTS => len > 0 && len.is_multiple_of(32) && len <= PROFILE_STRIPES * 32,
        META => (32 + 2 + 1 + 5..=codec::MAX_BYTES).contains(&len),
        SYMBOLS => len > 0 && len.is_multiple_of(record_size()) && len <= record_size() * BATCH,
        EARLY | FINISH | OFFER | FETCH => len == 0,
        CANCEL => len == 2,
        CANCEL_MAP => (1..=PROFILE_STRIPES.div_ceil(8)).contains(&len),
        GRANT | NEED => len <= PROFILE_STRIPES,
        REPAIR => len <= PROFILE_STRIPES * 8,
        MESH_RECEIPT => len == 3,
        MESH_HELLO => len == 0,
        MESH_JOIN => len > 0 && len <= 7 * 32 && len.is_multiple_of(32),
        _ => false,
    } {
        return None;
    }
    let id = block::Hash(f.payload[..32].try_into().unwrap());
    let event = Event {
        peer,
        gen,
        kind,
        bytes: f.payload,
    };
    if kind == MESH_HELLO || kind == MESH_JOIN {
        if id.0 != [0; 32] {
            return None;
        }
        let sessions = node.lock_sessions();
        if let Some(link) = sessions
            .get(&peer)?
            .parity
            .as_ref()
            .filter(|l| l.gen == gen)
        {
            if kind == MESH_HELLO {
                *lock(&link.mesh_hello) = Some(Instant::now());
            } else {
                let mut lease = lock(&link.standing);
                if lease
                    .as_ref()
                    .is_none_or(|(_, old)| event.body().starts_with(old))
                {
                    *lease = Some((Instant::now(), event.body().to_vec()));
                }
            }
        }
        return None;
    }
    if kind == ANNOUNCE {
        if let Some((rx, retry)) = open(node, id, Some((peer, gen))) {
            start(node, id, rx, Role::Receiver(event, retry));
        }
        return None;
    }
    let mut active = lock(&node.parity.active);
    if let Some(inbox) = active.get_mut(&id) {
        if kind == OFFER {
            inbox.remember(peer, gen);
        }
        if matches!(kind, META | ROOTS) {
            let source = (peer, gen);
            if let Some(fetch) = &inbox.fetch {
                if !fetch.suppliers.contains(&source) {
                    return None;
                }
                let (generation, descriptor, stripes) =
                    (inbox.generation, fetch.descriptor, fetch.stripes);
                inbox.section(kind).as_ref()?;
                // Hash outside the shared lock. A different supplier can win
                // the slot or the receiver can retire while we check the bytes.
                drop(active);
                let valid = if kind == META {
                    descriptor.checked_metadata(event.body(), stripes).is_some()
                } else {
                    descriptor.matches_parity(event.body(), stripes)
                };
                let mut active = lock(&node.parity.active);
                let inbox = active.get_mut(&id).filter(|i| i.generation == generation)?;
                let suppliers = &mut inbox.fetch.as_mut()?.suppliers;
                if !valid {
                    suppliers.retain(|s| *s != source);
                } else if suppliers.contains(&source) {
                    let _ = inbox.section(kind).take()?.send(event);
                }
            } else if inbox.owner == Some(source) {
                let _ = inbox.section(kind).take()?.send(event);
            }
            return None;
        }
        let tx = if matches!(kind, SYMBOLS) {
            inbox.symbols.as_ref()?
        } else {
            &inbox.events
        };
        return deliver(tx, event);
    } else if kind == OFFER {
        // Hold the active lock until the fetch job owns the offer. Opening
        // the inbox transfers every earlier offer to the new receiver.
        relay::record_offer(node, id, event);
    } else if kind == META {
        // META may arrive before ANNOUNCE. Keep at most one per connection
        // generation and candidate, bounded by the same active candidate cap.
        let mut early = lock(&node.parity.early_metadata);
        early.retain(|(at, _, _)| at.elapsed() < TTL);
        if early
            .iter()
            .any(|(_, key, e)| *key == id && (e.peer, e.gen) == (peer, gen))
        {
            return None;
        }
        if early.len() == MAX_ACTIVE {
            early.pop_front();
            metrics::counter!("zakura.bpv1.parity.early_metadata_evicted").increment(1);
        }
        early.push_back((Instant::now(), id, event));
    } else if kind == SYMBOLS {
        // Transit can beat ANNOUNCE. Bound unauthenticated storage to one
        // symbol inbox. Admission and proof checks still precede forwarding.
        let mut early = lock(&node.parity.early_symbols);
        if early.len() == SYMBOL_QUEUE {
            early.pop_front();
        }
        early.push_back((Instant::now(), id, event));
    } else if matches!(kind, EARLY | GRANT | CANCEL | CANCEL_MAP | FINISH) {
        let mut pending = lock(&node.parity.pending);
        if pending.len() >= PENDING {
            pending.pop_front();
        }
        pending.push_back((Instant::now(), id, event));
    }
    None
}

// Keep one blocked frame per stream in its peer routine. QUIC flow control
// then reaches the sender while the other stream continues to run.
fn deliver(tx: &mpsc::Sender<Event>, event: Event) -> Option<BoxFuture<'static, ()>> {
    if let Err(mpsc::error::TrySendError::Full(event)) = tx.try_send(event) {
        let start = Instant::now();
        let data = matches!(event.kind, SYMBOLS);
        let tx = tx.clone();
        return Some(Box::pin(async move {
            let _ = tx.send(event).await;
            if data {
                metrics::counter!("zakura.bpv1.parity.symbol_waits").increment(1);
                metrics::counter!("zakura.bpv1.parity.symbol_wait_us")
                    .increment(start.elapsed().as_micros() as u64);
            }
        }));
    }
    None
}

fn start(node: &Arc<SharedNode>, id: block::Hash, rx: Incoming, role: Role) {
    let node = node.clone();
    drop(task::spawn_named("bpv1-parity", async move {
        let mut links = node
            .lock_sessions()
            .values()
            .filter_map(|s| s.parity.clone())
            .collect::<Vec<_>>();
        // The scheduler tracks one bit per route. Keep the owner in the set
        // when a node has more sessions than the scheduler can track.
        if let Role::Receiver(event, _) = &role {
            if let Some(i) = links
                .iter()
                .position(|l| (l.id, l.gen) == (event.peer, event.gen))
            {
                links.swap(0, i);
            }
        }
        links.truncate(128);
        let job = async {
            match role {
                Role::Proposer(prepared, header, pause) => {
                    transmit::propose(&node, id, links, rx.control, prepared, header, pause).await
                }
                Role::Receiver(event, retry) => {
                    recover::receive(&node, id, links, rx, event, retry).await
                }
            }
        };
        let Some((generation, retirement)) = lock(&node.parity.active)
            .get(&id)
            .map(|i| (i.generation, i.retirement.clone()))
        else {
            return;
        };
        let deadline = async {
            time::sleep(TTL).await;
            let verifying = lock(&node.parity.active).get(&id).is_some_and(|inbox| {
                matches!(inbox.phase, Some(BlockPhase::Verifying | BlockPhase::Done))
            });
            if verifying {
                time::sleep(VERIFY_DEADLINE).await;
            }
        };
        let result = zakura_rt::select! {
            biased;
            _ = retirement.cancelled()=>None,
            _ = node.shutdown.cancelled()=>None,
            _=deadline=>None,
            r=job=>r,
        };
        node.parity.close(id, generation, |peer, gen| {
            if !node.shutdown.is_cancelled() {
                relay::record_offer(&node, id, offer(id, peer, gen));
            }
        });
        if retirement.is_cancelled() {
            tracing::info!(block_id=%id,"parity_retired");
            return;
        }
        // Stop detached writers before we lose the retirement handle.
        retirement.cancel();
        if result.is_none() {
            tracing::warn!(block_id=%id,"parity_fallback");
        }
    }));
}

// Each distinct index can satisfy one missing symbol. Count already verified
// indices inside the prefix so that they never displace unseen candidates.
fn depth(need: u8, seen: u128) -> u8 {
    let deficit = usize::from(need).saturating_sub(seen.count_ones() as usize);
    if deficit == 0 {
        return 0;
    }
    let full = u8::try_from(r()).expect("parity count fits in seven bits");
    let mut end = deficit * 3;
    while end < r() {
        let inside = (seen & ((1u128 << end) - 1)).count_ones() as usize;
        let requested = deficit * 3 + inside;
        if requested == end {
            return u8::try_from(end).expect("prefix is shorter than the parity count");
        }
        end = requested;
    }
    full
}

#[test]
fn failed_proposal_retires_only_its_own_worker_and_writers() {
    let state = State::default();
    let id = block::Hash([1; 32]);
    let (events, _rx) = mpsc::channel(1);
    lock(&state.active).insert(
        id,
        Inbox {
            events,
            symbols: None,
            owner: None,
            setup: false,
            fetch: None,
            alternatives: Vec::new(),
            roots: None,
            metadata: None,
            retirement: CancellationToken::new(),
            idle_since: None,
            generation: 1,
            phase: None,
            #[cfg(any(test, zakura_sim))]
            coding: None,
        },
    );
    let worker = state.retirement(id).expect("proposer worker");
    let writer = state.retirement(id).expect("proposer writer");
    // A stale worker finishing after a reopen cannot remove the current inbox.
    state.close(id, 0, |_, _| unreachable!());
    assert!(state.retirement(id).is_some());
    assert!(state.set_idle(id, 0, true).is_none());
    state.retire_failed_proposal(block::Hash([2; 32]));
    assert!(!worker.is_cancelled());
    state.retire_failed_proposal(id);
    assert!(worker.is_cancelled());
    assert!(writer.is_cancelled());
    let receiver = CancellationToken::new();
    {
        let mut active = lock(&state.active);
        let inbox = active.get_mut(&id).expect("active");
        inbox.owner = Some((crate::zakura::bpv1::test_support::node_id(1), 1));
        inbox.retirement = receiver.clone();
    }
    state.retire_failed_proposal(id);
    assert!(!receiver.is_cancelled());
}

#[cfg(test)]
#[tokio::test]
async fn full_symbol_queue_preserves_frames_and_allows_control_and_metadata() {
    use crate::zakura::bpv1::test_support::node_id;
    let event = |kind, gen| Event {
        peer: node_id(1),
        gen,
        kind,
        bytes: vec![],
    };
    let (data, symbols) = mpsc::channel(1);
    let (ctrl, control) = mpsc::channel(1);
    let (meta, metadata) = oneshot::channel();
    let mut incoming = Incoming {
        symbols,
        control,
        metadata,
        roots: oneshot::channel().1,
        batch: Vec::new(),
        batches: 0,
        frames: 0,
        batch_limit: 4,
    };
    assert!(deliver(&data, event(SYMBOLS, 1)).is_none());
    let mut pending = deliver(&data, event(SYMBOLS, 2)).expect("backpressure");
    assert!(futures::poll!(&mut pending).is_pending());
    assert!(deliver(&ctrl, event(FINISH, 1)).is_none());
    assert!(meta.send(event(META, 1)).is_ok());
    assert_eq!((&mut incoming.metadata).await.unwrap().kind, META);
    assert_eq!(incoming.control.try_recv().unwrap().kind, FINISH);
    assert_eq!(incoming.symbols.try_recv().unwrap().gen, 1);
    pending.await;
    assert_eq!(incoming.recv().await.unwrap().gen, 2);
    assert!(incoming.symbols.try_recv().is_err());
}

// Refresh lightweight bilateral consent outside the block path. Session
// replacement drops the old lease, even when the node ID stays the same.
pub(super) fn mesh_tick(node: &SharedNode) {
    {
        let mut last = lock(&node.parity.last_mesh);
        if last.is_some_and(|t| t.elapsed() < Duration::from_secs(1)) {
            return;
        }
        *last = Some(Instant::now());
    }
    let links: Vec<_> = node
        .lock_sessions()
        .values()
        .filter_map(|s| s.parity.clone())
        .collect();
    let paths = node.lock_table().paths().clone();
    let mut neighbors: Vec<_> = links
        .iter()
        .filter(|l| near_rate(l).is_some() && fresh_hello(l))
        .map(|l| (paths.relay_path(&l.id).eta(0, record_size() as u64), l.id))
        .collect();
    neighbors.sort_by_key(|p| p.0);
    for link in links {
        if near_rate(&link).is_some() {
            let _ = link
                .ctrl
                .try_send(frame(block::Hash([0; 32]), MESH_HELLO, &[]));
        } else if link
            .load
            .as_ref()
            .and_then(|l| l.borrow().min_rtt)
            .is_some_and(|r| r > Duration::from_millis(5))
        {
            advertise(&link, &neighbors);
        }
    }
}

fn fresh_hello(link: &Link) -> bool {
    lock(&link.mesh_hello).is_some_and(|t| t.elapsed() < Duration::from_secs(3))
}

fn advertise(link: &Link, neighbors: &[(Duration, NodeId)]) {
    let mut slots = lock(&link.sent_slots);
    let mut next = slots.clone();
    for &(_, id) in neighbors {
        if next.len() == 7 {
            break;
        }
        if !next.contains(&id) {
            next.push(id);
        }
    }
    if next.is_empty() || !next.iter().all(|id| neighbors.iter().any(|p| p.1 == *id)) {
        return;
    }
    let mut body = Vec::with_capacity(next.len() * 32);
    for id in &next {
        body.extend_from_slice(id.as_bytes());
    }
    if link
        .ctrl
        .try_send(frame(block::Hash([0; 32]), MESH_JOIN, &body))
        .is_ok()
    {
        *slots = next;
    }
}

fn near_rate(link: &Link) -> Option<u64> {
    let load = link.load.as_ref()?.borrow();
    // Historical fleet links within a single site had sub-5 ms RTTs.
    if link.cancel.is_cancelled()
        || load.min_rtt? > Duration::from_millis(5)
        || load.send_blocked_streams > 0
    {
        return None;
    }
    Some(load.rate_out.unwrap_or(0))
}

#[cfg(test)]
#[tokio::test]
async fn batched_receiver_interleaves_control_without_waiting_to_fill() {
    use crate::zakura::bpv1::test_support::node_id;
    let event = |kind, gen| Event {
        peer: node_id(1),
        gen,
        kind,
        bytes: vec![],
    };
    let (tx, symbols) = mpsc::channel(5);
    let (ctrl, control) = mpsc::channel(1);
    let mut incoming = Incoming {
        symbols,
        control,
        metadata: oneshot::channel().1,
        roots: oneshot::channel().1,
        batch: vec![],
        batch_limit: 4,
        batches: 0,
        frames: 0,
    };
    for i in 1..=5 {
        tx.try_send(event(SYMBOLS, i)).ok().unwrap();
    }
    assert_eq!(incoming.recv().await.unwrap().gen, 1);
    ctrl.try_send(event(CANCEL_MAP, 0)).ok().unwrap();
    assert_eq!(incoming.recv().await.unwrap().kind, CANCEL_MAP);
    for i in 2..=5 {
        assert_eq!(incoming.recv().await.unwrap().gen, i);
    }
    assert_eq!((incoming.batches, incoming.frames), (2, 5));
}

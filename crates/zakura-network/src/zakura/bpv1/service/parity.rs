//! Private version 6 sessions share the BPv1 peer routine, path estimates and
//! framed QUIC streams. Symbol flow control is independent of demand feedback.
use super::super::{
    blocks::{ClaimRelease, HeaderAdmissionResult, WorkId},
    commitment::{
        check_block_commitments, commit_hash, commitment_script, verify_binding, CoinbaseBinding,
    },
    parity::{self as codec, Digest, Layout, Sources, Stripe, WIDTH},
    wire::Bpv1Message,
};
use super::*;
use rayon::prelude::*;
use std::collections::HashMap as Map;
use zakura_chain::transaction::{Transaction, UnminedTx};
use zakura_node_services::mempool::port::{parity_hint_width, TxHint};
use zakura_rt::sync::oneshot;

mod local_tx;
mod recover;
mod transmit;
#[cfg(test)]
use codec::Roots;
use transmit::{Packet, Routes};

const K: usize = 64;
const PROFILE: u16 = 0xff05;
const MAX_STRIPES: usize = 512;
const ANNOUNCE: u8 = 1;
const META: u8 = 2;
const SYMBOLS: u8 = 3;
const EARLY: u8 = 4;
const GRANT: u8 = 5;
const CANCEL: u8 = 6;
const NEED: u8 = 7;
const REPAIR: u8 = 8;
const FINISH: u8 = 9;
// Old prototype peers ignore this extension and still send individual CANCELs.
const CANCEL_MAP: u8 = 10;
const TX_HAVE: u8 = 11;
const TX_WANT: u8 = 12;
const TX_DATA: u8 = 13;
const MESH_HELLO: u8 = 14;
const MESH_JOIN: u8 = 15;
const ROOTS: u8 = 16;
const MESH_RECEIPT: u8 = 17;

const TTL: Duration = Duration::from_secs(12);
const BATCH: usize = 8;
// The proposer sets the high bit on copies that must never trigger a relay.
const NO_FORWARD: u8 = 0x80;
fn r() -> usize {
    static COUNT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *COUNT.get_or_init(|| {
        if super::super::compact::private_switch("WAVE_PARITY_68") {
            68
        } else {
            K
        }
    })
}

fn record_size() -> usize {
    3 + WIDTH + 32 * r().next_power_of_two().ilog2() as usize
}
const MAX_ACTIVE: usize = 4;

#[derive(Default)]
pub(super) struct State {
    prepared: Mutex<VecDeque<Arc<Prepared>>>,
    active: Mutex<Map<block::Hash, Inbox>>,
    // A nearby receiver can request parity before the proposer reaches this relay.
    pending: Mutex<VecDeque<(Instant, block::Hash, Event)>>,
    work: AtomicU64,
    early_symbols: Mutex<VecDeque<(Instant, block::Hash, Event)>>,
    early_metadata: Mutex<VecDeque<(Instant, block::Hash, Event)>>,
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
        manifest: None,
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
    if node.lock_sessions().values().any(|s| s.parity.is_none()) {
        return None;
    }
    let width = parity_hint_width();
    let cached = lock(&node.parity.prepared)
        .iter()
        .find(|p| {
            p.identity == identity
                && p.commitment.light_client_root == light_client_root
                && p.sections.width == width
                && p.commitment.coding.codec_id == PROFILE
                && p.commitment.coding.n == (K + r()) as u32
        })
        .cloned();
    if let Some(p) = cached {
        return Some(p.commitment.clone());
    }
    let hints = ids
        .iter()
        .zip(lengths)
        .map(|(&id, &len)| (len as usize, TxHint::from(id).0))
        .collect();
    let layout = Layout::new(K, r(), hints, body.len())?;
    let coding = coding(&layout);
    if coding.body_bytes != body.len() as u64 {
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
    let stripes: Vec<_> = (0..layout.stripes)
        .into_par_iter()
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
    let sections = codec::sections::Sections::new(&layout, &stripes, width)?;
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
    let old = {
        let mut cache = lock(&node.parity.prepared);
        cache.push_front(entry.clone());
        (cache.len() > 3).then(|| cache.pop_back())
    };
    drop(old);
    tracing::info!(
        stripes = coding.stripes,
        micros = start.elapsed().as_micros(),
        profile = PROFILE,
        width,
        parity_bytes = entry.sections.parity.len(),
        metadata_bytes = entry.sections.metadata.len(),
        mode = entry.sections.metadata[layout.stripes * 32 + 1],
        "parity_prepared"
    );
    Some(commitment)
}

pub(super) fn publish(
    node: &Arc<SharedNode>,
    block: &Block,
    id: block::Hash,
    key: Digest,
    header: Vec<u8>,
) -> Result<(), Bpv1PublishSkip> {
    let cb = &block.transactions[0];
    let options: Vec<_> = lock(&node.parity.prepared)
        .iter()
        .filter(|p| p.commitment.commitment_hash == key)
        .cloned()
        .collect();
    let prepared = options
        .into_iter()
        .find(|p| {
            p.paths.tx_count as usize == block.transactions.len()
                && check_txid_path(&block.header, cb, &p.paths.txid_siblings).is_ok()
                && check_block_commitments(
                    &block.header,
                    cb,
                    &p.paths.auth_siblings,
                    p.commitment.light_client_root,
                )
                .is_ok()
        })
        .ok_or(Bpv1PublishSkip::NotPrepared)?;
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
        return Err(Bpv1PublishSkip::CoinbaseTooLong);
    }
    let rx = open(node, id, None).ok_or(Bpv1PublishSkip::NotPrepared)?;
    tracing::info!(block_id=%id,version=4,compact=true,"bpv1_proposer_form");
    node.reached(id, Stage::Published, None);
    let pause = node.tx_pause.begin(block.header.previous_block_hash, id);
    start(
        node,
        id,
        rx,
        Role::Proposer(prepared, header.payload, pause),
    );
    Ok(())
}

struct Inbox {
    events: mpsc::Sender<Event>,
    symbols: Option<mpsc::Sender<Event>>,
    owner: Option<(NodeId, u64)>,
    metadata: Option<oneshot::Sender<Event>>,
    roots: Option<oneshot::Sender<Event>>,
    // Only a local proposal can fail its local submission.
    retirement: Option<CancellationToken>,
}

impl State {
    fn retirement(&self, id: block::Hash) -> Option<CancellationToken> {
        lock(&self.active).get(&id)?.retirement.clone()
    }

    pub(super) fn retire_failed_proposal(&self, id: block::Hash) {
        if let Some(token) = self.retirement(id) {
            token.cancel();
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
    Receiver(Event),
}

fn frame(id: block::Hash, kind: u8, body: &[u8]) -> Frame {
    let mut f = frame_with_capacity(id, kind, body.len());
    f.payload.extend_from_slice(body);
    f
}

fn stream_message(kind: u8) -> u16 {
    match kind {
        META => message_type::PARITY_METADATA,
        ANNOUNCE | ROOTS | SYMBOLS | TX_DATA => message_type::PARITY_DATA,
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

fn open(node: &SharedNode, id: block::Hash, owner: Option<(NodeId, u64)>) -> Option<Incoming> {
    let mut active = lock(&node.parity.active);
    if active.len() >= MAX_ACTIVE || active.contains_key(&id) {
        return None;
    }
    let (tx, control) = mpsc::channel(2048);
    let (data, symbols) = mpsc::channel(2048);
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
    active.insert(
        id,
        Inbox {
            events: tx.clone(),
            symbols: owner.map(|_| data.clone()),
            owner,
            metadata: metadata_slot,
            roots: owner.map(|_| parity),
            retirement: owner.is_none().then(CancellationToken::new),
        },
    );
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
    Some(Incoming {
        control,
        symbols,
        metadata,
        roots,
        batch: Vec::new(),
        batches: 0,
        frames: 0,
        batch_limit: if owner.is_some() && super::super::compact::private_switch("WAVE_RECV_BATCH")
        {
            4
        } else {
            1
        },
    })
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
        ROOTS => len > 0 && len % 32 == 0 && len <= MAX_STRIPES * 32,
        META => (32 + 2 + 1 + 5..=super::super::compact::MAX_BYTES).contains(&len),
        SYMBOLS => len > 0 && len % record_size() == 0 && len <= record_size() * BATCH,
        EARLY | FINISH => len == 0,
        CANCEL => len == 2,
        CANCEL_MAP => (1..=MAX_STRIPES.div_ceil(8)).contains(&len),
        GRANT | NEED => len <= MAX_STRIPES,
        REPAIR => len <= MAX_STRIPES * 8,
        TX_HAVE | TX_WANT => len > 0 && len <= MAX_STRIPES * 8 && len % 8 == 0,
        TX_DATA => len > 0 && len <= BATCH * (3 + WIDTH) && len % (3 + WIDTH) == 0,
        MESH_RECEIPT => len == 3,
        MESH_HELLO => len == 0,
        MESH_JOIN => len > 0 && len <= 7 * 32 && len % 32 == 0,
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
        if id.0 != [0; 32] || !super::super::compact::private_switch("WAVE_MESH") {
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
        if let Some(rx) = open(node, id, Some((peer, gen))) {
            start(node, id, rx, Role::Receiver(event));
        }
        return None;
    }
    let mut active = lock(&node.parity.active);
    if let Some(inbox) = active.get_mut(&id) {
        if matches!(kind, META | ROOTS) {
            if inbox.owner == Some((peer, gen)) {
                let slot = if kind == META {
                    &mut inbox.metadata
                } else {
                    &mut inbox.roots
                };
                let _ = slot.take()?.send(event);
            }
            return None;
        }
        let tx = if matches!(kind, SYMBOLS | TX_DATA) {
            inbox.symbols.as_ref()?
        } else {
            &inbox.events
        };
        return deliver(tx, event);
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
    } else if kind == SYMBOLS && super::super::compact::private_switch("WAVE_MESH") {
        // Transit can beat ANNOUNCE. Bound unauthenticated storage to one
        // symbol inbox. Admission and proof checks still precede forwarding.
        let mut early = lock(&node.parity.early_symbols);
        if early.len() == 2048 {
            early.pop_front();
        }
        early.push_back((Instant::now(), id, event));
    } else if matches!(kind, EARLY | GRANT | CANCEL | CANCEL_MAP | FINISH | TX_HAVE) {
        let mut pending = lock(&node.parity.pending);
        if pending.len() >= 512 {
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
        let data = matches!(event.kind, SYMBOLS | TX_DATA);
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
        let links = node
            .lock_sessions()
            .values()
            .filter_map(|s| s.parity.clone())
            .collect::<Vec<_>>();
        if super::super::compact::private_switch("WAVE_PARITY_TRACE") {
            let flag = super::super::compact::private_switch;
            tracing::info!(block_id=%id,checks_only=flag("WAVE_STREAM_CHECKS_ONLY"),stream=flag("WAVE_STREAM_VERIFY"),batch=flag("WAVE_RECV_BATCH"),local_tx=flag("WAVE_LOCAL_TX"),group=flag("WAVE_GROUP_PARITY"),mesh=flag("WAVE_MESH"),"parity_config");
        }
        let job = async {
            match role {
                Role::Proposer(prepared, header, pause) => {
                    transmit::propose(&node, id, links, rx.control, prepared, header, pause).await
                }
                Role::Receiver(event) => recover::receive(&node, id, links, rx, event).await,
            }
        };
        let retirement = node.parity.retirement(id).unwrap_or_default();
        let result = zakura_rt::select! {
            biased;
            _ = retirement.cancelled()=>None,
            _ = node.shutdown.cancelled()=>None,
            r=time::timeout(TTL,job)=>r.ok().flatten(),
        };
        lock(&node.parity.active).remove(&id);
        if retirement.is_cancelled() {
            tracing::info!(block_id=%id,"parity_proposal_retired");
            return;
        }
        // Stop detached proposal writers before we lose the retirement handle.
        retirement.cancel();
        if result.is_none() {
            tracing::warn!(block_id=%id,"parity_fallback");
        }
    }));
}

fn trial_value(name: &str) -> Option<usize> {
    if zakura_chain::block::MAX_BLOCK_BYTES == 256_000_000 {
        std::env::var(name).ok()?.parse().ok()
    } else {
        None
    }
}

// Each distinct index can satisfy one missing symbol. Count already verified
// indices inside the prefix so that they never displace unseen candidates.
fn depth(need: u8, seen: u128, factor: Option<usize>) -> u8 {
    let deficit = usize::from(need).saturating_sub(seen.count_ones() as usize);
    if deficit == 0 {
        return 0;
    }
    let full = u8::try_from(r()).expect("parity count fits in seven bits");
    let Some(multiplier @ (2 | 3)) = factor else {
        return full;
    };
    let mut end = deficit * multiplier;
    while end < r() {
        let inside = (seen & ((1u128 << end) - 1)).count_ones() as usize;
        let requested = deficit * multiplier + inside;
        if requested == end {
            return u8::try_from(end).expect("prefix is shorter than the parity count");
        }
        end = requested;
    }
    full
}

// 24 bytes per record. One bounded, nonblocking channel keeps file I/O off
// the candidate worker, peer routines and Rayon.
#[derive(Clone, Default)]
struct Trace(Option<(Instant, mpsc::Sender<[u8; 24]>)>);
impl Trace {
    fn new(id: block::Hash) -> Self {
        if !super::super::compact::private_switch("WAVE_PARITY_TRACE") {
            return Self::default();
        }
        let Some(dir) = std::env::var_os("TIP_TRACE") else {
            return Self::default();
        };
        // Buffer one full block of verification, enqueue and write events during worker stalls.
        let (tx, mut rx) = mpsc::channel::<[u8; 24]>(131_072);
        drop(task::spawn_named("parity-trace", async move {
            let mut log = Vec::new();
            while let Some(event) = rx.recv().await {
                if log.len() + 24 > 8 * 1024 * 1024 {
                    tracing::warn!(%id,"parity_trace_limit");
                    break;
                }
                log.extend_from_slice(&event);
            }
            let path = std::path::PathBuf::from(dir).join(format!("parity-{id}.bin"));
            drop(task::spawn_blocking(move || {
                if let Err(error) = std::fs::write(path, log) {
                    tracing::warn!(%error,"parity_trace_failed");
                }
            }));
        }));
        Self(Some((Instant::now(), tx)))
    }
    fn record(&self, kind: u8, peer: Option<NodeId>, s: usize, i: u8, value: u64) {
        let Some((start, tx)) = &self.0 else { return };
        let mut record = [0; 24];
        record[..4].copy_from_slice(&(start.elapsed().as_micros() as u32).to_le_bytes());
        record[4] = kind;
        record[5] = i;
        record[6..8].copy_from_slice(&(s as u16).to_le_bytes());
        if let Some(peer) = peer {
            record[8..16].copy_from_slice(&peer.as_bytes()[..8]);
        }
        record[16..].copy_from_slice(&value.to_le_bytes());
        if tx.try_send(record).is_err() {
            metrics::counter!("zakura.bpv1.parity.trace_lost").increment(1);
        }
    }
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
            roots: None,
            metadata: None,
            retirement: Some(CancellationToken::new()),
        },
    );
    let worker = state.retirement(id).expect("proposer worker");
    let writer = state.retirement(id).expect("proposer writer");
    state.retire_failed_proposal(block::Hash([2; 32]));
    assert!(!worker.is_cancelled());
    state.retire_failed_proposal(id);
    assert!(worker.is_cancelled());
    assert!(writer.is_cancelled());
    lock(&state.active).get_mut(&id).expect("active").retirement = None;
    state.retire_failed_proposal(id);
    assert!(state.retirement(id).is_none());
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
    if !super::super::compact::private_switch("WAVE_MESH") {
        return;
    }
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

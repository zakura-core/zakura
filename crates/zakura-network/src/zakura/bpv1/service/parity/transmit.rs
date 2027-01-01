//! Per-peer asynchronous writers on the negotiated data stream. Backpressure
//! on one peer must never hold up an unrelated peer's control frames.
mod mesh;
use super::*;
use crate::zakura::bpv1::paths::{PeerPaths, RelayPath};
use zakura_rt::sync::atomic::AtomicU8;

pub(super) type Packet = Arc<[u8]>;

#[derive(Clone)]
struct Peer {
    link: Link,
    packets: mpsc::Sender<Write>,
    // 255 means no request yet. Zero retires the stripe at the writer too.
    grant: Arc<[AtomicU8]>,
    ahead: u64,
    relay_path: Option<RelayPath>,
    remote_bytes: u64,
    finished: bool,
    reported: bool,
    widened: bool,
    replay_from: usize,
    repaired: bool,
    cancelled: [u8; MAX_STRIPES / 8],
    pending_map: Option<watch::Sender<Frame>>,
}
impl Peer {
    fn retire_stripe(&self, demand: &[AtomicU8], s: usize) {
        // NEED, CANCEL and FINISH may all retire the same stripe.
        if self.grant[s].swap(0, Ordering::Relaxed) != 0 {
            if demand[s].fetch_sub(1, Ordering::Relaxed) == 1 {
                metrics::counter!("zakura.bpv1.parity.stripes_retired").increment(1);
            }
        }
    }

    fn finish(&mut self, demand: &[AtomicU8]) {
        self.finished = true;
        for s in 0..demand.len() {
            self.retire_stripe(demand, s);
        }
    }

    fn relay_eta(&mut self, paths: &PeerPaths) -> Duration {
        self.relay_path
            .get_or_insert_with(|| paths.relay_path(&self.link.id))
            .eta(self.ahead, record_size() as u64)
    }
}

#[derive(Clone)]
pub(super) struct Routes {
    peers: Vec<Peer>,
    mesh: Option<mesh::Mesh>,
    // Proposer writers stop a stripe once every receiver has retired it.
    demand: Arc<[AtomicU8]>,
    paths: PeerPaths,
    order: Vec<(Duration, usize)>,
    seq: usize,
    id: block::Hash,
    pub(super) trace: Trace,
}
// Keep only repair indices in the queue. Independent peers may ask the
// proposer for the same data, so buffering full payloads here multiplies RAM.
enum Write {
    Seed { s: usize, i: u8 },
    Forward(Packet),
    Transit(Packet, u8, mesh::Targets),
}
impl Write {
    fn location(&self) -> (usize, u8) {
        match self {
            Self::Seed { s, i } => (*s, *i),
            Self::Forward(p) | Self::Transit(p, _, _) => {
                (usize::from(u16::from_le_bytes([p[0], p[1]])), p[2])
            }
        }
    }
}

// One summary per writer. Cancellation can also retire the writer task.
struct WriterCounts {
    trace: Trace,
    peer: NodeId,
    skipped: [u64; 3],
    removed: u64,
    retained: u64,
}

impl Drop for WriterCounts {
    fn drop(&mut self) {
        for (kind, total) in [
            self.skipped[0],
            self.skipped[1],
            self.skipped[2],
            self.removed,
            self.retained,
        ]
        .into_iter()
        .enumerate()
        {
            if total != 0 {
                self.trace.record(48, Some(self.peer), kind, 0, total);
            }
        }
    }
}

async fn writer(
    link: Link,
    id: block::Hash,
    mut rx: mpsc::Receiver<Write>,
    grant: Arc<[AtomicU8]>,
    announce: Option<(Arc<Prepared>, Arc<[u8]>)>,
    trace: Trace,
) {
    if let Some((prepared, header)) = &announce {
        for f in [
            frame(id, ANNOUNCE, &header),
            frame(id, ROOTS, &prepared.sections.parity),
        ] {
            if link.data.send(f).await.is_err() {
                return;
            }
        }
        let meta = frame(id, META, &prepared.sections.metadata);
        if let Err(mpsc::error::TrySendError::Full(meta)) = link.metadata.try_send(meta) {
            let sender = link.metadata.clone();
            let cancel = link.cancel.clone();
            drop(task::spawn_named("bpv1-parity-metadata", async move {
                zakura_rt::select! {
                    _=cancel.cancelled()=>(),
                    _=time::timeout(TTL,sender.send(meta))=>(),
                }
            }));
        }
    }
    let mut counts = WriterCounts {
        trace: trace.clone(),
        peer: link.id,
        skipped: [0; 3],
        removed: 0,
        retained: 0,
    };
    let mut batch = Vec::with_capacity(BATCH);
    while rx.recv_many(&mut batch, BATCH).await > 0 {
        let mut f = frame_with_capacity(id, SYMBOLS, batch.len() * record_size());
        for p in batch.drain(..) {
            let (s, i) = p.location();
            match p {
                Write::Transit(bytes, requested, targets) => {
                    let mask = mesh::live_targets(&targets, requested, s);
                    counts.removed += u64::from((requested ^ mask).count_ones());
                    counts.retained += u64::from(mask.count_ones());
                    // Only a live personal grant can keep a targetless copy.
                    if mask == 0 && matches!(grant[s].load(Ordering::Relaxed), 0 | u8::MAX) {
                        counts.skipped[2] += 1;
                        continue;
                    }
                    f.payload
                        .extend_from_slice(&((s as u16) | ((mask as u16) << 9)).to_le_bytes());
                    f.payload.extend_from_slice(&bytes[2..]);
                }
                Write::Forward(bytes) => {
                    // A narrow grant filters new enqueues. A previously queued
                    // forward remains valid until personal demand reaches zero.
                    if grant[s].load(Ordering::Relaxed) == 0 {
                        counts.skipped[1] += 1;
                        continue;
                    }
                    f.payload.extend_from_slice(&bytes);
                }
                Write::Seed { .. } => {
                    let Some((prepared, _)) = &announce else {
                        return;
                    };
                    if i & NO_FORWARD == 0 && grant[s].load(Ordering::Relaxed) == 0 {
                        counts.skipped[0] += 1;
                        continue;
                    }
                    let stripe = &prepared.stripes[s];
                    let index = usize::from(i & !NO_FORWARD);
                    f.payload.extend_from_slice(&(s as u16).to_le_bytes());
                    f.payload.push(i);
                    f.payload.extend_from_slice(&stripe.parity[index]);
                    stripe.append_proof(index, &mut f.payload);
                }
            }
            trace.record(4, Some(link.id), s, i, 0);
        }
        if f.payload.len() > 33 && link.data.send(f).await.is_err() {
            break;
        }
    }
}

const GROUP_STRIPES: usize = 32;
const SAMPLE_PEERS: u8 = 3;
// Three votes preserve the original near-total case. This distinct signal
// keeps a broad prefix when only the median deficit warrants grouping.
const MODERATE: u8 = 4;

// The proposer counts the first valid NEED once per session peer. Even a
// fully missing block can have 63 padding symbols across its stripes. For
// more than 32 stripes this costs less than two positions per stripe.
fn near_total(need: &[u8]) -> bool {
    need.iter().map(|&n| usize::from(n)).sum::<usize>() >= (K - 2) * need.len()
}

// Keep stripe groups stable across path updates. A different starting peer
// rotates every group to a fresh owner without concentrating a pass on a
// single writer when the ETA order changes.
struct Deal {
    ring: Vec<usize>,
    starts: u128,
    distant: u128,
    used: Vec<u128>,
    batches: Vec<Vec<(usize, u8)>>,
    broad_passes: usize,
    parity_count: usize,
    window: usize,
}

impl Deal {
    fn new(len: usize, n: usize) -> Self {
        Self {
            ring: Vec::with_capacity(n),
            starts: 0,
            distant: 0,
            used: vec![0; len],
            batches: vec![Vec::new(); n],
            broad_passes: r(),
            parity_count: r(),
            window: GROUP_STRIPES,
        }
    }

    // Keep each scheduler pass the original size. Once all sampled peers
    // need nearly the whole block, finish the remaining indices in windows.
    // Never reorder a slot already handed to a writer.
    fn position(&self, pass: usize, slot: usize) -> (usize, usize) {
        if pass < self.broad_passes {
            return (slot, pass);
        }
        let len = self.used.len();
        let depth = self.parity_count - self.broad_passes;
        let offset = (pass - self.broad_passes) * len + slot;
        let first = offset / (depth * self.window) * self.window;
        let width = self.window.min(len - first);
        let inner = offset - first * depth;
        (first + inner % width, self.broad_passes + inner / width)
    }

    fn start(
        &mut self,
        order: &[(Duration, usize)],
        live: u128,
        distance: impl Fn(usize) -> Duration,
    ) -> usize {
        if self.ring.len() != order.len() {
            // Session cancellation can only shrink this set. Preserve the
            // per-stripe history when rebuilding around a disconnected peer.
            self.ring.clear();
            self.starts = 0;
            self.distant = 0;
            // Interleave near and distant owners in their measured proportions.
            let cutoff = order
                .iter()
                .map(|&(_, j)| distance(j))
                .min()
                .unwrap_or_default()
                .saturating_mul(2);
            let (far, near): (Vec<_>, Vec<_>) = order
                .iter()
                .map(|&(_, j)| j)
                .partition(|&j| distance(j) > cutoff);
            for &j in &far {
                self.distant |= 1u128 << j;
            }
            let n = order.len();
            for slot in 0..n {
                let before = slot * far.len() / n;
                self.ring.push(if (slot + 1) * far.len() / n > before {
                    far[before]
                } else {
                    near[slot - before]
                });
            }
        }
        if self.starts == live {
            self.starts = 0;
        }
        let next = self.ring[self.starts.count_ones() as usize];
        let group = if self.distant & (1u128 << next) == 0 {
            !self.distant
        } else {
            self.distant
        };
        let first = order
            .iter()
            .find(|(_, j)| (group & !self.starts) & (1u128 << j) != 0)
            .expect("unused live peer")
            .1;
        self.starts |= 1u128 << first;
        self.ring
            .iter()
            .position(|&j| j == first)
            .expect("live ring member")
    }
}

impl Routes {
    pub(super) fn new(
        node: &SharedNode,
        id: block::Hash,
        links: Vec<Link>,
        len: usize,
        announce: Option<(Arc<Prepared>, Arc<[u8]>)>,
    ) -> Self {
        let trace = Trace::new(id);
        let mesh = (announce.is_none()
            && links.len() <= 128
            && super::super::super::compact::private_switch("WAVE_MESH"))
        .then(|| mesh::Mesh::new(id, node.local_node, links.len(), len));
        let retirement = node.parity.retirement(id).unwrap_or_default();
        let demand: Arc<[AtomicU8]> = (0..len).map(|_| AtomicU8::new(links.len() as u8)).collect();
        let peers = links
            .into_iter()
            .map(|link| {
                let (packets, rx) = mpsc::channel(if announce.is_some() {
                    len * (r() + K)
                } else {
                    len * r()
                });
                let grant: Arc<[AtomicU8]> = (0..len).map(|_| AtomicU8::new(u8::MAX)).collect();
                let cancel = link.cancel.clone();
                let retirement = retirement.clone();
                let job = writer(
                    link.clone(),
                    id,
                    rx,
                    if announce.is_some() {
                        demand.clone()
                    } else {
                        grant.clone()
                    },
                    announce.clone(),
                    trace.clone(),
                );
                drop(task::spawn_named("bpv1-parity-write", async move {
                    zakura_rt::select! {
                        biased;
                        _=retirement.cancelled()=>(),
                        _=cancel.cancelled()=>(),
                        _=time::timeout(TTL,job)=>(),
                    }
                }));
                Peer {
                    link,
                    packets,
                    grant,
                    ahead: 0,
                    relay_path: None,
                    remote_bytes: 0,
                    finished: false,
                    reported: false,
                    widened: false,
                    replay_from: 0,
                    repaired: false,
                    cancelled: [0; MAX_STRIPES / 8],
                    pending_map: None,
                }
            })
            .collect();
        let mut routes = Self {
            mesh,
            peers,
            demand,
            paths: node.lock_table().paths().clone(),
            order: vec![],
            seq: 0,
            id,
            trace,
        };
        routes.refresh();
        routes
    }
    fn refresh(&mut self) {
        self.paths
            .observe_batch(self.peers.iter_mut().filter_map(|p| {
                // Peers without measurements also inherit new medians.
                p.relay_path = None;
                let load = p.link.load.as_ref()?.borrow();
                p.ahead = load
                    .queued_send_bytes
                    .saturating_add(load.bytes_in_flight)
                    .saturating_add(
                        ((p.packets.max_capacity() - p.packets.capacity()) * record_size()) as u64,
                    );
                let mut estimate = conn_load_to_path_estimate(&load);
                estimate.loss_ppm = load
                    .path_lost_packets
                    .saturating_mul(1_000_000)
                    .checked_div(load.path_sent_packets)
                    .map(|v| v.min(1_000_000) as u32);
                Some((p.link.id, estimate))
            }));
    }
    fn update(&mut self) {
        self.seq += 1;
        if self.seq % BATCH == 0 {
            self.refresh();
        }
    }
    pub(super) fn cancel_map(&mut self, map: &[u8]) {
        let tag = map_tag(map);
        for p in &mut self.peers {
            if p.link.cancel.is_cancelled() {
                continue;
            }
            let packet = frame(self.id, CANCEL_MAP, map);
            if let Some(tx) = &p.pending_map {
                tx.send_replace(packet);
                continue;
            }
            match p.link.ctrl.try_send(packet) {
                Ok(()) => self.trace.record(11, Some(p.link.id), 0, CANCEL_MAP, tag),
                Err(mpsc::error::TrySendError::Closed(_)) => (),
                Err(mpsc::error::TrySendError::Full(packet)) => {
                    metrics::counter!("zakura.bpv1.parity.control_backlog").increment(1);
                    let (tx, rx) = watch::channel(packet);
                    p.pending_map = Some(tx);
                    let link = p.link.clone();
                    let trace = self.trace.clone();
                    drop(task::spawn_named("parity-cancel-map", async move {
                        zakura_rt::select! {
                            _=link.cancel.cancelled()=>(),
                            _=time::timeout(TTL, drain_maps(&link, rx, &trace))=>(),
                        }
                    }));
                }
            }
        }
    }

    pub(super) fn send(&self, owner: NodeId, kind: u8, body: &[u8]) {
        for p in &self.peers {
            let direct = matches!(kind, NEED | REPAIR);
            if kind != FINISH && direct != (p.link.id == owner) {
                continue;
            }
            if let Err(mpsc::error::TrySendError::Full(frame)) =
                p.link.ctrl.try_send(frame(self.id, kind, body))
            {
                let link = p.link.clone();
                drop(task::spawn_named("parity-control", async move {
                    zakura_rt::select! {
                        _=link.cancel.cancelled()=>(),
                        _=time::timeout(TTL,link.ctrl.send(frame))=>(),
                    }
                }));
                metrics::counter!("zakura.bpv1.parity.control_backlog").increment(1);
            }
        }
    }
    fn queue(&mut self, j: usize, p: Write, eta: Duration) {
        let peer = &mut self.peers[j];
        let (s, i) = p.location();
        self.trace
            .record(3, Some(peer.link.id), s, i, eta.as_micros() as u64);
        if peer.packets.try_send(p).is_ok() {
            peer.ahead = peer.ahead.saturating_add(record_size() as u64);
        }
    }
    // One live path snapshot per parity depth. Refreshing after every symbol
    // would rescan the same paths hundreds of times per pass.
    fn pass(&mut self, pass: usize, deal: &mut Deal) -> usize {
        self.refresh();
        self.order.clear();
        let mut live = 0u128;
        let mut recipients = 0;
        for (j, p) in self.peers.iter_mut().enumerate() {
            if p.link.cancel.is_cancelled() {
                if !p.finished {
                    p.finish(&self.demand);
                }
            } else {
                live |= 1u128 << j;
                recipients += 1;
            }
        }
        if live == 0 {
            return 0;
        }
        let forwarded = (recipients - 1) * record_size() as u64;
        for (j, p) in self.peers.iter().enumerate() {
            if live & (1u128 << j) == 0 {
                continue;
            }
            let eta = self.paths.push_arrival_with_loss(
                &p.link.id,
                p.ahead.saturating_add(record_size() as u64),
                p.remote_bytes.saturating_add(forwarded),
                1,
                None,
            );
            self.order.push((eta, j));
        }
        self.order.sort_unstable();
        let n = self.order.len();
        let mut count = 0;
        let start = deal.start(&self.order, live, |j| {
            self.paths.seed_time(&self.peers[j].link.id, 0)
        });
        for offset in 0..deal.used.len() {
            let (s, i) = deal.position(pass, offset);
            let seen = &mut deal.used[s];
            if self.demand[s].load(Ordering::Relaxed) == 0 {
                continue;
            }
            if *seen & live == live {
                *seen = 0;
            }
            let mut slot = (offset + start) % n;
            while *seen & (1u128 << deal.ring[slot]) != 0 {
                slot = (slot + 1) % n;
            }
            let j = deal.ring[slot];
            *seen |= 1u128 << j;
            // Both schedules emit seven-bit parity indices.
            deal.batches[j].push((s, i as u8));
            count += 1;
        }
        for pos in 0..n {
            let (eta, j) = self.order[pos];
            let p = &mut self.peers[j];
            let batch = &mut deal.batches[j];
            if batch.is_empty() {
                continue;
            }
            // Each peer queue has room for a complete pass set plus one
            // repair of every index. Reserve the whole deal with one wakeup.
            let Ok(slots) = p.packets.try_reserve_many(batch.len()) else {
                batch.clear();
                continue;
            };
            for ((s, i), slot) in batch.drain(..).zip(slots) {
                self.trace
                    .record(3, Some(p.link.id), s, i, eta.as_micros() as u64);
                p.ahead = p.ahead.saturating_add(record_size() as u64);
                p.remote_bytes = p.remote_bytes.saturating_add(forwarded);
                slot.send(Write::Seed { s, i });
            }
        }
        count
    }

    async fn seed_all(mut self, len: usize, sample: Option<Arc<AtomicU8>>) -> (usize, usize) {
        let mut deal = Deal::new(len, self.peers.len());
        let trial = trial_value("WAVE_GROUP_WINDOW").filter(|w| matches!(w, 32 | 64));
        let prefix = trial_value("WAVE_GROUP_PREFIX").unwrap_or(12);
        deal.window = trial.unwrap_or(GROUP_STRIPES);
        let mut seeds = 0;
        for i in 0..deal.parity_count {
            if deal.broad_passes == deal.parity_count
                && sample.as_ref().is_some_and(|n| {
                    let votes = n.load(Ordering::Relaxed);
                    votes == SAMPLE_PEERS || (votes == MODERATE && i >= prefix)
                })
            {
                deal.broad_passes = i;
            }
            let count = self.pass(i, &mut deal);
            // An empty window can precede other windows with live demand.
            if count == 0
                && (deal.broad_passes == deal.parity_count
                    || self.demand.iter().all(|n| n.load(Ordering::Relaxed) == 0))
            {
                break;
            }
            seeds += count;
            task::yield_now().await;
        }
        (seeds, deal.broad_passes)
    }
    pub(super) fn index(&self, event: &Event) -> Option<usize> {
        self.peers.iter().position(|p| {
            p.link.id == event.peer && p.link.gen == event.gen && !p.link.cancel.is_cancelled()
        })
    }
    pub(super) fn done(&self, owner: NodeId) -> bool {
        self.peers
            .iter()
            .all(|p| p.link.id == owner || p.finished || p.link.cancel.is_cancelled())
    }
    pub(super) fn request(&mut self, event: &Event, j: usize, owned: &[Packet]) {
        self.trace.record(
            12,
            Some(event.peer),
            0,
            event.kind,
            if event.kind == CANCEL_MAP {
                map_tag(event.body())
            } else {
                0
            },
        );
        if event.kind == MESH_RECEIPT {
            self.receipt(j, event.body());
            return;
        }
        let p = &mut self.peers[j];
        if p.finished {
            return;
        }
        let len = p.grant.len();
        let body = event.body();
        let widening = p.reported;
        match event.kind {
            EARLY if !p.reported => {}
            GRANT
                if !p.widened
                    && body.len() == len
                    && body.iter().all(|&v| usize::from(v) <= r()) =>
            {
                if widening {
                    // Only one widening, always to full depth. Reject a stale
                    // narrower report if the full grant won the control race.
                    if body.iter().any(|&n| n != 0 && usize::from(n) != r()) {
                        return;
                    }
                    p.widened = true;
                } else {
                    p.reported = true;
                    if p.grant.iter().all(|n| n.load(Ordering::Relaxed) != u8::MAX) {
                        p.replay_from = owned.len();
                    }
                }
            }
            CANCEL | CANCEL_MAP => {
                cancellations(event, len, &mut p.cancelled, |s| {
                    p.grant[s].store(0, Ordering::Relaxed)
                });
                return;
            }
            FINISH => {
                p.finished = true;
                for slot in p.grant.iter() {
                    slot.store(0, Ordering::Relaxed);
                }
                return;
            }
            _ => return,
        }
        let mut previous = [0; MAX_STRIPES];
        let mut expanded = false;
        for (s, slot) in p.grant.iter().enumerate() {
            let old = slot.load(Ordering::Relaxed);
            if old == 0 {
                continue;
            }
            let next = if event.kind == EARLY {
                u8::try_from(r()).expect("parity count fits in seven bits")
            } else {
                body[s]
            };
            previous[s] = if old == u8::MAX { 0 } else { old };
            expanded |= next > previous[s];
            if next != old {
                slot.store(next, Ordering::Relaxed);
            }
        }
        // Only a wider grant can release saved seeds.
        if !expanded {
            return;
        }
        let start = if widening {
            p.replay_from.min(owned.len())
        } else {
            0
        };
        for packet in &owned[start..] {
            let s = u16::from_le_bytes([packet[0], packet[1]]) as usize;
            let index = packet[2];
            if index >= previous[s] && index < self.peers[j].grant[s].load(Ordering::Relaxed) {
                let p = &mut self.peers[j];
                let eta = p.relay_eta(&self.paths);
                self.queue(j, Write::Forward(packet.clone()), eta);
            }
        }
    }
    // An unreported peer can still ask for a saved seed. Its grant starts at 255.
    pub(super) fn can_forward(&self, owner: NodeId, s: usize, index: u8) -> bool {
        self.peers.iter().any(|p| {
            let depth = p.grant[s].load(Ordering::Relaxed);
            p.link.id != owner
                && (index < depth || (depth > 0 && !p.widened))
                && !p.link.cancel.is_cancelled()
        })
    }
    pub(super) fn relay(&mut self, owner: NodeId, s: usize, packet: Packet) {
        self.update();
        let covered = self.delegate(owner, s, &packet);
        self.order.clear();
        for (j, p) in self.peers.iter_mut().enumerate() {
            let end = p.grant[s].load(Ordering::Relaxed);
            if (covered != 0 && covered & (1u128 << j) != 0)
                || p.link.id == owner
                || end == u8::MAX
                || packet[2] >= end
                || p.link.cancel.is_cancelled()
            {
                continue;
            }
            let eta = p.relay_eta(&self.paths);
            self.order.push((eta, j));
        }
        self.order.sort_unstable();
        // Queue one symbol without suspending the receiver midway through fanout.
        for pos in 0..self.order.len() {
            let (eta, j) = self.order[pos];
            self.queue(j, Write::Forward(packet.clone()), eta);
        }
    }
}

// Keep one cumulative snapshot per congested peer and candidate. This
// worker never holds up demand, repairs, the data stream or other peers.
async fn drain_maps(link: &Link, mut rx: watch::Receiver<Frame>, trace: &Trace) {
    let mut closed = false;
    loop {
        let packet = rx.borrow_and_update().clone();
        let tag = map_tag(&packet.payload[33..]);
        zakura_rt::select! {
            biased;
            changed=rx.changed(), if !closed => {
                closed = changed.is_err();
                continue;
            }
            result=link.ctrl.send(packet)=>{
                if result.is_err() {return;}
                trace.record(11, Some(link.id), 1, CANCEL_MAP, tag);
            }
        }
        if closed || rx.changed().await.is_err() {
            return;
        }
    }
}

fn map_tag(map: &[u8]) -> u64 {
    u64::from_le_bytes(
        blake3::hash(map).as_bytes()[..8]
            .try_into()
            .expect("eight digest bytes"),
    )
}

fn cancellations(event: &Event, len: usize, applied: &mut [u8], mut cancel: impl FnMut(usize)) {
    let body = event.body();
    if event.kind == CANCEL {
        let s = u16::from_le_bytes([body[0], body[1]]) as usize;
        if s < len && applied[s / 8] & (1 << (s % 8)) == 0 {
            applied[s / 8] |= 1 << (s % 8);
            cancel(s);
        }
    } else if body.len() == len.div_ceil(8) {
        for (byte, &bits) in body.iter().enumerate() {
            let mut bits = bits & !applied[byte];
            applied[byte] |= bits;
            while bits != 0 {
                let s = byte * 8 + bits.trailing_zeros() as usize;
                if s < len {
                    cancel(s);
                }
                bits &= bits - 1;
            }
        }
    }
}

pub(super) async fn propose(
    node: &SharedNode,
    id: block::Hash,
    links: Vec<Link>,
    mut rx: mpsc::Receiver<Event>,
    prepared: Arc<Prepared>,
    header: Vec<u8>,
    mut pause: Option<crate::zakura::tx_relay::pause::Lease>,
) -> Option<()> {
    if links.is_empty() || links.len() > 128 {
        return None;
    }
    let len = prepared.stripes.len();
    let single_symbol = prepared.commitment.coding.body_bytes <= WIDTH as u64;
    let mut routes = Routes::new(
        node,
        id,
        links,
        len,
        Some((prepared.clone(), header.into())),
    );
    let mut seeds = 0usize;
    // A single parity symbol recovers the entire body. Send it behind metadata
    // on every link, without waiting for demand or triggering a second fanout.
    if single_symbol {
        for j in 0..routes.peers.len() {
            routes.queue(
                j,
                Write::Seed {
                    s: 0,
                    i: NO_FORWARD,
                },
                Duration::ZERO,
            );
        }
        seeds = routes.peers.len();
    }
    // The sender reads the shared limits at pass boundaries. This task owns
    // demand updates and direct repairs even while every writer is busy.
    let sample = (len > GROUP_STRIPES
        && super::super::super::compact::private_switch("WAVE_GROUP_PARITY"))
    .then(|| Arc::new(AtomicU8::new(0)));
    let mut broad_passes = r();
    let mut sender = (!single_symbol).then(|| {
        task::AbortOnDropHandle::new(task::spawn_named(
            "bpv1-seed-passes",
            routes.clone().seed_all(len, sample.clone()),
        ))
    });
    let mut reports = 0;
    let mut moderate = 0;
    let mut near_votes = 0;
    let threshold = trial_value("WAVE_GROUP_MISSING").unwrap_or(24).min(K);
    let adaptive = matches!(trial_value("WAVE_GROUP_WINDOW"), Some(32 | 64));
    loop {
        let event = if sender.is_none() {
            for p in &mut routes.peers {
                if !p.finished && p.link.cancel.is_cancelled() {
                    p.finish(&routes.demand);
                }
            }
            if pause.is_some() && routes.peers.iter().all(|p| p.reported || p.finished) {
                if let Some(lease) = pause.take() {
                    lease.release("seeds_queued");
                }
            }
            if routes.peers.iter().all(|p| p.finished) {
                break;
            }
            match time::timeout(Duration::from_secs(5), rx.recv()).await {
                Ok(Some(event)) => Some(event),
                _ => break,
            }
        } else {
            zakura_rt::select! {
                count=sender.as_mut()? => {
                    (seeds, broad_passes) = count.ok()?;
                    sender=None;
                    continue;
                }
                event=rx.recv()=>Some(event?),
            }
        };
        if let Some(event) = event {
            let Some(j) = routes.index(&event) else {
                continue;
            };
            routes.trace.record(
                12,
                Some(event.peer),
                0,
                event.kind,
                if event.kind == CANCEL_MAP {
                    map_tag(event.body())
                } else {
                    0
                },
            );
            let p = &mut routes.peers[j];
            match event.kind {
                NEED if !p.reported
                    && event.body().len() == len
                    && event.body().iter().all(|&n| n <= K as u8) =>
                {
                    p.reported = true;
                    for (s, &missing) in event.body().iter().enumerate() {
                        if missing == 0 {
                            p.retire_stripe(&routes.demand, s);
                        }
                    }
                    if let Some(first) = &sample {
                        if reports < usize::from(SAMPLE_PEERS) {
                            if near_total(event.body()) {
                                near_votes += 1;
                                first.fetch_add(1, Ordering::Relaxed);
                            }
                            if adaptive
                                && event.body().iter().map(|&n| usize::from(n)).sum::<usize>()
                                    >= threshold * len
                            {
                                moderate += 1;
                            }
                            if reports + 1 == usize::from(SAMPLE_PEERS)
                                && moderate >= 2
                                && first.load(Ordering::Relaxed) < SAMPLE_PEERS
                            {
                                first.store(MODERATE, Ordering::Relaxed);
                            }
                        }
                    }
                    reports += 1;
                }
                CANCEL | CANCEL_MAP => {
                    let mut applied = p.cancelled;
                    cancellations(&event, len, &mut applied, |s| {
                        p.retire_stripe(&routes.demand, s)
                    });
                    p.cancelled = applied;
                }
                REPAIR if !p.repaired && event.body().len() == len * 8 => {
                    p.repaired = true;
                    for (s, bytes) in event.body().chunks_exact(8).enumerate() {
                        let mask = u64::from_le_bytes(bytes.try_into().ok()?);
                        for i in 0..K {
                            if mask & (1 << i) != 0 {
                                routes.queue(
                                    j,
                                    Write::Seed {
                                        s,
                                        i: i as u8 | NO_FORWARD,
                                    },
                                    Duration::ZERO,
                                );
                            }
                        }
                        if s % 8 == 0 {
                            task::yield_now().await;
                        }
                    }
                }
                FINISH if !p.finished => p.finish(&routes.demand),
                _ => (),
            }
        }
    }
    if sample.is_some() {
        tracing::info!(block_id=%id,broad_passes,near_total_first_three=near_votes,moderate,"parity_grouping");
    }
    tracing::info!(block_id=%id,reports,seeds,"parity_seeded");
    Some(())
}

#[cfg(test)]
fn fixture(len: usize) -> (Routes, Vec<mpsc::Receiver<Write>>) {
    use crate::zakura::{bpv1::test_support::node_id, transport::framed_channel};

    let mut receivers = vec![];
    let peers = (1..=79)
        .map(|i| {
            let (send, _) = framed_channel(1);
            let (packets, rx) = mpsc::channel(r() * len);
            receivers.push(rx);
            Peer {
                link: Link::new(
                    node_id(i),
                    0,
                    send.clone(),
                    send.clone(),
                    send,
                    None,
                    CancellationToken::new(),
                ),
                packets,
                grant: (0..len).map(|_| AtomicU8::new(u8::MAX)).collect(),
                ahead: 0,
                relay_path: None,
                remote_bytes: 0,
                finished: false,
                reported: false,
                widened: false,
                replay_from: 0,
                repaired: false,
                cancelled: [0; MAX_STRIPES / 8],
                pending_map: None,
            }
        })
        .collect();
    let routes = Routes {
        mesh: None,
        peers,
        demand: (0..len).map(|_| AtomicU8::new(79)).collect(),
        paths: PeerPaths::new(),
        order: vec![],
        seq: 0,
        id: block::Hash([0; 32]),
        trace: Trace::default(),
    };
    (routes, receivers)
}

#[cfg(test)]
#[test]
fn full_stripe_uses_distinct_owners_and_waits_for_the_last_receiver_to_cancel() {
    use crate::zakura::bpv1::test_support::node_id;
    let (mut routes, mut receivers) = fixture(1);
    let mut deal = Deal::new(1, 79);
    for i in 0..r() {
        assert_eq!(routes.pass(i, &mut deal), 1);
    }
    assert_eq!(deal.used[0].count_ones() as usize, r());
    let mut indices = vec![];
    for rx in &mut receivers {
        if let Ok(packet) = rx.try_recv() {
            indices.push(packet.location().1);
            assert!(rx.try_recv().is_err());
        }
    }
    indices.sort_unstable();
    assert_eq!(
        indices,
        (0..u8::try_from(r()).unwrap()).collect::<Vec<u8>>()
    );

    for peer in &routes.peers[..78] {
        peer.retire_stripe(&routes.demand, 0);
        peer.retire_stripe(&routes.demand, 0);
    }
    assert!(routes.can_forward(node_id(1), 0, 63));
    assert!(!routes.can_forward(node_id(79), 0, 63));
    assert_eq!(routes.demand[0].load(Ordering::Relaxed), 1);
    routes.peers[78].finish(&routes.demand);
    assert!(!routes.can_forward(node_id(1), 0, 63));
    assert_eq!(routes.demand[0].load(Ordering::Relaxed), 0);
}

#[cfg(test)]
#[test]
fn relay_queues_one_symbol_for_all_granted_peers_in_one_call() {
    let (mut routes, mut receivers) = fixture(1);
    let owner = routes.peers[0].link.id;
    for peer in &routes.peers {
        peer.grant[0].store(1, Ordering::Relaxed);
    }
    routes.peers[33].grant[0].store(0, Ordering::Relaxed);
    routes.peers[65].link.cancel.cancel();
    let packet: Packet = vec![0; record_size()].into();
    routes.relay(owner, 0, packet.clone());
    for (j, rx) in receivers.iter_mut().enumerate() {
        if !matches!(j, 0 | 33 | 65) {
            let Write::Forward(sent) = rx.try_recv().unwrap() else {
                panic!("expected a forwarded symbol");
            };
            assert!(Arc::ptr_eq(&sent, &packet));
        }
        assert!(rx.try_recv().is_err());
    }
}

#[cfg(test)]
#[test]
fn seed_pass_scatter_501_stripes_across_79_peers() {
    let (mut routes, mut receivers) = fixture(501);
    let mut deal = Deal::new(501, 79);
    let start = Instant::now();
    for i in 0..r() {
        // Change path backlog each pass to scramble rankings.
        for (j, p) in routes.peers.iter_mut().enumerate() {
            p.ahead = ((j * (i + 1) + i * 17) % 79 * record_size()) as u64;
        }
        assert_eq!(routes.pass(i, &mut deal), 501);
        if i == 16 {
            eprintln!("17 passes {:?}", start.elapsed());
        }
    }
    eprintln!("64 passes {:?}", start.elapsed());
    assert!(deal.used.iter().all(|s| s.count_ones() as usize == r()));
    let mut seen = [0u128; 501];
    let mut max = 0;
    for rx in &mut receivers {
        let mut per_pass = vec![0; r()];
        while let Ok(packet) = rx.try_recv() {
            let (s, i) = packet.location();
            per_pass[i as usize] += 1;
            seen[s] |= 1u128 << i;
        }
        assert!(per_pass.iter().all(|v| (6..=7).contains(v)));
        max = max.max(*per_pass.iter().max().unwrap());
    }
    eprintln!("max deal {max}");
    assert!(seen.iter().all(|&s| s == (1u128 << r()) - 1));
}

#[cfg(test)]
#[test]
fn bitmap_cancels_only_covered_stripes() {
    let (mut routes, _) = fixture(10);
    let p = &routes.peers[0];
    let event = Event {
        peer: p.link.id,
        gen: p.link.gen,
        kind: CANCEL_MAP,
        bytes: frame(routes.id, CANCEL_MAP, &[0x81, 0xfe]).payload,
    };
    routes.request(&event, 0, &[]);
    for (s, slot) in routes.peers[0].grant.iter().enumerate() {
        assert_eq!(slot.load(Ordering::Relaxed) == 0, matches!(s, 0 | 7 | 9));
    }
}

#[cfg(test)]
#[test]
fn bitmap_reaches_proposer_and_relays_while_need_is_direct() {
    use crate::zakura::transport::framed_channel;
    let (mut routes, _) = fixture(10);
    let owner = routes.peers[0].link.id;
    let mut readers: Vec<_> = routes
        .peers
        .iter_mut()
        .map(|p| {
            let (send, recv) = framed_channel(2);
            p.link.ctrl = send;
            recv
        })
        .collect();
    routes.cancel_map(&[0x81, 2]);
    routes.send(owner, NEED, &[1; 10]);
    for (i, rx) in readers.iter_mut().enumerate() {
        assert_eq!(
            &rx.try_recv().unwrap().payload[32..],
            &[CANCEL_MAP, 0x81, 2]
        );
        if i == 0 {
            assert_eq!(rx.try_recv().unwrap().payload[32], NEED);
        }
        assert!(rx.try_recv().is_err());
    }
}

#[cfg(test)]
#[test]
fn near_and_far_owners_keep_their_share_when_eta_ranking_changes() {
    let mut deal = Deal::new(1, 6);
    let mut order = (0..6).map(|i| (Duration::ZERO, i)).collect::<Vec<_>>();
    for i in 0..6 {
        let start = deal.start(&order, 63, |j| {
            Duration::from_millis(if j < 4 { 1 } else { 10 })
        });
        assert_eq!(deal.ring[start] >= 4, i % 3 == 2);
        order.rotate_left(1);
    }
    assert_eq!(deal.starts, 63);
}

#[cfg(test)]
pub(super) fn control_fixture(len: usize) -> (Routes, FramedRecv, FramedRecv) {
    use crate::zakura::transport::framed_channel;
    let (mut routes, _) = fixture(len);
    routes.peers.truncate(2);
    let (a, owner) = framed_channel(1);
    let (b, relay) = framed_channel(1);
    routes.peers[0].link.ctrl = a;
    routes.peers[1].link.ctrl = b;
    (routes, owner, relay)
}

#[cfg(test)]
#[tokio::test]
async fn full_control_queue_coalesces_maps_independently() {
    let (mut routes, mut owner, mut relay) = control_fixture(4);
    let id = routes.peers[0].link.id;
    routes.send(id, NEED, &[1; 4]);
    routes.cancel_map(&[1]);
    assert_eq!(relay.try_recv().unwrap().payload[33], 1);
    task::yield_now().await;
    routes.cancel_map(&[3]);
    assert_eq!(relay.try_recv().unwrap().payload[33], 3);
    routes.cancel_map(&[7]);
    assert_eq!(relay.try_recv().unwrap().payload[33], 7);
    assert_eq!(owner.try_recv().unwrap().payload[32], NEED);
    assert_eq!(
        time::timeout(Duration::from_secs(1), owner.recv())
            .await
            .unwrap()
            .unwrap()
            .payload[33],
        7
    );
    drop(routes);
    assert!(owner.recv().await.is_none());
}

#[cfg(test)]
#[test]
fn only_new_grants_release_saved_indices() {
    let (mut routes, mut receivers) = fixture(3);
    let peer = routes.peers[0].link.id;
    let owned: Vec<Packet> = (0..3)
        .flat_map(|s| (0..3).map(move |i| Packet::from([s, 0, i])))
        .collect();
    routes.peers[0].grant[0].store(0, Ordering::Relaxed);
    routes.peers[0].grant[1].store(1, Ordering::Relaxed);
    routes.peers[0].grant[2].store(3, Ordering::Relaxed);
    let grant = Event {
        peer,
        gen: 0,
        kind: GRANT,
        bytes: frame(routes.id, GRANT, &[3, 3, 1]).payload,
    };
    routes.request(&grant, 0, &owned);
    assert_eq!(receivers[0].try_recv().unwrap().location(), (1, 1));
    assert_eq!(receivers[0].try_recv().unwrap().location(), (1, 2));
    assert!(receivers[0].try_recv().is_err());
    assert_eq!(routes.peers[0].grant[0].load(Ordering::Relaxed), 0);
    assert_eq!(routes.peers[0].grant[2].load(Ordering::Relaxed), 1);
}

#[cfg(test)]
#[test]
fn duplicate_maps_and_late_grants_keep_cancelled_stripes_terminal() {
    let (mut routes, _) = fixture(4);
    let peer = routes.peers[0].link.id;
    for (kind, body) in [
        (CANCEL_MAP, &[3][..]),
        (CANCEL_MAP, &[1]),
        (CANCEL, &[0, 0]),
        (EARLY, &[]),
        (GRANT, &[64; 4]),
    ] {
        routes.request(
            &Event {
                peer,
                gen: 0,
                kind,
                bytes: frame(routes.id, kind, body).payload,
            },
            0,
            &[],
        );
    }
    assert_eq!(
        routes.peers[0]
            .grant
            .iter()
            .map(|s| s.load(Ordering::Relaxed))
            .collect::<Vec<_>>(),
        [0, 0, 64, 64]
    );
}

#[cfg(test)]
#[test]
fn pass_retires_disconnected_peer_but_preserves_live_straggler() {
    let (mut routes, _rx) = fixture(1);
    for p in &routes.peers[..77] {
        p.retire_stripe(&routes.demand, 0);
    }
    routes.peers[77].link.cancel.cancel();
    let mut sender = routes.clone();
    let mut deal = Deal::new(1, 79);
    assert_eq!(sender.pass(0, &mut deal), 1);
    routes.peers[77].finish(&routes.demand);
    assert_eq!(routes.demand[0].load(Ordering::Relaxed), 1);
    routes.peers[78].finish(&routes.demand);
    assert_eq!(sender.pass(1, &mut deal), 0);
}

#[cfg(test)]
#[test]
fn grouped_passes_keep_the_prefix_and_finish_every_window_once() {
    let (mut routes, mut receivers) = fixture(501);
    let mut deal = Deal::new(501, 79);
    let mut seen = [0u128; 501];
    for pass in 0..r() {
        if pass == 12 {
            deal.broad_passes = pass;
        }
        assert_eq!(routes.pass(pass, &mut deal), 501);
        for rx in &mut receivers {
            while let Ok(packet) = rx.try_recv() {
                let (s, index) = packet.location();
                assert_eq!(seen[s] & (1u128 << index), 0);
                seen[s] |= 1u128 << index;
            }
        }
        if pass == 11 {
            assert!(seen.iter().all(|&mask| mask == (1 << 12) - 1));
        }
        if pass == 15 {
            // Four passes cover the 32 * 52 unscheduled slots of window
            // one and part of window two. Later windows retain their prefix.
            assert!(seen[..32].iter().all(|&mask| mask == (1u128 << r()) - 1));
            assert!(seen[64..].iter().all(|&mask| mask == (1 << 12) - 1));
        }
    }
    assert!(seen.iter().all(|&mask| mask == (1u128 << r()) - 1));
    assert!(deal
        .used
        .iter()
        .all(|mask| mask.count_ones() as usize == r()));
}

#[cfg(test)]
#[tokio::test]
async fn grouping_requires_three_near_total_reports_and_skips_retired_windows() {
    assert!(near_total(&[63; 501]));
    assert!(!near_total(&[32; 501]));
    assert!(!near_total(&[6; 501]));
    for votes in [0, 2, SAMPLE_PEERS] {
        let (routes, _receivers) = fixture(65);
        for s in &routes.demand[..32] {
            s.store(0, Ordering::Relaxed);
        }
        let (seeds, broad) = routes
            .seed_all(65, Some(Arc::new(AtomicU8::new(votes))))
            .await;
        assert_eq!(seeds, 33 * r());
        assert_eq!(broad, if votes == SAMPLE_PEERS { 0 } else { r() });
    }
}

#[cfg(test)]
#[test]
fn grouped_schedule_covers_every_slot_at_both_parity_depths() {
    for parity_count in [64, 68] {
        for prefix in [0, 12, 28, 63] {
            for window in [32, 64] {
                for len in [1, 33, 65, 501] {
                    let mut deal = Deal::new(len, 79);
                    deal.parity_count = parity_count;
                    deal.window = window;
                    deal.broad_passes = prefix;
                    let mut seen = vec![0u128; len];
                    for pass in 0..parity_count {
                        for offset in 0..len {
                            let (s, i) = deal.position(pass, offset);
                            if pass < prefix {
                                assert_eq!((s, i), (offset, pass));
                            }
                            assert!(i < parity_count);
                            assert_eq!(seen[s] & (1 << i), 0);
                            seen[s] |= 1 << i;
                        }
                    }
                    assert!(seen.iter().all(|&v| v == (1 << parity_count) - 1));
                }
            }
        }
    }
}

#[cfg(test)]
#[test]
fn widening_replays_once_and_never_reopens_a_retired_stripe() {
    let (mut routes, mut out) = fixture(2);
    let id = routes.id;
    let peer = routes.peers[0].link.id;
    let grant = |kind, body: &[u8]| Event {
        peer,
        gen: 0,
        kind,
        bytes: frame(id, kind, body).payload,
    };
    let saved: Vec<Packet> = vec![
        vec![0, 0, 8].into(),
        vec![0, 0, 9].into(),
        vec![1, 0, 10].into(),
    ];
    routes.request(&grant(EARLY, &[]), 0, &saved[..1]);
    routes.request(&grant(GRANT, &[4, 4]), 0, &saved[..1]);
    routes.request(&grant(CANCEL_MAP, &[2]), 0, &saved);
    routes.request(&grant(GRANT, &[2, 4]), 0, &saved);
    assert_eq!(routes.peers[0].grant[0].load(Ordering::Relaxed), 4);
    let full = u8::try_from(r()).unwrap();
    for _ in 0..2 {
        routes.request(&grant(GRANT, &[full, full]), 0, &saved);
    }
    assert_eq!(out[0].try_recv().unwrap().location(), (0, 8));
    assert_eq!(out[0].try_recv().unwrap().location(), (0, 9));
    assert!(out[0].try_recv().is_err());
    assert_eq!(routes.peers[0].grant[1].load(Ordering::Relaxed), 0);
}

#[cfg(test)]
pub(super) fn forwarding_fixture() -> (Routes, impl FnMut() -> Option<(usize, u8)>) {
    let (mut routes, mut queues) = fixture(2);
    routes.peers.truncate(2);
    for grant in routes.peers[1].grant.iter() {
        grant.store(64, Ordering::Relaxed);
    }
    let mut queue = queues.swap_remove(1);
    (routes, move || queue.try_recv().ok().map(|w| w.location()))
}

#[cfg(test)]
pub(super) fn section_forwarding_fixture() -> (Routes, FramedRecv) {
    use crate::zakura::transport::framed_channel;
    let (mut routes, mut readers) = fixture(1);
    routes.peers.truncate(3);
    let (send, rx) = framed_channel(1);
    let peer = &mut routes.peers[1];
    peer.link.data = send;
    drop(task::spawn_named(
        "parity-forward-test",
        writer(
            peer.link.clone(),
            routes.id,
            readers.remove(1),
            peer.grant.clone(),
            None,
            Trace::default(),
        ),
    ));
    (routes, rx)
}

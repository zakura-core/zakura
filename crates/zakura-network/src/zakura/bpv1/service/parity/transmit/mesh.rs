//! A sender combines grants only when both endpoints nominated each other.
//! A seven-bit mask names positions in the importer's connection offer.
use super::*;

// A queued copy shares its immutable slot bindings with its importer.
// Rebuilding groups cannot redirect outstanding copies to a different peer.
pub(super) type Targets = Arc<[(u8, usize, Arc<[AtomicU8]>)]>;

pub(super) fn live_targets(targets: &Targets, requested: u8, stripe: usize) -> u8 {
    targets.iter().fold(requested, |bits, (slot, _, grant)| {
        if bits & slot != 0 && grant[stripe].load(Ordering::Relaxed) == 0 {
            bits & !slot
        } else {
            bits
        }
    })
}

#[derive(Clone)]
struct Importer {
    via: usize,
    subscribers: Targets,
}

#[derive(Clone)]
struct Group {
    options: Vec<Importer>,
    cursor: usize,
}

#[derive(Clone, Default)]
struct Probe {
    first: Option<([u8; 3], Instant)>,
    handled: bool,
    answered: bool,
}

#[derive(Clone)]
pub(super) struct Mesh {
    salt: [u8; 32],
    local: Vec<Vec<usize>>,
    offers: Vec<Vec<usize>>,
    groups: Vec<Group>,
    dirty: bool,
    transit: Vec<u128>,
    joined: u128,
    rotate: bool,
    feedback: bool,
    probes: Vec<Probe>,
    history: Vec<Duration>,
    local_hop: Duration,
}

impl Mesh {
    pub(super) fn new(id: block::Hash, local: NodeId, n: usize, len: usize) -> Self {
        let mut key = blake3::Hasher::new();
        key.update(&id.0).update(local.as_bytes());
        Self {
            salt: *key.finalize().as_bytes(),
            local: vec![vec![]; n],
            offers: vec![vec![]; n],
            groups: vec![],
            dirty: false,
            transit: vec![0; len],
            joined: 0,
            rotate: super::super::super::super::compact::private_switch("WAVE_IMPORT_ROTATE"),
            feedback: super::super::super::super::compact::private_switch("WAVE_IMPORT_ETA"),
            probes: vec![Probe::default(); n],
            history: vec![Duration::ZERO; n],
            local_hop: Duration::ZERO,
        }
    }
    fn refresh(&mut self, peers: &[Peer], owner: NodeId) {
        if !self.dirty {
            return;
        }
        self.dirty = false;
        if self.feedback {
            let mut local = Vec::new();
            for (j, peer) in peers.iter().enumerate() {
                self.history[j] =
                    Duration::from_micros(peer.link.import_delay_us.load(Ordering::Relaxed));
                if near_rate(&peer.link).is_some() {
                    if let Some(rtt) = peer.link.load.as_ref().and_then(|l| l.borrow().min_rtt) {
                        local.push(rtt / 2);
                    }
                }
            }
            local.sort_unstable();
            self.local_hop = local.get(local.len() / 2).copied().unwrap_or_default();
        }
        self.groups.clear();
        let mut used = vec![false; peers.len()];
        let mut candidates: Vec<_> = (0..peers.len())
            .filter(|&j| !self.offers[j].is_empty() && peers[j].link.id != owner)
            .collect();
        // Rotate stream owners independently for each remote seed holder.
        candidates.sort_unstable_by_key(|&j| {
            *blake3::keyed_hash(&self.salt, peers[j].link.id.as_bytes()).as_bytes()
        });
        for a in candidates {
            if used[a] {
                continue;
            }
            let subscribers: Vec<_> = self.offers[a]
                .iter()
                .enumerate()
                .filter_map(|(slot, &b)| {
                    (b < peers.len()
                        && b != a
                        && !used[b]
                        && peers[b].link.id != owner
                        && self.offers[b].contains(&a))
                    .then_some((1u8 << slot, b))
                })
                .collect();
            if subscribers.is_empty() {
                continue;
            }
            for &(_, b) in &subscribers {
                used[b] = true;
            }
            used[a] = true;
            let members = std::iter::once(a)
                .chain(subscribers.iter().map(|&(_, b)| b))
                .collect::<Vec<_>>();
            let mut options = Vec::new();
            for &via in &members {
                if via != a && !self.rotate {
                    break;
                }
                let subscribers: Targets = self.offers[via]
                    .iter()
                    .enumerate()
                    .filter(|&(_, &b)| {
                        b != via && members.contains(&b) && self.offers[b].contains(&via)
                    })
                    .map(|(slot, &b)| (1u8 << slot, b, peers[b].grant.clone()))
                    .collect();
                // Retain direct service for any non-mutual edge.
                if !subscribers.is_empty() {
                    options.push(Importer { via, subscribers });
                }
            }
            self.groups.push(Group { options, cursor: 0 });
        }
    }
}

impl Group {
    // Race a pair of rotating candidates when feedback is available. Sample
    // each starting slot equally so history cannot monopolize the group.
    fn choose(
        &mut self,
        peers: &mut [Peer],
        paths: &PeerPaths,
        feedback: bool,
        history: &[Duration],
    ) -> Option<(&Importer, Duration)> {
        let first = self.cursor;
        self.cursor = (first + 1) % self.options.len();
        let mut winner = None;
        for offset in 0..self.options.len() {
            let option = &self.options[(first + offset) % self.options.len()];
            let peer = &mut peers[option.via];
            if peer.link.cancel.is_cancelled() || peer.packets.capacity() == 0 {
                continue;
            }
            let eta = peer.relay_eta(paths);
            let score = if feedback {
                eta.saturating_add(history[option.via])
            } else {
                eta
            };
            if winner.is_none_or(|(_, prior)| score < prior) {
                winner = Some((option, score));
            }
            if !feedback || offset > 0 {
                break;
            }
        }
        winner
    }
}

impl Routes {
    pub(in super::super) fn nearby(&self, owner: NodeId) -> Vec<NodeId> {
        let mut candidates: Vec<_> = self
            .peers
            .iter()
            .filter(|p| p.link.id != owner && near_rate(&p.link).is_some())
            .map(|p| {
                (
                    self.paths
                        .relay_path(&p.link.id)
                        .eta(p.ahead, record_size() as u64),
                    p.link.id,
                )
            })
            .collect();
        candidates.sort_by_key(|p| p.0);
        candidates.into_iter().map(|(_, id)| id).collect()
    }
    pub(in super::super) fn local_destination(
        &self,
        id: NodeId,
    ) -> Option<(Link, Arc<[AtomicU8]>)> {
        self.peers
            .iter()
            .find(|p| p.link.id == id && !p.link.cancel.is_cancelled())
            .map(|p| (p.link.clone(), p.grant.clone()))
    }
    pub(in super::super) fn send_peer(
        &self,
        id: NodeId,
        kind: u8,
        body: &[u8],
        data: bool,
    ) -> bool {
        let Some(p) = self
            .peers
            .iter()
            .find(|p| p.link.id == id && !p.link.cancel.is_cancelled())
        else {
            return false;
        };
        let channel = if data { &p.link.data } else { &p.link.ctrl };
        channel.try_send(frame(self.id, kind, body)).is_ok()
    }
    pub(in super::super) fn subscribe(&mut self, owner: NodeId) {
        if self.mesh.is_none() {
            return;
        }
        let mut joined = 0u128;
        let mut width = 0;
        let mut grants = 0;
        let mut offers = 0;
        for j in 0..self.peers.len() {
            let link = self.peers[j].link.clone();
            if link.id == owner || link.cancel.is_cancelled() {
                continue;
            }
            let mut grant = fresh_hello(&link) && near_rate(&link).is_some();
            if remote(&link) {
                let slots = lock(&link.sent_slots);
                if !slots.is_empty() {
                    let local = &mut self.mesh.as_mut().unwrap().local[j];
                    for &id in slots.iter() {
                        local.push(
                            self.peers
                                .iter()
                                .position(|p| {
                                    p.link.id == id && id != owner && fresh_hello(&p.link)
                                })
                                .unwrap_or(usize::MAX),
                        );
                    }
                    width = width.max(local.len());
                    joined |= 1 << j;
                }
                if let Some((at, body)) = lock(&link.standing).as_ref() {
                    if at.elapsed() < Duration::from_secs(3) {
                        self.offer(j, body);
                        if !self.mesh.as_ref().unwrap().offers[j].is_empty() {
                            offers += 1;
                            grant = true;
                        }
                    }
                }
            }
            if grant {
                grants += 1;
                for g in self.peers[j].grant.iter() {
                    g.store(
                        u8::try_from(r()).expect("parity count fits in seven bits"),
                        Ordering::Relaxed,
                    );
                }
            }
        }
        self.mesh.as_mut().unwrap().joined = joined;
        self.trace.record(46, None, offers, 0, grants);
        self.trace
            .record(40, None, width, 0, u64::from(joined.count_ones()));
    }
    pub(super) fn offer(&mut self, j: usize, body: &[u8]) {
        let Some(mesh) = self.mesh.as_mut() else {
            return;
        };
        if !mesh.offers[j].is_empty() || !remote(&self.peers[j].link) || body.len() > 7 * 32 {
            return;
        }
        for bytes in body.chunks_exact(32) {
            let idx = self
                .peers
                .iter()
                .position(|p| p.link.id.as_bytes() == bytes)
                .unwrap_or(usize::MAX);
            if idx != usize::MAX && mesh.offers[j].contains(&idx) {
                mesh.offers[j].clear();
                return;
            }
            mesh.offers[j].push(idx);
        }
        // Count mutual nominations even if no later seed can use the pair.
        let mutual = mesh.offers[j]
            .iter()
            .filter(|&&other| other < mesh.offers.len() && mesh.offers[other].contains(&j))
            .count();
        self.trace.record(
            45,
            Some(self.peers[j].link.id),
            mesh.offers[j].len(),
            0,
            mutual as u64,
        );
        mesh.dirty = true;
    }
    // Only a successfully enqueued import replaces direct deliveries.
    pub(super) fn delegate(&mut self, owner: NodeId, s: usize, packet: &Packet) -> u128 {
        let Some(mesh) = self.mesh.as_mut() else {
            return 0;
        };
        mesh.refresh(&self.peers, owner);
        let mut covered = 0;
        for g in &mut mesh.groups {
            let Some((option, eta)) =
                g.choose(&mut self.peers, &self.paths, mesh.feedback, &mesh.history)
            else {
                self.trace.record(49, None, s, packet[2], 0);
                continue;
            };
            let a = option.via;
            let competing = if mesh.feedback {
                option
                    .subscribers
                    .iter()
                    .filter(|(_, b, _)| granted(&self.peers[*b], s, packet[2]))
                    .count()
            } else {
                0
            };
            let mut mask = 0;
            let mut delegated = 0u128;
            for &(bit, b, _) in option.subscribers.iter() {
                let peer = &mut self.peers[b];
                if !granted(peer, s, packet[2]) || peer.link.cancel.is_cancelled() {
                    continue;
                }
                let direct = peer.relay_eta(&self.paths);
                let direct_limit = if mesh.feedback {
                    // Approximate shared egress using this path's delivery
                    // rate. The median local hop estimates forwarding time.
                    let path = peer.relay_path.expect("relay_eta caches the path");
                    let extra = (competing.saturating_sub(1) * record_size()) as u64;
                    let shared = path.eta(0, extra).saturating_sub(path.eta(0, 0));
                    direct
                        .saturating_add(mesh.history[b])
                        .saturating_add(shared)
                        .saturating_add(Duration::from_millis(2))
                } else {
                    direct.saturating_add(Duration::from_millis(2))
                };
                let via = if mesh.feedback {
                    eta.saturating_add(mesh.local_hop)
                } else {
                    eta
                };
                if via > direct_limit {
                    continue;
                }
                mask |= bit;
                delegated |= 1u128 << b;
            }
            if mask == 0 {
                continue;
            }
            if self.peers[a]
                .packets
                .try_send(Write::Transit(
                    packet.clone(),
                    mask,
                    option.subscribers.clone(),
                ))
                .is_ok()
            {
                if mesh.feedback && mesh.probes[a].first.is_none() {
                    mesh.probes[a].first =
                        Some(([packet[0], packet[1], packet[2]], Instant::now()));
                    self.trace.record(
                        60,
                        Some(self.peers[a].link.id),
                        s,
                        packet[2],
                        u64::try_from(eta.as_micros()).unwrap_or(u64::MAX),
                    );
                }
                self.peers[a].ahead += record_size() as u64;
                covered |= delegated | (1u128 << a);
                self.trace
                    .record(41, Some(self.peers[a].link.id), s, packet[2], mask as u64);
            }
        }
        covered
    }

    // A receipt only influences future rankings. Measure elapsed time locally
    // and accept at most one matching reply per link and candidate.
    pub(super) fn receipt(&mut self, j: usize, body: &[u8]) {
        let Some(mesh) = self.mesh.as_mut() else {
            return;
        };
        let probe = &mut mesh.probes[j];
        let Some((key, sent)) = probe.first else {
            return;
        };
        if probe.handled || body != key {
            return;
        }
        probe.handled = true;
        let link = &self.peers[j].link;
        let rtt = link
            .load
            .as_ref()
            .and_then(|l| l.borrow().min_rtt)
            .unwrap_or_default();
        let elapsed = sent.elapsed();
        let excess = elapsed.saturating_sub(rtt).min(rtt);
        let sample = u64::try_from(excess.as_micros()).unwrap_or(u64::MAX);
        let old = link.import_delay_us.load(Ordering::Relaxed);
        link.import_delay_us.store(
            old.saturating_mul(3).saturating_add(sample) / 4,
            Ordering::Relaxed,
        );
        self.trace.record(
            61,
            Some(link.id),
            usize::from(u16::from_le_bytes([key[0], key[1]])),
            key[2],
            u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX),
        );
    }

    pub(in super::super) fn subscribed(&self) -> bool {
        self.mesh.as_ref().is_some_and(|m| m.joined != 0)
    }

    pub(in super::super) fn transit_allowed(
        &self,
        j: usize,
        s: usize,
        bit: u128,
        mask: u8,
    ) -> bool {
        self.mesh.as_ref().is_some_and(|m| {
            m.joined & (1 << j) != 0
                && mask != 0
                && (mask as usize) < (1 << m.local[j].len())
                && m.transit[s] & bit == 0
        })
    }

    pub(in super::super) fn redistribute(&mut self, j: usize, s: usize, mask: u8, bytes: &[u8]) {
        let mesh = self.mesh.as_mut().unwrap();
        mesh.transit[s] |= 1 << bytes[2];
        if mesh.feedback && !mesh.probes[j].answered {
            mesh.probes[j].answered = true;
            let [lo, hi] = u16::try_from(s)
                .expect("stripe fits in nine bits")
                .to_le_bytes();
            let _ =
                self.peers[j]
                    .link
                    .ctrl
                    .try_send(frame(self.id, MESH_RECEIPT, &[lo, hi, bytes[2]]));
        }
        let mut packet: Packet = bytes.into();
        Arc::get_mut(&mut packet).unwrap()[..2].copy_from_slice(&(s as u16).to_le_bytes());
        let mut served = 0u64;
        for (slot, &b) in mesh.local[j].iter().enumerate() {
            if b >= self.peers.len() {
                continue;
            }
            let peer = &mut self.peers[b];
            if mask & (1 << slot) == 0
                || b == j
                // The supplier may have assigned this copy before a narrower
                // grant arrived. Only withdrawal stops an in-flight assignment.
                || matches!(peer.grant[s].load(Ordering::Relaxed), 0 | u8::MAX)
                || peer.link.cancel.is_cancelled()
            {
                continue;
            }
            if peer
                .packets
                .try_send(Write::Forward(packet.clone()))
                .is_ok()
            {
                peer.ahead += record_size() as u64;
                served += 1;
            }
        }
        self.trace
            .record(42, Some(self.peers[j].link.id), s, bytes[2], served);
    }
}
fn granted(p: &Peer, s: usize, i: u8) -> bool {
    let n = p.grant[s].load(Ordering::Relaxed);
    n != u8::MAX && i < n
}
fn remote(link: &Link) -> bool {
    link.load
        .as_ref()
        .and_then(|l| l.borrow().min_rtt)
        .is_some_and(|r| r > Duration::from_millis(5))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::zakura::bpv1::test_support::node_id;
    use crate::zakura::transport::framed_channel;

    fn path(ms: u64, rate: u64) -> watch::Receiver<ConnLoad> {
        watch::channel(ConnLoad::with_path(Duration::from_millis(ms), rate, rate)).1
    }

    #[test]
    fn mutual_offers_combine_one_import_and_preserve_direct_fallback() {
        let (mut routes, mut queues) = fixture(1);
        routes.peers.truncate(3);
        let mut mesh = Mesh::new(routes.id, node_id(90), 3, 1);
        // Exercise the original single-importer fallback independently of
        // the separate rotating importer test.
        mesh.rotate = false;
        mesh.feedback = false;
        routes.mesh = Some(mesh);
        for peer in &mut routes.peers {
            peer.link.load = Some(path(90, 300_000_000));
            peer.grant[0].store(64, Ordering::Relaxed);
        }
        let packet: Packet = vec![0; record_size()].into();
        let owner = node_id(80);
        routes.offer(0, node_id(2).as_bytes());
        assert_eq!(routes.delegate(owner, 0, &packet), 0);
        routes.offer(1, node_id(1).as_bytes());
        routes.relay(owner, 0, packet.clone());
        let via = routes.mesh.as_ref().unwrap().groups[0].options[0].via;
        assert!(matches!(
            queues[via].try_recv(),
            Ok(Write::Transit(_, 1, _))
        ));
        assert!(queues[1 - via].try_recv().is_err());
        assert!(matches!(queues[2].try_recv(), Ok(Write::Forward(_))));
        // A slow importer stays connected, but its subscriber gets a direct copy.
        routes.peers[via].ahead = 64 << 20;
        routes.relay(owner, 0, packet.clone());
        assert!(matches!(queues[via].try_recv(), Ok(Write::Forward(_))));
        assert!(matches!(queues[1 - via].try_recv(), Ok(Write::Forward(_))));
        routes.peers[via].ahead = 0;
        routes.peers[via].link.cancel.cancel();
        routes.relay(owner, 0, packet);
        assert!(matches!(queues[1 - via].try_recv(), Ok(Write::Forward(_))));
    }

    #[test]
    fn standing_pair_can_relay_before_early_and_expiry_restores_pull() {
        let (mut r, mut queues) = fixture(1);
        r.peers.truncate(3);
        r.mesh = Some(Mesh::new(r.id, node_id(90), 3, 1));
        for (i, p) in r.peers.iter().enumerate() {
            p.grant[0].store(u8::MAX, Ordering::Relaxed);
            *lock(&p.link.standing) = Some((
                Instant::now() - Duration::from_secs(if i == 2 { 4 } else { 0 }),
                node_id(if i == 0 { 2 } else { 1 }).as_bytes().to_vec(),
            ));
        }
        for p in &mut r.peers {
            p.link.load = Some(path(90, 1));
        }
        let owner = node_id(80);
        r.subscribe(owner);
        let packet: Packet = vec![0; record_size()].into();
        r.relay(owner, 0, packet.clone());
        let via = r.mesh.as_ref().unwrap().groups[0].options[0].via;
        assert!(matches!(
            queues[via].try_recv(),
            Ok(Write::Transit(_, 1, _))
        ));
        assert!(queues[1 - via].try_recv().is_err());
        assert!(queues[2].try_recv().is_err());
        for j in 0..3 {
            let peer = &r.peers[j].link;
            let event = Event {
                peer: peer.id,
                gen: peer.gen,
                kind: EARLY,
                bytes: frame(r.id, EARLY, &[]).payload,
            };
            r.request(&event, j, std::slice::from_ref(&packet));
        }
        assert!(queues[0].try_recv().is_err() && queues[1].try_recv().is_err());
        assert!(matches!(queues[2].try_recv(), Ok(Write::Forward(_))));
    }

    #[test]
    fn subscription_accepts_idle_nearby_links_with_fresh_consent() {
        let (mut r, mut queues) = fixture(1);
        r.peers.truncate(4);
        r.mesh = Some(Mesh::new(r.id, node_id(90), 4, 1));
        let (tx, mut rx) = framed_channel(2);
        r.peers[0].link.ctrl = tx;
        for (j, peer) in r.peers.iter_mut().enumerate() {
            peer.link.load = Some(path(
                if j == 0 { 90 } else { 1 },
                if j == 3 { 0 } else { 300_000_000 },
            ));
            if j != 2 {
                *lock(&peer.link.mesh_hello) = Some(Instant::now());
            }
            peer.grant[0].store(64, Ordering::Relaxed);
        }
        advertise(
            &r.peers[0].link,
            &[(Duration::ZERO, node_id(2)), (Duration::ZERO, node_id(4))],
        );
        r.subscribe(node_id(80));
        let offer = rx.try_recv().unwrap();
        assert_eq!(&offer.payload[..32], &[0; 32]);
        assert!(rx.try_recv().is_err());
        let ids = &offer.payload[33..];
        assert_eq!(ids.len(), 64);
        assert!(ids.chunks_exact(32).any(|id| id == node_id(4).as_bytes()));
        let slot = ids
            .chunks_exact(32)
            .position(|id| id == node_id(2).as_bytes())
            .unwrap();
        let target = 1 << slot;
        assert!(r.transit_allowed(0, 0, 1, 1));
        assert!(!r.transit_allowed(1, 0, 1, 1));
        assert!(!r.transit_allowed(0, 0, 1, 4));
        let mut data = vec![0; record_size()];
        data[1] = 2;
        r.redistribute(0, 0, target, &data);
        let Write::Forward(frame) = queues[1].try_recv().unwrap() else {
            panic!()
        };
        assert_eq!(&frame[..2], &[0, 0]);
        assert!(!r.transit_allowed(0, 0, 1, 1));
        assert!(queues[2].try_recv().is_err());
    }
}

#[cfg(test)]
#[tokio::test]
async fn full_hit_importer_forwards_after_finish_until_last_subscriber_cancels() {
    use crate::zakura::{bpv1::test_support::node_id, transport::framed_channel};
    let owner = node_id(80);
    let sender = node_id(90);
    let stripe = Stripe::encode(0, &vec![Some(vec![42; WIDTH]); K], r());
    let mut raw = vec![0, 0, 0];
    raw.extend_from_slice(&stripe.parity[0]);
    stripe.append_proof(0, &mut raw);
    let packet: Packet = raw.into();

    let (mut x, mut queues) = fixture(1);
    x.peers.truncate(2);
    x.mesh = Some(Mesh::new(x.id, sender, 2, 1));
    for peer in &mut x.peers {
        peer.link.load = Some(
            watch::channel(ConnLoad::with_path(
                Duration::from_millis(90),
                300_000_000,
                300_000_000,
            ))
            .1,
        );
        peer.grant[0].store(K as u8, Ordering::Relaxed);
    }
    x.offer(0, node_id(2).as_bytes());
    x.offer(1, node_id(1).as_bytes());
    x.mesh.as_mut().unwrap().refresh(&x.peers, owner);
    let a = x.mesh.as_ref().unwrap().groups[0].options[0].via;
    let b = 1 - a;
    let event = |p: &Peer, kind, body: &[u8]| Event {
        peer: p.link.id,
        gen: p.link.gen,
        kind,
        bytes: frame(x.id, kind, body).payload,
    };
    let finish = event(&x.peers[a], FINISH, &[]);

    x.request(&finish, a, &[]);
    assert_eq!(x.peers[a].grant[0].load(Ordering::Relaxed), 0);
    x.relay(owner, 0, packet.clone());
    assert!(queues[b].try_recv().is_err());
    let (out, mut input) = framed_channel(2);
    let mut link = x.peers[a].link.clone();
    link.data = out;
    let grant = x.peers[a].grant.clone();
    let id = x.id;
    let importer = x.peers[a].link.id;
    let subscriber = x.peers[b].link.id;
    drop(x);
    writer(
        link,
        id,
        queues.swap_remove(a),
        grant,
        None,
        Trace::default(),
    )
    .await;
    let wire = input.try_recv().unwrap();
    assert_eq!(wire.payload[34], 2);
    let (mut r, mut terminal) = fixture(1);
    r.peers.truncate(2);
    r.peers[0].link.id = sender;
    r.peers[1].link.id = subscriber;
    r.peers[1].grant[0].store(64, Ordering::Relaxed);
    let mut m = Mesh::new(id, importer, 2, 1);
    m.local[0].push(1);
    m.joined = 1;
    r.mesh = Some(m);
    let arrival = |bad: bool| {
        let mut bytes = wire.payload.clone();
        if bad {
            bytes[36] ^= 1;
        }
        Event {
            peer: sender,
            gen: 0,
            kind: SYMBOLS,
            bytes,
        }
    };
    recover::replay_full_hit(
        &mut r,
        owner,
        (stripe.source, stripe.tree[1]),
        vec![arrival(true), arrival(false), arrival(false)],
    );
    let Write::Forward(forwarded) = terminal[1].try_recv().unwrap() else {
        panic!()
    };
    assert_eq!(forwarded, packet);
    assert!(terminal[1].try_recv().is_err());
}

#[cfg(test)]
#[tokio::test]
async fn transit_pruning_preserves_live_targets_and_personal_demand() {
    use crate::zakura::transport::framed_channel;
    let (mut routes, mut queues) = fixture(3);
    let targets: Targets = vec![
        (1, 1, routes.peers[1].grant.clone()),
        (2, 2, routes.peers[2].grant.clone()),
    ]
    .into();
    for (j, p) in routes.peers.iter().take(3).enumerate() {
        for (s, grant) in p.grant.iter().enumerate() {
            grant.store(
                if matches!((j, s), (0, 1) | (2, 0)) {
                    64
                } else {
                    0
                },
                Ordering::Relaxed,
            );
        }
    }
    let (send, mut recv) = framed_channel(4);
    routes.peers[0].link.data = send;
    let importer = routes.peers[0].clone();
    let id = routes.id;
    for stripe in 0..3 {
        let mut packet = vec![0; record_size()];
        packet[0] = stripe;
        assert!(importer
            .packets
            .try_send(Write::Transit(packet.into(), 3, targets.clone()))
            .is_ok());
    }
    drop(importer.packets);
    drop(routes);
    writer(
        importer.link,
        id,
        queues.swap_remove(0),
        importer.grant,
        None,
        Trace::default(),
    )
    .await;
    let mut tags = vec![];
    while let Ok(frame) = recv.try_recv() {
        for packet in frame.payload[33..].chunks_exact(record_size()) {
            tags.push(u16::from_le_bytes([packet[0], packet[1]]));
        }
    }
    assert_eq!(tags, [2 << 9, 1]);
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn rotation_respects_slot_bindings_and_matches_one_proof_receipt() {
    use crate::zakura::bpv1::test_support::node_id;
    let (mut routes, mut queues) = fixture(1);
    routes.peers.truncate(3);
    let mut mesh = Mesh::new(routes.id, node_id(90), 3, 1);
    mesh.rotate = true;
    mesh.feedback = true;
    routes.mesh = Some(mesh);
    for j in 0..3 {
        routes.peers[j].link.load = Some(
            watch::channel(ConnLoad::with_path(
                Duration::from_millis(30),
                100_000_000,
                100_000_000,
            ))
            .1,
        );
        routes.peers[j].grant[0].store(64, Ordering::Relaxed);
        let mut offer = node_id(99).as_bytes().to_vec();
        for other in 0..3 {
            if other != j {
                offer.extend_from_slice(routes.peers[other].link.id.as_bytes());
            }
        }
        routes.offer(j, &offer);
    }
    routes.refresh();
    for index in 0..3 {
        let packet: Packet = vec![0, 0, index].into();
        assert_eq!(routes.delegate(node_id(80), 0, &packet), 7);
    }
    tokio::time::advance(Duration::from_millis(40)).await;
    for (j, queue) in queues.iter_mut().enumerate().take(3) {
        let Write::Transit(pkt, mask, _) = queue.try_recv().unwrap() else {
            panic!()
        };
        assert_eq!(mask, 6);
        assert!(queue.try_recv().is_err());
        routes.receipt(j, &[0, 0, 42]);
        let history = routes.peers[j].link.import_delay_us.clone();
        assert_eq!(history.load(Ordering::Relaxed), 0);
        routes.receipt(j, &pkt);
        let updated = history.load(Ordering::Relaxed);
        assert!(updated > 0);
        tokio::time::advance(Duration::from_millis(1)).await;
        routes.receipt(j, &pkt);
        assert_eq!(history.load(Ordering::Relaxed), updated);
    }
}

#[cfg(test)]
#[test]
fn narrow_grant_preserves_an_earlier_transit_assignment_until_cancel() {
    use crate::zakura::bpv1::test_support::node_id;
    let (mut routes, mut queues) = fixture(1);
    routes.peers.truncate(2);
    let mut mesh = Mesh::new(routes.id, node_id(90), 2, 1);
    mesh.local[0].push(1);
    mesh.joined = 1;
    routes.mesh = Some(mesh);
    routes.peers[1].grant[0].store(3, Ordering::Relaxed);
    routes.redistribute(0, 0, 1, &[0, 2, 17]);
    assert_eq!(queues[1].try_recv().unwrap().location(), (0, 17));
    routes.peers[1].grant[0].store(0, Ordering::Relaxed);
    routes.redistribute(0, 0, 1, &[0, 2, 18]);
    assert!(queues[1].try_recv().is_err());
}

//! A relay advertises only the block hash. A peer that lacks the announcement
//! requests the original authenticated sections once on that connection.
use super::*;
use zakura_node_services::block_memory::OwnedBlock;

// Offers carry only a hash. Limit each identity to the number of candidates
// a node can work on, and retain four alternative suppliers per hash.
#[derive(Default)]
pub(super) struct Offers {
    pending: Map<block::Hash, PendingOffers>,
    history: VecDeque<Setup>,
}

struct Setup {
    at: Instant,
    id: block::Hash,
    source: (NodeId, u64),
    retry: bool,
}

#[derive(Default)]
struct PendingOffers {
    generation: u64,
    offers: Vec<Event>,
}

impl Offers {
    // A FETCH timeout advances the supplier list. Keep the retry decision
    // for this connection generation until the setup deadline.
    pub(super) fn failed(&mut self, id: block::Hash, inbox: &Inbox) {
        let at = Instant::now();
        if let Some(source) = inbox.owner {
            self.history.push_back(Setup {
                at,
                id,
                source,
                retry: false,
            });
        }
        if inbox.phase == Some(BlockPhase::Collecting) {
            for &source in &inbox.alternatives {
                self.history.push_back(Setup {
                    at,
                    id,
                    source,
                    retry: true,
                });
            }
        }
        while self.history.len() > PENDING {
            self.history.pop_front();
        }
    }

    pub(super) fn admit(&self, id: block::Hash, source: (NodeId, u64)) -> Option<bool> {
        if self.history.is_empty() {
            return Some(false);
        }
        let now = Instant::now();
        let mut reserved = false;
        for entry in self
            .history
            .iter()
            .rev()
            .take_while(|s| now.duration_since(s.at) < TTL)
        {
            if entry.id != id {
                continue;
            }
            if entry.source == source {
                return entry.retry.then_some(true);
            }
            reserved |= entry.retry;
        }
        // The previous receiver released its body claim. Only a saved connection
        // can resume it. A fresh announcement must leave its offers intact.
        (!reserved).then_some(false)
    }

    pub(super) fn take(&mut self, id: block::Hash) -> Vec<Event> {
        // Transfer retry rights once. A completed job must not reopen without
        // a body claim. Keep rejections while another supplier tries setup.
        self.history.retain(|s| s.id != id || !s.retry);
        self.pending
            .remove(&id)
            .map(|pending| pending.offers)
            .unwrap_or_default()
    }

    fn record(&mut self, id: block::Hash, generation: u64, event: Event) -> bool {
        if self.pending.len() >= PENDING && !self.pending.contains_key(&id) {
            return false;
        }
        if self
            .pending
            .values()
            .filter(|pending| pending.offers.iter().any(|e| e.peer == event.peer))
            .count()
            >= MAX_ACTIVE
        {
            return false;
        }
        let pending = self.pending.entry(id).or_insert_with(|| PendingOffers {
            generation,
            ..Default::default()
        });
        let offers = &mut pending.offers;
        if offers.len() >= MAX_ACTIVE || offers.iter().any(|e| e.peer == event.peer) {
            return false;
        }
        offers.push(event);
        offers.len() == 1
    }

    fn next(&mut self, id: block::Hash, generation: u64, index: usize) -> Option<(NodeId, u64)> {
        let pending = self.pending.get(&id)?;
        if pending.generation != generation {
            return None;
        }
        if let Some(event) = pending.offers.get(index) {
            return Some((event.peer, event.gen));
        }
        self.pending.remove(&id);
        None
    }
}

pub(super) fn record_offer(node: &Arc<SharedNode>, id: block::Hash, event: Event) {
    let generation = node.parity.work.fetch_add(1, Ordering::Relaxed);
    if !lock(&node.parity.requested).record(id, generation, event) {
        return;
    }
    let node = node.clone();
    drop(task::spawn_named("parity-fetch", async move {
        let mut index = 0;
        loop {
            let Some((peer, gen)) = lock(&node.parity.requested).next(id, generation, index) else {
                return;
            };
            index += 1;
            let Some(link) = node
                .lock_sessions()
                .get(&peer)
                .and_then(|s| s.parity.clone())
                .filter(|l| l.gen == gen)
            else {
                continue;
            };
            if link.ctrl.try_send(frame(id, FETCH, &[])).is_err() {
                continue;
            }
            zakura_rt::select! {
                _=node.shutdown.cancelled()=>return,
                _=link.cancel.cancelled()=>(),
                _=time::sleep(Duration::from_millis(500))=>(),
            }
        }
    }));
}

#[derive(Clone, Default)]
pub(super) struct Relay {
    sections: Option<Arc<Sections>>,
    fetches: Vec<NodeId>,
    suppliers: Vec<NodeId>,
    pending: Vec<(Link, Vec<u8>, transmit::Repair)>,
    running: Option<watch::Sender<()>>,
    body: Option<Arc<Body>>,
}

struct Sections {
    announce: Event,
    meta: Event,
    roots: Vec<u8>,
    stop: CancellationToken,
}

struct Body {
    layout: Arc<Layout>,
    block: OwnedBlock,
    // All requesting peers share the same encoding. The verification path
    // never waits for a repair and never encodes an unsolicited stripe.
    rows: Vec<std::sync::OnceLock<Option<Stripe>>>,
    bytes: Vec<std::sync::OnceLock<Option<Vec<u8>>>>,
    _lease: Arc<PoolLease>,
}

impl Body {
    fn encode(&self, s: usize) -> Option<Stripe> {
        let mut source = Vec::with_capacity(K);
        for i in 0..K {
            let mut symbol = vec![0; WIDTH];
            if let Some(range) = self.layout.symbols.get(s + i * self.layout.stripes) {
                for e in &self.layout.extents[range.clone()] {
                    let bytes = self.bytes[e.tx]
                        .get_or_init(|| {
                            self.block
                                .transaction_at(e.tx + 1)?
                                .zcash_serialize_to_vec()
                                .ok()
                        })
                        .as_ref()?;
                    symbol[e.offset..e.offset + e.len]
                        .copy_from_slice(bytes.get(e.start..e.start + e.len)?);
                }
            }
            source.push(Some(symbol));
        }
        Some(Stripe::encode(s, &source, r()))
    }
}

impl Relay {
    pub(super) fn install(
        &mut self,
        announce: Event,
        meta: Event,
        roots: &[Digest],
        stop: CancellationToken,
    ) {
        self.sections = Some(Arc::new(Sections {
            announce,
            meta,
            roots: roots.concat(),
            stop,
        }));
    }

    pub(super) fn offered(&self, peer: NodeId) -> bool {
        self.suppliers.contains(&peer)
    }

    pub(super) fn supplier(&self, index: usize) -> Option<NodeId> {
        self.suppliers.get(index).copied()
    }

    pub(super) fn request(&mut self, id: block::Hash, link: &Link, event: &Event) -> bool {
        if event.kind == OFFER {
            if !self.suppliers.contains(&link.id) {
                self.suppliers.push(link.id);
            }
            return false;
        }
        let Some(sections) = self.sections.clone() else {
            return false;
        };
        if self.fetches.contains(&link.id) {
            return false;
        }
        self.fetches.push(link.id);
        let link = link.clone();
        drop(task::spawn_named("parity-sections", async move {
            let send = async {
                link.data
                    .send(frame(id, ANNOUNCE, sections.announce.body()))
                    .await
                    .ok()?;
                link.data
                    .send(frame(id, ROOTS, &sections.roots))
                    .await
                    .ok()?;
                link.metadata
                    .send(frame(id, META, sections.meta.body()))
                    .await
                    .ok()
            };
            zakura_rt::select! {
                _=link.cancel.cancelled()=>(),
                _=sections.stop.cancelled()=>(),
                _=send=>(),
            }
        }));
        true
    }

    pub(super) fn ready(
        &mut self,
        id: block::Hash,
        block: OwnedBlock,
        layout: Arc<Layout>,
        lease: Arc<PoolLease>,
    ) {
        self.body = Some(Arc::new(Body {
            block,
            rows: (0..layout.stripes).map(|_| Default::default()).collect(),
            bytes: (0..layout.hints.len())
                .map(|_| Default::default())
                .collect(),
            layout,
            _lease: lease,
        }));
        self.flush(id);
    }

    pub(super) fn repair(
        &mut self,
        id: block::Hash,
        link: &Link,
        masks: &[u8],
        request: transmit::Repair,
    ) {
        self.pending.push((link.clone(), masks.to_vec(), request));
        self.flush(id);
    }

    // Every live writer holds one receiver. A dropped writer releases it even
    // on cancellation, disconnect or an encoding error.
    pub(super) async fn drain_event(
        &self,
        rx: &mut Incoming,
        start: Instant,
        bytes: u64,
    ) -> Option<Event> {
        let grace = Duration::from_secs(2);
        if start.elapsed() < grace {
            if let Ok(event) = time::timeout(grace.saturating_sub(start.elapsed()), rx.recv()).await
            {
                return event;
            }
        }
        let running = self.running.as_ref()?;
        // Allow a full repair at 16 MiB/s after the ordinary two-second grace.
        let limit = grace + Duration::from_secs(bytes.div_ceil(16 << 20));
        if start.elapsed() >= limit {
            return None;
        }
        zakura_rt::select! {
            biased;
            _=running.closed()=>None,
            _=time::sleep_until(start+limit)=>None,
            event=rx.recv()=>event,
        }
    }

    fn flush(&mut self, id: block::Hash) {
        let Some(body) = &self.body else { return };
        let Some(sections) = &self.sections else {
            return;
        };
        for (link, masks, mut request) in self.pending.drain(..) {
            let running = self
                .running
                .get_or_insert_with(|| watch::channel(()).0)
                .subscribe();
            let body = body.clone();
            let sections = sections.clone();
            drop(task::spawn_named("parity-repair", async move {
                let _running = running;
                let send = async {
                    for (s, mask) in masks.as_chunks::<8>().0.iter().enumerate() {
                        let mask = u64::from_le_bytes(*mask);
                        if mask == 0 || request.cancelled(s) {
                            continue;
                        }
                        let job = body.clone();
                        task::spawn_blocking(move || {
                            job.rows[s].get_or_init(|| job.encode(s));
                        })
                        .await
                        .ok()?;
                        let stripe = body.rows[s].get()?.as_ref()?;
                        if stripe.tree[1] != sections.roots[s * 32..s * 32 + 32] {
                            return None;
                        }
                        for i in 0..K {
                            if mask & (1 << i) != 0 {
                                let mut packet = frame_with_capacity(id, SYMBOLS, record_size());
                                packet.payload.extend_from_slice(&(s as u16).to_le_bytes());
                                packet.payload.push(i as u8 | NO_FORWARD);
                                packet.payload.extend_from_slice(&stripe.parity[i]);
                                stripe.append_proof(i, &mut packet.payload);
                                zakura_rt::select! {
                                    biased;
                                    _=request.wait_cancelled(s)=>break,
                                    result=link.data.send(packet)=>result.ok()?,
                                }
                            }
                        }
                    }
                    Some(())
                };
                zakura_rt::select! {
                    _=link.cancel.cancelled()=>(),
                    _=sections.stop.cancelled()=>(),
                    _=send=>(),
                }
            }));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::zakura::bpv1::{
        blocks::VerifierVerdict,
        profile::Profile,
        test_support::{
            connect, node_id, ports, regtest_nu7, solved_block, start, wait_until, GatedVerifier,
            ScriptedVerifier,
        },
    };
    use zakura_node_services::body_claims::SharedBodyClaims;

    #[tokio::test]
    async fn repairs_respect_only_cancellations_after_the_request() {
        use crate::zakura::{bpv1::test_support::pair, transport::framed_channel};
        let stop = CancellationToken::new();
        let (miner, _receiver) = pair(
            Profile::W2,
            ports(
                1,
                ScriptedVerifier::new(VerifierVerdict::Valid),
                SharedBodyClaims::new(),
            ),
            Bpv1Ports::default(),
            &stop,
        );
        let block = solved_block(&miner, Height(1), 11);
        let id = block.hash();
        let len = block.transactions[1].zcash_serialized_size();
        let layout = Arc::new(Layout::new(K, r(), vec![(len, [0; 6])], len).unwrap());
        let root = lock(&miner.node.parity.prepared).bodies[0].stripes[0].tree[1];
        let owned = miner.node.body_store.admit_assembled(block).unwrap();
        let lease = Arc::new(miner.node.memory.lease(1).unwrap());
        let event = |kind, body: &[u8]| Event {
            peer: node_id(3),
            gen: 1,
            kind,
            bytes: frame(id, kind, body).payload,
        };
        let supplier = || {
            let (tx, rx) = framed_channel(1);
            let link = Link::new(
                node_id(3),
                1,
                tx.clone(),
                tx.clone(),
                tx,
                None,
                stop.clone(),
            );
            let mut routes = Routes::new(&miner.node, id, vec![link], 1, None);
            routes.relay.install(
                event(ANNOUNCE, &[]),
                event(META, &[]),
                &[root],
                stop.clone(),
            );
            // The peer first thought its pool matches were sufficient.
            routes.request(&event(CANCEL_MAP, &[1]), 0, &[]);
            routes.request(&event(REPAIR, &u64::MAX.to_le_bytes()), 0, &[]);
            (routes, rx)
        };
        let (mut a, mut first) = supplier();
        let (mut b, mut second) = supplier();
        a.relay
            .ready(id, owned.clone(), layout.clone(), lease.clone());
        let symbol = time::timeout(Duration::from_secs(3), first.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(symbol.payload[32], SYMBOLS);
        // The first supplier has one data slot. FINISH must wake a blocked send.
        a.request(&event(FINISH, &[]), 0, &[]);
        time::timeout(
            Duration::from_secs(1),
            a.relay.running.as_ref().unwrap().closed(),
        )
        .await
        .unwrap();

        // The other supplier learns of the cancellation before its body arrives.
        b.request(&event(CANCEL_MAP, &[1]), 0, &[]);
        b.relay.ready(id, owned, layout, lease);
        time::timeout(
            Duration::from_secs(1),
            b.relay.running.as_ref().unwrap().closed(),
        )
        .await
        .unwrap();
        assert!(second.try_recv().is_err());
        assert!(b.relay.body.as_ref().unwrap().rows[0].get().is_none());
        stop.cancel();
    }

    #[tokio::test]
    async fn only_running_repairs_extend_the_drain_within_the_size_limit() {
        let (tx, control) = mpsc::channel(1);
        let (_data, symbols) = mpsc::channel(1);
        let mut rx = Incoming {
            control,
            symbols,
            metadata: oneshot::channel().1,
            roots: oneshot::channel().1,
            batch: Vec::new(),
            batch_limit: 1,
            batches: 0,
            frames: 0,
        };
        let (running, writer) = watch::channel(());
        let relay = Relay {
            running: Some(running),
            ..Default::default()
        };
        let elapsed = Instant::now() - Duration::from_secs(4);
        let bytes = 256 << 20;
        tx.try_send(Event {
            peer: node_id(1),
            gen: 1,
            kind: FINISH,
            bytes: vec![0; 33],
        })
        .ok()
        .unwrap();
        assert!(relay.drain_event(&mut rx, elapsed, 2 << 20).await.is_none());
        assert_eq!(
            relay
                .drain_event(&mut rx, elapsed, bytes)
                .await
                .unwrap()
                .kind,
            FINISH
        );
        drop(writer);
        assert!(relay.drain_event(&mut rx, elapsed, bytes).await.is_none());
    }

    #[test]
    fn one_peer_cannot_exhaust_offer_slots() {
        let mut offers = Offers::default();
        let offer = |peer| Event {
            peer: node_id(peer),
            gen: 1,
            kind: OFFER,
            bytes: vec![0; 33],
        };
        for i in 0..MAX_ACTIVE {
            assert!(offers.record(block::Hash([i as u8; 32]), 1, offer(1)));
        }
        let fresh = block::Hash([99; 32]);
        assert!(!offers.record(fresh, 1, offer(1)));
        assert!(offers.record(fresh, 2, offer(2)));
    }

    #[tokio::test]
    async fn silent_supplier_does_not_hide_another_offer() {
        use crate::zakura::transport::framed_channel;
        let shutdown = CancellationToken::new();
        let setup = |n| {
            start(
                Profile::W2,
                regtest_nu7(),
                node_id(n),
                Bpv1Ports::default(),
                &shutdown,
            )
        };
        let (first, _) = setup(1);
        let (second, _) = setup(2);
        let (last, handle) = setup(3);
        connect(&first, node_id(1), &last, node_id(3), &shutdown);
        connect(&second, node_id(2), &last, node_id(3), &shutdown);
        let id = block::Hash([31; 32]);
        let offer = |n| {
            let (sender, receiver) = framed_channel(8);
            let peer = node_id(n);
            let (generation, original) = {
                let mut sessions = handle.node.lock_sessions();
                let link = sessions.get_mut(&peer).unwrap().parity.as_mut().unwrap();
                let original = std::mem::replace(&mut link.ctrl, sender);
                (link.gen, original)
            };
            assert!(receive(&handle.node, peer, generation, frame(id, OFFER, &[])).is_none());
            (receiver, original)
        };
        let (a, _first_stream) = offer(1);
        let (mut b, _second_stream) = offer(2);
        let fetch = |mut rx: FramedRecv| async move {
            while let Some(frame) = rx.recv().await {
                if frame.payload[32] == FETCH {
                    return;
                }
            }
            panic!("missing fetch");
        };
        assert!(b.try_recv().is_err());
        time::timeout(Duration::from_secs(2), async {
            fetch(a).await;
            fetch(b).await;
        })
        .await
        .unwrap();
        let offers = lock(&handle.node.parity.requested).take(id);
        assert_eq!(offers[0].peer, node_id(1));
        assert_eq!(offers[1].peer, node_id(2));
        shutdown.cancel();
    }

    #[tokio::test]
    async fn relay_delivers_without_a_connection_to_the_miner_before_local_verification() {
        let shutdown = CancellationToken::new();
        let gate = GatedVerifier::new(VerifierVerdict::Valid);
        let verifier = ScriptedVerifier::new(VerifierVerdict::Valid);
        let (miner, proposer) = start(
            Profile::W2,
            regtest_nu7(),
            node_id(1),
            Bpv1Ports::default(),
            &shutdown,
        );
        let (middle, _) = start(
            Profile::W2,
            regtest_nu7(),
            node_id(2),
            ports(1, gate.clone(), SharedBodyClaims::new()),
            &shutdown,
        );
        let (last, _) = start(
            Profile::W2,
            regtest_nu7(),
            node_id(3),
            ports(1, verifier.clone(), SharedBodyClaims::new()),
            &shutdown,
        );
        let miner_link = shutdown.child_token();
        connect(&miner, node_id(1), &middle, node_id(2), &miner_link);
        connect(&middle, node_id(2), &last, node_id(3), &shutdown);
        let block = solved_block(&proposer, Height(1), 7);
        assert!(proposer.publish_solved_block(&block, 1));
        wait_until("middle submitted", || gate.seen() == [block.hash()]).await;
        // The miner marks the only seed NO_FORWARD. Only the middle node
        // can answer the last node's subsequent repair request.
        miner_link.cancel();
        wait_until("last submitted", || verifier.seen() == [block.hash()]).await;
        gate.open();
        shutdown.cancel();
    }
}

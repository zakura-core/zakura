//! Exchange positions only for layouts with one complete transaction per symbol.
//! The receiver treats replies as tentative until the stripe root matches.
use super::*;
use zakura_rt::sync::atomic::AtomicU8;

const MAX_NEIGHBORS: usize = 8;
pub(super) const SIZE: usize = 3 + WIDTH;

struct Neighbor {
    id: NodeId,
    offer: Option<Vec<u64>>,
    requested: Vec<u64>,
    served: bool,
}

pub(super) struct Exchange {
    id: block::Hash,
    neighbors: Vec<Neighbor>,
    // Preserve original mempool hits independently of stripe consumption.
    hits: Option<Arc<Vec<Option<UnminedTx>>>>,
    unassigned: Vec<u64>,
    budget: usize,
    stop: CancellationToken,
}

impl Drop for Exchange {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

fn encode(words: &[u64]) -> Vec<u8> {
    words.iter().flat_map(|word| word.to_le_bytes()).collect()
}

fn decode(body: &[u8], stripes: usize) -> Option<Vec<u64>> {
    if body.len() != stripes * 8 {
        return None;
    }
    Some(
        body.chunks_exact(8)
            .map(|w| u64::from_le_bytes(w.try_into().expect("eight-byte chunk")))
            .collect(),
    )
}

fn count(words: &[u64]) -> usize {
    words
        .iter()
        .map(|word| usize::try_from(word.count_ones()).expect("a word contains at most 64 bits"))
        .sum()
}

impl Exchange {
    pub(super) fn new(id: block::Hash, nearby: Vec<NodeId>, stripes: usize) -> Option<Self> {
        if nearby.is_empty() {
            return None;
        }
        Some(Self {
            id,
            neighbors: nearby
                .into_iter()
                .take(MAX_NEIGHBORS)
                .map(|id| Neighbor {
                    id,
                    offer: None,
                    requested: vec![0; stripes],
                    served: false,
                })
                .collect(),
            hits: None,
            unassigned: vec![0; stripes],
            // Limit aggregate replies across all neighbors to one block.
            budget: stripes * K,
            stop: CancellationToken::new(),
        })
    }

    pub(super) fn start(
        &mut self,
        routes: &mut Routes,
        local: Arc<Vec<Option<UnminedTx>>>,
        missing: &[u64],
        remaining: &[usize],
    ) {
        let mut available = vec![0u64; missing.len()];
        for (j, tx) in local.iter().enumerate() {
            if tx.is_some() {
                available[j % missing.len()] |= 1 << (j / missing.len());
            }
        }
        if available.iter().any(|w| *w != 0) {
            let body = encode(&available);
            for n in &self.neighbors {
                routes.send_peer(n.id, TX_HAVE, &body, false);
            }
        }
        self.hits = Some(local);
        self.unassigned.copy_from_slice(missing);
        self.assign(routes, remaining);
    }

    fn assign(&mut self, routes: &mut Routes, remaining: &[usize]) {
        // Divide the first requests across two suppliers. Never delay parity
        // for an offer. Later suppliers cover positions the first pair lack.
        if self.hits.is_none() {
            return;
        }
        let offers = self
            .neighbors
            .iter()
            .filter_map(|n| n.offer.as_ref())
            .collect::<Vec<_>>();
        if offers.is_empty() {
            return;
        }
        if offers.len() == 1
            && self.neighbors.len() > 1
            && !offers[0].is_empty()
            && self
                .unassigned
                .iter()
                .zip(offers[0])
                .any(|(missing, have)| missing & !have != 0)
        {
            return;
        }
        let mut pending: Vec<_> = self
            .neighbors
            .iter_mut()
            .filter(|n| n.offer.as_ref().is_some_and(|o| !o.is_empty()))
            .collect();
        if pending.is_empty() {
            return;
        }
        for (s, word) in self.unassigned.iter_mut().enumerate() {
            if remaining[s] == 0 || *word == 0 {
                continue;
            }
            // Rotate priority by stripe to spread the large uploads.
            for k in 0..pending.len() {
                let index = (s + k) % pending.len();
                let neighbor = &mut pending[index];
                let offered = neighbor.offer.as_ref().expect("pending offer")[s];
                let want = offered & *word;
                neighbor.requested[s] = want;
                *word &= !want;
            }
        }
        for n in pending {
            // An empty vector marks a consumed offer. Accept one per peer.
            n.offer = Some(Vec::new());
            let wanted = count(&n.requested);
            if wanted == 0 {
                continue;
            }
            if routes.send_peer(n.id, TX_WANT, &encode(&n.requested), false) {
                routes.trace.record(31, Some(n.id), 0, 0, wanted as u64);
            } else {
                for (word, bits) in self.unassigned.iter_mut().zip(&n.requested) {
                    *word |= *bits;
                }
                n.requested.fill(0);
            }
        }
    }

    pub(super) fn control(&mut self, routes: &mut Routes, event: &Event, remaining: &[usize]) {
        let Some(n) = self.neighbors.iter_mut().find(|n| n.id == event.peer) else {
            return;
        };
        let stripes = self.unassigned.len();
        if event.kind == TX_HAVE {
            if n.offer.is_some() {
                return;
            }
            let Some(offer) = decode(event.body(), stripes) else {
                return;
            };
            routes
                .trace
                .record(30, Some(n.id), 0, 0, count(&offer) as u64);
            n.offer = Some(offer);
            self.assign(routes, remaining);
            return;
        }
        let Some(hits) = &self.hits else { return };
        if n.served {
            return;
        }
        n.served = true;
        let Some(mut request) = decode(event.body(), stripes) else {
            return;
        };
        let Some((link, grant)) = routes.local_destination(n.id) else {
            return;
        };
        for (s, bits) in request.iter_mut().enumerate() {
            let mut found = 0;
            while *bits != 0 && self.budget > 0 {
                let i = bits.trailing_zeros();
                *bits &= *bits - 1;
                let slot = usize::try_from(i).expect("bit index fits usize");
                if hits.get(s + slot * stripes).is_some_and(Option::is_some) {
                    self.budget -= 1;
                    found |= 1u64 << i;
                }
            }
            *bits = found;
        }
        if request.iter().all(|w| *w == 0) {
            return;
        }
        routes
            .trace
            .record(35, Some(n.id), 0, 0, count(&request) as u64);
        let id = self.id;
        let trace = routes.trace.clone();
        let stop = self.stop.clone();
        let hits = hits.clone();
        drop(task::spawn_named("parity-local-tx", async move {
            zakura_rt::select! {
                _=stop.cancelled()=>(),
                _=link.cancel.cancelled()=>(),
                _=time::timeout(TTL,send_requested(id,&link,&grant,hits,request,trace))=>(),
            }
        }));
    }

    pub(super) fn take(&mut self, peer: NodeId, s: usize, i: usize) -> bool {
        if i >= K {
            return false;
        }
        let Some(bits) = self
            .neighbors
            .iter_mut()
            .find(|n| n.id == peer)
            .and_then(|n| n.requested.get_mut(s))
        else {
            return false;
        };
        let bit = 1 << i;
        let expected = *bits & bit != 0;
        *bits &= !bit;
        expected
    }

    pub(super) fn end_requests(&mut self) {
        self.unassigned.fill(0);
        for n in &mut self.neighbors {
            n.requested.fill(0);
        }
    }
}

async fn send_requested(
    id: block::Hash,
    link: &Link,
    grant: &[AtomicU8],
    hits: Arc<Vec<Option<UnminedTx>>>,
    request: Vec<u64>,
    trace: Trace,
) {
    let stripes = request.len();
    let mut first = true;
    let mut slots = request
        .into_iter()
        .enumerate()
        .flat_map(|(s, bits)| (0..K).filter_map(move |i| ((bits >> i) & 1 == 1).then_some((s, i))));
    loop {
        // Keep serialization off Tokio. A slow link retains at most one
        // chunk of eight frames outside the transport queue.
        let chunk: Vec<_> = slots
            .by_ref()
            .filter(|(s, _)| grant[*s].load(Ordering::Relaxed) != 0)
            .take(BATCH * 8)
            .collect();
        if chunk.is_empty() {
            break;
        }
        let (tx, rx) = oneshot::channel();
        let local = hits.clone();
        // Sample only the first chunk per request. The sender already records
        // the first frame accepted by the transport queue.
        let sample = (first && trace.0.is_some()).then(|| (trace.clone(), link.id, Instant::now()));
        first = false;
        rayon::spawn(move || {
            if tx.is_closed() {
                return;
            }
            let started = sample.map(|(trace, peer, queued)| {
                trace.record(36, Some(peer), 0, 0, queued.elapsed().as_micros() as u64);
                (trace, peer, Instant::now())
            });
            let mut frames = Vec::new();
            for batch in chunk.chunks(BATCH) {
                let mut f = frame_with_capacity(id, TX_DATA, batch.len() * SIZE);
                for &(s, i) in batch {
                    let Some(Some(entry)) = local.get(s + i * stripes) else {
                        continue;
                    };
                    let start = f.payload.len();
                    f.payload.extend_from_slice(
                        &u16::try_from(s).expect("at most 512 stripes").to_le_bytes(),
                    );
                    f.payload.push(u8::try_from(i).expect("64 source slots"));
                    if entry.transaction().zcash_serialize(&mut f.payload).is_err()
                        || f.payload.len() != start + 3 + entry.size()
                        || entry.size() > WIDTH
                    {
                        f.payload.truncate(start);
                        continue;
                    }
                    f.payload.resize(start + SIZE, 0);
                }
                if f.payload.len() > 33 {
                    frames.push(f);
                }
            }
            if let Some((trace, peer, start)) = started {
                trace.record(37, Some(peer), 0, 0, start.elapsed().as_micros() as u64);
            }
            let _ = tx.send(frames);
        });
        let Ok(frames) = rx.await else { return };
        for f in frames {
            let sent = (f.payload.len() - 33) / SIZE;
            if link.data.send(f).await.is_err() {
                return;
            }
            trace.record(32, Some(link.id), 0, 0, sent as u64);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::zakura::{
        bpv1::{fuzz::chain::v6_tx, test_support::node_id},
        transport::framed_channel,
    };

    fn offer(peer: u8, words: &[u64]) -> Event {
        Event {
            peer: node_id(peer),
            gen: 0,
            kind: TX_HAVE,
            bytes: frame(block::Hash([0; 32]), TX_HAVE, &encode(words)).payload,
        }
    }

    #[tokio::test]
    async fn buffered_offers_split_only_missing_positions() {
        let (mut routes, mut a, mut b) = transmit::control_fixture(2);
        let mut x = Exchange::new(block::Hash([0; 32]), vec![node_id(1), node_id(2)], 2).unwrap();
        x.control(&mut routes, &offer(1, &[3]), &[]);
        x.control(&mut routes, &offer(1, &[3, 1]), &[]);
        x.control(&mut routes, &offer(2, &[6, 7]), &[]);
        x.start(&mut routes, Arc::new(vec![None; 6]), &[7, 3], &[3, 2]);
        let aa = a.try_recv().unwrap();
        let bb = b.try_recv().unwrap();
        assert_eq!(aa.payload[32], TX_WANT);
        assert_eq!(bb.payload[32], TX_WANT);
        assert_eq!(decode(&aa.payload[33..], 2).unwrap(), vec![3, 0]);
        assert_eq!(decode(&bb.payload[33..], 2).unwrap(), vec![4, 3]);
        x.control(&mut routes, &offer(1, &[7, 7]), &[3, 2]);
        assert!(a.try_recv().is_err());
        assert!(!x.take(node_id(2), 0, 0));
        assert!(!x.take(node_id(1), 2, 0));
        assert!(!x.take(node_id(1), 0, 64));
        assert!(x.take(node_id(1), 0, 0));
        assert!(!x.take(node_id(1), 0, 0));
        x.end_requests();
        assert!(!x.take(node_id(2), 1, 0));
    }

    #[tokio::test]
    async fn complete_supplier_needs_no_second_offer() {
        let (mut routes, mut a, _b) = transmit::control_fixture(1);
        let mut x = Exchange::new(block::Hash([0; 32]), vec![node_id(1), node_id(2)], 1).unwrap();
        x.start(&mut routes, Arc::new(vec![None; 2]), &[3], &[2]);
        x.control(&mut routes, &offer(1, &[3]), &[2]);
        assert_eq!(a.try_recv().unwrap().payload[32], TX_WANT);
        assert!(x.take(node_id(1), 0, 1));
    }

    #[tokio::test]
    async fn reply_serializes_only_live_grants_and_zero_pads() {
        let (tx, mut rx) = framed_channel(1);
        let link = Link::new(
            node_id(1),
            0,
            tx.clone(),
            tx.clone(),
            tx,
            None,
            CancellationToken::new(),
        );
        let tx: UnminedTx = v6_tx(Height(20), 1, 1000, &[0x51; 7900]).into();
        let bytes = tx.transaction().zcash_serialize_to_vec().unwrap();
        let hits = Arc::new(vec![Some(tx.clone()), Some(tx)]);
        let grant = [AtomicU8::new(0), AtomicU8::new(64)];
        let id = block::Hash([7; 32]);
        send_requested(id, &link, &grant, hits, vec![1, 1], Trace::default()).await;
        let f = rx.try_recv().unwrap();
        assert_eq!(&f.payload[..32], &id.0);
        assert_eq!(&f.payload[32..36], &[TX_DATA, 1, 0, 0]);
        assert_eq!(&f.payload[36..36 + bytes.len()], &bytes);
        assert_eq!(f.payload.len(), 33 + SIZE);
        assert!(f.payload[36 + bytes.len()..].iter().all(|b| *b == 0));
    }
}

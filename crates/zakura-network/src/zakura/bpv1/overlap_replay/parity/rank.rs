//! Rank ready subscriptions independently at each seed owner. A wave
//! determines enqueue priority. Later recipients retain their grants.
use super::net::{Packet, BATCH};
use crate::zakura::bpv1::paths::{PathEstimate, PeerPaths};
use std::{
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::mpsc;
use zakura_quic::{Conn, NodeId};

const UNKNOWN: u8 = u8::MAX;
pub(super) const FIRST: usize = 32;

/// The writer validates the grant and remains responsible for its cap.
/// The scheduler uses this snapshot to exclude completed stripes.
#[derive(Clone)]
pub(super) struct Interest(Arc<[AtomicU8]>);
impl Interest {
    pub(super) fn set(&self, s: usize, end: u8) {
        self.0[s].store(end, Ordering::Relaxed);
    }
}

pub(super) struct Destination {
    conn: Conn,
    queue: mpsc::Sender<Packet>,
    interest: Interest,
}
impl Destination {
    pub(super) fn new(conn: Conn, queue: mpsc::Sender<Packet>, len: usize) -> (Self, Interest) {
        let interest = Interest((0..len).map(|_| AtomicU8::new(UNKNOWN)).collect());
        (
            Self {
                conn,
                queue,
                interest: interest.clone(),
            },
            interest,
        )
    }
}

fn finish(paths: &PeerPaths, id: &NodeId, bytes: u64) -> Duration {
    paths.ranked_seed_time(id, 0, bytes)
}

#[derive(Default)]
pub(super) struct Scheduler {
    paths: PeerPaths,
    ahead: Vec<u64>,
    order: Vec<(bool, Duration, usize)>,
    count: usize,
}

impl Scheduler {
    fn refresh(&mut self, peers: &[Destination], size: u64) {
        self.ahead.clear();
        self.paths.observe_batch(peers.iter().map(|p| {
            let l = p.conn.load();
            let pending = u64::try_from(p.queue.max_capacity() - p.queue.capacity()).unwrap();
            self.ahead.push(
                l.queued_send_bytes
                    .saturating_add(l.bytes_in_flight)
                    .saturating_add(size.saturating_mul(pending)),
            );
            (
                p.conn.remote_id(),
                PathEstimate {
                    min_rtt: l.min_rtt,
                    rate_in: l.rate_in,
                    rate_out: l.rate_out,
                    loss_ppm: l
                        .path_lost_packets
                        .saturating_mul(1_000_000)
                        .checked_div(l.path_sent_packets)
                        .map(|v| u32::try_from(v.min(1_000_000)).unwrap()),
                },
            )
        }));
    }

    pub(super) async fn enqueue(
        &mut self,
        peers: &[Destination],
        packet: &Packet,
        s: usize,
        i: usize,
        wave: usize,
    ) {
        let size = u64::try_from(packet.len() + 1).unwrap();
        if self.count % BATCH == 0 {
            self.refresh(peers, size);
        }
        self.count += 1;
        self.order.clear();
        for (j, p) in peers.iter().enumerate() {
            let end = p.interest.0[s].load(Ordering::Relaxed);
            if i >= usize::from(end) {
                continue;
            }
            let eta = self
                .paths
                .ranked_seed_time(&p.conn.remote_id(), self.ahead[j], size);
            self.order.push((end == UNKNOWN, eta, j));
        }
        self.order.sort_unstable();
        for (pos, &(_, _, j)) in self.order.iter().enumerate() {
            if pos > 0 && pos % wave == 0 {
                tokio::task::yield_now().await;
            }
            let p = &peers[j];
            if i >= usize::from(p.interest.0[s].load(Ordering::Relaxed)) {
                continue;
            }
            // Each queue fits every unique seed in this candidate.
            p.queue
                .try_send(packet.clone())
                .expect("one enqueue per unique proposer seed");
            self.ahead[j] = self.ahead[j].saturating_add(size);
        }
    }
}

#[test]
fn ranks_78_recipients_and_reprices_congested_near_peer() {
    use crate::zakura::bpv1::test_support::node_id;
    let mut paths = PeerPaths::new();
    paths.observe_batch((1..=78u8).map(|j| {
        (
            node_id(j),
            PathEstimate {
                min_rtt: Some(Duration::from_millis(u64::from(j) * 2)),
                rate_out: Some(100_000_000),
                ..Default::default()
            },
        )
    }));
    let mut ranks: Vec<_> = (1..=78u8)
        .rev()
        .map(|j| (finish(&paths, &node_id(j), 8192), j))
        .collect();
    ranks.sort_unstable();
    assert_eq!(ranks[FIRST - 1].1, 32);
    ranks[0].0 = finish(&paths, &node_id(1), 8_008_192);
    ranks.sort_unstable();
    assert_eq!(ranks[FIRST - 1].1, 33);
    assert_eq!(ranks.len(), 78);
    paths.observe(
        node_id(1),
        PathEstimate {
            min_rtt: Some(Duration::from_millis(2)),
            rate_out: Some(500_000_000),
            ..Default::default()
        },
    );
    assert!(finish(&paths, &node_id(1), 8_008_192) < ranks[FIRST - 1].0);
}

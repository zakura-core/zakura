//! Each receiver subscribes to a prefix. Every prefix index has a single
//! seed owner, so independent relays can spend that allowance without races.
use super::*;
use crate::zakura::bpv1::paths::{PathEstimate, PeerPaths};
use zakura_quic::{Conn, NodeId};

pub(super) fn depth(need: &[u8], r: usize, percent: usize) -> Vec<u8> {
    assert!(matches!(percent, 0 | 25 | 50));
    let mut result = need.to_vec();
    let mut left = need.iter().copied().map(usize::from).sum::<usize>() * percent / 100;
    while left > 0 {
        let before = left;
        for n in &mut result {
            if *n > 0 && usize::from(*n) < r {
                *n += 1;
                left -= 1;
                if left == 0 {
                    break;
                }
            }
        }
        if left == before {
            break;
        }
    }
    result
}

pub(super) struct Routes {
    paths: PeerPaths,
    ids: Vec<NodeId>,
    ahead: Vec<u64>,
    relay_bytes: Vec<u64>,
    distant: Vec<bool>,
    bytes: u64,

    far_slots: usize,
}
impl Routes {
    pub(super) fn new(links: &[Option<Conn>], r: usize) -> Self {
        let mut paths = PeerPaths::new();
        let mut ids = vec![];
        let mut ahead = vec![];
        let mut samples = vec![];
        for c in links.iter().flatten() {
            let l = c.load();
            ids.push(c.remote_id());
            ahead.push(l.queued_send_bytes.saturating_add(l.bytes_in_flight));
            samples.push((
                c.remote_id(),
                PathEstimate {
                    min_rtt: l.min_rtt,
                    rate_in: l.rate_in,
                    rate_out: l.rate_out,
                    loss_ppm: u32::try_from(
                        (l.path_lost_packets * 1_000_000)
                            .checked_div(l.path_sent_packets)
                            .unwrap_or(0),
                    )
                    .ok(),
                },
            ));
        }
        paths.observe_batch(samples);
        let bytes = u64::try_from(WIDTH + 5).unwrap() + 32 * u64::from(r.ilog2());
        let latency = |id| paths.seed_time(id, 0);
        let min = ids.iter().map(latency).min().unwrap_or_default();
        let distant: Vec<_> = ids.iter().map(|id| latency(id) > min * 2).collect();
        let far_slots = distant.iter().filter(|&&x| x).count();
        Self {
            far_slots,
            paths,
            relay_bytes: vec![0; ids.len()],
            ids,
            ahead,
            distant,
            bytes,
        }
    }
    pub(super) fn pick(
        &mut self,
        stripe: usize,
        index: usize,
        used: &mut u128,
        depths: &[Option<Vec<u8>>],
    ) -> usize {
        // Unknown subscribers may still claim this index. Count each receiver
        // once and subtract the owner's own copy if it wants the seed.
        let wants = |d: &Option<Vec<u8>>| d.as_ref().is_none_or(|v| index < usize::from(v[stripe]));
        let subscribers = depths.iter().filter(|d| wants(d)).count();
        let egress = |j: usize| {
            self.relay_bytes[j]
                + self.bytes * u64::try_from(subscribers - usize::from(wants(&depths[j]))).unwrap()
        };
        // Interleave the classes in proportion to the number of live paths.
        let n = self.ids.len();
        let distant = distant_slot(stripe, index, n, self.far_slots);
        if index % n == 0 {
            *used = 0;
        }
        let winner = (0..self.ids.len())
            .min_by_key(|&j| {
                let id = &self.ids[j];
                let bytes = self.ahead[j] + self.bytes;
                let finish = match egress(j) {
                    0 => self.paths.seed_time(id, bytes),
                    total => self.paths.push_arrival_with_loss(id, bytes, total, 1, None),
                };
                (
                    *used & (1u128 << j) != 0,
                    self.distant[j] != distant,
                    finish,
                    self.ahead[j],
                )
            })
            .unwrap();
        *used |= 1u128 << winner;
        self.relay_bytes[winner] = egress(winner);
        self.ahead[winner] += self.bytes;
        winner
    }
    pub(super) fn pull_time(&self, count: usize) -> Duration {
        let id = &self.ids[0];
        let bytes = u64::try_from(count).unwrap() * self.bytes;
        let arrival = self
            .paths
            .pull_arrival(id, 0, bytes, zakura_rt::time::Instant::now());
        self.paths.ranked_duration(id, &arrival, bytes)
    }
}

#[test]
fn block_budget() {
    for d in 0..=64 {
        for pct in [0, 25, 50] {
            let v = depth(&[d; 489], 64, pct);
            assert!(v.iter().all(|&n| n >= d && n <= 64));
            assert!(
                v.into_iter().map(usize::from).sum::<usize>()
                    <= 489 * usize::from(d) * (100 + pct) / 100
            );
        }
    }
}

/// Use the high end of the parity range for a replacement. At full
/// depth only copies remain, so skip indices the receiver already holds.
pub(super) fn replacements(remaining: &[u8], shards: &[Sources], credit: usize) -> Vec<u128> {
    let mut left = credit;
    let mut masks = vec![0; remaining.len()];
    for (s, &d) in remaining.iter().enumerate() {
        if d == 0 {
            continue;
        }
        let n = left.min(usize::from(d));
        for (i, _) in shards[s]
            .iter()
            .enumerate()
            .rev()
            .filter(|(_, p)| p.is_none())
            .take(n)
        {
            masks[s] |= 1u128 << i;
            left -= 1;
        }
    }
    masks
}

#[test]
fn replacement_excludes_held() {
    let held = vec![vec![None, None, Some(vec![0])], vec![None, None]];
    assert_eq!(replacements(&[1, 2], &held, 2), [2, 2]);
    assert_eq!(replacements(&[0, 2], &held, 1), [0, 2]);
}

// A block with 489 stripes and three receivers would give every index of
// a stripe to the same path class if we interleaved by global send order.
fn distant_slot(stripe: usize, index: usize, n: usize, far: usize) -> bool {
    let slot = (stripe + index) % n;
    (slot + 1) * far / n > slot * far / n
}

#[test]
fn independent_paths_even_when_pass_length_is_a_multiple_of_peer_count() {
    for (n, far) in [(3, 2), (79, 71)] {
        for s in 0..489 {
            assert_eq!((0..n).filter(|&i| distant_slot(s, i, n, far)).count(), far);
        }
    }
}

/// Recompute only unsent work. A later report can move the last spare
/// to another stripe, but cannot restore credit for an earlier write.
pub(super) fn update(
    maximum: &mut [u8],
    sent: &[usize],
    report: Vec<u8>,
    r: usize,
    percent: usize,
    immediate: bool,
) -> Vec<usize> {
    for (n, d) in maximum.iter_mut().zip(report) {
        *n = (*n).max(d);
    }
    let mut credit = maximum.iter().copied().map(usize::from).sum::<usize>() * percent / 100;
    for (&n, &used) in maximum.iter().zip(sent) {
        if n > 0 {
            credit = credit
                .checked_sub(used.saturating_sub(usize::from(n)))
                .expect("earlier sends fit the previous budget");
        }
    }
    let mut result = Vec::with_capacity(sent.len());
    for ((&n, &used), target) in maximum.iter().zip(sent).zip(depth(maximum, r, percent)) {
        let base = used.max(usize::from(n)).max(usize::from(immediate));
        let extra = usize::from(target).saturating_sub(base).min(credit);
        credit -= extra;
        result.push(base + extra);
    }
    result
}

#[test]
fn late_reports_cannot_renew_extra_credit() {
    let mut maximum = vec![0; 4];
    let a = update(&mut maximum, &[1; 4], vec![0, 0, 4, 4], 64, 25, true);
    assert_eq!(a, [1, 1, 5, 5]);
    let b = update(&mut maximum, &a, vec![1; 4], 64, 25, true);
    assert_eq!(a, b);
    let c = update(&mut maximum, &b, vec![4; 4], 64, 25, true);
    assert_eq!(c, [5; 4]);
    assert_eq!(depth(&[1, 2, 3, 10], 64, 25), [2, 3, 4, 11]);
}

#[test]
fn owner_accounts_for_remote_subscribers_only() {
    use crate::zakura::bpv1::test_support::node_id;
    let mut routes = Routes {
        paths: PeerPaths::new(),
        ids: (1..=79).map(node_id).collect(),
        ahead: vec![0; 79],
        relay_bytes: vec![0; 79],
        distant: vec![false; 79],
        bytes: 8192,
        far_slots: 0,
    };
    let mut used = 0;
    let mut demands = vec![None; 79];
    let first = routes.pick(0, 0, &mut used, &demands);
    assert_eq!(routes.relay_bytes[first], 78 * 8192);
    demands.fill(Some(vec![0]));
    demands[first] = Some(vec![64]);
    for i in 1..64 {
        let next = routes.pick(0, i, &mut used, &demands);
        assert_eq!(routes.relay_bytes[next], 8192);
    }
    assert_eq!(used.count_ones(), 64);
}

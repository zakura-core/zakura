//! Private 80-node trial. The controller gives every node the same roster.
//! Each sender selects its own outgoing edges after verifying a part.
use super::{
    profile::Coding,
    proposer::{PlannedSeed, SeedDeal},
};
use std::time::Duration;
use zakura_quic::NodeId;
use zakura_rt::{collections::HashSet, time::Instant};

/// A holder with 327 MB of payload needs at least 523 ms at 5 Gbit/s.
const GRACE: Duration = Duration::from_millis(600);

#[derive(Clone, Debug)]
pub(super) struct Route {
    groups: Vec<Vec<NodeId>>,
    origin: usize,
    here: usize,
    local: NodeId,
    trim_terminal: bool,
    pacific: bool,
    release: Instant,
    pub(super) released: bool,
    pub(super) near_first: bool,
    pub(super) near_sent: bool,
}

impl Route {
    pub(super) fn configured(coding: &Coding, proposer: NodeId, now: Instant) -> Option<Self> {
        if !super::proposer::cold_mesh(coding) || !super::compact::private_switch("WAVE_TREE") {
            return None;
        }
        let local = std::env::var("GAP_RELAY_SELF").ok()?.parse().ok()?;
        let groups = std::env::var("BPV1_GROUPS")
            .ok()?
            .split('|')
            .map(|ids| {
                ids.split(',')
                    .map(str::parse)
                    .collect::<Result<Vec<NodeId>, _>>()
            })
            .collect::<Result<Vec<_>, _>>()
            .ok()?;
        let mut route = Self::new(groups, proposer, local, now)?;
        let split = super::compact::private_switch("WAVE_SPLIT_ASIA");
        if route.split() != split
            || std::env::var("WAVE_PARITY_RELAY").as_deref()
                != Ok(if split { "10+2" } else { "8+2" })
        {
            return None;
        }
        route.pacific = split
            && coding.stripes == 62
            && super::compact::private_switch("WAVE_PACIFIC");
        route.trim_terminal = split && super::compact::private_switch("WAVE_TRIM_TERMINAL");
        route.near_first = super::compact::private_switch("WAVE_NEAR_REPAIR");
        Some(route)
    }

    fn new(
        mut groups: Vec<Vec<NodeId>>,
        proposer: NodeId,
        local: NodeId,
        now: Instant,
    ) -> Option<Self> {
        if (groups.iter().map(Vec::len).ne([24, 24, 16, 16])
            && groups.iter().map(Vec::len).ne([24, 24, 16, 8, 8]))
            || groups.iter().flatten().collect::<HashSet<_>>().len() != 80
        {
            return None;
        }
        let origin = groups.iter().position(|g| g.contains(&proposer))?;
        let here = groups.iter().position(|g| g.contains(&local))?;
        groups[origin].retain(|peer| *peer != proposer);
        Some(Self {
            groups,
            origin,
            here,
            local,
            trim_terminal: false,
            pacific: false,
            release: now + GRACE,
            released: false,
            near_first: false,
            near_sent: false,
        })
    }

    pub(super) fn release_at(&self) -> Instant {
        self.release
    }
    /// Give nearby repair 200 ms before the global snapshot.
    /// Keep the original stall clock and absolute reconstruction deadline.
    pub(super) fn broadcast_at(&self) -> Instant {
        if self.near_first {
            self.release + Duration::from_millis(200)
        } else {
            self.release
        }
    }

    pub(super) fn next_release(&self) -> Option<Instant> {
        if self.released {
            None
        } else if self.near_sent {
            Some(self.broadcast_at())
        } else {
            Some(self.release)
        }
    }

    pub(super) fn waiting(&self, now: Instant) -> bool {
        now < self.release
    }
    /// Give the last stripe consecutive ranks despite its padding.
    fn rank(&self, coding: &Coding, index: u32) -> Option<(usize, usize)> {
        let (stripe, slot) = coding.split_index(index)?;
        if coding.is_padding(index) {
            return None;
        }
        let first = stripe * coding.n;
        let partial = coding.is_padding(first + coding.k - 1);
        let rank = if slot < coding.k {
            slot
        } else {
            let parity = slot - coding.k;
            if parity
                >= if partial {
                    2
                } else if self.split() {
                    10
                } else {
                    8
                }
            {
                return None;
            }
            let sources = if partial {
                (0..coding.k)
                    .take_while(|&i| !coding.is_padding(first + i))
                    .count() as u32
            } else {
                coding.k
            };
            sources + parity
        };
        Some((stripe as usize, rank as usize))
    }

    pub(super) fn local_destination(&self, peer: &NodeId) -> bool {
        self.groups[self.here].contains(peer)
    }

    pub(super) fn crossing_lane(&self, peer: NodeId) -> Option<usize> {
        if !self.split() || self.origin < 3 || self.here != self.origin { return None; }
        self.groups[7 - self.origin].iter().position(|id| *id == peer)
    }

    fn split(&self) -> bool {
        self.groups.len() == 5
    }

    /// The groups are Europe, eastern America, western America, Singapore
    /// and Bangalore. Each local Asian holder gets eight parts per full
    /// stripe. Split the other 18 among eight peers across the 39 ms path.
    /// Keep the five short-stripe parts local.
    fn first(&self, (stripe, rank): (usize, usize)) -> usize {
        if self.split() && self.origin >= 3 && stripe < 61 && rank < 18 {
            7 - self.origin
        } else {
            self.origin
        }
    }

    /// The two American groups and Europe can forward to the next group.
    /// An Asian seed reaches Europe and western America directly.
    fn parent(&self, group: usize, first: usize) -> usize {
        if !self.split() || group == first {
            return first;
        }
        match (self.origin, group) {
            (0, 2) => 1,
            (1, 3) => 2,
            (1, 4) => 0,
            (2, 0) => 1,
            (2, 4) => 0,
            (3 | 4, 1) => 0,
            _ => first,
        }
    }

    /// Change stride on successive levels to spread traffic across links.
    /// Seven local holders divide 56 slots evenly.
    fn owner(&self, group: usize, pos: (usize, usize)) -> NodeId {
        let (stripe, rank) = pos;
        let members = &self.groups[group];
        let stride = if !self.split() {
            if group == self.origin {
                72
            } else {
                73
            }
        } else if self.origin >= 3 && group >= 3 {
            if group == self.origin {
                56
            } else {
                74
            }
        } else {
            let mut hops = 0;
            let mut at = group;
            let first = self.first(pos);
            while at != first {
                at = self.parent(at, first);
                hops += 1;
            }
            74 + hops
        };
        members[(stripe * stride + rank) % members.len()]
    }

    pub(super) fn seeds(&self, coding: &Coding) -> Vec<PlannedSeed> {
        (0..coding.total_parts().unwrap_or_default())
            .filter_map(|index| {
                let pos = self.rank(coding, index)?;
                Some(PlannedSeed {
                    index,
                    peer: self.owner(self.first(pos), pos),
                    pushed: true,
                    deal: SeedDeal::One,
                })
            })
            .collect()
    }

    /// Keep all sources and all five short-stripe parts. For the final
    /// hop, send enough extra ranks to replace one silent upstream peer.
    /// The largest share on a path is 4, 5, 8 or 10 parts per stripe.
    fn terminal(&self, group: usize, rank: usize) -> bool {
        if !self.trim_terminal || rank < 64 {
            return true;
        }
        let extra = if self.origin >= 3 {
            if group == 7 - self.origin {
                10
            } else {
                8
            }
        } else if group >= 3 {
            10
        } else if self.origin == 2 || group == 2 {
            5
        } else {
            4
        };
        rank < 64 + extra
    }

    /// Only a group's designated owner forwards this part. Each receiver
    /// has a primary parent. The origin owner serves remote owners first.
    pub(super) fn forward(&self, coding: &Coding, index: u32, mut send: impl FnMut(NodeId)) {
        let Some(pos) = self.rank(coding, index) else {
            return;
        };
        let first = self.first(pos);
        // A sibling seed serves the seven local peers directly. They
        // must not run a second local fanout for this index.
        if (first != self.origin && self.here == self.origin)
            || self.owner(self.here, pos) != self.local
        {
            return;
        }
        for group in 0..self.groups.len() {
            if group != self.here && self.parent(group, first) == self.here {
                if group == self.origin {
                    if !self.terminal(group, pos.1) {
                        continue;
                    }
                    for &peer in &self.groups[group] {
                        send(peer);
                    }
                } else {
                    send(self.owner(group, pos));
                }
            }
        }
        // On the western American route the first copy travels through
        // eastern America and Europe. Singapore can reach the same Bangalore
        // owner sooner. Race the last 20 full stripes to bound the extra
        // traffic to 20 × 74 ordinary pushes. Retain every primary edge.
        if self.pacific && self.origin == 2 && self.here == 3 && (41..61).contains(&pos.0) {
            send(self.owner(4, pos));
        }
        if !self.terminal(self.here, pos.1) {
            return;
        }
        for &peer in &self.groups[self.here] {
            if peer != self.local {
                send(peer);
            }
        }
    }

    #[cfg(test)]
    pub(super) fn fixture(now: Instant) -> Self {
        use super::test_support::node_id;
        Self::new(
            vec![
                (0..24).map(node_id).collect(),
                (24..48).map(node_id).collect(),
                (48..64).map(node_id).collect(),
                (64..80).map(node_id).collect(),
            ],
            node_id(0),
            node_id(1),
            now,
        )
        .unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::zakura::bpv1::{profile::Profile, test_support::node_id};

    fn groups() -> Vec<Vec<NodeId>> {
        [0..24, 24..48, 48..64, 64..80]
            .map(|r| r.map(node_id).collect())
            .into()
    }

    #[test]
    fn invalid_rosters_disable_tree() {
        let mut ids = groups();
        let now = Instant::now();
        assert!(Route::new(ids.clone(), node_id(80), node_id(0), now).is_none());
        assert!(Route::new(ids.clone(), node_id(0), node_id(80), now).is_none());
        ids[0][0] = ids[1][0];
        assert!(Route::new(ids.clone(), node_id(1), node_id(2), now).is_none());
        ids[0].pop();
        assert!(Route::new(ids, node_id(1), node_id(2), now).is_none());
    }

    #[test]
    fn every_part_has_one_parent_and_every_stripe_survives_a_silent_owner() {
        if zakura_chain::block::MAX_BLOCK_BYTES != 256_000_000 {
            return;
        }
        let coding = Profile::W2.derive_coding(255_991_610, 32_040).unwrap();
        let now = Instant::now();
        for origin in [0, 23, 24, 47, 48, 63, 64, 79] {
            let routes: Vec<_> = (0..80)
                .map(|i| Route::new(groups(), node_id(origin), node_id(i), now).unwrap())
                .collect();
            let seeds = routes[origin as usize].seeds(&coding);
            assert_eq!(seeds.len(), 4397);
            let mut counts = [[0u32; 80]; 62];
            let mut fanout = [0usize; 80];
            let mut seen = HashSet::<u32>::default();
            for seed in seeds {
                assert!(seen.insert(seed.index) && !coding.is_padding(seed.index));
                let stripe = (seed.index / 86) as usize;
                let mut reached = [false; 80];
                reached[origin as usize] = true;
                let mut queue = vec![seed.peer];
                while let Some(peer) = queue.pop() {
                    let at = peer.as_bytes()[0] as usize;
                    assert!(!std::mem::replace(&mut reached[at], true));
                    let mut forwarded = false;
                    routes[at].forward(&coding, seed.index, |to| {
                        forwarded = true;
                        fanout[at] += 1;
                        queue.push(to);
                    });
                    counts[stripe][at] += u32::from(forwarded);
                }
                assert!(reached.into_iter().all(|x| x));
            }
            for (s, owners) in counts.iter().enumerate() {
                // A silent owner can strand only its own assigned slots.
                assert_eq!(owners.iter().sum::<u32>(), if s == 61 { 5 } else { 72 } * 4);
                assert!(owners
                    .iter()
                    .all(|&count| count <= if s == 61 { 1 } else { 5 }));
            }
            println!(
                "origin={origin} seeds=4397 max_outgoing={} total_outgoing={}",
                fanout.iter().max().unwrap(),
                fanout.iter().sum::<usize>()
            );
            assert_eq!(fanout.iter().sum::<usize>(), 4397 * 78);
        }
    }
    #[test]
    fn split_routes_cover_every_peer_and_tolerate_one_silent_holder() {
        if zakura_chain::block::MAX_BLOCK_BYTES != 256_000_000 {
            return;
        }
        let coding = Profile::W2.derive_coding(255_991_610, 32_040).unwrap();
        let now = Instant::now();
        for origin in [0, 23, 24, 47, 48, 63, 64, 71, 72, 79] {
            let roster: Vec<Vec<_>> = [0..24, 24..48, 48..64, 64..72, 72..80]
                .map(|range| range.map(node_id).collect())
                .into();
            let routes: Vec<_> = (0..80)
                .map(|n| Route::new(roster.clone(), node_id(origin), node_id(n), now).unwrap())
                .collect();
            let seeds = routes[origin as usize].seeds(&coding);
            assert_eq!(seeds.len(), 4519);
            let mut exposures = [[0u8; 80]; 62];
            let mut sent = [0usize; 80];
            let mut crossing = 0;
            let mut names = HashSet::<u32>::default();
            for seed in seeds {
                assert!(names.insert(seed.index) && !coding.is_padding(seed.index));
                if origin >= 64 && seed.peer.as_bytes()[0] / 8 != origin / 8 {
                    crossing += 1;
                }
                let mut reached = [false; 80];
                reached[origin as usize] = true;
                let mut todo = vec![seed.peer];
                while let Some(peer) = todo.pop() {
                    let i = peer.as_bytes()[0] as usize;
                    assert!(!std::mem::replace(&mut reached[i], true));
                    let mut relayed = false;
                    routes[i].forward(&coding, seed.index, |d| {
                        relayed = true;
                        sent[i] += 1;
                        todo.push(d);
                    });
                    exposures[(seed.index / 86) as usize][i] += u8::from(relayed);
                }
                assert!(reached.iter().all(|&x| x));
            }
            assert_eq!(crossing, if origin >= 64 { 18 * 61 } else { 0 });
            for (s, v) in exposures.iter().enumerate() {
                assert!(v.iter().all(|&n| n <= if s == 61 { 2 } else { 10 }));
            }
            assert_eq!(sent.iter().sum::<usize>(), 4519 * 78);
            println!(
                "split origin={origin} seeds=4519 max_outgoing={} crossing={crossing}",
                sent.iter().max().unwrap()
            );
        }
    }

    #[test]
    fn pacific_copies_only_reach_the_primary_owner_and_keep_the_original_tree() {
        if zakura_chain::block::MAX_BLOCK_BYTES != 256_000_000 {
            return;
        }
        let coding = Profile::W2.derive_coding(255_991_610, 32_040).unwrap();
        let now = Instant::now();
        let roster: Vec<Vec<_>> = [0..24, 24..48, 48..64, 64..72, 72..80]
            .map(|range| range.map(node_id).collect())
            .into();
        for origin in [0, 24, 48, 63, 64, 72] {
            let base: Vec<_> = (0..80)
                .map(|i| Route::new(roster.clone(), node_id(origin), node_id(i), now).unwrap())
                .collect();
            let mut trial = base.clone();
            for route in &mut trial {
                route.pacific = true;
            }
            let mut by_link = [[[0u8; 8]; 8]; 62];
            let mut count = 0;
            for seed in base[origin as usize].seeds(&coding) {
                let pos = base[0].rank(&coding, seed.index).unwrap();
                let mut seen = [false; 80];
                let mut todo = vec![seed.peer];
                let mut extra = 0;
                let mut primary = None;
                let mut alternate = None;
                seen[origin as usize] = true;
                while let Some(peer) = todo.pop() {
                    let i = peer.as_bytes()[0] as usize;
                    if std::mem::replace(&mut seen[i], true) {
                        continue;
                    }
                    let mut a = Vec::new();
                    let mut b = Vec::new();
                    base[i].forward(&coding, seed.index, |target| a.push(target));
                    trial[i].forward(&coding, seed.index, |target| b.push(target));
                    for target in a {
                        assert!(b.contains(&target));
                        if i < 24 && target.as_bytes()[0] >= 72 {
                            primary = Some(target);
                        }
                        b.retain(|t| *t != target);
                        todo.push(target);
                    }
                    for target in b {
                        let j = target.as_bytes()[0] as usize;
                        assert!((64..72).contains(&i) && (72..80).contains(&j));
                        by_link[pos.0][i - 64][j - 72] += 1;
                        alternate = Some(target);
                        extra += 1;
                        todo.push(target);
                    }
                }
                assert!(seen.iter().all(|v| *v));
                let expected = (48..64).contains(&origin) && (41..61).contains(&pos.0);
                assert_eq!(extra, usize::from(expected));
                if expected {
                    assert_eq!(primary, alternate);
                }
                count += extra;
            }
            assert_eq!(count, if (48..64).contains(&origin) { 1480 } else { 0 });
            assert!(by_link.iter().flatten().flatten().all(|&n| n <= 10));
        }
    }

    #[test]
    fn terminal_trim_covers_every_receiver_after_one_silent_relay() {
        if zakura_chain::block::MAX_BLOCK_BYTES != 256_000_000 {
            return;
        }
        let coding = Profile::W2.derive_coding(255_991_610, 32_040).unwrap();
        for origin in [0, 23, 24, 47, 48, 63, 64, 71, 72, 79] {
            let roster: Vec<Vec<_>> = [0..24, 24..48, 48..64, 64..72, 72..80]
                .map(|range| range.map(node_id).collect())
                .into();
            let routes: Vec<_> = (0..80)
                .map(|n| {
                    let mut route =
                        Route::new(roster.clone(), node_id(origin), node_id(n), Instant::now())
                            .unwrap();
                    route.trim_terminal = true;
                    route
                })
                .collect();
            let mut total = 0u32;
            let seeds = routes[origin as usize].seeds(&coding);
            assert_eq!(seeds.len(), 4519);
            for stripe in 0..62 {
                let mut received = [0u8; 80];
                let mut lost = [[0u8; 80]; 80];
                for seed in seeds.iter().filter(|seed| seed.index / 86 == stripe) {
                    // Count one lost part for each ancestor that could withhold it.
                    let mut reached = 1u128 << origin;
                    let mut todo = vec![(seed.peer, 0u128)];
                    while let Some((peer, ancestors)) = todo.pop() {
                        let id = peer.as_bytes()[0] as usize;
                        let bit = 1u128 << id;
                        assert_eq!(reached & bit, 0);
                        reached |= bit;
                        total += 1;
                        received[id] += 1;
                        let mut path = ancestors;
                        while path != 0 {
                            lost[id][path.trailing_zeros() as usize] += 1;
                            path &= path - 1;
                        }
                        routes[id]
                            .forward(&coding, seed.index, |d| todo.push((d, ancestors | bit)));
                    }
                    if stripe == 61 || seed.index % 86 < 64 {
                        assert_eq!(reached, (1u128 << 80) - 1);
                    }
                }
                for d in 0..80 {
                    if d != origin as usize {
                        assert!(
                            received[d] - lost[d].iter().max().unwrap()
                                >= if stripe == 61 { 3 } else { 64 }
                        );
                    }
                }
            }
            assert_eq!(
                total,
                match origin {
                    0..=47 => 335956,
                    48..=63 => 338701,
                    _ => 348827,
                }
            );
            println!("trim origin={origin} parts={total}");
        }
    }
}

//! When this node sends each peer the metadata pieces of a split announcement,
//! for the partial-overlap experiment.
//!
//! Every peer has its own connection, with its own congestion window and
//! pacer. All connections then share the link. So the order in which this node
//! queues pieces on them decides little: every connection starts within the same
//! few milliseconds. A [`HintSchedule`] gives each peer a start time instead.
//! No start waits for another peer. A proposer holds pieces for at most
//! [`MAX_HOLD`], and a relay for at most the block's `Have` pacing delay.

use std::{cmp::Reverse, time::Duration};

use zakura_quic::NodeId;
use zakura_rt::{collections::HashMap, time::Instant};

/// The longest that a proposer holds pieces back from any peer.
pub(super) const MAX_HOLD: Duration = Duration::from_millis(50);

/// How many nearby peers a proposer serves first in [`HintOrder::RelaysFirst`].
/// The pull planner's two suppliers are separate.
const RELAYS: usize = 2;

/// Which peers get a proposer's pieces first. The wire bytes to each peer are
/// the same in every order.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(in crate::zakura) enum HintOrder {
    /// All peers at once. Their connections share the link.
    #[default]
    Equal,
    /// The longest measured round trip first.
    DistantFirst,
    /// The most distant and the nearest remaining peer in turn.
    Mixed,
    /// The [`RELAYS`] nearest peers that can send at once, then the most
    /// distant first.
    RelaysFirst,
}

/// This node's choices of when to send pieces.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(in crate::zakura) struct HintSchedule {
    /// The order for this node's own blocks (`WAVE_HINT_ORDER`).
    pub(super) order: HintOrder,
    /// The time over which [`Self::order`] spreads the peers' starts
    /// (`WAVE_HINT_SPREAD_MS`), at most [`MAX_HOLD`].
    pub(super) spread: Duration,
    /// How many of its nearest peers this node relays another's pieces to at
    /// once (`WAVE_RELAY_FANOUT`). `None` follows the block's `Have` pacing.
    pub(super) relay_fanout: Option<usize>,
}

/// What a schedule knows of one peer that reads pieces.
#[derive(Clone, Copy, Debug)]
pub(super) struct HintPeer {
    pub(super) id: NodeId,
    /// The measured round trip.
    pub(super) rtt: Option<Duration>,
    /// Whether the path is healthy, and its congestion window has room for the
    /// pieces with no write waiting.
    pub(super) ready: bool,
}

impl HintSchedule {
    /// Whether every piece follows the block's `Have` pacing.
    pub(super) fn is_off(&self) -> bool {
        self.order == HintOrder::Equal && self.relay_fanout.is_none()
    }

    /// When each of `peers` may get the pieces of this node's own block. Empty
    /// if all may at once.
    pub(super) fn own(&self, peers: Vec<HintPeer>, now: Instant) -> HashMap<NodeId, Instant> {
        let line = self.order.line(peers);
        // A session count fits in u32.
        let count = u32::try_from(line.len()).unwrap_or(u32::MAX).max(1);
        let spread = self.spread.min(MAX_HOLD);
        (0..count)
            .zip(line)
            .map(|(place, peer)| (peer, now + spread * place / count))
            .collect()
    }

    /// Whether [`Self::relayed`] ever picks a start.
    pub(super) fn orders_relays(&self) -> bool {
        self.relay_fanout.is_some()
    }

    /// When each of `peers` may get another proposer's pieces from this node:
    /// the nearest healthy ones at once and the others at `later`. Empty if the
    /// block's `Have` pacing decides.
    pub(super) fn relayed(
        &self,
        mut peers: Vec<HintPeer>,
        now: Instant,
        later: Instant,
    ) -> HashMap<NodeId, Instant> {
        let Some(fanout) = self.relay_fanout else {
            return HashMap::default();
        };
        let near = nearest(&mut peers, fanout);
        let near = near.into_iter().map(|peer| (peer, now));
        let rest = peers.into_iter().map(|peer| (peer.id, later));
        near.chain(rest).collect()
    }
}

impl HintOrder {
    /// `peers` in the order of their starts. Empty for [`Self::Equal`].
    fn line(self, mut peers: Vec<HintPeer>) -> Vec<NodeId> {
        let mut line = match self {
            Self::Equal => return Vec::new(),
            Self::RelaysFirst => nearest(&mut peers, RELAYS),
            Self::DistantFirst | Self::Mixed => Vec::new(),
        };
        // An unmeasured peer comes last.
        peers.sort_unstable_by_key(|peer| (Reverse(peer.rtt), *peer.id.as_bytes()));
        if self == Self::Mixed {
            let measured = peers.partition_point(|peer| peer.rtt.is_some());
            let (known, unknown) = peers.split_at(measured);
            let (far, near) = known.split_at(measured.div_ceil(2));
            let mut near = near.iter().rev();
            for peer in far {
                line.push(peer.id);
                line.extend(near.next().map(|peer| peer.id));
            }
            line.extend(unknown.iter().map(|peer| peer.id));
        } else {
            line.extend(peers.into_iter().map(|peer| peer.id));
        }
        line
    }
}

/// Takes the `count` nearest measured peers that are ready out of `peers`.
fn nearest(peers: &mut Vec<HintPeer>, count: usize) -> Vec<NodeId> {
    let mut near: Vec<_> = peers
        .iter()
        .filter(|peer| peer.ready)
        .filter_map(|peer| Some((peer.rtt?, *peer.id.as_bytes(), peer.id)))
        .collect();
    near.sort_unstable_by_key(|&(rtt, tie, _)| (rtt, tie));
    let near: Vec<_> = near.into_iter().take(count).map(|(.., id)| id).collect();
    peers.retain(|peer| !near.contains(&peer.id));
    near
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);

    fn peer(byte: u8, rtt: u32) -> HintPeer {
        HintPeer {
            id: NodeId::from_bytes(&[byte; 32]),
            rtt: Some(MS * rtt),
            ready: true,
        }
    }

    /// Peers 1 to 6 by distance, an unmeasured peer 7, and a nearest peer 8
    /// that is not ready.
    fn peers() -> Vec<HintPeer> {
        let mut peers: Vec<_> = [(3, 30), (6, 200), (1, 5), (4, 90), (2, 10), (5, 150)]
            .map(|(byte, rtt)| peer(byte, rtt))
            .into();
        peers.push(HintPeer {
            rtt: None,
            ..peer(7, 0)
        });
        peers.push(HintPeer {
            ready: false,
            ..peer(8, 1)
        });
        peers
    }

    fn schedule(order: HintOrder) -> HintSchedule {
        HintSchedule {
            order,
            spread: MS * 40,
            relay_fanout: None,
        }
    }

    /// The first bytes of the peers in order of their starts.
    fn sequence(starts: &HashMap<NodeId, Instant>) -> Vec<u8> {
        let mut line: Vec<_> = starts
            .iter()
            .map(|(id, at)| (*at, id.as_bytes()[0]))
            .collect();
        line.sort_unstable();
        line.into_iter().map(|(_, byte)| byte).collect()
    }

    #[test]
    fn the_default_schedule_sets_no_start() {
        let now = Instant::now();
        let off = HintSchedule {
            spread: MS * 20,
            ..HintSchedule::default()
        };
        assert!(off.is_off());
        assert!(off.own(peers(), now).is_empty());
        assert!(off.relayed(peers(), now, now + MS).is_empty());
        assert!(schedule(HintOrder::Equal).own(peers(), now).is_empty());
    }

    #[test]
    fn each_order_starts_every_peer_once_within_its_bound() {
        let now = Instant::now();
        for (order, expected) in [
            (HintOrder::DistantFirst, [6, 5, 4, 3, 2, 1, 8, 7]),
            (HintOrder::Mixed, [6, 8, 5, 1, 4, 2, 3, 7]),
            (HintOrder::RelaysFirst, [1, 2, 6, 5, 4, 3, 8, 7]),
        ] {
            let starts = schedule(order).own(peers(), now);
            assert_eq!(sequence(&starts), expected, "{order:?}");
            assert!(starts.values().any(|at| *at == now));
            assert!(starts.values().all(|at| *at < now + MS * 40));
        }
        let long = HintSchedule {
            spread: Duration::from_secs(9),
            ..schedule(HintOrder::DistantFirst)
        };
        let starts = long.own(peers(), now);
        assert!(starts.values().all(|at| *at < now + MAX_HOLD));
        assert!(long.own(Vec::new(), now).is_empty());
    }

    #[test]
    fn relays_are_distinct_healthy_measured_and_nearest() {
        let mut all = peers();
        assert_eq!(
            nearest(&mut all, RELAYS),
            [1, 2].map(|byte| NodeId::from_bytes(&[byte; 32]))
        );
        assert_eq!(all.len(), 6);
        // Without two ready peers, the order goes on with those there are.
        let mut one = vec![peer(1, 5), peers()[7]];
        assert_eq!(nearest(&mut one, RELAYS).len(), 1);
        let starts = schedule(HintOrder::RelaysFirst).own(vec![peers()[7]], Instant::now());
        assert_eq!(starts.len(), 1);
    }

    #[test]
    fn a_relay_serves_only_its_fanout_at_once() {
        let now = Instant::now();
        let later = now + MS * 500;
        for (fanout, at_once) in [(0, 0), (3, 3), (99, 6)] {
            let relay = HintSchedule {
                relay_fanout: Some(fanout),
                ..HintSchedule::default()
            };
            let starts = relay.relayed(peers(), now, later);
            assert_eq!(starts.len(), 8);
            let first = sequence(&starts)[..at_once].to_vec();
            assert_eq!(starts.values().filter(|at| **at == now).count(), at_once);
            assert!(first.iter().all(|byte| (1..=at_once as u8).contains(byte)));
            assert!(starts.values().all(|at| *at == now || *at == later));
        }
    }
}

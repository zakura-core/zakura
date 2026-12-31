//! Interest in source parts that no known peer holds yet (stream version 4).
//!
//! A node asks one peer at a time for the slots it can't get elsewhere. The peer
//! offers what it holds and pushes the rest once, as soon as it verifies them.
//! A subscription promises nothing: the node keeps its ordinary discovery and
//! its deadlines, and it pulls from any peer that announces the part. When no
//! asked peer holds a slot, the node asks the proposer, which sends each slot
//! to at most [`DEMAND_COPIES`] nodes. Their subscribers get it from them.

use std::{
    collections::{BTreeMap, HashMap},
    time::Duration,
};

use zakura_chain::block;
use zakura_quic::NodeId;
use zakura_rt::time::Instant;

use super::wire::WantBitmap;

/// Peers that one slot is asked of, besides the proposer.
const MAX_ASKED: usize = 2;
/// Nodes that the proposer sends one demanded part to. The others get it from
/// these nodes.
pub(super) const DEMAND_COPIES: u8 = 2;
/// How long a subscription lasts.
const SUBSCRIPTION_LIFETIME: Duration = Duration::from_secs(2);
/// The parts that one session may wait for: 16 MiB.
const MAX_SESSION_SUBSCRIPTIONS: usize = 256;
/// The parts that all sessions may wait for: 128 MiB of queued pushes.
const MAX_SUBSCRIPTIONS: usize = 2_048;

/// What one message about interest says.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InterestOp {
    /// The sender lacks these slots.
    Ask(WantBitmap),
    /// The answer to an `Ask`. The three sets cover its slots once each.
    Reply {
        /// The sender holds these parts and serves a `Want` for them.
        held: WantBitmap,
        /// The sender pushes each of these parts once it has it.
        pending: WantBitmap,
        /// The sender does neither for these.
        declined: WantBitmap,
    },
    /// The sender no longer waits for these slots.
    Cancel(WantBitmap),
}

impl InterestOp {
    /// Whether every slot it names is below `n`.
    pub(super) fn all_below(&self, n: u32) -> bool {
        match self {
            Self::Ask(slots) | Self::Cancel(slots) => slots.all_below(n),
            Self::Reply {
                held,
                pending,
                declined,
            } => [held, pending, declined].iter().all(|set| set.all_below(n)),
        }
    }

    /// The answer that declines all of `slots`.
    pub(super) fn decline(slots: WantBitmap) -> Self {
        Self::Reply {
            held: WantBitmap::EMPTY,
            pending: WantBitmap::EMPTY,
            declined: slots,
        }
    }
}

/// The interest of one node in slots of one stripe.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Interest {
    /// Target block.
    pub block_id: block::Hash,
    /// Stripe index.
    pub stripe: u32,
    /// What it says of the stripe's slots.
    pub op: InterestOp,
}

type Session = (NodeId, u64);

#[derive(Clone, Copy, Debug)]
struct Subscriber {
    session: Session,
    until: Instant,
}

/// The parts that peers wait for from this node.
#[derive(Clone, Debug, Default)]
pub(super) struct Subscribers {
    parts: BTreeMap<([u8; 32], u32), Vec<Subscriber>>,
    /// Subscriptions per session. Its sum is at most [`MAX_SUBSCRIPTIONS`].
    held: HashMap<Session, usize>,
}

impl Subscribers {
    /// Drops what expired if the table can't take `count` more parts of
    /// `session`.
    pub(super) fn make_room(&mut self, now: Instant, session: &Session, count: usize) {
        if !self.has_room(session, count) {
            self.retain(|_, subscriber| subscriber.until > now);
        }
    }

    /// Whether `session` now waits for the part. [`Self::make_room`] goes
    /// first, once per request.
    pub(super) fn add(
        &mut self,
        now: Instant,
        session: Session,
        block_id: &block::Hash,
        index: u32,
    ) -> bool {
        if !self.has_room(&session, 1) {
            return false;
        }
        let waiting = self.parts.entry((block_id.0, index)).or_default();
        if waiting.iter().all(|other| other.session != session) {
            waiting.push(Subscriber {
                session,
                until: now + SUBSCRIPTION_LIFETIME,
            });
            *self.held.entry(session).or_default() += 1;
        }
        true
    }

    fn has_room(&self, session: &Session, count: usize) -> bool {
        let own = self.held.get(session).copied().unwrap_or(0);
        own + count <= MAX_SESSION_SUBSCRIPTIONS
            && self.held.values().sum::<usize>() + count <= MAX_SUBSCRIPTIONS
    }

    /// The peers that wait for the part, which this node now holds. Each is
    /// named once.
    pub(super) fn take(&mut self, now: Instant, block_id: &block::Hash, index: u32) -> Vec<NodeId> {
        let waiting = self.parts.remove(&(block_id.0, index)).unwrap_or_default();
        for subscriber in &waiting {
            self.release(subscriber.session);
        }
        let live = waiting.iter().filter(|subscriber| subscriber.until > now);
        live.map(|subscriber| subscriber.session.0).collect()
    }

    pub(super) fn cancel(&mut self, session: Session, block_id: &block::Hash, index: u32) {
        let key = (block_id.0, index);
        let Some(waiting) = self.parts.get_mut(&key) else {
            return;
        };
        let before = waiting.len();
        waiting.retain(|subscriber| subscriber.session != session);
        let cancelled = waiting.len() < before;
        if waiting.is_empty() {
            self.parts.remove(&key);
        }
        if cancelled {
            self.release(session);
        }
    }

    pub(super) fn end_session(&mut self, session: Session) {
        self.retain(|_, subscriber| subscriber.session != session);
    }

    pub(super) fn retire(&mut self, block_id: &block::Hash) {
        self.retain(|block, _| *block != block_id.0);
    }

    fn release(&mut self, session: Session) {
        if let Some(count) = self.held.get_mut(&session) {
            *count -= 1;
            if *count == 0 {
                self.held.remove(&session);
            }
        }
    }

    fn retain(&mut self, keep: impl Fn(&[u8; 32], &Subscriber) -> bool) {
        let mut held: HashMap<Session, usize> = HashMap::new();
        self.parts.retain(|(block, _), waiting| {
            waiting.retain(|subscriber| keep(block, subscriber));
            for subscriber in waiting.iter() {
                *held.entry(subscriber.session).or_default() += 1;
            }
            !waiting.is_empty()
        });
        self.held = held;
    }
}

/// How far this node's interest in one slot got.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Asked {
    /// The peer has not answered. It counts as a refusal from `until`.
    Waiting { peer: Session, until: Instant },
    /// The peer pushes the part once it has it.
    Pending { peer: Session },
    /// No peer promised anything.
    Refused,
}

#[derive(Clone, Debug)]
struct Slot {
    asked: Asked,
    peers: Vec<NodeId>,
    demanded: bool,
}

/// What a plan does next for a slot without a supplier.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct NextAsk {
    /// Ask another peer.
    pub(super) peer: bool,
    /// Ask the proposer.
    pub(super) proposer: bool,
}

/// This node's interest in the parts of one block, by `(stripe, slot)`.
#[derive(Clone, Debug, Default)]
pub(super) struct Asks(BTreeMap<(u32, u32), Slot>);

impl Asks {
    /// What to do for the slot, when `peers` are the ones that could be asked.
    pub(super) fn next(&self, at: (u32, u32), peers: &[NodeId]) -> NextAsk {
        let Some(slot) = self.0.get(&at) else {
            return NextAsk {
                peer: !peers.is_empty(),
                proposer: peers.is_empty(),
            };
        };
        NextAsk {
            peer: slot.asked == Asked::Refused
                && slot.peers.len() < MAX_ASKED
                && peers.iter().any(|peer| !slot.peers.contains(peer)),
            proposer: !slot.demanded && !matches!(slot.asked, Asked::Waiting { .. }),
        }
    }

    /// Whether the slot was asked of `peer` before.
    pub(super) fn asked_of(&self, at: (u32, u32), peer: &NodeId) -> bool {
        self.0
            .get(&at)
            .is_some_and(|slot| slot.peers.contains(peer))
    }

    pub(super) fn ask(&mut self, at: (u32, u32), peer: Session, until: Instant) {
        let slot = self.slot(at);
        slot.asked = Asked::Waiting { peer, until };
        slot.peers.push(peer.0);
    }

    pub(super) fn demand(&mut self, at: (u32, u32)) {
        self.slot(at).demanded = true;
    }

    fn slot(&mut self, at: (u32, u32)) -> &mut Slot {
        self.0.entry(at).or_insert(Slot {
            asked: Asked::Refused,
            peers: Vec::new(),
            demanded: false,
        })
    }

    /// Records `peer`'s answer for the slot. Returns whether it had been asked.
    pub(super) fn answer(&mut self, at: (u32, u32), peer: Session, pending: bool) -> bool {
        let Some(slot) = self.0.get_mut(&at) else {
            return false;
        };
        let asked = matches!(slot.asked, Asked::Waiting { peer: other, .. } if other == peer);
        if asked {
            slot.asked = if pending {
                Asked::Pending { peer }
            } else {
                Asked::Refused
            };
        }
        asked
    }

    /// The peer that may still push the slot.
    pub(super) fn subscribed(&self, at: (u32, u32)) -> Option<Session> {
        match self.0.get(&at)?.asked {
            Asked::Waiting { peer, .. } | Asked::Pending { peer } => Some(peer),
            Asked::Refused => None,
        }
    }

    /// Stops waiting for the slot's peer. Returns that peer.
    pub(super) fn cancel(&mut self, at: (u32, u32)) -> Option<Session> {
        let peer = self.subscribed(at)?;
        self.slot(at).asked = Asked::Refused;
        Some(peer)
    }

    /// When the first unanswered `Ask` counts as a refusal.
    pub(super) fn next_deadline(&self) -> Option<Instant> {
        let waits = self.0.values().filter_map(|slot| match slot.asked {
            Asked::Waiting { until, .. } => Some(until),
            _ => None,
        });
        waits.min()
    }

    /// Refuses each slot that waits past `now`, or on the session that ended.
    /// Returns their stripes, in order.
    pub(super) fn refuse(&mut self, now: Instant, ended: Option<Session>) -> Vec<u32> {
        let mut stripes = Vec::new();
        for (&(stripe, _), slot) in &mut self.0 {
            let refused = match slot.asked {
                Asked::Waiting { peer, until } => until <= now || Some(peer) == ended,
                Asked::Pending { peer } => Some(peer) == ended,
                Asked::Refused => false,
            };
            if refused {
                slot.asked = Asked::Refused;
                if stripes.last() != Some(&stripe) {
                    stripes.push(stripe);
                }
            }
        }
        stripes
    }
}

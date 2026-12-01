//! The retained-path lease registry, ported from zakura-state's
//! `RetainedPathLeaseRegistry`.
//!
//! The port keeps production's capacity classes, refusals, idle sweep and
//! continuation cache. It differs in three ways. Maps are `BTreeMap`s, so
//! sweeps and evictions run in a deterministic order. Time is
//! `zakura_rt::time::Instant`, which is virtual inside a run. And there are no
//! reservations: production reserves a slot before it resolves the path, but
//! here an acquire runs atomically at its completion (the contract's
//! excluded-histories rule), so a reservation never outlives one acquire and
//! no other operation can see it.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use zakura_chain::block;
use zakura_header_chain::{Frontier, HeaderWorkAuthority, SourceId};
use zakura_node_services::header_chain::{AcquirePathReply, ServingCapacitySignal};

use super::{
    evidence::{
        CapacityClass, ClassWaiters, ContinuationState, LeaseFact, LeaseKey, LeaseState,
        OwnerState, PathPosition, RetentionEnd, SignalClass, Waiter,
    },
    Release,
};
use zakura_rt::time::Instant;

/// Most leases held at once, zakura-state's `MAX_RETAINED_PATH_LEASES`.
pub const MAX_RETAINED_PATH_LEASES: usize = zakura_header_chain::MAX_STAGED_TARGETS_V1;

/// Most cached continuations one peer keeps, zakura-state's
/// `MAX_PEER_CONTINUATIONS`: one per header sync subscription a session may
/// hold at once.
pub const MAX_PEER_CONTINUATIONS: usize = 2;

/// How long a lease lives without a read, zakura-state's
/// `RETAINED_PATH_LEASE_IDLE`.
pub const RETAINED_PATH_LEASE_IDLE: Duration = Duration::from_secs(30);

pub use crate::full_state::MAX_HEADER_SYNC_HEIGHT_RANGE;

/// Which slots a lease may use. Ordinary leases use all but one slot. A
/// path short enough for one page may also use the last, reserve slot.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(super) enum Capacity {
    General,
    Bounded,
}

impl Capacity {
    /// `Bounded` if the path from `ancestor` to `target` fits one page.
    pub(super) fn for_range(ancestor: Frontier, target: Frontier) -> Self {
        let count = target.height.0.saturating_sub(ancestor.height.0);
        if count <= MAX_HEADER_SYNC_HEIGHT_RANGE {
            Capacity::Bounded
        } else {
            Capacity::General
        }
    }

    /// How many slots the class may fill.
    fn limit(self) -> usize {
        match self {
            Capacity::General => MAX_RETAINED_PATH_LEASES.saturating_sub(1),
            Capacity::Bounded => MAX_RETAINED_PATH_LEASES,
        }
    }
}

/// Where a lease's next page starts. Finality never leaves the genesis
/// anchor, so production's finalized position never arises.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(super) enum Position {
    /// The next page starts at `retained_path[next]`.
    Retained { next: usize },
    /// Every header has been served.
    Complete,
}

impl Position {
    /// This position as evidence reports it.
    fn evidence(self) -> PathPosition {
        match self {
            // usize always fits in u64 on supported targets.
            Position::Retained { next } => PathPosition::Retained { next: next as u64 },
            Position::Complete => PathPosition::Complete,
        }
    }
}

/// One peer's lease, or a consumed lease kept for continuation.
#[derive(Clone, Debug)]
pub(super) struct Cursor {
    capacity_signal: Option<ServingCapacitySignal>,
    pub(super) lease_id: u64,
    pub(super) session_id: u64,
    pub(super) target: Frontier,
    pub(super) scope: HeaderWorkAuthority,
    pub(super) position: Position,
    /// The last header served, or the common ancestor before any page.
    pub(super) last_frontier: Frontier,
    /// Hashes above the common ancestor, parent first.
    pub(super) retained_path: Arc<[block::Hash]>,
    idle_deadline: Instant,
    pub(super) capacity: Capacity,
    /// The controlled transaction that created the lease, if one did.
    leased_txn: Option<u64>,
}

impl Cursor {
    /// Panics unless the position matches the last frontier and the target:
    /// a retained cursor's next hash exists and the hashes left reach the
    /// target, and a complete cursor's last frontier is the target.
    fn assert_position(&self) {
        let left =
            u64::from(self.target.height.0).checked_sub(u64::from(self.last_frontier.height.0));
        match self.position {
            Position::Retained { next } => assert!(
                next < self.retained_path.len()
                    // usize always fits in u64 on supported targets.
                    && left == Some((self.retained_path.len() - next) as u64),
                "lease {} is at {next} of {} hashes, {left:?} below its target",
                self.lease_id,
                self.retained_path.len()
            ),
            Position::Complete => assert_eq!(
                self.last_frontier, self.target,
                "complete lease {} stops short of its target",
                self.lease_id
            ),
        }
    }
}

/// What a new lease covers.
#[derive(Debug)]
pub(super) struct Spec {
    pub(super) session_id: u64,
    pub(super) target: Frontier,
    pub(super) common_ancestor: Frontier,
    pub(super) scope: HeaderWorkAuthority,
    pub(super) position: Position,
    pub(super) retained_path: Arc<[block::Hash]>,
    pub(super) capacity: Capacity,
    /// The controlled transaction creating the lease, if one is.
    pub(super) leased_txn: Option<u64>,
    /// Retained headers the acquisition walked, as state's
    /// `RetainedPathLease::walked`.
    pub(super) walked: u32,
}

/// A lease that ended, and why.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct LeaseEnd {
    /// The peer that held it.
    pub peer: SourceId,
    /// Its lease ID.
    pub lease_id: u64,
    /// The event that ended it.
    pub release: Release,
}

impl LeaseEnd {
    /// The capability end `fact` records, if it records one.
    pub fn of(fact: &LeaseFact) -> Option<Self> {
        match fact {
            LeaseFact::CapabilityEnded { lease, release } => Some(LeaseEnd {
                peer: lease.peer,
                lease_id: lease.lease_id,
                release: *release,
            }),
            _ => None,
        }
    }
}

/// What registry changes leave to do once the registry's lock is released:
/// the facts they recorded, in order, and the capacity signals to fire.
/// Firing or dropping a signal is a scheduling point in a simulator run,
/// and a task suspended there with the lock held would leave the run unable
/// to take it, so signals never fire under the lock.
#[must_use = "the capacity signals must fire"]
#[derive(Debug, Default)]
pub(crate) struct Effects {
    facts: Vec<LeaseFact>,
    signals: Vec<ServingCapacitySignal>,
}

impl Effects {
    /// The facts recorded, in order.
    pub(crate) fn facts(&self) -> &[LeaseFact] {
        &self.facts
    }

    /// Fires the capacity signals in the order the registry released them,
    /// and returns the facts. Call it with no lock held.
    pub(crate) fn fire(self) -> Vec<LeaseFact> {
        for signal in self.signals {
            signal.release();
        }
        self.facts
    }
}

/// Every live lease, at most one per peer, and the continuation cache.
#[derive(Debug, Default)]
pub(super) struct Registry {
    next_lease_id: u64,
    by_peer: BTreeMap<SourceId, Cursor>,
    general_capacity: Option<ServingCapacitySignal>,
    fallback_capacity: Option<ServingCapacitySignal>,
    /// Consumed cursors kept so a subscription's next page needs no new
    /// walk, by the lease each came from. They hold no capacity.
    continuations: BTreeMap<LeaseKey, Cursor>,
    /// How many acquires continued from a cached cursor.
    continuation_hits: u64,
    /// What changes since the last [`Registry::take_effects`] left to do.
    effects: Effects,
}

impl Registry {
    /// Ends every lease past its idle deadline, whoever holds it.
    fn expire(&mut self, now: Instant) {
        let expired: Vec<_> = self
            .by_peer
            .iter()
            .filter_map(|(peer, cursor)| (cursor.idle_deadline <= now).then_some(*peer))
            .collect();
        for peer in expired {
            self.end_with_capability(peer, Release::LeaseIdleExpired);
        }
    }

    /// The key of `peer`'s lease `cursor`.
    fn key(peer: SourceId, cursor: &Cursor) -> LeaseKey {
        LeaseKey {
            peer,
            session_id: cursor.session_id,
            lease_id: cursor.lease_id,
        }
    }

    /// Ends `peer`'s lease with `release` and its retained path with it.
    fn end_with_capability(&mut self, peer: SourceId, release: Release) {
        if let Some(cursor) = self.remove_peer(peer, release) {
            self.effects.facts.push(LeaseFact::RetentionEnded {
                lease: Self::key(peer, &cursor),
                why: RetentionEnd::WithCapability,
            });
        }
    }

    /// Removes `peer`'s lease, records why, and queues its signal and any
    /// capacity waiters' to fire. The caller records what happens to the
    /// retained path.
    fn remove_peer(&mut self, peer: SourceId, release: Release) -> Option<Cursor> {
        let mut cursor = self.by_peer.remove(&peer)?;
        let lease = Self::key(peer, &cursor);
        self.effects
            .facts
            .push(LeaseFact::CapabilityEnded { lease, release });
        if let Some(signal) = cursor.capacity_signal.take() {
            self.effects
                .facts
                .push(LeaseFact::WaiterFired(Waiter::Peer(lease)));
            self.effects.signals.push(signal);
        }
        self.notify_capacity();
        Some(cursor)
    }

    /// Counts leases admitted to ordinary capacity.
    fn general_count(&self) -> usize {
        self.by_peer
            .values()
            .filter(|cursor| cursor.capacity == Capacity::General)
            .count()
    }

    /// Queues each class's waiting signal to fire once the class has room.
    fn notify_capacity(&mut self) {
        if self.general_count() < Capacity::General.limit() {
            if let Some(signal) = self.general_capacity.take() {
                self.effects
                    .facts
                    .push(LeaseFact::WaiterFired(Waiter::General));
                self.effects.signals.push(signal);
            }
        }
        if self.by_peer.len() < Capacity::Bounded.limit() {
            if let Some(signal) = self.fallback_capacity.take() {
                self.effects
                    .facts
                    .push(LeaseFact::WaiterFired(Waiter::Fallback));
                self.effects.signals.push(signal);
            }
        }
    }

    /// Sweeps expired leases, then admits `peer` to a class, as
    /// `RetainedPathLeaseRegistry::reserve` does. A peer that already holds a
    /// lease, or a full class, gets `CapacityBusy` with the signal it waits
    /// on.
    pub(super) fn admit(
        &mut self,
        peer: SourceId,
        now: Instant,
        capacity: Capacity,
    ) -> Result<Capacity, AcquirePathReply> {
        self.expire(now);
        if let Some(cursor) = self.by_peer.get_mut(&peer) {
            if cursor.capacity_signal.is_none() {
                let lease = Self::key(peer, cursor);
                self.effects
                    .facts
                    .push(LeaseFact::WaiterSet(Waiter::Peer(lease)));
            }
            let cursor = self
                .by_peer
                .get_mut(&peer)
                .expect("the lease was found above");
            return Err(AcquirePathReply::CapacityBusy(
                cursor.capacity_signal.get_or_insert_default().clone(),
            ));
        }
        if self.general_count() < Capacity::General.limit() {
            return Ok(Capacity::General);
        }
        if capacity == Capacity::Bounded && self.by_peer.len() < Capacity::Bounded.limit() {
            return Ok(Capacity::Bounded);
        }
        let (signal, waiter) = match capacity {
            Capacity::General => (&mut self.general_capacity, Waiter::General),
            Capacity::Bounded => (&mut self.fallback_capacity, Waiter::Fallback),
        };
        if signal.is_none() {
            self.effects.facts.push(LeaseFact::WaiterSet(waiter));
        }
        Err(AcquirePathReply::CapacityBusy(
            signal.get_or_insert_default().clone(),
        ))
    }

    /// Which of the registry's signals `signal` is, for a refusal of `peer`.
    /// `None` if it's none of them.
    pub(super) fn signal_class(
        &self,
        peer: SourceId,
        signal: &ServingCapacitySignal,
    ) -> Option<SignalClass> {
        let held = |slot: &Option<ServingCapacitySignal>| slot.as_ref() == Some(signal);
        if self
            .by_peer
            .get(&peer)
            .is_some_and(|cursor| held(&cursor.capacity_signal))
        {
            Some(SignalClass::Peer)
        } else if held(&self.general_capacity) {
            Some(SignalClass::General)
        } else if held(&self.fallback_capacity) {
            Some(SignalClass::Fallback)
        } else {
            None
        }
    }

    /// The refusal for a reserve admission whose path needs an ordinary
    /// slot, as `reject_beyond_reserve` gives it.
    pub(super) fn beyond_reserve(&mut self) -> AcquirePathReply {
        if self.general_capacity.is_none() {
            self.effects
                .facts
                .push(LeaseFact::WaiterSet(Waiter::General));
        }
        let signal = self.general_capacity.get_or_insert_default().clone();
        self.notify_capacity();
        AcquirePathReply::CapacityBusy(signal)
    }

    /// Takes the continuation with the lowest lease ID among `peer`'s that
    /// `matches`, if any, and leaves the rest. A caller that then doesn't
    /// continue from it drops it, as production does, and calls
    /// [`Self::discard`].
    pub(super) fn take_continuation(
        &mut self,
        peer: SourceId,
        matches: impl Fn(&Cursor) -> bool,
    ) -> Option<(LeaseKey, Cursor)> {
        let key = self
            .continuations
            .iter()
            .filter(|(key, cursor)| key.peer == peer && matches(cursor))
            .min_by_key(|(key, _)| key.lease_id)
            .map(|(key, _)| *key)?;
        self.continuations.remove(&key).map(|cursor| (key, cursor))
    }

    /// Records that a taken continuation's path was dropped without
    /// continuing.
    pub(super) fn discard(&mut self, continuation: LeaseKey) {
        self.effects.facts.push(LeaseFact::RetentionEnded {
            lease: continuation,
            why: RetentionEnd::Discarded,
        });
    }

    /// Counts an acquire that continued from a cached cursor.
    pub(super) fn record_continuation(&mut self) {
        self.continuation_hits = self.continuation_hits.saturating_add(1);
    }

    /// Installs `peer`'s lease, as `commit_reservation` does. Returns its
    /// lease ID, or `None` if the ID counter ran out, which production
    /// answers with `Busy`.
    pub(super) fn commit(
        &mut self,
        peer: SourceId,
        spec: Spec,
        now: Instant,
        continued_from: Option<LeaseKey>,
    ) -> Option<u64> {
        let Some(lease_id) = self.next_lease_id.checked_add(1) else {
            if let Some(continuation) = continued_from {
                self.discard(continuation);
            }
            return None;
        };
        self.next_lease_id = lease_id;
        if let Some(continuation) = continued_from {
            self.effects.facts.push(LeaseFact::RetentionEnded {
                lease: continuation,
                why: RetentionEnd::Continued { into: lease_id },
            });
        }
        self.effects.facts.push(LeaseFact::Leased {
            lease: LeaseKey {
                peer,
                session_id: spec.session_id,
                lease_id,
            },
            scope: spec.scope,
            target: spec.target,
            common_ancestor: spec.common_ancestor,
            position: spec.position.evidence(),
            capacity: match spec.capacity {
                Capacity::General => CapacityClass::General,
                Capacity::Bounded => CapacityClass::Bounded,
            },
            continued_from: continued_from.map(|continuation| continuation.lease_id),
        });
        self.by_peer.insert(
            peer,
            Cursor {
                capacity_signal: None,
                lease_id,
                session_id: spec.session_id,
                target: spec.target,
                scope: spec.scope,
                position: spec.position,
                last_frontier: spec.common_ancestor,
                retained_path: spec.retained_path,
                idle_deadline: now + RETAINED_PATH_LEASE_IDLE,
                capacity: spec.capacity,
                leased_txn: spec.leased_txn,
            },
        );
        Some(lease_id)
    }

    /// Sweeps expired leases, then returns `peer`'s lease if it matches.
    pub(super) fn get(
        &mut self,
        peer: SourceId,
        session_id: u64,
        lease_id: u64,
        now: Instant,
    ) -> Option<Cursor> {
        self.expire(now);
        let cursor = self.by_peer.get(&peer)?;
        (cursor.session_id == session_id && cursor.lease_id == lease_id).then(|| cursor.clone())
    }

    /// Consumes `peer`'s lease after a page that ended at `last_frontier`, as
    /// `finish_page` does. An unfinished cursor moves to the continuation
    /// cache. If `peer` already holds [`MAX_PEER_CONTINUATIONS`], the cache
    /// evicts the lowest lease ID among them, and otherwise, when full, its
    /// lowest lease ID. Returns `false` if the lease changed or expired, so
    /// the page isn't served.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn finish_page(
        &mut self,
        peer: SourceId,
        session_id: u64,
        lease_id: u64,
        expected_after: Frontier,
        position: Position,
        last_frontier: Frontier,
        now: Instant,
    ) -> bool {
        if self
            .by_peer
            .get(&peer)
            .is_some_and(|cursor| cursor.idle_deadline <= now)
        {
            self.end_with_capability(peer, Release::LeaseIdleExpired);
            return false;
        }
        let Some(cursor) = self.by_peer.get_mut(&peer) else {
            return false;
        };
        if cursor.session_id != session_id
            || cursor.lease_id != lease_id
            || cursor.last_frontier != expected_after
        {
            return false;
        }
        cursor.position = position;
        cursor.last_frontier = last_frontier;
        let cursor = self
            .remove_peer(peer, Release::LeaseConsumedByRead)
            .expect("the lease was checked above");
        let lease = Self::key(peer, &cursor);
        if cursor.position == Position::Complete {
            self.effects.facts.push(LeaseFact::RetentionEnded {
                lease,
                why: RetentionEnd::WithCapability,
            });
        } else {
            let peer_full = self
                .continuations
                .keys()
                .filter(|cached| cached.peer == peer)
                .count()
                >= MAX_PEER_CONTINUATIONS;
            if peer_full || self.continuations.len() >= MAX_RETAINED_PATH_LEASES {
                let oldest = *self
                    .continuations
                    .keys()
                    .filter(|cached| !peer_full || cached.peer == peer)
                    .min_by_key(|cached| cached.lease_id)
                    .expect("a full continuation cache is nonempty");
                self.continuations.remove(&oldest);
                self.effects.facts.push(LeaseFact::RetentionEnded {
                    lease: oldest,
                    why: RetentionEnd::Evicted,
                });
            }
            self.effects.facts.push(LeaseFact::RetentionCached {
                lease,
                last_frontier: cursor.last_frontier,
                position: cursor.position.evidence(),
            });
            self.continuations.insert(lease, cursor);
        }
        true
    }

    /// Ends `peer`'s lease with `release` if session, lease and scope all
    /// match. Returns whether it did.
    pub(super) fn release(
        &mut self,
        peer: SourceId,
        session_id: u64,
        lease_id: u64,
        scope: HeaderWorkAuthority,
        release: Release,
    ) -> bool {
        let matches = self.by_peer.get(&peer).is_some_and(|cursor| {
            cursor.session_id == session_id && cursor.lease_id == lease_id && cursor.scope == scope
        });
        if matches {
            self.end_with_capability(peer, release);
        }
        matches
    }

    /// Ends every lease and drops the continuation cache, as service
    /// shutdown does.
    pub(super) fn shut_down(&mut self) {
        let peers: Vec<_> = self.by_peer.keys().copied().collect();
        for peer in peers {
            self.end_with_capability(peer, Release::Shutdown);
        }
        for lease in std::mem::take(&mut self.continuations).into_keys() {
            self.effects.facts.push(LeaseFact::RetentionEnded {
                lease,
                why: RetentionEnd::ShutdownCleared,
            });
        }
    }

    /// What the changes since the last call left to do.
    pub(super) fn take_effects(&mut self) -> Effects {
        std::mem::take(&mut self.effects)
    }

    /// Feeds the live leases and the continuation cache to `out`, in key
    /// order, for a state digest. Idle deadlines are left out, since an
    /// `Instant`'s value depends on the process.
    pub(super) fn digest_into(&self, out: &mut impl FnMut(&[u8])) {
        out(&self.next_lease_id.to_le_bytes());
        out(&self.continuation_hits.to_le_bytes());
        let live: Vec<_> = self.by_peer.iter().map(|(peer, c)| (*peer, c)).collect();
        let cached: Vec<_> = self
            .continuations
            .iter()
            .map(|(k, c)| (k.peer, c))
            .collect();
        for (tag, cursors) in [(b'L', live), (b'C', cached)] {
            out(&[tag]);
            // usize always fits in u64 on supported targets.
            out(&(cursors.len() as u64).to_le_bytes());
            for (peer, cursor) in cursors {
                out(&peer.digest());
                out(format!(
                    "{:?}",
                    (
                        cursor.lease_id,
                        cursor.session_id,
                        cursor.target,
                        cursor.scope,
                        cursor.position,
                        cursor.last_frontier,
                        cursor.capacity,
                        &cursor.retained_path,
                    )
                )
                .as_bytes());
            }
        }
    }

    /// Fills the registry's part of `state`: the live leases, the cached
    /// continuations, the class waiters and the counters.
    pub(super) fn fill(&self, state: &mut OwnerState) {
        let projected = |peer: &SourceId, cursor: &Cursor| {
            (
                Self::key(*peer, cursor),
                cursor.scope,
                cursor.target,
                cursor.last_frontier,
            )
        };
        state.leases = self
            .by_peer
            .iter()
            .map(|(peer, cursor)| {
                let (lease, scope, target, last_frontier) = projected(peer, cursor);
                LeaseState {
                    lease,
                    scope,
                    target,
                    last_frontier,
                    position: cursor.position.evidence(),
                    capacity: match cursor.capacity {
                        Capacity::General => CapacityClass::General,
                        Capacity::Bounded => CapacityClass::Bounded,
                    },
                    waiter: cursor.capacity_signal.is_some(),
                    leased_txn: cursor.leased_txn,
                }
            })
            .collect();
        state.continuations = self
            .continuations
            .iter()
            .map(|(key, cursor)| {
                let (lease, scope, target, last_frontier) = projected(&key.peer, cursor);
                ContinuationState {
                    lease,
                    scope,
                    target,
                    last_frontier,
                    position: cursor.position.evidence(),
                    // usize always fits in u64 on supported targets.
                    retained: cursor.retained_path.len() as u64,
                }
            })
            .collect();
        state.class_waiters = ClassWaiters {
            general: self.general_capacity.is_some(),
            fallback: self.fallback_capacity.is_some(),
        };
        state.last_lease_id = self.next_lease_id;
        state.continuation_hits = self.continuation_hits;
    }

    /// Whether the registry has never held anything: no lease issued, no
    /// continuation, no waiter and no hit.
    pub(super) fn is_pristine(&self) -> bool {
        self.next_lease_id == 0
            && self.by_peer.is_empty()
            && self.continuations.is_empty()
            && self.general_capacity.is_none()
            && self.fallback_capacity.is_none()
            && self.continuation_hits == 0
    }

    /// How many leases are live.
    pub(super) fn live(&self) -> usize {
        self.by_peer.len()
    }

    /// The peer of each cached continuation, in peer order. A peer with two
    /// appears twice.
    pub(super) fn continued(&self) -> Vec<SourceId> {
        self.continuations.keys().map(|key| key.peer).collect()
    }

    /// How many acquires continued from a cached cursor.
    pub(super) fn continuation_hits(&self) -> u64 {
        self.continuation_hits
    }

    /// Panics unless the registry keeps its invariants:
    /// - at most [`MAX_RETAINED_PATH_LEASES`] live leases, of which all but
    ///   one slot may be ordinary, and at most as many cached paths;
    /// - a peer holds at most [`MAX_PEER_CONTINUATIONS`] cached paths;
    /// - every lease ID was issued, once;
    /// - a lease in the reserve class has a path of at most one page;
    /// - a cursor's position matches its last frontier and its target, and a
    ///   cached path has headers left;
    /// - a class waiter waits only while its class is full, since a slot
    ///   that frees fires it at once.
    pub(super) fn assert_invariants(&self) {
        assert!(
            self.by_peer.len() <= Capacity::Bounded.limit()
                && self.general_count() <= Capacity::General.limit(),
            "{} leases, {} ordinary",
            self.by_peer.len(),
            self.general_count()
        );
        assert!(
            self.continuations.len() <= MAX_RETAINED_PATH_LEASES,
            "{} cached paths",
            self.continuations.len()
        );
        let mut ids = std::collections::BTreeSet::new();
        let cached = self.continuations.iter().map(|(key, c)| (&key.peer, c));
        for (peer, cursor) in self.by_peer.iter().chain(cached) {
            assert!(
                (1..=self.next_lease_id).contains(&cursor.lease_id) && ids.insert(cursor.lease_id),
                "lease {} of {peer:?} wasn't issued once",
                cursor.lease_id
            );
            cursor.assert_position();
        }
        for (peer, cursor) in &self.by_peer {
            if cursor.capacity == Capacity::Bounded {
                assert_eq!(
                    Capacity::for_range(cursor.last_frontier, cursor.target),
                    Capacity::Bounded,
                    "a reserve lease of {peer:?} spans more than a page"
                );
            }
        }
        for (key, cursor) in &self.continuations {
            let peer = key.peer;
            assert!(
                matches!(cursor.position, Position::Retained { .. }),
                "the cached path of {peer:?} has no header left"
            );
            let held = self.continuations.keys().filter(|k| k.peer == peer).count();
            assert!(
                held <= MAX_PEER_CONTINUATIONS,
                "{peer:?} holds {held} cached paths"
            );
        }
        assert!(
            self.general_capacity.is_none() || self.general_count() >= Capacity::General.limit(),
            "the ordinary waiter waits while an ordinary slot is free"
        );
        assert!(
            self.fallback_capacity.is_none() || self.by_peer.len() >= Capacity::Bounded.limit(),
            "the reserve waiter waits while a slot is free"
        );
    }
}

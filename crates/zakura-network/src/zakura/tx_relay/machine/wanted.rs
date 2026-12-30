//! `WantedIds`: the node-wide table of ids this node wants.
//!
//! An entry is shared state about one id: its claim, how many pending sets
//! hold it, its timing, and which peers tried it in this generation. It
//! holds no peer's announced size and not who announced it. Those live in
//! each peer routine. The table also holds the pool's `NoRoom` backoff and
//! the line of sessions that wait for room, which are shared too.
//!
//! Every change to an entry that can change how a holder files it goes on a
//! bounded ring. Each routine reads the ring from its own cursor at each step
//! and files the ids it holds again. A routine that fell behind the ring files
//! every id it holds again. Only a change that lets a holder claim an id wakes
//! the holders. A claim or a decision gives them nothing to do at once.

use std::{
    collections::{BTreeMap, VecDeque},
    time::Duration,
};

use zakura_chain::transaction::UnminedTxId;
use zakura_rt::collections::HashMap;

use super::{
    EntryGen, PeerKey, SessionId, Time, NO_ROOM_FIRST, NO_ROOM_MAX, RETRY_FIRST, RETRY_MAX,
    TRIED_PER_ENTRY,
};

/// Changed ids the ring keeps. A routine further behind files every id it
/// holds again (*provisional*).
pub(crate) const RING_CAP: usize = 4_096;

/// One wanted id.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Entry {
    /// Which life of the id this is. An id that leaves and comes back gets a
    /// new generation, so a stale reference never changes a newer entry.
    pub(crate) generation: EntryGen,
    /// The session fetching it, from its reserve call to its verdict.
    pub(crate) claim: Option<SessionId>,
    /// How many pending sets hold it. A number, not a list.
    pub(crate) holders: usize,
    /// Sessions that held this generation. Collisions and former holders
    /// can cause extra wakes. Clearing a shared bit could lose a wake.
    holder_bits: u64,
    /// When the first announcement of this generation arrived.
    pub(crate) first_seen: Time,
    /// Nobody claims it before this.
    pub(crate) retry_at: Time,
    /// The last retry delay, which doubles on each retry.
    pub(crate) retry_delay: Option<Duration>,
    /// When its last claim ended without a decision, other than by a
    /// `NoRoom` answer. It is ready to claim again only from then, so an id
    /// whose attempts keep ending undecided, however they end, queues
    /// behind work that was already waiting.
    pub(crate) requeued_at: Option<Time>,
    /// Its place among entries ready at the same time: set when the entry
    /// is made and moved to the back on every undecided end of a claim
    /// other than `NoRoom`, as `requeued_at` is.
    pub(crate) order: u64,
    /// Its retry delay waits for another caller, such as the legacy
    /// adapter, that the pool said is fetching it. If that caller's attempt
    /// ends, the pool logs it as refused, and the delay ends at once.
    pub(crate) waits_for_other: bool,
    /// The peers that tried this generation, oldest first: they answered
    /// `NotFound`, missed the deadline, ended a session with the claim out,
    /// or supplied a body the pool rejected without settling the id. None is
    /// asked for it again while the entry lives. Past [`TRIED_PER_ENTRY`]
    /// only a peer with no session is forgotten, so the set holds at most
    /// one more than the larger of that cap and the most peers connected at
    /// once. A list, not a set: it is short, and an empty one costs
    /// nothing.
    pub(crate) tried: Vec<PeerKey>,
}

/// The pool answered `NoRoom`. Until it shows room, a session reserves only
/// with a [`Chance`].
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
struct Backoff {
    /// When one session may probe.
    until: Time,
    /// How long the next backoff lasts if the pool refuses the probe.
    next_delay: Duration,
    /// Names this backoff, so a stale probe answer changes nothing.
    generation: u64,
    /// The session with the probe.
    probe: Option<SessionId>,
}

/// Leave to make one reserve call while the pool is full.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) enum Chance {
    /// This node gave a slot back, which is room for one call.
    Slot,
    /// The backoff of this generation ended, and one call asks for room.
    Probe(u64),
}

/// Where a session that has an id to claim stands while the pool is full.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum Turn {
    /// It waits in line at this place.
    Waits(u64),
    /// Its turn came. Its next step uses the chance or passes it on.
    Called(Chance),
}

/// What a session that has an id to claim may do now.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) enum Admission {
    /// No backoff: reserve freely.
    Open,
    /// Its turn came: make one reserve call.
    Chance(Chance),
    /// Claim nothing now. The session waits in line.
    Closed,
}

/// The table.
#[derive(Clone, Debug, Default)]
pub(crate) struct WantedIds {
    entries: HashMap<UnminedTxId, Entry>,
    next_generation: u64,
    /// The next place in line to hand out.
    next_order: u64,
    backoff: Option<Backoff>,
    next_backoff: u64,
    /// The sessions that wait for a [`Chance`], first in line first. Only a
    /// backoff keeps anyone waiting.
    line: BTreeMap<u64, SessionId>,
    next_place: u64,
    /// Each session in line, and each one called that has not stepped yet.
    turns: HashMap<SessionId, Turn>,
    /// The sessions called since the IO last took them, which it wakes.
    called: Vec<SessionId>,
    /// Ids whose entry may have changed how a holder files it: claimed or
    /// released, re-timed, tried, decided or dropped, newest last. Routines
    /// read it with [`Self::changes_since`].
    ring: VecDeque<(UnminedTxId, u64)>,
    /// The ring position after its newest id.
    ring_end: u64,
    /// The holders of the ids freed since the IO last took these bits, which
    /// it wakes.
    freed_holders: u64,
}

/// What a routine reads from the ring.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Changes {
    /// The ids changed since the routine's cursor, oldest first. An id may
    /// repeat.
    Ids(Vec<UnminedTxId>),
    /// The ring no longer holds the cursor's position: every held id may
    /// have changed.
    Overrun,
}

impl WantedIds {
    /// The entry for `id`, if the node wants it.
    pub(crate) fn entry(&self, id: UnminedTxId) -> Option<&Entry> {
        self.entries.get(&id)
    }

    /// The entry for `id` if it is still `generation`.
    pub(crate) fn current(&self, id: UnminedTxId, generation: EntryGen) -> Option<&Entry> {
        self.entries
            .get(&id)
            .filter(|entry| entry.generation == generation)
    }

    /// How many ids the node wants.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    /// A pending set takes `id`. Makes a new entry and generation if there is
    /// none, and counts one more holder.
    pub(crate) fn hold(&mut self, id: UnminedTxId, session: SessionId, now: Time) -> EntryGen {
        let next = &mut self.next_generation;
        let order = &mut self.next_order;
        let entry = self.entries.entry(id).or_insert_with(|| {
            *next = next.saturating_add(1);
            Entry {
                generation: EntryGen(*next),
                claim: None,
                holders: 0,
                holder_bits: 0,
                first_seen: now,
                retry_at: now,
                retry_delay: None,
                requeued_at: None,
                waits_for_other: false,
                tried: Vec::new(),
                order: {
                    *order = order.saturating_add(1);
                    *order
                },
            }
        });
        entry.holders = entry.holders.saturating_add(1);
        entry.holder_bits |= session.wake_bit();
        entry.generation
    }

    /// A pending set gives `id` up: it tried it, or its session ended. An
    /// entry nobody holds or claims leaves the table.
    pub(crate) fn unhold(&mut self, id: UnminedTxId, generation: EntryGen) {
        let Some(entry) = self
            .entries
            .get_mut(&id)
            .filter(|entry| entry.generation == generation)
        else {
            return;
        };
        entry.holders = entry
            .holders
            .checked_sub(1)
            .expect("a pending reference counts as one holder");
        self.collect(id);
    }

    /// `session` claims `id`.
    ///
    /// # Panics
    ///
    /// If someone else holds the claim. Callers check first.
    pub(crate) fn claim(&mut self, id: UnminedTxId, generation: EntryGen, session: SessionId) {
        let entry = self
            .entries
            .get_mut(&id)
            .filter(|entry| entry.generation == generation)
            .expect("only a current entry is claimed");
        assert!(entry.claim.is_none(), "one claim per id");
        entry.claim = Some(session);
        entry.waits_for_other = false;
        self.note(id);
    }

    /// `session`'s claim on `id` ends because another caller is fetching
    /// it: as [`Self::release`] with a retry delay, which waits for that
    /// caller. See [`Entry::waits_for_other`].
    pub(crate) fn release_pending(
        &mut self,
        id: UnminedTxId,
        generation: EntryGen,
        session: SessionId,
        now: Time,
    ) {
        let claimed = self
            .entries
            .get(&id)
            .is_some_and(|entry| entry.generation == generation && entry.claim == Some(session));
        self.release(id, generation, session, now, true);
        if claimed {
            if let Some(entry) = self.entries.get_mut(&id) {
                entry.waits_for_other = true;
            }
        }
    }

    /// The pool logged `id` as refused: whoever else was fetching it gave
    /// up, or its body was turned away. An entry whose retry waits for that
    /// caller may be claimed at once.
    pub(crate) fn other_ended(&mut self, id: UnminedTxId, now: Time) {
        if let Some(entry) = self.entries.get_mut(&id) {
            if entry.waits_for_other && entry.claim.is_none() {
                entry.retry_at = entry.retry_at.min(now);
                entry.waits_for_other = false;
                self.note(id);
                self.wake_holders(id);
            }
        }
    }

    /// `session`'s claim on `id` ends without a decision, and the id goes to
    /// the back of the line. With `retry`, nobody claims it for a delay that
    /// doubles each time. A claim of another generation or session is left
    /// alone.
    pub(crate) fn release(
        &mut self,
        id: UnminedTxId,
        generation: EntryGen,
        session: SessionId,
        now: Time,
        retry: bool,
    ) {
        self.end_claim(id, generation, session, now, retry, true);
    }

    /// `session`'s claim on `id` ends because its peer's quarter of
    /// `Consumer::Tx` was full when the body arrived. Nothing about the id
    /// changed, so it keeps its place in line and waits no delay: another
    /// holder may claim it at once.
    pub(crate) fn release_busy(
        &mut self,
        id: UnminedTxId,
        generation: EntryGen,
        session: SessionId,
        now: Time,
    ) {
        self.end_claim(id, generation, session, now, false, false);
    }

    /// `session`'s claim on `id` ends because the pool had no room. The id
    /// keeps its place in line: the backoff, not the id, waits.
    pub(crate) fn release_no_room(
        &mut self,
        id: UnminedTxId,
        generation: EntryGen,
        session: SessionId,
        now: Time,
    ) {
        self.end_claim(id, generation, session, now, false, false);
    }

    /// Ends `session`'s claim on `id` in `generation`, requeueing the id
    /// and starting a retry delay as asked. See [`Self::release`].
    fn end_claim(
        &mut self,
        id: UnminedTxId,
        generation: EntryGen,
        session: SessionId,
        now: Time,
        retry: bool,
        requeue: bool,
    ) {
        let Some(entry) = self
            .entries
            .get_mut(&id)
            .filter(|entry| entry.generation == generation && entry.claim == Some(session))
        else {
            return;
        };
        entry.claim = None;
        if requeue {
            entry.requeued_at = Some(now);
            self.next_order = self.next_order.saturating_add(1);
            entry.order = self.next_order;
        }
        if retry {
            let delay = entry
                .retry_delay
                .map_or(RETRY_FIRST, |delay| delay.saturating_mul(2).min(RETRY_MAX));
            entry.retry_delay = Some(delay);
            entry.retry_at = now.saturating_add(delay);
        }
        self.note(id);
        self.wake_holders(id);
        self.collect(id);
    }

    /// `id` is decided in `generation`: in the pool, rejected, or mined. Its
    /// entry leaves, whoever holds it. Returns whether that generation was
    /// the current one.
    pub(crate) fn decide(&mut self, id: UnminedTxId, generation: EntryGen) -> bool {
        if self
            .entries
            .get(&id)
            .is_some_and(|entry| entry.generation == generation)
        {
            self.note(id);
            self.entries.remove(&id);
            true
        } else {
            false
        }
    }

    /// What `session`, which has an id to claim, may do now. During a backoff
    /// it joins the line unless it has a chance, which this takes. The first
    /// in line gets the probe once the backoff ends.
    pub(crate) fn admission(&mut self, session: SessionId, now: Time) -> Admission {
        let Some(backoff) = self.backoff else {
            self.turns.remove(&session);
            return Admission::Open;
        };
        if !self.turns.contains_key(&session) {
            self.next_place = self.next_place.saturating_add(1);
            self.line.insert(self.next_place, session);
            self.turns.insert(session, Turn::Waits(self.next_place));
        }
        if now >= backoff.until && backoff.probe.is_none() {
            self.call_next(Chance::Probe(backoff.generation));
        }
        match self.turns.get(&session) {
            Some(Turn::Called(chance)) => {
                let chance = *chance;
                self.turns.remove(&session);
                Admission::Chance(chance)
            }
            _ => Admission::Closed,
        }
    }

    /// `session` has nothing to claim, or ended. It leaves the line, and a
    /// chance it had goes to the next in line.
    pub(crate) fn leave(&mut self, session: SessionId) {
        match self.turns.remove(&session) {
            Some(Turn::Waits(place)) => {
                self.line.remove(&place);
            }
            Some(Turn::Called(chance)) => self.pass_on(chance),
            None => {}
        }
    }

    /// A call made with `chance` ended without an answer about room, or
    /// nobody made one. The next in line gets the chance.
    pub(crate) fn pass_on(&mut self, chance: Chance) {
        match chance {
            Chance::Slot => self.room(),
            Chance::Probe(generation) => {
                if let Some(backoff) = self.backoff_of(generation) {
                    backoff.probe = None;
                    self.call_next(chance);
                }
            }
        }
    }

    /// Gives `chance` to the first in line. Returns whether anyone waits.
    fn call_next(&mut self, chance: Chance) -> bool {
        let Some((_, session)) = self.line.pop_first() else {
            return false;
        };
        if let Chance::Probe(generation) = chance {
            if let Some(backoff) = self.backoff_of(generation) {
                backoff.probe = Some(session);
            }
        }
        self.turns.insert(session, Turn::Called(chance));
        self.called.push(session);
        true
    }

    /// The backoff, if it is still the one named `generation`.
    fn backoff_of(&mut self, generation: u64) -> Option<&mut Backoff> {
        self.backoff
            .as_mut()
            .filter(|backoff| backoff.generation == generation)
    }

    /// When `session` looks for room by itself, if it waits in line: when the
    /// backoff ends. While a probe is out it looks a first backoff later,
    /// since nobody tells it of the backoff the answer can start.
    pub(crate) fn looks_again(&self, session: SessionId, now: Time) -> Option<Time> {
        let waits = matches!(self.turns.get(&session), Some(Turn::Waits(_)));
        let until = self.backoff.filter(|_| waits)?.until;
        Some(if until > now {
            until
        } else {
            now.saturating_add(NO_ROOM_FIRST)
        })
    }

    /// The pool answered `NoRoom` to a call made with `chance`. If that was
    /// the probe, a longer backoff starts. Any other refusal starts a backoff
    /// only if there is none.
    ///
    /// Answers are not ordered across callers. A `NoRoom` the pool decided
    /// before this node gave a slot back can start a backoff after it, and
    /// that slot then waits for the probe, a first backoff later. The real
    /// routine has no way to order them better through the port.
    pub(crate) fn no_room(&mut self, now: Time, chance: Option<Chance>) {
        let delay = match (self.backoff, chance) {
            (None, _) => NO_ROOM_FIRST,
            (Some(backoff), Some(Chance::Probe(generation)))
                if backoff.generation == generation =>
            {
                backoff.next_delay
            }
            (Some(_), _) => return,
        };
        self.next_backoff = self.next_backoff.saturating_add(1);
        self.backoff = Some(Backoff {
            until: now.saturating_add(delay),
            next_delay: delay.saturating_mul(2).min(NO_ROOM_MAX),
            generation: self.next_backoff,
            probe: None,
        });
    }

    /// The pool granted a call made with `chance`. If that was the probe, the
    /// pool had room this node did not know of, so the next in line probes
    /// for more. Any grant shows that the pool moves, so the next probe comes
    /// within a first backoff.
    pub(crate) fn granted(&mut self, now: Time, chance: Option<Chance>) {
        let Some(backoff) = &mut self.backoff else {
            return;
        };
        backoff.until = backoff.until.min(now.saturating_add(NO_ROOM_FIRST));
        backoff.next_delay = NO_ROOM_FIRST;
        if chance == Some(Chance::Probe(backoff.generation)) {
            backoff.probe = None;
            if !self.call_next(Chance::Probe(self.next_backoff)) {
                self.backoff = None;
            }
        }
    }

    /// This node gave a slot back. The first in line gets it, and with nobody
    /// in line the backoff ends.
    pub(crate) fn room(&mut self) {
        if self.backoff.is_some() && !self.call_next(Chance::Slot) {
            self.backoff = None;
        }
    }

    /// The sessions called since the last take that have not used their
    /// chance yet.
    pub(crate) fn take_called(&mut self) -> Vec<SessionId> {
        let mut called = std::mem::take(&mut self.called);
        called.retain(|session| matches!(self.turns.get(session), Some(Turn::Called(_))));
        called
    }

    /// Drops `id`'s entry once nobody holds or claims it.
    fn collect(&mut self, id: UnminedTxId) {
        if self
            .entries
            .get(&id)
            .is_some_and(|entry| entry.holders == 0 && entry.claim.is_none())
        {
            self.note(id);
            self.entries.remove(&id);
        }
    }

    /// Puts `id` on the ring, dropping the oldest id past [`RING_CAP`].
    fn note(&mut self, id: UnminedTxId) {
        if self.ring.len() >= RING_CAP {
            self.ring.pop_front();
        }
        // Capture the holders before a decision removes this generation.
        // A shared bit adds work for an unrelated session but cannot hide a change.
        let holders = self
            .entries
            .get(&id)
            .map_or(u64::MAX, |entry| entry.holder_bits);
        self.ring.push_back((id, holders));
        self.ring_end = self.ring_end.saturating_add(1);
    }

    /// Wakes the sessions that hold `id`, one of which may claim it now.
    fn wake_holders(&mut self, id: UnminedTxId) {
        if let Some(entry) = self.entries.get(&id) {
            self.freed_holders |= entry.holder_bits;
        }
    }

    pub(crate) fn take_freed_holders(&mut self) -> u64 {
        std::mem::take(&mut self.freed_holders)
    }

    /// The ring position after its newest id, where a new reader starts.
    pub(crate) fn ring_end(&self) -> u64 {
        self.ring_end
    }

    /// The ids changed from ring position `cursor` on, and the position to
    /// read from next.
    pub(crate) fn changes_since(&self, cursor: u64, session: SessionId) -> (Changes, u64) {
        // Widening a length to u64 is lossless.
        let start = self.ring_end.saturating_sub(self.ring.len() as u64);
        if cursor < start {
            return (Changes::Overrun, self.ring_end);
        }
        let skip = usize::try_from(cursor - start).unwrap_or(usize::MAX);
        let mask = if option_env!("ZAKURA_PRIVATE_BLOCK_MB") == Some("256") {
            session.wake_bit()
        } else {
            u64::MAX
        };
        let ids = self
            .ring
            .iter()
            .skip(skip)
            .filter_map(|&(id, bits)| (bits & mask != 0).then_some(id))
            .collect();
        (Changes::Ids(ids), self.ring_end)
    }

    /// `peer` tried `id` in `generation`. Past [`TRIED_PER_ENTRY`] peers it
    /// forgets the oldest one for which `connected` is false, and none while
    /// every one is connected, so a peer can try an entry again only after
    /// it disconnected and that many others tried it. A try at an entry
    /// that already ended changes nothing.
    pub(crate) fn mark_tried(
        &mut self,
        id: UnminedTxId,
        generation: EntryGen,
        peer: PeerKey,
        connected: impl Fn(&PeerKey) -> bool,
    ) {
        let Some(entry) = self
            .entries
            .get_mut(&id)
            .filter(|entry| entry.generation == generation)
        else {
            return;
        };
        if entry.tried.contains(&peer) {
            return;
        }
        if entry.tried.len() >= TRIED_PER_ENTRY {
            if let Some(gone) = entry.tried.iter().position(|tried| !connected(tried)) {
                entry.tried.remove(gone);
            }
        }
        entry.tried.push(peer);
        // The peer's other references to the entry go when their routines
        // read this.
        self.note(id);
    }

    /// Whether `peer` tried `id` in `generation`.
    pub(crate) fn has_tried(&self, peer: PeerKey, id: UnminedTxId, generation: EntryGen) -> bool {
        self.current(id, generation)
            .is_some_and(|entry| entry.tried.contains(&peer))
    }
}

/// Read-only views for the machine's invariants.
#[cfg(test)]
impl WantedIds {
    /// Every entry.
    pub(crate) fn entries(&self) -> impl Iterator<Item = (&UnminedTxId, &Entry)> {
        self.entries.iter()
    }

    /// The session with the probe, and the probe's chance.
    pub(crate) fn probe(&self) -> Option<(SessionId, Chance)> {
        let backoff = self.backoff?;
        Some((backoff.probe?, Chance::Probe(backoff.generation)))
    }

    /// Whether `session` waits in line.
    pub(crate) fn waits(&self, session: SessionId) -> bool {
        matches!(self.turns.get(&session), Some(Turn::Waits(_)))
    }

    /// Checks the line between steps, once every called session stepped.
    pub(crate) fn check_line(&self, live: impl Fn(SessionId) -> bool) {
        for (session, turn) in &self.turns {
            let Turn::Waits(place) = turn else {
                panic!("relay/no-chance-left-unused");
            };
            assert_eq!(self.line.get(place), Some(session), "relay/line-index");
            assert!(live(*session), "relay/line-of-live-sessions");
        }
        assert_eq!(self.line.len(), self.turns.len(), "relay/line-index");
        assert!(
            self.line.is_empty() || self.backoff.is_some(),
            "relay/only-a-backoff-keeps-a-line"
        );
    }
}

#[test]
fn changes_reach_holders_after_decision_and_bit_collision() {
    let id = super::tests::ids(0..1)[0];
    let mut wanted = WantedIds::default();
    let first = SessionId(1);
    let generation = wanted.hold(id, first, Time::ZERO);
    wanted.hold(id, SessionId(2), Time::ZERO);
    let cursor = wanted.ring_end();
    assert!(wanted.decide(id, generation));
    for session in [first, SessionId(2), SessionId(65), SessionId(3)] {
        let (Changes::Ids(ids), end) = wanted.changes_since(cursor, session) else {
            panic!("unexpected overrun")
        };
        assert_eq!(end, cursor + 1);
        if session == SessionId(3) && option_env!("ZAKURA_PRIVATE_BLOCK_MB") == Some("256") {
            assert!(ids.is_empty());
        } else {
            assert_eq!(ids, [id]);
        }
    }
    for _ in 0..RING_CAP {
        wanted.note(id);
    }
    assert!(matches!(
        wanted.changes_since(cursor, first).0,
        Changes::Overrun
    ));
}

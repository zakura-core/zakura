//! `WantedIds`: the node-wide table of ids this node wants.
//!
//! An entry is shared state about one id: its claim, how many pending sets
//! hold it, its timing, and which peers tried it in this generation. It
//! holds no peer's announced size and not who announced it. Those live in
//! each peer routine. The table also holds the pool's `NoRoom` backoff and
//! its one probe permit, which are shared too, and which entries wait for
//! this node's memory. A wait compares each holder's announced size with
//! the entry's need, so one peer's unverified size holds back only the
//! holders that announced as much.
//!
//! Every change to an entry that can change how a holder files it goes on a
//! bounded ring. Each routine reads the ring from its own cursor and files
//! the ids it holds again. A routine that fell behind the ring files every
//! id it holds again.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    time::Duration,
};

use zakura_chain::transaction::UnminedTxId;
use zakura_rt::collections::HashMap;

use super::{
    body_lease, EntryGen, PeerKey, SessionId, Time, NO_ROOM_FIRST, NO_ROOM_MAX, RETRY_FIRST,
    RETRY_MAX, TRIED_PER_ENTRY,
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
    /// Where its body stands with this node's memory.
    pub(crate) memory: Memory,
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

/// Where an entry's body stands with this node's memory (`02 §5`).
///
/// Only a body that decoded proves its size, because its id matched. A body
/// refused before it decoded proves nothing: its size is what its peer
/// announced. So a refused size holds back only the holders whose next
/// bodies need as much, and a peer that announced an inflated size holds
/// back no holder that announced less.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub(crate) enum Memory {
    /// Memory is not what holds it back.
    #[default]
    Fine,
    /// A body's lease of `need` bytes found no `Consumer::Tx` memory: other
    /// consumers hold it if `contended`, and `Consumer::Tx`'s own leases if
    /// not. A holder whose next body needs less may still claim it. The
    /// others wait until `Consumer::Tx` can lease `need`. `decoded` is as in
    /// [`Self::lease`].
    Waiting {
        need: u64,
        decoded: u64,
        contended: bool,
    },
    /// `Consumer::Tx` could lease the bytes it waited for while other
    /// consumers held them. It stays so until a claim on it ends or a body
    /// of it goes to the pool. Until a session claims it, no body is on its
    /// way. See [`WantedIds::short_of_memory`]. `decoded` is as in
    /// [`Self::lease`].
    Refetching { decoded: u64 },
}

impl Memory {
    /// The bytes the next body of a holder whose peer announced `size`
    /// needs at its arrival: its wire bytes and the most they can decode to
    /// ([`body_lease`]), or all the decoded bytes of a body that decoded
    /// while the entry was short of memory, since every body of the id needs
    /// them.
    pub(crate) fn lease(self, size: u32) -> u64 {
        body_lease(size).max(self.decoded())
    }

    /// The decoded bytes of a body that decoded while the entry was short of
    /// memory, or 0.
    fn decoded(self) -> u64 {
        match self {
            Self::Fine => 0,
            Self::Waiting { decoded, .. } | Self::Refetching { decoded } => decoded,
        }
    }

    /// Whether it marks `Consumer::Tx` waiting: it waits for memory that
    /// other consumers hold, or `Consumer::Tx` could lease that memory and
    /// a body may be on its way. A wait on `Consumer::Tx`'s own leases marks
    /// nothing, since no other consumer's memory helps it (`02 §5`).
    pub(crate) fn marks(self) -> bool {
        matches!(
            self,
            Self::Waiting {
                contended: true,
                ..
            } | Self::Refetching { .. }
        )
    }

    /// Whether a holder whose peer announced `size` waits for memory, so it
    /// doesn't claim.
    pub(crate) fn blocks(self, size: u32) -> bool {
        match self {
            Self::Waiting { need, .. } => self.lease(size) >= need,
            Self::Fine | Self::Refetching { .. } => false,
        }
    }
}

/// The pool answered `NoRoom`, so nobody claims until `until`. After that
/// one session at a time holds the probe permit and may reserve.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
struct Backoff {
    until: Time,
    delay: Duration,
    /// Names this backoff, so a stale probe answer changes nothing.
    generation: u64,
    /// The session whose reserve call is the probe.
    probe: Option<SessionId>,
}

/// What the probe permit allows a session now.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) enum Admission {
    /// No backoff: reserve freely.
    Open,
    /// The backoff ended and nobody probes: this session may take the
    /// permit, for the backoff with this generation.
    Probe(u64),
    /// Claim nothing now.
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
    /// Ids whose entry may have changed how a holder files it: claimed or
    /// released, re-timed, tried, decided or dropped, newest last. Routines
    /// read it with [`Self::changes_since`].
    ring: VecDeque<UnminedTxId>,
    /// The ring position after its newest id.
    ring_end: u64,
    /// Counts the times claims opened up: a backoff cleared, or its probe
    /// permit came free. Any holder may claim again after one, and no id
    /// goes on the ring for it, so the IO wakes every routine.
    openings: u64,
    /// Entries whose memory marks `Consumer::Tx` waiting. See
    /// [`Memory::marks`].
    short: usize,
    /// Entries in [`Memory::Refetching`] that no session claims.
    unclaimed_refetches: usize,
    /// The sessions that may claim and haven't stepped since the last wake
    /// moved entries to [`Memory::Refetching`].
    unstepped: BTreeSet<SessionId>,
    /// How many entries wait for memory with each need, in bytes, smallest
    /// first. See [`Memory::Waiting`].
    waiting: BTreeMap<u64, usize>,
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
    pub(crate) fn hold(&mut self, id: UnminedTxId, now: Time) -> EntryGen {
        let next = &mut self.next_generation;
        let order = &mut self.next_order;
        let entry = self.entries.entry(id).or_insert_with(|| {
            *next = next.saturating_add(1);
            Entry {
                generation: EntryGen(*next),
                claim: None,
                holders: 0,
                first_seen: now,
                retry_at: now,
                retry_delay: None,
                requeued_at: None,
                waits_for_other: false,
                memory: Memory::Fine,
                tried: Vec::new(),
                order: {
                    *order = order.saturating_add(1);
                    *order
                },
            }
        });
        entry.holders = entry.holders.saturating_add(1);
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
        if matches!(entry.memory, Memory::Refetching { .. }) {
            self.unclaimed_refetches -= 1;
        }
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

    /// `session`'s claim on `id` ends because `Consumer::Tx` could not lease
    /// the `bytes` its body needs: other consumers hold them if `contended`,
    /// and `Consumer::Tx`'s own leases if not. The id keeps its place in
    /// line, and no holder whose next body needs as much claims it until
    /// [`Self::memory_freed`] finds room for `bytes`.
    ///
    /// With `decoded`, the body decoded, so every body of `id` needs
    /// `bytes`. Otherwise `bytes` holds back only the holders that announced
    /// as much, and a body that decoded before still needs all of its
    /// decoded bytes.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn release_short(
        &mut self,
        id: UnminedTxId,
        generation: EntryGen,
        session: SessionId,
        now: Time,
        bytes: u64,
        decoded: bool,
        contended: bool,
    ) {
        let Some(entry) = self
            .entries
            .get_mut(&id)
            .filter(|entry| entry.generation == generation && entry.claim == Some(session))
        else {
            return;
        };
        let decoded = if decoded {
            bytes
        } else {
            entry.memory.decoded()
        };
        let short = Memory::Waiting {
            need: bytes.max(decoded),
            decoded,
            contended,
        };
        let was = std::mem::replace(&mut entry.memory, short);
        self.recount(was, short, true);
        self.end_claim(id, generation, session, now, false, false);
    }

    /// Memory freed for waiting entries' bodies. Each entry whose need
    /// `fits` may be claimed again where it stood in line. One that waited
    /// for other consumers' memory stays [`Memory::Refetching`] until a claim
    /// on it ends or a body of it is submitted. One that waited for
    /// `Consumer::Tx`'s own leases marks nothing, so it is [`Memory::Fine`]
    /// again: its next body leases what its arrival gives, and grows to its
    /// decoded bytes after the decode. The others keep waiting. `claimers`
    /// are the sessions that may claim, each of which looks at the woken
    /// entries in its next step.
    ///
    /// The wake keeps no memory for the entries it moves. Each body's lease
    /// decides at its arrival, so an entry that no session can fetch, or
    /// whose peer withholds its body, holds no other entry back. A body that
    /// arrives after the room is gone waits again.
    ///
    /// `fits` is asked about each need, smallest first, until it says no.
    /// A pool's room fits every need up to some size, so the needs past the
    /// first that doesn't fit don't fit either.
    pub(crate) fn memory_freed(
        &mut self,
        mut fits: impl FnMut(u64) -> bool,
        claimers: impl IntoIterator<Item = SessionId>,
    ) {
        let needs = self.waiting.keys().copied();
        let Some(largest) = needs.take_while(|need| fits(*need)).last() else {
            return;
        };
        self.move_memory(|memory| match memory {
            Memory::Waiting {
                need,
                decoded,
                contended,
            } if need <= largest => Some(if contended {
                Memory::Refetching { decoded }
            } else {
                Memory::Fine
            }),
            _ => None,
        });
        self.unstepped = claimers.into_iter().collect();
    }

    /// `session` stepped, or ended, so it claimed every woken entry it
    /// could. See [`Self::short_of_memory`].
    pub(crate) fn stepped(&mut self, session: SessionId) {
        self.unstepped.remove(&session);
    }

    /// Nothing is fetched now, so no entry is short of memory, and a waiting
    /// one may be claimed again once fetching resumes.
    pub(crate) fn forget_memory(&mut self) {
        if self.short > 0 || !self.waiting.is_empty() {
            self.move_memory(|memory| (memory != Memory::Fine).then_some(Memory::Fine));
        }
    }

    /// Moves every entry to the memory that `to` gives for its memory, and
    /// leaves an entry for which it gives none.
    fn move_memory(&mut self, to: impl Fn(Memory) -> Option<Memory>) {
        let moved: Vec<(UnminedTxId, Memory, Memory, bool)> = self
            .entries
            .iter_mut()
            .filter_map(|(id, entry)| {
                let now = to(entry.memory)?;
                let was = std::mem::replace(&mut entry.memory, now);
                Some((*id, was, now, entry.claim.is_some()))
            })
            .collect();
        for (id, was, now, claimed) in moved {
            self.recount(was, now, claimed);
            self.note(id);
        }
    }

    /// A body of `id` in `generation` found its memory and goes to the pool.
    pub(crate) fn submitted(&mut self, id: UnminedTxId, generation: EntryGen) {
        let Some(entry) = self
            .entries
            .get_mut(&id)
            .filter(|entry| entry.generation == generation)
        else {
            return;
        };
        let was = std::mem::take(&mut entry.memory);
        let claimed = entry.claim.is_some();
        self.recount(was, Memory::Fine, claimed);
    }

    /// The bytes the body of `id` in `generation` that a peer announced at
    /// `size` needs at its arrival. See [`Memory::lease`].
    pub(crate) fn lease(&self, id: UnminedTxId, generation: EntryGen, size: u32) -> u64 {
        self.current(id, generation)
            .map_or(body_lease(size), |entry| entry.memory.lease(size))
    }

    /// Whether `Consumer::Tx` waits for memory: an entry waits for memory
    /// that other consumers hold, or a session claimed an entry to fetch it
    /// again after it did. The IO marks `Consumer::Tx` waiting meanwhile, so
    /// rule 3 holds consumers above their shares back for it (`02 §5`).
    ///
    /// A woken entry that no session claims has no body on its way, so it
    /// counts only until every session that had the go at the wake has
    /// stepped since. Each of them fills in that step, so the room stays
    /// held until they have had their turn to claim. A session fills the
    /// oldest ready ids first, up to its window, so it may step without
    /// claiming a woken entry it holds. A session that gets the go after
    /// the wake isn't waited for. Either way the entry stays claimable, and
    /// its claim marks `Consumer::Tx` waiting again. A session that can't
    /// claim at all, such as a cooling one or one whose window is full,
    /// would otherwise hold other consumers back for no lease.
    pub(crate) fn short_of_memory(&self) -> bool {
        let unclaimed = self.unclaimed_refetches;
        self.short > unclaimed || (unclaimed > 0 && !self.unstepped.is_empty())
    }

    /// The fewest bytes `Consumer::Tx` must be able to lease before a
    /// waiting entry's body can fit, if an entry waits for memory.
    pub(crate) fn memory_wait(&self) -> Option<u64> {
        self.waiting.keys().next().copied()
    }

    /// Counts an entry whose memory went from `was` to `now`, which a
    /// session claims if `claimed`.
    fn recount(&mut self, was: Memory, now: Memory, claimed: bool) {
        let short = |memory: Memory| usize::from(memory.marks());
        self.short = (self.short + short(now))
            .checked_sub(short(was))
            .expect("an entry that was short is counted");
        if !claimed {
            let refetch = |memory| usize::from(matches!(memory, Memory::Refetching { .. }));
            self.unclaimed_refetches = (self.unclaimed_refetches + refetch(now))
                .checked_sub(refetch(was))
                .expect("an unclaimed refetch is counted");
        }
        if let Memory::Waiting { need, .. } = was {
            let count = self
                .waiting
                .get_mut(&need)
                .expect("an entry that waited is counted");
            *count -= 1;
            if *count == 0 {
                self.waiting.remove(&need);
            }
        }
        if let Memory::Waiting { need, .. } = now {
            *self.waiting.entry(need).or_default() += 1;
        }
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
        // A refetch ends with its claim. `release_short` marks the entry
        // waiting before it ends the claim.
        let refetched = matches!(entry.memory, Memory::Refetching { .. })
            .then(|| std::mem::take(&mut entry.memory));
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
        if let Some(was) = refetched {
            self.recount(was, Memory::Fine, true);
        }
        self.note(id);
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
            self.remove(id);
            self.note(id);
            true
        } else {
            false
        }
    }

    /// What `session` may do about reserving now.
    pub(crate) fn admission(&self, session: SessionId, now: Time) -> Admission {
        match self.backoff {
            None => Admission::Open,
            Some(backoff) if now < backoff.until => Admission::Closed,
            Some(backoff) => match backoff.probe {
                None => Admission::Probe(backoff.generation),
                Some(holder) if holder == session => Admission::Closed,
                Some(_) => Admission::Closed,
            },
        }
    }

    /// `session` takes the probe permit of the backoff named `generation`.
    pub(crate) fn take_probe(&mut self, session: SessionId, generation: u64) {
        let backoff = self
            .backoff
            .as_mut()
            .filter(|backoff| backoff.generation == generation && backoff.probe.is_none())
            .expect("the permit is taken only when it is free");
        backoff.probe = Some(session);
    }

    /// The probe of the backoff named `generation` ended without an answer
    /// about room, or its session ended. The permit is free again.
    pub(crate) fn return_probe(&mut self, generation: u64) {
        if let Some(backoff) = self
            .backoff
            .as_mut()
            .filter(|backoff| backoff.generation == generation)
        {
            if backoff.probe.take().is_some() {
                self.openings = self.openings.wrapping_add(1);
            }
        }
    }

    /// When the backoff ends, if it has not.
    pub(crate) fn backoff_until(&self, now: Time) -> Option<Time> {
        self.backoff
            .map(|backoff| backoff.until)
            .filter(|until| *until > now)
    }

    /// The pool answered `NoRoom`. `probe` names the backoff whose probe got
    /// it: that backoff doubles. A reserve that was already in flight when
    /// the backoff began changes nothing, and one with no backoff set starts
    /// one.
    ///
    /// Answers are not ordered across callers, so a `NoRoom` the pool decided
    /// before a later grant can still start a backoff, and a grant decided
    /// before a later `NoRoom` can still clear one. Either costs at most one
    /// backoff's pause or one extra probe. The real routine has no way to
    /// order them better through the port.
    pub(crate) fn no_room(&mut self, now: Time, probe: Option<u64>) {
        match (self.backoff, probe) {
            (Some(backoff), Some(generation)) if backoff.generation == generation => {
                let delay = backoff.delay.saturating_mul(2).min(NO_ROOM_MAX);
                self.set_backoff(now, delay);
            }
            (Some(_), _) => {}
            (None, _) => self.set_backoff(now, NO_ROOM_FIRST),
        }
    }

    /// The pool showed room: it granted a reservation, or a verdict freed a
    /// slot.
    pub(crate) fn room(&mut self) {
        if self.backoff.take().is_some() {
            self.openings = self.openings.wrapping_add(1);
        }
    }

    /// How many times claims opened up. See the field.
    pub(crate) fn openings(&self) -> u64 {
        self.openings
    }

    /// Starts a backoff of `delay` from `now`, with a fresh name and a free
    /// probe permit.
    fn set_backoff(&mut self, now: Time, delay: Duration) {
        self.next_backoff = self.next_backoff.saturating_add(1);
        self.backoff = Some(Backoff {
            until: now.saturating_add(delay),
            delay,
            generation: self.next_backoff,
            probe: None,
        });
    }

    /// Drops `id`'s entry once nobody holds or claims it.
    fn collect(&mut self, id: UnminedTxId) {
        if self
            .entries
            .get(&id)
            .is_some_and(|entry| entry.holders == 0 && entry.claim.is_none())
        {
            self.remove(id);
            self.note(id);
        }
    }

    /// Takes `id`'s entry out of the table and its counts.
    fn remove(&mut self, id: UnminedTxId) {
        if let Some(entry) = self.entries.remove(&id) {
            self.recount(entry.memory, Memory::Fine, entry.claim.is_some());
        }
    }

    /// Puts `id` on the ring, dropping the oldest id past [`RING_CAP`].
    fn note(&mut self, id: UnminedTxId) {
        if self.ring.len() >= RING_CAP {
            self.ring.pop_front();
        }
        self.ring.push_back(id);
        self.ring_end = self.ring_end.saturating_add(1);
    }

    /// The ring position after its newest id, where a new reader starts.
    pub(crate) fn ring_end(&self) -> u64 {
        self.ring_end
    }

    /// The ids changed from ring position `cursor` on, and the position to
    /// read from next.
    pub(crate) fn changes_since(&self, cursor: u64) -> (Changes, u64) {
        // Widening a length to u64 is lossless.
        let start = self.ring_end.saturating_sub(self.ring.len() as u64);
        if cursor < start {
            return (Changes::Overrun, self.ring_end);
        }
        let skip = usize::try_from(cursor - start).unwrap_or(usize::MAX);
        let ids = self.ring.iter().skip(skip).copied().collect();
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

    /// How many entries mark `Consumer::Tx` waiting, how many wait for
    /// memory, and how many are refetches no session claims.
    pub(crate) fn memory_counts(&self) -> (usize, usize, usize) {
        (
            self.short,
            self.waiting.values().sum(),
            self.unclaimed_refetches,
        )
    }

    /// The session holding the probe permit, with its backoff's name.
    pub(crate) fn probe(&self) -> Option<(SessionId, u64)> {
        let backoff = self.backoff?;
        Some((backoff.probe?, backoff.generation))
    }
}

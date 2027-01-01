//! One session's machine: everything a peer routine decides.
//!
//! A [`PeerMachine`] owns its peer's [`PeerState`], its own reserve calls,
//! reservations, submissions and timers, and its place in the wanted
//! table's ring. What every routine shares, the wanted table and the
//! reactor, comes in as a [`Shared`] on each input, and the pool as the
//! snapshot the routine last read. An effect on another session, such as a
//! charge that closes the peer's other sessions or the go passing to the
//! next one, goes out as a [`NodeEffect`] for the caller to route.

use std::{sync::Arc, time::Duration};

use zakura_chain::transaction::{UnminedTx, UnminedTxId};
use zakura_node_services::mempool::port::{
    ChainTip, Change, RejectionScope, RemovalReason, ReservationId,
};
use zakura_rt::collections::{HashMap, HashSet};

use super::{
    feed::Batch,
    file,
    peer::{Hello, PeerState, Pending, Request, Reserving},
    reactor::SessionAdmission,
    wanted::{Admission, Chance, Changes},
    CallId, CloseReason, EntryGen, FanOut, Granted, HaveRoom, Mail, NodeEffect, Paid, PeerKey,
    PoolView, RelayEffect, SessionId, Shared, ShortIds, Time, Unfunded, Unreserved, Verdict,
    Violation, WaiterId, GRANT_INTERVAL, GRANT_MIN, HAVE_CREDIT, HAVE_RETRY, INITIAL_WINDOW,
    LATE_READS, MAX_OUTSTANDING_BYTES, MAX_SERVES, MAX_TX_BYTES,
};
use crate::zakura::tx_relay::wire::{have_payload_bound, MAX_HAVE_ENTRIES};

/// A reserve call on its way to the pool.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) struct Call {
    /// The id it reserves for.
    pub(crate) id: UnminedTxId,
    /// The pool's tip in the snapshot the caller held when it made the call.
    pub(crate) tip: ChainTip,
}

/// Who submitted a body, from which snapshot.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) struct Submitted {
    /// The session whose claim the submission holds until its verdict,
    /// even after the session ends.
    pub(crate) session: SessionId,
    /// The pool's tip in its snapshot at the check before submitting.
    pub(crate) tip: ChainTip,
    /// Whether its supplier's address was one of
    /// `network.unconditional_peers` when the body arrived. Such a body is
    /// never charged, even when its verdict comes after the session ended.
    pub(crate) exempt: bool,
}

/// What the reactor said of a session at its last step, for what the session
/// does without the node's lock.
#[derive(Clone, Debug, Default)]
struct Standing {
    /// It has the go.
    go: bool,
    /// Its place in the ranking.
    rank: Option<usize>,
    ranked: usize,
    /// The ids of the bodies its peer's ended sessions still have waiting
    /// for a verdict.
    unsettled: Vec<UnminedTxId>,
}

// The private experiment assigns each receiver a separate bit of the mined ID.
// Skip the first two bytes because they choose the transaction relay rotation.
fn keep_spend(id: &[u8; 32], slot: usize, drop_percent: u32) -> bool {
    let high = (id[2 + slot / 8] >> (slot % 8)) & 1;
    // Keep the original 50% assignment. Use independent low bits for other rates.
    let offset = 12 + slot % 18;
    let low = u16::from_le_bytes([id[offset], id[offset + 1]]);
    let sample = (u32::from(high) << 16) | u32::from(low);
    sample * 100 >= drop_percent * 131_072
}

fn withheld(drift: Option<(usize,u32)>, id: &UnminedTxId, size: Option<u32>) -> bool {
    let drop = size == Some(7_990) && drift.is_some_and(|(peer, percent)|
        !keep_spend(&id.mined_id().0, peer, percent));
    if drop {
        metrics::counter!("zakura.p2p.tx_relay.suppressed").increment(1);
    }
    drop
}

#[test]
fn independent_private_spend_sets() {
    for slot in 0..80 {
        let mut id = [0; 32];
        id[0..2].fill(255);
        id[2 + slot / 8] = 1 << (slot % 8);
        assert!(keep_spend(&id, slot, 0));
        assert!(!keep_spend(&id, slot, 100));
        assert!(!keep_spend(&id, slot, 51));
        for receiver in 0..80 {
            assert_eq!(keep_spend(&id, receiver, 50), receiver == slot);
        }
    }
}

/// One session's machine. See the module docs.
#[derive(Debug)]
pub(crate) struct PeerMachine {
    session: SessionId,
    now: Time,
    fan_out: FanOut,
    short_ids: ShortIds,
    standing: Standing,
    pub(crate) pause: crate::zakura::tx_relay::pause::Pause,
    pub(crate) mesh: Option<(usize, usize)>,
    pub(crate) drift: Option<(usize, u32)>,
    /// When it last read the pool.
    read_at: Time,
    /// Everything about its peer.
    pub(crate) state: PeerState,
    /// Which id each of its reservations is for, outside submissions.
    pub(crate) reservations: HashMap<ReservationId, UnminedTxId>,
    /// Who submitted each of its bodies awaiting a verdict, from which
    /// snapshot.
    pub(crate) submitted_at: HashMap<WaiterId, Submitted>,
    /// Its reserve calls the pool has not answered.
    pub(crate) calls: HashMap<CallId, Call>,
    /// No held advert is due before this, so a step with nothing due skips
    /// looking at the held adverts. It may be early, after a held advert
    /// leaves another way, which costs one look.
    held_due: Option<Time>,
    /// What comes due with no input, apart from the wanted table's own
    /// times, its look for room and its peer's cooldown. See [`Timers`].
    timers: Timers,
    /// No `Have` goes before this: the last try found no room for every
    /// requested body, its last `Have` unwritten, or the byte rate short.
    have_due: Option<Time>,
    /// When it last granted its peer `Have` credit.
    last_grant: Option<Time>,
    /// When the next grant may go, while one waits for [`GRANT_INTERVAL`].
    grant_due: Option<Time>,
    /// Where it reads the wanted table's ring from.
    ring_cursor: u64,
    /// Its peer's park ended less than one park cooldown before it opened.
    #[cfg(zakura_sim)]
    readmitted: bool,
    /// It ended, and handed what it held to the table and the reactor.
    ended: bool,
    /// Its peer's quarter of `Consumer::Tx` refused a body, so it claims
    /// nothing until the IO says one of its peer's leases ended
    /// ([`Self::part_freed`]).
    part_full: bool,
}

// The private fleet orders its 80 endpoint identities identically.
// Two steps reach 81 consecutive residues (9*i+j) modulo 80.
// We can omit self edges because the sender already has the transaction.
fn mesh_edge(source: usize, peer: usize, rotation: usize) -> bool {
    let first = (9 * source + rotation) % 80;
    source != peer && (peer + 80 - first) % 80 < 9
}

#[test]
fn mesh_reaches_all_hosts_in_two_rounds() {
    for rotation in 0..80 {
        let edges: Vec<u128> = (0..80)
            .map(|source| {
                (0..80)
                    .filter(|&peer| mesh_edge(source, peer, rotation))
                    .fold(0, |mask, peer| mask | (1u128 << peer))
            })
            .collect();
        for (source, &mask) in edges.iter().enumerate() {
            assert!((8..=9).contains(&mask.count_ones()));
            let first = mask | (1u128 << source);
            let both = edges
                .iter()
                .enumerate()
                .filter(|(i, _)| first & (1u128 << i) != 0)
                .fold(first, |seen, (_, &next)| seen | next);
            assert_eq!(both.count_ones(), 80);
        }
    }
}

fn selected_rank(rank: Option<usize>, peers: usize, short: u64, width: usize) -> bool {
    rank.is_none_or(|r| {
        peers <= width || (r + peers - (short % peers as u64) as usize) % peers < width
    })
}

#[test]
fn private_mesh_rotates_ten_destinations() {
    for short in 0..79 {
        assert_eq!(
            (0..79)
                .filter(|r| selected_rank(Some(*r), 79, short, 10))
                .count(),
            10
        );
    }
    assert!(selected_rank(Some(4), 5, 0, 10));
}

impl PeerMachine {
    /// A session of `peer` opens. It gets the go once every older session
    /// of the peer ended. While the peer's park runs, it is parked at once
    /// and ends before it begins.
    pub(crate) fn connect(
        shared: &mut Shared,
        pool: &dyn PoolView,
        peer: PeerKey,
        now: Time,
    ) -> Self {
        let session = shared.new_session();
        let admission = shared.reactor.admit(peer, now);
        let mut machine = Self {
            session,
            now,
            fan_out: shared.fan_out,
            short_ids: shared.short_ids.clone(),
            standing: Standing::default(),
            pause: Default::default(),
            mesh: None,
            drift: None,
            read_at: now,
            state: PeerState::new(peer),
            reservations: HashMap::default(),
            submitted_at: HashMap::default(),
            calls: HashMap::default(),
            held_due: None,
            timers: Timers::default(),
            have_due: None,
            last_grant: None,
            grant_due: None,
            ring_cursor: shared.wanted.ring_end(),
            #[cfg(zakura_sim)]
            readmitted: admission == SessionAdmission::Readmitted,
            ended: false,
            part_full: false,
        };
        if admission == SessionAdmission::Parked {
            // It never joins the reactor, so it has nothing to hand back.
            machine.ended = true;
            shared.effects.push(RelayEffect::Park { session });
            return machine;
        }
        machine.enter(shared, pool, now);
        if shared.reactor.connect(peer, session) {
            machine.open(shared, pool);
        }
        machine.settle(shared, pool);
        machine
    }

    /// The session.
    pub(crate) fn session(&self) -> SessionId {
        self.session
    }

    /// Whether it ended.
    pub(crate) fn is_ended(&self) -> bool {
        self.ended
    }

    /// The time of its last input.
    #[cfg(any(test, zakura_sim))]
    pub(crate) fn clock(&self) -> Time {
        self.now
    }

    /// Whether its peer's park let it in.
    #[cfg(zakura_sim)]
    pub(crate) fn readmitted(&self) -> bool {
        self.readmitted
    }

    // Inputs from its peer.

    /// The peer's `Hello` arrived.
    pub(crate) fn hello(
        &mut self,
        shared: &mut Shared,
        pool: &dyn PoolView,
        hello: Hello,
        now: Time,
    ) {
        self.enter(shared, pool, now);
        if self.ended {
            return;
        }
        if self.state.hello.is_some() {
            self.violation(shared, Violation::HelloTwice);
        } else if hello.serves == 0
            || hello.serves > MAX_SERVES
            || hello.max_tx_bytes > MAX_TX_BYTES
        {
            self.violation(shared, Violation::BadHello);
        } else {
            self.state.hello = Some(hello);
            self.state.window = INITIAL_WINDOW.min(hello.serves);
            // Announcements it made before can join the table now, if it
            // has the go.
            self.take_waiting(shared, pool);
        }
        self.settle(shared, pool);
    }

    /// A `Have` arrived with these ids and sizes. Takes its credit and marks
    /// the ids known, which touch only this session, so the IO calls it
    /// without the node's lock. Returns the entries for [`Self::have`], which
    /// needs the lock: those the pool doesn't hold, which this node may
    /// want, and those beside a request. If there are none, the credit they
    /// free goes back through [`Self::grant`]. Returns `None` for a `Have`
    /// past the credit, which [`Self::credit_overrun`] ends the session for.
    pub(crate) fn hear(
        &mut self,
        pool: &dyn PoolView,
        mut entries: Vec<(UnminedTxId, u32)>,
    ) -> Option<Vec<(UnminedTxId, u32)>> {
        if self.ended {
            return Some(Vec::new());
        }
        // Credit comes first, whatever the session holds: this node booked
        // every grant before sending it, so a conformant peer never passes
        // what it was granted.
        self.state.granted = self.state.granted.checked_sub(entries.len())?;
        let ids = entries.iter().map(|(id, _)| (*id, self.short_ids.of(id)));
        self.state.mark_all_known(ids, pool.last_seq());
        entries.retain(|(id, _)| self.state.requests.contains_key(id) || !pool.holds(id));
        Some(entries)
    }

    /// The peer sent more `Have` entries than this node granted.
    pub(crate) fn credit_overrun(&mut self, shared: &mut Shared, pool: &dyn PoolView, now: Time) {
        self.enter(shared, pool, now);
        if !self.ended {
            self.violation(shared, Violation::CreditOverrun);
        }
    }

    /// Takes the entries of a `Have` that [`Self::hear`] returned.
    pub(crate) fn have(
        &mut self,
        shared: &mut Shared,
        pool: &dyn PoolView,
        entries: &[(UnminedTxId, u32)],
        now: Time,
    ) {
        self.enter(shared, pool, now);
        if self.ended {
            return;
        }
        if self.may_take(shared) {
            self.take_ids(shared, pool, entries);
        } else {
            // A session waiting for the go keeps its announcements to itself,
            // filtered as the pending set is, so one peer never holds two
            // shares of the table. So does one without a `Hello`, which
            // could never be asked, so it cannot keep an entry alive, and one
            // whose peer cools, which this node grants credit but doesn't ask
            // until the cooldown ends. Each takes a credit slot, so the
            // credit bounds them. An id it already holds takes no second.
            let state = &mut self.state;
            for (id, size) in entries.iter().copied() {
                if pool.holds(&id) || size > shared.max_tx_bytes {
                    continue;
                }
                if state.reannounced.contains_key(&id)
                    || (state.pending.contains(id) && state.requests.contains_key(&id))
                {
                    // A later Have can overtake NotFound on the other stream.
                    // The request and the new offer share a credit slot.
                    state.reannounced.insert(id, size);
                } else if !state.pending.contains(id) {
                    state.waiting.entry(id).or_insert(size);
                }
            }
        }
        self.settle(shared, pool);
    }

    /// A `Tx` arrived answering the request for `id`, carrying `body`. Its
    /// size on the wire is the body's own size. `exempt` is whether the
    /// peer's address was one of `network.unconditional_peers` when the body
    /// arrived. See [`Submitted::exempt`].
    pub(crate) fn tx(
        &mut self,
        shared: &mut Shared,
        pool: &dyn PoolView,
        id: UnminedTxId,
        body: UnminedTx,
        exempt: bool,
        now: Time,
    ) {
        self.enter(shared, pool, now);
        if !self.ended {
            self.receive(shared, pool, id, body, exempt);
        }
        self.settle(shared, pool);
    }

    /// A `Tx` for `id` with a body of `size` bytes arrived, not yet decoded.
    /// Returns whether to decode the body and hand it to [`Self::tx`]. An
    /// answer to nothing is a violation, and a late body or one from a peer
    /// that started cooling is dropped unread, all as [`Self::tx`] does,
    /// so the IO never decodes a body the machine would not read.
    ///
    /// `funded` says whether the IO leased the body's bytes from
    /// `Consumer::Tx` and charged them to the peer's quarter of it (`02 §7`
    /// item 7), or why not. A body the checks pass that is not funded is
    /// dropped unread too, as a cooling peer's is. The full memory is this
    /// node's doing, so the peer had no try and is not charged. See
    /// [`Unfunded`] for what each refusal does to the id and the session.
    pub(crate) fn tx_arrived(
        &mut self,
        shared: &mut Shared,
        pool: &dyn PoolView,
        id: UnminedTxId,
        size: u32,
        funded: Result<(), Unfunded>,
        now: Time,
    ) -> bool {
        self.enter(shared, pool, now);
        let mut read = !self.ended && self.check_arrival(shared, id, size);
        if read {
            if let Err(unfunded) = funded {
                self.drop_unfunded(shared, id, unfunded);
                read = false;
            }
        }
        self.settle(shared, pool);
        read
    }

    /// One of its peer's `Consumer::Tx` leases ended, so the peer's quarter
    /// has room again and the session may claim.
    pub(crate) fn part_freed(&mut self, shared: &mut Shared, pool: &dyn PoolView, now: Time) {
        self.enter(shared, pool, now);
        self.part_full = false;
        self.settle(shared, pool);
    }

    /// Whether it claims nothing until [`Self::part_freed`].
    pub(crate) fn part_full(&self) -> bool {
        self.part_full
    }

    /// The checks on a body that need only its id and size, in [`Self::tx`]'s
    /// order. Returns whether the body is still wanted. Otherwise the answer
    /// is settled: a violation, or dropped unread.
    fn check_arrival(&mut self, shared: &mut Shared, id: UnminedTxId, size: u32) -> bool {
        let Some(request) = self.state.requests.get(&id).copied() else {
            self.violation(shared, Violation::Unrequested);
            return false;
        };
        let peer = self.state.peer;
        if request.reservation.is_none() {
            // Late: the node stopped waiting. The body is dropped before it
            // is checked, with no penalty.
            self.state.requests.shift_remove(&id);
            self.state.reannounced.remove(&id);
            return false;
        }
        if shared.reactor.is_cooling(peer, self.now) {
            // The peer started cooling while the body was in flight. Dropped
            // unread, as the legacy adapter drops it.
            self.drop_unread(shared, id);
            return false;
        }
        if size != request.size {
            self.violation(shared, Violation::WrongSize);
            return false;
        }
        true
    }

    /// Drops the body for `id`, which the IO could not lease, as
    /// [`Self::drop_unread`] does but with what `unfunded` asks of the id:
    /// a retry delay when `Consumer::Tx` refused it. A full peer quarter leaves the
    /// id to any holder at once and stops this session's claims instead,
    /// since only its peer's own bodies hold that quarter.
    fn drop_unfunded(&mut self, shared: &mut Shared, id: UnminedTxId, unfunded: Unfunded) {
        let request = self.end_request(shared, id);
        let (generation, session, now) = (request.generation, self.session, self.now);
        match unfunded {
            Unfunded::OwnLimit => {
                self.state.pending.defer_offer(id, generation, now);
                shared.wanted.release(id, generation, session, now, false);
            }
            Unfunded::PeerPart => {
                shared.wanted.release_busy(id, generation, session, now);
                self.part_full = true;
            }
        }
    }

    /// Drops the body for `id`, which answers a request that holds its
    /// reservation, unread and with no penalty: the request ends, the
    /// reservation goes back, and the id waits a retry delay.
    fn drop_unread(&mut self, shared: &mut Shared, id: UnminedTxId) {
        let request = self.end_request(shared, id);
        shared
            .wanted
            .release(id, request.generation, self.session, self.now, true);
    }

    /// Ends the request for `id`, which holds its reservation, and gives the
    /// reservation back. Returns the request.
    fn end_request(&mut self, shared: &mut Shared, id: UnminedTxId) -> Request {
        let request = self
            .state
            .requests
            .shift_remove(&id)
            .expect("the caller checked that the request is outstanding");
        let reservation = request
            .reservation
            .expect("the caller checked that the request holds its reservation");
        self.state.reannounced.remove(&id);
        self.reservations.remove(&reservation);
        shared.give_back(reservation);
        request
    }

    /// Checks the body of `id` and, if it passes, submits it, exempt from
    /// charges if `exempt`.
    fn receive(
        &mut self,
        shared: &mut Shared,
        pool: &dyn PoolView,
        id: UnminedTxId,
        body: UnminedTx,
        exempt: bool,
    ) {
        let seq = pool.last_seq();
        let size = u32::try_from(body.size()).unwrap_or(u32::MAX);
        let short = self.short_ids.of(&id);
        if !self.check_arrival(shared, id, size) {
            return;
        }
        if body.id() != id {
            return self.violation(shared, Violation::WrongId);
        }
        let request = self
            .state
            .requests
            .shift_remove(&id)
            .expect("check_arrival passed, so the request is outstanding");
        let reservation = request
            .reservation
            .expect("check_arrival passed, so the request holds a reservation");
        self.state.reannounced.remove(&id);
        self.state.mark_known(id, short, seq);
        // The check before submitting passed: a request keeps its
        // reservation only while it holds the current claim. From here on
        // the body goes to the pool whatever is decided.
        let submitted = Submitted {
            session: self.session,
            tip: pool.tip(),
            exempt,
        };
        self.submit(shared, id, request.generation, reservation, body, submitted);
    }

    /// A `NotFound` arrived.
    pub(crate) fn not_found(
        &mut self,
        shared: &mut Shared,
        pool: &dyn PoolView,
        id: UnminedTxId,
        now: Time,
    ) {
        self.enter(shared, pool, now);
        if self.ended {
            return;
        }
        let short = self.short_ids.of(&id);
        let Some(request) = self.state.requests.shift_remove(&id) else {
            self.violation(shared, Violation::Unrequested);
            return self.settle(shared, pool);
        };
        // An old answer the peer has since contradicted by announcing the id
        // again leaves what it told this node alone.
        let contradicted = self.state.reannounced.remove(&id);
        if contradicted.is_none() {
            // The peer says it does not have it, so it is no longer one to
            // skip when the id is admitted.
            self.state.forget_known(short);
        }
        // Either way the peer had its try at this entry.
        self.tried(shared, id, request.generation);
        if let Some(reservation) = request.reservation {
            // The fetch ended without a body, which the pool logs. A
            // `NotFound` past the deadline held no slot, and the deadline
            // already shrank the window.
            // A mined transaction may disappear before the peer answers.
            // Preserve the window for timely misses in the private mesh.
            if self.fan_out.window_small != 10
                || self.fan_out.window_full != 8
                || option_env!("ZAKURA_PRIVATE_BLOCK_MB") != Some("256")
            {
                self.state.not_admitted();
            }
            self.reservations.remove(&reservation);
            shared
                .effects
                .push(RelayEffect::FetchFailed { reservation });
            if !shared.stopped {
                shared.wanted.room();
            }
            shared
                .wanted
                .release(id, request.generation, self.session, self.now, false);
        }
        match contradicted {
            // The announcement that overtook this answer is taken now, as
            // it would have been had it come after. One try per entry still
            // holds: if the entry lives on, this peer has tried it.
            Some(size) if !self.may_take(shared) => {
                if !pool.holds(&id) && !self.state.pending.contains(id) {
                    self.state.waiting.insert(id, size);
                }
            }
            Some(size) => {
                self.state.mark_known(id, short, pool.last_seq());
                self.take_ids(shared, pool, &[(id, size)]);
            }
            // If the pool already holds the id, an admission this session
            // skipped while the request was out is announced now.
            None => self.reconsider_advert(shared, pool, id, request.admission_seen),
        }
        self.settle(shared, pool);
    }

    /// A `GetTxs` arrived.
    pub(crate) fn get_txs(
        &mut self,
        shared: &mut Shared,
        pool: &dyn PoolView,
        id: UnminedTxId,
        now: Time,
    ) {
        self.enter(shared, pool, now);
        if self.ended {
            return;
        }
        let size = pool.size(&id);
        let Some(hello) = self.state.hello else {
            self.violation(shared, Violation::NoHelloFirst);
            return self.settle(shared, pool);
        };
        // A conformant peer counts a request outstanding at least as long
        // as we do: until its answer arrives, and we count it only until
        // the IO starts writing the answer.
        if self.state.serving.contains(&id) {
            self.violation(shared, Violation::RequestedTwice);
            return self.settle(shared, pool);
        }
        if self.state.serving.len() >= MAX_SERVES {
            self.violation(shared, Violation::TooManyRequests);
            return self.settle(shared, pool);
        }
        // Exact ids: this compares the authorizing data too. A body above the
        // requester's limit is never sent.
        let announced = self.state.announced.is_sent(&id);
        let servable =
            announced && pool.holds(&id) && size.is_some_and(|size| size <= hello.max_tx_bytes);
        if !servable {
            // The answer withdraws the advert the peer asked from, sent or
            // parked by a reset, so a later admission is announced again. A
            // queued one, of a later admission, has not reached the peer yet
            // and stays.
            if announced {
                self.state.announced.remove(&id);
            }
            self.state.parked.forget(self.short_ids.of(&id));
        }
        let session = self.session;
        if servable {
            self.state.serving.insert(id);
            shared.effects.push(RelayEffect::Serve { session, id });
        } else {
            shared.effects.push(RelayEffect::NotFound { session, id });
        }
        self.settle(shared, pool);
    }

    /// The IO started writing its answer to the peer's request for `id`,
    /// the body or, if the pool let it go meanwhile, a `NotFound`. The
    /// request no longer counts against what our `Hello` serves.
    pub(crate) fn served(
        &mut self,
        shared: &mut Shared,
        pool: &dyn PoolView,
        id: UnminedTxId,
        now: Time,
    ) {
        self.enter(shared, pool, now);
        self.state.serving.remove(&id);
        self.settle(shared, pool);
    }

    /// A body [`Self::tx_arrived`] let the IO decode does not decode as one
    /// transaction: a broken wire rule.
    pub(crate) fn undecodable(&mut self, shared: &mut Shared, pool: &dyn PoolView, now: Time) {
        self.enter(shared, pool, now);
        if !self.ended {
            self.violation(shared, Violation::Undecodable);
        }
        self.settle(shared, pool);
    }

    /// The session ended: the peer left, the connection closed, or the
    /// session was replaced.
    pub(crate) fn end(&mut self, shared: &mut Shared, pool: &dyn PoolView, now: Time) {
        self.enter(shared, pool, now);
        self.end_session(shared);
    }

    // Inputs from the node and the pool.

    /// Time passed.
    pub(crate) fn tick(&mut self, shared: &mut Shared, pool: &dyn PoolView, now: Time) {
        self.enter(shared, pool, now);
        self.settle(shared, pool);
    }

    /// The pool answered this session's reserve call `call`. Once the
    /// session ended, the answer goes to the reactor, which holds its calls.
    pub(crate) fn reserve_answer(
        &mut self,
        shared: &mut Shared,
        pool: &dyn PoolView,
        call: CallId,
        answer: Result<Granted, Unreserved>,
        now: Time,
    ) {
        self.enter(shared, pool, now);
        match self.calls.remove(&call) {
            Some(made) if !self.ended => self.deliver(shared, pool, call, made, answer),
            // Otherwise it is not a call this session has open. A grant
            // still goes back, and a `Stopped` answer still says the core
            // stopped.
            _ => {
                if !(self.ended && shared.ended_call_answer(call, answer)) {
                    shared.answer_unknown(answer);
                }
            }
        }
        self.settle(shared, pool);
    }

    /// The pool's verdict on this session's submission `waiter`. Once the
    /// session ended, the verdict goes to the reactor, which holds its
    /// submissions.
    pub(crate) fn verdict(
        &mut self,
        shared: &mut Shared,
        pool: &dyn PoolView,
        waiter: WaiterId,
        verdict: Verdict,
        now: Time,
    ) {
        self.enter(shared, pool, now);
        if self.ended {
            shared.ended_verdict(pool, waiter, verdict, self.now);
            return;
        }
        // Whether the window was full with this body still counted.
        let full = self.in_flight(shared) >= self.state.window;
        let Some((id, generation)) = self.state.submissions.remove(&waiter) else {
            return self.settle(shared, pool);
        };
        if verdict != Verdict::Admitted {
            self.state.not_admitted();
        } else if full {
            let serves = self
                .state
                .hello
                .map_or(INITIAL_WINDOW, |hello| hello.serves);
            self.state.window = self.state.window.saturating_add(1).min(serves);
        }
        let submitted = self
            .submitted_at
            .remove(&waiter)
            .expect("every submission records its submitter");
        // The supplier's sessions learn of the body again as the verdict
        // arrives, so however many ids its peer announced since, the skip set
        // still holds this one when the admission is read.
        let peer = self.state.peer;
        let short = self.short_ids.of(&id);
        self.state.mark_known(id, short, pool.last_seq());
        shared.node.push(NodeEffect::Known {
            peer,
            id,
            except: Some(self.session),
        });
        shared.apply_verdict(pool, peer, id, generation, submitted, verdict, self.now);
        self.end_if_closed(shared);
        self.settle(shared, pool);
    }

    /// The pool cancelled the fetch under `reservation`: its token fired.
    pub(crate) fn fetch_cancelled(
        &mut self,
        shared: &mut Shared,
        pool: &dyn PoolView,
        reservation: ReservationId,
        now: Time,
    ) {
        self.enter(shared, pool, now);
        if let Some(id) = self.reservations.get(&reservation).copied() {
            self.cancel_fetch(shared, id, reservation);
        }
        self.settle(shared, pool);
    }

    /// The routine reads the pool's newest publication, `pool`. If it turned
    /// the pool on again, a session with the go opens again, as a restart
    /// does. The changes it brought come next, through [`Self::read_log`].
    pub(crate) fn pool_changed(
        &mut self,
        shared: &mut Shared,
        pool: &dyn PoolView,
        activated: bool,
        now: Time,
    ) {
        self.enter(shared, pool, now);
        shared.pool_read(pool.live());
        if self.ended {
            return;
        }
        self.read_at = self.now;
        if activated && shared.reactor.has_go(self.state.peer, self.session) {
            self.open(shared, pool);
        }
        self.settle(shared, pool);
    }

    /// The earliest time to read the pool's next publication. A session
    /// inside the widest window announces what it reads at once, so it reads
    /// at once. One outside it holds every advert for the advert delay, so
    /// it reads at most [`LATE_READS`] times in one delay, and everything
    /// published since its last read together.
    pub(crate) fn reads_from(&self) -> Time {
        // No size has a wider window than the smallest.
        if self.fan_out.at_once(self.standing.rank, Some(0)) {
            return Time::ZERO;
        }
        let mut interval = self.fan_out.advert_delay / LATE_READS;
        // In the private mesh a rotating rank can become an immediate
        // destination on the next publication. Still batch nearby updates.
        if option_env!("ZAKURA_PRIVATE_BLOCK_MB") == Some("256")
            && self.fan_out.window_small == 10
            && self.fan_out.window_full == 8
            && self.standing.ranked > 10
        {
            interval = interval.min(Duration::from_millis(25));
        }
        self.read_at.saturating_add(interval)
    }

    /// The IO lost its place in the pool's change log and read the whole
    /// pool again, which `pool` now is. A session with the go rebuilds from
    /// it, as one that falls off the log does: an advert it sent still
    /// stands for an id the pool holds, and what it finds is announced with
    /// the usual window and delay. A snapshot that turns the pool on opens
    /// it instead, with the whole pool.
    pub(crate) fn pool_resynced(
        &mut self,
        shared: &mut Shared,
        pool: &dyn PoolView,
        activated: bool,
        now: Time,
    ) {
        self.enter(shared, pool, now);
        shared.pool_read(pool.live());
        if self.ended {
            return;
        }
        self.read_at = self.now;
        // A snapshot that turns the pool on, such as the first one the
        // routine reads, opens a session with the go, as `pool_changed`
        // does, so every one announces the whole pool whatever its rank.
        if activated {
            if shared.reactor.has_go(self.state.peer, self.session) {
                self.open(shared, pool);
            }
        } else {
            self.rebuild(shared, pool);
        }
        self.settle(shared, pool);
    }

    /// This session's routine reports its connection's smoothed round-trip
    /// time. It counts at the next ranking.
    pub(crate) fn observe_rtt(
        &mut self,
        shared: &mut Shared,
        pool: &dyn PoolView,
        rtt: Duration,
        now: Time,
    ) {
        self.enter(shared, pool, now);
        if !self.ended {
            shared
                .reactor
                .observe_rtt(self.state.peer, self.session, rtt);
        }
        self.settle(shared, pool);
    }

    /// Reads what another session's step left it, before its own next input.
    pub(crate) fn read_mail(&mut self, shared: &mut Shared, pool: &dyn PoolView, mail: Mail) {
        match mail {
            Mail::Closed => self.end_session(shared),
            Mail::Go => self.open(shared, pool),
            // Another session's verdict on a body this session's peer
            // supplied: the skip set marks it known again, as the
            // supplier's own session does.
            Mail::Known(id) => {
                let short = self.short_ids.of(&id);
                self.state.mark_known(id, short, pool.last_seq());
            }
        }
    }

    // Outputs and observations.

    /// Whether an announcement waits for a `Have` that the peer's credit
    /// covers.
    pub(crate) fn wants_have(&self) -> bool {
        !self.ended && self.state.announced.queued() > 0 && self.state.peer_credit > 0
    }

    /// The `Have` to send now, if one may go: as [`Self::take_have`] takes
    /// them, up to [`MAX_HAVE_ENTRIES`] of its queued announcements and
    /// within the peer's credit. One goes only while the data writer keeps
    /// room for every body the peer may have requested, and once `room`
    /// says the byte rate pays for the frame and the last `Have` is written.
    /// Otherwise the session tries again when the rate pays, or after
    /// [`HAVE_RETRY`], since a write wakes nothing. With no credit it sets no
    /// timer: the peer's grant wakes it.
    pub(crate) fn next_have(
        &mut self,
        pool: &dyn PoolView,
        room: HaveRoom<impl FnOnce(u64) -> Paid>,
        now: Time,
    ) -> Vec<(UnminedTxId, u32)> {
        let queued = self
            .state
            .announced
            .queued()
            .min(MAX_HAVE_ENTRIES)
            .min(self.state.peer_credit);
        if self.ended || queued == 0 || self.have_due.is_some_and(|due| now < due) {
            return Vec::new();
        }
        if self.pause.active() {
            metrics::counter!("zakura.p2p.tx_relay.pause_have_deferred").increment(1);
            return Vec::new();
        }
        self.have_due = None;
        let wait = if room.free <= MAX_SERVES {
            Some(now.saturating_add(HAVE_RETRY))
        } else {
            // Widening usize to u64 is lossless on supported targets.
            match (room.paid)(have_payload_bound(queued) as u64) {
                Paid::Now => None,
                Paid::At(at) => Some(at).filter(|at| *at > now),
                Paid::Unwritten => Some(now.saturating_add(HAVE_RETRY)),
            }
        };
        if let Some(at) = wait {
            self.have_due = Some(at);
            self.timers.push(at, Timer::Have);
            return Vec::new();
        }
        if !self.pause.try_commit() {
            metrics::counter!("zakura.p2p.tx_relay.pause_have_deferred").increment(1);
            return Vec::new();
        }
        self.take_have(pool, MAX_HAVE_ENTRIES)
    }

    /// Takes up to `max` of its queued announcements that the pool shows
    /// now, oldest first, with their sizes, for one `Have` frame, within the
    /// peer's credit, which they spend. They count as sent: the frame goes
    /// on the data stream ahead of any body it lets the peer request. A
    /// child waits for a parent whose announcement has not gone out yet, so
    /// the peer never fetches the child first and holds it waiting for the
    /// parent, and a credit that runs out leaves the child behind, never
    /// the parent.
    pub(crate) fn take_have(&mut self, pool: &dyn PoolView, max: usize) -> Vec<(UnminedTxId, u32)> {
        let held = &self.state.held;
        let taken = self.state.announced.take(
            max.min(self.state.peer_credit),
            |id| pool.holds(id).then(|| pool.size(id)).flatten(),
            |id| pool.parents(id),
            |parent| held.contains(*parent),
        );
        self.state.peer_credit -= taken.len();
        taken
    }

    /// The peer granted `add` more `Have` entries. Returns whether the grant
    /// keeps the rule: at least [`GRANT_MIN`], and never past
    /// [`HAVE_CREDIT`] in all, which ties each grant to entries this node
    /// sent. A grant outside it is a broken wire rule, and the IO closes
    /// the connection. It touches only this session, so the IO applies it
    /// without the node's lock.
    pub(crate) fn have_credit(&mut self, add: u32) -> bool {
        let add = usize::try_from(add).unwrap_or(usize::MAX);
        let room = HAVE_CREDIT - self.state.peer_credit;
        if add < GRANT_MIN || add > room {
            return false;
        }
        self.state.peer_credit += add;
        true
    }

    /// How many of its announcements wait for a `Have`.
    #[cfg(test)]
    pub(crate) fn queued_have(&self) -> usize {
        self.state.announced.queued()
    }

    /// Whether a change to an id can concern this session: it has pending ids.
    pub(crate) fn holds_pending(&self) -> bool {
        self.state.pending.len() > 0
    }

    /// The earliest shared-state deadline for this session (its next look for
    /// room while it waits in line, or the end of its peer's cooldown),
    /// computed under the shared lock.
    pub(crate) fn shared_deadline(&self, shared: &Shared) -> Option<Time> {
        if self.ended {
            return None;
        }
        let now = self.now;
        let room = shared.wanted.looks_again(self.session, now);
        let cooling = shared.reactor.cooling_until(self.state.peer, now);
        [room, cooling].into_iter().flatten().min()
    }

    /// Combines this session's local timers and pending retry times with a
    /// [`Self::shared_deadline`] captured at the end of its last step. A
    /// decided id frees its credit when the session reads the ring, which
    /// wakes nobody. So a session whose peer is short of credit reads it
    /// again within a [`GRANT_INTERVAL`].
    pub(crate) fn next_deadline_with_shared(&self, shared_deadline: Option<Time>) -> Option<Time> {
        if self.ended {
            return None;
        }
        let now = self.now;
        let timer = self
            .timers
            .iter()
            .find(|(at, timer)| *at > now && self.timer_stands(*at, *timer))
            .map(|(at, _)| at);
        let ready = self.state.pending.next_ready_after(now);
        let short = self.holds_pending() && self.state.granted < HAVE_CREDIT / 2;
        let credit = short.then(|| now.saturating_add(GRANT_INTERVAL));
        [timer, shared_deadline, ready, credit]
            .into_iter()
            .flatten()
            .min()
    }

    /// The earliest time after now that something of this session's
    /// becomes due with no other input: a deadline, a held advert, the end
    /// of its peer's cooldown, its next look for room while it waits in line,
    /// the end of the retry delay of the id it would claim next, or its next
    /// read of the ring while its peer is short of credit.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn next_deadline(&self, shared: &Shared) -> Option<Time> {
        self.next_deadline_with_shared(self.shared_deadline(shared))
    }

    /// Whether it has an id to claim now that it knows of, for the composed
    /// invariants.
    #[cfg(test)]
    pub(crate) fn has_claim(&self, shared: &Shared, pool: &dyn PoolView) -> bool {
        let unread = self.unread(shared);
        self.next_claim(shared, pool)
            .is_some_and(|pending| !unread.contains(&pending.id))
    }

    /// The ids it holds whose change it has not read off the ring yet.
    #[cfg(test)]
    pub(crate) fn unread(&self, shared: &Shared) -> HashSet<UnminedTxId> {
        match shared
            .wanted
            .changes_since(self.ring_cursor, self.session)
            .0
        {
            Changes::Ids(ids) => ids.into_iter().collect(),
            Changes::Overrun => self.state.pending.iter().map(|held| held.id).collect(),
        }
    }

    /// How many timers it keeps, standing or not.
    #[cfg(test)]
    pub(crate) fn timers_len(&self) -> usize {
        self.timers.set.len()
    }

    /// When each of its requests' timers comes due, and when its held
    /// adverts' timers do, for the composed invariants.
    #[cfg(test)]
    pub(crate) fn check_timers(&self) {
        let now = self.now;
        for (timer, key) in &self.timers.latest {
            let indexed = self.timers.set.get(key) == Some(timer);
            let held = matches!(timer, Timer::Held);
            assert!(indexed && !held, "relay/timer-index");
        }
        let mut held_timers: HashSet<Time> = HashSet::default();
        for ((at, _), timer) in &self.timers.set {
            match timer {
                Timer::Held => {
                    held_timers.insert(*at);
                }
                _ => assert!(self.timers.latest.contains_key(timer), "relay/timer-index"),
            }
        }
        let due = |timer: Timer| self.timers.latest.get(&timer).map(|(at, _)| *at);
        for (id, request) in &self.state.requests {
            let (timer, at) = match request.gives_up_at {
                None => (Timer::Deadline(*id), request.deadline),
                Some(at) => (Timer::GiveUp(*id), at),
            };
            assert_eq!(due(timer), Some(at), "relay/request-timer");
        }
        for (_, at) in self.state.held.iter() {
            let timed = held_timers.contains(&at);
            let early = self.held_due.is_some_and(|due| due <= at);
            assert!(at > now && timed && early, "relay/held-advert-timer");
        }
        if let Some(at) = self.have_due.filter(|at| *at > now) {
            assert_eq!(due(Timer::Have), Some(at), "relay/have-retry-timer");
        }
        if let Some(at) = self.grant_due.filter(|at| *at > now) {
            assert_eq!(due(Timer::Grant), Some(at), "relay/grant-timer");
        }
    }

    // The step loop.

    /// Moves time to `now` and applies what is due before the input. Time
    /// never goes back: an older `now` counts as the current time.
    pub(crate) fn enter(&mut self, shared: &mut Shared, pool: &dyn PoolView, now: Time) {
        self.now = self.now.max(now);
        if self.ended {
            return;
        }
        shared.refresh(self.now);
        self.expire(shared);
        // A cooldown that ended lets what its peer announced meanwhile in.
        self.take_waiting(shared, pool);
        self.release_adverts(shared, pool);
    }

    /// Files again what the wanted table's ring says changed, claims what
    /// it can, then grants the credit that frees.
    pub(crate) fn settle(&mut self, shared: &mut Shared, pool: &dyn PoolView) {
        if self.ended {
            return;
        }
        self.fill(shared, pool);
        if let Some(add) = self.grant(self.now) {
            let session = self.session;
            shared.effects.push(RelayEffect::Credit { session, add });
        }
        self.drop_stale_timers();
        let peer = self.state.peer;
        self.standing = Standing {
            go: shared.reactor.has_go(peer, self.session),
            rank: shared.reactor.rank(self.session),
            ranked: shared.reactor.ranked_count(),
            unsettled: shared.reactor.unsettled_ids(peer),
        };
    }

    /// Grants the peer every free credit slot, once at least [`GRANT_MIN`]
    /// are free and [`GRANT_INTERVAL`] passed since the last grant, and
    /// returns how many. The grant is booked before it goes, so the peer
    /// never holds more credit than this node counts. Fewer free slots wait
    /// for more to free, and set no timer. It touches only this session.
    pub(crate) fn grant(&mut self, now: Time) -> Option<u32> {
        let free = self.state.free_credit();
        if self.ended || free < GRANT_MIN {
            self.grant_due = None;
            return None;
        }
        let due = self
            .last_grant
            .map_or(now, |at| at.saturating_add(GRANT_INTERVAL));
        if due > now {
            if self.grant_due != Some(due) {
                self.grant_due = Some(due);
                self.timers.push(due, Timer::Grant);
            }
            return None;
        }
        self.grant_due = None;
        self.last_grant = Some(now);
        self.state.granted += free;
        Some(u32::try_from(free).expect("a grant is at most HAVE_CREDIT, which fits a u32"))
    }

    /// Ends this session if a charge in this step closed its peer.
    fn end_if_closed(&mut self, shared: &mut Shared) {
        let session = self.session;
        let closed = shared.node.contains(&NodeEffect::Closed(session));
        if closed {
            shared
                .node
                .retain(|effect| *effect != NodeEffect::Closed(session));
            self.end_session(shared);
        }
    }

    /// Whether `timer` still comes due at `at`: its source still holds that
    /// time. A timer whose source moved or ended stays in [`Timers`] until
    /// [`Self::drop_stale_timers`] or [`Self::expire`] reaches it.
    fn timer_stands(&self, at: Time, timer: Timer) -> bool {
        match timer {
            Timer::Deadline(id) => self
                .state
                .requests
                .get(&id)
                .is_some_and(|request| request.gives_up_at.is_none() && request.deadline == at),
            Timer::GiveUp(id) => self
                .state
                .requests
                .get(&id)
                .is_some_and(|request| request.gives_up_at == Some(at)),
            Timer::Held => self.state.held.has_due(at),
            Timer::Have => self.have_due == Some(at),
            Timer::Grant => self.grant_due == Some(at),
        }
    }

    /// Drops the timers at the front that are due or no longer stand, so the
    /// next look at the front starts at a live one.
    fn drop_stale_timers(&mut self) {
        while let Some((at, timer)) = self.timers.first() {
            if at > self.now && self.timer_stands(at, timer) {
                break;
            }
            self.timers.pop_first();
        }
    }

    /// Reads `batches`, the changes since its last read, right after
    /// [`Self::pool_changed`] read the publication they end at, which left
    /// the pool on if `live`. It touches only this session, so the IO calls
    /// it without the node's lock. Returns the adverts that go at once.
    pub(crate) fn read_log(
        &mut self,
        live: bool,
        batches: &[Arc<Batch>],
        now: Time,
    ) -> Vec<RelayEffect> {
        let mut adverts = Vec::new();
        let Some(oldest) = batches.first() else {
            return adverts;
        };
        if self.ended || !self.standing.go {
            return adverts;
        }
        let (session, rank) = (self.session, self.standing.rank);
        // The adverts held by one read come due together, with the oldest,
        // so one timer and one `Have` serve them all.
        let due = oldest.at.saturating_add(self.fan_out.advert_delay);
        let state = &mut self.state;
        let unsettled = &self.standing.unsettled;
        for batch in batches {
            let mut runs = batch.mined.iter().peekable();
            let mut index = 0;
            while index < batch.changes.len() {
                let logged = &batch.changes[index];
                if let Some(run) = runs.next_if(|run| run.start == index) {
                    // A cursor inside this run needs only its suffix.
                    if logged.seq > state.cursor {
                        state.forget_mined(run);
                        index = run.end;
                        continue;
                    }
                }
                index += 1;
                let (seq, short) = (logged.seq, logged.short);
                if seq <= state.cursor {
                    continue;
                }
                match logged.change {
                    Change::Added(id) => {
                        if let Some(request) = state.requests.get_mut(&id) {
                            // Skipped below while the request is out. A later
                            // `NotFound` counts the advert's delay from here.
                            request.admission_seen.get_or_insert(batch.at);
                        }
                        let pooled = logged.size.is_some();
                        // A re-admission restores what a reset parked, if the
                        // pool holds the id after the batch. Any addition
                        // does, not only the id's last change: a later reset
                        // of the id in the batch parks the advert again.
                        if pooled {
                            state.unpark(id, short, seq, || unsettled.contains(&id));
                        }
                        let bounded = option_env!("ZAKURA_PRIVATE_BLOCK_MB") == Some("256")
                            && self.fan_out.window_small == 10
                            && self.fan_out.window_full == 8
                            && self.standing.ranked > 10;
                        if bounded {
                            let selected = if let Some((source, peer)) = self.mesh {
                                let hash = id.mined_id().0;
                                let rotation = u16::from_le_bytes([hash[0], hash[1]]);
                                mesh_edge(source, peer, usize::from(rotation))
                            } else {
                                selected_rank(
                                    rank,
                                    self.standing.ranked,
                                    short,
                                    self.fan_out.window(logged.size),
                                )
                            };
                            if !selected {
                                continue;
                            }
                        }
                        // Only an id's last change in the batch decides an
                        // advert, so an addition the batch also removes and
                        // adds again is announced once.
                        if !logged.last
                            || withheld(self.drift, &id, logged.size)
                            || !live
                            || !pooled
                            || state.announced.contains_key(&id)
                            || state.skips(id, short)
                            || unsettled.contains(&id)
                            || state.held.contains(id)
                        {
                            continue;
                        }
                        if bounded || self.fan_out.at_once(rank, logged.size) || due <= now {
                            state.announced.insert(id, seq);
                            adverts.push(RelayEffect::Advert { session, id });
                        } else {
                            // One timer stands for every advert due then.
                            if state.held.push(id, due, short) {
                                self.timers.push(due, Timer::Held);
                            }
                            self.held_due = Some(self.held_due.map_or(due, |held| held.min(due)));
                        }
                    }
                    Change::Removed {
                        id,
                        reason: RemovalReason::Reset,
                    } => state.reset(id, short, seq),
                    Change::Removed { id, .. } => state.forget(id, short, seq),
                    // A refused re-admission leaves the id out of the pool, as
                    // a removal does.
                    Change::Refused(_) => state.parked.forget(short),
                }
            }
            state.cursor = state.cursor.max(batch.end);
        }
        adverts
    }

    /// A session with the go that lost its place in the log rebuilds from
    /// the snapshot. An advert it sent still stands for an id the pool
    /// holds, and a held one keeps its deadline. A parked one stands again
    /// if the pool holds its id, and goes otherwise. What it finds
    /// follows the same fan-out as a read: at once inside the id's window,
    /// after the advert delay outside it. The skip set is not pruned.
    fn rebuild(&mut self, shared: &mut Shared, pool: &dyn PoolView) {
        let (peer, session) = (self.state.peer, self.session);
        if !shared.reactor.has_go(peer, session) {
            return;
        }
        let rank = shared.reactor.rank(session);
        let last_seq = pool.last_seq();
        let state = &mut self.state;
        state.announced.retain(|id, _| pool.holds(id));
        state.held.retain(|id| pool.holds(id));
        if pool.live() {
            for id in pool.ids() {
                let short = self.short_ids.of(&id);
                if let Some(request) = state.requests.get_mut(&id) {
                    request.admission_seen.get_or_insert(self.now);
                }
                state.unpark(id, short, last_seq, || shared.reactor.holds_for(peer, id));
                if withheld(self.drift, &id, pool.size(&id))
                    || state.announced.contains_key(&id)
                    || state.held.contains(id)
                    || state.skips(id, short)
                    || shared.reactor.holds_for(peer, id)
                {
                    continue;
                }
                if shared.fan_out.at_once(rank, pool.size(&id)) {
                    state.announced.insert(id, last_seq);
                    shared.effects.push(RelayEffect::Advert { session, id });
                } else {
                    let due = self.now.saturating_add(shared.fan_out.advert_delay);
                    // One timer stands for every advert due then.
                    if state.held.push(id, due, short) {
                        self.timers.push(due, Timer::Held);
                    }
                    self.held_due = Some(self.held_due.map_or(due, |held| held.min(due)));
                }
            }
        }
        state.parked = Default::default();
        state.cursor = last_seq;
    }

    /// This session's body of `id`, fetched for `generation` under
    /// `reservation`, goes to the pool, as `submitted` records.
    fn submit(
        &mut self,
        shared: &mut Shared,
        id: UnminedTxId,
        generation: EntryGen,
        reservation: ReservationId,
        body: UnminedTx,
        submitted: Submitted,
    ) {
        self.reservations.remove(&reservation);
        if shared.stopped {
            // The port would answer at once that the core stopped.
            shared.effects.push(RelayEffect::Release { reservation });
            shared
                .wanted
                .release(id, generation, self.session, self.now, false);
            return;
        }
        let waiter = shared.new_waiter();
        self.state.submissions.insert(waiter, (id, generation));
        self.submitted_at.insert(waiter, submitted);
        shared.effects.push(RelayEffect::Submit {
            waiter,
            reservation,
            body,
        });
    }

    /// The pool no longer needs the body this session was fetching.
    fn cancel_fetch(&mut self, shared: &mut Shared, id: UnminedTxId, reservation: ReservationId) {
        self.reservations.remove(&reservation);
        shared.give_back(reservation);
        let Some(request) = self.state.requests.get_mut(&id) else {
            return;
        };
        request.reservation = None;
        let generation = request.generation;
        // The token says only that the pool no longer needs the body, not
        // why. The id is asked about again, and the current pool answers.
        shared
            .wanted
            .release(id, generation, self.session, self.now, false);
    }

    /// Closes this session for a broken wire rule.
    fn violation(&mut self, shared: &mut Shared, violation: Violation) {
        shared.effects.push(RelayEffect::Close {
            session: self.session,
            reason: CloseReason::Violation(violation),
        });
        self.end_session(shared);
    }

    /// Ends this session in one step: frees its reservations, claims and
    /// place in line, gives up its pending ids, and hands its submissions and
    /// open reserve calls to the reactor with their generations.
    pub(crate) fn end_session(&mut self, shared: &mut Shared) {
        if self.ended {
            return;
        }
        self.ended = true;
        let (peer, session, now) = (self.state.peer, self.session, self.now);
        shared.wanted.leave(session);
        // Ending with a claim out is the peer's try at that entry, so neither
        // a replacement session nor a later announcement asks it again.
        let attempts: Vec<(UnminedTxId, EntryGen)> = self
            .state
            .reserving
            .iter()
            .map(|(id, reserving)| (*id, reserving.pending.generation))
            .chain(
                self.state
                    .requests
                    .iter()
                    .filter(|(_, request)| request.reservation.is_some())
                    .map(|(id, request)| (*id, request.generation)),
            )
            .collect();
        for (id, generation) in attempts {
            self.tried(shared, id, generation);
        }
        // Its reserve calls still in flight are answered to the reactor, and
        // their grants go back as they arrive. Until then they count against
        // the peer's next session's window.
        shared.reactor.hand_calls(peer, self.state.reserving.len());
        for call in self.calls.keys() {
            shared.ended_calls.insert(*call, peer);
        }
        self.calls.clear();
        for (id, reserving) in &self.state.reserving {
            shared
                .wanted
                .release(*id, reserving.pending.generation, session, now, false);
            if let Some(chance) = reserving.chance {
                shared.wanted.pass_on(chance);
            }
        }
        for (id, request) in &self.state.requests {
            if let Some(reservation) = request.reservation {
                self.reservations.remove(&reservation);
                shared.give_back(reservation);
                shared
                    .wanted
                    .release(*id, request.generation, session, now, false);
            }
        }
        // A submission keeps its claim until its verdict, so nobody fetches
        // the id again while the pool still decides it.
        for pending in self.state.pending.iter() {
            shared.wanted.unhold(pending.id, pending.generation);
        }
        self.state.pending.clear();
        for (waiter, submitted) in self.submitted_at.drain() {
            shared.ended_submitted.insert(waiter, submitted);
        }
        let handed: Vec<(WaiterId, (UnminedTxId, EntryGen))> = self
            .state
            .submissions
            .iter()
            .map(|(waiter, held)| (*waiter, *held))
            .collect();
        if let Some(next) = shared.reactor.end(peer, session, handed) {
            shared.node.push(NodeEffect::Go(next));
        }
    }

    /// This session got the go: it announces the whole pool, less what its
    /// peer still has in verification, and takes in the ids it was
    /// announced while waiting.
    pub(crate) fn open(&mut self, shared: &mut Shared, pool: &dyn PoolView) {
        if self.ended {
            return;
        }
        let (peer, session) = (self.state.peer, self.session);
        let seq = pool.last_seq();
        for id in shared.reactor.unsettled_ids(peer) {
            let short = self.short_ids.of(&id);
            self.state.mark_known(id, short, seq);
        }
        // A session that had the go before, such as one the pool's restart
        // reopens, may not have read everything. It starts again from the
        // snapshot, as a resync does.
        let state = &mut self.state;
        state.announced.retain(|id, _| pool.holds(id));
        state.held.retain(|id| pool.holds(id));
        state.cursor = seq;
        if pool.live() {
            for id in pool.ids() {
                let short = self.short_ids.of(&id);
                state.unpark(id, short, seq, || shared.reactor.holds_for(peer, id));
                if !withheld(self.drift, &id, pool.size(&id))
                    && !state.announced.contains_key(&id)
                    && !(state.skips(id, short) || shared.reactor.holds_for(peer, id))
                {
                    state.announced.insert(id, seq);
                    state.held.remove(id);
                    shared.effects.push(RelayEffect::Advert { session, id });
                }
            }
        }
        state.parked = Default::default();
        // Without a `Hello` it could never be asked, so its announcements
        // wait for one.
        self.take_waiting(shared, pool);
    }

    /// Whether it takes announced ids into the table now: it has the go and
    /// its peer's `Hello`, and its peer isn't cooling.
    fn may_take(&self, shared: &Shared) -> bool {
        let peer = self.state.peer;
        self.state.hello.is_some()
            && shared.reactor.has_go(peer, self.session)
            && !shared.reactor.is_cooling(peer, self.now)
    }

    /// Takes the ids it kept waiting into the table, once it may. Each keeps
    /// the credit slot it held.
    fn take_waiting(&mut self, shared: &mut Shared, pool: &dyn PoolView) {
        if self.state.waiting.is_empty() || !self.may_take(shared) {
            return;
        }
        let waiting: Vec<(UnminedTxId, u32)> = std::mem::take(&mut self.state.waiting)
            .into_iter()
            .collect();
        let ids = waiting.iter().map(|(id, _)| (*id, self.short_ids.of(id)));
        self.state.mark_all_known(ids, pool.last_seq());
        self.take_ids(shared, pool, &waiting);
    }

    /// Takes announced ids into this session, which has the go: its pending
    /// set, and the table.
    fn take_ids(
        &mut self,
        shared: &mut Shared,
        pool: &dyn PoolView,
        entries: &[(UnminedTxId, u32)],
    ) {
        let mut fresh = Vec::new();
        let mut taken: HashSet<UnminedTxId> = HashSet::default();
        let state = &mut self.state;
        for (id, size) in entries.iter().copied() {
            // Announcing an id while a request for it is outstanding says
            // the peer has it now. A `NotFound` for that request, which can
            // arrive later on the other stream, is still the peer's try, but
            // leaves what the peer told this node alone, and the
            // announcement is taken afresh once that request ends. So both
            // orders of the two end the same way.
            if size > shared.max_tx_bytes {
                continue;
            }
            if state.requests.contains_key(&id) {
                state.reannounced.insert(id, size);
            }
            if pool.holds(&id) {
                continue;
            }
            let entry = shared.wanted.entry(id);
            let current = entry.map(|entry| entry.generation);
            // A peer that tried this entry is not asked again, however often
            // it announces the id, until the entry ends.
            if current.is_some_and(|generation| shared.wanted.has_tried(state.peer, id, generation))
            {
                continue;
            }
            let already = current.is_some_and(|generation| state.holds(id, generation));
            // A request whose fetch was given up, such as one for an older
            // generation, does not stop a fresh announcement. The id is asked
            // for again only once that request is answered.
            let busy = state.reserving.contains_key(&id)
                || state
                    .requests
                    .get(&id)
                    .is_some_and(|request| request.reservation.is_some())
                || current.is_some_and(|generation| state.submissions.holds(id, generation));
            if already || busy || !taken.insert(id) {
                continue;
            }
            fresh.push((id, size));
        }
        // Credit already bounds what the session holds, so every fresh id is
        // taken.
        for (id, size) in fresh {
            // The set keeps one reference per id, and one it still holds
            // here names an entry that ended, which its next read of the
            // ring would drop.
            if let Some(stale) = self.state.pending.of(id) {
                self.drop_decided(shared, id, stale.generation);
            }
            // A cooling peer's id waiting here can be taken first by a
            // `NotFound` that its announcement overtook, and moves its slot.
            self.state.waiting.shift_remove(&id);
            let generation = shared.wanted.hold(id, self.session, self.now);
            self.state.pending.push(Pending {
                id,
                generation,
                size,
            });
            file(&mut self.state, &shared.wanted, id);
        }
    }

    /// Reconsiders announcing `id` to its peer, as a read of its admission
    /// would: at once inside its window, after the advert delay outside it,
    /// or not at all if the peer is still one to skip. The delay counts
    /// from `seen`, when the session first read the admission, if it did.
    fn reconsider_advert(
        &mut self,
        shared: &mut Shared,
        pool: &dyn PoolView,
        id: UnminedTxId,
        seen: Option<Time>,
    ) {
        if !pool.live() || !pool.holds(&id) {
            return;
        }
        let (peer, session) = (self.state.peer, self.session);
        let short = self.short_ids.of(&id);
        let state = &mut self.state;
        if !shared.reactor.has_go(peer, session)
            || withheld(self.drift, &id, pool.size(&id))
            || state.announced.contains_key(&id)
            || state.held.contains(id)
            || state.skips(id, short)
            || shared.reactor.holds_for(peer, id)
        {
            return;
        }
        let rank = shared.reactor.rank(session);
        let window = shared.fan_out.window(pool.size(&id));
        let now = self.now;
        let due = seen
            .unwrap_or(now)
            .saturating_add(shared.fan_out.advert_delay);
        let at_once = rank.is_some_and(|rank| rank < window) || due <= now;
        if at_once {
            state.announced.insert(id, pool.last_seq());
            shared.effects.push(RelayEffect::Advert { session, id });
        } else {
            // One timer stands for every advert due then.
            if state.held.push(id, due, short) {
                self.timers.push(due, Timer::Held);
            }
            self.held_due = Some(self.held_due.map_or(due, |held| held.min(due)));
        }
    }

    /// Sends held adverts that are due.
    fn release_adverts(&mut self, shared: &mut Shared, pool: &dyn PoolView) {
        let now = self.now;
        if self.ended || self.held_due.is_none_or(|due| due > now) {
            return;
        }
        let due = self.state.held.take_due(now);
        self.held_due = self.state.held.first_due();
        let (peer, session) = (self.state.peer, self.session);
        for (id, short) in due {
            let state = &mut self.state;
            if pool.holds(&id)
                && !withheld(self.drift, &id, pool.size(&id))
                && !state.announced.contains_key(&id)
                && !(state.skips(id, short) || shared.reactor.holds_for(peer, id))
            {
                state.announced.insert(id, pool.last_seq());
                shared.effects.push(RelayEffect::Advert { session, id });
            }
        }
    }

    /// This session's peer tried `id` in `generation`: it answered
    /// `NotFound`, missed the deadline, ended with the claim out, or
    /// supplied a body the pool rejected without settling the id. It is not
    /// asked for this entry again. This session drops its reference now, and
    /// the peer's others when they read the ring. Once no holder is left,
    /// the entry ends.
    fn tried(&mut self, shared: &mut Shared, id: UnminedTxId, generation: EntryGen) {
        shared.tried(self.state.peer, id, generation);
        self.drop_tried_reference(shared, id, generation);
    }

    /// Drops this session's pending reference to `id` in `generation`,
    /// which its peer tried.
    fn drop_tried_reference(&mut self, shared: &mut Shared, id: UnminedTxId, generation: EntryGen) {
        if self.state.take_pending_of(id, generation).is_some() {
            shared.wanted.unhold(id, generation);
        }
    }

    /// Applies request deadlines that passed.
    fn expire(&mut self, shared: &mut Shared) {
        let now = self.now;
        let mut missed = Vec::new();
        let mut unresponsive = false;
        while let Some((at, timer)) = self.timers.first() {
            if at > now {
                break;
            }
            self.timers.pop_first();
            if !self.timer_stands(at, timer) {
                continue;
            }
            match timer {
                Timer::Deadline(id) => missed.push(id),
                Timer::GiveUp(_) => unresponsive = true,
                // The IO looks at the adverts after every step, and every
                // step ends by granting what it may.
                Timer::Held | Timer::Have | Timer::Grant => {}
            }
        }
        // In the order of a walk over the session's requests, so the effects
        // come out as that walk made them.
        missed.sort_by_key(|id| self.state.requests.get_index_of(id));
        // A deadline set twice to the same time has two timers.
        missed.dedup();
        // A late peer is asked for less at once, as block sync's window dips
        // once per batch of timeouts. A fetch the pool cancelled counts too,
        // since the peer was still late.
        if !missed.is_empty() {
            self.state.window = (self.state.window / 2).max(1);
        }
        let mut freed = Vec::new();
        for id in missed {
            let request = self.state.requests.get_mut(&id).expect("the timer stands");
            // The wire deadline runs whether or not the pool still holds
            // the reservation: a fetch the pool cancelled is no try, but
            // left unanswered it still ends the session.
            let span = request.deadline.saturating_sub(request.sent);
            let gives_up_at = request.deadline.saturating_add(span);
            request.gives_up_at = Some(gives_up_at);
            if let Some(reservation) = request.reservation.take() {
                freed.push((id, request.generation, reservation));
            }
            // Both can be due at once when the input comes late.
            if gives_up_at <= now {
                unresponsive = true;
            } else {
                self.timers.push(gives_up_at, Timer::GiveUp(id));
            }
        }
        for (id, generation, reservation) in freed {
            // A missed deadline is the peer's try at this entry.
            self.tried(shared, id, generation);
            self.reservations.remove(&reservation);
            shared.give_back(reservation);
            shared
                .wanted
                .release(id, generation, self.session, now, false);
        }
        // A request on the wire stays written until it is answered, so a
        // peer that leaves one unanswered for a further deadline stalled,
        // and loses the session, which frees its slots.
        if unresponsive {
            self.stalled(shared);
        }
    }

    /// End a stalled transaction relay session and give the peer time to recover.
    fn stalled(&mut self, shared: &mut Shared) {
        shared.reactor.stalled(self.state.peer, self.now);
        shared.effects.push(RelayEffect::Park {
            session: self.session,
        });
        self.end_session(shared);
    }

    /// Its peer stopped reading what this node writes: the IO found one of
    /// its writers' queues full, or a write passed the transport's write
    /// deadline. See [`Self::stalled`].
    pub(crate) fn stopped_reading(&mut self, shared: &mut Shared, pool: &dyn PoolView, now: Time) {
        self.enter(shared, pool, now);
        if !self.ended {
            self.stalled(shared);
        }
        self.settle(shared, pool);
    }

    /// Claims and starts reserve calls while this session has free slots,
    /// its oldest ready id first. During a backoff it waits in line and makes
    /// one call each time its turn comes. While its peer's quarter of
    /// `Consumer::Tx` is full ([`Self::part_full`]) it claims nothing.
    fn fill(&mut self, shared: &mut Shared, pool: &dyn PoolView) {
        loop {
            self.refile_ring(shared);
            let Some(pending) = self.next_claim(shared, pool) else {
                return shared.wanted.leave(self.session);
            };
            let chance = match shared.wanted.admission(self.session, self.now) {
                Admission::Closed => return,
                Admission::Open => None,
                Admission::Chance(chance) => Some(chance),
            };
            shared
                .wanted
                .claim(pending.id, pending.generation, self.session);
            let call = shared.new_call();
            self.state.reserving.insert(
                pending.id,
                Reserving {
                    pending,
                    chance,
                    call,
                },
            );
            self.calls.insert(
                call,
                Call {
                    id: pending.id,
                    tip: pool.tip(),
                },
            );
            shared.effects.push(RelayEffect::Reserve {
                call,
                id: pending.id,
            });
        }
    }

    /// The caller of `call` receives the pool's answer.
    fn deliver(
        &mut self,
        shared: &mut Shared,
        pool: &dyn PoolView,
        call: CallId,
        made: Call,
        answer: Result<Granted, Unreserved>,
    ) {
        let (id, session, now) = (made.id, self.session, self.now);
        let Some(reserving) = self
            .state
            .reserving
            .get(&id)
            .filter(|reserving| reserving.call == call)
            .copied()
        else {
            return shared.answer_unknown(answer);
        };
        self.state.reserving.shift_remove(&id);
        let Reserving {
            pending, chance, ..
        } = reserving;
        let peer = self.state.peer;
        // A rejection holds only for the chain it was made on. The caller
        // knows the tip it called at and the one it holds now, and a
        // same-height reorg changes the tip's hash.
        let chain_unchanged = pool.tip() == made.tip;
        let still_claimed = shared
            .wanted
            .current(id, pending.generation)
            .is_some_and(|entry| entry.claim == Some(session));
        let wanted = &mut shared.wanted;
        match answer {
            Err(Unreserved::Stopped) => {
                // The core stopped. `tx-relay` claims nothing more.
                shared.stopped = true;
                wanted.release(id, pending.generation, session, now, false);
                pass_on(wanted, chance);
            }
            Ok(granted) if granted.cancelled => {
                // A cancelled token says nothing about why, so it decides
                // nothing: the slot goes back and the id is asked about
                // again, and the current pool answers.
                wanted.granted(now, chance);
                shared.give_back(granted.reservation);
                shared
                    .wanted
                    .release(id, pending.generation, session, now, false);
            }
            Ok(granted) => {
                wanted.granted(now, chance);
                let cooling = shared.reactor.is_cooling(peer, now);
                // A pause can start while the pool answers a reservation.
                // Return that slot without starting a request timer.
                let ready = still_claimed && pool.live() && !cooling;
                if ready && !granted.has_room {
                    self.state.pending.defer_offer(id, pending.generation, now);
                    wanted.release(id, pending.generation, session, now, false);
                    shared.give_back(granted.reservation);
                } else if ready && self.pause.try_commit() {
                    self.state.send(pending, granted.reservation, now);
                    // Sending moves every unmissed deadline of the session.
                    for (id, request) in &self.state.requests {
                        if request.gives_up_at.is_none() {
                            self.timers.push(request.deadline, Timer::Deadline(*id));
                        }
                    }
                    self.reservations.insert(granted.reservation, id);
                    shared.effects.push(RelayEffect::Ask { session, id });
                } else {
                    if ready {
                        metrics::counter!("zakura.p2p.tx_relay.pause_grant_returned").increment(1);
                    }
                    shared.give_back(granted.reservation);
                    shared
                        .wanted
                        .release(id, pending.generation, session, now, cooling);
                }
            }
            Err(Unreserved::NoRoom) => {
                wanted.release_no_room(id, pending.generation, session, now);
                wanted.no_room(now, chance);
            }
            Err(Unreserved::Pending) => {
                wanted.release_pending(id, pending.generation, session, now);
                pass_on(wanted, chance);
            }
            Err(Unreserved::Pooled) => {
                // It settles the id only if the caller's current snapshot
                // still holds it: the pool may have restarted since. The
                // pool answers `Pooled` by mined id, so the check is by
                // mined id too: another authorizing-data variant settles it.
                let pooled = pool.holds_mined(&id.mined_id());
                wanted.release(id, pending.generation, session, now, !pooled);
                if pooled {
                    wanted.decide(id, pending.generation);
                }
                pass_on(wanted, chance);
            }
            Err(Unreserved::Rejected { scope }) => {
                // The same rule as a verdict's rejection.
                let remembered =
                    chain_unchanged && pool.live() && !matches!(scope, RejectionScope::Uncached);
                wanted.release(id, pending.generation, session, now, !remembered);
                if remembered {
                    wanted.decide(id, pending.generation);
                }
                pass_on(wanted, chance);
            }
            Err(Unreserved::Inactive) => {
                // The pool turned off, perhaps before a snapshot said so. The
                // id waits a retry delay, so a missed turn-off and on again
                // costs one delay, not a busy loop.
                wanted.release(id, pending.generation, session, now, true);
                pass_on(wanted, chance);
            }
        }
    }

    /// Ids reserving, requested or awaiting a verdict on this session, with
    /// what its peer's ended sessions left: what its window counts.
    fn in_flight(&self, shared: &Shared) -> usize {
        self.state
            .in_flight()
            .saturating_add(shared.reactor.unsettled_count(self.state.peer))
    }

    /// The oldest id this session may claim now, if it has a free slot.
    fn next_claim(&self, shared: &Shared, pool: &dyn PoolView) -> Option<Pending> {
        if self.ended || self.part_full || !pool.live() || shared.stopped {
            return None;
        }
        if self.pause.active() {
            if self.holds_pending() {
                metrics::counter!("zakura.p2p.tx_relay.pause_fetch_deferred").increment(1);
            }
            return None;
        }
        let (peer, session, state) = (self.state.peer, self.session, &self.state);
        if !shared.reactor.has_go(peer, session) || shared.reactor.is_cooling(peer, self.now) {
            return None;
        }
        let hello = state.hello?;
        debug_assert!(state.window <= hello.serves, "the Hello caps the window");
        if self.in_flight(shared) >= state.window {
            if state.pending.len() != 0 {
                metrics::counter!("zakura.p2p.tx_relay.window_full_pending").increment(1);
            }
            return None;
        }
        let asked = state.asked_bytes();
        // The id ready longest goes first: since its first announcement, or
        // since its retry delay ended. Neither fresh work nor retries starve
        // the other. The filed entries are in that order, and one filed
        // later than now is still in its retry delay, as is every one after
        // it, since an entry is ready no earlier than its retry time.
        for ((ready, _), pending) in state.pending.ready() {
            if ready > self.now {
                return None;
            }
            // A request given up but still on the wire, or a reserve call,
            // for the id holds it back.
            if state.requests.contains_key(&pending.id) || state.reserving.contains_key(&pending.id)
            {
                continue;
            }
            // The oldest ready id waits for bytes to free rather than let
            // smaller ones keep passing it.
            if asked.saturating_add(u64::from(pending.size)) > MAX_OUTSTANDING_BYTES {
                return None;
            }
            return Some(pending);
        }
        None
    }

    /// Files again every id the ring says changed since this session last
    /// read it, or every id it holds if it fell behind.
    fn refile_ring(&mut self, shared: &mut Shared) {
        if self.state.pending.len() == 0 {
            self.ring_cursor = shared.wanted.ring_end();
            return;
        }
        let (changes, end) = shared.wanted.changes_since(self.ring_cursor, self.session);
        self.ring_cursor = end;
        let ids: Vec<UnminedTxId> = match changes {
            Changes::Ids(ids) => ids,
            Changes::Overrun => self
                .state
                .pending
                .iter()
                .map(|pending| pending.id)
                .collect(),
        };
        for id in ids {
            self.refile(shared, id);
        }
    }

    /// Files `id` again if this session holds it. A reference to an entry
    /// that was decided, or to an older generation, goes, and so does a
    /// fetch of it this session still had. A reference to an entry its peer
    /// tried goes too.
    fn refile(&mut self, shared: &mut Shared, id: UnminedTxId) {
        let Some(held) = self.state.pending.of(id) else {
            return;
        };
        let current = shared.wanted.entry(id).map(|entry| entry.generation);
        if current != Some(held.generation) {
            self.drop_decided(shared, id, held.generation);
            return;
        }
        if shared
            .wanted
            .has_tried(self.state.peer, id, held.generation)
        {
            self.drop_tried_reference(shared, id, held.generation);
        } else {
            file(&mut self.state, &shared.wanted, id);
        }
    }

    /// Drops this session's references to `id` in `generation`, which was
    /// decided, and gives back a fetch of it the session still had.
    fn drop_decided(&mut self, shared: &mut Shared, id: UnminedTxId, generation: EntryGen) {
        self.state.drop_decided(id, generation);
        if let Some(reservation) = self
            .state
            .requests
            .get_mut(&id)
            .filter(|request| request.generation == generation)
            .and_then(|request| request.reservation.take())
        {
            self.reservations.remove(&reservation);
            shared.give_back(reservation);
        }
        if let Some(reserving) = self
            .state
            .reserving
            .get(&id)
            .filter(|reserving| reserving.pending.generation == generation)
            .copied()
        {
            self.state.reserving.shift_remove(&id);
            pass_on(&mut shared.wanted, reserving.chance);
        }
    }
}

/// Passes on the chance a call was made with, if it had one.
fn pass_on(wanted: &mut super::wanted::WantedIds, chance: Option<Chance>) {
    if let Some(chance) = chance {
        wanted.pass_on(chance);
    }
}

/// Something of one session's that comes due with no input. Each names
/// where its time is kept, which [`PeerMachine::timer_stands`] reads.
#[derive(Copy, Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) enum Timer {
    /// A request's wire deadline, while it has not missed it.
    Deadline(UnminedTxId),
    /// A request that missed its deadline ends the session at this time.
    GiveUp(UnminedTxId),
    /// One of the held adverts comes due.
    Held,
    /// The session may try its next `Have` again.
    Have,
    /// The session may grant its peer more `Have` credit.
    Grant,
}

/// Timers in the order they come due, so the next is at the front. A timer
/// is added each time its source sets a time. A held advert's timer is not
/// taken out when the advert leaves another way, so one may no longer stand;
/// readers check. Every other kind has one time at once, so a newer push
/// replaces the older entry, and repeated sends cannot pile them up.
#[derive(Clone, Debug, Default)]
pub(crate) struct Timers {
    pub(crate) set: std::collections::BTreeMap<(Time, u64), Timer>,
    /// Where each timer of a kind with one time at once sits in `set`.
    pub(crate) latest: HashMap<Timer, (Time, u64)>,
    next: u64,
}

impl Timers {
    /// Adds `timer`, due at `at`, in place of any earlier entry of the same
    /// request.
    pub(crate) fn push(&mut self, at: Time, timer: Timer) {
        self.next = self.next.saturating_add(1);
        let key = (at, self.next);
        // A held advert's timer stands for every advert due then, so each
        // distinct due time keeps its own.
        if !matches!(timer, Timer::Held) {
            if let Some(old) = self.latest.insert(timer, key) {
                self.set.remove(&old);
            }
        }
        self.set.insert(key, timer);
    }

    /// The first timer, if any.
    pub(crate) fn first(&self) -> Option<(Time, Timer)> {
        self.set
            .first_key_value()
            .map(|((at, _), timer)| (*at, *timer))
    }

    /// Takes the first timer out.
    pub(crate) fn pop_first(&mut self) {
        if let Some((key, timer)) = self.set.pop_first() {
            if self.latest.get(&timer) == Some(&key) {
                self.latest.remove(&timer);
            }
        }
    }

    /// Every timer, first due first.
    fn iter(&self) -> impl Iterator<Item = (Time, Timer)> + '_ {
        self.set.iter().map(|((at, _), timer)| (*at, *timer))
    }
}

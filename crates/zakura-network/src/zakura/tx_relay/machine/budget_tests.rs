//! The machine's bounds with 100 sessions: a full pool costs a few refused
//! reserves per `NoRoom` backoff, nothing the machine keeps grows past what
//! its sessions hold, and `Have` credit keeps every honest announcement
//! however the other sessions fill their own.

use std::time::Duration;

use zakura_chain::transaction::{self, UnminedTxId};

use std::collections::{BTreeMap, VecDeque};

use zakura_node_services::mempool::port::{Change, RejectionScope, ReservationId};
use zakura_rt::collections::{HashMap, HashSet};

use super::{
    peer::{max_span, PeerState},
    tests::{body, hello, on, script_len, SIZE},
    CallId, CloseReason, Granted, Mail, Mirror, PeerKey, PeerMachine, RelayConfig, RelayEffect,
    RelayMachine, SessionId, Shared, Unreserved, Verdict, Violation, GRANT_INTERVAL, GRANT_MIN,
    HAVE_CREDIT, MAX_SERVES, NO_ROOM_FIRST,
};
use crate::zakura::tx_relay::wire::MAX_HAVE_ENTRIES;

/// The number of sessions the bounds are for.
const SESSIONS: u64 = 100;

/// The reserve calls among `effects`.
fn reserves(effects: &[RelayEffect]) -> Vec<CallId> {
    effects
        .iter()
        .filter_map(|effect| match effect {
            RelayEffect::Reserve { call, .. } => Some(*call),
            _ => None,
        })
        .collect()
}

/// A full pool costs a few refused reserves per `NoRoom` backoff, not one per
/// session: those in flight when the first `NoRoom` lands, then one probe
/// per backoff.
#[test]
fn refused_reserves_per_backoff_stay_within_those_in_flight_plus_the_probe() {
    let script = script_len();
    let mut machine = RelayMachine::new(
        RelayConfig {
            fan_out: super::FanOut::default(),
            short_id_key: 7,
        },
        on(Vec::new()),
        Vec::new(),
    );
    let mut now = Duration::ZERO;
    // Every session announces five ids of its own.
    for peer in 0..SESSIONS {
        let session = machine.connect(PeerKey(peer), false, now);
        machine.hello(session, hello(), now);
        let first = u32::try_from(peer).expect("small") * 5;
        let announced: Vec<(UnminedTxId, u32)> = (first..first + 5)
            .map(|n| (body(n, script).id(), SIZE))
            .collect();
        machine.have(session, &announced, now);
    }
    let in_flight = reserves(&machine.take_effects());
    assert!(!in_flight.is_empty(), "the sessions reserve");
    let mut refused = 0;
    for call in &in_flight {
        machine.reserve_answer(*call, Err(Unreserved::NoRoom), now);
        refused += 1;
    }
    // Every call in flight is refused, and none starts in its place.
    assert!(reserves(&machine.take_effects()).is_empty());

    // Each backoff ends with exactly one probe, which is refused again.
    let mut probes = 0;
    let mut backoff = NO_ROOM_FIRST;
    for _ in 0..3 {
        now += backoff;
        machine.tick(now);
        let calls = reserves(&machine.take_effects());
        assert_eq!(calls.len(), 1, "one probe per backoff, at {now:?}");
        for call in calls {
            machine.reserve_answer(call, Err(Unreserved::NoRoom), now);
            probes += 1;
        }
        assert!(reserves(&machine.take_effects()).is_empty());
        backoff = backoff.saturating_mul(2);
    }
    assert_eq!(refused + probes, in_flight.len() + 3);

    // Room again: each grant to the probe passes it on, until every session
    // had its turn and nobody waits. No time passes.
    now += backoff;
    machine.tick(now);
    let mut granted = 0;
    loop {
        let calls = reserves(&machine.take_effects());
        if calls.is_empty() {
            break;
        }
        for call in calls {
            granted += 1;
            machine.reserve_answer(
                call,
                Ok(Granted {
                    has_room: true,
                    reservation: zakura_node_services::mempool::port::ReservationId(granted),
                    cancelled: false,
                }),
                now,
            );
        }
    }
    assert_eq!(granted, SESSIONS * 5, "every id is fetched");
    machine.assert_invariants();
}

/// The node's own full pool, which it announces to every session.
const POOL: u32 = 8_000;

/// The many-sessions load the plan names, in one run: 100 sessions, each
/// spending its whole credit on the same ids, beside a full pool of other
/// transactions the node holds and announces, which stays full through
/// repeated `NoRoom` backoffs, then rounds in which every grant's request
/// misses its deadline and releases its slot before the peer answers
/// `NotFound`, with the actor falling off the pool's change log after each
/// round. The refused reserves per backoff stay within the budget, and
/// nothing the machine keeps grows past what its sessions hold.
#[test]
fn a_full_load_keeps_its_budgets_and_its_state_bounded() {
    let script = script_len();
    // A full pool the node holds, apart from the ids the peers announce.
    let pooled: Vec<(UnminedTxId, u32)> = (0..POOL)
        .map(|n| (body(1_000_000 + n, script).id(), SIZE))
        .collect();
    let mut machine = RelayMachine::new(
        RelayConfig {
            fan_out: super::FanOut::default(),
            short_id_key: 7,
        },
        on(pooled.clone()),
        pooled.clone(),
    );
    let mut now = Duration::ZERO;
    let credit = u32::try_from(HAVE_CREDIT).expect("small");
    let ids: Vec<(UnminedTxId, u32)> = (0..credit).map(|n| (body(n, script).id(), SIZE)).collect();
    let mut sessions = Vec::new();
    for peer in 0..SESSIONS {
        let session = machine.connect(PeerKey(peer), false, now);
        machine.hello(session, hello(), now);
        machine.have(session, &ids, now);
        sessions.push(session);
    }
    // Every session holds every id it was granted, whatever the others
    // hold, and has no credit left to grant.
    for (n, session) in sessions.iter().enumerate() {
        let state = machine.session(*session).expect("live");
        assert_eq!(
            state.pending.len(),
            HAVE_CREDIT,
            "session {n}'s pending set"
        );
        assert_eq!(state.free_credit(), 0, "session {n}'s credit is spent");
    }
    // Sessions that have not sent their `Hello` keep what they were
    // announced while they wait, within their own credit.
    let silent: Vec<_> = (0..4)
        .map(|n| {
            let session = machine.connect(PeerKey(SESSIONS + n), false, now);
            machine.have(session, &ids, now);
            session
        })
        .collect();
    for (n, session) in silent.iter().enumerate() {
        let state = machine.session(*session).expect("live");
        assert_eq!(state.waiting.len(), HAVE_CREDIT, "silent session {n}");
        assert_eq!(state.slots(), HAVE_CREDIT, "waiting ids hold their slots");
    }
    // Once one may fetch, what it kept joins its pending set, every id of
    // it, in the slots it already held.
    machine.hello(silent[0], hello(), now);
    let state = machine.session(silent[0]).expect("live");
    assert_eq!(
        state.pending.len(),
        HAVE_CREDIT,
        "it takes every id it kept"
    );
    assert_eq!(state.slots(), HAVE_CREDIT, "and counts each once");
    let mut late = Vec::new();
    for n in 0..SESSIONS {
        let session = machine.connect(PeerKey(2 * SESSIONS + n), false, now);
        machine.have(session, &ids, now);
        machine.hello(session, hello(), now);
        late.push(session);
    }
    let live: Vec<SessionId> = machine.session_ids().collect();
    let slots: usize = live
        .iter()
        .filter_map(|session| machine.session(*session))
        .map(PeerState::slots)
        .sum();
    assert!(slots <= live.len() * HAVE_CREDIT, "records stay bounded");
    for session in silent.into_iter().chain(late) {
        machine.end(session, now);
    }
    assert_eq!(machine.wanted().len(), HAVE_CREDIT);
    let sessions_count = usize::try_from(SESSIONS).expect("small");

    // A full pool: those in flight are refused, then one probe a backoff.
    let in_flight = reserves(&machine.take_effects());
    assert!(in_flight.len() <= sessions_count * MAX_SERVES);
    for call in &in_flight {
        machine.reserve_answer(*call, Err(Unreserved::NoRoom), now);
    }
    assert!(reserves(&machine.take_effects()).is_empty());
    let mut backoff = NO_ROOM_FIRST;
    for _ in 0..3 {
        now += backoff;
        machine.tick(now);
        let calls = reserves(&machine.take_effects());
        assert_eq!(calls.len(), 1, "one probe per backoff under a full load");
        machine.reserve_answer(calls[0], Err(Unreserved::NoRoom), now);
        backoff = backoff.saturating_mul(2);
    }

    let mut reservation = 0;
    // Reserve calls the last round's answers started, which this one grants.
    let mut carried: Vec<CallId> = Vec::new();
    for round in 0..5 {
        now += backoff;
        machine.tick(now);
        // Every reserve is granted, and each grant sends a request.
        let mut granted = 0;
        loop {
            let mut calls = std::mem::take(&mut carried);
            calls.extend(reserves(&machine.take_effects()));
            if calls.is_empty() {
                break;
            }
            for call in calls {
                reservation += 1;
                granted += 1;
                machine.reserve_answer(
                    call,
                    Ok(Granted {
                        has_room: true,
                        reservation: zakura_node_services::mempool::port::ReservationId(
                            reservation,
                        ),
                        cancelled: false,
                    }),
                    now,
                );
            }
        }
        assert!(granted > 0, "round {round}: the sessions fetch");
        assert!(machine.reservations_held() <= sessions_count * MAX_SERVES);
        // Each request misses its deadline and gives its slot back, which
        // a session that holds the id and has a free slot claims.
        while machine.reservations_held() > 0 {
            now = machine.next_deadline().expect("a deadline is pending");
            machine.tick(now);
            carried.extend(reserves(&machine.take_effects()));
        }
        // The peers answer late, before their sessions give up on them.
        for session in &sessions {
            let asked: Vec<UnminedTxId> = machine
                .session(*session)
                .map(|state| state.requests.keys().copied().collect())
                .unwrap_or_default();
            for id in asked {
                machine.not_found(*session, id, now);
            }
        }
        carried.extend(reserves(&machine.take_effects()));
        // The actor falls off the pool's change log.
        machine.pool_resynced(pooled.clone(), on(pooled.clone()), now);
        carried.extend(reserves(&machine.take_effects()));

        assert_eq!(
            machine.session_ids().count(),
            sessions_count,
            "round {round}: none closed"
        );
        assert_eq!(machine.calls_in_flight(), carried.len());
        assert!(carried.len() <= sessions_count * MAX_SERVES);
        assert_eq!(
            machine.reservations_held(),
            0,
            "round {round}: every slot came back"
        );
        assert!(machine.wanted().len() <= HAVE_CREDIT);
        assert_eq!(
            machine.visible().len(),
            usize::try_from(POOL).expect("small"),
            "the pool stays full"
        );
        let adverts: usize = sessions
            .iter()
            .filter_map(|session| machine.session(*session))
            .map(|state| state.held.iter().count() + state.announced.iter().count())
            .sum();
        assert!(adverts > 0, "round {round}: the full pool is announced");
        for (id, _) in &ids {
            let holders = machine.wanted().entry(*id).map_or(0, |entry| entry.holders);
            assert!(holders <= sessions_count);
        }
        for session in &sessions {
            let state = machine.session(*session).expect("live");
            assert!(state.pending.len() <= HAVE_CREDIT);
            assert!(
                state.held.iter().count() + state.announced.iter().count()
                    <= 2 * usize::try_from(POOL).expect("small"),
                "round {round}: a session's adverts stay within the pool"
            );
            assert!(
                state.requests.is_empty(),
                "round {round}: every request answered"
            );
        }
        assert!(
            machine.timers_len() <= 4 * sessions_count * MAX_SERVES,
            "round {round}: {} timers kept",
            machine.timers_len()
        );
    }
    machine.assert_invariants();
}

/// A cheap distinct id: the machine only keys on ids.
fn plain_id(n: u64) -> UnminedTxId {
    let mut bytes = [0u8; 32];
    bytes[..8].copy_from_slice(&n.to_le_bytes());
    UnminedTxId::from_legacy_id(transaction::Hash(bytes))
}

/// How one scripted peer of the acceptance test behaves.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum Role {
    /// Never sends its `Hello`, so its ids wait for good.
    Silent,
    /// Never answers a request, so its session is parked.
    Staller,
    /// Answers `NotFound` at once and spends each grant on fresh ids.
    Refiller,
    /// Announced the honest peer's first ids before it connected, and
    /// answers `NotFound` at once.
    Echo,
    /// The honest peer, offering its whole pool through its credit.
    Honest,
}

/// A scripted peer: its role, the credit this node granted it, and the
/// ids it still has to announce, oldest first.
struct Scripted {
    role: Role,
    credit: usize,
    queue: VecDeque<UnminedTxId>,
}

/// Issue 2736's flood, against credit: 101 other sessions each hold their
/// whole credit, some never sending `Hello`, some stalling until they are
/// parked, some answering `NotFound` and refilling, and some naming the
/// honest peer's ids first. The honest peer then offers a whole pool through
/// its credit. After every pass each session stays within its credit, the
/// sessions hold at most their credit in all, and the honest peer is never
/// closed. The scripted pool rejects each honest reserve immediately.
/// This checks grant pacing through admission, before any body transfer.
#[test]
fn honest_announcements_reach_reservation_under_a_flood() {
    let config = RelayConfig {
        fan_out: super::FanOut::default(),
        short_id_key: 7,
    };
    let mut machine = RelayMachine::new(config, on(Vec::new()), Vec::new());
    let mut now = Duration::ZERO;
    let honest_ids: Vec<UnminedTxId> = (0..u64::from(POOL)).map(plain_id).collect();
    let mut fresh = u64::from(POOL);
    let mut fresh_ids = |count: usize| -> VecDeque<UnminedTxId> {
        (0..count)
            .map(|_| {
                fresh += 1;
                plain_id(fresh)
            })
            .collect()
    };
    let mut peers: BTreeMap<SessionId, Scripted> = BTreeMap::new();
    let roles = [
        (Role::Silent, 40),
        (Role::Staller, 40),
        (Role::Refiller, 10),
        (Role::Echo, 11),
    ];
    let mut key = 0;
    for (role, count) in roles {
        for _ in 0..count {
            key += 1;
            let session = machine.connect(PeerKey(key), false, now);
            if role != Role::Silent {
                machine.hello(session, hello(), now);
            }
            let queue = match role {
                Role::Echo => honest_ids[..HAVE_CREDIT].iter().copied().collect(),
                Role::Refiller => fresh_ids(2 * HAVE_CREDIT),
                _ => fresh_ids(HAVE_CREDIT),
            };
            let credit = HAVE_CREDIT;
            peers.insert(
                session,
                Scripted {
                    role,
                    credit,
                    queue,
                },
            );
        }
    }
    let send = |machine: &mut RelayMachine, peers: &mut BTreeMap<SessionId, Scripted>, now| {
        let mut sent = false;
        for (session, peer) in peers.iter_mut() {
            let take = peer.queue.len().min(peer.credit).min(MAX_HAVE_ENTRIES);
            if take == 0 || machine.session(*session).is_none() {
                continue;
            }
            peer.credit -= take;
            let entries: Vec<(UnminedTxId, u32)> =
                peer.queue.drain(..take).map(|id| (id, SIZE)).collect();
            machine.have(*session, &entries, now);
            sent = true;
        }
        sent
    };
    // The others spend their credit first, so the echoes name the honest
    // peer's ids before it connects.
    send(&mut machine, &mut peers, now);
    key += 1;
    let honest = machine.connect(PeerKey(key), false, now);
    machine.hello(honest, hello(), now);
    peers.insert(
        honest,
        Scripted {
            role: Role::Honest,
            credit: HAVE_CREDIT,
            queue: honest_ids.iter().copied().collect(),
        },
    );

    let mut decided: HashSet<UnminedTxId> = HashSet::default();
    let mut reservation = 0;
    for pass in 0..100_000 {
        let mut moved = send(&mut machine, &mut peers, now);
        let mut effects: VecDeque<RelayEffect> = machine.take_effects().into();
        while let Some(effect) = effects.pop_front() {
            moved = true;
            match effect {
                RelayEffect::Credit { session, add } => {
                    let peer = peers.get_mut(&session).expect("a scripted session");
                    peer.credit += usize::try_from(add).expect("small");
                    assert!(peer.credit <= HAVE_CREDIT, "relay/peer-credit-bound");
                }
                RelayEffect::Reserve { call, id } => {
                    let claim = machine.wanted().entry(id).and_then(|entry| entry.claim);
                    // The pool settles each of the honest peer's ids, and
                    // grants every other claim a slot.
                    let answer = if claim == Some(honest) {
                        decided.insert(id);
                        Err(Unreserved::Rejected {
                            scope: RejectionScope::ExactTip,
                        })
                    } else {
                        reservation += 1;
                        Ok(Granted {
                            has_room: true,
                            reservation: ReservationId(reservation),
                            cancelled: false,
                        })
                    };
                    machine.reserve_answer(call, answer, now);
                }
                RelayEffect::Ask { session, id } => match peers[&session].role {
                    Role::Refiller | Role::Echo => machine.not_found(session, id, now),
                    Role::Staller => {}
                    Role::Silent | Role::Honest => unreachable!("{session:?} is never asked"),
                },
                RelayEffect::Close { session, reason } => {
                    assert_ne!(
                        session, honest,
                        "the honest peer is never closed: {reason:?}"
                    );
                }
                _ => {}
            }
            effects.extend(machine.take_effects());
        }
        // Each session within its credit, and all within theirs.
        let live: Vec<SessionId> = machine.session_ids().collect();
        let mut slots = 0;
        for session in &live {
            let state = machine.session(*session).expect("live");
            assert!(
                state.slots() + state.granted <= HAVE_CREDIT,
                "relay/credit-bound"
            );
            slots += state.slots();
        }
        assert!(
            slots <= live.len() * HAVE_CREDIT,
            "total slots within credit"
        );
        assert!(live.contains(&honest), "the honest session stays open");
        if pass % 256 == 0 {
            machine.assert_invariants();
        }
        let state = machine.session(honest).expect("live");
        if peers[&honest].queue.is_empty() && state.slots() == 0 {
            break;
        }
        if !moved {
            now = machine
                .next_deadline()
                .expect("the honest peer waits on a timer");
            machine.tick(now);
        }
    }
    machine.assert_invariants();
    let all: HashSet<UnminedTxId> = honest_ids.into_iter().collect();
    assert_eq!(decided, all, "every honest announcement was decided");
    assert!(
        now <= max_span(),
        "credit pacing exceeded the reservation time bound: {now:?}"
    );
}

/// A decided id holds its credit slot until its session reads the
/// decision, and the step that reads it grants the slot back.
#[test]
fn a_decided_id_frees_its_slot_when_its_session_reads_it() {
    let ids: Vec<(UnminedTxId, u32)> = (0..200).map(|n| (plain_id(n), SIZE)).collect();
    let config = RelayConfig {
        fan_out: super::FanOut::default(),
        short_id_key: 7,
    };
    let mut shared = Shared::new(config);
    let pool = Mirror::new(&on(Vec::new()), Vec::new());
    let now = Duration::ZERO;
    let mut holder = PeerMachine::connect(&mut shared, &pool, PeerKey(1), now);
    holder.hello(&mut shared, &pool, hello(), now);
    let heard = holder.hear(&pool, ids.clone()).expect("within the credit");
    holder.have(&mut shared, &pool, &heard, now);
    assert_eq!(holder.state.slots(), ids.len());
    assert_eq!(holder.state.granted, HAVE_CREDIT - ids.len());
    shared.effects.clear();

    for (id, _) in &ids {
        let generation = shared.wanted.entry(*id).expect("wanted").generation;
        shared.wanted.decide(*id, generation);
    }
    assert_eq!(
        holder.state.slots(),
        ids.len(),
        "held until it reads the ring"
    );
    holder.tick(&mut shared, &pool, now);
    assert_eq!(
        holder.state.slots(),
        0,
        "dropped once it read the decisions"
    );
    let add = u32::try_from(ids.len()).expect("small");
    let session = holder.session();
    assert_eq!(shared.effects, [RelayEffect::Credit { session, add }]);
    assert_eq!(holder.state.granted, HAVE_CREDIT);
}

/// Ids a session keeps before the go hold their slots, and taking them in
/// moves each slot rather than counting it twice.
#[test]
fn waiting_ids_hold_their_slots_through_the_go() {
    let ids: Vec<(UnminedTxId, u32)> = (0..3).map(|n| (plain_id(n), SIZE)).collect();
    let config = RelayConfig {
        fan_out: super::FanOut::default(),
        short_id_key: 7,
    };
    let mut shared = Shared::new(config);
    let pool = Mirror::new(&on(Vec::new()), Vec::new());
    let now = Duration::ZERO;
    let mut first = PeerMachine::connect(&mut shared, &pool, PeerKey(1), now);
    first.hello(&mut shared, &pool, hello(), now);
    let mut second = PeerMachine::connect(&mut shared, &pool, PeerKey(1), now);
    second.hello(&mut shared, &pool, hello(), now);
    let heard = second.hear(&pool, ids.clone()).expect("within the credit");
    second.have(&mut shared, &pool, &heard, now);
    assert_eq!(second.state.waiting.len(), ids.len(), "it waits for the go");
    assert_eq!(second.state.slots() + second.state.granted, HAVE_CREDIT);

    first.end_session(&mut shared);
    second.read_mail(&mut shared, &pool, Mail::Go);
    assert_eq!(second.state.pending.len(), ids.len());
    assert_eq!(second.state.slots(), ids.len(), "one slot per id");
    assert_eq!(second.state.slots() + second.state.granted, HAVE_CREDIT);
}

/// A replacement session gets fresh credit on both sides at once, while
/// the session it replaces still holds its ids, so one connection holds at
/// most two windows. Once the old session ends, the replacement takes its
/// ids in, in the slots they held.
#[test]
fn a_replacement_holds_at_most_a_second_window() {
    let config = RelayConfig {
        fan_out: super::FanOut::default(),
        short_id_key: 7,
    };
    let mut machine = RelayMachine::new(config, on(Vec::new()), Vec::new());
    let now = Duration::ZERO;
    let credit = u64::try_from(HAVE_CREDIT).expect("small");
    let window = |first: u64| -> Vec<(UnminedTxId, u32)> {
        (first..first + credit)
            .map(|n| (plain_id(n), SIZE))
            .collect()
    };
    let old = machine.connect(PeerKey(1), false, now);
    machine.hello(old, hello(), now);
    machine.have(old, &window(0), now);
    let new = machine.connect(PeerKey(1), false, now);
    machine.hello(new, hello(), now);
    let fresh = machine.session(new).expect("live");
    assert_eq!(
        (fresh.granted, fresh.peer_credit),
        (HAVE_CREDIT, HAVE_CREDIT)
    );
    machine.have(new, &window(credit), now);
    let held: usize = [old, new]
        .iter()
        .filter_map(|session| machine.session(*session))
        .map(PeerState::slots)
        .sum();
    assert_eq!(held, 2 * HAVE_CREDIT, "two windows while both are live");

    machine.end(old, now);
    let state = machine.session(new).expect("it has the go");
    assert_eq!(state.pending.len(), HAVE_CREDIT);
    assert_eq!(state.slots() + state.granted, HAVE_CREDIT);
}

/// A `Have` past the session's credit closes its connection on row 17,
/// whether one frame passes it or a later one does, as two frames the IO
/// merges do. Up to the credit, nothing closes.
#[test]
fn a_have_past_the_credit_closes() {
    let config = RelayConfig {
        fan_out: super::FanOut::default(),
        short_id_key: 7,
    };
    let overrun = CloseReason::Violation(Violation::CreditOverrun);
    let closed = |effects: Vec<RelayEffect>| {
        effects
            .into_iter()
            .any(|effect| matches!(effect, RelayEffect::Close { reason, .. } if reason == overrun))
    };
    let half: Vec<(UnminedTxId, u32)> = (0..600).map(|n| (plain_id(n), SIZE)).collect();
    let more: Vec<(UnminedTxId, u32)> = (600..1_200).map(|n| (plain_id(n), SIZE)).collect();
    let mut machine = RelayMachine::new(config, on(Vec::new()), Vec::new());
    let now = Duration::ZERO;
    let session = machine.connect(PeerKey(1), false, now);
    machine.hello(session, hello(), now);
    machine.have(session, &half, now);
    assert!(!closed(machine.take_effects()), "within the credit");
    machine.have(session, &more, now);
    assert!(closed(machine.take_effects()), "the second frame passes it");
    assert!(machine.session(session).is_none());

    let merged: Vec<(UnminedTxId, u32)> = half.into_iter().chain(more).collect();
    let session = machine.connect(PeerKey(2), false, now);
    machine.have(session, &merged[..=HAVE_CREDIT], now);
    assert!(
        closed(machine.take_effects()),
        "one past it, before any Hello"
    );
}

/// A session grants only once [`GRANT_MIN`] slots are free, all of them in
/// one grant, and at most once per [`GRANT_INTERVAL`]: a grant that has to
/// wait sets the timer that sends it. While its peer is short of credit, it
/// looks for decided ids once per interval.
#[test]
fn grants_wait_for_grant_min_and_their_interval() {
    let config = RelayConfig {
        fan_out: super::FanOut::default(),
        short_id_key: 7,
    };
    let mut shared = Shared::new(config);
    let pool = Mirror::new(&on(Vec::new()), Vec::new());
    let mut now = Duration::ZERO;
    let ids: Vec<(UnminedTxId, u32)> = (0..u64::try_from(HAVE_CREDIT).expect("small"))
        .map(|n| (plain_id(n), SIZE))
        .collect();
    let mut machine = PeerMachine::connect(&mut shared, &pool, PeerKey(1), now);
    machine.hello(&mut shared, &pool, hello(), now);
    let heard = machine.hear(&pool, ids.clone()).expect("within the credit");
    machine.have(&mut shared, &pool, &heard, now);
    let session = machine.session();
    let decide = |shared: &mut Shared, ids: &[(UnminedTxId, u32)]| {
        for (id, _) in ids {
            let generation = shared.wanted.entry(*id).expect("wanted").generation;
            shared.wanted.decide(*id, generation);
        }
    };
    let grants = |shared: &mut Shared| -> Vec<u32> {
        std::mem::take(&mut shared.effects)
            .into_iter()
            .filter_map(|effect| match effect {
                RelayEffect::Credit { add, .. } => Some(add),
                _ => None,
            })
            .collect()
    };
    grants(&mut shared);

    decide(&mut shared, &ids[..GRANT_MIN - 1]);
    machine.tick(&mut shared, &pool, now);
    assert!(grants(&mut shared).is_empty(), "fewer than GRANT_MIN wait");
    let look = machine
        .next_deadline(&shared)
        .expect("it is short of credit");
    assert_eq!(
        look, GRANT_INTERVAL,
        "only the next read of the ring is due"
    );
    decide(&mut shared, &ids[GRANT_MIN - 1..GRANT_MIN]);
    machine.tick(&mut shared, &pool, now);
    let min = u32::try_from(GRANT_MIN).expect("small");
    assert_eq!(grants(&mut shared), [min], "every free slot, at once");

    now += GRANT_INTERVAL / 2;
    decide(&mut shared, &ids[GRANT_MIN..2 * GRANT_MIN]);
    machine.tick(&mut shared, &pool, now);
    assert!(grants(&mut shared).is_empty(), "within the interval");
    let due = machine.next_deadline(&shared).expect("a grant timer");
    assert_eq!(due, GRANT_INTERVAL);
    machine.tick(&mut shared, &pool, due);
    assert_eq!(grants(&mut shared), [min], "when the interval ends");
    assert_eq!(machine.state.granted, 2 * GRANT_MIN);
    assert_eq!(machine.session(), session);

    // Nothing wakes the session for a decision, so it looks by itself.
    decide(&mut shared, &ids[2 * GRANT_MIN..3 * GRANT_MIN]);
    let look = machine
        .next_deadline(&shared)
        .expect("it is short of credit");
    assert_eq!(look, due + GRANT_INTERVAL);
    machine.tick(&mut shared, &pool, look);
    assert_eq!(grants(&mut shared), [min], "what was decided is free");
}

/// A grant outside the rule is refused and leaves the credit alone: below
/// [`GRANT_MIN`], or past [`HAVE_CREDIT`] in all. A `Have` spends credit,
/// and a grant up to what it spent is taken.
#[test]
fn a_grant_outside_the_rule_is_refused() {
    let config = RelayConfig {
        fan_out: super::FanOut::default(),
        short_id_key: 7,
    };
    let mut shared = Shared::new(config);
    let pool = Mirror::new(&on(Vec::new()), Vec::new());
    let mut machine = PeerMachine::connect(&mut shared, &pool, PeerKey(1), Duration::ZERO);
    let min = u32::try_from(GRANT_MIN).expect("small");
    assert!(!machine.have_credit(min), "nothing spent, nothing to grant");
    machine.state.peer_credit -= 2 * GRANT_MIN;
    assert!(!machine.have_credit(min - 1), "below GRANT_MIN");
    assert!(!machine.have_credit(2 * min + 1), "past HAVE_CREDIT");
    assert!(machine.have_credit(min));
    assert!(machine.have_credit(min));
    assert_eq!(machine.state.peer_credit, HAVE_CREDIT);
    assert!(
        !machine.have_credit(min),
        "spent grants are not taken twice"
    );
}

#[test]
fn withdrawing_and_requeuing_preserves_dependency_order() {
    let mut peer = PeerState::new(PeerKey(1));
    let [parent, child, other] = [plain_id(1), plain_id(2), plain_id(3)];
    for id in [parent, child, other] {
        peer.announced.insert(id, 1);
    }
    peer.mark_known(parent, 1, 2);
    peer.announced.insert(parent, 3);
    let mut take = || {
        peer.announced.take(
            1,
            |_| Some(SIZE),
            |id| if *id == child { vec![parent] } else { vec![] },
            |_| false,
        )
    };
    assert_eq!(take(), [(other, SIZE)]);
    assert_eq!(take(), [(parent, SIZE)]);
    assert_eq!(take(), [(child, SIZE)]);
    peer.mark_known(parent, 1, 4);
    assert!(peer.announced.is_sent(&parent));
    assert_eq!(peer.announced.queued(), 0);
}

/// A pool of `slots` slots that admits every body `HELD` after it granted
/// the slot, against sessions that all announce every id: a backlog at
/// first, then one id each `every`.
struct Load {
    slots: usize,
    backlog: u32,
    arrivals: u32,
    every: Duration,
}

/// What a [`Load`] cost the pool until it admitted every id.
#[derive(Debug, Default)]
struct Cost {
    admitted: usize,
    refused: usize,
    took: Duration,
}

impl Load {
    /// The round trip to the peer and the verification.
    const HELD: Duration = Duration::from_millis(500);

    fn run(&self, machine: &mut RelayMachine, sessions: &[SessionId]) -> Cost {
        let script = script_len();
        let announce = |machine: &mut RelayMachine, ns: std::ops::Range<u32>, now| {
            let entries: Vec<_> = ns.map(|n| (body(n, script).id(), SIZE)).collect();
            for session in sessions {
                machine.have(*session, &entries, now);
            }
        };
        let bodies: HashMap<UnminedTxId, u32> = (0..self.backlog + self.arrivals)
            .map(|n| (body(n, script).id(), n))
            .collect();
        let mut cost = Cost::default();
        let (mut now, mut free, mut reservations) = (Duration::ZERO, self.slots, 0);
        let mut arrived = 0;
        let mut asked = VecDeque::new();
        announce(machine, 0..self.backlog, now);
        loop {
            // The pool answers calls in the order they reach it.
            let mut effects = VecDeque::from(machine.take_effects());
            while let Some(effect) = effects.pop_front() {
                match effect {
                    RelayEffect::Reserve { call, .. } => {
                        let answer = if free == 0 {
                            cost.refused += 1;
                            Err(Unreserved::NoRoom)
                        } else {
                            free -= 1;
                            reservations += 1;
                            Ok(Granted {
                                has_room: true,
                                reservation: ReservationId(reservations),
                                cancelled: false,
                            })
                        };
                        machine.reserve_answer(call, answer, now);
                    }
                    RelayEffect::Ask { session, id } => {
                        asked.push_back((now + Self::HELD, session, id));
                    }
                    RelayEffect::Submit { waiter, body, .. } => {
                        free += 1;
                        cost.admitted += 1;
                        let id = body.id();
                        machine.pool_changed(vec![Change::Added(id)], on(vec![(id, SIZE)]), now);
                        machine.verdict(waiter, Verdict::Admitted, now);
                    }
                    RelayEffect::Release { .. } | RelayEffect::FetchFailed { .. } => free += 1,
                    _ => {}
                }
                effects.extend(machine.take_effects());
            }
            if cost.admitted == bodies.len() {
                cost.took = now;
                return cost;
            }
            let arrival = (arrived < self.arrivals).then(|| self.every * (arrived + 1));
            let answer = asked.front().map(|(at, ..)| *at);
            now = [arrival, answer, machine.next_deadline()]
                .into_iter()
                .flatten()
                .min()
                .expect("an id that is still wanted has something due");
            if arrival == Some(now) {
                let next = self.backlog + arrived;
                announce(machine, next..next + 1, now);
                arrived += 1;
            } else if answer == Some(now) {
                let (_, session, id) = asked.pop_front().expect("one is due");
                machine.tx(session, id, body(bodies[&id], script), now);
            } else {
                machine.tick(now);
            }
        }
    }
}

/// `count` sessions of a pool with nothing in it.
fn sessions_of(count: u64) -> (RelayMachine, Vec<SessionId>) {
    let config = RelayConfig {
        fan_out: super::FanOut::default(),
        short_id_key: 7,
    };
    let mut machine = RelayMachine::new(config, on(Vec::new()), Vec::new());
    let sessions = (0..count)
        .map(|peer| {
            let session = machine.connect(PeerKey(peer), false, Duration::ZERO);
            machine.hello(session, hello(), Duration::ZERO);
            session
        })
        .collect();
    (machine, sessions)
}

/// A backlog that keeps the pool full drains at the rate the pool admits,
/// while new ids arrive. Each admission calls one of the 79 waiting
/// sessions, and the pool refuses hardly any call.
#[test]
fn a_full_pool_drains_a_backlog_and_calls_one_session_for_each_slot() {
    let (mut machine, sessions) = sessions_of(79);
    let load = Load {
        slots: 25,
        backlog: 100,
        arrivals: 200,
        every: Duration::from_millis(25),
    };
    let cost = load.run(&mut machine, &sessions);
    machine.assert_invariants();
    assert_eq!(cost.admitted, 300);
    assert!(machine.wanted().len() == 0, "nothing is wanted any more");
    // 25 slots of half a second each admit 50 a second. The first backoff can
    // hide slots from this node for its length.
    let least = Load::HELD * 300 / 25;
    assert!(
        cost.took <= least + 2 * NO_ROOM_FIRST,
        "{cost:?}, least {least:?}"
    );
    // The calls in flight when the pool filled, then a probe a second.
    let first = 79 * super::INITIAL_WINDOW;
    let probes = usize::try_from(cost.took.as_secs() + 1).expect("small");
    assert!(cost.refused <= first + probes, "{cost:?}");
    let called = machine.called();
    assert!(
        called <= cost.admitted + 2 * probes,
        "{called} turns, {cost:?}"
    );
}

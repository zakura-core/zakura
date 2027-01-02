//! Named scenarios: each pins one rule of the machine, on the real machine,
//! through the [`Bench`].

use std::time::Duration;

use zakura_chain::transaction::UnminedTxId;
use zakura_node_services::mempool::port::{
    Change, Charge, LocalFault, RejectionScope, RemovalReason,
};

use super::{hello, ids, Bench, SIZE};
use crate::zakura::tx_relay::machine::{
    peer::{Hello, Pending},
    reactor::Recorded,
    session::{Timer, Timers},
    CloseReason, FanOut, Paid, PeerKey, RelayEffect, SessionId, Unfunded, Unreserved, Verdict,
    Violation, ADVERT_DELAY, BASE_COOLDOWN, GRANT_MIN, HAVE_CREDIT, HAVE_RETRY, INITIAL_WINDOW,
    MAX_COOLDOWN, MAX_COOLDOWN_PEERS, MAX_SERVES, MAX_TX_BYTES, NO_ROOM_FIRST, PARK_COOLDOWN,
    RANK_INTERVAL, RETRY_FIRST, TRIED_PER_ENTRY,
};

/// A millisecond.
const MS: Duration = Duration::from_millis(1);

/// The ids of the unanswered reserve calls, oldest first.
fn called(bench: &Bench) -> Vec<UnminedTxId> {
    bench.calls().into_iter().map(|(_, id)| id).collect()
}

/// The sessions the last input queued an advert of `id` for, in order.
fn advertised(bench: &Bench, id: UnminedTxId) -> Vec<SessionId> {
    let adverts = bench.adverts().into_iter().filter(|(_, of)| *of == id);
    let mut sessions: Vec<SessionId> = adverts.map(|(session, _)| session).collect();
    sessions.sort();
    sessions
}

/// Whether `session` holds `id` pending, for the entry the table has now. It
/// can keep a reference to a decided entry until it reads the ring.
fn holds(bench: &Bench, session: SessionId, id: UnminedTxId) -> bool {
    let held = bench.machine.session(session);
    let held = held.and_then(|state| state.pending.of(id));
    let current = |held: Pending| bench.machine.wanted().current(id, held.generation);
    held.and_then(current).is_some()
}

/// The deadline of `session`'s request for `id`.
fn deadline(bench: &Bench, session: SessionId, id: UnminedTxId) -> Duration {
    let state = bench.machine.session(session).expect("a live session");
    state.requests[&id].deadline
}

/// A fan-out that announces at once to the first session only, and to the
/// rest after `advert_delay`.
fn one_at_once(advert_delay: Duration) -> FanOut {
    FanOut {
        advert_delay,
        window_small: 1,
        window_full: 1,
    }
}

/// A `Hello` that serves `serves` requests and takes `max_tx_bytes`.
fn hello_of(serves: usize, max_tx_bytes: u32) -> Hello {
    Hello {
        serves,
        max_tx_bytes,
    }
}

/// The answer to `session`'s `GetTxs` for `id`: the body, or `NotFound`.
fn answer(session: SessionId, id: UnminedTxId, served: bool) -> RelayEffect {
    if served {
        RelayEffect::Serve { session, id }
    } else {
        RelayEffect::NotFound { session, id }
    }
}

/// The close of `session` for `violation`.
fn broke(session: SessionId, violation: Violation) -> (SessionId, CloseReason) {
    (session, CloseReason::Violation(violation))
}

// Claiming, reserving and asking.

/// Claim, reserve, then ask: an announced id goes to the pool as a reserve
/// call first, and its `GetTxs` goes out only in the step that grants the
/// reservation. A refusal asks nothing.
#[test]
fn a_request_goes_out_only_once_the_pool_grants_its_reservation() {
    let mut bench = Bench::new();
    let (granted, refused) = (bench.id(0), bench.id(1));
    let session = bench.join(1);
    bench.have(session, &[granted, refused]);
    assert_eq!(called(&bench), vec![granted, refused]);
    assert!(bench.asked().is_empty(), "nothing is asked before a grant");
    let scope = RejectionScope::ExactTip;
    bench.answer(bench.call(refused), Err(Unreserved::Rejected { scope }));
    assert!(bench.asked().is_empty(), "a refusal asks nothing");
    bench.fetch(session, granted);
}

/// Each session takes its own id ready longest first: after a full pool's
/// backoff the one probe is for the oldest id it holds, and an attempt that
/// ends undecided sends its id behind the work already waiting there.
#[test]
fn each_session_takes_its_id_ready_longest_first() {
    let mut bench = Bench::new();
    let (old, young) = (bench.id(0), bench.id(1));
    let session = bench.join(1);
    bench.have(session, &[old]);
    bench.tick(Duration::from_secs(1));
    bench.have(session, &[young]);
    for (call, _) in bench.calls() {
        bench.answer(call, Err(Unreserved::NoRoom));
    }
    assert!(bench.next(), "the backoff ends");
    assert_eq!(called(&bench), vec![old], "one probe, for the oldest id");
    // The probe's grant comes back cancelled: room, and an undecided end.
    let cancelled = bench.granted(true);
    bench.answer(bench.call(old), cancelled);
    assert_eq!(called(&bench), vec![young, old], "requeued goes behind");
}

/// One attempt at a time: while one session's attempt at an id is out, at
/// the pool and then on the wire, no other session asks for it. When it
/// ends undecided, an announcer that has not tried goes next.
#[test]
fn one_attempt_at_a_time_then_the_next_announcer() {
    let mut bench = Bench::new();
    let id = bench.id(0);
    let (first, second) = (bench.join(1), bench.join(2));
    bench.have(first, &[id]);
    bench.have(second, &[id]);
    assert_eq!(called(&bench), vec![id], "one reserve call for the id");
    bench.fetch(first, id);
    bench.tick(Duration::from_secs(1));
    assert!(bench.calls().is_empty(), "nobody else asks meanwhile");
    bench.not_found(first, id);
    bench.fetch(second, id);
}

/// One try per peer. A peer that answered `NotFound`, missed the deadline,
/// ended its session with the claim out, or supplied a body the pool
/// rejected without settling the id has tried it: it drops the id, keeps it
/// dropped across a reconnection, and the next ask goes to another holder.
/// A local refusal costs no try. Pool backoff and local faults delay the
/// shared id. Memory pressure delays only the refused offer. A cancelled
/// fetch keeps the id but waits for the outstanding answer.
#[test]
fn a_peer_that_tried_an_id_is_not_asked_again_while_another_has_not() {
    /// How the first peer's attempt ends.
    #[derive(Debug, PartialEq)]
    enum End {
        NotFound,
        Deadline,
        Ended,
        Rejected,
        NoRoom,
        NoMemory,
        Fault,
        Cancelled,
    }
    use End::*;
    for end in [
        NotFound, Deadline, Ended, Rejected, NoRoom, NoMemory, Fault, Cancelled,
    ] {
        let mut bench = Bench::new();
        let id = bench.id(0);
        let (mut first, second) = (bench.join(1), bench.join(2));
        bench.have(first, &[id]);
        bench.have(second, &[id]);
        if end == NoRoom {
            bench.answer(bench.call(id), Err(Unreserved::NoRoom));
        } else {
            bench.fetch(first, id);
        }
        match end {
            NotFound => bench.not_found(first, id),
            Deadline => assert!(bench.next()),
            Ended => {
                bench.end(first);
                first = bench.join(1);
                bench.have(first, &[id]);
            }
            Rejected | Fault => {
                assert!(bench.deliver(first, id, bench.tx(0)));
                let waiter = bench.submitted().expect("submitted");
                let rejected = bench.rejection(RejectionScope::Uncached, Charge::None);
                let fault = Verdict::LocalFault(LocalFault::VerifyTimeout);
                bench.verdict(waiter, if end == Rejected { rejected } else { fault });
            }
            Cancelled => bench.cancel(bench.tracker.requests[0]),
            NoMemory => {
                let unfunded = Err(Unfunded::OwnLimit);
                assert!(!bench.arrived_funded(first, id, SIZE, unfunded));
                assert!(bench.closes().is_empty(), "the peer did nothing wrong");
            }
            NoRoom => {}
        }
        let tried = !matches!(end, NoRoom | NoMemory | Fault | Cancelled);
        assert_eq!(holds(&bench, first, id), !tried, "{end:?}: a try drops it");
        while bench.calls().is_empty() {
            assert!(bench.next(), "{end:?}: the id is asked about again");
        }
        bench.grant(bench.calls()[0].0);
        let next = if matches!(end, NoRoom | Fault) {
            first
        } else {
            second
        };
        assert_eq!(bench.asked(), vec![(next, id)], "{end:?}");
    }
}

/// A body its peer's quarter of `Consumer::Tx` had no room for is no try
/// and costs the id nothing: another holder claims it at once, with no retry
/// delay. Only that peer's own bodies fill its quarter, so its session
/// claims nothing more until one of its peer's leases ends, and then claims
/// again.
#[test]
fn a_full_peer_part_hands_the_id_to_another_holder_at_once() {
    let mut bench = Bench::new();
    let (id, later) = (bench.id(0), bench.id(1));
    let (first, second) = (bench.join(1), bench.join(2));
    bench.have(first, &[id]);
    bench.have(second, &[id]);
    bench.fetch(first, id);
    let at = bench.now;
    assert!(!bench.arrived_funded(first, id, SIZE, Err(Unfunded::PeerPart)));
    assert!(bench.closes().is_empty(), "the peer did nothing wrong");
    assert!(holds(&bench, first, id), "a full part is no try");
    assert!(bench.machine.part_full(first));
    assert_eq!(bench.now, at, "no time passed");
    let call = bench.call(id);
    bench.grant(call);
    assert_eq!(
        bench.asked(),
        vec![(second, id)],
        "the other holder, at once"
    );

    bench.have(first, &[later]);
    assert!(
        bench.calls().iter().all(|(_, called)| *called != later),
        "a session whose peer's part is full claims nothing"
    );
    bench.part_freed(first);
    assert!(!bench.machine.part_full(first));
    assert!(
        bench.calls().iter().any(|(_, called)| *called == later),
        "it claims once its peer's part has room"
    );
}

#[test]
fn memory_refusals_delay_each_offer_independently() {
    let reason = Unfunded::OwnLimit;
    let mut bench = Bench::new();
    let id = bench.id(0);
    let (first, second) = (bench.join(1), bench.join(2));
    bench.have_sized(first, &[(id, MAX_TX_BYTES)]);
    bench.have(second, &[id]);
    bench.fetch(first, id);
    assert!(!bench.arrived_funded(first, id, MAX_TX_BYTES, Err(reason)));
    bench.fetch(second, id);
    assert!(!bench.arrived_funded(second, id, SIZE, Err(reason)));
    bench.tick(RETRY_FIRST - MS);
    assert!(bench.calls().is_empty());
    bench.tick(MS);
    assert!(bench.reserved(id));
}

/// The request limit is counted once: a session's reserve calls, requests
/// and bodies awaiting their verdicts stay within its window together, and
/// the bodies an ended session left at the pool count against its peer's
/// next session until their verdicts come.
#[test]
fn the_window_counts_the_bodies_an_ended_session_left() {
    let mut bench = Bench::new();
    let ids: Vec<UnminedTxId> = (0..12).map(|n| bench.id(n)).collect();
    let first = bench.join(1);
    bench.have(first, &ids[..7]);
    assert_eq!(bench.calls().len(), INITIAL_WINDOW, "5 calls of 7");
    for (call, _) in bench.calls() {
        bench.grant(call);
    }
    let mut waiters = Vec::new();
    for (n, id) in (0..).zip(&ids[..2]) {
        assert!(bench.deliver(first, *id, bench.tx(n)));
        waiters.push(bench.submitted().expect("submitted"));
    }
    assert!(bench.calls().is_empty(), "two bodies, three requests");
    bench.end(first);
    let second = bench.join(1);
    bench.have(second, &ids[7..]);
    let calls = bench.calls().len();
    assert_eq!(calls, INITIAL_WINDOW - 2, "the bodies count");
    bench.verdict(waiters[0], Verdict::Admitted);
    let calls = bench.calls().len();
    assert_eq!(calls, INITIAL_WINDOW - 1, "until their verdicts");
}

/// `session`'s window.
fn window(bench: &Bench, session: SessionId) -> usize {
    bench.machine.session(session).expect("live").window
}

/// `session`'s peer supplies `ids`, bodies `0..` in the order it announced
/// them, each once the machine asks, and the pool admits each.
fn admit_all(bench: &mut Bench, session: SessionId, ids: &[UnminedTxId]) {
    for (n, id) in (0..).zip(ids) {
        bench.fetch(session, *id);
        let body = bench.tx(n);
        assert!(
            bench.deliver(session, *id, body),
            "the asked-for body is read"
        );
        let waiter = bench.submitted().expect("submitted");
        bench.add(&[*id]);
        bench.verdict(waiter, Verdict::Admitted);
    }
}

/// The window starts at `INITIAL_WINDOW`, grows by one on each admission of
/// a body the session fetched while the window was full, up to what the
/// peer's `Hello` serves, and halves when its requests miss their
/// deadlines.
#[test]
fn the_window_grows_on_admissions_and_halves_on_a_missed_deadline() {
    let mut bench = Bench::new();
    let session = bench.join(1);
    let ids: Vec<UnminedTxId> = (0..40).map(|n| bench.id(n)).collect();
    bench.have(session, &ids[..30]);
    assert_eq!(window(&bench, session), INITIAL_WINDOW);
    admit_all(&mut bench, session, &ids[..30]);
    assert_eq!(
        window(&bench, session),
        MAX_SERVES,
        "grown to the Hello's 16"
    );

    bench.have(session, &ids[30..]);
    for (call, _) in bench.calls() {
        bench.grant(call);
    }
    assert!(bench.next(), "the requests' deadline");
    assert_eq!(window(&bench, session), MAX_SERVES / 2, "halved once");
    // A late `NotFound` holds no slot, so it takes nothing more off.
    bench.not_found(session, ids[30]);
    assert_eq!(window(&bench, session), MAX_SERVES / 2, "still halved once");
}

/// A body the pool rejects never widens its supplier's window, so a peer
/// gets more than `INITIAL_WINDOW` bodies verified at once only after its
/// bodies were admitted.
#[test]
fn rejected_bodies_never_widen_the_window() {
    let mut bench = Bench::new();
    let rejected = bench.rejection(RejectionScope::ExactTip, Charge::None);
    let session = bench.join(1);
    let ids: Vec<UnminedTxId> = (0..10).map(|n| bench.id(n)).collect();
    bench.have(session, &ids);
    let out = called(&bench);
    for id in &out {
        bench.fetch(session, *id);
    }
    for id in out {
        let n = ids.iter().position(|of| *of == id).expect("announced");
        assert!(bench.deliver(session, id, bench.tx(u32::try_from(n).expect("small"))));
        let waiter = bench.submitted().expect("submitted");
        bench.verdict(waiter, rejected);
    }
    assert_eq!(window(&bench, session), INITIAL_WINDOW);
}

/// `session`'s window grown to the `Hello`'s 16 by admissions, then 16 more
/// announced ids granted and asked for. Returns those ids and their body
/// numbers.
fn grown_and_asked(bench: &mut Bench, session: SessionId) -> Vec<(UnminedTxId, u32)> {
    let grow: Vec<UnminedTxId> = (0..30).map(|n| bench.id(n)).collect();
    bench.have(session, &grow);
    admit_all(bench, session, &grow);
    assert_eq!(window(bench, session), MAX_SERVES, "grown");
    let asked: Vec<(UnminedTxId, u32)> = (100..116).map(|n| (bench.id(n), n)).collect();
    let ids: Vec<UnminedTxId> = asked.iter().map(|(id, _)| *id).collect();
    bench.have(session, &ids);
    let calls = bench.calls();
    assert_eq!(calls.len(), MAX_SERVES, "the whole window is claimed");
    for (call, id) in calls {
        bench.grant(call);
        assert_eq!(bench.asked(), vec![(session, id)], "the grant asks");
    }
    asked
}

/// A body the pool does not admit takes one off a grown window, to no less
/// than `INITIAL_WINDOW`, so a peer can't keep a window of 16 full of
/// orphans that park for free and hold 16 of the pool's slots.
#[test]
fn rejected_bodies_shrink_a_grown_window() {
    let mut bench = Bench::new();
    let rejected = bench.rejection(RejectionScope::ExactTip, Charge::None);
    let session = bench.join(1);
    let asked = grown_and_asked(&mut bench, session);
    let mut waiters = Vec::new();
    for (id, n) in asked {
        assert!(bench.deliver(session, id, bench.tx(n)));
        waiters.push(bench.submitted().expect("submitted"));
    }
    bench.verdict(waiters[0], rejected);
    assert_eq!(window(&bench, session), MAX_SERVES - 1, "one off");
    for waiter in &waiters[1..] {
        bench.verdict(*waiter, rejected);
    }
    assert_eq!(window(&bench, session), INITIAL_WINDOW, "never below 5");
}

/// A `NotFound` takes one off a grown window, to no less than
/// `INITIAL_WINDOW`, so a peer can't hold 16 of the pool's slots for free by
/// answering each request just before its deadline.
#[test]
fn not_found_shrinks_a_grown_window() {
    let mut bench = Bench::new();
    let session = bench.join(1);
    let asked = grown_and_asked(&mut bench, session);
    bench.not_found(session, asked[0].0);
    assert_eq!(window(&bench, session), MAX_SERVES - 1, "one off");
    for (id, _) in &asked[1..] {
        bench.not_found(session, *id);
    }
    assert_eq!(window(&bench, session), INITIAL_WINDOW, "never below 5");
}

#[test]
fn a_local_admission_or_mining_explains_a_timely_not_found() {
    let mut bench = Bench::new();
    let session = bench.join(1);
    let asked = grown_and_asked(&mut bench, session);
    let (held, mined) = (asked[0].0, asked[1].0);
    bench.add(&[held, mined]);
    bench.remove(mined, RemovalReason::Mined);
    for id in [held, mined] {
        bench.not_found(session, id);
        assert_eq!(window(&bench, session), MAX_SERVES);
    }
}

/// What a session asks for at once stays within `MAX_OUTSTANDING_BYTES` of
/// announced sizes however large its window grew, so no deadline stretches
/// past today's cap, and the oldest ready id that would pass it waits
/// rather than let a smaller, newer one go first, even one the bytes left
/// would fit.
#[test]
fn a_wide_window_still_asks_for_at_most_the_outstanding_bytes() {
    let mut bench = Bench::new();
    let session = bench.join(1);
    let small: Vec<UnminedTxId> = (0..12).map(|n| bench.id(n)).collect();
    bench.have(session, &small);
    admit_all(&mut bench, session, &small);
    assert!(window(&bench, session) > INITIAL_WINDOW, "the window grew");

    // Five of these leave room for one more small id, and not a sixth.
    let big_size = MAX_TX_BYTES - SIZE;
    let big: Vec<(UnminedTxId, u32)> = (100..106).map(|n| (bench.id(n), big_size)).collect();
    bench.have_sized(session, &big);
    bench.tick(MS);
    let newer = bench.id(200);
    bench.have(session, &[newer]);
    let first_five: Vec<UnminedTxId> = big[..5].iter().map(|(id, _)| *id).collect();
    assert_eq!(
        called(&bench),
        first_five,
        "five of the large ones fill the bytes"
    );
    assert!(
        !bench.reserved(newer),
        "the sixth waits, and so does what is behind it"
    );
}

/// A session that ends with its reserve calls unanswered leaves them
/// counted against its peer's window: the peer's next session claims nothing
/// until an old call is answered, so ending and reopening while the pool is
/// slow cannot pile up calls.
#[test]
fn an_ended_sessions_reserve_calls_count_against_its_peer() {
    let mut bench = Bench::new();
    let first = bench.join(1);
    let (old, fresh) = (ids(0..5), ids(5..10));
    bench.have(first, &old);
    let calls = bench.calls();
    assert_eq!(calls.len(), 5, "the first session uses its 5");
    bench.end(first);

    let second = bench.join(1);
    bench.have(second, &fresh);
    assert_eq!(bench.calls(), calls, "the old calls still count");
    // One old call is answered, refused, so one place comes back.
    bench.answer(calls[0].0, Err(Unreserved::NoRoom));
    assert_eq!(fresh.iter().filter(|id| bench.reserved(**id)).count(), 1);
}

/// A grant whose caller gave up goes straight back: the reserve call of a
/// session that ended is answered by a release in the same step.
#[test]
fn a_grant_for_an_ended_session_goes_straight_back() {
    let mut bench = Bench::new();
    let id = bench.id(0);
    let session = bench.join(1);
    bench.have(session, &[id]);
    let call = bench.call(id);
    bench.end(session);
    let reservation = bench.grant(call);
    assert_eq!(bench.effects, vec![RelayEffect::Release { reservation }]);
}

/// A new session gets the go only after every older session of its peer
/// ended: until then its announcements wait, and nothing is asked of it.
#[test]
fn a_second_session_waits_for_the_go_until_the_first_ends() {
    let mut bench = Bench::new();
    let id = bench.id(0);
    let (first, second) = (bench.join(1), bench.join(1));
    bench.have(second, &[id]);
    assert!(bench.calls().is_empty(), "the younger session waits");
    bench.end(first);
    bench.fetch(second, id);
}

// Deadlines.

/// A deadline frees an unanswered request's reservation and claim, the peer
/// has had its try, and another announcer is asked. One more deadline
/// without an answer ends the session as unresponsive. A body handled after
/// the deadline is late, even with no input in between, since each input
/// applies what is due first: it is dropped unread and costs nothing.
#[test]
fn a_deadline_moves_the_id_on_and_one_more_ends_the_session() {
    for answers_late in [false, true] {
        let mut bench = Bench::new();
        let id = bench.id(0);
        let (slow, other) = (bench.join(1), bench.join(2));
        bench.have(slow, &[id]);
        bench.have(other, &[id]);
        let reservation = bench.fetch(slow, id);
        let due = deadline(&bench, slow, id);
        if answers_late {
            bench.now = due;
            assert!(!bench.deliver(slow, id, bench.tx(0)), "dropped unread");
        } else {
            assert!(bench.next());
            assert_eq!(bench.now, due, "the next deadline is the request's");
        }
        let released = RelayEffect::Release { reservation };
        assert!(bench.effects.contains(&released), "the slot goes back");
        let closed = !bench.closes().is_empty();
        assert!(bench.reserved(id) && !closed, "another is asked");
        bench.fetch(other, id);
        assert!(bench.deliver(other, id, bench.tx(0)));
        let waiter = bench.submitted().expect("submitted");
        bench.add(&[id]);
        bench.verdict(waiter, Verdict::Admitted);
        if answers_late {
            bench.tick(Duration::from_secs(600));
            let next = bench.id(1);
            bench.have(slow, &[next]);
            assert!(bench.reserved(next), "an answered peer stays, uncharged");
        } else {
            assert!(bench.next());
            assert_eq!(bench.parks(), vec![slow], "a first stall parks");
        }
    }
}

/// A deadline covers what the peer has outstanding: each new request moves
/// every unmissed deadline of the session out to cover all its bodies from
/// then.
#[test]
fn a_new_request_moves_the_outstanding_deadlines_out() {
    let mut bench = Bench::new();
    let (first, second) = (bench.id(0), bench.id(1));
    let session = bench.join(1);
    bench.have(session, &[first]);
    bench.fetch(session, first);
    let before = deadline(&bench, session, first);
    bench.tick(Duration::from_secs(1));
    bench.have(session, &[second]);
    bench.fetch(session, second);
    let moved = deadline(&bench, session, first);
    assert!(moved > before, "the earlier deadline moves out");
    assert_eq!(moved, deadline(&bench, session, second), "they cover all");
}

/// A body is checked against the table before it is submitted: once the
/// pool cancelled its fetch, the slot is back, and a body that still
/// arrives is dropped unread and the id asked about again. A cancelled
/// fetch is no try, but its deadline still runs: left unanswered, the
/// request ends the session.
#[test]
fn a_cancelled_fetch_drops_its_body_but_its_deadline_still_runs() {
    for answered in [true, false] {
        let mut bench = Bench::new();
        let id = bench.id(0);
        let session = bench.join(1);
        bench.have(session, &[id]);
        let reservation = bench.fetch(session, id);
        bench.cancel(reservation);
        assert_eq!(bench.effects, vec![RelayEffect::Release { reservation }]);
        if answered {
            assert!(!bench.deliver(session, id, bench.tx(0)), "dropped unread");
            assert!(bench.reserved(id), "the id is asked about again");
            continue;
        }
        while bench.parks().is_empty() {
            assert!(bench.next(), "the deadlines run");
        }
        assert_eq!(bench.parks(), vec![session]);
    }
}

/// Repeated stalls park the relay session for longer.
#[test]
fn a_stall_parks_the_session_and_a_repeat_doubles_the_cooldown() {
    let mut bench = Bench::new();
    let stalled = bench.join(1);
    bench.stopped_reading(stalled);
    assert_eq!(bench.parks(), vec![stalled], "the first stall parks");
    let refused = bench.connect(1, false);
    assert_eq!(bench.parks(), vec![refused], "refused while the park runs");
    bench.tick(PARK_COOLDOWN);
    let readmitted = bench.connect(1, false);
    assert!(bench.parks().is_empty(), "the ended park lets it in");
    bench.hello(readmitted, hello());
    let id = bench.id(0);
    bench.have(readmitted, &[id]);
    assert!(bench.reserved(id), "uncharged, it is asked");
    bench.stopped_reading(readmitted);
    assert_eq!(bench.parks(), vec![readmitted]);
    assert!(bench.closes().is_empty());
    bench.tick(PARK_COOLDOWN);
    let refused = bench.connect(1, false);
    assert_eq!(bench.parks(), vec![refused], "the second park lasts longer");
    bench.tick(PARK_COOLDOWN);
    bench.connect(1, false);
    assert!(bench.parks().is_empty());
}

/// The park history belongs to the peer, not to the session its park let
/// in: a session that ends without a stall does not reset it, so the next
/// stall within a cooldown of the park's end still doubles the park. Once a
/// cooldown passes after a park ends, the next stall parks for one cooldown.
#[test]
fn a_session_that_ends_without_a_stall_keeps_the_peers_park_history() {
    let mut bench = Bench::new();
    let stalled = bench.join(1);
    bench.stopped_reading(stalled);
    assert_eq!(bench.parks(), vec![stalled], "the first stall parks");
    bench.tick(PARK_COOLDOWN);
    let readmitted = bench.join(1);
    bench.end(readmitted);
    assert!(bench.parks().is_empty(), "an ended session is no stall");

    let next = bench.join(1);
    bench.stopped_reading(next);
    assert_eq!(bench.parks(), vec![next]);
    bench.tick(PARK_COOLDOWN);
    let refused = bench.connect(1, false);
    assert_eq!(
        bench.parks(),
        vec![refused],
        "the repeat stall doubled the park"
    );
    bench.tick(PARK_COOLDOWN);
    let calm = bench.join(1);
    assert!(bench.parks().is_empty(), "the doubled park ended");
    bench.end(calm);

    // A cooldown passes after the park ended, so the history is gone.
    bench.tick(PARK_COOLDOWN);
    let fresh = bench.join(1);
    bench.stopped_reading(fresh);
    assert_eq!(bench.parks(), vec![fresh]);
    bench.tick(PARK_COOLDOWN);
    bench.connect(1, false);
    assert!(
        bench.parks().is_empty(),
        "the stall after a calm cooldown parks once"
    );
}

/// Two sessions of one peer that stall while its park runs leave the park as
/// it is: the second stall neither shortens nor doubles it.
#[test]
fn a_stall_while_the_park_runs_keeps_the_park() {
    let mut bench = Bench::new();
    let first = bench.join(1);
    let second = bench.join(1);
    bench.stopped_reading(first);
    assert_eq!(bench.parks(), vec![first]);
    bench.tick(PARK_COOLDOWN / 2);
    bench.stopped_reading(second);
    assert_eq!(bench.parks(), vec![second]);
    bench.tick(PARK_COOLDOWN / 2);
    bench.connect(1, false);
    assert!(
        bench.parks().is_empty(),
        "the first park still ends on time"
    );
}

/// Honest ids get fetched despite hostile announcers: with `K` announcers
/// ahead of an honest one that never answer, the honest one is asked within
/// `K + 1` request deadlines, and with `K` that answer `NotFound`, at once.
#[test]
fn hostile_announcers_delay_an_honest_one_by_at_most_a_deadline_each() {
    const K: u64 = 3;
    for silent in [true, false] {
        let mut bench = Bench::new();
        let id = bench.id(0);
        let hostile: Vec<SessionId> = (0..K).map(|peer| bench.join(peer)).collect();
        let honest = bench.join(K);
        for session in hostile.iter().chain([&honest]) {
            bench.have(*session, &[id]);
        }
        let (start, mut tries, mut span) = (bench.now, 0, Duration::ZERO);
        loop {
            let Some((call, _)) = bench.calls().first().copied() else {
                assert!(bench.next(), "time moves on");
                continue;
            };
            bench.grant(call);
            let (asked, _) = bench.asked()[0];
            let request = bench.machine.session(asked).expect("asked").requests[&id];
            span = span.max(request.deadline - request.sent);
            if asked == honest {
                break;
            }
            tries += 1;
            if !silent {
                bench.not_found(asked, id);
            }
        }
        assert_eq!(tries, K, "each hostile announcer had one try");
        let waited = bench.now - start;
        let bound = span * u32::try_from(K + 1).expect("small");
        assert!(waited <= bound, "{waited:?}");
        assert!(silent || waited.is_zero(), "a NotFound costs no time");
    }
}

/// An id announced again after its request was given up, but while that
/// request is still on the wire, is both pending afresh and kept beside the
/// old request. It holds one credit slot, not two, so the credit bound
/// holds.
#[test]
fn an_id_announced_again_beside_a_given_up_request_takes_one_slot() {
    let mut bench = Bench::new();
    let session = bench.join(1);
    let id = bench.id(0);
    bench.have(session, &[id]);
    bench.fetch(session, id);
    let missed = deadline(&bench, session, id);
    bench.tick(missed - bench.now);
    let state = bench.machine.session(session).expect("open");
    let given_up = state.requests[&id].reservation.is_none();
    assert!(given_up && !holds(&bench, session, id), "the peer tried it");

    bench.have(session, &[id]);
    let state = bench.machine.session(session).expect("open");
    assert!(holds(&bench, session, id) && state.reannounced.contains_key(&id));
    assert_eq!(state.slots(), 1, "one slot for one id");
    assert_eq!(state.granted, HAVE_CREDIT - 2, "two entries spent");
    assert_eq!(state.free_credit(), 1, "the tried id's slot is free");
}

/// A `Have` of ids the pool already holds takes no slot, so its credit
/// comes back in the same step's grant.
#[test]
fn pooled_ids_return_their_credit_in_the_same_step() {
    let mut bench = Bench::new();
    let count = u32::try_from(GRANT_MIN).expect("small");
    let pooled: Vec<UnminedTxId> = (0..count).map(|n| bench.id(n)).collect();
    bench.add(&pooled);
    let session = bench.join(1);
    bench.have(session, &pooled);
    let add = u32::try_from(GRANT_MIN).expect("small");
    assert!(bench
        .effects
        .contains(&RelayEffect::Credit { session, add }));
    let state = bench.machine.session(session).expect("open");
    assert_eq!(state.granted, HAVE_CREDIT);
}

/// A sender spends its peer's credit oldest first and keeps the rest
/// queued. A child its last credit can't cover waits, its parent goes
/// first, and with no credit left the session sets no timer: the next
/// grant lets the child go.
#[test]
fn a_sender_waits_for_credit_and_keeps_parents_first() {
    let mut bench = Bench::new();
    let last = u32::try_from(HAVE_CREDIT).expect("small");
    let fillers: Vec<UnminedTxId> = (2..=last).map(|n| bench.id(n)).collect();
    let (parent, child) = (bench.id(0), bench.id(1));
    bench.add(&fillers);
    bench.add(&[parent]);
    bench.add(&[child]);
    bench.depends(child, &[parent]);
    let session = bench.join(1);
    let room = MAX_SERVES + 1;
    let first = bench.take_have(session, HAVE_CREDIT - 1);
    assert_eq!(first, fillers);
    assert_eq!(
        bench.send_have(session, room, Paid::Now),
        vec![parent],
        "one credit"
    );
    assert!(bench.send_have(session, room, Paid::Now).is_empty());
    assert_eq!(
        bench.machine.next_deadline(),
        None,
        "no timer waits on credit"
    );

    assert!(!bench.have_credit(session, GRANT_MIN - 1) && bench.machine.session(session).is_none());
    let session = bench.join(2);
    bench.take_have(session, HAVE_CREDIT);
    assert!(bench.have_credit(session, GRANT_MIN));
    assert_eq!(bench.send_have(session, room, Paid::Now), vec![child]);
}

/// More colluding sessions than the tried set's cap, all older than honest
/// H, take turns at announcing X and answering `NotFound`. Each stays
/// connected, so none is forgotten and none tries again, and H is asked
/// once each has had its one try.
#[test]
fn colluding_sessions_past_the_tried_cap_cannot_starve_a_later_holder() {
    let mut bench = Bench::new();
    let id = bench.id(0);
    let hostile_count = u64::try_from(TRIED_PER_ENTRY).expect("small") + 2;
    let hostile: Vec<SessionId> = (0..hostile_count).map(|peer| bench.join(peer)).collect();
    for colluder in &hostile {
        bench.have(*colluder, &[id]);
    }
    let honest = bench.join(hostile_count);
    bench.have(honest, &[id]);

    let mut hostile_tries = 0;
    for _ in 0..10 * hostile_count {
        let mut asked = Vec::new();
        for (call, _) in bench.calls() {
            bench.grant(call);
            asked.extend(bench.asked().into_iter().map(|(session, _)| session));
        }
        if asked.contains(&honest) {
            assert_eq!(hostile_tries, hostile_count, "each colluder tried once");
            return;
        }
        for session in asked {
            hostile_tries += 1;
            bench.not_found(session, id);
            // Every colluder announces X again, which a forgotten one could
            // use for another try.
            for colluder in &hostile {
                bench.have(*colluder, &[id]);
            }
        }
    }
    panic!("H was never asked after {hostile_tries} colluding tries");
}

/// A peer we asked for X answers `NotFound` and announces X again, and the
/// two arrive in either order, since they travel on different streams.
/// Both orders end the same way: the peer's try is spent, and the fresh
/// announcement starts a new entry that asks it again.
#[test]
fn a_not_found_and_a_new_have_end_the_same_in_either_order() {
    /// Grants every call, and counts the requests the grants send.
    fn grant_all(bench: &mut Bench) -> usize {
        let mut asks = 0;
        for (call, _) in bench.calls() {
            bench.grant(call);
            asks += bench.asked().len();
        }
        asks
    }
    let run = |have_first: bool| {
        let mut bench = Bench::new();
        let id = bench.id(0);
        let session = bench.join(1);
        bench.have(session, &[id]);
        let mut asks = grant_all(&mut bench);
        assert_eq!(asks, 1, "the first announcement is asked");
        if have_first {
            bench.have(session, &[id]);
            asks += grant_all(&mut bench);
            bench.not_found(session, id);
        } else {
            bench.not_found(session, id);
            asks += grant_all(&mut bench);
            bench.have(session, &[id]);
        }
        asks += grant_all(&mut bench);
        let state = bench.machine.session(session).expect("live");
        let entry = bench.machine.wanted().entry(id);
        let entry = entry.map(|entry| (entry.generation.0, entry.claim, entry.holders));
        let pending: Vec<u64> = state.pending.iter().map(|held| held.generation.0).collect();
        let (requests, reannounced) = (state.requests.len(), &state.reannounced);
        let shape = format!("{entry:?} {pending:?} {requests} {reannounced:?}");
        (asks, shape)
    };
    let have_first = run(true);
    assert_eq!(have_first, run(false));
    assert_eq!(have_first.0, 2, "the fresh announcement is asked");
}

// The pool's answers.

/// A rejection of a scope the pool caches settles the id for every holder
/// when the tip is unchanged since the call or the submission, for a
/// verdict and a reserve answer alike: no pending set holds it any more, and
/// nobody asks again. An uncached rejection, or one across a tip change,
/// has the id asked about again after the retry delay, and after a rejected
/// body by another announcer.
#[test]
fn a_cached_rejection_settles_the_id_and_others_retry_the_rest() {
    let cases = [
        (RejectionScope::ExactTip, false, true),
        (RejectionScope::Uncached, false, false),
        (RejectionScope::ExactTip, true, false),
    ];
    for at_reserve in [false, true] {
        for (scope, tip_moves, settles) in cases {
            let case = format!("{scope:?}, tip moves {tip_moves}, at reserve {at_reserve}");
            let mut bench = Bench::new();
            let id = bench.id(0);
            let (first, second) = (bench.join(1), bench.join(2));
            bench.have(first, &[id]);
            bench.have(second, &[id]);
            if at_reserve {
                let call = bench.call(id);
                if tip_moves {
                    bench.new_tip(false);
                }
                bench.answer(call, Err(Unreserved::Rejected { scope }));
            } else {
                bench.fetch(first, id);
                assert!(bench.deliver(first, id, bench.tx(0)));
                let waiter = bench.submitted().expect("submitted");
                if tip_moves {
                    bench.new_tip(false);
                }
                bench.verdict(waiter, bench.rejection(scope, Charge::None));
            }
            assert_eq!(holds(&bench, second, id), !settles, "{case}: held");
            bench.tick(RETRY_FIRST - MS);
            assert!(bench.calls().is_empty(), "{case}: waits the delay");
            bench.tick(MS);
            assert_eq!(bench.reserved(id), !settles, "{case}: asked about again");
            if !settles && !at_reserve {
                bench.fetch(second, id);
            }
        }
    }
}

#[test]
fn an_honest_fetch_finishes_after_a_temporary_pool_refusal() {
    let mut bench = Bench::new();
    let other = bench.join(1);
    let honest = bench.join(2);
    let waiting = bench.id(1);
    bench.have(other, &[waiting]);
    bench.fetch(other, waiting);
    let id = bench.id(0);
    bench.have(honest, &[id]);
    bench.answer(bench.call(id), Err(Unreserved::NoRoom));
    bench.tick(NO_ROOM_FIRST);
    admit_all(&mut bench, honest, &[id]);
    assert!(!holds(&bench, honest, id));
}

/// A full pool costs one probe per backoff: after a `NoRoom` nobody claims
/// until the backoff ends, and then one session probes. A slot given back
/// is room for one call, which goes at once. The calls after it wait for
/// their own slots, or for the probe, a first backoff after the last grant.
#[test]
fn a_full_pool_costs_one_probe_per_backoff_until_a_slot_comes_back() {
    let mut bench = Bench::new();
    let ids: Vec<UnminedTxId> = (0..3).map(|n| bench.id(n)).collect();
    let fetching = bench.join(1);
    bench.have(fetching, &ids[..1]);
    bench.fetch(fetching, ids[0]);
    let waiting = bench.join(2);
    bench.have(waiting, &ids[1..]);
    for (call, _) in bench.calls() {
        bench.answer(call, Err(Unreserved::NoRoom));
    }
    bench.tick(NO_ROOM_FIRST - MS);
    assert!(bench.calls().is_empty(), "nobody claims during the backoff");
    bench.tick(MS);
    assert_eq!(bench.calls().len(), 1, "one probe when it ends");
    bench.answer(bench.calls()[0].0, Err(Unreserved::NoRoom));
    bench.tick(NO_ROOM_FIRST);
    assert!(bench.calls().is_empty(), "the refusal doubles it");
    bench.tick(NO_ROOM_FIRST);
    bench.answer(bench.calls()[0].0, Err(Unreserved::NoRoom));
    // The fetching peer answers: its slot goes back, which is room.
    bench.not_found(fetching, ids[0]);
    assert_eq!(called(&bench), ids[1..2].to_vec(), "one slot, one call");
    bench.grant(bench.call(ids[1]));
    assert!(bench.calls().is_empty(), "the slot is taken");
    bench.tick(NO_ROOM_FIRST);
    assert_eq!(
        called(&bench),
        ids[2..].to_vec(),
        "a grant ends the wait early"
    );
}

/// A grant to the probe shows room this node did not know of, though no id
/// changed: a session that waited behind the probe claims as soon as the
/// probe is granted, not at its next event.
#[test]
fn a_granted_probe_lets_the_next_session_claim_at_once() {
    let mut bench = Bench::new();
    let (probed, waiting) = (bench.id(0), bench.id(1));
    let prober = bench.join(1);
    bench.have(prober, &[probed]);
    let waiter = bench.join(2);
    bench.have(waiter, &[waiting]);
    for (call, _) in bench.calls() {
        bench.answer(call, Err(Unreserved::NoRoom));
    }
    bench.tick(NO_ROOM_FIRST);
    assert_eq!(called(&bench), vec![probed], "one probe when it ends");
    bench.grant(bench.call(probed));
    assert!(bench.reserved(waiting), "the grant passes the probe on");
}

/// Fills the pool against `sessions`, each of which then waits in line with
/// one id of its own. Returns the ids, in the order of the sessions, and the
/// id `fetching` holds a slot for.
fn line_up(bench: &mut Bench, fetching: SessionId, sessions: &[SessionId]) -> Vec<UnminedTxId> {
    let held = bench.id(100);
    bench.have(fetching, &[held]);
    bench.fetch(fetching, held);
    let ids: Vec<UnminedTxId> = (0..).map(|n| bench.id(n)).take(sessions.len()).collect();
    for (session, id) in sessions.iter().zip(&ids) {
        bench.have(*session, &[*id]);
    }
    for (call, _) in bench.calls() {
        bench.answer(call, Err(Unreserved::NoRoom));
    }
    assert!(bench.calls().is_empty(), "the pool is full");
    ids.into_iter().chain([held]).collect()
}

/// Each slot this node gives back calls one session, first in line first,
/// whatever number wait. None waits for the backoff.
#[test]
fn a_freed_slot_calls_one_session_in_line_order() {
    let mut bench = Bench::new();
    let fetching = bench.join(1);
    let waiting: Vec<SessionId> = (2..42).map(|peer| bench.join(peer)).collect();
    let ids = line_up(&mut bench, fetching, &waiting);
    let (line, mut held) = (&ids[..40], ids[40]);
    let mut supplier = fetching;
    for (turn, next) in line.iter().enumerate() {
        let called_before = bench.machine.called();
        bench.not_found(supplier, held);
        assert_eq!(called(&bench), vec![*next], "turn {turn}");
        assert_eq!(bench.machine.called() - called_before, 1, "one wake");
        bench.grant(bench.call(*next));
        assert!(bench.calls().is_empty(), "the slot is taken");
        (supplier, held) = (waiting[turn], *next);
    }
}

/// A turn is never lost. A session passes it on at once if its call ends
/// without an answer about room, or if it ends with its call out.
#[test]
fn a_turn_whose_call_took_no_slot_goes_to_the_next_in_line() {
    let mut bench = Bench::new();
    let sessions: Vec<SessionId> = (1..5).map(|peer| bench.join(peer)).collect();
    let ids = line_up(&mut bench, sessions[0], &sessions[1..]);
    bench.not_found(sessions[0], ids[3]);
    assert_eq!(called(&bench), vec![ids[0]]);
    bench.answer(bench.call(ids[0]), Err(Unreserved::Pending));
    assert_eq!(called(&bench), vec![ids[1]], "another caller fetches it");
    bench.end(sessions[2]);
    assert!(
        bench.reserved(ids[2]),
        "the session ended with its call out"
    );
}

/// Two sessions wait with the same id, and one with another. Two slots come
/// back in one step and call the first two. Only one of them can claim their
/// id, so the other passes its turn to the third.
#[test]
fn a_turn_with_nothing_left_to_claim_goes_to_the_next_in_line() {
    let mut bench = Bench::new();
    let fetching = bench.join(1);
    let held = [bench.id(10), bench.id(11)];
    bench.have(fetching, &held);
    for id in held {
        bench.fetch(fetching, id);
    }
    let (same, other) = (bench.id(0), bench.id(1));
    for (peer, id) in [(2, same), (3, same), (4, other)] {
        let session = bench.join(peer);
        bench.have(session, &[id]);
        if let Some((call, _)) = bench.calls().first() {
            bench.answer(*call, Err(Unreserved::NoRoom));
        }
    }
    assert!(bench.calls().is_empty(), "the pool is full");
    bench.end(fetching);
    assert!(bench.reserved(same) && bench.reserved(other));
}

/// A turn that comes and a session that ends in the same step leave the
/// turn to the next in line.
#[test]
fn the_end_of_the_session_first_in_line_keeps_the_turn() {
    let mut bench = Bench::new();
    let sessions: Vec<SessionId> = (1..4).map(|peer| bench.join(peer)).collect();
    let ids = line_up(&mut bench, sessions[0], &sessions[1..]);
    bench.end(sessions[1]);
    // The session with the slot ends, which gives the slot back.
    bench.end(sessions[0]);
    assert!(bench.reserved(ids[1]));
}

/// A stopped core ends claiming for good, whichever `Stopped` answer tells
/// the machine: one to the reserve call of a session that ended is still
/// the core's answer.
#[test]
fn a_stopped_answer_to_an_ended_sessions_call_ends_claiming() {
    let mut bench = Bench::new();
    let (first, second) = (bench.id(0), bench.id(1));
    let ended = bench.join(1);
    bench.have(ended, &[first]);
    let call = bench.call(first);
    bench.end(ended);
    bench.answer(call, Err(Unreserved::Stopped));
    let session = bench.join(2);
    bench.have(session, &[second]);
    assert!(
        bench.calls().is_empty(),
        "nothing is reserved after the core stopped"
    );
}

/// A stopped core ends claiming for good: after a `Stopped` answer nothing
/// is reserved again, however much is announced or however long passes, and
/// a body already asked for goes back unsubmitted. An `Inactive` answer
/// while the snapshot shows the pool on waits one retry delay.
#[test]
fn a_stopped_core_ends_claiming_and_an_inactive_one_waits_a_retry_delay() {
    let mut bench = Bench::new();
    let (asked, stopped, later) = (bench.id(0), bench.id(1), bench.id(2));
    let session = bench.join(1);
    bench.have(session, &[asked, stopped]);
    let reservation = bench.fetch(session, asked);
    bench.answer(bench.call(stopped), Err(Unreserved::Stopped));
    assert!(bench.deliver(session, asked, bench.tx(0)));
    let released = vec![RelayEffect::Release { reservation }];
    assert_eq!(bench.effects, released, "nothing goes in");
    bench.have(session, &[later]);
    bench.tick(Duration::from_secs(600));
    assert!(bench.calls().is_empty(), "nothing is reserved after");

    let mut bench = Bench::new();
    let id = bench.id(0);
    let session = bench.join(1);
    bench.have(session, &[id]);
    bench.answer(bench.call(id), Err(Unreserved::Inactive));
    bench.tick(RETRY_FIRST - MS);
    assert!(bench.calls().is_empty(), "an Inactive answer waits");
    bench.tick(MS);
    assert!(bench.reserved(id), "for one retry delay");
}

/// The pool says another caller, such as the legacy adapter, is fetching X,
/// so the claim waits out a retry delay. When that caller's attempt ends,
/// the pool logs X as refused, and X is claimed again at once rather than
/// at the end of the delay. A session outside the window, which reads the log
/// later, claims it at once too.
#[test]
fn a_refusal_ends_a_retry_that_waited_for_another_caller() {
    let mut bench = Bench::with(one_at_once(ADVERT_DELAY), true, &[]);
    let sessions = [bench.join(1), bench.join(2)];
    for (n, session) in (0..).zip(sessions) {
        let id = bench.id(n);
        bench.have(session, &[id]);
        bench.answer(bench.call(id), Err(Unreserved::Pending));
        assert!(bench.effects.is_empty(), "the retry waits");
        let retry_at = bench
            .machine
            .wanted()
            .entry(id)
            .expect("still wanted")
            .retry_at;
        assert!(retry_at > bench.now);

        // The other caller's fetch fails a tenth of a second later.
        bench.now += Duration::from_millis(100);
        bench.publish(vec![Change::Refused(id)]);
        assert!(bench.reserved(id), "{session:?} claims it again at once");
    }
}

/// A refusal ends only a retry that waited for another caller. A retry for
/// another reason, here a pool that was off, keeps its delay.
#[test]
fn a_refusal_leaves_other_retries_alone() {
    let mut bench = Bench::new();
    let id = bench.id(0);
    let session = bench.join(1);
    bench.have(session, &[id]);
    bench.answer(bench.call(id), Err(Unreserved::Inactive));
    bench.now += Duration::from_millis(100);
    bench.publish(vec![Change::Refused(id)]);
    assert!(bench.calls().is_empty(), "the delay stands");
}

/// A session that announces an id and ends gives up its hold on the entry,
/// even while another session keeps the id pending: a peer that keeps
/// reconnecting and announcing it during a `NoRoom` backoff can't grow the
/// entry's holder count.
#[test]
fn ended_sessions_give_up_their_hold_while_another_holds_the_id() {
    let mut bench = Bench::new();
    let id = bench.id(1);
    let keeper = bench.join(1);
    bench.have(keeper, &[id]);
    // The pool is full, so the id stays pending behind the backoff.
    for (call, _) in bench.calls() {
        bench.answer(call, Err(Unreserved::NoRoom));
    }
    let holders = |bench: &Bench| {
        bench
            .machine
            .wanted()
            .entry(id)
            .map_or(0, |entry| entry.holders)
    };
    assert_eq!(holders(&bench), 1);
    for round in 0..50 {
        let churn = bench.join(2);
        bench.have(churn, &[id]);
        let named = holders(&bench);
        assert!(named <= 2, "round {round}: {named} holders");
        bench.end(churn);
    }
    assert_eq!(holders(&bench), 1, "only the holder is left");
}

// Charges.

/// Never back to its source: an id a peer announced while it cooled is not
/// announced back to it when the pool admits the id from elsewhere.
#[test]
fn an_id_a_cooling_peer_announced_is_not_announced_back_to_it() {
    let mut bench = Bench::new();
    let cooling = bench.join(1);
    let waiter = bench.supply(cooling, 0);
    bench.verdict(
        waiter,
        bench.rejection(RejectionScope::ExactTip, Charge::Cooldown),
    );
    let id = bench.id(1);
    bench.have(cooling, &[id]);
    bench.add(&[id]);
    assert!(advertised(&bench, id).is_empty(), "its peer announced it");
}

/// A verdict's charge reaches only the peer that supplied the body: a
/// cooldown stops new asks of that peer and no other, its announcements
/// wait until the cooldown ends, and a second cooldown after the first
/// closes it.
#[test]
fn a_cooldown_stops_its_supplier_only_and_a_second_one_closes_it() {
    let mut bench = Bench::new();
    let (supplier, other) = (bench.join(1), bench.join(2));
    let cooldown = bench.rejection(RejectionScope::ExactTip, Charge::Cooldown);
    let waiter = bench.supply(supplier, 0);
    bench.verdict(waiter, cooldown);
    assert!(bench.closes().is_empty(), "a first cooldown closes nothing");
    let (kept, heard) = (bench.id(1), bench.id(2));
    bench.have(supplier, &[kept]);
    bench.have(other, &[heard]);
    assert_eq!(called(&bench), vec![heard], "the cooling peer is skipped");

    bench.tick(BASE_COOLDOWN);
    let waiter = bench.supply(supplier, 3);
    bench.verdict(waiter, cooldown);
    let repeated = CloseReason::RepeatedCooldown;
    assert_eq!(bench.closes(), vec![(supplier, repeated)]);
}

#[test]
fn a_cooling_peer_keeps_a_new_offer_in_either_stream_order() {
    for have_first in [false, true] {
        let mut bench = Bench::new();
        let session = bench.join(1);
        let waiter = bench.supply(session, 0);
        let id = bench.id(1);
        bench.have(session, &[id]);
        bench.fetch(session, id);
        let cooldown = bench.rejection(RejectionScope::ExactTip, Charge::Cooldown);
        bench.verdict(waiter, cooldown);
        if have_first {
            bench.have(session, &[id]);
        }
        bench.not_found(session, id);
        if !have_first {
            bench.have(session, &[id]);
        }
        assert_eq!(bench.machine.session(session).unwrap().slots(), 1);
        assert!(called(&bench).is_empty());
        bench.tick(BASE_COOLDOWN);
        assert_eq!(called(&bench), [id]);
    }
}

/// A cooling peer's announcements wait, holding their credit slots, and
/// are asked for once the cooldown ends, so a first cooldown, which an
/// honest peer can earn near an upgrade, loses none of them.
#[test]
fn a_cooling_peers_announcements_wait_for_the_cooldown_to_end() {
    let mut bench = Bench::new();
    let session = bench.join(1);
    let waiter = bench.supply(session, 0);
    let cooldown = bench.rejection(RejectionScope::ExactTip, Charge::Cooldown);
    bench.verdict(waiter, cooldown);
    let id = bench.id(1);
    bench.have(session, &[id]);
    let state = bench.machine.session(session).expect("open");
    assert!(state.waiting.contains_key(&id) && !holds(&bench, session, id));
    assert_eq!(state.slots(), 1, "it holds its slot");
    assert!(called(&bench).is_empty(), "nothing is asked while it cools");
    bench.tick(BASE_COOLDOWN);
    assert!(holds(&bench, session, id), "the cooldown ended");
    assert_eq!(called(&bench), vec![id]);
}

/// A peer whose bodies earn cooldowns gets no more of them verified per
/// cooldown than it had out, at most its window: the first cooldown stops new asks
/// of the peer id, the bodies still on the wire are dropped unread, a body
/// already at the pool adds no strike, and a reconnect is asked nothing until
/// the cooldown ends.
#[test]
fn a_cooling_peer_gets_no_more_bodies_verified_than_it_had_out() {
    let mut bench = Bench::new();
    let cooldown = bench.rejection(RejectionScope::ExactTip, Charge::Cooldown);
    let session = bench.join(1);
    let ids: Vec<UnminedTxId> = (0..10).map(|n| bench.id(n)).collect();
    bench.have(session, &ids);
    let out = called(&bench);
    assert_eq!(out.len(), INITIAL_WINDOW, "its limit is out");
    for id in &out {
        bench.fetch(session, *id);
    }
    let body = |bench: &Bench, id: UnminedTxId| {
        let n = ids
            .iter()
            .position(|of| *of == id)
            .expect("an announced id");
        bench.tx(u32::try_from(n).expect("a small index"))
    };
    let mut waiters = Vec::new();
    for id in &out[..2] {
        assert!(bench.deliver(session, *id, body(&bench, *id)));
        waiters.push(bench.submitted().expect("a read body goes to the pool"));
    }
    bench.verdict(waiters[0], cooldown);
    for id in &out[2..] {
        let read = bench.deliver(session, *id, body(&bench, *id));
        assert!(!read, "a body still on the wire is dropped unread");
    }
    bench.verdict(waiters[1], cooldown);
    assert!(
        bench.closes().is_empty(),
        "a body at the pool adds no strike"
    );

    bench.end(session);
    let session = bench.join(1);
    bench.tick(BASE_COOLDOWN - MS);
    bench.have(session, &ids);
    assert!(bench.calls().is_empty(), "the peer id still cools");
    bench.tick(MS);
    bench.have(session, &ids);
    assert_eq!(called(&bench).len(), INITIAL_WINDOW, "its next five");
}

/// A body from an unconditional peer's session is never charged: a `Ban`
/// closes nothing and a `Cooldown` leaves the peer heard. That holds when
/// the verdict comes after the supplying session ended, and the peer's next
/// session is the one left open. A peer that is not exempt is charged both
/// ways.
#[test]
fn an_unconditional_peer_is_never_charged() {
    for exempt in [false, true] {
        for deferred in [false, true] {
            for charge in [Charge::Ban, Charge::Cooldown] {
                let case = format!("exempt {exempt}, deferred {deferred}, {charge:?}");
                let mut bench = Bench::new();
                let mut session = bench.connect(1, exempt);
                bench.hello(session, hello());
                let waiter = bench.supply(session, 0);
                if deferred {
                    bench.end(session);
                    session = bench.connect(1, exempt);
                    bench.hello(session, hello());
                }
                bench.verdict(waiter, bench.rejection(RejectionScope::Uncached, charge));
                let closed = bench.closes().iter().any(|(closed, _)| *closed == session);
                if charge == Charge::Ban {
                    assert_eq!(closed, !exempt, "{case}");
                    continue;
                }
                assert!(!closed, "{case}");
                // A cooling peer's announcements are ignored.
                let next = bench.id(1);
                bench.have(session, &[next]);
                bench.tick(Duration::from_secs(1));
                assert_eq!(called(&bench).contains(&next), exempt, "{case}");
            }
        }
    }
}

/// Whether the node starts to fetch body `n` when a new session of `peer`
/// announces it at `at`. The session ends before this returns.
fn heard(bench: &mut Bench, peer: u64, n: u32, at: Duration) -> bool {
    bench.now = at;
    let id = bench.id(n);
    let session = bench.join(peer);
    bench.have(session, &[id]);
    let heard = bench.reserved(id);
    bench.end(session);
    heard
}

/// A `Ban` whose supplier's session ended before the verdict closes the
/// peer's live session, the one it reopened, and not the ended one, and
/// leaves the peer id cooling for [`MAX_COOLDOWN`]: a session that connects
/// after the close is not heard until then, and is heard once the cooldown
/// ends.
#[test]
fn a_ban_after_the_session_ended_cools_the_peer_id_and_closes_its_live_sessions() {
    let mut bench = Bench::new();
    let peer = 1;
    let ended = bench.join(peer);
    let waiter = bench.supply(ended, 0);
    bench.end(ended);
    let live = bench.join(peer);
    bench.verdict(
        waiter,
        bench.rejection(RejectionScope::Uncached, Charge::Ban),
    );
    assert_eq!(bench.closes(), vec![(live, CloseReason::Ban)]);
    assert!(bench.machine.session(live).is_none(), "the live one ended");
    let banned_at = bench.now;
    let cooling = bench
        .machine
        .reactor()
        .cooling_until(PeerKey(peer), banned_at);
    assert_eq!(cooling, Some(banned_at + MAX_COOLDOWN));

    let early = banned_at + MAX_COOLDOWN - Duration::from_secs(1);
    assert!(!heard(&mut bench, peer, 1, early));
    assert!(heard(&mut bench, peer, 2, banned_at + MAX_COOLDOWN));
}

/// With the cooldown table full, a fresh peer whose body earns a cooldown
/// is closed and not cooled, and every cooldown the table held stays. A
/// peer already in the table is handled as before. Once the held histories
/// are forgotten, they make room, and a fresh offender is cooled again.
#[test]
fn a_full_cooldown_table_closes_a_fresh_offender_and_keeps_every_cooldown() {
    let mut bench = Bench::new();
    let count = u64::try_from(MAX_COOLDOWN_PEERS).expect("20,000 fits a u64");
    let held: Vec<PeerKey> = (0..count).map(|n| PeerKey(1_000 + n)).collect();
    for peer in &held {
        let recorded = bench.machine.reactor_mut().record_invalid(*peer, bench.now);
        assert_eq!(recorded, Recorded::Started(BASE_COOLDOWN));
    }

    let fresh = 1;
    let session = bench.join(fresh);
    let waiter = bench.supply(session, 0);
    bench.verdict(
        waiter,
        bench.rejection(RejectionScope::Uncached, Charge::Cooldown),
    );
    assert_eq!(bench.closes(), vec![(session, CloseReason::CooldownsFull)]);
    let now = bench.now;
    let reactor = bench.machine.reactor_mut();
    assert!(!reactor.is_cooling(PeerKey(fresh), now), "not cooled");
    let kept = held.iter().all(|peer| reactor.is_cooling(*peer, now));
    assert!(kept, "no cooldown is lost");
    let again = reactor.record_invalid(held[0], now);
    assert_eq!(again, Recorded::AlreadyCooling, "a held peer as before");

    // A history is forgotten `MAX_COOLDOWN` after its cooldown ends.
    let forgotten = BASE_COOLDOWN + MAX_COOLDOWN;
    let recorded = reactor.record_invalid(PeerKey(fresh), forgotten);
    assert_eq!(recorded, Recorded::Started(BASE_COOLDOWN));
}

// Announcing and serving.

/// Pick distinct transactions that start the rotating window at this rank.
fn for_rank(bench: &Bench, peers: u64, rank: u64, index: usize) -> u32 {
    (0..1000)
        .filter(|&n| bench.machine.shared.short_ids.of(&bench.id(n)) % peers == rank)
        .nth(index)
        .expect("a transaction for this rank")
}

/// Announce what the pool admits, once, and never back to its source:
/// sessions inside the id's window announce at once, the rest after the
/// advert delay, and the session whose peer supplied the body not at all.
#[test]
fn an_admission_is_announced_once_inside_the_window_at_once_and_the_rest_later() {
    let mut bench = Bench::with(one_at_once(ADVERT_DELAY), true, &[]);
    let (first, supplier, last) = (bench.join(1), bench.join(2), bench.join(3));
    let n = for_rank(&bench, 3, 0, 0);
    let waiter = bench.supply(supplier, n);
    let id = bench.id(n);
    bench.add(&[id]);
    assert_eq!(bench.adverts(), vec![(first, id)], "inside the window");
    bench.verdict(waiter, Verdict::Admitted);
    bench.tick(ADVERT_DELAY - MS);
    assert!(bench.adverts().is_empty(), "the rest wait");
    bench.tick(MS);
    assert_eq!(bench.adverts(), vec![(last, id)], "for the advert delay");
    bench.tick(ADVERT_DELAY);
    bench.resync();
    assert!(bench.adverts().is_empty(), "each session hears once");
}

/// A session outside the window reads the pool a few times in one advert
/// delay. What one read finds is announced together, once the oldest waited
/// the delay, so no advert waits longer.
#[test]
fn a_session_outside_the_window_announces_what_one_read_found_together() {
    let mut bench = Bench::with(one_at_once(ADVERT_DELAY), true, &[]);
    let (first, last) = (bench.join(1), bench.join(2));
    let ids: Vec<UnminedTxId> = (0..3)
        .map(|n| bench.id(for_rank(&bench, 2, 0, n)))
        .collect();
    let start = Duration::from_secs(1);
    let step = MS * 6;
    for (n, id) in (0..).zip(&ids) {
        bench.now = start + step * n;
        bench.add(&[*id]);
        assert_eq!(bench.adverts(), vec![(first, *id)], "inside the window");
    }
    let mut late = Vec::new();
    while bench.now < start + ADVERT_DELAY * 2 && bench.next() {
        late.extend(
            bench
                .adverts()
                .into_iter()
                .map(|advert| (bench.now, advert)),
        );
    }
    let due = |n| start + step * n + ADVERT_DELAY;
    assert_eq!(
        late,
        vec![
            (due(0), (last, ids[0])),
            (due(1), (last, ids[1])),
            (due(1), (last, ids[2])),
        ],
        "the last two came in one read"
    );
}

#[test]
fn a_rotating_session_batches_admissions_for_at_most_25_ms() {
    let mut bench = Bench::with(one_at_once(ADVERT_DELAY), true, &[]);
    let (_first, last) = (bench.join(1), bench.join(2));
    let ids = [0, 1, 2].map(|i| bench.id(for_rank(&bench, 2, 1, i)));
    bench.now = Duration::from_secs(1);
    bench.add(&ids[..1]);
    assert_eq!(bench.adverts(), vec![(last, ids[0])]);
    for id in &ids[1..] {
        bench.now += MS;
        bench.add(&[*id]);
        assert!(bench.adverts().is_empty());
    }
    bench.tick(MS * 22);
    assert!(bench.adverts().is_empty());
    bench.tick(MS);
    assert_eq!(bench.adverts(), vec![(last, ids[1]), (last, ids[2])]);
}

/// A session that enters the window reads what it left unread at once, and
/// announces it at once.
#[test]
fn a_session_that_enters_the_window_reads_the_pool_at_once() {
    let mut bench = Bench::with(one_at_once(ADVERT_DELAY), true, &[]);
    let (first, last) = (bench.join(1), bench.join(2));
    let id = bench.id(for_rank(&bench, 2, 0, 0));
    bench.now = MS;
    bench.add(&[id]);
    assert_eq!(
        bench.adverts(),
        vec![(first, id)],
        "the other reads it later"
    );
    bench.end(first);
    assert_eq!(bench.adverts(), vec![(last, id)]);
}

/// A `NotFound` for an id the pool admitted since the session last read it
/// lets the advert go once the delay from the admission passed.
#[test]
fn a_not_found_counts_the_delay_from_an_admission_not_read_yet() {
    let mut bench = Bench::with(one_at_once(ADVERT_DELAY), true, &[]);
    let (_, last) = (bench.join(1), bench.join(2));
    let id = bench.id(for_rank(&bench, 2, 0, 0));
    bench.have(last, &[id]);
    bench.fetch(last, id);
    bench.now = MS;
    bench.add(&[id]);
    bench.now = MS * 2;
    bench.not_found(last, id);
    bench.tick(ADVERT_DELAY - MS * 2);
    assert!(advertised(&bench, id).is_empty());
    bench.tick(MS);
    assert_eq!(advertised(&bench, id), vec![last]);
}

/// A `Have` goes only while the data writer keeps room for every body the
/// peer may have requested, once the last `Have` is written, and once the
/// byte rate pays for it. A session that has to wait tries again after the
/// retry interval, or when the rate pays.
#[test]
fn a_have_waits_for_room_its_last_write_and_the_byte_rate() {
    let mut bench = Bench::new();
    let id = bench.id(0);
    bench.add(&[id]);
    let session = bench.join(1);
    let room = MAX_SERVES + 1;
    assert!(bench.send_have(session, MAX_SERVES, Paid::Now).is_empty());
    assert!(
        bench.send_have(session, room, Paid::Now).is_empty(),
        "it waits"
    );
    bench.tick(HAVE_RETRY);
    assert!(bench.send_have(session, room, Paid::Unwritten).is_empty());
    bench.tick(HAVE_RETRY);
    let paid = bench.now + Duration::from_secs(1);
    assert!(bench.send_have(session, room, Paid::At(paid)).is_empty());
    bench.tick(Duration::from_secs(1) - MS);
    assert!(
        bench.send_have(session, room, Paid::Now).is_empty(),
        "until paid"
    );
    bench.tick(MS);
    assert_eq!(bench.send_have(session, room, Paid::Now), vec![id]);
}

/// An advert still queued for a `Have` is withdrawn once the peer announces
/// the same id, so it never goes back to its source, and the adverts it
/// did not name stay queued. One already sent stands, and the peer may
/// still ask for it.
#[test]
fn a_queued_advert_the_peer_announces_is_withdrawn() {
    let mut bench = Bench::new();
    let (sent, queued, kept) = (bench.id(0), bench.id(1), bench.id(2));
    let session = bench.join(1);
    bench.add(&[sent]);
    assert_eq!(bench.take_have(session, 16), vec![sent]);
    bench.add(&[queued, kept]);
    bench.have(session, &[queued, sent]);
    assert_eq!(
        bench.take_have(session, 16),
        vec![kept],
        "nothing goes back"
    );
    bench.get_txs(session, sent);
    assert_eq!(
        bench.effects,
        vec![RelayEffect::Serve { session, id: sent }]
    );
}

/// A small child inside a session's window waits for its big parent
/// outside it: the child's advert is queued at once, but no `Have` carries
/// it until the parent's has gone out to that session. So the peer never
/// fetches the child first and holds it waiting for the parent.
#[test]
fn a_child_goes_out_only_after_its_parent() {
    let fan_out = FanOut {
        advert_delay: ADVERT_DELAY,
        window_small: 8,
        window_full: 1,
    };
    let mut bench = Bench::with(fan_out, true, &[]);
    let sessions = [bench.join(1), bench.join(2)];
    let (parent, child) = (bench.id(0), bench.id(1));
    bench.pool.insert(parent, MAX_TX_BYTES);
    bench.pool.insert(child, SIZE);
    bench.depends(child, &[parent]);
    bench.resync();
    let late = sessions
        .into_iter()
        .find(|session| !advertised(&bench, parent).contains(session))
        .expect("one session is outside the parent's window");
    assert!(
        advertised(&bench, child).contains(&late),
        "the child is queued"
    );
    assert!(
        bench.take_have(late, 16).is_empty(),
        "behind its held parent"
    );
    bench.tick(ADVERT_DELAY);
    assert_eq!(bench.take_have(late, 16), vec![parent], "the parent first");
    assert_eq!(bench.take_have(late, 16), vec![child], "then the child");
}

/// With the advert delay set to zero, a session outside the window
/// announces in the same step as one inside it, on a pool change and on a
/// resync, with no later input to wake the machine.
#[test]
fn a_zero_advert_delay_announces_to_everyone_at_once() {
    let mut bench = Bench::with(one_at_once(Duration::ZERO), true, &[]);
    let sessions = vec![bench.join(1), bench.join(2)];
    let (added, resynced) = (bench.id(0), bench.id(1));
    bench.now = Duration::from_secs(1);
    bench.add(&[added]);
    assert_eq!(advertised(&bench, added), sessions);

    bench.pool.insert(resynced, SIZE);
    bench.now = Duration::from_secs(2);
    bench.resync();
    assert_eq!(advertised(&bench, resynced), sessions);
}

/// Both transactions select rank zero. The ranking changes only on refresh.
#[test]
fn the_lowest_round_trip_time_hears_first_once_the_ranking_refreshes() {
    let mut bench = Bench::with(one_at_once(ADVERT_DELAY), true, &[]);
    let sessions = [bench.join(1), bench.join(2), bench.join(3)];
    for (session, ms) in sessions.iter().zip([90, 60, 30]) {
        bench.rtt(*session, Duration::from_millis(ms));
    }
    let before = bench.id(for_rank(&bench, 3, 0, 0));
    bench.add(&[before]);
    assert_eq!(
        advertised(&bench, before),
        vec![sessions[0]],
        "sticky until then"
    );

    bench.tick(RANK_INTERVAL);
    let after = bench.id(for_rank(&bench, 3, 0, 1));
    bench.add(&[after]);
    assert_eq!(
        advertised(&bench, after),
        vec![sessions[2]],
        "the fastest first"
    );
}

/// Sessions that open before the pool attaches announce the whole pool once
/// the first snapshot, which the IO reads as a resync, turns it on: every
/// session, whatever its rank, in that step, even with a window of one, so
/// none waits the advert delay.
#[test]
fn the_first_snapshot_opens_sessions_waiting_for_the_pool() {
    let mut bench = Bench::with(one_at_once(ADVERT_DELAY), false, &[]);
    let sessions = vec![bench.join(1), bench.join(2)];
    let quiet = !bench.tracker.seen.contains_key("advert");
    assert!(quiet, "nothing goes out before the pool");

    let pooled = bench.id(0);
    bench.pool.insert(pooled, SIZE);
    bench.active = true;
    bench.now = Duration::from_secs(1);
    bench.resync();
    assert_eq!(advertised(&bench, pooled), sessions);
}

/// A batch that turns the pool on again opens each session on the pool
/// after it, as its routine reads that batch. So an addition in the batch
/// goes to every session in that step as part of the whole pool, even with
/// a window of one.
#[test]
fn an_addition_in_the_batch_that_turns_the_pool_on_goes_to_everyone_at_once() {
    let mut bench = Bench::with(one_at_once(ADVERT_DELAY), true, &[]);
    let sessions = vec![bench.join(1), bench.join(2)];
    bench.turn_off();

    let added = bench.id(0);
    bench.active = true;
    bench.now = Duration::from_secs(1);
    bench.add(&[added]);
    assert_eq!(advertised(&bench, added), sessions);
}

/// A resync keeps the adverts that still stand, forgets the rest, and
/// announces what it finds.
#[test]
fn a_resync_rebuilds_every_session_from_the_snapshot() {
    let [kept, gone, found] = ids(0..3)[..] else {
        unreachable!("three ids")
    };
    let mut bench = Bench::with(FanOut::default(), true, &[kept, gone]);
    let session = bench.connect(1, false);
    assert_eq!(bench.adverts(), vec![(session, kept), (session, gone)]);
    bench.hello(session, hello());

    bench.pool.shift_remove(&gone);
    bench.pool.insert(found, SIZE);
    bench.now = Duration::from_secs(1);
    bench.resync();
    assert_eq!(bench.adverts(), vec![(session, found)]);
    let state = bench.machine.session(session).expect("live");
    assert!(state.announced.contains_key(&kept));
    assert!(!state.announced.contains_key(&gone));
    assert_eq!(bench.machine.visible().len(), 2);
}

/// Serve only what was announced: a `GetTxs` gets the body only for an id
/// this session was sent in a `Have` and the pool still holds, within the
/// size its `Hello` takes. An id never announced, one sent only to another
/// session, one the pool let go of, and one too large for the asker get
/// `NotFound`.
#[test]
fn only_an_id_sent_on_the_session_and_still_pooled_is_served() {
    let [kept, dropped, unannounced] = ids(0..3)[..] else {
        unreachable!("three ids")
    };
    let mut bench = Bench::with(FanOut::default(), true, &[kept, dropped]);
    let (asker, other) = (bench.join(1), bench.join(2));
    let small = bench.connect(3, false);
    bench.hello(small, hello_of(INITIAL_WINDOW, SIZE - 1));
    bench.take_have(asker, usize::MAX);
    bench.take_have(small, usize::MAX);
    bench.remove(dropped, RemovalReason::Evicted);
    let cases = [
        (asker, kept, true),
        (asker, dropped, false),
        (asker, unannounced, false),
        (other, kept, false),
        (small, kept, false),
    ];
    for (session, id, served) in cases {
        bench.get_txs(session, id);
        assert_eq!(bench.effects, vec![answer(session, id, served)]);
    }
}

/// A queued advert is served only once a `Have` took it: a `GetTxs` for it
/// before then gets `NotFound`, which leaves the advert queued.
#[test]
fn a_queued_announcement_is_served_only_once_it_is_sent() {
    let [queued, sent] = ids(0..2)[..] else {
        unreachable!("two ids")
    };
    let mut bench = Bench::with(FanOut::default(), true, &[sent, queued]);
    let session = bench.join(1);
    assert_eq!(bench.take_have(session, 1), vec![sent]);

    bench.now = Duration::from_secs(1);
    bench.get_txs(session, sent);
    assert_eq!(bench.effects, vec![answer(session, sent, true)]);
    bench.get_txs(session, queued);
    assert_eq!(bench.effects, vec![answer(session, queued, false)]);
    // A `NotFound` withdraws only a sent advert. The queued one has not
    // reached the peer, so it stays queued.
    assert_eq!(bench.machine.queued_have(session), 1);
}

/// An admission the pool removes before a `Have` takes it leaves nothing
/// queued.
#[test]
fn an_addition_removed_before_its_have_is_never_sent() {
    let mut bench = Bench::new();
    let session = bench.join(1);
    let id = bench.id(0);
    bench.now = Duration::from_secs(1);
    bench.add(&[id]);
    bench.remove(id, RemovalReason::Evicted);
    assert_eq!(bench.machine.queued_have(session), 0);
    assert!(bench.take_have(session, 1_024).is_empty());
}

/// An advert stands until the session reads the id's removal: a removal for
/// any reason withdraws it whether it was queued or sent, and a later
/// admission is announced afresh to the peer that was told before. A tip
/// reset parks a sent advert, and the peer's request meanwhile withdraws it.
#[test]
fn a_removal_withdraws_an_advert_and_a_readmission_is_announced_again() {
    for sent in [false, true] {
        for reason in [RemovalReason::Reset, RemovalReason::Mined] {
            let case = format!("sent {sent}, {reason:?}");
            let id = ids(0..1)[0];
            let mut bench = Bench::with(FanOut::default(), true, &[id]);
            let session = bench.join(1);
            if sent {
                assert_eq!(bench.take_have(session, usize::MAX), vec![id], "{case}");
            }
            match reason {
                RemovalReason::Reset => bench.new_tip(true),
                _ => bench.remove(id, reason),
            }
            assert_eq!(bench.machine.queued_have(session), 0, "{case}: withdrawn");
            bench.get_txs(session, id);
            assert_eq!(bench.effects, vec![answer(session, id, false)], "{case}");

            bench.add(&[id]);
            assert_eq!(bench.adverts(), vec![(session, id)], "{case}: again");
            assert_eq!(bench.take_have(session, usize::MAX), vec![id], "{case}");
            bench.get_txs(session, id);
            assert_eq!(bench.effects, vec![answer(session, id, true)], "{case}");
        }
    }
}

/// A reset is no removal for the peer, which keeps what it had. An advert
/// it was sent comes back with the re-admission without a second advert,
/// and its request is served. A peer that announced an id is not told it.
/// Only an advert still queued at the reset is announced again.
#[test]
fn a_reset_keeps_what_the_peer_has() {
    let mut bench = Bench::new();
    let (sent, told, queued) = (bench.id(0), bench.id(1), bench.id(2));
    let (told_to, teller) = (bench.join(1), bench.join(2));
    bench.add(&[sent]);
    assert_eq!(bench.take_have(told_to, usize::MAX), vec![sent]);
    assert_eq!(bench.take_have(teller, usize::MAX), vec![sent]);
    bench.have(teller, &[told]);
    bench.add(&[told]);
    assert_eq!(bench.adverts(), vec![(told_to, told)]);
    assert_eq!(bench.take_have(told_to, usize::MAX), vec![told]);
    bench.add(&[queued]);

    bench.new_tip(true);
    bench.add(&[sent, told, queued]);
    let mut adverts = bench.adverts();
    adverts.sort_by_key(|(session, _)| *session);
    assert_eq!(adverts, vec![(told_to, queued), (teller, queued)]);
    for (session, id) in [(told_to, sent), (told_to, told), (teller, sent)] {
        bench.get_txs(session, id);
        assert_eq!(bench.effects, vec![answer(session, id, true)]);
    }
}

/// A parked advert stands until something the peer can see withdraws it,
/// however many resets come first: a second reset while the id still waits
/// to be verified again, or one of an empty pool, leaves it parked, and the
/// re-admission is not announced again.
#[test]
fn a_parked_advert_outlives_later_resets() {
    let mut bench = Bench::new();
    let (waiting, back) = (bench.id(0), bench.id(1));
    let session = bench.join(1);
    bench.add(&[waiting, back]);
    assert_eq!(bench.take_have(session, usize::MAX), vec![waiting, back]);
    bench.new_tip(true);
    bench.add(&[back]);
    bench.new_tip(true);
    bench.new_tip(true);
    bench.add(&[waiting, back]);
    assert!(bench.adverts().is_empty());
    for id in [waiting, back] {
        bench.get_txs(session, id);
        assert_eq!(bench.effects, vec![answer(session, id, true)]);
    }
}

/// One read can hold several resets of an id and its re-admissions. Each
/// re-admission brings the parked advert back, so the next reset parks it
/// again, and the last re-admission is not announced again.
#[test]
fn a_read_of_several_resets_keeps_the_parked_advert() {
    let mut bench = Bench::new();
    let id = bench.id(0);
    let session = bench.join(1);
    bench.add(&[id]);
    assert_eq!(bench.take_have(session, usize::MAX), vec![id]);
    let reset = Change::Removed {
        id,
        reason: RemovalReason::Reset,
    };
    bench.publish(vec![reset, Change::Added(id), reset, Change::Added(id)]);
    assert!(bench.adverts().is_empty());
    bench.get_txs(session, id);
    assert_eq!(bench.effects, vec![answer(session, id, true)]);
}

/// A refused re-admission leaves the id out of the pool, as a removal does,
/// so it withdraws the parked advert, and a later admission is announced
/// again.
#[test]
fn a_refusal_withdraws_a_parked_advert() {
    let mut bench = Bench::new();
    let id = bench.id(0);
    let session = bench.join(1);
    bench.add(&[id]);
    assert_eq!(bench.take_have(session, usize::MAX), vec![id]);
    bench.new_tip(true);
    bench.publish(vec![Change::Refused(id)]);
    bench.add(&[id]);
    assert_eq!(bench.adverts(), vec![(session, id)]);
}

/// A resync restores a parked advert whose id the snapshot shows, without
/// a second advert. It drops one still out of the pool, since a snapshot
/// cannot show whether the id left for good meanwhile, so its re-admission
/// is announced again.
#[test]
fn a_resync_restores_parked_adverts_whose_ids_are_back() {
    let mut bench = Bench::new();
    let (back, out) = (bench.id(0), bench.id(1));
    let session = bench.join(1);
    bench.add(&[back, out]);
    assert_eq!(bench.take_have(session, usize::MAX), vec![back, out]);
    bench.new_tip(true);
    bench.pool.insert(back, SIZE);
    bench.resync();
    assert!(bench.adverts().is_empty());
    bench.get_txs(session, back);
    assert_eq!(bench.effects, vec![answer(session, back, true)]);
    bench.add(&[out]);
    assert_eq!(bench.adverts(), vec![(session, out)]);
}

/// A peer's own `NotFound` withdraws what it told this node: an id it
/// announced and then answered `NotFound` for is announced to it once the
/// pool admits it from elsewhere, while a peer that still holds the id is
/// skipped.
#[test]
fn a_peers_not_found_lets_a_later_admission_reach_it() {
    let mut bench = Bench::new();
    let id = bench.id(0);
    let (denier, holder) = (bench.join(1), bench.join(2));
    bench.have(denier, &[id]);
    bench.have(holder, &[id]);
    bench.fetch(denier, id);
    bench.not_found(denier, id);
    bench.add(&[id]);
    assert_eq!(bench.adverts(), vec![(denier, id)]);
}

// The wire.

/// The `Hello` rules: a state message before the `Hello`, a second `Hello`
/// and a `Hello` outside the protocol's limits each close the session with
/// their own reason, and no request goes to a session before its `Hello`.
#[test]
fn hello_rules_close_with_their_own_reasons() {
    let mut bench = Bench::new();
    let early = bench.connect(1, false);
    bench.get_txs(early, bench.id(0));
    assert_eq!(bench.closes(), vec![broke(early, Violation::NoHelloFirst)]);
    let twice = bench.join(2);
    bench.hello(twice, hello());
    assert_eq!(bench.closes(), vec![broke(twice, Violation::HelloTwice)]);
    let (bytes, too_many) = (MAX_TX_BYTES, MAX_SERVES + 1);
    let bad = [
        hello_of(0, bytes),
        hello_of(too_many, bytes),
        hello_of(1, bytes + 1),
    ];
    for (peer, bad) in (3..).zip(bad) {
        let session = bench.connect(peer, false);
        bench.hello(session, bad);
        let closed = broke(session, Violation::BadHello);
        assert_eq!(bench.closes(), vec![closed], "{bad:?}");
    }

    let waiting = bench.connect(9, false);
    let id = bench.id(1);
    bench.have(waiting, &[id]);
    assert!(bench.calls().is_empty(), "nothing before the Hello");
    bench.hello(waiting, hello());
    bench.fetch(waiting, id);
}

/// A body is judged before it is decoded: one of another size than its
/// peer announced closes the session as `WrongSize`, one that does not hash
/// to the requested id as `WrongId`, one that does not decode as
/// `Undecodable`, and an answer to nothing, a body or a `NotFound`, as
/// `Unrequested`.
#[test]
fn each_bad_answer_closes_with_its_own_reason() {
    for case in 0..5 {
        let mut bench = Bench::new();
        let (id, other) = (bench.id(0), bench.id(1));
        let session = bench.join(1);
        bench.have(session, &[id]);
        bench.fetch(session, id);
        // Whether the machine let the IO decode the body, and why it closes
        // the session.
        let (read, violation) = match case {
            0 => (bench.arrived(session, id, SIZE + 1), Violation::WrongSize),
            1 => (bench.deliver(session, id, bench.tx(1)), Violation::WrongId),
            2 => (bench.arrived(session, other, SIZE), Violation::Unrequested),
            3 => {
                bench.undecodable(session, id);
                (true, Violation::Undecodable)
            }
            _ => {
                bench.not_found(session, other);
                (false, Violation::Unrequested)
            }
        };
        // Only a body of the announced size, for a request, is decoded.
        let decoded = matches!(violation, Violation::WrongId | Violation::Undecodable);
        assert_eq!(read, decoded, "{violation:?}");
        assert_eq!(bench.closes(), vec![broke(session, violation)]);
    }
}

/// The peer may have as many requests with answers coming as our `Hello`
/// serves. One answered `NotFound` frees its place in its own step, and one
/// served frees it once the IO starts writing the answer. A request past
/// the limit, or a second request for an id whose answer is coming, closes
/// the session.
#[test]
fn a_request_past_our_hello_or_twice_while_answered_closes_the_peer() {
    let mut bench = Bench::new();
    let ids: Vec<UnminedTxId> = (0..=16).map(|n| bench.id(n)).collect();
    bench.add(&ids);
    let unknown = bench.id(17);
    let twice = bench.join(1);
    bench.take_have(twice, ids.len());
    bench.get_txs(twice, ids[0]);
    bench.get_txs(twice, ids[0]);
    assert_eq!(
        bench.closes(),
        vec![broke(twice, Violation::RequestedTwice)]
    );

    let pushy = bench.join(2);
    bench.take_have(pushy, ids.len());
    for _ in 0..2 * MAX_SERVES {
        bench.get_txs(pushy, unknown);
    }
    for id in &ids[..MAX_SERVES] {
        bench.get_txs(pushy, *id);
    }
    bench.served(pushy, ids[0]);
    bench.get_txs(pushy, ids[MAX_SERVES]);
    assert!(
        bench.closes().is_empty(),
        "a started answer frees its place"
    );
    bench.get_txs(pushy, unknown);
    assert_eq!(
        bench.closes(),
        vec![broke(pushy, Violation::TooManyRequests)]
    );
}

/// The IO asks the machine about a body before it decodes it: an answer to
/// nothing is a violation, and a late answer is dropped unread, so a
/// malformed late body never costs the peer its connection.
#[test]
fn a_body_is_judged_before_it_is_decoded() {
    let mut bench = Bench::new();
    let (wanted, other) = (bench.id(0), bench.id(1));
    let session = bench.join(1);
    bench.have(session, &[wanted]);
    bench.fetch(session, wanted);

    // A body of the announced size for the outstanding request is read.
    assert!(bench.arrived(session, wanted, SIZE));
    assert!(bench.effects.is_empty());

    // Past the request's deadline the node stops waiting, and the answer is
    // dropped unread, without a penalty.
    assert!(bench.next());
    assert!(!bench.arrived(session, wanted, SIZE));
    assert!(bench.closes().is_empty());

    // An answer to nothing closes the connection.
    assert!(!bench.arrived(session, other, SIZE));
    assert_eq!(bench.closes(), vec![broke(session, Violation::Unrequested)]);
}

// The machine's own bookkeeping.

/// A timer kind with one time at once keeps one entry however often its
/// source moves it, as a peer whose deadlines move on every send would push
/// it. Held adverts keep one entry per due time, and popping the front
/// forgets it.
#[test]
fn a_moved_timer_replaces_its_older_entry() {
    let id = ids(0..1)[0];
    let mut timers = Timers::default();
    for n in 1..=1_000u64 {
        let at = Duration::from_secs(n);
        timers.push(at, Timer::Deadline(id));
        timers.push(at, Timer::GiveUp(id));
    }
    assert_eq!(timers.set.len(), 2);
    for n in 1..=3u64 {
        timers.push(Duration::from_secs(n), Timer::Held);
    }
    assert_eq!(timers.set.len(), 5);
    while timers.first().is_some() {
        timers.pop_first();
    }
    assert!(timers.latest.is_empty());
}

#[cfg(not(zakura_sim))]
#[tokio::test(start_paused = true)]
async fn parity_pause_defers_adverts_and_crossed_pool_grants() {
    use crate::zakura::tx_relay::pause::Pause;
    use zakura_chain::block::Hash;

    let mut bench = Bench::new();
    let (outbound, incoming, later) = (bench.id(1), bench.id(2), bench.id(3));
    bench.add(&[outbound]);
    let session = bench.join(1);
    let pause = Pause::enabled();
    bench.machine.machines.get_mut(&session).unwrap().pause = pause.clone();
    bench.have(session, &[incoming]);
    let call = bench.call(incoming);
    let guard = pause.begin(Hash([1; 32]), Hash([2; 32])).unwrap();
    let grant = bench.granted(false);
    bench.answer(call, grant);
    assert!(bench.asked().is_empty());
    bench.have(session, &[later]);
    bench.tick(HAVE_RETRY);
    assert!(called(&bench).is_empty());
    assert!(bench
        .send_have(session, MAX_SERVES + 1, Paid::Now)
        .is_empty());
    drop(guard);
    // A resume notification makes the routine step even without a timer.
    bench.rtt(session, MS);
    assert_eq!(
        bench.send_have(session, MAX_SERVES + 1, Paid::Now),
        vec![outbound]
    );
    assert!(called(&bench).contains(&incoming));
    assert!(called(&bench).contains(&later));
    bench.fetch(session, incoming);
}

#[cfg(not(zakura_sim))]
#[tokio::test(start_paused = true)]
async fn parity_pause_preserves_a_previous_advert_and_request() {
    use crate::zakura::tx_relay::pause::Pause;
    use zakura_chain::block::Hash;

    let mut bench = Bench::new();
    let (sent, requested) = (bench.id(1), bench.id(2));
    bench.add(&[sent]);
    let session = bench.join(1);
    let pause = Pause::enabled();
    bench.machine.machines.get_mut(&session).unwrap().pause = pause.clone();
    assert_eq!(
        bench.send_have(session, MAX_SERVES + 1, Paid::Now),
        vec![sent]
    );
    bench.have(session, &[requested]);
    bench.fetch(session, requested);
    let _guard = pause.begin(Hash([3; 32]), Hash([4; 32])).unwrap();
    bench.get_txs(session, sent);
    assert_eq!(
        bench.effects,
        vec![RelayEffect::Serve { session, id: sent }]
    );
    bench.not_found(session, requested);
    assert!(!bench
        .machine
        .session(session)
        .unwrap()
        .requests
        .contains_key(&requested));
}

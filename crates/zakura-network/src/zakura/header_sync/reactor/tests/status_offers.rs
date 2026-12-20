//! Each cached status starts at most one ordinary attempt.
//!
//! Tests that call an inner handler run [`HeaderSyncReactor::schedule_cached_statuses`]
//! afterwards, as the reactor loop does after every event.

use super::*;
use crate::zakura::testkit::TraceCapture;
use crate::zakura::FramedRecv;
use tokio::time;
use zakura_header_chain::MAX_STAGED_TARGETS_V1;

/// Runs `phase` with `reactor`'s header sync trace captured, and returns how
/// many peers its full cached-offer passes walked, from their
/// `header_cached_offer_pass` rows.
async fn cached_offer_visits(
    reactor: &mut HeaderSyncReactor,
    phase: impl FnOnce(&mut HeaderSyncReactor),
) -> u64 {
    let mut capture = TraceCapture::for_test("cached_offer_visits").expect("trace capture starts");
    let traced = crate::zakura::ZakuraTrace::new(capture.tracer(), "cached-offers");
    let untraced = std::mem::replace(&mut reactor.startup.trace, traced);
    phase(reactor);
    reactor.startup.trace = untraced;
    capture.flush().await;
    let visits = capture
        .reader()
        .expect("the trace reloads")
        .table(HEADER_SYNC_TABLE.table())
        .rows()
        .into_iter()
        .filter(|row| row[hs_trace::EVENT] == hs_trace::HEADER_CACHED_OFFER_PASS)
        .map(|row| {
            row[hs_trace::PEERS_CONSIDERED]
                .as_u64()
                .expect("a pass records its peer count")
        })
        .sum();
    let _ = capture.finish().await.expect("trace capture finishes");
    visits
}

fn offers_reactor() -> (
    HeaderSyncReactor,
    mpsc::Receiver<HeaderPortOperation>,
    zakura_header_chain::EngineSnapshot,
) {
    let mut startup = startup(CancellationToken::new());
    let anchor = zakura_header_chain::Frontier::new(startup.anchor.0, startup.anchor.1);
    let snapshot = committed_snapshot(anchor);
    let (_snapshots_tx, snapshots_rx) = watch::channel(Some(snapshot.clone()));
    startup.committed_snapshots = Some(snapshots_rx);
    let (_, actions, reactor) =
        build_header_sync_reactor(startup).expect("the status offer fixture starts");
    (reactor, actions, snapshot)
}

fn connect(reactor: &mut HeaderSyncReactor, byte: u8) -> (ZakuraPeerId, FramedRecv) {
    let (peer, outbound, _) = connect_with_sender(reactor, byte);
    (peer, outbound)
}

/// [`connect`], also returning the session's sender, so a test can fill its
/// queue.
fn connect_with_sender(
    reactor: &mut HeaderSyncReactor,
    byte: u8,
) -> (ZakuraPeerId, FramedRecv, crate::zakura::FramedSend) {
    let peer = ZakuraPeerId::new(vec![byte; 32]).expect("the test peer ID has the required length");
    let (send, mut outbound) = framed_channel(8);
    reactor.handle_peer_connected(PeerSession::from_parts(
        peer.clone(),
        send.clone(),
        CancellationToken::new(),
    ));
    outbound.try_recv().expect("the initial status was sent");
    (peer, outbound, send)
}

pub(super) fn status_for(
    snapshot: &zakura_header_chain::EngineSnapshot,
    target: block::Hash,
) -> Status {
    let anchor = snapshot.frontiers.finalized;
    Status {
        work_anchor_height: anchor.height,
        work_anchor_hash: anchor.hash,
        selected_tip_height: block::Height(2),
        selected_tip_hash: target,
        suffix_cumulative_work: zakura_chain::work::difficulty::U256::from(2_u8),
        oldest_retained_height: anchor.height,
        max_headers_per_response: 1,
        max_subscriptions: 1,
        max_message_bytes: 2_000_000,
        tree_aux_schema_mask: 0,
    }
}

fn expect_locator_query(
    actions: &mut mpsc::Receiver<HeaderPortOperation>,
    expected_peer: &ZakuraPeerId,
    target: block::Hash,
) -> zakura_header_chain::HeaderWorkAuthority {
    match actions.try_recv() {
        Ok(HeaderPortOperation::QueryHeaderLocator {
            peer,
            target_tip_hash,
            scope,
            ..
        }) if &peer == expected_peer && target_tip_hash == target => scope,
        other => panic!("expected a locator query for {expected_peer:?}, got {other:?}"),
    }
}

/// Runs many scheduler passes and asserts that none of them starts work.
fn assert_quiescent(
    reactor: &mut HeaderSyncReactor,
    actions: &mut mpsc::Receiver<HeaderPortOperation>,
) {
    for _ in 0..32 {
        reactor.schedule_cached_statuses();
    }
    assert!(
        actions.try_recv().is_err(),
        "no scheduler pass may restart an attempt without a fresh status"
    );
}

/// Starts `peer`'s request for `target` and returns the sent `Open`.
fn start_request(
    reactor: &mut HeaderSyncReactor,
    peer: &ZakuraPeerId,
    outbound: &mut FramedRecv,
    scope: zakura_header_chain::HeaderWorkAuthority,
    target: block::Hash,
    locator: zakura_header_chain::Frontier,
) -> v9::SubscribeHeaders {
    reactor.handle_header_locator_ready(
        peer.clone(),
        0,
        target,
        scope,
        Some(zakura_header_chain::HeaderLocator::for_continuation(
            locator,
        )),
    );
    let open = update(outbound.try_recv().expect("the Open is sent"));
    assert_eq!(open.operation, v9::Operation::Open);
    open
}

/// Starts `peer`'s request for `target`, ends it with `TargetNotRetained`, and
/// ends the event.
fn answer_unretained(
    reactor: &mut HeaderSyncReactor,
    snapshot: &zakura_header_chain::EngineSnapshot,
    peer: &ZakuraPeerId,
    outbound: &mut FramedRecv,
    scope: zakura_header_chain::HeaderWorkAuthority,
    target: block::Hash,
) {
    let request = start_request(
        reactor,
        peer,
        outbound,
        scope,
        target,
        snapshot.frontiers.header_best,
    );
    reactor.deliver_outcome(
        peer.clone(),
        0,
        HeadersOutcome {
            subscription_id: request.subscription_id,
            initial_target_tip_hash: target,
            outcome: HeadersOutcomeCode::TargetNotRetained,
        },
    );
    reactor.schedule_cached_statuses();
}

/// Completes `peer`'s locator read as the external driver reports it, then
/// refreshes the committed snapshot and ends the event as a port completion does.
fn complete_locator(
    reactor: &mut HeaderSyncReactor,
    snapshot: &zakura_header_chain::EngineSnapshot,
    peer: &ZakuraPeerId,
    scope: zakura_header_chain::HeaderWorkAuthority,
    target: block::Hash,
    available: bool,
) {
    let locator = available.then(|| {
        zakura_header_chain::HeaderLocator::for_continuation(snapshot.frontiers.header_best)
    });
    reactor.handle_header_locator_ready(peer.clone(), 0, target, scope, locator);
    reactor.refresh_committed_snapshot();
    reactor.schedule_cached_statuses();
}

fn applying_target_status(reactor: &HeaderSyncReactor, owner: &ZakuraPeerId) -> Status {
    reactor
        .peer_work_queue
        .active(owner)
        .expect("the owner has an applying request")
        .target
        .status
        .clone()
}

#[test]
fn unretained_owner_hands_its_target_to_a_cached_alternate() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let (owner, mut owner_outbound) = connect(&mut reactor, 0x71);
    let (alternate, _alternate_outbound) = connect(&mut reactor, 0x72);
    let target = block::Hash([0x42; 32]);
    let status = status_for(&snapshot, target);

    reactor.handle_status(owner.clone(), 0, status.clone());
    let scope = expect_locator_query(&mut actions, &owner, target);
    reactor.handle_status(alternate.clone(), 0, status.clone());
    assert!(
        actions.try_recv().is_err(),
        "the owned target holds back the alternate's status"
    );

    answer_unretained(
        &mut reactor,
        &snapshot,
        &owner,
        &mut owner_outbound,
        scope,
        target,
    );
    expect_locator_query(&mut actions, &alternate, target);
    reactor.handle_status(owner.clone(), 0, status);
    assert!(
        actions.try_recv().is_err(),
        "the failed owner's next status cannot take the target back"
    );
    assert!(reactor.peer_work_queue.awaiting_target(&owner).is_none());
    assert_eq!(
        reactor
            .peer_work_queue
            .awaiting_target(&alternate)
            .map(|target| target.status.selected_tip_hash),
        Some(target)
    );
}

#[test]
fn status_sent_during_the_owners_attempt_cannot_reclaim_its_target() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let (owner, mut owner_outbound) = connect(&mut reactor, 0x71);
    let (alternate, _alternate_outbound) = connect(&mut reactor, 0x72);
    let target = block::Hash([0x42; 32]);
    let status = status_for(&snapshot, target);

    reactor.handle_status(owner.clone(), 0, status.clone());
    let scope = expect_locator_query(&mut actions, &owner, target);
    reactor.handle_status(alternate.clone(), 0, status.clone());
    let request = start_request(
        &mut reactor,
        &owner,
        &mut owner_outbound,
        scope,
        target,
        snapshot.frontiers.header_best,
    );
    // The owner re-advertises before its outcome arrives.
    reactor.handle_status(owner.clone(), 0, status);
    reactor.deliver_outcome(
        owner.clone(),
        0,
        HeadersOutcome {
            subscription_id: request.subscription_id,
            initial_target_tip_hash: target,
            outcome: HeadersOutcomeCode::TargetNotRetained,
        },
    );
    reactor.schedule_cached_statuses();

    expect_locator_query(&mut actions, &alternate, target);
    assert!(reactor.peer_work_queue.awaiting_target(&owner).is_none());
}

#[test]
fn peers_that_both_fail_a_target_wait_for_a_fresh_status() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let (first, mut first_outbound) = connect(&mut reactor, 0x71);
    let (second, mut second_outbound) = connect(&mut reactor, 0x72);
    let target = block::Hash([0x42; 32]);
    let status = status_for(&snapshot, target);

    reactor.handle_status(first.clone(), 0, status.clone());
    let scope = expect_locator_query(&mut actions, &first, target);
    reactor.handle_status(second.clone(), 0, status);
    answer_unretained(
        &mut reactor,
        &snapshot,
        &first,
        &mut first_outbound,
        scope,
        target,
    );
    let scope = expect_locator_query(&mut actions, &second, target);
    answer_unretained(
        &mut reactor,
        &snapshot,
        &second,
        &mut second_outbound,
        scope,
        target,
    );

    assert_quiescent(&mut reactor, &mut actions);
    assert!(reactor.peer_work_queue.awaiting_target(&first).is_none());
    assert!(reactor.peer_work_queue.awaiting_target(&second).is_none());
}

#[test]
fn fresh_status_restores_the_peers_attempt() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let (first, mut first_outbound) = connect(&mut reactor, 0x71);
    let (second, mut second_outbound) = connect(&mut reactor, 0x72);
    let target = block::Hash([0x42; 32]);
    let status = status_for(&snapshot, target);
    reactor.handle_status(first.clone(), 0, status.clone());
    let scope = expect_locator_query(&mut actions, &first, target);
    reactor.handle_status(second.clone(), 0, status.clone());
    answer_unretained(
        &mut reactor,
        &snapshot,
        &first,
        &mut first_outbound,
        scope,
        target,
    );
    let scope = expect_locator_query(&mut actions, &second, target);

    reactor.handle_status(first.clone(), 0, status);
    assert!(
        actions.try_recv().is_err(),
        "the second peer still owns the target"
    );
    answer_unretained(
        &mut reactor,
        &snapshot,
        &second,
        &mut second_outbound,
        scope,
        target,
    );
    expect_locator_query(&mut actions, &first, target);
}

#[test]
fn header_authority_change_restores_spent_statuses() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let (first, _first_outbound) = connect(&mut reactor, 0x71);
    let (second, _second_outbound) = connect(&mut reactor, 0x72);
    let target = block::Hash([0x42; 32]);
    let status = status_for(&snapshot, target);
    reactor.handle_status(first.clone(), 0, status.clone());
    expect_locator_query(&mut actions, &first, target);
    reactor.handle_status(second.clone(), 0, status);
    reactor.retire_peer_work(&first, HeaderRequestTerminal::LocalError);
    reactor.schedule_cached_statuses();
    expect_locator_query(&mut actions, &second, target);
    reactor.retire_peer_work(&second, HeaderRequestTerminal::LocalError);
    assert_quiescent(&mut reactor, &mut actions);

    let mut newer = snapshot;
    newer.header_generation = newer.header_generation.checked_next().unwrap();
    newer.state_version = newer.state_version.checked_next().unwrap();
    reactor.observe_latest_committed_snapshot(newer);
    expect_locator_query(&mut actions, &first, target);
    assert!(
        actions.try_recv().is_err(),
        "the restored statuses still name one target, so only one peer pursues it"
    );
}

#[test]
fn status_held_back_at_capacity_is_staged_when_a_slot_frees() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let fillers: Vec<_> = (0..MAX_STAGED_TARGETS_V1)
        .map(|index| {
            let byte = u8::try_from(index).expect("the staged target cap fits u8");
            let peer = ZakuraPeerId::new(vec![byte; 32])
                .expect("the test peer ID has the required length");
            let target = block::Hash([byte; 32]);
            let staged = AdvertisedHeaderTarget {
                scope: zakura_header_chain::HeaderWorkAuthority::for_target(&snapshot, target),
                session_id: 0,
                status: status_for(&snapshot, target),
            };
            assert_eq!(
                reactor
                    .peer_work_queue
                    .stage(peer.clone(), staged, PeerWorkPriority::Normal),
                QueueWorkResult::NeedsLocator
            );
            peer
        })
        .collect();
    let (held_back, _held_back_outbound) = connect(&mut reactor, 0x72);
    let target = block::Hash([0x42; 32]);

    reactor.handle_status(held_back.clone(), 0, status_for(&snapshot, target));
    assert!(
        actions.try_recv().is_err(),
        "the full queue holds back the status"
    );

    reactor.retire_peer_work(&fillers[0], HeaderRequestTerminal::LocalError);
    reactor.schedule_cached_statuses();
    expect_locator_query(&mut actions, &held_back, target);
}

#[test]
fn completion_release_stages_a_cached_alternate() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let (owner, _outbound) = connect(&mut reactor, 0x71);
    let (alternate, _alternate_outbound) = connect(&mut reactor, 0x72);
    seed_applying_request(&mut reactor, &snapshot, owner.clone(), 0);
    let status = applying_target_status(&reactor, &owner);
    let target = status.selected_tip_hash;
    reactor.handle_status(alternate.clone(), 0, status);
    assert!(actions.try_recv().is_err());

    // A completion retires the owner's work, then refreshes the committed snapshot.
    reactor.retire_peer_work(&owner, HeaderRequestTerminal::LocalError);
    reactor.refresh_committed_snapshot();
    reactor.schedule_cached_statuses();
    expect_locator_query(&mut actions, &alternate, target);
}

#[test]
fn applied_target_is_not_staged_for_alternates() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let (owner, _outbound) = connect(&mut reactor, 0x71);
    let (alternate, _alternate_outbound) = connect(&mut reactor, 0x72);
    let (source, owner_scope, _) = seed_applying_request(&mut reactor, &snapshot, owner.clone(), 0);
    let status = applying_target_status(&reactor, &owner);
    reactor.handle_status(alternate, 0, status);
    reactor.handle_event(Event::HeaderTargetAdmissionReady {
        peer: owner,
        source,
        owner: owner_scope,
        result: HeaderTargetAdmissionResult::Applied,
    });
    assert_quiescent(&mut reactor, &mut actions);
}

#[test]
fn already_known_target_is_not_staged_for_alternates() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let (owner, mut owner_outbound) = connect(&mut reactor, 0x71);
    let (alternate, _alternate_outbound) = connect(&mut reactor, 0x72);
    let target = block::Hash([0x42; 32]);
    let status = status_for(&snapshot, target);
    reactor.handle_status(owner.clone(), 0, status.clone());
    let scope = expect_locator_query(&mut actions, &owner, target);
    reactor.handle_status(alternate, 0, status);

    // The locator already contains the target, so no subscription opens.
    let known = zakura_header_chain::Frontier::new(block::Height(2), target);
    reactor.handle_header_locator_ready(
        owner.clone(),
        0,
        target,
        scope,
        Some(zakura_header_chain::HeaderLocator::for_continuation(known)),
    );
    assert!(owner_outbound.try_recv().is_err());
    assert!(reactor.peer_work_queue.active(&owner).is_none());
    assert_quiescent(&mut reactor, &mut actions);
}

#[test]
fn resource_stall_waits_before_staging_an_alternate() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let (owner, _outbound) = connect(&mut reactor, 0x71);
    let (alternate, _alternate_outbound) = connect(&mut reactor, 0x72);
    let (source, owner_scope, branch) =
        seed_applying_request(&mut reactor, &snapshot, owner.clone(), 0);
    let status = applying_target_status(&reactor, &owner);
    reactor.handle_status(alternate.clone(), 0, status.clone());
    reactor.handle_event(Event::HeaderTargetAdmissionReady {
        peer: owner,
        source,
        owner: owner_scope,
        result: HeaderTargetAdmissionResult::ResourceStalled(
            zakura_header_chain::CommittedStallReceipt {
                state_version: snapshot.state_version,
                alarm_changed: true,
                attempted_branch: Some(branch),
            },
        ),
    });
    reactor.handle_status(alternate.clone(), 0, status.clone());
    assert_quiescent(&mut reactor, &mut actions);

    let mut newer = snapshot;
    newer.state_version = newer.state_version.checked_next().unwrap();
    reactor.observe_latest_committed_snapshot(newer);
    expect_locator_query(&mut actions, &alternate, status.selected_tip_hash);
}

#[test]
fn status_too_small_for_one_header_is_not_staged() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let (first, _first_outbound) = connect(&mut reactor, 0x71);
    let (second, _second_outbound) = connect(&mut reactor, 0x72);
    let mut status = status_for(&snapshot, block::Hash([0x42; 32]));
    status.max_message_bytes = 1;

    reactor.handle_status(first.clone(), 0, status.clone());
    reactor.handle_status(second.clone(), 0, status);
    assert_quiescent(&mut reactor, &mut actions);
    assert!(reactor.peer_work_queue.awaiting_target(&first).is_none());
    assert!(reactor.peer_work_queue.awaiting_target(&second).is_none());
}

#[test]
fn failed_locator_reads_do_not_alternate_between_cached_statuses() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let (first, _first_outbound) = connect(&mut reactor, 0x71);
    let (second, _second_outbound) = connect(&mut reactor, 0x72);
    let target = block::Hash([0x42; 32]);
    let status = status_for(&snapshot, target);
    reactor.handle_status(first.clone(), 0, status.clone());
    let scope = expect_locator_query(&mut actions, &first, target);
    reactor.handle_status(second.clone(), 0, status);

    complete_locator(&mut reactor, &snapshot, &first, scope, target, false);
    let scope = expect_locator_query(&mut actions, &second, target);
    complete_locator(&mut reactor, &snapshot, &second, scope, target, false);
    assert_quiescent(&mut reactor, &mut actions);
}

#[test]
fn failed_sends_do_not_alternate_between_cached_statuses() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let (first, first_outbound) = connect(&mut reactor, 0x71);
    let (second, second_outbound) = connect(&mut reactor, 0x72);
    drop(first_outbound);
    drop(second_outbound);
    let target = block::Hash([0x42; 32]);
    let status = status_for(&snapshot, target);
    reactor.handle_status(first.clone(), 0, status.clone());
    let scope = expect_locator_query(&mut actions, &first, target);
    reactor.handle_status(second.clone(), 0, status);

    complete_locator(&mut reactor, &snapshot, &first, scope, target, true);
    assert!(reactor.peer_work_queue.active(&first).is_none());
    let scope = expect_locator_query(&mut actions, &second, target);
    complete_locator(&mut reactor, &snapshot, &second, scope, target, true);
    assert!(reactor.peer_work_queue.active(&second).is_none());
    assert_quiescent(&mut reactor, &mut actions);
}

#[test]
fn headroom_counts_pending_locator_reads_at_their_negotiated_size() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let (owner, _outbound) = connect(&mut reactor, 0x71);
    seed_applying_request(&mut reactor, &snapshot, owner.clone(), 0);
    // Two headers of shared headroom remain.
    reactor
        .peer_work_queue
        .set_capacity_for_test(&owner, 3998, 0);
    let one_header_bytes = (1..=4096)
        .find(|bytes| {
            v9::page_capacity(
                header_sync_header_bytes_for_network(&reactor.startup.network),
                AuxSchema::None,
                *bytes,
            ) == 1
        })
        .expect("some message size fits exactly one header");

    // The first peer advertises many headers per response but bytes for only one.
    let (byte_limited, _byte_limited_outbound) = connect(&mut reactor, 0x72);
    let mut byte_limited_status = status_for(&snapshot, block::Hash([0x72; 32]));
    byte_limited_status.max_headers_per_response = 250;
    byte_limited_status.max_message_bytes = u32::try_from(one_header_bytes).unwrap();
    reactor.handle_status(byte_limited.clone(), 0, byte_limited_status);
    expect_locator_query(&mut actions, &byte_limited, block::Hash([0x72; 32]));

    let (second, _second_outbound) = connect(&mut reactor, 0x73);
    reactor.handle_status(
        second.clone(),
        0,
        status_for(&snapshot, block::Hash([0x73; 32])),
    );
    expect_locator_query(&mut actions, &second, block::Hash([0x73; 32]));

    let (third, _third_outbound) = connect(&mut reactor, 0x74);
    reactor.handle_status(
        third.clone(),
        0,
        status_for(&snapshot, block::Hash([0x74; 32])),
    );
    assert!(
        actions.try_recv().is_err(),
        "two pending one-header reads use all remaining headroom"
    );
    assert!(!reactor.state.peers[&third].status_spent);
}

/// Records every event it's handed.
#[derive(Debug, Default)]
struct Recorded(std::sync::Mutex<Vec<observe::ReactorEvent>>);

impl observe::HeaderSyncObserver for Recorded {
    fn observe(&self, event: observe::ReactorEvent) {
        self.0
            .lock()
            .expect("no test panics holding it")
            .push(event);
    }
}

impl Recorded {
    /// The `EventTaken` events recorded so far.
    fn taken(&self) -> Vec<observe::ReactorEvent> {
        self.0
            .lock()
            .expect("no test panics holding it")
            .iter()
            .filter(|event| matches!(event, observe::ReactorEvent::EventTaken { .. }))
            .cloned()
            .collect()
    }

    /// The `HeadroomWait` and `CachedPassDeferred` events recorded so far.
    fn waits(&self) -> Vec<observe::ReactorEvent> {
        self.0
            .lock()
            .expect("no test panics holding it")
            .iter()
            .filter(|event| {
                matches!(
                    event,
                    observe::ReactorEvent::HeadroomWait { .. }
                        | observe::ReactorEvent::CachedPassDeferred { .. }
                )
            })
            .cloned()
            .collect()
    }
}

/// An offer held back with no header room left reports a `HeadroomWait`
/// for its peer, session and target.
#[test]
fn a_held_back_offer_reports_its_headroom_wait() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let recorder = Arc::new(Recorded::default());
    reactor.startup.observer.0 = Some(recorder.clone());
    let (owner, _owner_outbound) = connect(&mut reactor, 0x71);
    seed_applying_request(&mut reactor, &snapshot, owner.clone(), 0);
    reactor
        .peer_work_queue
        .set_capacity_for_test(&owner, 4000, 0);
    let (waiting, _outbound) = connect(&mut reactor, 0x72);
    let target = block::Hash([0x42; 32]);
    let status = status_for(&snapshot, target);
    let height = status.selected_tip_height;
    reactor.handle_status(waiting.clone(), 0, status);
    assert!(actions.try_recv().is_err(), "no room, so no locator read");
    assert_eq!(
        recorder.waits(),
        [observe::ReactorEvent::HeadroomWait {
            peer: waiting,
            session_id: 0,
            target_tip_hash: target,
            target_height: height,
        }]
    );
}

/// A locator that finds no room to reserve reports a `HeadroomWait`.
#[test]
fn a_locator_with_no_room_reports_its_headroom_wait() {
    let (mut reactor, mut actions, mut snapshot) = offers_reactor();
    let recorder = Arc::new(Recorded::default());
    reactor.startup.observer.0 = Some(recorder.clone());
    reactor.startup.committed_snapshots = None;
    snapshot.frontiers.header_best = zakura_header_chain::Frontier::new(
        block::Height(INTEGRATED_HEADER_BODY_WINDOW_V1 - 401),
        block::Hash([0x40; 32]),
    );
    reactor.observe_latest_committed_snapshot(snapshot.clone());
    let (owner, _owner_outbound) = connect(&mut reactor, 0x71);
    seed_applying_request(&mut reactor, &snapshot, owner.clone(), 0);
    let (waiting, _outbound) = connect(&mut reactor, 0x72);
    let target = block::Hash([0x42; 32]);
    let mut status = status_for(&snapshot, target);
    status.selected_tip_height = block::Height(INTEGRATED_HEADER_BODY_WINDOW_V1 + 1);
    reactor.handle_status(waiting.clone(), 0, status);
    let scope = expect_locator_query(&mut actions, &waiting, target);
    reactor
        .peer_work_queue
        .set_capacity_for_test(&owner, 151, 250);
    complete_locator(&mut reactor, &snapshot, &waiting, scope, target, true);
    assert_eq!(
        recorder.waits(),
        [observe::ReactorEvent::HeadroomWait {
            peer: waiting,
            session_id: 0,
            target_tip_hash: target,
            target_height: block::Height(INTEGRATED_HEADER_BODY_WINDOW_V1 + 1),
        }]
    );
}

/// A wanted cached-offer pass the pass budget refuses reports
/// `CachedPassDeferred` with the time left to the budget's next refill, a
/// whole interval just after a refill and less once part of it has passed.
#[tokio::test(start_paused = true)]
async fn a_refused_cached_pass_reports_its_refill() {
    let (mut reactor, _actions, _snapshot) = offers_reactor();
    let recorder = Arc::new(Recorded::default());
    reactor.startup.observer.0 = Some(recorder.clone());
    reactor.state.cached_pass_budget.passes = 0;
    reactor.state.cached_pass_budget.refilled_at = Instant::now();
    reactor.schedule_cached_statuses();
    let elapsed = state::CACHED_PASS_REFILL / 4;
    time::advance(elapsed).await;
    reactor.schedule_cached_statuses();
    assert_eq!(
        recorder.waits(),
        [
            observe::ReactorEvent::CachedPassDeferred {
                refill_in: state::CACHED_PASS_REFILL,
            },
            observe::ReactorEvent::CachedPassDeferred {
                refill_in: state::CACHED_PASS_REFILL - elapsed,
            },
        ]
    );
}

#[test]
fn locator_losing_headroom_keeps_offer_for_body_progress() {
    let (mut reactor, mut actions, mut snapshot) = offers_reactor();
    reactor.startup.committed_snapshots = None;
    snapshot.frontiers.header_best = zakura_header_chain::Frontier::new(
        block::Height(INTEGRATED_HEADER_BODY_WINDOW_V1 - 401),
        block::Hash([0x40; 32]),
    );
    reactor.observe_latest_committed_snapshot(snapshot.clone());
    let (owner, _owner_outbound) = connect(&mut reactor, 0x71);
    seed_applying_request(&mut reactor, &snapshot, owner.clone(), 0);
    let (waiting, mut outbound) = connect(&mut reactor, 0x72);
    let target = block::Hash([0x42; 32]);
    let mut status = status_for(&snapshot, target);
    status.selected_tip_height = block::Height(INTEGRATED_HEADER_BODY_WINDOW_V1 + 1);
    reactor.handle_status(waiting.clone(), 0, status);
    let scope = expect_locator_query(&mut actions, &waiting, target);

    // A continuation can enlarge its claim while the locator read is in flight.
    reactor
        .peer_work_queue
        .set_capacity_for_test(&owner, 151, 250);
    complete_locator(&mut reactor, &snapshot, &waiting, scope, target, true);
    assert!(outbound.try_recv().is_err());
    assert_quiescent(&mut reactor, &mut actions);
    assert!(!reactor.state.peers[&waiting].status_spent);

    // Only verified bodies advance: neither header authority nor the peer status changes.
    snapshot.state_version = snapshot.state_version.checked_next().unwrap();
    snapshot.frontiers.verified_best =
        zakura_header_chain::Frontier::new(block::Height(250), block::Hash([0x43; 32]));
    reactor.observe_latest_committed_snapshot(snapshot.clone());
    let scope = expect_locator_query(&mut actions, &waiting, target);
    start_request(
        &mut reactor,
        &waiting,
        &mut outbound,
        scope,
        target,
        snapshot.frontiers.header_best,
    );
}

#[test]
fn in_flight_locator_waits_for_committed_resource_stall_to_clear() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let (owner, _owner_outbound) = connect(&mut reactor, 0x71);
    let (source, owner_scope, branch) =
        seed_applying_request(&mut reactor, &snapshot, owner.clone(), 0);
    let (waiting, mut outbound) = connect(&mut reactor, 0x72);
    let target = block::Hash([0x42; 32]);
    reactor.handle_status(waiting.clone(), 0, status_for(&snapshot, target));
    let scope = expect_locator_query(&mut actions, &waiting, target);
    reactor.handle_event(Event::HeaderTargetAdmissionReady {
        peer: owner,
        source,
        owner: owner_scope,
        result: HeaderTargetAdmissionResult::ResourceStalled(
            zakura_header_chain::CommittedStallReceipt {
                state_version: snapshot.state_version,
                alarm_changed: true,
                attempted_branch: Some(branch),
            },
        ),
    });
    complete_locator(&mut reactor, &snapshot, &waiting, scope, target, true);
    assert!(
        outbound.try_recv().is_err(),
        "a ready locator cannot bypass the committed stall"
    );
    assert_eq!(reactor.peer_work_queue.reserved_header_count(&waiting), 0);
    assert_quiescent(&mut reactor, &mut actions);
    assert!(!reactor.state.peers[&waiting].status_spent);
    let mut newer = snapshot;
    newer.state_version = newer.state_version.checked_next().unwrap();
    reactor.observe_latest_committed_snapshot(newer.clone());
    let scope = expect_locator_query(&mut actions, &waiting, target);
    start_request(
        &mut reactor,
        &waiting,
        &mut outbound,
        scope,
        target,
        newer.frontiers.header_best,
    );
}

fn ready_repair(
    reactor: &mut HeaderSyncReactor,
    actions: &mut mpsc::Receiver<HeaderPortOperation>,
    snapshot: &zakura_header_chain::EngineSnapshot,
) {
    reactor.observe_vct_root_repair(zakura_header_chain::VctRootRepairStatus {
        state: zakura_header_chain::VctRootRepairState::Unavailable {
            height: block::Height(1),
        },
        generation: 7,
    });
    let HeaderPortOperation::QueryVctRepairContext { owner, .. } = actions.try_recv().unwrap()
    else {
        panic!("repair must request context");
    };
    let context = zakura_header_chain::VctRepairContext::from_durable_rows(
        snapshot.frontiers.header_best,
        zakura_header_chain::HeaderLocator::for_continuation(snapshot.frontiers.finalized),
        snapshot.state_version,
        None,
        true,
        &[],
    )
    .unwrap();
    reactor.handle_vct_repair_context_ready(owner, VctRepairContextResult::Resolved(context));
}

#[test]
fn repair_send_failure_preserves_ordinary_offer() {
    assert_failed_repair_preserves_offer(false);
}

#[test]
fn repair_budget_failure_preserves_ordinary_offer() {
    assert_failed_repair_preserves_offer(true);
}

fn assert_failed_repair_preserves_offer(full_budget: bool) {
    let (mut reactor, mut actions, mut snapshot) = offers_reactor();
    reactor.startup.committed_snapshots = None;
    snapshot.frontiers.header_best =
        zakura_header_chain::Frontier::new(block::Height(1), block::Hash([0x40; 32]));
    reactor.observe_latest_committed_snapshot(snapshot.clone());
    let (supplier, mut outbound, send) = connect_with_sender(&mut reactor, 0x71);
    let target = block::Hash([0x42; 32]);
    let mut status = status_for(&snapshot, target);
    status.tree_aux_schema_mask = AuxSchema::V1.mask_bit();
    reactor.handle_status(supplier.clone(), 0, status);
    expect_locator_query(&mut actions, &supplier, target);
    let (owner, _owner_outbound) = connect(&mut reactor, 0x72);
    if full_budget {
        seed_applying_request(&mut reactor, &snapshot, owner.clone(), 0);
        reactor
            .peer_work_queue
            .set_capacity_for_test(&owner, 4000, 0);
    } else {
        // Fill the ordered stream so the repair send fails without disconnecting it.
        while send
            .try_send(Frame {
                message_type: 1,
                flags: 0,
                payload: Vec::new(),
            })
            .is_ok()
        {}
    }
    ready_repair(&mut reactor, &mut actions, &snapshot);
    assert!(reactor.peer_work_queue.active(&supplier).is_none());
    assert!(
        !reactor.state.peers[&supplier].status_spent,
        "failed repair must preserve the ordinary offer (full_budget={full_budget})"
    );
    if full_budget {
        reactor.peer_work_queue.remove(&owner);
    } else {
        while outbound.try_recv().is_ok() {}
    }
    reactor.schedule_cached_statuses();
    let scope = expect_locator_query(&mut actions, &supplier, target);
    start_request(
        &mut reactor,
        &supplier,
        &mut outbound,
        scope,
        target,
        snapshot.frontiers.header_best,
    );
}

#[test]
fn status_during_repair_keeps_its_ordinary_attempt() {
    let (mut reactor, mut actions, mut snapshot) = offers_reactor();
    reactor.startup.committed_snapshots = None;
    snapshot.frontiers.header_best =
        zakura_header_chain::Frontier::new(block::Height(1), block::Hash([0x40; 32]));
    reactor.observe_latest_committed_snapshot(snapshot.clone());
    let (supplier, mut outbound) = connect(&mut reactor, 0x71);
    ready_repair(&mut reactor, &mut actions, &snapshot);
    let target = block::Hash([0x42; 32]);
    let mut status = status_for(&snapshot, target);
    status.tree_aux_schema_mask = AuxSchema::V1.mask_bit();
    reactor.handle_status(supplier.clone(), 0, status.clone());
    assert!(matches!(
        reactor.peer_work_queue.active(&supplier).unwrap().purpose,
        HeaderTargetPurpose::SelectedAuxiliaryRepair { .. }
    ));
    let repair = update(outbound.try_recv().expect("repair Open sent"));
    assert!(
        !reactor.state.peers[&supplier].status_spent,
        "the status that assigns repair still offers ordinary work"
    );
    reactor.handle_status(supplier.clone(), 0, status);
    assert!(
        !reactor.state.peers[&supplier].status_spent,
        "a fresh status during repair is not an ordinary attempt"
    );
    reactor.retire_vct_repair();
    assert_eq!(
        update(outbound.try_recv().expect("repair Close sent")).operation,
        v9::Operation::Close
    );
    reactor.schedule_cached_statuses();
    assert!(
        actions.try_recv().is_err(),
        "the next Open waits for the repair's terminal outcome"
    );
    reactor.deliver_outcome(
        supplier.clone(),
        0,
        HeadersOutcome {
            subscription_id: repair.subscription_id,
            initial_target_tip_hash: repair.initial_target_tip_hash,
            outcome: HeadersOutcomeCode::SubscriptionClosed,
        },
    );
    reactor.schedule_cached_statuses();
    let scope = expect_locator_query(&mut actions, &supplier, target);
    start_request(
        &mut reactor,
        &supplier,
        &mut outbound,
        scope,
        target,
        snapshot.frontiers.header_best,
    );
}

/// A full cadence burst of statuses from each of `peers` peers starts one
/// locator read, and another peer's new target still starts at once. The port
/// never answers, so each read stays pending, as under a slow state.
///
/// The peers all advertise one target. Without `retarget`, they repeat their
/// statuses. With it, one more peer sends the same number of statuses while
/// flipping its own unstarted target, which changes the scheduling key every
/// time, so only the cached-pass budget bounds the cost.
#[allow(clippy::print_stderr)]
fn status_flood(peers: u16, retarget: bool) {
    // The `Status` cadence capacity.
    const BURST: usize = 602;
    let mut startup = startup(CancellationToken::new());
    // Admit the default 256 inbound and 256 outbound sessions in one direction.
    startup.config.peer_limits.max_inbound_peers = Some(512);
    let anchor = zakura_header_chain::Frontier::new(startup.anchor.0, startup.anchor.1);
    let snapshot = committed_snapshot(anchor);
    let (_snapshots_tx, snapshots_rx) = watch::channel(Some(snapshot.clone()));
    startup.committed_snapshots = Some(snapshots_rx);
    startup.header_chain_port = v9::FakePort::new(0);
    startup.use_direct_port();
    let (_, _actions, mut reactor) =
        build_header_sync_reactor(startup).expect("the reactor builds");
    let connect_index = |reactor: &mut HeaderSyncReactor, index: u16| {
        let mut id = vec![0xa5; 32];
        id[..2].copy_from_slice(&index.to_be_bytes());
        let peer = ZakuraPeerId::new(id).expect("the test peer ID has the required length");
        let (send, mut outbound) = framed_channel(8);
        reactor.handle_peer_connected(PeerSession::from_parts(
            peer.clone(),
            send,
            CancellationToken::new(),
        ));
        outbound.try_recv().expect("the initial status was sent");
        (peer, outbound)
    };
    let flooders: Vec<_> = (0..peers)
        .map(|index| connect_index(&mut reactor, index))
        .collect();
    let (attacker, _attacker_outbound) = connect_index(&mut reactor, u16::MAX - 1);
    let (honest, _outbound) = connect_index(&mut reactor, u16::MAX);
    let flooded = block::Hash([0x42; 32]);
    let flips = [block::Hash([0x51; 32]), block::Hash([0x52; 32])];
    for (peer, _) in &flooders {
        reactor.handle_status(peer.clone(), 0, status_for(&snapshot, flooded));
        reactor.schedule_cached_statuses();
    }
    let statuses = BURST * flooders.len();
    let started = std::time::Instant::now();
    for index in 0..statuses {
        let (peer, target) = if retarget {
            (&attacker, flips[index % 2])
        } else {
            (&flooders[index % flooders.len()].0, flooded)
        };
        // The loop scans maintenance deadlines before each event.
        std::hint::black_box(reactor.next_maintenance_deadline());
        reactor.handle_status(peer.clone(), 0, status_for(&snapshot, target));
        reactor.schedule_cached_statuses();
    }
    let elapsed = started.elapsed();
    let reads = 1 + usize::from(retarget);
    assert_eq!(reactor.pending_port_operations.len(), reads);
    reactor.handle_status(honest, 0, status_for(&snapshot, block::Hash([0x43; 32])));
    assert_eq!(reactor.pending_port_operations.len(), reads + 1);
    eprintln!(
        "status_flood peers={peers} retarget={retarget} statuses={statuses} elapsed={elapsed:?} ns_per_status={}",
        elapsed.as_nanos() / u128::try_from(statuses).expect("fits u128"),
    );
}

/// Sixteen flooding peers, on every pull request.
#[test]
fn status_floods_start_no_repeated_work() {
    status_flood(16, false);
    status_flood(16, true);
}

/// The default 512 sessions, in full-coverage CI runs.
#[test]
#[ignore = "broad load run; full-coverage CI passes --run-ignored"]
fn maximum_status_floods_start_no_repeated_work() {
    status_flood(510, false);
    status_flood(510, true);
}

/// A status for another tip that arrives while a target applies stays
/// unspent. If the reactor stages it before it sees the applied snapshot, the
/// snapshot retires that attempt and stages the tip again under the new header
/// authority, with no further status from the peer.
#[test]
fn a_new_tip_during_application_starts_under_the_applied_authority() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let (peer, _outbound) = connect(&mut reactor, 0x71);
    let (source, owner, _) = seed_applying_request(&mut reactor, &snapshot, peer.clone(), 0);
    let next_tip = block::Hash([0x43; 32]);
    reactor.handle_status(peer.clone(), 0, status_for(&snapshot, next_tip));
    reactor.schedule_cached_statuses();
    assert!(
        actions.try_recv().is_err(),
        "the applying target holds the peer"
    );

    // The target applies, and the reactor schedules before the new snapshot.
    reactor.handle_header_target_admission_ready(
        peer.clone(),
        source,
        owner,
        HeaderTargetAdmissionResult::Applied,
    );
    reactor.schedule_cached_statuses();
    let stale = expect_locator_query(&mut actions, &peer, next_tip);

    let mut applied = snapshot;
    applied.state_version = applied.state_version.checked_next().unwrap();
    applied.header_generation = applied.header_generation.checked_next().unwrap();
    reactor.observe_latest_committed_snapshot(applied.clone());
    let current = expect_locator_query(&mut actions, &peer, next_tip);
    assert_ne!(current, stale);
    assert_eq!(current.header_generation, applied.header_generation);
}

#[test]
fn locator_evictions_bound_retained_operations() {
    let (mut reactor, _actions, snapshot) = offers_reactor();
    reactor.startup.port_dispatch = PortDispatch::Direct;
    let mut outbounds = Vec::new();
    for byte in 1..=32_u8 {
        if byte > 16 {
            let previous = ZakuraPeerId::new(vec![byte - 1; 32]).unwrap();
            let mut downgrade = status_for(&snapshot, block::Hash([byte - 1; 32]));
            downgrade.suffix_cumulative_work = zakura_chain::work::difficulty::U256::zero();
            reactor.handle_status(previous, 0, downgrade);
        }
        let (peer, outbound) = connect(&mut reactor, byte);
        outbounds.push(outbound);
        reactor.handle_status(peer, 0, status_for(&snapshot, block::Hash([byte; 32])));
    }
    assert!(reactor.state.locators.len() <= MAX_STAGED_TARGETS_V1);
    assert!(reactor.pending_port_operations.len() <= MAX_STAGED_TARGETS_V1);
}

// Models a service that has accepted work which outlives the caller's timeout.
use zakura_node_services::header_chain as port;

#[derive(Default)]
struct DelayedLocatorPort {
    accepted: std::sync::Mutex<Vec<port::LocatorReadPermit>>,
}

impl port::Port for DelayedLocatorPort {
    fn continuation_locator(
        &self,
        _permit: zakura_node_services::header_chain::LocatorReadPermit,
    ) -> port::HeaderChainFuture<
        '_,
        Result<Option<zakura_header_chain::HeaderLocator>, port::PortError>,
    > {
        self.accepted.lock().unwrap().push(_permit);
        Box::pin(std::future::pending())
    }
    fn vct_repair_context(
        &self,
        _: zakura_header_chain::BodyWorkOwner,
        _: block::Height,
    ) -> port::HeaderChainFuture<'_, Result<port::VctRepairContextReply, port::PortError>> {
        Box::pin(async { Ok(port::VctRepairContextReply::Stale) })
    }
    fn acquire_header_path(
        &self,
        _: port::AcquirePath,
    ) -> port::HeaderChainFuture<'_, Result<port::AcquirePathReply, port::PortError>> {
        Box::pin(async { Ok(port::AcquirePathReply::TargetNotRetained { walked: 0 }) })
    }
    fn read_header_path(
        &self,
        _: port::RetainedHeaderPath,
        _: port::ReadPath,
    ) -> port::HeaderChainFuture<'_, Result<port::ReadPathReply, port::PortError>> {
        panic!("the capacity fixture never acquires a path")
    }
    fn release_header_path(
        &self,
        _: port::RetainedHeaderPath,
    ) -> port::HeaderChainFuture<'_, Result<(), port::PortError>> {
        panic!("the capacity fixture never acquires a path")
    }
    fn prepare_header_target(
        &self,
        _: port::PrepareHeaderTarget,
    ) -> port::HeaderChainFuture<'_, port::PrepareHeaderTargetReply> {
        panic!("the capacity fixture only serves headers")
    }
    fn apply_header_target(
        &self,
        _: port::PreparedHeaderTarget,
    ) -> port::HeaderChainFuture<'_, port::ApplyHeaderTargetReply> {
        panic!("the capacity fixture only serves headers")
    }
    fn selected_chain_contains(
        &self,
        _: block::Hash,
    ) -> port::HeaderChainFuture<'_, Result<port::SelectedChainMembership, port::PortError>> {
        panic!("the capacity fixture never serves a subscription")
    }
}

#[tokio::test(start_paused = true)]
async fn locator_timeout_keeps_accepted_work_bounded_and_release_resumes_offers() {
    let (mut reactor, _actions, snapshot) = offers_reactor();
    let port = Arc::new(DelayedLocatorPort::default());
    reactor.startup.header_chain_port = port.clone();
    reactor.startup.port_dispatch = PortDispatch::Direct;
    let mut outbounds = Vec::new();
    for byte in 1..=16 {
        let (peer, outbound) = connect(&mut reactor, byte);
        outbounds.push(outbound);
        reactor.handle_status(
            peer.clone(),
            0,
            status_for(&snapshot, block::Hash([byte; 32])),
        );
        assert!(reactor
            .pending_port_operations
            .next()
            .now_or_never()
            .is_none());
        reactor.handle_peer_disconnected(&peer, 0, "test churn");
    }
    assert_eq!(port.accepted.lock().unwrap().len(), 16);
    assert_eq!(reactor.locator_capacity.available_permits(), 0);
    let (peer, outbound) = connect(&mut reactor, 17);
    outbounds.push(outbound);
    reactor.handle_status(
        peer.clone(),
        0,
        status_for(&snapshot, block::Hash([17; 32])),
    );
    assert!(!reactor.state.peers[&peer].status_spent);
    time::advance(reactor.startup.request_timeout).await;
    while let Some(Some(completion)) = reactor.pending_port_operations.next().now_or_never() {
        reactor.handle_port_completion(completion);
    }
    assert_eq!(reactor.state.locators.len(), 0);
    assert_eq!(reactor.locator_capacity.available_permits(), 0);
    // A cached offer can become idle without a fresh refusal arming the waiter.
    reactor.locator_capacity_waiting = false;
    reactor.schedule_cached_statuses();
    assert!(reactor.locator_capacity_waiting);
    assert_eq!(reactor.state.locators.len(), 0);
    assert!(!reactor.state.peers[&peer].status_spent);
    // The real service finishes one orphaned read. Its last permit drop wakes
    // the reactor's capacity branch, with no timer or new wire Status needed.
    port.accepted.lock().unwrap().pop();
    let permit = reactor
        .locator_capacity
        .clone()
        .acquire_owned()
        .await
        .unwrap();
    drop(permit);
    reactor.locator_capacity_waiting = false;
    reactor.schedule_cached_statuses();
    assert_eq!(reactor.state.locators.len(), 1);
    assert!(reactor
        .pending_port_operations
        .next()
        .now_or_never()
        .is_none());
    assert_eq!(port.accepted.lock().unwrap().len(), 16);
    assert_eq!(reactor.locator_capacity.available_permits(), 0);
    // Shutting down the reactor still cannot free capacity owned by the service.
    let capacity = reactor.locator_capacity.clone();
    drop(reactor);
    assert_eq!(capacity.available_permits(), 0);
    port.accepted.lock().unwrap().clear();
    assert_eq!(capacity.available_permits(), MAX_STAGED_TARGETS_V1);
}

#[tokio::test(start_paused = true)]
async fn locator_reconnect_coalesces_until_stale_completion_releases_capacity() {
    let (mut reactor, _actions, snapshot) = offers_reactor();
    reactor.startup.port_dispatch = PortDispatch::Direct;
    let (peer, _outbound) = connect(&mut reactor, 1);
    reactor.handle_status(peer.clone(), 0, status_for(&snapshot, block::Hash([1; 32])));
    let mut outbounds = Vec::new();
    for session_id in 1..=32 {
        if session_id % 2 == 0 {
            reactor.handle_peer_disconnected(&peer, session_id - 1, "test reconnect");
        }
        let (send, mut outbound) = framed_channel(8);
        reactor.handle_peer_connected(PeerSession::from_parts_with_session_id(
            peer.clone(),
            session_id,
            send,
            CancellationToken::new(),
        ));
        outbound.try_recv().unwrap();
        outbounds.push(outbound);
        // A late disconnect for the previous session must not retire the replacement.
        reactor.handle_peer_disconnected(&peer, session_id - 1, "stale disconnect");
        reactor.handle_status(
            peer.clone(),
            session_id,
            status_for(&snapshot, block::Hash([2; 32])),
        );
        assert_eq!(reactor.state.locators.len(), 1);
        assert_eq!(
            reactor.locator_capacity.available_permits(),
            MAX_STAGED_TARGETS_V1 - 1
        );
    }
    reactor.handle_peer_disconnected(&peer, 32, "test final disconnect");
    let completion = reactor.pending_port_operations.next().await.unwrap();
    reactor.handle_port_completion(completion);
    assert_eq!(reactor.state.locators.len(), 0);
    assert_eq!(
        reactor.locator_capacity.available_permits(),
        MAX_STAGED_TARGETS_V1
    );
    assert_eq!(reactor.peer_work_queue.len(), 0);
}

#[tokio::test]
async fn unchanged_blocked_offers_do_not_repeat_cached_offer_work() {
    for peers in [16_u16, 64, 256, 512] {
        for no_headroom in [false, true] {
            let (mut reactor, mut actions, snapshot) = offers_reactor();
            let (owner, owner_outbound) = connect(&mut reactor, 0);
            seed_applying_request(&mut reactor, &snapshot, owner.clone(), 0);
            let owner_status = applying_target_status(&reactor, &owner);
            if no_headroom {
                reactor
                    .peer_work_queue
                    .set_capacity_for_test(&owner, 4000, 0);
            }
            let mut outbounds = vec![owner_outbound];
            let mut offers = Vec::new();
            for index in 1..peers {
                let mut id = vec![0; 32];
                id[..2].copy_from_slice(&index.to_le_bytes());
                let peer = ZakuraPeerId::new(id).unwrap();
                let (send, mut outbound) = framed_channel(8);
                let direction = if index < 256 {
                    ServicePeerDirection::Inbound
                } else {
                    ServicePeerDirection::Outbound
                };
                reactor.handle_peer_connected(PeerSession::from_parts_with_direction(
                    peer.clone(),
                    direction,
                    send,
                    CancellationToken::new(),
                ));
                outbound.try_recv().unwrap();
                outbounds.push(outbound);
                let status = if no_headroom {
                    let mut target = [0; 32];
                    target[..2].copy_from_slice(&index.to_le_bytes());
                    status_for(&snapshot, block::Hash(target))
                } else {
                    owner_status.clone()
                };
                reactor.handle_status(peer.clone(), 0, status.clone());
                offers.push((peer, status));
            }
            reactor.schedule_cached_statuses();
            // Clearing only the cache reproduces the prior unconditional pass and
            // provides a deterministic control using the same scheduling code.
            for unconditional in [false, true] {
                let visits = cached_offer_visits(&mut reactor, |reactor| {
                    for iteration in 0..100 {
                        // The end-of-event pass also runs on events with no scheduling effect.
                        if unconditional {
                            reactor.state.last_scheduling_opportunity = None;
                            reactor.state.cached_pass_budget =
                                CachedPassBudget::new(Instant::now());
                        }
                        reactor.schedule_cached_statuses();
                        let (peer, status) = &offers[iteration % offers.len()];
                        reactor.handle_status(peer.clone(), 0, status.clone());
                        if unconditional {
                            reactor.state.last_scheduling_opportunity = None;
                            reactor.state.cached_pass_budget =
                                CachedPassBudget::new(Instant::now());
                        }
                        reactor.schedule_cached_statuses();
                        reactor.handle_status(owner.clone(), 0, owner_status.clone());
                        if unconditional {
                            reactor.state.last_scheduling_opportunity = None;
                            reactor.state.cached_pass_budget =
                                CachedPassBudget::new(Instant::now());
                        }
                        reactor.schedule_cached_statuses();
                    }
                })
                .await;
                assert_eq!(
                    visits,
                    if unconditional {
                        u64::from(peers) * 300
                    } else {
                        0
                    },
                    "peers={peers}, no_headroom={no_headroom}, unconditional={unconditional}"
                );
                assert!(actions.try_recv().is_err());
            }
        }
    }
}

#[tokio::test]
async fn final_header_lease_drop_wakes_blocked_offers_without_queue_mutation() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let (owner, _owner_outbound) = connect(&mut reactor, 1);
    seed_applying_request(&mut reactor, &snapshot, owner.clone(), 0);
    reactor
        .peer_work_queue
        .set_capacity_for_test(&owner, 4000, 0);
    let leases = reactor.peer_work_queue.retain_header_capacity(&owner);
    reactor.peer_work_queue.remove(&owner);
    let (alternate, _alternate_outbound) = connect(&mut reactor, 2);
    let status = status_for(&snapshot, block::Hash([2; 32]));
    reactor.handle_status(alternate.clone(), 0, status.clone());
    reactor.schedule_cached_statuses();
    let revision = reactor.peer_work_queue.scheduling_revision();
    let mut releases = reactor.peer_work_queue.capacity_releases();
    let final_leases = leases.clone();
    drop(leases);
    assert!(!releases.has_changed().unwrap());
    let visits =
        cached_offer_visits(&mut reactor, HeaderSyncReactor::schedule_cached_statuses).await;
    assert_eq!(visits, 0, "a non-final lease drop changes nothing");
    drop(final_leases);
    time::timeout(std::time::Duration::from_secs(1), releases.changed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reactor.peer_work_queue.scheduling_revision(), revision);
    reactor.schedule_cached_statuses();
    expect_locator_query(&mut actions, &alternate, status.selected_tip_hash);
}

async fn assert_status_metadata_churn_is_local(no_headroom: bool, awaiting_owner: bool) {
    let (mut reactor, _actions, snapshot) = offers_reactor();
    reactor.startup.port_dispatch = PortDispatch::Direct;
    let (owner, outbound) = connect(&mut reactor, 0);
    let owner_status = if awaiting_owner {
        let mut status = status_for(&snapshot, block::Hash([0x80; 32]));
        status.max_headers_per_response = 4000;
        reactor.handle_status(owner.clone(), 0, status.clone());
        status
    } else {
        seed_applying_request(&mut reactor, &snapshot, owner.clone(), 0);
        applying_target_status(&reactor, &owner)
    };
    if no_headroom {
        reactor
            .peer_work_queue
            .set_capacity_for_test(&owner, 4000, 0);
    }
    let mut outbounds = vec![outbound];
    let mut blocked = None;
    for byte in 1..=64 {
        let (peer, outbound) = connect(&mut reactor, byte);
        outbounds.push(outbound);
        let status = if no_headroom {
            status_for(&snapshot, block::Hash([byte; 32]))
        } else {
            owner_status.clone()
        };
        reactor.handle_status(peer.clone(), 0, status.clone());
        blocked = Some((peer, status));
    }
    reactor.schedule_cached_statuses();
    let (peer, mut status) = if awaiting_owner {
        (owner, owner_status)
    } else {
        blocked.unwrap()
    };
    let visits = cached_offer_visits(&mut reactor, |reactor| {
        for height in 1..=64 {
            status.oldest_retained_height = block::Height(height);
            reactor.handle_status(peer.clone(), 0, status.clone());
            reactor.schedule_cached_statuses();
        }
        // Neither nonzero slot-count changes nor limits above the effective virtual
        // claim change other peers' headroom. Priority is retained for later eviction,
        // but changing it does not itself release ownership or capacity.
        for value in 1..=64 {
            status.max_subscriptions = value + 1;
            status.max_message_bytes = 2_000_000 + u32::from(value);
            status.suffix_cumulative_work = zakura_chain::work::difficulty::U256::from(value % 2);
            if awaiting_owner {
                status.max_headers_per_response = 4000 - u32::from(value);
            }
            reactor.handle_status(peer.clone(), 0, status.clone());
            reactor.schedule_cached_statuses();
        }
    })
    .await;
    assert_eq!(visits, 0);
    assert_eq!(
        reactor.state.peers[&peer].last_status.as_ref(),
        Some(&status)
    );
    if awaiting_owner {
        assert_eq!(
            &reactor
                .peer_work_queue
                .awaiting_target(&peer)
                .unwrap()
                .status,
            &status
        );
    }
}

#[tokio::test]
async fn blocked_duplicate_status_metadata_churn_is_local() {
    assert_status_metadata_churn_is_local(false, false).await;
}

#[tokio::test]
async fn blocked_headroom_status_metadata_churn_is_local() {
    assert_status_metadata_churn_is_local(true, false).await;
}

#[tokio::test]
async fn awaiting_locator_status_metadata_churn_is_local() {
    assert_status_metadata_churn_is_local(false, true).await;
}

#[test]
fn pending_locator_claim_shrink_wakes_cached_offer_without_changing_target() {
    let (mut reactor, _actions, snapshot) = offers_reactor();
    reactor.startup.port_dispatch = PortDispatch::Direct;
    let (budget_owner, _budget_outbound) = connect(&mut reactor, 1);
    seed_applying_request(&mut reactor, &snapshot, budget_owner.clone(), 0);
    reactor
        .peer_work_queue
        .set_capacity_for_test(&budget_owner, 3998, 0);
    let (owner, _outbound) = connect(&mut reactor, 2);
    let mut status = status_for(&snapshot, block::Hash([2; 32]));
    status.max_headers_per_response = 2;
    reactor.handle_status(owner.clone(), 0, status.clone());
    let (alternate, _alternate_outbound) = connect(&mut reactor, 3);
    reactor.handle_status(
        alternate.clone(),
        0,
        status_for(&snapshot, block::Hash([3; 32])),
    );
    reactor.schedule_cached_statuses();
    assert!(!reactor.peer_work_queue.has_work(&alternate));
    status.max_headers_per_response = 1;
    reactor.handle_status(owner, 0, status);
    reactor.schedule_cached_statuses();
    assert!(reactor
        .peer_work_queue
        .awaiting_target(&alternate)
        .is_some());
    assert_eq!(reactor.state.locators.len(), 2);
}

#[test]
fn awaiting_owner_retarget_wakes_old_target_alternate() {
    let (mut reactor, _actions, snapshot) = offers_reactor();
    reactor.startup.port_dispatch = PortDispatch::Direct;
    let (owner, _outbound) = connect(&mut reactor, 1);
    let (alternate, _alternate_outbound) = connect(&mut reactor, 2);
    let status = status_for(&snapshot, block::Hash([1; 32]));
    reactor.handle_status(owner.clone(), 0, status.clone());
    reactor.handle_status(alternate.clone(), 0, status);
    reactor.schedule_cached_statuses();
    assert!(!reactor.peer_work_queue.has_work(&alternate));
    reactor.handle_status(owner, 0, status_for(&snapshot, block::Hash([3; 32])));
    reactor.schedule_cached_statuses();
    assert!(reactor
        .peer_work_queue
        .awaiting_target(&alternate)
        .is_some());
    assert_eq!(reactor.state.locators.len(), 2);
}

#[test]
fn changed_offer_is_considered_immediately_without_global_invalidation() {
    for field in 0..3 {
        let (mut reactor, _actions, snapshot) = offers_reactor();
        reactor.startup.port_dispatch = PortDispatch::Direct;
        let (peer, _outbound) = connect(&mut reactor, 1);
        let eligible = status_for(&snapshot, block::Hash([1; 32]));
        let mut ineligible = eligible.clone();
        match field {
            0 => ineligible.max_headers_per_response = 0,
            1 => ineligible.max_message_bytes = 0,
            _ => ineligible.selected_tip_height = snapshot.frontiers.finalized.height,
        }
        reactor.handle_status(peer.clone(), 0, ineligible);
        reactor.schedule_cached_statuses();
        assert!(!reactor.peer_work_queue.has_work(&peer));
        // Admission of this peer does not depend on running the cached-offer pass.
        reactor.handle_status(peer.clone(), 0, eligible);
        assert!(reactor.peer_work_queue.awaiting_target(&peer).is_some());
    }
}

/// A peer that keeps changing its own unstarted target changes the scheduling
/// key on every `Status`. Past the burst, it buys one full cached-offer pass
/// per refill, however fast it sends. A real opportunity that arrives while
/// the budget is empty still schedules at the refill, with no new status.
#[tokio::test(start_paused = true)]
async fn a_retargeting_flood_buys_bounded_cached_offer_passes() {
    const IDLE: u8 = 64;
    let mut startup = startup(CancellationToken::new());
    let anchor = zakura_header_chain::Frontier::new(startup.anchor.0, startup.anchor.1);
    let snapshot = committed_snapshot(anchor);
    let (_snapshots_tx, snapshots_rx) = watch::channel(Some(snapshot.clone()));
    startup.committed_snapshots = Some(snapshots_rx);
    startup.header_chain_port = v9::FakePort::new(0);
    startup.use_direct_port();
    let (_, _actions, mut reactor) =
        build_header_sync_reactor(startup).expect("the reactor builds");
    // The owner's locator read never answers, so the idle peers stay blocked
    // behind its target.
    let shared = block::Hash([0x42; 32]);
    let (owner, _owner_outbound) = connect(&mut reactor, 0);
    reactor.handle_status(owner.clone(), 0, status_for(&snapshot, shared));
    let idle: Vec<_> = (1..=IDLE).map(|byte| connect(&mut reactor, byte)).collect();
    for (peer, _) in &idle {
        reactor.handle_status(peer.clone(), 0, status_for(&snapshot, shared));
        reactor.schedule_cached_statuses();
    }
    let (attacker, _attacker_outbound) = connect(&mut reactor, 0xfe);
    let peers = reactor.sessions.len();
    // Connecting and the first statuses spent part of the burst.
    time::advance(CACHED_PASS_REFILL * CACHED_PASS_BURST).await;
    let flips = [block::Hash([0x51; 32]), block::Hash([0x52; 32])];
    let flood_visits = cached_offer_visits(&mut reactor, |reactor| {
        for index in 0..1000 {
            reactor.handle_status(attacker.clone(), 0, status_for(&snapshot, flips[index % 2]));
            reactor.schedule_cached_statuses();
        }
    })
    .await;
    assert_eq!(
        flood_visits,
        u64::from(CACHED_PASS_BURST) * u64::try_from(peers).expect("the peer count fits u64"),
        "1000 retargets buy one burst of passes"
    );
    assert!(reactor.state.cached_pass_deferred);

    // The owner leaves while the budget is empty. Flushing the trace may have
    // let paused time advance, so empty the budget again at this instant.
    reactor.state.cached_pass_budget = CachedPassBudget {
        passes: 0,
        refilled_at: Instant::now(),
    };
    reactor.handle_peer_disconnected(&owner, 0, "test owner leaves");
    reactor.schedule_cached_statuses();
    let has_work = |reactor: &HeaderSyncReactor| {
        idle.iter()
            .any(|(peer, _)| reactor.peer_work_queue.has_work(peer))
    };
    assert!(!has_work(&reactor), "the pass waits for the refill");
    let deadline = reactor.next_maintenance_deadline();
    assert!(deadline <= Instant::now() + CACHED_PASS_REFILL);
    time::advance(CACHED_PASS_REFILL).await;
    reactor.schedule_cached_statuses();
    assert!(
        has_work(&reactor),
        "the refilled pass stages the released target"
    );
}

/// A pass the budget deferred, followed by a return for another reason, drops
/// its refill deadline. Otherwise the deadline would sit in the past and the
/// reactor loop would wake at once on every iteration.
#[tokio::test(start_paused = true)]
async fn a_deferred_pass_drops_its_refill_deadline_when_discovery_pauses() {
    let (mut reactor, _actions, snapshot) = offers_reactor();
    reactor.state.cached_pass_budget = CachedPassBudget {
        passes: 0,
        refilled_at: Instant::now(),
    };
    let (peer, _outbound) = connect(&mut reactor, 1);
    reactor.handle_status(peer, 0, status_for(&snapshot, block::Hash([1; 32])));
    reactor.state.scheduling_revision = reactor.state.scheduling_revision.wrapping_add(1);
    reactor.schedule_cached_statuses();
    assert!(reactor.state.cached_pass_deferred);

    // A resource stall pauses discovery before the refill.
    reactor.state.ordinary_resource_stall = Some(snapshot.state_version);
    time::advance(CACHED_PASS_REFILL * 2).await;
    reactor.schedule_cached_statuses();
    assert!(!reactor.state.cached_pass_deferred);
    assert!(reactor.next_maintenance_deadline() > Instant::now());
}

/// The running reactor still reads the committed snapshot that ends a
/// resource stall after a deferred pass. A stale refill deadline would keep
/// the biased loop on its maintenance arm and never read the snapshot.
#[tokio::test(start_paused = true)]
async fn a_deferred_pass_does_not_starve_the_snapshot_that_ends_a_stall() {
    let mut startup = startup(CancellationToken::new());
    let anchor = zakura_header_chain::Frontier::new(startup.anchor.0, startup.anchor.1);
    let snapshot = committed_snapshot(anchor);
    let (snapshots_tx, snapshots_rx) = watch::channel(Some(snapshot.clone()));
    startup.committed_snapshots = Some(snapshots_rx);
    let shutdown = startup.shutdown.clone();
    let (handle, _actions, mut reactor) =
        build_header_sync_reactor(startup).expect("the reactor builds");
    let (peer, _outbound) = connect(&mut reactor, 1);
    reactor.handle_status(peer, 0, status_for(&snapshot, block::Hash([1; 32])));
    reactor.state.cached_pass_budget = CachedPassBudget {
        passes: 0,
        refilled_at: Instant::now(),
    };
    reactor.state.scheduling_revision = reactor.state.scheduling_revision.wrapping_add(1);
    reactor.schedule_cached_statuses();
    assert!(reactor.state.cached_pass_deferred);
    reactor.state.ordinary_resource_stall = Some(snapshot.state_version);
    time::advance(CACHED_PASS_REFILL * 2).await;

    let task = tokio::spawn(reactor.run());
    tokio::task::yield_now().await;
    let mut applied = snapshot;
    applied.state_version = applied.state_version.checked_next().unwrap();
    applied.frontiers.header_best = zakura_header_chain::Frontier::new(
        block::Height(applied.frontiers.header_best.height.0 + 1),
        block::Hash([0x77; 32]),
    );
    snapshots_tx.send_replace(Some(applied.clone()));
    // A spinning reactor never lets paused time advance, so bound the wait by
    // scheduler turns instead of a timer.
    let mut read = false;
    for _ in 0..1_000 {
        tokio::task::yield_now().await;
        if handle.tip.borrow().1 == applied.frontiers.header_best.hash {
            read = true;
            break;
        }
    }
    assert!(read, "the reactor reads the new snapshot");
    shutdown.cancel();
    task.await
        .expect("the reactor stops through normal shutdown");
}

/// A pass that runs longer than a refill interval doesn't pay for the next
/// one. The next retargeting `Status` waits a full interval after the pass
/// ends, however slow the pass was.
#[tokio::test(start_paused = true)]
async fn a_slow_pass_earns_no_refill_while_it_runs() {
    let start = Instant::now();
    let mut budget = CachedPassBudget {
        passes: 1,
        refilled_at: start,
    };
    assert!(budget.try_take(start));
    // The pass takes five refill intervals.
    let end = start + CACHED_PASS_REFILL * 5;
    budget.finish_pass(end);
    assert!(!budget.try_take(end), "the scan time refilled nothing");
    assert_eq!(budget.next_refill(), end + CACHED_PASS_REFILL);
    assert!(budget.try_take(end + CACHED_PASS_REFILL));
}

/// The run loop reports each event it takes, from which queue, where in the
/// turn, and how many are left. Three queued `Status` events go: the first
/// at the turn's start with two left, so the queue is ready for the turn's
/// `select!`, which takes the second with one left, and the next turn's
/// start takes the last.
#[tokio::test]
async fn the_run_loop_reports_each_event_it_takes() {
    let shutdown = CancellationToken::new();
    let mut startup = startup(shutdown.clone());
    let snapshot = committed_snapshot(zakura_header_chain::Frontier::new(
        startup.anchor.0,
        startup.anchor.1,
    ));
    let (_snapshots, snapshots_rx) = watch::channel(Some(snapshot.clone()));
    startup.committed_snapshots = Some(snapshots_rx);
    let (handle, _actions, mut reactor) =
        build_header_sync_reactor(startup).expect("the reactor builds");
    let recorder = Arc::new(Recorded::default());
    reactor.startup.observer.0 = Some(recorder.clone());
    let (peer, _outbound) = connect(&mut reactor, 1);
    for byte in 1..=3 {
        handle
            .try_send(Event::Status {
                peer: peer.clone(),
                session_id: 0,
                status: status_for(&snapshot, block::Hash([byte; 32])),
            })
            .expect("the events queue has room");
    }
    let task = tokio::spawn(reactor.run());
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    shutdown.cancel();
    task.await
        .expect("the reactor stops through normal shutdown");
    let taken = |point, queued| observe::ReactorEvent::EventTaken {
        queue: observe::EventQueue::Wire,
        point,
        queued,
    };
    assert_eq!(
        recorder.taken(),
        [
            taken(observe::TakePoint::TurnStart, 2),
            taken(observe::TakePoint::Select, 1),
            taken(observe::TakePoint::TurnStart, 0),
        ]
    );
}

/// Runs a reactor whose committed watch starts at a snapshot, and publishes
/// the next state version on it before the run loop starts if `early`, or
/// once the loop waits in its `select!` otherwise. Returns the
/// `WatchObserved` events it reported and the new version.
async fn watch_reads(
    early: bool,
) -> (
    Vec<observe::ReactorEvent>,
    zakura_header_chain::StateVersion,
) {
    let shutdown = CancellationToken::new();
    let mut startup = startup(shutdown.clone());
    let snapshot = committed_snapshot(zakura_header_chain::Frontier::new(
        startup.anchor.0,
        startup.anchor.1,
    ));
    let (snapshots, snapshots_rx) = watch::channel(Some(snapshot.clone()));
    startup.committed_snapshots = Some(snapshots_rx);
    let (_handle, _actions, mut reactor) =
        build_header_sync_reactor(startup).expect("the reactor builds");
    let recorder = Arc::new(Recorded::default());
    reactor.startup.observer.0 = Some(recorder.clone());
    let mut next = snapshot;
    next.state_version = next.state_version.checked_next().unwrap();
    if early {
        snapshots.send_replace(Some(next.clone()));
    }
    let task = tokio::spawn(reactor.run());
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    if !early {
        snapshots.send_replace(Some(next.clone()));
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
    }
    shutdown.cancel();
    task.await
        .expect("the reactor stops through normal shutdown");
    let reads = recorder
        .0
        .lock()
        .expect("no test panics holding it")
        .iter()
        .filter(|event| matches!(event, observe::ReactorEvent::WatchObserved { .. }))
        .cloned()
        .collect();
    (reads, next.state_version)
}

/// A snapshot published before the run loop starts is read by the first
/// turn's watch check, which reports it once.
#[tokio::test]
async fn the_turn_start_watch_check_reports_its_read() {
    let (reads, version) = watch_reads(true).await;
    assert_eq!(
        reads,
        [observe::ReactorEvent::WatchObserved {
            state_version: version
        }]
    );
}

/// A snapshot published while the run loop waits in its `select!` is read
/// by the committed watch's arm, which reports it once.
#[tokio::test]
async fn the_select_watch_arm_reports_its_read() {
    let (reads, version) = watch_reads(false).await;
    assert_eq!(
        reads,
        [observe::ReactorEvent::WatchObserved {
            state_version: version
        }]
    );
}

/// One step of a flooded run, in the order the run loop took it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FloodStep {
    /// The loop took a wire event. `budget_spent` says the task's Tokio
    /// cooperative budget was used up once it had.
    Taken { budget_spent: bool },
    /// The test changed the watch.
    Published,
    /// The loop started handling a watch read.
    Read,
}

/// The watch a flooded run changes.
#[derive(Clone, Copy, Debug)]
enum FloodedWatch {
    CommittedSnapshots,
    VctRootRepairs,
}

/// Keeps the wire queue full from inside the run loop, and changes a watch
/// at the first wire take of about half the turns, until `left` runs out.
/// Running inside the loop's own task lets it see that task's cooperative
/// budget.
///
/// Which turns change the watch decides where in a turn the budget runs out.
/// A turn spends one unit on its `select!` take, and without the fix one
/// more when its probe reads a change. A fixed pattern can keep the budget
/// running out at the same point: changing the watch every turn spends two
/// units a turn, so Tokio's even budget always runs out on the read itself.
/// A hashed bit per turn (Fibonacci hashing) makes it run out at every
/// point, with or without the fix.
struct FloodPublisher {
    steps: std::sync::Mutex<Vec<FloodStep>>,
    turns: std::sync::atomic::AtomicU64,
    left: std::sync::atomic::AtomicUsize,
    refill: Box<dyn Fn() + Send + Sync>,
    publish: Box<dyn Fn() + Send + Sync>,
}

impl std::fmt::Debug for FloodPublisher {
    /// Names the publisher, since its closures have no `Debug`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FloodPublisher")
    }
}

impl observe::HeaderSyncObserver for FloodPublisher {
    /// Records wire takes and watch reads. While publications are left, it
    /// replaces each taken event, and changes the watch at a turn's first
    /// take when the turn's hashed bit is clear.
    fn observe(&self, event: observe::ReactorEvent) {
        use std::sync::atomic::Ordering;
        let mut steps = self.steps.lock().expect("no test panics holding it");
        match event {
            observe::ReactorEvent::EventTaken {
                queue: observe::EventQueue::Wire,
                point,
                ..
            } => {
                steps.push(FloodStep::Taken {
                    budget_spent: !zakura_rt::task::coop::has_budget_remaining(),
                });
                if self.left.load(Ordering::Relaxed) == 0 {
                    return;
                }
                (self.refill)();
                if point != observe::TakePoint::TurnStart {
                    return;
                }
                let turn = self.turns.fetch_add(1, Ordering::Relaxed);
                if (turn.wrapping_mul(2_654_435_761) >> 16) & 1 == 0 {
                    self.left.fetch_sub(1, Ordering::Relaxed);
                    (self.publish)();
                    steps.push(FloodStep::Published);
                }
            }
            observe::ReactorEvent::CauseSet {
                cause: observe::ReactorCause::Watch,
            } => steps.push(FloodStep::Read),
            _ => {}
        }
    }
}

/// Runs a reactor on the test's Tokio runtime with its wire queue kept full
/// until [`FloodPublisher`] has changed `watched` `publications` times and
/// the loop has read the last change, and returns the steps in order.
async fn flooded_watch_steps(watched: FloodedWatch, publications: usize) -> Vec<FloodStep> {
    let shutdown = CancellationToken::new();
    let mut startup = startup(shutdown.clone());
    let snapshot = committed_snapshot(zakura_header_chain::Frontier::new(
        startup.anchor.0,
        startup.anchor.1,
    ));
    let (snapshots, snapshots_rx) = watch::channel(Some(snapshot.clone()));
    let (repairs, repairs_rx) = watch::channel(Default::default());
    startup.committed_snapshots = Some(snapshots_rx);
    startup.vct_root_repairs = Some(repairs_rx);
    let (handle, _actions, mut reactor) =
        build_header_sync_reactor(startup).expect("the reactor builds");
    let (peer, _outbound) = connect(&mut reactor, 1);
    let status = status_for(&snapshot, block::Hash([1; 32]));
    let message = move || Event::Status {
        peer: peer.clone(),
        session_id: 0,
        status: status.clone(),
    };
    while handle.try_send(message()).is_ok() {}
    let refill = Box::new(move || {
        let _ = handle.try_send(message());
    });
    let publish: Box<dyn Fn() + Send + Sync> = match watched {
        FloodedWatch::CommittedSnapshots => Box::new(move || {
            snapshots.send_modify(|snapshot| {
                let snapshot = snapshot.as_mut().expect("the test publishes a snapshot");
                snapshot.state_version = snapshot.state_version.checked_next().unwrap();
            });
        }),
        FloodedWatch::VctRootRepairs => {
            Box::new(move || repairs.send_modify(|status| status.generation += 1))
        }
    };
    let publisher = Arc::new(FloodPublisher {
        steps: Default::default(),
        turns: Default::default(),
        left: publications.into(),
        refill,
        publish,
    });
    reactor.startup.observer.0 = Some(publisher.clone());
    let task = tokio::spawn(reactor.run());
    for _ in 0..100_000 {
        if publisher.left.load(std::sync::atomic::Ordering::Relaxed) == 0
            && every_change_read(&publisher.steps.lock().expect("no test panics holding it"))
        {
            break;
        }
        tokio::task::yield_now().await;
    }
    shutdown.cancel();
    task.await
        .expect("the reactor stops through normal shutdown");
    let steps = publisher
        .steps
        .lock()
        .expect("no test panics holding it")
        .clone();
    assert_eq!(
        steps
            .iter()
            .filter(|step| **step == FloodStep::Published)
            .count(),
        publications,
        "every publication ran before shutdown"
    );
    assert!(every_change_read(&steps), "the last change was read");
    assert!(
        spent_with_a_change_unread(&steps),
        "the flood used up the loop's cooperative budget with a change unread"
    );
    steps
}

/// Whether a watch read follows the last watch change.
fn every_change_read(steps: &[FloodStep]) -> bool {
    steps
        .iter()
        .rev()
        .find(|step| matches!(step, FloodStep::Published | FloodStep::Read))
        .is_none_or(|step| *step == FloodStep::Read)
}

/// Whether the budget ran out on a wire take that came after some watch
/// change and before its read, which is when a budgeted probe would miss it.
fn spent_with_a_change_unread(steps: &[FloodStep]) -> bool {
    let mut unread = false;
    steps.iter().any(|step| {
        match step {
            FloodStep::Published => unread = true,
            FloodStep::Read => unread = false,
            FloodStep::Taken { budget_spent } => return unread && *budget_spent,
        }
        false
    })
}

/// The most wire events the loop took after any watch change and before its
/// next watch read.
fn most_taken_before_a_read(steps: &[FloodStep]) -> usize {
    steps
        .iter()
        .enumerate()
        .filter(|(_, step)| **step == FloodStep::Published)
        .map(|(at, _)| {
            steps[at + 1..]
                .iter()
                .take_while(|step| **step != FloodStep::Read)
                .filter(|step| matches!(step, FloodStep::Taken { .. }))
                .count()
        })
        .max()
        .unwrap_or(0)
}

/// A flooded wire queue spends the run loop's Tokio cooperative budget, and
/// a spent budget makes a watch's `changed` report pending. The loop must
/// still read a committed snapshot within two wire events of its change,
/// as each turn's start checks the watch, takes one event, and its
/// `select!` takes one more. The simulator polls with no Tokio budget, so
/// only these native tests guard the turn start's budget-free probes.
#[tokio::test]
async fn a_spent_budget_hides_no_snapshot() {
    let steps = flooded_watch_steps(FloodedWatch::CommittedSnapshots, 1_000).await;
    let most = most_taken_before_a_read(&steps);
    assert!(most <= 2, "a change waited through {most} wire events");
}

/// The same bound for the VCT root repair watch, which the turn start also
/// checks.
#[tokio::test]
async fn a_spent_budget_hides_no_repair_status() {
    let steps = flooded_watch_steps(FloodedWatch::VctRootRepairs, 1_000).await;
    let most = most_taken_before_a_read(&steps);
    assert!(most <= 2, "a change waited through {most} wire events");
}

/// A continuously ready Status queue cannot hide the snapshot that releases a resource stall.
#[tokio::test]
async fn saturated_status_queue_observes_snapshot_and_resumes_discovery() {
    let shutdown = CancellationToken::new();
    let mut startup = startup(shutdown.clone());
    let snapshot = committed_snapshot(zakura_header_chain::Frontier::new(
        startup.anchor.0,
        startup.anchor.1,
    ));
    let (snapshots, snapshots_rx) = watch::channel(Some(snapshot.clone()));
    let (repairs, repairs_rx) = watch::channel(Default::default());
    startup.committed_snapshots = Some(snapshots_rx);
    startup.vct_root_repairs = Some(repairs_rx);
    let (handle, mut actions, mut reactor) = build_header_sync_reactor(startup).unwrap();
    let (owner, _owner_output) = connect(&mut reactor, 0x71);
    let (alternate, _alternate_output) = connect(&mut reactor, 0x72);
    let (source, owner_scope, branch) =
        seed_applying_request(&mut reactor, &snapshot, owner.clone(), 0);
    let status = applying_target_status(&reactor, &owner);
    reactor.handle_event(Event::HeaderTargetAdmissionReady {
        peer: owner.clone(),
        source,
        owner: owner_scope,
        result: HeaderTargetAdmissionResult::ResourceStalled(
            zakura_header_chain::CommittedStallReceipt {
                state_version: snapshot.state_version,
                alarm_changed: true,
                attempted_branch: Some(branch),
            },
        ),
    });
    reactor.handle_status(alternate.clone(), 0, status.clone());
    assert_quiescent(&mut reactor, &mut actions);
    assert!(reactor.pending_port_operations.is_empty());
    let message = || Event::Status {
        peer: alternate.clone(),
        session_id: 0,
        status: status.clone(),
    };
    while handle.try_send(message()).is_ok() {}
    let flood_handle = handle.clone();
    let flood_stop = shutdown.clone();
    let flood = tokio::spawn(async move {
        while !flood_stop.is_cancelled() {
            while flood_handle
                .try_send(Event::Status {
                    peer: alternate.clone(),
                    session_id: 0,
                    status: status.clone(),
                })
                .is_ok()
            {}
            tokio::task::yield_now().await;
        }
    });
    let lifecycle_handle = handle.clone();
    let churn_stop = shutdown.clone();
    let churn = tokio::spawn(async move {
        let (send, _outbound) = framed_channel(8);
        let mut generation = 1;
        while !churn_stop.is_cancelled() {
            for _ in 0..184 {
                let session = PeerSession::from_parts_with_session_id(
                    ZakuraPeerId::new(vec![0x73; 32]).unwrap(),
                    generation,
                    send.clone(),
                    CancellationToken::new(),
                );
                if lifecycle_handle
                    .send_lifecycle(Event::PeerConnected(session.clone()))
                    .is_err()
                {
                    break;
                }
                lifecycle_handle
                    .send_lifecycle(Event::PeerDisconnected {
                        peer: session.peer_id().clone(),
                        session_id: generation,
                        reason: "churn",
                    })
                    .unwrap();
                generation += 1;
            }
            tokio::task::yield_now().await;
        }
    });
    let running = tokio::spawn(reactor.run());
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    let mut newer = snapshot;
    newer.state_version = newer.state_version.checked_next().unwrap();
    snapshots.send(Some(newer.clone())).unwrap();
    let resumed = tokio::time::timeout(std::time::Duration::from_secs(2), actions.recv()).await;
    assert!(
        matches!(
            resumed,
            Ok(Some(HeaderPortOperation::QueryHeaderLocator { .. }))
        ),
        "{resumed:?}"
    );
    newer.frontiers.header_best.height = block::Height(1);
    newer.state_version = newer.state_version.checked_next().unwrap();
    snapshots.send(Some(newer)).unwrap();
    repairs
        .send(zakura_header_chain::VctRootRepairStatus {
            state: zakura_header_chain::VctRootRepairState::Unavailable {
                height: block::Height(1),
            },
            generation: 7,
        })
        .unwrap();
    let repair = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if let Some(action @ HeaderPortOperation::QueryVctRepairContext { .. }) =
                actions.recv().await
            {
                break action;
            }
        }
    })
    .await;
    assert!(repair.is_ok(), "a Status flood must not hide repair work");
    shutdown.cancel();
    running.await.unwrap();
    flood.await.unwrap();
    churn.await.unwrap();
}

/// Queued peer work uses the final snapshot's generation even after its sender closes.
#[tokio::test(start_paused = true)]
async fn queued_status_uses_final_closed_snapshot_generation() {
    let shutdown = CancellationToken::new();
    let mut startup = startup(shutdown.clone());
    let mut snapshot = committed_snapshot(zakura_header_chain::Frontier::new(
        startup.anchor.0,
        startup.anchor.1,
    ));
    let (snapshots, snapshots_rx) = watch::channel(Some(snapshot.clone()));
    startup.committed_snapshots = Some(snapshots_rx);
    let (handle, mut actions, mut reactor) = build_header_sync_reactor(startup).unwrap();
    let (peer, _outbound) = connect(&mut reactor, 0x71);
    let target = block::Hash([0x78; 32]);
    while handle
        .try_send(Event::Status {
            peer: peer.clone(),
            session_id: 0,
            status: status_for(&snapshot, target),
        })
        .is_ok()
    {}
    snapshot.state_version = snapshot.state_version.checked_next().unwrap();
    snapshot.header_generation = snapshot.header_generation.checked_next().unwrap();
    snapshots.send(Some(snapshot.clone())).unwrap();
    drop(snapshots);
    let mut running = Box::pin(reactor.run());
    assert!(futures::poll!(running.as_mut()).is_pending());
    let scope = expect_locator_query(&mut actions, &peer, target);
    assert_eq!(scope.header_generation, snapshot.header_generation);
    shutdown.cancel();
    running.await;
}

/// Closed watches deliver their final unseen values before a busy peer queue is drained.
#[tokio::test(start_paused = true)]
async fn saturated_status_queue_observes_final_closed_watch_values() {
    for (close_snapshots, close_repairs) in [(true, false), (false, true), (true, true)] {
        let shutdown = CancellationToken::new();
        let mut startup = startup(shutdown.clone());
        let mut snapshot = committed_snapshot(zakura_header_chain::Frontier::new(
            startup.anchor.0,
            startup.anchor.1,
        ));
        let (snapshots, snapshots_rx) = watch::channel(Some(snapshot.clone()));
        let (repairs, repairs_rx) = watch::channel(Default::default());
        startup.committed_snapshots = Some(snapshots_rx);
        startup.vct_root_repairs = Some(repairs_rx);
        let (handle, mut actions, reactor) = build_header_sync_reactor(startup).unwrap();
        // Stale-session events keep the queue ready without triggering other state reads.
        while handle
            .try_send(Event::Status {
                peer: peer(),
                session_id: 0,
                status: status_for(&snapshot, snapshot.frontiers.header_best.hash),
            })
            .is_ok()
        {}
        snapshot.state_version = snapshot.state_version.checked_next().unwrap();
        snapshot.frontiers.header_best =
            zakura_header_chain::Frontier::new(block::Height(1), block::Hash([0x77; 32]));
        snapshots.send(Some(snapshot.clone())).unwrap();
        repairs
            .send(zakura_header_chain::VctRootRepairStatus {
                state: zakura_header_chain::VctRootRepairState::Unavailable {
                    height: block::Height(1),
                },
                generation: 7,
            })
            .unwrap();
        let _snapshots = (!close_snapshots).then_some(snapshots);
        let _repairs = (!close_repairs).then_some(repairs);
        let mut running = Box::pin(reactor.run());
        assert!(futures::poll!(running.as_mut()).is_pending());
        assert_eq!(
            handle.tip.borrow().1,
            snapshot.frontiers.header_best.hash,
            "the final snapshot is observed with closed watches {close_snapshots}/{close_repairs}"
        );
        assert!(
            matches!(
                actions.try_recv(),
                Ok(HeaderPortOperation::QueryVctRepairContext { height, .. })
                    if height == block::Height(1)
            ),
            "the final repair is observed with closed watches {close_snapshots}/{close_repairs}"
        );
        shutdown.cancel();
        running.await;
    }
}

/// The flood benchmark also covers the repair state that previously rebuilt the peer set.
#[tokio::test(start_paused = true)]
async fn status_flood_during_context_backoff_keeps_supplier_history() {
    let (mut reactor, mut actions, mut snapshot) = offers_reactor();
    reactor.startup.committed_snapshots = None;
    snapshot.frontiers.header_best.height = block::Height(1);
    snapshot.state_version = snapshot.state_version.checked_next().unwrap();
    reactor.observe_latest_committed_snapshot(snapshot.clone());
    let mut outputs = Vec::new();
    for index in 1..=92 {
        outputs.push(connect(&mut reactor, index));
    }
    reactor.observe_vct_root_repair(zakura_header_chain::VctRootRepairStatus {
        state: zakura_header_chain::VctRootRepairState::Unavailable {
            height: block::Height(1),
        },
        generation: 7,
    });
    let HeaderPortOperation::QueryVctRepairContext { owner, .. } = actions.try_recv().unwrap()
    else {
        panic!("context read")
    };
    reactor.handle_vct_repair_context_ready(owner, VctRepairContextResult::Unavailable);
    let before = reactor.state.vct_repair.current().unwrap().state.clone();
    for _ in 0..602 {
        for (peer, _) in &outputs {
            reactor.handle_status(
                peer.clone(),
                0,
                status_for(&snapshot, snapshot.frontiers.header_best.hash),
            );
        }
    }
    assert_eq!(reactor.state.vct_repair.current().unwrap().state, before);
    assert!(actions.try_recv().is_err());
}

/// Measure the per-Status repair cost separately from Tokio's frozen retry deadlines.
#[tokio::test(start_paused = true)]
#[allow(clippy::print_stderr)]
async fn active_repair_status_flood_cost() {
    for peers in [16_u16, 92, 512] {
        let (mut reactor, mut actions, mut snapshot) = offers_reactor();
        reactor.startup.config.peer_limits.max_inbound_peers = Some(512);
        reactor.startup.config.peer_limits.max_outbound_peers = Some(512);
        reactor.startup.committed_snapshots = None;
        snapshot.frontiers.header_best =
            zakura_header_chain::Frontier::new(block::Height(1), block::Hash([0x40; 32]));
        reactor.observe_latest_committed_snapshot(snapshot.clone());
        let outputs: Vec<_> = (0..peers)
            .map(|index| {
                let mut id = vec![0xa5; 32];
                id[..2].copy_from_slice(&index.to_le_bytes());
                let peer = ZakuraPeerId::new(id).unwrap();
                let (send, outbound) = framed_channel(8);
                reactor.handle_peer_connected(PeerSession::from_parts(
                    peer.clone(),
                    send,
                    CancellationToken::new(),
                ));
                (peer, outbound)
            })
            .collect();
        ready_repair(&mut reactor, &mut actions, &snapshot);
        let RepairPolicyState::Ready { context } =
            reactor.state.vct_repair.current().unwrap().state.clone()
        else {
            panic!("ready repair")
        };
        let deadline = Instant::now() + std::time::Duration::from_secs(60);
        let phases = [
            RepairPolicyState::QueryingContext {
                deadline,
                retry_at: deadline,
            },
            RepairPolicyState::ContextBackoff { retry_at: deadline },
            RepairPolicyState::StateBlocked {
                context: context.clone(),
                state_version: snapshot.state_version,
            },
            RepairPolicyState::Assigned {
                context: context.clone(),
                advertised: status_for(&snapshot, snapshot.frontiers.header_best.hash),
            },
            RepairPolicyState::Completed,
        ];
        for (phase, state) in phases.into_iter().enumerate() {
            reactor.state.vct_repair.current_mut().unwrap().state = state.clone();
            let start = std::time::Instant::now();
            for _ in 0..602 {
                for (peer, _) in &outputs {
                    reactor.handle_status(
                        peer.clone(),
                        0,
                        status_for(&snapshot, snapshot.frontiers.header_best.hash),
                    );
                }
            }
            eprintln!(
                "active_repair_status_flood peers={peers} phase={phase} ns_per_status={}",
                start.elapsed().as_nanos() / (u128::from(peers) * 602)
            );
            assert_eq!(reactor.state.vct_repair.current().unwrap().state, state);
            assert!(actions.try_recv().is_err());
        }
    }
}

/// Exercise the production QUIC handler, service pipe, and reactor at the default connection cap.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "92 loopback peers; explicit rollout load validation"]
#[allow(clippy::print_stderr)]
async fn production_ingress_status_flood_observes_snapshots() -> Result<(), crate::BoxError> {
    use crate::zakura::{
        testkit::{HostilePeer, ZakuraTestNode},
        ZakuraLocalLimits, ZAKURA_CAP_HEADER_SYNC,
    };
    let _guard = zakura_test::init();
    let network = Network::Mainnet;
    let anchor = (block::Height(0), network.genesis_hash());
    let mut snapshot = committed_snapshot(zakura_header_chain::Frontier::new(anchor.0, anchor.1));
    let (snapshots, snapshots_rx) = watch::channel(Some(snapshot.clone()));
    let limits = ZakuraLocalLimits::from_config(&crate::Config::default());
    let node = ZakuraTestNode::builder(86100)
        .limits(limits.clone())
        // Loopback represents independently addressed peers in this load measurement.
        .max_connections_per_ip(limits.max_connections)
        .supported_capabilities(ZAKURA_CAP_HEADER_SYNC)
        .header_sync_driver(
            network.clone(),
            anchor,
            FullStateFrontiers {
                finalized_height: anchor.0,
                verified_block_tip: anchor.0,
                verified_block_hash: anchor.1,
            },
            Some(anchor),
        )
        .header_snapshots(snapshots_rx)
        .spawn()
        .await?;
    let mut actions = node.take_header_sync_actions().await.unwrap();
    let mut outbound = Vec::new();
    // Fill the reserved outbound connections with honest, idle nodes.
    for index in 0..28_u64 {
        let other = ZakuraTestNode::builder(86200 + index)
            .supported_capabilities(ZAKURA_CAP_HEADER_SYNC)
            .header_sync_driver(
                network.clone(),
                anchor,
                FullStateFrontiers {
                    finalized_height: anchor.0,
                    verified_block_tip: anchor.0,
                    verified_block_hash: anchor.1,
                },
                Some(anchor),
            )
            .spawn()
            .await?;
        node.connect_native(&other, std::time::Duration::from_secs(10))
            .await?;
        outbound.push(other);
    }
    let mut peers = Vec::new();
    let handshake_refill = crate::zakura::transport::node_handshake_cadence().refill_interval;
    for index in 0..64_u64 {
        // Wait for an inbound handshake token before dialing the next loopback peer.
        tokio::time::sleep(handshake_refill).await;
        peers.push(Arc::new(
            HostilePeer::connect_native_with_capabilities(
                &node,
                86300 + index,
                ZAKURA_CAP_HEADER_SYNC,
            )
            .await?,
        ));
    }
    let mut status = v9::test_support::status::<COMMON_HEADER_BYTES>(
        zakura_header_chain::Frontier::new(anchor.0, anchor.1),
    );
    status.work_anchor_height = anchor.0;
    status.work_anchor_hash = anchor.1;
    status.suffix_cumulative_work = zakura_chain::work::difficulty::U256::zero();
    let status = v9::CommonMessage::Status(status);
    for peer in &peers {
        peer.send_header_sync_message(&status).await?;
    }
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while {
            let peers = node.header_sync().unwrap().peer_snapshot();
            peers.inbound_peers + peers.outbound_peers < 92
        } {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    while actions.try_recv().is_ok() {}
    let stop = CancellationToken::new();
    let sent = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut floods = Vec::new();
    for peer in &peers[..63] {
        let peer = peer.clone();
        let status = status.clone();
        let stop = stop.clone();
        let sent = sent.clone();
        floods.push(tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = stop.cancelled() => break,
                    result = peer.send_header_sync_message(&status) => { if result.is_err() { break; } sent.fetch_add(1, std::sync::atomic::Ordering::Relaxed); }
                }
            }
        }));
    }
    let began = std::time::Instant::now();
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    let mut tips = node.header_sync().unwrap().subscribe_tip();
    snapshot.state_version = snapshot.state_version.checked_next().unwrap();
    snapshot.frontiers.header_best =
        zakura_header_chain::Frontier::new(block::Height(1), block::Hash([0x66; 32]));
    let updated = std::time::Instant::now();
    snapshots.send(Some(snapshot.clone())).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while tips.borrow_and_update().1 != snapshot.frontiers.header_best.hash {
            tips.changed().await.unwrap();
        }
    })
    .await?;
    let delay = updated.elapsed();
    let honest = peers.last().unwrap();
    let mut offered = v9::test_support::status::<COMMON_HEADER_BYTES>(
        zakura_header_chain::Frontier::new(block::Height(2), block::Hash([0x67; 32])),
    );
    offered.work_anchor_height = anchor.0;
    offered.work_anchor_hash = anchor.1;
    honest
        .send_header_sync_message(&v9::CommonMessage::Status(offered))
        .await?;
    let honest_id = honest.id()?;
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if let Some(HeaderPortOperation::QueryHeaderLocator { peer, .. }) = actions.recv().await
            {
                if peer == honest_id {
                    break;
                }
            }
        }
    })
    .await?;
    eprintln!(
        "production_ingress peers=92 statuses={} snapshot_delay={delay:?} elapsed={:?}",
        sent.load(std::sync::atomic::Ordering::Relaxed),
        began.elapsed()
    );
    stop.cancel();
    for task in floods {
        task.await?;
    }
    drop(peers);
    node.shutdown().await;
    for other in outbound {
        other.shutdown().await;
    }
    Ok(())
}

/// Counts the wire events the run loop takes, and notes the count when the
/// ready peer's `Status` turns out handled: its locator query is on the
/// action queue by the next take.
#[derive(Debug)]
struct ReadyServed {
    ready: ZakuraPeerId,
    actions: std::sync::Mutex<mpsc::Receiver<HeaderPortOperation>>,
    /// Wire events taken so far, and the take that showed the ready peer's
    /// query, if any.
    taken: std::sync::Mutex<(usize, Option<usize>)>,
}

impl observe::HeaderSyncObserver for ReadyServed {
    fn observe(&self, event: observe::ReactorEvent) {
        if !matches!(
            event,
            observe::ReactorEvent::EventTaken {
                queue: observe::EventQueue::Wire,
                ..
            }
        ) {
            return;
        }
        let mut taken = self.taken.lock().expect("no test panics holding it");
        let mut actions = self.actions.lock().expect("no test panics holding it");
        while let Ok(action) = actions.try_recv() {
            if matches!(
                &action,
                HeaderPortOperation::QueryHeaderLocator { peer, .. } if *peer == self.ready
            ) && taken.1.is_none()
            {
                // The take that handled the ready peer's event was the last one.
                taken.1 = Some(taken.0);
            }
        }
        taken.0 += 1;
    }
}

/// hsync-29 `ready-peer-served`: each peer routine awaits one send at a time
/// on the reactor's event queue, which grants queue slots to waiting senders
/// in FIFO order. So a ready peer's routine gets its slot within the queue's
/// capacity plus one take per other peer and per worker completion. It
/// pushes its event only when the scheduler next polls it, and until then
/// other routines can fill the slots the reactor frees: a scheduler term R.
/// On this single-threaded runtime R stays within one capacity, so at most
/// two capacities plus one event per other peer go first. Seven peers flood
/// the queue, and the ready peer sends one `Status` once they wait on it.
/// Nothing in this reactor sends worker completions on the queue, so the
/// worker term is zero.
#[tokio::test]
async fn a_ready_peer_waits_behind_at_most_two_queues_and_one_event_per_peer() {
    const FLOODERS: u8 = 7;
    let shutdown = CancellationToken::new();
    let mut startup = startup(shutdown.clone());
    let snapshot = committed_snapshot(zakura_header_chain::Frontier::new(
        startup.anchor.0,
        startup.anchor.1,
    ));
    let (_snapshots, snapshots_rx) = watch::channel(Some(snapshot.clone()));
    startup.committed_snapshots = Some(snapshots_rx);
    let (handle, actions, mut reactor) =
        build_header_sync_reactor(startup).expect("the reactor builds");
    let capacity = handle.events.max_capacity();
    let (ready, _outbound) = connect(&mut reactor, 1);
    let recorder = Arc::new(ReadyServed {
        ready: ready.clone(),
        actions: std::sync::Mutex::new(actions),
        taken: std::sync::Mutex::new((0, None)),
    });
    reactor.startup.observer.0 = Some(recorder.clone());

    let flooders: Vec<_> = (0..FLOODERS)
        .map(|index| {
            let handle = handle.clone();
            let byte = 0x80 + index;
            let peer = ZakuraPeerId::new(vec![byte; 32]).expect("the test peer ID is valid");
            let status = status_for(&snapshot, block::Hash([byte; 32]));
            tokio::spawn(async move {
                loop {
                    let event = Event::Status {
                        peer: peer.clone(),
                        session_id: 0,
                        status: status.clone(),
                    };
                    if handle.send(event).await.is_err() {
                        break;
                    }
                }
            })
        })
        .collect();
    // The flooders fill the queue, and then each waits on it.
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(handle.events.capacity(), 0, "the flooders fill the queue");
    let ready_send = tokio::spawn({
        let handle = handle.clone();
        let status = status_for(&snapshot, block::Hash([0x42; 32]));
        async move {
            handle
                .send(Event::Status {
                    peer: ready,
                    session_id: 0,
                    status,
                })
                .await
        }
    });
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }

    let task = tokio::spawn(reactor.run());
    let mut served = None;
    for _ in 0..100_000 {
        served = recorder.taken.lock().expect("no test panics holding it").1;
        if served.is_some() {
            break;
        }
        tokio::task::yield_now().await;
    }
    shutdown.cancel();
    task.await
        .expect("the reactor stops through normal shutdown");
    for flooder in flooders {
        flooder.abort();
    }
    ready_send
        .await
        .expect("the ready peer's send task ends")
        .expect("the reactor took the ready peer's event");

    let served = served.expect("the reactor handled the ready peer's status");
    let before = served - 1;
    let bound = 2 * capacity + usize::from(FLOODERS);
    assert!(
        before <= bound,
        "{before} events went before the ready peer's, above 2 × {capacity} + {FLOODERS}"
    );
    // The flood keeps the queue full, so the bound is nearly tight.
    assert!(before >= capacity, "only {before} events went first");
}

/// D3: offers of one target take turns in the order their peers last took
/// one, not by peer key. A peer that arrives under a fresh low key after the
/// honest one waits behind it, even when it sends its status just after the
/// target frees, while the cached pass waits for its refill.
#[tokio::test(start_paused = true)]
async fn a_later_peer_with_a_lower_key_waits_behind_an_earlier_offer() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let target = block::Hash([0x42; 32]);
    let (owner, _owner_outbound) = connect(&mut reactor, 0x30);
    let (honest, _honest_outbound) = connect(&mut reactor, 0xF0);
    reactor.handle_status(owner.clone(), 0, status_for(&snapshot, target));
    reactor.schedule_cached_statuses();
    expect_locator_query(&mut actions, &owner, target);
    reactor.handle_status(honest.clone(), 0, status_for(&snapshot, target));
    reactor.schedule_cached_statuses();
    assert!(actions.try_recv().is_err(), "the owner holds the target");

    // A fresh key that sorts below the honest one arrives later. With the
    // pass budget spent, the owner leaves, and the late status arrives
    // before the deferred pass runs.
    let (late, _late_outbound) = connect(&mut reactor, 0x10);
    reactor.state.cached_pass_budget.passes = 0;
    reactor.state.cached_pass_budget.refilled_at = Instant::now();
    reactor.handle_peer_disconnected(&owner, 0, "the owner stalled");
    reactor.schedule_cached_statuses();
    assert!(
        reactor.state.cached_pass_deferred,
        "the pass waits for its refill"
    );
    reactor.handle_status(late.clone(), 0, status_for(&snapshot, target));
    reactor.schedule_cached_statuses();
    assert!(
        actions.try_recv().is_err(),
        "the late offer doesn't overtake the honest one"
    );

    time::advance(CACHED_PASS_REFILL).await;
    reactor.schedule_cached_statuses();
    expect_locator_query(&mut actions, &honest, target);
}

/// F-830: an offer held back for header room keeps its turn for the room.
/// When the room frees while the cached pass waits for its refill, a later
/// peer's fresh status for another target waits for that pass instead of
/// taking the room first.
///
/// This fails if a headroom wait leaves no record for the deferred pass's
/// guard.
#[tokio::test(start_paused = true)]
async fn a_later_offer_waits_behind_an_earlier_offer_held_for_header_room() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let (owner, _owner_outbound) = connect(&mut reactor, 0x71);
    seed_applying_request(&mut reactor, &snapshot, owner.clone(), 0);
    reactor
        .peer_work_queue
        .set_capacity_for_test(&owner, 4000, 0);
    let (honest, _honest_outbound) = connect(&mut reactor, 0xF0);
    let honest_target = block::Hash([0x42; 32]);
    reactor.handle_status(honest.clone(), 0, status_for(&snapshot, honest_target));
    reactor.schedule_cached_statuses();
    assert!(actions.try_recv().is_err(), "no room, so no locator read");

    // The owner leaves with the pass budget spent, which frees the room,
    // and a later peer's status arrives before the deferred pass runs.
    let (late, _late_outbound) = connect(&mut reactor, 0x10);
    reactor.state.cached_pass_budget.passes = 0;
    reactor.state.cached_pass_budget.refilled_at = Instant::now();
    reactor.handle_peer_disconnected(&owner, 0, "the owner stalled");
    reactor.schedule_cached_statuses();
    assert!(
        reactor.state.cached_pass_deferred,
        "the pass waits for its refill"
    );
    reactor.handle_status(
        late.clone(),
        0,
        status_for(&snapshot, block::Hash([0x43; 32])),
    );
    reactor.schedule_cached_statuses();
    assert!(
        actions.try_recv().is_err(),
        "the late offer doesn't take the room ahead of the honest one"
    );

    time::advance(CACHED_PASS_REFILL).await;
    reactor.schedule_cached_statuses();
    expect_locator_query(&mut actions, &honest, honest_target);
}

/// F-832: unstarted work takes a peer's new target in place, so it can stage
/// that target ahead of an earlier offer as an idle peer's offer can. While
/// the cached pass waits for its refill, a later peer whose unstarted work
/// would take a freed target waits for that pass, and its new status
/// supersedes the unstarted work.
///
/// This fails if the deferred pass's guard skips peers with unstarted work.
#[tokio::test(start_paused = true)]
async fn later_unstarted_work_does_not_take_a_freed_target_ahead_of_an_earlier_offer() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let target = block::Hash([0x42; 32]);
    let (owner, _owner_outbound) = connect(&mut reactor, 0x30);
    let (honest, _honest_outbound) = connect(&mut reactor, 0xF0);
    reactor.handle_status(owner.clone(), 0, status_for(&snapshot, target));
    reactor.schedule_cached_statuses();
    expect_locator_query(&mut actions, &owner, target);
    reactor.handle_status(honest.clone(), 0, status_for(&snapshot, target));
    reactor.schedule_cached_statuses();
    assert!(actions.try_recv().is_err(), "the owner holds the target");

    // A later peer stages another target, and its locator read stays open.
    let (late, _late_outbound) = connect(&mut reactor, 0x10);
    let alternate = block::Hash([0x43; 32]);
    reactor.handle_status(late.clone(), 0, status_for(&snapshot, alternate));
    expect_locator_query(&mut actions, &late, alternate);

    // The owner leaves with the pass budget spent, and the later peer moves
    // to the freed target before the deferred pass runs.
    reactor.state.cached_pass_budget.passes = 0;
    reactor.state.cached_pass_budget.refilled_at = Instant::now();
    reactor.handle_peer_disconnected(&owner, 0, "the owner stalled");
    reactor.schedule_cached_statuses();
    assert!(
        reactor.state.cached_pass_deferred,
        "the pass waits for its refill"
    );
    reactor.handle_status(late.clone(), 0, status_for(&snapshot, target));
    reactor.schedule_cached_statuses();
    assert!(
        actions.try_recv().is_err(),
        "the later peer's unstarted work doesn't take the target ahead of the honest offer"
    );
    assert!(
        reactor.peer_work_queue.awaiting_target(&late).is_none(),
        "the new status supersedes the unstarted work"
    );

    time::advance(CACHED_PASS_REFILL).await;
    reactor.schedule_cached_statuses();
    expect_locator_query(&mut actions, &honest, target);
}

/// A release and a later peer's status can land in one reactor turn, before
/// the turn's cached pass runs. The pass isn't waiting for its refill, but it
/// is owed, so the later status still waits behind the earlier offer.
///
/// This fails if the guard covers only a pass that waits for its refill.
#[tokio::test(start_paused = true)]
async fn a_later_offer_waits_behind_an_earlier_offer_when_the_target_frees_in_the_same_turn() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let target = block::Hash([0x42; 32]);
    let (owner, _owner_outbound) = connect(&mut reactor, 0x30);
    let (honest, _honest_outbound) = connect(&mut reactor, 0xF0);
    reactor.handle_status(owner.clone(), 0, status_for(&snapshot, target));
    reactor.schedule_cached_statuses();
    expect_locator_query(&mut actions, &owner, target);
    reactor.handle_status(honest.clone(), 0, status_for(&snapshot, target));
    reactor.schedule_cached_statuses();
    assert!(actions.try_recv().is_err(), "the owner holds the target");

    // In one turn, the owner leaves and a later peer's status arrives. The
    // turn's pass runs after both.
    let (late, _late_outbound) = connect(&mut reactor, 0x10);
    reactor.handle_peer_disconnected(&owner, 0, "the owner stalled");
    assert!(
        !reactor.state.cached_pass_deferred,
        "the pass doesn't wait for its refill"
    );
    reactor.handle_status(late.clone(), 0, status_for(&snapshot, target));
    assert!(
        actions.try_recv().is_err(),
        "the late offer doesn't take the target before the turn's pass"
    );
    reactor.schedule_cached_statuses();
    expect_locator_query(&mut actions, &honest, target);
    assert!(actions.try_recv().is_err(), "the late offer waits");
}

/// The same-turn order for header room: room that frees earlier in the
/// turn goes to the earlier offer the turn's pass serves first.
///
/// This fails if a release earlier in the turn leaves the guard off.
#[tokio::test(start_paused = true)]
async fn a_later_offer_waits_behind_an_earlier_offer_when_header_room_frees_in_the_same_turn() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let (owner, _owner_outbound) = connect(&mut reactor, 0x71);
    seed_applying_request(&mut reactor, &snapshot, owner.clone(), 0);
    reactor
        .peer_work_queue
        .set_capacity_for_test(&owner, 4000, 0);
    let (honest, _honest_outbound) = connect(&mut reactor, 0xF0);
    let honest_target = block::Hash([0x42; 32]);
    reactor.handle_status(honest.clone(), 0, status_for(&snapshot, honest_target));
    reactor.schedule_cached_statuses();
    assert!(actions.try_recv().is_err(), "no room, so no locator read");

    let (late, _late_outbound) = connect(&mut reactor, 0x10);
    reactor.handle_peer_disconnected(&owner, 0, "the owner stalled");
    reactor.handle_status(
        late.clone(),
        0,
        status_for(&snapshot, block::Hash([0x43; 32])),
    );
    assert!(
        actions.try_recv().is_err(),
        "the late offer doesn't take the room before the turn's pass"
    );
    reactor.schedule_cached_statuses();
    expect_locator_query(&mut actions, &honest, honest_target);
}

/// The same-turn order for unstarted work: a later peer whose unstarted
/// work would move to a target freed earlier in the turn waits for the
/// turn's pass.
///
/// This fails if a release earlier in the turn leaves the guard off for
/// unstarted work.
#[tokio::test(start_paused = true)]
async fn later_unstarted_work_does_not_take_a_target_freed_in_the_same_turn() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let target = block::Hash([0x42; 32]);
    let (owner, _owner_outbound) = connect(&mut reactor, 0x30);
    let (honest, _honest_outbound) = connect(&mut reactor, 0xF0);
    reactor.handle_status(owner.clone(), 0, status_for(&snapshot, target));
    reactor.schedule_cached_statuses();
    expect_locator_query(&mut actions, &owner, target);
    reactor.handle_status(honest.clone(), 0, status_for(&snapshot, target));
    reactor.schedule_cached_statuses();
    assert!(actions.try_recv().is_err(), "the owner holds the target");

    let (late, _late_outbound) = connect(&mut reactor, 0x10);
    let alternate = block::Hash([0x43; 32]);
    reactor.handle_status(late.clone(), 0, status_for(&snapshot, alternate));
    expect_locator_query(&mut actions, &late, alternate);
    reactor.schedule_cached_statuses();

    reactor.handle_peer_disconnected(&owner, 0, "the owner stalled");
    reactor.handle_status(late.clone(), 0, status_for(&snapshot, target));
    assert!(
        actions.try_recv().is_err(),
        "the later peer's unstarted work doesn't take the target before the turn's pass"
    );
    assert!(
        reactor.peer_work_queue.awaiting_target(&late).is_none(),
        "the new status supersedes the unstarted work"
    );
    reactor.schedule_cached_statuses();
    expect_locator_query(&mut actions, &honest, target);
}

/// F-839: an owner's unstarted work can move to a new target in place, and
/// another peer's offer of each new target leaves a wait. With no cached pass
/// clearing them, the waits stay bounded by the admitted peers, not by the
/// targets ever named.
///
/// This fails if waits are kept per target.
#[tokio::test(start_paused = true)]
async fn retargeted_unstarted_work_keeps_target_waits_bounded_by_peers() {
    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let (owner, _owner_outbound) = connect(&mut reactor, 0x30);
    let (waiter, _waiter_outbound) = connect(&mut reactor, 0xF0);
    let first = block::Hash([0x42; 32]);
    reactor.handle_status(owner.clone(), 0, status_for(&snapshot, first));
    expect_locator_query(&mut actions, &owner, first);
    for byte in 0x42..0x42 + 100_u8 {
        let target = block::Hash([byte; 32]);
        reactor.handle_status(owner.clone(), 0, status_for(&snapshot, target));
        assert_eq!(
            reactor
                .peer_work_queue
                .awaiting_target(&owner)
                .map(|work| work.status.selected_tip_hash),
            Some(target),
            "the owner's unstarted work moves to the new target"
        );
        reactor.handle_status(waiter.clone(), 0, status_for(&snapshot, target));
    }
    reactor.state.assert_invariants();
    assert!(
        reactor.state.target_waits() <= reactor.sessions.len(),
        "{} target waits for {} peers",
        reactor.state.target_waits(),
        reactor.sessions.len()
    );
}

/// F-831: the cached pass serves offers that claim less work than the node's
/// own after the rest, so a wait record keeps the waiting offer's priority
/// with its turn. While the pass waits for its refill, an earlier peer's
/// fresh offer that claims less work waits behind a later offer that
/// doesn't.
///
/// This fails if a wait record compares turns alone.
#[tokio::test(start_paused = true)]
async fn an_earlier_lower_work_offer_waits_behind_a_later_offer_the_pass_serves_first() {
    let mut startup = startup(CancellationToken::new());
    let mut snapshot = committed_snapshot(zakura_header_chain::Frontier::new(
        startup.anchor.0,
        startup.anchor.1,
    ));
    // The node's own work sits between the two claims.
    snapshot.header_best_score = zakura_header_chain::ChainScore::new(
        zakura_header_chain::SuffixWork::new(zakura_chain::work::difficulty::U256::from(5_u8)),
        snapshot.frontiers.header_best.hash,
    );
    let (_snapshots, snapshots_rx) = watch::channel(Some(snapshot.clone()));
    startup.committed_snapshots = Some(snapshots_rx);
    let (_, mut actions, mut reactor) =
        build_header_sync_reactor(startup).expect("the reactor builds");
    let target = block::Hash([0x42; 32]);
    let normal = Status {
        suffix_cumulative_work: zakura_chain::work::difficulty::U256::from(10_u8),
        ..status_for(&snapshot, target)
    };
    let (owner, _owner_outbound) = connect(&mut reactor, 0x30);
    let (lower, _lower_outbound) = connect(&mut reactor, 0x20);
    let (honest, _honest_outbound) = connect(&mut reactor, 0xF0);
    reactor.handle_status(owner.clone(), 0, normal.clone());
    reactor.schedule_cached_statuses();
    expect_locator_query(&mut actions, &owner, target);
    reactor.handle_status(honest.clone(), 0, normal);
    reactor.schedule_cached_statuses();
    assert!(actions.try_recv().is_err(), "the owner holds the target");

    // The owner leaves with the pass budget spent, and the earlier peer's
    // lower claim arrives before the deferred pass runs.
    reactor.state.cached_pass_budget.passes = 0;
    reactor.state.cached_pass_budget.refilled_at = Instant::now();
    reactor.handle_peer_disconnected(&owner, 0, "the owner stalled");
    reactor.schedule_cached_statuses();
    assert!(
        reactor.state.cached_pass_deferred,
        "the pass waits for its refill"
    );
    reactor.handle_status(lower.clone(), 0, status_for(&snapshot, target));
    reactor.schedule_cached_statuses();
    assert!(
        actions.try_recv().is_err(),
        "the lower claim doesn't stage ahead of the offer the pass serves first"
    );

    time::advance(CACHED_PASS_REFILL).await;
    reactor.schedule_cached_statuses();
    expect_locator_query(&mut actions, &honest, target);
}

/// Header sync fetches no header in BPv1's window from a BPv1 peer while it
/// waits for that peer's `HeaderMeta`. A peer without BPv1 is served at
/// once, and the held offer is staged when its reservation expires.
#[tokio::test(start_paused = true)]
async fn a_bpv1_peers_status_waits_for_its_header_meta() {
    use zakura_node_services::body_claims::{Bpv1Window, SharedBodyClaims};

    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let claims = SharedBodyClaims::new();
    let grace = std::time::Duration::from_millis(300);
    claims.set_bpv1_window(Some(Bpv1Window {
        low_exclusive: 0,
        high_inclusive: 16,
        grace,
    }));
    reactor.startup.body_claims = Some(claims.clone());
    let (bpv1_peer, _bpv1_outbound) = connect(&mut reactor, 0x31);
    let (plain_peer, _plain_outbound) = connect(&mut reactor, 0x32);
    claims.set_bpv1_peer([0x31; 32], true);
    let held = block::Hash([0x41; 32]);
    let served = block::Hash([0x42; 32]);

    reactor.handle_status(bpv1_peer.clone(), 0, status_for(&snapshot, held));
    reactor.schedule_cached_statuses();
    assert!(
        actions.try_recv().is_err(),
        "the BPv1 peer's header waits for its HeaderMeta"
    );
    assert!(
        claims.is_claimed(held, Instant::now()),
        "the wait reserves the body too"
    );
    let deadline = reactor
        .bpv1_hold_until()
        .expect("a held offer wakes at the reservation's expiry");

    reactor.handle_status(plain_peer.clone(), 0, status_for(&snapshot, served));
    expect_locator_query(&mut actions, &plain_peer, served);

    time::advance(deadline - Instant::now()).await;
    reactor.end_bpv1_hold();
    reactor.schedule_cached_statuses();
    expect_locator_query(&mut actions, &bpv1_peer, held);
    assert_eq!(
        reactor.bpv1_hold_until(),
        None,
        "a hash is reserved once, so nothing is held after the grace"
    );
}

/// A peer without BPv1, or a target outside BPv1's window, is never held.
#[test]
fn header_sync_holds_only_a_bpv1_peer_inside_the_window() {
    use zakura_node_services::body_claims::{Bpv1Window, SharedBodyClaims};

    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let claims = SharedBodyClaims::new();
    claims.set_bpv1_window(Some(Bpv1Window {
        low_exclusive: 5,
        high_inclusive: 16,
        grace: std::time::Duration::from_secs(1),
    }));
    reactor.startup.body_claims = Some(claims.clone());
    let (bpv1_peer, _bpv1_outbound) = connect(&mut reactor, 0x33);
    claims.set_bpv1_peer([0x33; 32], true);
    let below = block::Hash([0x43; 32]);

    // `status_for` advertises height 2, below the window.
    reactor.handle_status(bpv1_peer.clone(), 0, status_for(&snapshot, below));
    expect_locator_query(&mut actions, &bpv1_peer, below);
    assert!(!claims.is_claimed(below, Instant::now()));
}

/// A held status supersedes the peer's unstarted target, as every other
/// offer outcome does, so header sync never answers the stale target.
#[test]
fn a_held_status_drops_the_peers_unstarted_target() {
    use zakura_node_services::body_claims::{Bpv1Window, SharedBodyClaims};

    let (mut reactor, mut actions, snapshot) = offers_reactor();
    let claims = SharedBodyClaims::new();
    let window = |low_exclusive| {
        Some(Bpv1Window {
            low_exclusive,
            high_inclusive: 16,
            grace: std::time::Duration::from_secs(1),
        })
    };
    reactor.startup.body_claims = Some(claims.clone());
    let (peer, _outbound) = connect(&mut reactor, 0x34);
    claims.set_bpv1_peer([0x34; 32], true);

    // `status_for` advertises height 2: below the first window, inside the
    // second.
    claims.set_bpv1_window(window(5));
    let first = block::Hash([0x44; 32]);
    reactor.handle_status(peer.clone(), 0, status_for(&snapshot, first));
    expect_locator_query(&mut actions, &peer, first);
    assert!(reactor.peer_work_queue.awaiting_target(&peer).is_some());

    claims.set_bpv1_window(window(0));
    let held = block::Hash([0x45; 32]);
    reactor.handle_status(peer.clone(), 0, status_for(&snapshot, held));
    assert!(claims.is_claimed(held, Instant::now()));
    assert!(
        reactor.peer_work_queue.awaiting_target(&peer).is_none(),
        "the held status superseded the unstarted target"
    );
}

/// The running reactor ends a BPv1 hold on its own: when BPv1 releases the
/// claim, and when the reservation expires.
#[tokio::test(start_paused = true)]
async fn the_running_reactor_wakes_a_bpv1_hold_on_release_and_on_expiry() {
    use zakura_node_services::body_claims::{BodyClaimRelease, Bpv1Window, SharedBodyClaims};

    let mut startup = startup(CancellationToken::new());
    let anchor = zakura_header_chain::Frontier::new(startup.anchor.0, startup.anchor.1);
    let snapshot = committed_snapshot(anchor);
    let (_snapshots_tx, snapshots_rx) = watch::channel(Some(snapshot.clone()));
    startup.committed_snapshots = Some(snapshots_rx);
    let claims = SharedBodyClaims::new();
    let grace = std::time::Duration::from_secs(10);
    claims.set_bpv1_window(Some(Bpv1Window {
        low_exclusive: 0,
        high_inclusive: 16,
        grace,
    }));
    startup.body_claims = Some(claims.clone());
    let (handle, mut actions, _task) =
        spawn_header_sync_reactor(startup).expect("the reactor starts");
    let mut sessions = Vec::new();
    let mut connect = |byte: u8| {
        let peer =
            ZakuraPeerId::new(vec![byte; 32]).expect("the test peer ID has the required length");
        claims.set_bpv1_peer([byte; 32], true);
        let (send, outbound) = framed_channel(8);
        sessions.push(outbound);
        (
            peer.clone(),
            PeerSession::from_parts(peer, send, CancellationToken::new()),
        )
    };
    let settle = || async {
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
    };

    // BPv1 releases the claim on the held target: header sync fetches it at once.
    let (released_peer, session) = connect(0x34);
    handle
        .send(Event::PeerConnected(session))
        .await
        .expect("the peer connects");
    let released = block::Hash([0x44; 32]);
    let start = Instant::now();
    handle
        .send(Event::Status {
            peer: released_peer.clone(),
            session_id: 0,
            status: status_for(&snapshot, released),
        })
        .await
        .expect("the status reaches the reactor");
    settle().await;
    assert!(
        actions.try_recv().is_err(),
        "the header waits for HeaderMeta"
    );
    assert!(claims.claim_at(released, start + grace, Instant::now()));
    claims.release(released, BodyClaimRelease::Fallback);
    match actions.recv().await {
        Some(HeaderPortOperation::QueryHeaderLocator {
            peer,
            target_tip_hash,
            ..
        }) => {
            assert_eq!((peer, target_tip_hash), (released_peer, released));
        }
        other => panic!("expected the released target's locator query, got {other:?}"),
    }
    assert!(
        Instant::now() < start + grace,
        "the release, not the grace, woke it"
    );

    // No HeaderMeta arrives: header sync fetches the header when the grace ends.
    let (expired_peer, session) = connect(0x35);
    handle
        .send(Event::PeerConnected(session))
        .await
        .expect("the peer connects");
    let expired = block::Hash([0x45; 32]);
    let start = Instant::now();
    handle
        .send(Event::Status {
            peer: expired_peer.clone(),
            session_id: 0,
            status: status_for(&snapshot, expired),
        })
        .await
        .expect("the status reaches the reactor");
    settle().await;
    assert!(
        actions.try_recv().is_err(),
        "the header waits for HeaderMeta"
    );
    match actions.recv().await {
        Some(HeaderPortOperation::QueryHeaderLocator {
            peer,
            target_tip_hash,
            ..
        }) => {
            assert_eq!((peer, target_tip_hash), (expired_peer, expired));
        }
        other => panic!("expected the expired target's locator query, got {other:?}"),
    }
    assert!(Instant::now() >= start + grace, "the grace ended the hold");
}

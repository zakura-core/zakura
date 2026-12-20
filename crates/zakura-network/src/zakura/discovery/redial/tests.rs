//! Machine tests for [`RedialState`]: named scenarios, the `discovery_redial`
//! machine target, and the real redial loop.
//!
//! [`replay_redial_bytes`] drives the production state and checks its
//! invariants after every attempt (see `replay.rs`). The scenarios pin each
//! rule with literal inputs and outputs.

use zakura_rt::sync::watch;

use super::replay::*;
use super::state::{RedialNext, RedialStart, RedialState};
use super::*;
use crate::zakura::{
    machine_test::machine_target_tests,
    trace::peer_label,
    transport::{no_moves, MovedNodeIds, RegisteredPeers},
    ZAKURA_ALPN_MISMATCH_BACKOFF,
};

const HEALTHY: Duration = ZAKURA_REDIAL_HEALTHY_CONNECTION;

// Worked scenario: local limits retry at the initial backoff and leave the
// remote-failure budget and the backoff growth untouched.
#[test]
fn repeated_local_limits_keep_the_remote_failure_budget() {
    let initial = Duration::from_secs(1);
    let mut state = RedialState::new(RedialPolicy::maintain_bounded(
        initial,
        Duration::from_secs(30),
        2,
    ));

    for _ in 0..10 {
        assert_eq!(state.start(false), RedialStart::Dial);
        assert_eq!(
            state.record(DialResult::LocalLimit),
            RedialNext::RetryAfter(initial)
        );
    }
    // The first counted failure still waits the initial backoff.
    assert_eq!(
        state.record(DialResult::Failed),
        RedialNext::RetryAfter(initial)
    );
    assert_eq!(
        state.record(DialResult::LocalLimit),
        RedialNext::RetryAfter(initial)
    );
    // The second counted failure exhausts the budget of two.
    assert_eq!(state.record(DialResult::Failed), RedialNext::Stop);
}

/// A completed TLS handshake costs one attempt even when the authenticated
/// peer cannot keep the slot.
#[tokio::test]
async fn authenticated_slot_refusals_count_toward_redial_backoff() {
    use crate::zakura::handler::AUTHENTICATED_SLOT_LIMIT;

    let initial = Duration::from_secs(1);
    let mut state = RedialState::new(RedialPolicy::maintain_bounded(initial, 8 * initial, 3));
    for (limit, expected) in [
        (AUTHENTICATED_SLOT_LIMIT, RedialNext::RetryAfter(initial)),
        (
            AUTHENTICATED_SLOT_LIMIT,
            RedialNext::RetryAfter(2 * initial),
        ),
        (AUTHENTICATED_SLOT_LIMIT, RedialNext::Stop),
    ] {
        let (registration, registered) = oneshot::channel();
        drop(registration);
        let result = score_dial(
            async { Err(ZakuraHandlerError::ResourceLimit(limit)) },
            registered,
        )
        .await;
        assert_eq!(state.record(result), expected);
    }
}

// A healthy connection keeps its outcome while its deregistration lags, and a
// lasting registration upgrades a failed dial.
#[test]
fn lagging_registration_only_upgrades_an_attempt() {
    let brief = Duration::from_millis(1);
    assert_eq!(
        DialResult::Healthy.with_lagging_registration(brief),
        DialResult::Healthy
    );
    assert_eq!(
        DialResult::Failed.with_lagging_registration(brief),
        DialResult::Failed
    );
    assert_eq!(
        DialResult::Failed.with_lagging_registration(HEALTHY),
        DialResult::Healthy
    );
}

/// A maintained loop waits out a lagging registration before it scores a
/// failure, but scores an ALPN mismatch at once: no registration can rescore
/// it (V12 F-519, F-563).
#[test]
fn an_alpn_mismatch_skips_the_lagging_registration_wait() {
    let policy = RedialPolicy::maintain(Duration::from_secs(1), Duration::from_secs(30));
    let state = RedialState::new(policy);
    assert!(state.waits_for_lagging_deregistration(DialResult::Failed));
    assert!(!state.waits_for_lagging_deregistration(DialResult::AlpnMismatch));
}

/// A bounded upgrade dial stops at its first ALPN mismatch, because its
/// endpoint holds the node-ID floor. A configured bootstrap peer waits the
/// floor out (V12 F-562, F-563).
#[test]
fn only_a_bounded_dial_stops_at_an_alpn_mismatch() {
    let (initial, max) = (Duration::from_secs(1), Duration::from_secs(30));
    let mut bounded = RedialState::new(RedialPolicy::maintain_bounded(initial, max, 6));
    assert_eq!(bounded.record(DialResult::AlpnMismatch), RedialNext::Stop);
    let mut maintained = RedialState::new(RedialPolicy::maintain(initial, max));
    assert_eq!(
        maintained.record(DialResult::AlpnMismatch),
        RedialNext::WaitOut(ZAKURA_ALPN_MISMATCH_BACKOFF)
    );
}

/// A dial's health counts from its `Registered` report. Setup time before the
/// report earns no healthy-connection credit (V12 F-513).
#[tokio::test(start_paused = true)]
async fn score_dial_times_health_from_the_registered_report() {
    let scored = |setup: Duration, served: Duration| {
        let (registration, registered) = oneshot::channel();
        score_dial(
            async move {
                tokio::time::sleep(setup).await;
                let _ = registration.send(DialRegistration::Registered);
                tokio::time::sleep(served).await;
                Ok(())
            },
            registered,
        )
    };
    let brief = Duration::from_secs(1);
    assert_eq!(
        scored(HEALTHY - brief, 2 * brief).await,
        DialResult::Failed,
        "a slow setup and a brief registration score as a failure",
    );
    assert_eq!(scored(brief, HEALTHY).await, DialResult::Healthy);

    let (registration, registered) = oneshot::channel::<DialRegistration>();
    let unregistered = async move {
        tokio::time::sleep(2 * HEALTHY).await;
        drop(registration);
        Ok(())
    };
    assert_eq!(
        score_dial(unregistered, registered).await,
        DialResult::Failed,
        "a dial that never registers earns no healthy credit",
    );
}

/// Maintained, initial backoff 1s, maximum 30s: a failure, a local limit, two
/// failures, the last upgraded by a 60s lagging registration, then an ALPN
/// mismatch.
const WITNESS: &[u8] = &[0, 0, 29, 3, 0, 0, 7, 0, 0, 3, 0, 0, 3, 1, 60, 5, 0, 0];

machine_target_tests! {
    replay: replay_redial_bytes,
    target: "discovery_redial",
    decoder: 2,
    witness: WITNESS => RedialReplaySummary {
        scored: 5,
        local_limits: 1,
        resets: 1,
        lagging_upgrades: 1,
        stops: 0,
    },
}

/// A bounded policy of three attempts scores a registration that lasted 70s
/// as healthy, and stops at its first ALPN mismatch.
#[test]
fn bounded_witness_scores_a_registration_and_stops() {
    let summary = replay_redial_bytes(&[5, 0, 29, 3, 0, 0, 2, 1, 70, 5, 0, 0]);
    assert_eq!(
        summary,
        RedialReplaySummary {
            scored: 3,
            local_limits: 0,
            resets: 1,
            lagging_upgrades: 0,
            stops: 1,
        }
    );
}

fn failure_sequence() -> impl Iterator<Item = RedialOp> {
    [
        DialResult::Failed,
        DialResult::LocalLimit,
        DialResult::Failed,
    ]
    .into_iter()
    .map(|result| RedialOp::Dial {
        result,
        lagging: None,
    })
}

fn policy(attempts: Option<usize>) -> Policy {
    Policy {
        attempts,
        initial: Duration::from_secs(1),
        max: Duration::from_secs(30),
    }
}

#[test]
#[should_panic(expected = "discovery/redial-policy")]
fn redial_witness_rejects_resetting_after_failure() {
    run(policy(None), failure_sequence(), |state, _| {
        state.registration_changed()
    });
}

#[test]
#[should_panic(expected = "discovery/redial-policy")]
fn redial_witness_rejects_charging_local_limits() {
    run(policy(Some(3)), failure_sequence(), |state, result| {
        if result == DialResult::LocalLimit {
            let _ = state.record(DialResult::Failed);
        }
    });
}

/// A maintained policy dials an unregistered peer, and scores a registered
/// one's registration instead of dialing it again.
#[test]
fn a_maintained_policy_scores_a_registered_peer() {
    let (initial, max) = (Duration::from_secs(1), Duration::from_secs(30));
    for policy in [
        RedialPolicy::maintain(initial, max),
        RedialPolicy::maintain_bounded(initial, max, 3),
    ] {
        let state = RedialState::new(policy);
        assert_eq!(state.start(false), RedialStart::Dial);
        assert_eq!(state.start(true), RedialStart::ScoreRegistration);
    }
}

/// A healthy attempt resets a bounded policy's failure budget and its backoff.
#[test]
fn a_healthy_attempt_restores_the_failure_budget() {
    let (initial, max) = (Duration::from_secs(1), Duration::from_secs(30));
    let mut state = RedialState::new(RedialPolicy::maintain_bounded(initial, max, 2));
    assert_eq!(
        state.record(DialResult::Failed),
        RedialNext::RetryAfter(initial)
    );
    assert_eq!(state.record(DialResult::Healthy), RedialNext::RedialNow);
    assert_eq!(
        state.record(DialResult::Failed),
        RedialNext::RetryAfter(initial)
    );
    assert_eq!(state.record(DialResult::Failed), RedialNext::Stop);
}

fn redial_test_peer_id() -> ZakuraPeerId {
    ZakuraPeerId::new(vec![9u8; 32]).expect("32-byte node id is valid")
}

/// Runs the supervisor without a trace, for tests of its dial policy.
async fn untraced_supervisor<F>(
    peer_id: ZakuraPeerId,
    registered: watch::Receiver<Vec<ZakuraPeerId>>,
    policy: RedialPolicy,
    dial: F,
) -> RedialEnd
where
    F: FnMut() -> Pin<Box<dyn Future<Output = DialResult> + Send>>,
{
    run_dial_supervisor(
        peer_id,
        RegisteredPeers::new(registered, no_moves()),
        ZakuraTrace::noop(),
        policy,
        CancellationToken::new(),
        dial,
    )
    .await
}

fn count_dial(
    calls: &std::sync::Arc<std::sync::atomic::AtomicUsize>,
    result: DialResult,
) -> impl FnMut() -> Pin<Box<dyn Future<Output = DialResult> + Send>> {
    let calls = calls.clone();
    move || {
        calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async move { result }) as Pin<Box<dyn Future<Output = DialResult> + Send>>
    }
}

fn dial_count(calls: &std::sync::Arc<std::sync::atomic::AtomicUsize>) -> usize {
    calls.load(std::sync::atomic::Ordering::SeqCst)
}

/// A dial stopped while its attempt runs ends as soon as that attempt does,
/// without the backoff a failed attempt would otherwise wait out.
#[tokio::test(start_paused = true)]
async fn dial_supervisor_stopped_during_an_attempt_ends_with_it() {
    let (_tx, registered) = tokio::sync::watch::channel(Vec::<ZakuraPeerId>::new());
    let stop = CancellationToken::new();
    let dial = {
        let stop = stop.clone();
        move || {
            let stop = stop.clone();
            Box::pin(async move {
                stop.cancel();
                DialResult::Failed
            }) as Pin<Box<dyn Future<Output = DialResult> + Send>>
        }
    };
    let started = tokio::time::Instant::now();
    let end = run_dial_supervisor(
        redial_test_peer_id(),
        RegisteredPeers::new(registered, no_moves()),
        ZakuraTrace::noop(),
        RedialPolicy::maintain(Duration::from_secs(1), Duration::from_secs(30)),
        stop,
        dial,
    )
    .await;

    assert_eq!(end, RedialEnd::Ended);
    assert_eq!(started.elapsed(), Duration::ZERO);
}

/// A `connect_once` dial that keeps failing gives up after `max_attempts`.
#[tokio::test]
async fn dial_supervisor_connect_once_gives_up_after_max_attempts() {
    let (_tx, registered) = tokio::sync::watch::channel(Vec::<ZakuraPeerId>::new());
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let policy = RedialPolicy::connect_once(Duration::from_millis(1), Duration::from_millis(1), 3);

    tokio::time::timeout(
        Duration::from_secs(5),
        untraced_supervisor(
            redial_test_peer_id(),
            registered,
            policy,
            count_dial(&calls, DialResult::Failed),
        ),
    )
    .await
    .expect("connect_once must stop after exhausting its attempts");

    assert_eq!(dial_count(&calls), 3);
}

/// A `connect_once` dial that connects healthily stops without re-dialing.
#[tokio::test]
async fn dial_supervisor_connect_once_stops_after_healthy_connection() {
    let (_tx, registered) = tokio::sync::watch::channel(Vec::<ZakuraPeerId>::new());
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let policy = RedialPolicy::connect_once(Duration::from_millis(1), Duration::from_millis(1), 3);

    tokio::time::timeout(
        Duration::from_secs(5),
        untraced_supervisor(
            redial_test_peer_id(),
            registered,
            policy,
            count_dial(&calls, DialResult::Healthy),
        ),
    )
    .await
    .expect("connect_once returns once it has connected");

    assert_eq!(dial_count(&calls), 1);
}

/// A peer already registered (e.g. it dialed us first) is not re-dialed if
/// it remains registered long enough to count as healthy.
#[tokio::test]
async fn dial_supervisor_connect_once_skips_stably_registered_peer() {
    let peer_id = redial_test_peer_id();
    let (_tx, registered) = tokio::sync::watch::channel(vec![peer_id.clone()]);
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let policy = RedialPolicy::connect_once_with_registered_settle(
        Duration::from_millis(1),
        Duration::from_millis(1),
        3,
        Duration::from_millis(5),
    );

    tokio::time::timeout(
        Duration::from_secs(5),
        untraced_supervisor(
            peer_id,
            registered,
            policy,
            count_dial(&calls, DialResult::Failed),
        ),
    )
    .await
    .expect("an already-connected connect-once peer returns immediately");

    assert_eq!(dial_count(&calls), 0);
}

/// A supervisor that maintains a peer by an earlier node ID leaves it alone
/// while the node is registered under the ID it moved to, and dials again
/// once that registration ends.
#[tokio::test]
async fn dial_supervisor_follows_a_peer_to_the_id_it_moved_to() {
    let earlier = redial_test_peer_id();
    let now = ZakuraPeerId::new(vec![10u8; 32]).expect("32-byte node id is valid");
    let node_id = |peer: &ZakuraPeerId| peer.node_id().expect("32 bytes are a node ID");
    let mut moves = MovedNodeIds::default();
    moves.learn(node_id(&earlier), node_id(&now));
    let (_moved_tx, moved) = watch::channel(moves);
    let (registered_tx, registered) = watch::channel(vec![now.clone()]);
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    // The policy of a configured bootstrap peer.
    let policy = RedialPolicy::maintain(Duration::from_millis(1), Duration::from_millis(1));

    let supervisor = tokio::spawn(run_dial_supervisor(
        earlier,
        RegisteredPeers::new(registered, moved),
        ZakuraTrace::noop(),
        policy,
        CancellationToken::new(),
        count_dial(&calls, DialResult::Failed),
    ));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        dial_count(&calls),
        0,
        "the node is registered under the ID it moved to"
    );

    registered_tx
        .send(Vec::new())
        .expect("dial supervisor still watches registrations");
    tokio::time::timeout(Duration::from_secs(5), async {
        while dial_count(&calls) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the supervisor dials once the registration ends");
    supervisor.abort();
}

/// A connect-once upgrade hand-off must not give up just because the peer
/// was momentarily registered by an inbound dial. If that registration drops
/// before it is healthy, the outbound hand-off should retry.
#[tokio::test]
async fn dial_supervisor_connect_once_redials_after_transient_registration() {
    let peer_id = redial_test_peer_id();
    let (registered_tx, registered) = tokio::sync::watch::channel(vec![peer_id.clone()]);
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let policy = RedialPolicy::connect_once_with_registered_settle(
        Duration::from_millis(1),
        Duration::from_millis(1),
        3,
        Duration::from_secs(1),
    );

    let supervisor = tokio::spawn(untraced_supervisor(
        peer_id,
        registered,
        policy,
        count_dial(&calls, DialResult::Healthy),
    ));

    registered_tx
        .send(Vec::new())
        .expect("dial supervisor still watches registrations");

    tokio::time::timeout(Duration::from_secs(5), supervisor)
        .await
        .expect("connect_once exits after retrying a transient registration")
        .expect("dial supervisor task must not panic");

    assert_eq!(dial_count(&calls), 1);
}

/// A `maintain` peer keeps re-dialing after each connection drops.
#[tokio::test]
async fn dial_supervisor_maintain_redials_after_drop() {
    let (_tx, registered) = tokio::sync::watch::channel(Vec::<ZakuraPeerId>::new());
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let policy = RedialPolicy::maintain(Duration::from_millis(1), Duration::from_millis(1));

    let dial_calls = calls.clone();
    let dial = move || {
        dial_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(2)).await;
            DialResult::Healthy
        }) as Pin<Box<dyn Future<Output = DialResult> + Send>>
    };

    let supervisor = tokio::spawn(untraced_supervisor(
        redial_test_peer_id(),
        registered,
        policy,
        dial,
    ));

    let deadline = Instant::now() + Duration::from_secs(5);
    while dial_count(&calls) < 3 {
        assert!(
            Instant::now() < deadline,
            "maintain never re-dialed after the connection dropped",
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    supervisor.abort();
}

/// A bounded maintained dial (legacy->Zakura upgrades) stops after its
/// attempt limit, so a peer-supplied address that never answers does not
/// get a dial that lives forever.
///
/// Regression test for V12 #298060 and #299229.
#[tokio::test(start_paused = true)]
async fn dial_supervisor_maintain_bounded_gives_up_after_max_attempts() {
    let (_tx, registered) = tokio::sync::watch::channel(Vec::<ZakuraPeerId>::new());
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let policy = RedialPolicy::maintain_bounded(Duration::from_secs(1), Duration::from_secs(30), 6);

    tokio::time::timeout(
        Duration::from_secs(600),
        untraced_supervisor(
            redial_test_peer_id(),
            registered,
            policy,
            count_dial(&calls, DialResult::Failed),
        ),
    )
    .await
    .expect("a bounded maintained dial must stop after exhausting its attempts");

    assert_eq!(dial_count(&calls), 6);
}

/// A healthy connection resets the failure count of a bounded maintained
/// dial, so a live upgraded peer keeps its dial through repeated drops.
#[tokio::test(start_paused = true)]
async fn dial_supervisor_maintain_bounded_survives_healthy_connection_drops() {
    let (_tx, registered) = tokio::sync::watch::channel(Vec::<ZakuraPeerId>::new());
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let policy = RedialPolicy::maintain_bounded(Duration::from_secs(1), Duration::from_secs(30), 3);

    // Two failed redials follow each healthy connection. Without the reset,
    // the failure after the first healthy connection would be the third
    // and end the dial.
    let dial_calls = calls.clone();
    let dial = move || {
        let call = dial_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let result = if call % 3 == 2 {
            DialResult::Healthy
        } else {
            DialResult::Failed
        };
        Box::pin(async move { result }) as Pin<Box<dyn Future<Output = DialResult> + Send>>
    };

    let supervisor = tokio::spawn(untraced_supervisor(
        redial_test_peer_id(),
        registered,
        policy,
        dial,
    ));

    while dial_count(&calls) < 12 {
        assert!(
            !supervisor.is_finished(),
            "a healthy connection's drop ended a bounded maintained dial after {} dials",
            dial_count(&calls),
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(!supervisor.is_finished());
    supervisor.abort();
}

/// A lagging deregistration must not turn one healthy connection into a
/// second failed attempt.
#[tokio::test(start_paused = true)]
async fn dial_supervisor_maintain_preserves_healthy_result_while_deregistration_lags() {
    let peer_id = redial_test_peer_id();
    let (registered_tx, registered) = tokio::sync::watch::channel(Vec::<ZakuraPeerId>::new());
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));

    let dial_calls = calls.clone();
    let dial_peer_id = peer_id.clone();
    let dial = move || {
        let call = dial_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let registered_tx = registered_tx.clone();
        let dial_peer_id = dial_peer_id.clone();
        Box::pin(async move {
            if call > 0 {
                return std::future::pending().await;
            }

            let _ = registered_tx.send(vec![dial_peer_id]);
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(1)).await;
                let _ = registered_tx.send(Vec::new());
            });
            DialResult::Healthy
        }) as Pin<Box<dyn Future<Output = DialResult> + Send>>
    };

    let supervisor = tokio::spawn(untraced_supervisor(
        peer_id,
        registered,
        RedialPolicy::maintain(Duration::from_secs(1), Duration::from_secs(30)),
        dial,
    ));

    tokio::time::sleep(Duration::from_millis(500)).await;
    supervisor.abort();

    assert_eq!(
        dial_count(&calls),
        2,
        "a healthy connection must reset backoff after its registration disappears",
    );
}

/// A bootstrap peer that shares no service beyond discovery closes every
/// connection as soon as the discovery exchange completes. The maintained
/// dial must back off on that, not re-dial at once forever.
#[tokio::test(start_paused = true)]
async fn dial_supervisor_maintain_backs_off_a_peer_that_closes_every_connection() {
    let peer_id = redial_test_peer_id();
    let (registered_tx, registered) = tokio::sync::watch::channel(Vec::<ZakuraPeerId>::new());
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));

    let dial_calls = calls.clone();
    let dial_peer_id = peer_id.clone();
    let dial = move || {
        dial_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let registered_tx = registered_tx.clone();
        let dial_peer_id = dial_peer_id.clone();
        Box::pin(async move {
            // The connection establishes and registers, serves the
            // discovery exchange, and is then closed as discovery-only.
            let _ = registered_tx.send(vec![dial_peer_id]);
            tokio::time::sleep(Duration::from_millis(50)).await;
            // The supervisor observes the deregistration only after this
            // dial returns, so it sees the peer as still registered.
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(1)).await;
                let _ = registered_tx.send(Vec::new());
            });
            DialResult::Failed
        }) as Pin<Box<dyn Future<Output = DialResult> + Send>>
    };

    let supervisor = tokio::spawn(untraced_supervisor(
        peer_id,
        registered,
        RedialPolicy::maintain(Duration::from_secs(1), Duration::from_secs(30)),
        dial,
    ));

    tokio::time::sleep(Duration::from_secs(60)).await;
    supervisor.abort();

    // Backing off 1s, 2s, 4s, ... to the 30s ceiling allows six dials in
    // one minute. Without backoff the loop re-dials every 51ms.
    assert_eq!(
        dial_count(&calls),
        6,
        "a peer that closes every connection must use one backoff step per dial",
    );
}

/// A peer on another ALPN is redialed no sooner than
/// [`ZAKURA_ALPN_MISMATCH_BACKOFF`], however short the policy's backoff
/// (zakura-quic DIAL-5).
/// A dial that hits this node's own limit retries after the initial
/// backoff without using up an attempt or growing the backoff.
#[tokio::test(start_paused = true)]
async fn dial_supervisor_retries_local_limits_without_counting_them() {
    const LOCAL_LIMITS: usize = 10;
    let (_tx, registered) = tokio::sync::watch::channel(Vec::<ZakuraPeerId>::new());
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let dial = {
        let calls = calls.clone();
        move || {
            let call = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let result = if call < LOCAL_LIMITS {
                DialResult::LocalLimit
            } else {
                DialResult::Failed
            };
            Box::pin(async move { result }) as Pin<Box<dyn Future<Output = DialResult> + Send>>
        }
    };
    let supervisor = tokio::spawn(untraced_supervisor(
        redial_test_peer_id(),
        registered,
        RedialPolicy::maintain_bounded(Duration::from_secs(1), Duration::from_secs(30), 2),
        dial,
    ));

    // One retry per initial backoff: the backoff never grew.
    tokio::time::sleep(Duration::from_millis(9_500)).await;
    assert_eq!(dial_count(&calls), LOCAL_LIMITS);
    // The local limits used up none of the two attempts.
    tokio::time::timeout(Duration::from_secs(60), supervisor)
        .await
        .expect("the dial stops after its two counted attempts")
        .unwrap();
    assert_eq!(dial_count(&calls), LOCAL_LIMITS + 2);
}

#[tokio::test(start_paused = true)]
async fn dial_supervisor_backs_off_ten_minutes_after_alpn_mismatch() {
    let (_tx, registered) = tokio::sync::watch::channel(Vec::<ZakuraPeerId>::new());
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let supervisor = tokio::spawn(untraced_supervisor(
        redial_test_peer_id(),
        registered,
        RedialPolicy::maintain(Duration::from_secs(1), Duration::from_secs(30)),
        count_dial(&calls, DialResult::AlpnMismatch),
    ));

    tokio::time::sleep(ZAKURA_ALPN_MISMATCH_BACKOFF - Duration::from_secs(1)).await;
    assert_eq!(
        dial_count(&calls),
        1,
        "the redial must wait out the ALPN backoff"
    );
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        dial_count(&calls),
        2,
        "the redial runs once the ALPN backoff ends"
    );
    supervisor.abort();
}

/// A registration from another connection during the ALPN backoff neither
/// wakes the redial early nor resets it, however long it lasts (V12 F-519).
#[tokio::test(start_paused = true)]
async fn alpn_floor_holds_through_a_registration_from_another_connection() {
    let brief = Duration::from_secs(1);
    for lasted in [brief, HEALTHY + brief] {
        let peer_id = redial_test_peer_id();
        let (registered_tx, registered) = tokio::sync::watch::channel(Vec::new());
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let supervisor = tokio::spawn(untraced_supervisor(
            peer_id.clone(),
            registered,
            RedialPolicy::maintain(Duration::from_secs(1), Duration::from_secs(30)),
            count_dial(&calls, DialResult::AlpnMismatch),
        ));

        tokio::time::sleep(brief).await;
        registered_tx.send(vec![peer_id]).expect("the loop watches");
        tokio::time::sleep(lasted).await;
        registered_tx.send(Vec::new()).expect("the loop watches");
        tokio::time::sleep(ZAKURA_ALPN_MISMATCH_BACKOFF - lasted - 2 * brief).await;
        assert_eq!(
            dial_count(&calls),
            1,
            "a {lasted:?} registration cut the ALPN backoff short",
        );
        tokio::time::sleep(2 * brief).await;
        assert_eq!(dial_count(&calls), 2, "the redial runs once the floor ends");
        supervisor.abort();
    }
}

/// A healthy registration from another connection that overlaps an
/// ALPN-mismatched dial neither delays nor erases the mismatch's floor
/// (V12 F-519).
#[tokio::test(start_paused = true)]
async fn a_lagging_registration_keeps_the_alpn_floor() {
    let peer_id = redial_test_peer_id();
    let (registered_tx, registered) = tokio::sync::watch::channel(Vec::<ZakuraPeerId>::new());
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let supervisor = tokio::spawn(untraced_supervisor(
        peer_id.clone(),
        registered,
        RedialPolicy::maintain(Duration::from_secs(1), Duration::from_secs(30)),
        overlapped_mismatch(&calls, registered_tx, peer_id),
    ));

    // The floor starts at the mismatch, not when the registration ends.
    tokio::time::sleep(ZAKURA_ALPN_MISMATCH_BACKOFF - Duration::from_secs(1)).await;
    assert_eq!(dial_count(&calls), 1, "the redial cut the ALPN floor short");
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(dial_count(&calls), 2, "the redial runs once the floor ends");
    supervisor.abort();
}

/// A bounded upgrade dial ends at its first ALPN mismatch and reports it, even
/// while another connection keeps the peer registered. No task waits out the
/// floor, and no cancellation can discard the mismatch (V12 F-562, F-563).
#[tokio::test(start_paused = true)]
async fn a_bounded_dial_ends_at_once_on_an_alpn_mismatch() {
    let peer_id = redial_test_peer_id();
    let (registered_tx, registered) = tokio::sync::watch::channel(Vec::<ZakuraPeerId>::new());
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let started = tokio::time::Instant::now();
    let end = untraced_supervisor(
        peer_id.clone(),
        registered,
        RedialPolicy::maintain_bounded(Duration::from_secs(1), Duration::from_secs(30), 6),
        overlapped_mismatch(&calls, registered_tx, peer_id),
    )
    .await;
    assert_eq!(end, RedialEnd::AlpnMismatch);
    assert_eq!(dial_count(&calls), 1);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "the dial waited for the other connection's registration to end",
    );
}

/// A stopped supervisor lets its in-flight dial finish and starts no new
/// attempt, so a cancelled hand-off still learns that dial's result.
#[tokio::test(start_paused = true)]
async fn a_stopped_supervisor_starts_no_new_attempt() {
    let (_tx, registered) = tokio::sync::watch::channel(Vec::<ZakuraPeerId>::new());
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let stop = CancellationToken::new();
    let dial = {
        let calls = calls.clone();
        let stop = stop.clone();
        move || {
            calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let stop = stop.clone();
            Box::pin(async move {
                stop.cancel();
                tokio::time::sleep(Duration::from_secs(5)).await;
                DialResult::Failed
            }) as Pin<Box<dyn Future<Output = DialResult> + Send>>
        }
    };
    let end = tokio::time::timeout(
        Duration::from_secs(60),
        run_dial_supervisor(
            redial_test_peer_id(),
            RegisteredPeers::new(registered, no_moves()),
            ZakuraTrace::noop(),
            RedialPolicy::maintain(Duration::from_secs(1), Duration::from_secs(30)),
            stop,
            dial,
        ),
    )
    .await
    .expect("a stopped supervisor ends after its in-flight dial");
    assert_eq!(end, RedialEnd::Ended);
    assert_eq!(dial_count(&calls), 1, "a stopped supervisor dialed again");
}

/// A dial that answers with an ALPN mismatch while its first call starts a
/// healthy-length registration from another connection.
fn overlapped_mismatch(
    calls: &std::sync::Arc<std::sync::atomic::AtomicUsize>,
    registered_tx: watch::Sender<Vec<ZakuraPeerId>>,
    peer_id: ZakuraPeerId,
) -> impl FnMut() -> Pin<Box<dyn Future<Output = DialResult> + Send>> {
    let calls = calls.clone();
    move || {
        let call = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let registered_tx = registered_tx.clone();
        let peer_id = peer_id.clone();
        Box::pin(async move {
            if call == 0 {
                let _ = registered_tx.send(vec![peer_id]);
                tokio::spawn(async move {
                    tokio::time::sleep(HEALTHY + Duration::from_secs(1)).await;
                    let _ = registered_tx.send(Vec::new());
                });
            }
            DialResult::AlpnMismatch
        })
    }
}

/// A trace that queues its rows, and the queue's `(owner, attempt, phase)`
/// reader.
fn captured_trace() -> (ZakuraTrace, impl FnMut() -> Vec<(String, u64, String)>) {
    let (tx, mut rx) = tokio::sync::mpsc::channel(64);
    let trace = ZakuraTrace::new(zakura_jsonl_trace::JsonlTracer::new(tx), "node");
    let rows = move || {
        let mut rows = Vec::new();
        while let Ok(event) = rx.try_recv() {
            let row: serde_json::Value =
                serde_json::from_slice(&event.line).expect("each trace row is JSON");
            assert_eq!(row["event"], "discovery_dial_phase");
            assert_eq!(row["peer"], peer_label(&redial_test_peer_id()));
            rows.push((
                row["owner"]
                    .as_str()
                    .expect("rows name their owner")
                    .to_owned(),
                row["attempt"].as_u64().expect("rows number their attempt"),
                row["phase"]
                    .as_str()
                    .expect("rows name their phase")
                    .to_owned(),
            ));
        }
        rows
    };
    (trace, rows)
}

/// Each redial attempt traces its start, the registrations during its dial,
/// and the dial's return, under its own number.
#[tokio::test(start_paused = true)]
async fn redial_attempts_trace_their_registration_phases() {
    let peer_id = redial_test_peer_id();
    let (registered_tx, registered) = tokio::sync::watch::channel(Vec::<ZakuraPeerId>::new());
    let (trace, mut rows) = captured_trace();
    let dial_peer = peer_id.clone();
    let dial = move || {
        let registered_tx = registered_tx.clone();
        let dial_peer = dial_peer.clone();
        Box::pin(async move {
            let _ = registered_tx.send(vec![dial_peer]);
            tokio::time::sleep(Duration::from_millis(1)).await;
            let _ = registered_tx.send(Vec::new());
            tokio::time::sleep(Duration::from_millis(1)).await;
            DialResult::Failed
        }) as Pin<Box<dyn Future<Output = DialResult> + Send>>
    };

    tokio::time::timeout(
        Duration::from_secs(5),
        run_dial_supervisor(
            peer_id,
            RegisteredPeers::new(registered, no_moves()),
            trace,
            RedialPolicy::connect_once(Duration::from_millis(1), Duration::from_millis(1), 2),
            CancellationToken::new(),
            dial,
        ),
    )
    .await
    .expect("connect_once stops after its two attempts");

    let expected = |attempt, phase: &str| ("redial".to_owned(), attempt, phase.to_owned());
    assert_eq!(
        rows(),
        [0, 1]
            .into_iter()
            .flat_map(|attempt| [
                expected(attempt, "recorded"),
                expected(attempt, "registration_seen"),
                expected(attempt, "registration_ended"),
                expected(attempt, "worker_finished"),
            ])
            .collect::<Vec<_>>()
    );
}

/// A registration from another connection gets an attempt's rows too, since
/// the loop scores it as an attempt. No dial runs for it.
#[tokio::test(start_paused = true)]
async fn a_scored_registration_traces_no_dial() {
    let peer_id = redial_test_peer_id();
    let (registered_tx, registered) = tokio::sync::watch::channel(vec![peer_id.clone()]);
    let (trace, mut rows) = captured_trace();
    let supervisor = tokio::spawn(run_dial_supervisor(
        peer_id,
        RegisteredPeers::new(registered, no_moves()),
        trace,
        RedialPolicy::maintain_bounded(Duration::from_secs(1), Duration::from_secs(1), 1),
        CancellationToken::new(),
        count_dial(&Default::default(), DialResult::Failed),
    ));
    tokio::time::sleep(Duration::from_millis(1)).await;
    registered_tx.send(Vec::new()).expect("the loop watches");
    tokio::time::timeout(Duration::from_secs(5), supervisor)
        .await
        .expect("one failure ends the bounded dial")
        .expect("the supervisor does not panic");

    let phases: Vec<_> = rows().into_iter().map(|row| row.2).collect();
    assert_eq!(
        phases,
        ["recorded", "registration_seen", "registration_ended"]
    );
}

/// Shutdown drops the supervisor during a dial, which ends the attempt in
/// the trace.
#[tokio::test(start_paused = true)]
async fn a_dropped_supervisor_traces_a_cancelled_dial() {
    let (_tx, registered) = tokio::sync::watch::channel(Vec::<ZakuraPeerId>::new());
    let (trace, mut rows) = captured_trace();
    let dial =
        || Box::pin(std::future::pending()) as Pin<Box<dyn Future<Output = DialResult> + Send>>;
    let supervised = run_dial_supervisor(
        redial_test_peer_id(),
        RegisteredPeers::new(registered, no_moves()),
        trace,
        RedialPolicy::maintain(Duration::from_secs(1), Duration::from_secs(1)),
        CancellationToken::new(),
        dial,
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(1), supervised)
            .await
            .is_err(),
        "the dial never returns"
    );

    let phases: Vec<_> = rows().into_iter().map(|row| row.2).collect();
    assert_eq!(phases, ["recorded", "worker_cancelled"]);
}

/// A dial that panics ends its attempt in the trace as it unwinds.
#[tokio::test]
async fn a_panicking_dial_traces_its_end() {
    let (_tx, registered) = tokio::sync::watch::channel(Vec::<ZakuraPeerId>::new());
    let (trace, mut rows) = captured_trace();
    let dial = || {
        Box::pin(async { panic!("the dial panics") as DialResult })
            as Pin<Box<dyn Future<Output = DialResult> + Send>>
    };
    let supervisor = tokio::spawn(run_dial_supervisor(
        redial_test_peer_id(),
        RegisteredPeers::new(registered, no_moves()),
        trace,
        RedialPolicy::maintain(Duration::from_secs(1), Duration::from_secs(1)),
        CancellationToken::new(),
        dial,
    ));
    let joined = tokio::time::timeout(Duration::from_secs(5), supervisor)
        .await
        .expect("the panic ends the task");
    assert!(joined.is_err_and(|error| error.is_panic()));

    let phases: Vec<_> = rows().into_iter().map(|row| row.2).collect();
    assert_eq!(phases, ["recorded", "worker_panicked"]);
}

#[test]
fn sixteen_failed_redialers_fit_the_handshake_cadence() {
    use crate::zakura::{
        handshake_cadence, HandshakeCadenceAdmission, HandshakeCounts,
        DEFAULT_ZAKURA_MAX_CONNS_PER_IP, DEFAULT_ZAKURA_REDIAL_INITIAL_BACKOFF,
        DEFAULT_ZAKURA_REDIAL_MAX_BACKOFF,
    };
    let cap = DEFAULT_ZAKURA_MAX_CONNS_PER_IP;
    let cadence = handshake_cadence(cap);
    let mut dialers: Vec<_> = (0..cap)
        .map(|_| {
            RedialState::new(RedialPolicy::maintain(
                DEFAULT_ZAKURA_REDIAL_INITIAL_BACKOFF,
                DEFAULT_ZAKURA_REDIAL_MAX_BACKOFF,
            ))
        })
        .collect();
    let mut counts = HandshakeCounts::default();
    let host = "192.0.2.1".parse().unwrap();
    let mut now = Instant::now();
    for _ in 0..8 {
        let mut next = None;
        for dialer in &mut dialers {
            assert_eq!(
                counts.admit_cadence(host, true, cap, 1, now),
                HandshakeCadenceAdmission::Admit
            );
            let RedialNext::RetryAfter(delay) = dialer.record(DialResult::Failed) else {
                panic!("failed production dials must back off");
            };
            assert!(delay >= cadence.send_interval);
            next = Some(next.map_or(delay, |earlier: Duration| earlier.min(delay)));
        }
        now += next.unwrap();
    }
}

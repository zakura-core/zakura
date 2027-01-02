//! Level-10 service-pair tests.
//!
//! Covers:
//! 1. A TINY block and a near-limit (~1.96 MB) `Profile::W2` block end-to-end
//!    across `Bpv1Service`, with clean drain.
//! 2. An empty body that completes at metadata admission.
//! 3. Valid body recovery after `VerifierVerdict::RootMismatch` (bad encoding
//!    retires immediately, releases `SharedBodyClaims` with `Fallback`, and
//!    wakes native `block_sync`).
//! 4. Legacy-first `Duplicate` verdict, which commits without a fallback.
//! 5. `Propagation` leases that fund a W2 block while bulk consumers hold all
//!    of `S`, and the assembled block's lease, held until its verdict
//!    (mem-5).

use std::{sync::Arc, time::Duration};

use zakura_chain::{
    block::{self, Height},
    serialization::ZcashSerialize,
    transaction::Transaction,
};
use zakura_node_services::body_claims::SharedBodyClaims;
use zakura_quic::ConnLoad;
use zakura_rt::{
    sync::{
        atomic::{AtomicU64, Ordering},
        watch, CancellationToken,
    },
    time::Instant,
};

use crate::zakura::{transport::Service, ZakuraPeerId};

use super::{
    blocks::{BlockPhase, VerifierVerdict},
    config::ZakuraBpv1Config,
    memory::PropagationReserve,
    profile::Profile,
    service::{Bpv1Handle, Bpv1Ports, Bpv1Service},
    test_support::{
        build_large_v6_tx, build_v6_tx, connect, connect_pair, node_id, pair, ports,
        propagation_pool, regtest_nu7, solved_block_of, start, startup, wait_until, GatedVerifier,
        ScriptedVerifier,
    },
};
use crate::zakura::memory::{
    Consumer, ConsumerSpec, MemoryPool, PoolConfig, PoolEvent, PoolLease, PoolObserver,
};

/// Level-10: a proposer publishes a solved block to one receiver through two
/// real services, for a TINY block and a near-limit 2 MB W2 block. The
/// receiver submits it once (`bpv1-44`), commits it, and releases its body
/// claim. Both wire traces conform, and teardown drains sessions and path
/// entries (`bpv1-62`, `bpv1-65`).
#[tokio::test]
async fn level10_proposer_to_receiver_end_to_end_conforms_and_drains() {
    // Two small transactions, then 32 of about 61 KB (about 1.96 MB).
    let small = |height| (1..=2).map(|tag| build_v6_tx(height, tag)).collect();
    let near_limit = |height| {
        (0..32u8)
            .map(|i| build_large_v6_tx(height, i.wrapping_add(1), 61_000))
            .collect()
    };
    let cases: [(Profile, Height, fn(Height) -> Vec<Transaction>); 2] = [
        (Profile::TINY, Height(10), small),
        (Profile::W2, Height(20), near_limit),
    ];
    for (profile, height, build_txs) in cases {
        proposer_to_receiver_end_to_end(profile, height, build_txs(height)).await;
    }
}

/// Runs one solved block from a proposer A to a receiver B.
async fn proposer_to_receiver_end_to_end(
    profile: Profile,
    height: Height,
    non_coinbase: Vec<Transaction>,
) {
    let (id_a, id_b) = (node_id(81), node_id(82));
    let shutdown = CancellationToken::new();
    let verifier_b = ScriptedVerifier::new(VerifierVerdict::Valid);
    let claims_b = SharedBodyClaims::new();
    let valid = ScriptedVerifier::new(VerifierVerdict::Valid);
    let ports_a = ports(height.0, valid, SharedBodyClaims::new());
    let ports_b = ports(height.0, verifier_b.clone(), claims_b.clone());
    let (svc_a, handle_a) = start(profile, regtest_nu7(), id_a, ports_a, &shutdown);
    let (svc_b, handle_b) = start(profile, regtest_nu7(), id_b, ports_b, &shutdown);
    // B's connection to A reports a path load (tool-9).
    let (_load_tx, load_b) = watch::channel(ConnLoad::with_path(
        Duration::from_millis(20),
        10_000_000,
        10_000_000,
    ));
    let cancel_a = CancellationToken::new();
    let cancel_b = CancellationToken::new();
    connect_pair(
        &svc_a,
        id_a,
        &svc_b,
        id_b,
        cancel_a.clone(),
        cancel_b.clone(),
        Some(load_b),
    );

    let solved = solved_block_of(&handle_a, height, non_coinbase);
    let expected_hash = solved.hash();
    assert!(
        solved.zcash_serialized_size() <= 2_000_000,
        "the block stays within the 2,000,000-byte consensus limit"
    );

    assert!(handle_a.publish_solved_block(&solved, height.0));
    let committed = format!("{profile:?}: B assembles, verifies, and commits the block");
    wait_until(&committed, || {
        handle_b.block_phase(&expected_hash) == Some(BlockPhase::Done)
    })
    .await;
    assert_eq!(
        verifier_b.seen(),
        vec![expected_hash],
        "bpv1-44: one verifier submission"
    );
    assert!(!claims_b.is_claimed(expected_hash, Instant::now()));
    assert_eq!(handle_b.path_entries(), 1, "B measured its path to A");

    // The handler's disconnect cancels the connection and then removes the
    // peer before the session sees the cancel, so removal wins the race.
    cancel_a.cancel();
    svc_a.remove_peer(&ZakuraPeerId::from_node_id(id_b), 1);
    cancel_b.cancel();
    svc_b.remove_peer(&ZakuraPeerId::from_node_id(id_a), 2);
    wait_until(
        "bpv1-62: both sides drain their sessions, and bpv1-65: B drops its path entry",
        || handle_a.live_sessions() + handle_b.live_sessions() == 0 && handle_b.path_entries() == 0,
    )
    .await;
    shutdown.cancel();
}

/// Empty bodies have no parity symbols, even when a compatible peer is online.
#[tokio::test]
async fn level10_empty_body_uses_full_block_relay() {
    use zakura_node_services::bpv1_proposer::Bpv1ProposerHook;
    let shutdown = CancellationToken::new();
    let (proposer, receiver) = pair(
        Profile::W2,
        Bpv1Ports::default(),
        Bpv1Ports::default(),
        &shutdown,
    );
    assert_eq!(receiver.live_sessions(), 1);
    assert!(proposer.should_prepare_template(Height(30)));
    assert!(proposer.empty_template_commitment(Height(30)).is_none());
    assert!(proposer
        .prepare_template_commitment([0; 32], Height(30), &[], &[])
        .is_none());
    shutdown.cancel();
}

/// Publishes a one-transaction block from A to a B whose verifier answers
/// `verdict`, and returns B's handle, B's body claims, and the block hash.
fn publish_to_verifier(
    verdict: VerifierVerdict,
    shutdown: &CancellationToken,
) -> (Bpv1Handle, SharedBodyClaims, block::Hash) {
    let height = Height(30);
    let claims_b = SharedBodyClaims::new();
    let valid = ScriptedVerifier::new(VerifierVerdict::Valid);
    let (handle_a, handle_b) = pair(
        Profile::TINY,
        ports(height.0, valid, SharedBodyClaims::new()),
        ports(height.0, ScriptedVerifier::new(verdict), claims_b.clone()),
        shutdown,
    );
    let solved = solved_block_of(&handle_a, height, vec![build_large_v6_tx(height, 1, 128)]);
    assert!(handle_a.publish_solved_block(&solved, height.0));
    (handle_b, claims_b, solved.hash())
}

#[tokio::test]
async fn level10_root_mismatch_fallback_and_legacy_first_duplicate_matrix() {
    let shutdown = CancellationToken::new();

    // 1. RootMismatch retires bad encoding immediately, releases SharedBodyClaims
    //    with Fallback wakeup, and settles retained part bytes back to 0.
    {
        let (handle_b, claims_b, hash) =
            publish_to_verifier(VerifierVerdict::RootMismatch, &shutdown);
        let mut wake_rx = claims_b.subscribe();
        // The claim bumps the wake generation once; the fallback release bumps it again.
        tokio::time::timeout(
            Duration::from_secs(3),
            wake_rx.wait_for(|generation| *generation >= 2),
        )
        .await
        .expect("RootMismatch must wake native fallback immediately")
        .unwrap();
        wait_until("RootMismatch triggers fallback", || {
            handle_b.block_phase(&hash) == Some(BlockPhase::Fallback)
        })
        .await;
        assert_eq!(
            handle_b.retained_part_bytes(),
            0,
            "retired bad encoding releases retained part memory"
        );
        assert!(
            !claims_b.is_claimed(hash, Instant::now()),
            "claim released for native sync recovery"
        );
    }

    // 2. Legacy-first delivery -> Duplicate verdict marks BlockPhase::Done cleanly
    //    without closing any peer or triggering fallback.
    {
        let (handle_b, claims_b, hash) = publish_to_verifier(VerifierVerdict::Duplicate, &shutdown);
        let wake_rx = claims_b.subscribe();
        wait_until("B commits the duplicate", || {
            handle_b.block_phase(&hash) == Some(BlockPhase::Done)
        })
        .await;
        assert_eq!(
            handle_b.live_sessions(),
            1,
            "Duplicate verdict does not fault any peer"
        );
        assert_eq!(
            *wake_rx.borrow(),
            1,
            "only the claim bumps the wake generation: Duplicate releases as Committed, not Fallback"
        );
    }

    shutdown.cancel();
}

/// The most bytes `Consumer::Propagation` held at once in one pool.
#[derive(Debug, Default)]
struct PropagationPeak(AtomicU64);

impl PoolObserver for PropagationPeak {
    fn observe(&self, event: PoolEvent) {
        if let PoolEvent::Granted {
            consumer: Consumer::Propagation,
            consumer_leased,
            ..
        }
        | PoolEvent::Resized {
            consumer: Consumer::Propagation,
            consumer_leased,
            ..
        } = event
        {
            self.0.fetch_max(consumer_leased, Ordering::Relaxed);
        }
    }
}

/// A pool with the plan's `Propagation` reserve for W2 beside a bulk
/// consumer, and the lease with which that consumer holds all of `S`.
fn pool_with_saturated_bulk(peak: &Arc<PropagationPeak>) -> (MemoryPool, PoolLease) {
    let reserve = PropagationReserve::new(
        &ZakuraBpv1Config::default(),
        Profile::W2,
        super::codec::coding_threads(),
    )
    .total();
    let bulk = 64 * 1024 * 1024;
    let pool = MemoryPool::new(
        PoolConfig::new(reserve + bulk, 0)
            .with_consumer(Consumer::Propagation, ConsumerSpec::reserved(reserve))
            .with_consumer(Consumer::BlockSync, ConsumerSpec::bulk(0, bulk, 1)),
    )
    .with_observer(Some(Arc::clone(peak) as Arc<dyn PoolObserver>));
    let held = pool
        .try_acquire(Consumer::BlockSync, None, bulk)
        .expect("block sync takes all of S");
    assert!(
        pool.try_acquire(Consumer::BlockSync, None, 1).is_err(),
        "bulk holds all of S"
    );
    (pool, held)
}

fn propagation_leased(pool: &MemoryPool) -> u64 {
    pool.snapshot().consumers[Consumer::Propagation.index()].leased
}

/// mem-5: BPv1 funds what it holds from the `Propagation` reserve, so a
/// near-limit W2 block propagates and commits while bulk consumers hold all
/// of `S`. Each node's leases cover what its table and proposer hold at
/// every step, and return every byte at teardown.
#[tokio::test]
async fn mem5_propagation_leases_fund_a_block_beside_saturated_bulk() {
    let height = Height(20);
    let (id_a, id_b) = (node_id(91), node_id(92));
    let shutdown = CancellationToken::new();
    let (peak_a, peak_b) = (Arc::default(), Arc::default());
    let (pool_a, _bulk_a) = pool_with_saturated_bulk(&peak_a);
    let (pool_b, _bulk_b) = pool_with_saturated_bulk(&peak_b);

    let valid = ScriptedVerifier::new(VerifierVerdict::Valid);
    let ports_a = ports(height.0, valid.clone(), SharedBodyClaims::new());
    let ports_b = ports(height.0, valid, SharedBodyClaims::new());
    let network = regtest_nu7();
    let (svc_a, handle_a) = Bpv1Service::start(
        startup(Profile::W2, network.clone(), id_a, ports_a, &shutdown),
        pool_a.clone(),
    );
    let (svc_b, handle_b) = Bpv1Service::start(
        startup(Profile::W2, network, id_b, ports_b, &shutdown),
        pool_b.clone(),
    );
    connect(&svc_a, id_a, &svc_b, id_b, &shutdown);

    let txs = (0..32u8)
        .map(|i| build_large_v6_tx(height, i.wrapping_add(1), 61_000))
        .collect();
    let solved = solved_block_of(&handle_a, height, txs);
    let block_id = solved.hash();
    assert!(handle_a.publish_solved_block(&solved, height.0));
    // At every poll, each node's leases cover what its table and proposer
    // hold.
    let funded = || {
        for (node, handle) in [("A", &handle_a), ("B", &handle_b)] {
            assert_eq!(
                handle.unfunded_bytes(),
                0,
                "{node}'s leases cover what its table and proposer hold"
            );
        }
    };
    wait_until("B commits the block beside saturated bulk", || {
        funded();
        handle_b.block_phase(&block_id) == Some(BlockPhase::Done)
    })
    .await;
    funded();

    for (node, peak) in [("A", &peak_a), ("B", &peak_b)] {
        assert!(
            peak.0.load(Ordering::Relaxed) > 0,
            "{node} leased from Propagation"
        );
    }

    shutdown.cancel();
    drop((svc_a, svc_b, handle_a, handle_b));
    wait_until("both nodes return every Propagation byte", || {
        propagation_leased(&pool_a) == 0 && propagation_leased(&pool_b) == 0
    })
    .await;
}

/// mem-5: B leases a whole assembled block from `Propagation` before it
/// assembles, and holds the lease while its verifier holds the block. The
/// verdict releases it.
#[tokio::test]
async fn mem5_the_assembled_block_lease_lasts_until_the_verdict() {
    let height = Height(20);
    let (id_a, id_b) = (node_id(93), node_id(94));
    let shutdown = CancellationToken::new();
    let gated = GatedVerifier::new(VerifierVerdict::Valid);
    let valid = ScriptedVerifier::new(VerifierVerdict::Valid);
    let ports_a = ports(height.0, valid, SharedBodyClaims::new());
    let ports_b = ports(height.0, gated.clone(), SharedBodyClaims::new());
    let network = regtest_nu7();
    let pool_b = propagation_pool(&ZakuraBpv1Config::default(), Profile::TINY);
    let (svc_a, handle_a) = start(Profile::TINY, network.clone(), id_a, ports_a, &shutdown);
    let (svc_b, handle_b) = Bpv1Service::start(
        startup(Profile::TINY, network, id_b, ports_b, &shutdown),
        pool_b.clone(),
    );
    connect(&svc_a, id_a, &svc_b, id_b, &shutdown);

    let before = propagation_leased(&pool_b);
    let solved = solved_block_of(&handle_a, height, vec![build_large_v6_tx(height, 1, 128)]);
    let block_id = solved.hash();
    assert!(handle_a.publish_solved_block(&solved, height.0));
    wait_until("B's verifier holds the block", || {
        gated.seen() == [block_id]
    })
    .await;
    assert_eq!(handle_b.block_phase(&block_id), Some(BlockPhase::Verifying));
    let held = propagation_leased(&pool_b);
    assert!(held > before);

    gated.open();
    wait_until("B commits the block", || {
        handle_b.block_phase(&block_id) == Some(BlockPhase::Done)
    })
    .await;
    wait_until("B releases the assembled block lease", || {
        propagation_leased(&pool_b) < held
    })
    .await;
    assert_eq!(handle_b.unfunded_bytes(), 0);
    shutdown.cancel();
}

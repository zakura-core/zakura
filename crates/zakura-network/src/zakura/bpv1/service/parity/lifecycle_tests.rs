//! Exercise receiver admission, native handoff and session cancellation.
use super::*;
use crate::zakura::{
    bpv1::{
        profile::Profile,
        test_support::{
            node_id, pair, ports, regtest_nu7, solved_block, start, wait_until, ScriptedVerifier,
        },
    },
    transport::framed_channel,
};
use zakura_node_services::body_claims::SharedBodyClaims;

#[tokio::test]
async fn reconnecting_cannot_hold_every_candidate_slot() {
    let shutdown = CancellationToken::new();
    let (_, handle) = start(
        Profile::W2,
        regtest_nu7(),
        node_id(1),
        Bpv1Ports::default(),
        &shutdown,
    );
    let open_from = |n: u8, peer: u8| {
        open(
            &handle.node,
            block::Hash([n; 32]),
            Some((node_id(peer), u64::from(n))),
        )
    };
    assert!(open_from(1, 2).is_some());
    assert!(open_from(2, 2).is_some());
    assert!(open_from(3, 2).is_none());
    assert!(open_from(3, 3).is_some());
    assert!(open_from(4, 4).is_some());
    assert!(open_from(5, 5).is_none());
    shutdown.cancel();
}

#[tokio::test]
async fn retry_belongs_to_the_saved_connection_and_a_late_miner_can_repair() {
    let shutdown = CancellationToken::new();
    let (_, handle) = start(
        Profile::W2,
        regtest_nu7(),
        node_id(1),
        Bpv1Ports::default(),
        &shutdown,
    );
    let state = &handle.node.parity;
    let id = block::Hash([9; 32]);
    let announce = |peer, gen| open(&handle.node, id, Some((node_id(peer), gen)));
    let (_first, retry) = announce(2, 1).unwrap();
    assert!(!retry);
    assert!(announce(3, 2).is_none());
    state.transition(id, BlockPhase::Collecting).unwrap();
    let generation = lock(&state.active)[&id].generation;
    state.close(id, generation, |_, _| {});
    assert!(announce(2, 1).is_none());
    assert_eq!(lock(&state.requested).admit(id, (node_id(3), 3)), None);
    let (mut rx, retry) = announce(3, 2).unwrap();
    assert!(retry);
    assert_eq!(
        lock(&state.requested).admit(id, (node_id(3), 2)),
        Some(false)
    );
    lock(&state.active).get_mut(&id).unwrap().setup = false;
    assert!(announce(4, 1).is_none());
    let event = rx.control.try_recv().unwrap();
    assert_eq!((event.kind, event.peer), (OFFER, node_id(4)));
    shutdown.cancel();
}

#[tokio::test]
async fn completed_receivers_yield_in_completion_order_and_stale_cleanup_spares_reopens() {
    let shutdown = CancellationToken::new();
    let (_, handle) = start(
        Profile::W2,
        regtest_nu7(),
        node_id(1),
        Bpv1Ports::default(),
        &shutdown,
    );
    let state = &handle.node.parity;
    let id = |n: u8| block::Hash([n; 32]);
    let admit = |n: u8| open(&handle.node, id(n), Some((node_id(n + 1), u64::from(n))));
    for n in 1..=4 {
        admit(n).unwrap();
        state.transition(id(n), BlockPhase::Verifying).unwrap();
    }
    assert!(admit(5).is_none());
    let oldest = id(3);
    let token = state.retirement(oldest).unwrap();
    let generation = lock(&state.active)[&oldest].generation;
    state.transition(oldest, BlockPhase::Done).unwrap();
    time::sleep(Duration::from_millis(1)).await;
    for n in [1, 2, 4] {
        state.transition(id(n), BlockPhase::Done).unwrap();
    }
    admit(5).unwrap();
    assert!(token.is_cancelled());
    assert_eq!(state.phase(&oldest), Some(BlockPhase::Done));
    for n in [1, 2, 4, 5] {
        assert!(!state.retirement(id(n)).unwrap().is_cancelled());
    }
    admit(3).unwrap();
    state.transition(oldest, BlockPhase::Collecting).unwrap();
    state.close(oldest, generation, |_, _| unreachable!());
    assert_eq!(state.phase(&oldest), Some(BlockPhase::Collecting));
    assert!(!state.retirement(oldest).unwrap().is_cancelled());
    assert_eq!(lock(&state.active).len(), MAX_ACTIVE);
    shutdown.cancel();
}

#[tokio::test]
async fn setup_stall_hands_off_and_disconnect_stops_the_receiver() {
    interrupt_setup(true).await;
}

#[tokio::test]
async fn disconnect_before_metadata_releases_the_body_claim() {
    interrupt_setup(false).await;
}

async fn interrupt_setup(wait_for_stall: bool) {
    let shutdown = CancellationToken::new();
    let claims = SharedBodyClaims::new();
    let verifier = ScriptedVerifier::new(VerifierVerdict::Valid);
    let (proposer, receiver) = pair(
        Profile::W2,
        Bpv1Ports::default(),
        ports(1, verifier.clone(), claims.clone()),
        &shutdown,
    );
    let (redirect, mut intercept) = framed_channel(8);
    let (hold_meta, _pending_meta) = framed_channel(8);
    let (original, _original_meta) = {
        let mut sessions = proposer.node.lock_sessions();
        let link = sessions
            .get_mut(&node_id(2))
            .unwrap()
            .parity
            .as_mut()
            .unwrap();
        let original_meta =
            (!wait_for_stall).then(|| std::mem::replace(&mut link.metadata, hold_meta));
        (std::mem::replace(&mut link.data, redirect), original_meta)
    };
    let block = solved_block(&proposer, Height(1), 11);
    assert!(proposer.publish_solved_block(&block, 1));
    let announcement = time::timeout(Duration::from_secs(2), intercept.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(announcement.payload[32], ANNOUNCE);
    original.send(announcement).await.unwrap();
    let hash = block.hash();
    wait_until("the receiver claims the announced body", || {
        claims.is_claimed(hash, Instant::now())
    })
    .await;
    if wait_for_stall {
        // Metadata can arrive independently but the sender has withheld the stripe roots.
        time::timeout(
            Duration::from_secs(2),
            wait_until("native sync may fetch", || {
                !claims.is_claimed(hash, Instant::now())
            }),
        )
        .await
        .unwrap();
        assert_eq!(receiver.block_phase(&hash), Some(BlockPhase::Collecting));
    }
    receiver
        .node
        .lock_sessions()
        .get(&node_id(1))
        .unwrap()
        .cancel
        .cancel();
    time::timeout(
        Duration::from_secs(1),
        wait_until("closed session stops setup", || {
            receiver.block_phase(&hash) == Some(BlockPhase::Fallback)
        }),
    )
    .await
    .unwrap();
    assert!(!claims.is_claimed(hash, Instant::now()));
    assert!(verifier.seen().is_empty());
    shutdown.cancel();
}

#[tokio::test]
async fn stalled_announcement_fetches_missing_sections_from_another_peer() {
    fetch_after_stall(false).await;
    fetch_after_stall(true).await;
}

async fn fetch_after_stall(original_replies: bool) {
    use crate::zakura::bpv1::test_support::connect;
    let shutdown = CancellationToken::new();
    let verifier = ScriptedVerifier::new(VerifierVerdict::Valid);
    let make = |n, ports| start(Profile::W2, regtest_nu7(), node_id(n), ports, &shutdown);
    let (a, miner) = make(1, Bpv1Ports::default());
    let (b, receiver) = make(2, ports(1, verifier.clone(), SharedBodyClaims::new()));
    let (c, relay) = make(3, Bpv1Ports::default());
    connect(&a, node_id(1), &b, node_id(2), &shutdown);
    connect(&b, node_id(2), &c, node_id(3), &shutdown);

    // Withhold both sections on the announcing link. The second supplier
    // has the same bytes and can provide them after the setup deadline.
    let (tx, mut data) = framed_channel(8);
    let (meta_tx, mut metadata) = framed_channel(8);
    let (to_receiver, original_meta) = {
        let mut sessions = miner.node.lock_sessions();
        let link = sessions
            .get_mut(&node_id(2))
            .unwrap()
            .parity
            .as_mut()
            .unwrap();
        (
            std::mem::replace(&mut link.data, tx),
            std::mem::replace(&mut link.metadata, meta_tx),
        )
    };
    let (tx, mut control) = framed_channel(8);
    let _original_ctrl = {
        let mut sessions = receiver.node.lock_sessions();
        let link = sessions
            .get_mut(&node_id(3))
            .unwrap()
            .parity
            .as_mut()
            .unwrap();
        std::mem::replace(&mut link.ctrl, tx)
    };
    let supplier = relay.node.lock_sessions()[&node_id(2)]
        .parity
        .clone()
        .unwrap();
    let block = solved_block(&miner, Height(1), 8);
    assert!(miner.publish_solved_block(&block, 1));
    time::timeout(Duration::from_secs(4), async {
        to_receiver.send(data.recv().await.unwrap()).await.unwrap();
        wait_until("the receiver waits for sections", || {
            receiver.block_phase(&block.hash()) == Some(BlockPhase::Collecting)
        })
        .await;
        supplier
            .ctrl
            .send(frame(block.hash(), OFFER, &[]))
            .await
            .unwrap();
        while control.recv().await.unwrap().payload[32] != FETCH {}
        let (data_link, meta_link) = if original_replies {
            (to_receiver, original_meta)
        } else {
            (supplier.data, supplier.metadata)
        };
        data_link.send(data.recv().await.unwrap()).await.unwrap();
        meta_link
            .send(metadata.recv().await.unwrap())
            .await
            .unwrap();
        data_link.send(data.recv().await.unwrap()).await.unwrap();
        wait_until("verified via alternate sections", || {
            verifier.seen() == [block.hash()]
        })
        .await;
    })
    .await
    .unwrap();
    shutdown.cancel();
}

#[tokio::test]
async fn invalid_announcement_preserves_another_suppliers_offer() {
    retry_from_miner(SetupCase::Invalid(ANNOUNCE)).await;
}

#[tokio::test]
async fn invalid_sections_preserve_another_suppliers_offer() {
    retry_from_miner(SetupCase::Invalid(ROOTS)).await;
    retry_from_miner(SetupCase::Invalid(META)).await;
}

#[tokio::test]
async fn miner_replays_setup_when_a_relay_announces_first_and_then_stalls() {
    retry_from_miner(SetupCase::EarlyMiner).await;
}

#[tokio::test]
async fn miner_supplies_sections_after_stalled_announcement() {
    retry_from_miner(SetupCase::Stall).await;
}

#[tokio::test]
async fn corrupt_late_roots_do_not_displace_the_miners_reply() {
    retry_from_miner(SetupCase::LateInvalid(ROOTS)).await;
}

#[tokio::test]
async fn corrupt_late_metadata_does_not_displace_the_miners_reply() {
    retry_from_miner(SetupCase::LateInvalid(META)).await;
}

#[tokio::test]
async fn unrelated_announcement_preserves_the_miners_retry() {
    retry_from_miner(SetupCase::Newcomer).await;
}

enum SetupCase {
    EarlyMiner,
    Invalid(u8),
    Stall,
    LateInvalid(u8),
    Newcomer,
}

async fn retry_from_miner(case: SetupCase) {
    use crate::zakura::bpv1::test_support::connect;
    use SetupCase::*;
    let shutdown = CancellationToken::new();
    let verifier = ScriptedVerifier::new(VerifierVerdict::Valid);
    let make = |n, ports| start(Profile::W2, regtest_nu7(), node_id(n), ports, &shutdown);
    let (a, miner) = make(1, Bpv1Ports::default());
    let (b, receiver) = make(2, ports(1, verifier.clone(), SharedBodyClaims::new()));
    let (c, _relay) = make(3, Bpv1Ports::default());
    connect(&a, node_id(1), &b, node_id(2), &shutdown);
    connect(&b, node_id(2), &c, node_id(3), &shutdown);
    let (d, _other) = make(4, Bpv1Ports::default());
    connect(&b, node_id(2), &d, node_id(4), &shutdown);
    let (tx, mut data) = framed_channel(8);
    let (meta_tx, mut metadata) = framed_channel(8);
    let _original = {
        let mut sessions = miner.node.lock_sessions();
        let link = sessions
            .get_mut(&node_id(2))
            .unwrap()
            .parity
            .as_mut()
            .unwrap();
        (
            std::mem::replace(&mut link.data, tx),
            std::mem::replace(&mut link.metadata, meta_tx),
        )
    };
    let inject = |n, msg| {
        let peer = node_id(n);
        let gen = receiver.node.lock_sessions()[&peer]
            .parity
            .as_ref()
            .unwrap()
            .gen;
        assert!(receive(&receiver.node, peer, gen, msg).is_none());
    };
    let block = solved_block(&miner, Height(1), 8);
    let id = block.hash();
    assert!(miner.publish_solved_block(&block, 1));
    time::timeout(Duration::from_secs(4), async {
        let announce = data.recv().await.unwrap();
        let roots = data.recv().await.unwrap();
        let meta = metadata.recv().await.unwrap();
        let seed = data.recv().await.unwrap();
        let corrupt = |kind| {
            let mut bad = match kind {
                ANNOUNCE => announce.clone(),
                ROOTS => roots.clone(),
                _ => meta.clone(),
            };
            *bad.payload.last_mut().unwrap() ^= 1;
            inject(3, bad);
        };
        match case {
            EarlyMiner => {
                inject(3, announce.clone());
                inject(1, announce.clone());
                inject(1, roots.clone());
                inject(1, meta.clone());
            }
            Invalid(kind) => {
                inject(1, frame(id, OFFER, &[]));
                if kind != ANNOUNCE {
                    inject(3, announce.clone());
                }
                corrupt(kind);
            }
            Stall | LateInvalid(_) | Newcomer => {
                inject(3, announce.clone());
                inject(1, frame(id, OFFER, &[]));
                if matches!(case, Newcomer) {
                    corrupt(ROOTS);
                }
            }
        }
        // Reading the replay proves that the miner has received FETCH.
        let replay = data.recv().await.unwrap();
        assert_eq!(replay, announce);
        match case {
            LateInvalid(kind) => corrupt(kind),
            Invalid(_) | Newcomer => {
                wait_until("failed supplier released the inbox", || {
                    !lock(&receiver.node.parity.active).contains_key(&id)
                })
                .await;
                inject(
                    if matches!(case, Newcomer) { 4 } else { 3 },
                    announce.clone(),
                );
                assert!(!lock(&receiver.node.parity.active).contains_key(&id));
                if matches!(case, Invalid(ROOTS)) {
                    time::sleep(Duration::from_millis(600)).await;
                }
            }
            Stall | EarlyMiner => {}
        }
        inject(1, replay);
        let replay = data.recv().await.unwrap();
        assert_eq!(replay, roots);
        inject(1, replay);
        let replay = metadata.recv().await.unwrap();
        assert_eq!(replay, meta);
        inject(1, replay);
        inject(1, seed);
        wait_until("verified after retrying the miner", || {
            verifier.seen() == [id]
        })
        .await;
    })
    .await
    .unwrap();
    shutdown.cancel();
}

/// A peer that pauses the data stream can still read metadata and request a
/// missing block on control. Exercise the actual service over all three streams.
#[cfg(not(zakura_sim))]
#[tokio::test]
async fn paused_data_allows_metadata_and_control_over_quic() -> Result<(), crate::BoxError> {
    use crate::zakura::{
        bpv1::{
            test_support::{build_large_v6_tx, solved_block_of},
            wire::BPV1_STREAMS,
        },
        testkit::{
            await_until, stream_conformance::RawLayoutPeer, LocalEndpointFactory, TEST_NET_TIMEOUT,
        },
        ServiceRegistry, ZakuraHandshakeConfig, ZakuraLocalLimits, ZakuraProtocolHandler,
        ZakuraSupervisorHandle,
    };
    use zakura_chain::parameters::Network;

    let mut limits = ZakuraLocalLimits::from_config(&crate::Config::default());
    let shutdown = CancellationToken::new();
    let endpoint = LocalEndpointFactory::with_limits(&limits)
        .endpoint(901)
        .await?;
    let local = endpoint.local_id();
    let (service, miner) = start(
        Profile::W2,
        regtest_nu7(),
        local,
        Bpv1Ports::default(),
        &shutdown,
    );
    let handler = ZakuraProtocolHandler::new_with_registry(
        ZakuraSupervisorHandle::new(16),
        Network::Mainnet,
        ZakuraHandshakeConfig::for_network(&Network::Mainnet),
        limits.clone(),
        Arc::new(ServiceRegistry::new(vec![service])?),
    )
    .with_local_node_id(local);
    endpoint.serve(handler)?;
    limits.quic.stream_receive_window_bytes = 256 * 1024;
    let mut raw = RawLayoutPeer::connect(
        LocalEndpointFactory::node_addr(&endpoint).await,
        &limits,
        902,
        BPV1_STREAMS[0].capability,
    )
    .await?;
    raw.open_layout(&BPV1_STREAMS).await?;
    await_until("v6 peer", TEST_NET_TIMEOUT, || miner.live_sessions() == 1).await?;
    let height = Height(20);
    let block = solved_block_of(
        &miner,
        height,
        (1..=16)
            .map(|i| build_large_v6_tx(height, i, 61_000))
            .collect(),
    );
    assert!(miner.publish_solved_block(&block, height.0));
    let metadata = raw.recv(2).await?;
    assert_eq!(&metadata.payload[..32], &block.hash().0);
    assert_eq!(metadata.payload[32], META);
    let missing = block::Hash([17; 32]);
    raw.send(0, &frame(missing, OFFER, &[])).await?;
    let fetch = loop {
        let control = raw.recv(0).await?;
        if control.payload[32] == FETCH {
            break control;
        }
    };
    assert_eq!(fetch, frame(missing, FETCH, &[]));
    for kind in [ANNOUNCE, ROOTS, SYMBOLS] {
        let data = raw.recv(1).await?;
        assert_eq!(&data.payload[..32], &block.hash().0);
        assert_eq!(data.payload[32], kind);
    }
    raw.shutdown().await;
    shutdown.cancel();
    Ok(())
}

use super::*;
use crate::zakura::header_sync::scheduler::peer_work::{
    HEADER_CHUNK_BUDGET_CAPACITY_V1, MAX_HEADER_CHUNK_RESERVATION_V1,
};

#[test]
fn early_checkpoint_prefix_preserves_minimum_work_and_exact_branch_scope() {
    let (reactor, _actions, mut snapshot, peer, _source, _owner) = peer_violation_fixture();
    let mut active = reactor.peer_work_queue.active(&peer).unwrap().clone();
    let entry = active.entries[0].clone();
    for (count, expected) in [(1, false), (250, false), (400, false), (401, true)] {
        active.entries = vec![entry.clone(); count];
        assert_eq!(
            HeaderSyncReactor::should_prepare_checkpoint_prefix(&snapshot, &active),
            expected
        );
    }
    snapshot.frontiers.header_best.height = block::Height(401);
    active.common_ancestor = Some(snapshot.frontiers.header_best);
    assert!(
        HeaderSyncReactor::should_prepare_checkpoint_prefix(&snapshot, &active),
        "a completed batch replenishes the backlog before it drains"
    );
    snapshot.frontiers.verified_best.height = block::Height(1);
    assert!(HeaderSyncReactor::should_prepare_checkpoint_prefix(
        &snapshot, &active
    ));
    active.common_ancestor = Some(snapshot.frontiers.finalized);
    assert!(
        !HeaderSyncReactor::should_prepare_checkpoint_prefix(&snapshot, &active),
        "a competing branch cannot use the selected-extension shortcut"
    );
    active.common_ancestor = Some(snapshot.frontiers.header_best);
    snapshot.mode = zakura_header_chain::EngineMode::HeadersOnly;
    assert!(!HeaderSyncReactor::should_prepare_checkpoint_prefix(
        &snapshot, &active
    ));
    snapshot.mode = zakura_header_chain::EngineMode::Integrated;
    active.purpose = HeaderTargetPurpose::SelectedAuxiliaryRepair {
        selected_target: snapshot.frontiers.header_best,
        repair_generation: 0,
    };
    assert!(
        !HeaderSyncReactor::should_prepare_checkpoint_prefix(&snapshot, &active),
        "auxiliary repair must complete its exact owned range"
    );
}

#[test]
fn requester_prepares_checkpoint_sized_extension_before_the_chunk_budget_fills() {
    let (mut reactor, mut actions, mut snapshot, peer, _source, owner) = peer_violation_fixture();
    snapshot.frontiers.header_best.height = block::Height(3_599);
    snapshot.frontiers.verified_best.height = block::Height(400);
    reactor.committed_snapshot = Some(snapshot.clone());
    let active = reactor.peer_work_queue.active_mut(&peer).unwrap();
    active.phase = HeaderTargetPhase::Receiving;
    active.common_ancestor = Some(snapshot.frontiers.header_best);
    active.entries.clear();
    active.target.status.selected_tip_height = block::Height(10_000);
    active.max_header_count = 250;
    let mut parent = snapshot.frontiers.header_best.hash;
    let mut entries = Vec::new();
    for index in 0..500 {
        let mut header = *regtest_genesis_block().header;
        header.previous_block_hash = parent;
        header.time += chrono::Duration::seconds(index + 1);
        parent = header.hash();
        entries.push(HeaderEntry {
            header: Arc::new(header),
            body_size: 0,
            tree_aux: None,
        });
    }
    let response_entries = entries.split_off(250);
    active.entries = entries;
    let staged_tip = active.staged_tip().unwrap();
    reactor
        .peer_work_queue
        .set_capacity_for_test(&peer, 250, 250);
    reactor.deliver_page(
        peer.clone(),
        owner.session_id(),
        Headers {
            subscription_id: owner.request_id().get(),
            initial_target_tip_hash: owner.header_authority().branch.target_tip_hash,
            common_ancestor_height: staged_tip.height,
            common_ancestor_hash: staged_tip.hash,
            reaches_initial_target: false,
            tree_aux_schema: AuxSchema::None,
            entries: response_entries,
        },
    );
    let HeaderPortOperation::PrepareHeaderTarget {
        entries,
        owner: prefix_owner,
        target,
        completion,
        ..
    } = actions
        .try_recv()
        .expect("two full response pages unblock checkpoint validation")
    else {
        panic!("the prefix must still pass normal header preparation");
    };
    assert_eq!(entries.len(), 500);
    assert_eq!(target.height, block::Height(4_099));
    assert_eq!(
        prefix_owner.header_authority().branch.target_tip_hash,
        target.hash
    );
    assert_eq!(
        completion,
        zakura_header_chain::TargetCompletion::TargetPrefix {
            common_ancestor: snapshot.frontiers.header_best,
        }
    );
    assert_eq!(reactor.peer_work_queue.chunk_budget_usage(), (0, 500));
    assert!(matches!(
        reactor.peer_work_queue.active(&peer).unwrap().phase,
        HeaderTargetPhase::Preparing
    ));
    assert!(actions.try_recv().is_err());
}

#[test]
fn requester_admits_its_owned_prefix_when_the_chunk_budget_is_exhausted() {
    let (mut reactor, mut actions, snapshot, peer, _source, owner) = peer_violation_fixture();
    let active = reactor
        .peer_work_queue
        .active_mut(&peer)
        .expect("the fixture has active work");
    let entry = active.entries[0].clone();
    active.phase = HeaderTargetPhase::Receiving;
    active.common_ancestor = Some(snapshot.frontiers.finalized);
    active.entries = vec![entry; HEADER_CHUNK_BUDGET_CAPACITY_V1 - 1];
    active.max_header_count = 1;
    let staged_tip = active
        .staged_tip()
        .expect("the bounded staged fixture has an inferred tip");
    let mut next_header = *regtest_genesis_block().header;
    next_header.previous_block_hash = staged_tip.hash;
    let next_entry = HeaderEntry {
        header: Arc::new(next_header),
        body_size: 0,
        tree_aux: None,
    };
    reactor
        .peer_work_queue
        .set_capacity_for_test(&peer, HEADER_CHUNK_BUDGET_CAPACITY_V1 - 1, 1);

    reactor.deliver_page(
        peer.clone(),
        owner.session_id(),
        Headers {
            subscription_id: owner.request_id().get(),
            initial_target_tip_hash: owner.header_authority().branch.target_tip_hash,
            common_ancestor_height: staged_tip.height,
            common_ancestor_hash: staged_tip.hash,
            reaches_initial_target: false,
            tree_aux_schema: AuxSchema::None,
            entries: vec![next_entry],
        },
    );

    let HeaderPortOperation::PrepareHeaderTarget {
        owner: prefix_owner,
        common_ancestor,
        target,
        completion,
        entries,
        ..
    } = actions
        .try_recv()
        .expect("the exhausted chunk budget prepares its owned prefix")
    else {
        panic!("the exhausted chunk budget must prepare a header target");
    };
    assert_eq!(common_ancestor, snapshot.frontiers.finalized);
    assert_eq!(entries.len(), HEADER_CHUNK_BUDGET_CAPACITY_V1);
    assert_eq!(
        target.height,
        block::Height(
            u32::try_from(HEADER_CHUNK_BUDGET_CAPACITY_V1)
                .expect("the owned header budget fits in a height")
        )
    );
    assert_eq!(
        prefix_owner.header_authority().branch.target_tip_hash,
        target.hash
    );
    assert_ne!(target.hash, owner.header_authority().branch.target_tip_hash);
    assert_eq!(
        completion,
        zakura_header_chain::TargetCompletion::TargetPrefix { common_ancestor }
    );
    assert!(matches!(
        reactor
            .peer_work_queue
            .active(&peer)
            .map(|active| active.phase),
        Some(HeaderTargetPhase::Preparing)
    ));
    assert!(
        reactor
            .peer_work_queue
            .active(&peer)
            .expect("preparation retains the active capacity owner")
            .entries
            .is_empty(),
        "staged entries move into preparation instead of remaining cloned"
    );
    assert_eq!(
        reactor.peer_work_queue.owned_header_count(&peer),
        HEADER_CHUNK_BUDGET_CAPACITY_V1,
        "moving entries does not release their RAII capacity before admission"
    );
    assert!(
        actions.try_recv().is_err(),
        "prefix preparation replaces the overflowing continuation request"
    );
}

#[test]
fn requester_admits_prefix_at_durable_graph_headroom_before_chunk_budget_is_full() {
    let (mut reactor, mut actions, snapshot, peer, _source, owner) = peer_violation_fixture();
    let durable_prefix_count = 2usize;
    let max_nodes = u32::try_from(zakura_header_chain::MAX_NON_FINALIZED_NODES_V1)
        .expect("the v1 retained-node limit fits a block height");
    reactor
        .committed_snapshot
        .as_mut()
        .expect("the fixture has a committed snapshot")
        .frontiers
        .header_best
        .height = block::Height(
        snapshot
            .frontiers
            .finalized
            .height
            .0
            .checked_add(max_nodes)
            .and_then(|height| {
                height.checked_sub(
                    u32::try_from(durable_prefix_count)
                        .expect("the fixture prefix count fits a block height"),
                )
            })
            .expect("the fixture divergence fits a block height"),
    );

    let active = reactor
        .peer_work_queue
        .active_mut(&peer)
        .expect("the fixture has active work");
    let entry = active.entries[0].clone();
    active.phase = HeaderTargetPhase::Receiving;
    active.common_ancestor = Some(snapshot.frontiers.finalized);
    active.entries = vec![entry];
    active.max_header_count = MAX_HS_RANGE;
    let staged_tip = active
        .staged_tip()
        .expect("the staged fixture has an inferred tip");
    let mut next_header = *regtest_genesis_block().header;
    next_header.previous_block_hash = staged_tip.hash;
    let next_entry = HeaderEntry {
        header: Arc::new(next_header),
        body_size: 0,
        tree_aux: None,
    };
    reactor.peer_work_queue.set_capacity_for_test(&peer, 1, 1);

    reactor.deliver_page(
        peer.clone(),
        owner.session_id(),
        Headers {
            subscription_id: owner.request_id().get(),
            initial_target_tip_hash: owner.header_authority().branch.target_tip_hash,
            common_ancestor_height: staged_tip.height,
            common_ancestor_hash: staged_tip.hash,
            reaches_initial_target: false,
            tree_aux_schema: AuxSchema::None,
            entries: vec![next_entry],
        },
    );

    let HeaderPortOperation::PrepareHeaderTarget {
        completion,
        entries,
        ..
    } = actions
        .try_recv()
        .expect("durable graph headroom seals the admissible prefix")
    else {
        panic!("durable graph headroom must prepare a header target");
    };
    assert_eq!(entries.len(), durable_prefix_count);
    assert!(matches!(
        completion,
        zakura_header_chain::TargetCompletion::TargetPrefix { .. }
    ));
    assert_eq!(
        reactor.peer_work_queue.chunk_budget_usage(),
        (0, durable_prefix_count),
        "the prefix seals before exhausting the independent in-memory chunk budget"
    );
    assert!(actions.try_recv().is_err());
}

#[test]
fn durable_prefix_headroom_accounts_for_staged_headers_at_exact_limits() {
    let anchor =
        zakura_header_chain::Frontier::new(block::Height(10), regtest_genesis_block().hash());
    let mut snapshot = committed_snapshot(anchor);
    let max_nodes = u32::try_from(zakura_header_chain::MAX_NON_FINALIZED_NODES_V1)
        .expect("the v1 retained-node limit fits a block height");

    assert_eq!(
        HeaderSyncReactor::durable_header_prefix_remaining(&snapshot, 0),
        max_nodes
    );
    snapshot.frontiers.header_best.height = block::Height(
        anchor
            .height
            .0
            .checked_add(max_nodes)
            .and_then(|height| height.checked_sub(2))
            .expect("the exact-bound fixture fits a block height"),
    );
    assert_eq!(
        HeaderSyncReactor::durable_header_prefix_remaining(&snapshot, 0),
        2
    );
    assert_eq!(
        HeaderSyncReactor::durable_header_prefix_remaining(&snapshot, 1),
        1
    );
    assert_eq!(
        HeaderSyncReactor::durable_header_prefix_remaining(&snapshot, 2),
        0
    );
    assert_eq!(
        HeaderSyncReactor::durable_header_prefix_remaining(&snapshot, 3),
        0,
        "overfull fixtures fail closed instead of wrapping headroom"
    );
}

#[test]
fn integrated_request_headroom_refills_one_checkpoint_below_capacity() {
    let anchor =
        zakura_header_chain::Frontier::new(block::Height(10), regtest_genesis_block().hash());
    let mut snapshot = committed_snapshot(anchor);
    let remote_tip = block::Height(20_000);
    let batch =
        u32::try_from(zakura_chain::parameters::checkpoint::constants::MAX_CHECKPOINT_HEIGHT_GAP)
            .unwrap()
            + 1;

    for (lead, expected) in [
        (0, MAX_HS_RANGE),
        (MAX_HS_RANGE + 1, 0),
        (MAX_HS_RANGE, 0),
        (MAX_HS_RANGE - 1, 0),
        (MAX_HS_RANGE - batch + 1, 0),
        (MAX_HS_RANGE - batch, batch),
        (MAX_HS_RANGE - batch - 1, batch + 1),
        (2_001, MAX_HS_RANGE - 2_001),
    ] {
        snapshot.frontiers.header_best.height = block::Height(anchor.height.0 + lead);
        assert_eq!(
            HeaderSyncReactor::request_header_prefix_remaining(&snapshot, 0, remote_tip),
            expected,
            "header lead {lead} must respect the refill and capacity boundaries"
        );
    }

    snapshot.frontiers.header_best.height = block::Height(anchor.height.0 + MAX_HS_RANGE - 1);
    assert_eq!(
        HeaderSyncReactor::request_header_prefix_remaining(
            &snapshot,
            0,
            block::Height(snapshot.frontiers.header_best.height.0 + 1),
        ),
        1,
        "a final partial target must not wait for a complete refill batch"
    );

    snapshot.frontiers.header_best.height = block::Height(anchor.height.0 + MAX_HS_RANGE - batch);
    for claimed in [0, 1, batch - 1, batch, batch + 1] {
        assert_eq!(
            HeaderSyncReactor::request_header_prefix_remaining(
                &snapshot,
                usize::try_from(claimed).unwrap(),
                remote_tip,
            ),
            batch.saturating_sub(claimed),
            "all reserved and staged headers consume shared window credits"
        );
    }
}

#[test]
fn completed_refill_does_not_chase_credits_returned_during_download() {
    let (reactor, _actions, mut snapshot, peer, _source, _owner) = peer_violation_fixture();
    let mut active = reactor.peer_work_queue.active(&peer).unwrap().clone();
    let entry = active.entries[0].clone();
    snapshot.frontiers.header_best.height = block::Height(3_599);
    active.common_ancestor = Some(snapshot.frontiers.header_best);
    let batch = zakura_chain::parameters::checkpoint::constants::MAX_CHECKPOINT_HEIGHT_GAP + 1;
    for progress in [0, 1, 200, 400, 800] {
        snapshot.frontiers.verified_best.height = block::Height(progress);
        active.entries = vec![entry.clone(); batch - 1];
        assert!(!HeaderSyncReactor::should_prepare_checkpoint_prefix(
            &snapshot, &active
        ));
        active.entries.push(entry.clone());
        assert!(HeaderSyncReactor::should_prepare_checkpoint_prefix(
            &snapshot, &active
        ));
    }
}

#[tokio::test]
async fn requester_shares_durable_graph_headroom_across_wire_requests() {
    let shutdown = CancellationToken::new();
    let mut startup = startup(shutdown.clone());
    let anchor = zakura_header_chain::Frontier::new(startup.anchor.0, startup.anchor.1);
    let mut snapshot = committed_snapshot(anchor);
    let durable_prefix_count = 2_u32;
    let max_nodes = u32::try_from(zakura_header_chain::MAX_NON_FINALIZED_NODES_V1)
        .expect("the v1 retained-node limit fits a block height");
    snapshot.frontiers.header_best = zakura_header_chain::Frontier::new(
        block::Height(
            anchor
                .height
                .0
                .checked_add(max_nodes)
                .and_then(|height| height.checked_sub(durable_prefix_count))
                .expect("the wire fixture divergence fits a block height"),
        ),
        block::Hash([0x51; 32]),
    );
    snapshot.frontiers.verified_best = snapshot.frontiers.header_best;
    let (_snapshots_tx, snapshots_rx) = watch::channel(Some(snapshot.clone()));
    startup.committed_snapshots = Some(snapshots_rx);
    let (handle, mut actions, task) =
        spawn_header_sync_reactor(startup).expect("the requester fixture starts");

    let (send, mut outbound) = framed_channel(8);
    let peer = peer();
    let session = PeerSession::from_parts(peer.clone(), send, CancellationToken::new());
    handle
        .send(Event::PeerConnected(session.clone()))
        .await
        .expect("the peer connects");
    let _initial_status = outbound.recv().await.expect("initial status is sent");

    let target = block::Hash([0x52; 32]);
    let remote_status = Status {
        work_anchor_height: anchor.height,
        work_anchor_hash: anchor.hash,
        selected_tip_height: block::Height(
            snapshot
                .frontiers
                .header_best
                .height
                .0
                .checked_add(100)
                .expect("the remote target height fits a block height"),
        ),
        selected_tip_hash: target,
        suffix_cumulative_work: zakura_chain::work::difficulty::U256::from(2_u8),
        oldest_retained_height: anchor.height,
        max_headers_per_response: u32::MAX,
        max_subscriptions: 1,
        max_message_bytes: 2_000_000,
        tree_aux_schema_mask: 0,
    };
    handle
        .send(Event::Status {
            peer: peer.clone(),
            session_id: 0,
            status: remote_status.clone(),
        })
        .await
        .expect("the target status reaches the reactor");
    let scope = match next_action(&mut actions).await {
        HeaderPortOperation::QueryHeaderLocator {
            target_tip_hash,
            scope,
            ..
        } if target_tip_hash == target => scope,
        other => panic!("expected locator query for target, got {other:?}"),
    };
    handle
        .send(Event::HeaderLocatorReady {
            peer: peer.clone(),
            session_id: 0,
            target_tip_hash: target,
            scope,
            locator: Some(zakura_header_chain::HeaderLocator::for_continuation(
                snapshot.frontiers.header_best,
            )),
        })
        .await
        .expect("the locator reaches the reactor");
    let open = update(outbound.recv().await.expect("Open is sent"));
    assert_eq!(open.added_credit.objects, durable_prefix_count);

    let (second_send, mut second_outbound) = framed_channel(8);
    let second_peer =
        ZakuraPeerId::new(vec![0x72; 32]).expect("the second peer ID has the required length");
    handle
        .send(Event::PeerConnected(PeerSession::from_parts(
            second_peer.clone(),
            second_send,
            CancellationToken::new(),
        )))
        .await
        .expect("the second peer connects");
    let _second_status = second_outbound
        .recv()
        .await
        .expect("the second peer receives initial status");
    let second_target = block::Hash([0x53; 32]);
    let mut second_remote_status = remote_status;
    second_remote_status.selected_tip_hash = second_target;
    handle
        .send(Event::Status {
            peer: second_peer.clone(),
            session_id: 0,
            status: second_remote_status,
        })
        .await
        .expect("the second target status reaches the reactor");
    assert!(
        time::timeout(std::time::Duration::from_millis(20), actions.recv())
            .await
            .is_err(),
        "the first request's durable reservation leaves no headroom for a second locator read"
    );
    assert!(
        second_outbound.try_recv().is_err(),
        "the first request's durable reservation prevents a duplicate wire request"
    );

    // Two one-header pages spend the Open's credit, which reaches the shared
    // headroom, so the requester prepares its prefix instead of granting more.
    let mut parent = snapshot.frontiers.header_best;
    for second in 1..=2 {
        let mut header = *regtest_genesis_block().header;
        header.previous_block_hash = parent.hash;
        header.time += chrono::Duration::seconds(second);
        let header = Arc::new(header);
        handle
            .send(page_event(
                &session,
                Headers {
                    subscription_id: open.subscription_id,
                    initial_target_tip_hash: target,
                    common_ancestor_height: parent.height,
                    common_ancestor_hash: parent.hash,
                    reaches_initial_target: false,
                    tree_aux_schema: AuxSchema::None,
                    entries: vec![HeaderEntry {
                        header: header.clone(),
                        body_size: 0,
                        tree_aux: None,
                    }],
                },
            ))
            .await
            .expect("the page reaches the reactor");
        parent = zakura_header_chain::Frontier::new(
            parent.height.next().expect("the fixture height fits"),
            header.hash(),
        );
    }
    let HeaderPortOperation::PrepareHeaderTarget {
        entries, target, ..
    } = next_action(&mut actions).await
    else {
        panic!("the spent credit prepares the durable prefix");
    };
    assert_eq!(entries.len(), 2);
    assert_eq!(target, parent);
    assert!(
        outbound.try_recv().is_err(),
        "the prepared prefix needs no Grant"
    );

    shutdown.cancel();
    task.await.expect("the reactor exits cleanly");
}

#[tokio::test]
async fn stale_locator_completion_cannot_rebase_onto_a_new_generation() {
    let shutdown = CancellationToken::new();
    let mut startup = startup(shutdown.clone());
    let anchor = zakura_header_chain::Frontier::new(startup.anchor.0, startup.anchor.1);
    let initial = committed_snapshot(anchor);
    let (snapshots_tx, snapshots_rx) = watch::channel(Some(initial.clone()));
    startup.committed_snapshots = Some(snapshots_rx);
    let (handle, mut actions, task) =
        spawn_header_sync_reactor(startup).expect("the requester fixture starts");

    let (send, mut outbound) = framed_channel(8);
    let peer = peer();
    handle
        .send(Event::PeerConnected(PeerSession::from_parts(
            peer.clone(),
            send,
            CancellationToken::new(),
        )))
        .await
        .expect("the peer connects");
    let _initial_status = outbound.recv().await.expect("initial status is sent");

    let target = block::Hash([0x52; 32]);
    let remote_status = Status {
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
    };
    handle
        .send(Event::Status {
            peer: peer.clone(),
            session_id: 0,
            status: remote_status.clone(),
        })
        .await
        .expect("the target status reaches the reactor");
    let stale_scope = match next_action(&mut actions).await {
        HeaderPortOperation::QueryHeaderLocator {
            target_tip_hash,
            scope,
            ..
        } if target_tip_hash == target => scope,
        other => panic!("expected locator query for target, got {other:?}"),
    };

    let mut advanced = initial;
    advanced.state_version = advanced
        .state_version
        .checked_next()
        .expect("the fixture state version has a successor");
    advanced.header_generation = advanced
        .header_generation
        .checked_next()
        .expect("the fixture header generation has a successor");
    snapshots_tx
        .send(Some(advanced))
        .expect("the snapshot receiver remains live");

    let fresh_scope = match next_action(&mut actions).await {
        HeaderPortOperation::QueryHeaderLocator {
            target_tip_hash,
            scope,
            ..
        } if target_tip_hash == target => scope,
        other => panic!("expected refreshed locator query for target, got {other:?}"),
    };

    handle
        .send(Event::HeaderLocatorReady {
            peer: peer.clone(),
            session_id: 0,
            target_tip_hash: target,
            scope: stale_scope,
            locator: Some(zakura_header_chain::HeaderLocator::for_continuation(anchor)),
        })
        .await
        .expect("the delayed locator reaches the reactor");
    assert!(
        time::timeout(std::time::Duration::from_millis(20), outbound.recv())
            .await
            .is_err(),
        "a stale locator cannot open a subscription under the new generation"
    );
    assert!(
        time::timeout(std::time::Duration::from_millis(20), actions.recv())
            .await
            .is_err(),
        "retiring a stale locator has no punishment or follow-on action"
    );

    assert_ne!(fresh_scope, stale_scope);
    handle
        .send(Event::HeaderLocatorReady {
            peer,
            session_id: 0,
            target_tip_hash: target,
            scope: fresh_scope,
            locator: Some(zakura_header_chain::HeaderLocator::for_continuation(anchor)),
        })
        .await
        .expect("the current locator reaches the reactor");
    assert_eq!(
        update(outbound.recv().await.expect("Open is sent")).operation,
        v9::Operation::Open
    );

    shutdown.cancel();
    task.await.expect("the reactor exits cleanly");
}

#[tokio::test]
async fn requester_stages_all_pages_before_one_exact_admission() {
    let shutdown = CancellationToken::new();
    let mut startup = startup(shutdown.clone());
    let network = startup.network.clone();
    let anchor = zakura_header_chain::Frontier::new(startup.anchor.0, startup.anchor.1);
    let (snapshots_tx, snapshots_rx) = watch::channel(Some(committed_snapshot(anchor)));
    startup.committed_snapshots = Some(snapshots_rx);
    let (handle, mut actions, task) =
        spawn_header_sync_reactor(startup).expect("the requester fixture starts");
    let (send, mut outbound) = framed_channel(8);
    let peer = peer();
    let session = PeerSession::from_parts(peer.clone(), send, CancellationToken::new());
    handle
        .send(Event::PeerConnected(session.clone()))
        .await
        .expect("the peer connects");
    decode_status(outbound.recv().await.expect("initial status is sent"));

    let mut first_header = *regtest_genesis_block().header;
    first_header.previous_block_hash = anchor.hash;
    first_header.time += chrono::Duration::seconds(1);
    let first_header = Arc::new(first_header);
    let first = zakura_header_chain::Frontier::new(block::Height(1), first_header.hash());
    let mut second_header = *regtest_genesis_block().header;
    second_header.previous_block_hash = first.hash;
    second_header.time += chrono::Duration::seconds(2);
    let second_header = Arc::new(second_header);
    let target = zakura_header_chain::Frontier::new(block::Height(2), second_header.hash());
    let remote_status = Status {
        work_anchor_height: anchor.height,
        work_anchor_hash: anchor.hash,
        selected_tip_height: target.height,
        selected_tip_hash: target.hash,
        suffix_cumulative_work: zakura_chain::work::difficulty::U256::from(2_u8),
        oldest_retained_height: anchor.height,
        max_headers_per_response: u32::MAX,
        max_subscriptions: 1,
        max_message_bytes: 2_000_000,
        tree_aux_schema_mask: 0,
    };
    handle
        .send(Event::Status {
            peer: peer.clone(),
            session_id: 0,
            status: remote_status.clone(),
        })
        .await
        .expect("the target status reaches the reactor");
    let scope = match next_action(&mut actions).await {
        HeaderPortOperation::QueryHeaderLocator {
            target_tip_hash,
            scope,
            ..
        } if target_tip_hash == target.hash => scope,
        other => panic!("expected locator query for target, got {other:?}"),
    };
    handle
        .send(Event::HeaderLocatorReady {
            peer: peer.clone(),
            session_id: 0,
            target_tip_hash: target.hash,
            scope,
            locator: Some(zakura_header_chain::HeaderLocator::for_continuation(anchor)),
        })
        .await
        .expect("the locator reaches the reactor");
    let first_request = update(outbound.recv().await.expect("Open is sent"));
    assert_eq!(
        first_request.added_credit.objects,
        u32::try_from(MAX_HEADER_CHUNK_RESERVATION_V1)
            .expect("the fair reservation fits on the wire")
    );
    // The first page leaves credit for the rest, so no Grant follows it.
    handle
        .send(page_event(
            &session,
            Headers {
                subscription_id: first_request.subscription_id,
                initial_target_tip_hash: target.hash,
                common_ancestor_height: anchor.height,
                common_ancestor_hash: anchor.hash,
                reaches_initial_target: false,
                tree_aux_schema: AuxSchema::None,
                entries: vec![HeaderEntry {
                    header: first_header.clone(),
                    body_size: 0,
                    tree_aux: None,
                }],
            },
        ))
        .await
        .expect("the first page reaches the reactor");
    handle
        .send(page_event(
            &session,
            Headers {
                subscription_id: first_request.subscription_id,
                initial_target_tip_hash: target.hash,
                common_ancestor_height: first.height,
                common_ancestor_hash: first.hash,
                reaches_initial_target: true,
                tree_aux_schema: AuxSchema::None,
                entries: vec![HeaderEntry {
                    header: second_header,
                    body_size: 0,
                    tree_aux: None,
                }],
            },
        ))
        .await
        .expect("the target page reaches the reactor");
    let HeaderPortOperation::PrepareHeaderTarget {
        source,
        owner,
        common_ancestor,
        target: admitted_target,
        entries,
        ..
    } = next_action(&mut actions).await
    else {
        panic!("the complete target must produce one admission action");
    };
    assert_eq!(
        update(outbound.recv().await.expect("Close is sent")).operation,
        v9::Operation::Close,
        "reaching the target closes the subscription instead of following the tip"
    );
    assert_eq!(common_ancestor, anchor);
    assert_eq!(admitted_target, target);
    assert_eq!(entries.len(), 2);
    assert_eq!(owner.request_id().get(), first_request.subscription_id);
    let anchor_header = regtest_genesis_block().header.clone();
    let lease = zakura_header_chain::ValidationLease::new(
        anchor,
        vec![zakura_header_chain::HeaderContextFact {
            frontier: anchor,
            header: anchor_header,
        }],
        network.clone(),
        [9; 32],
    );
    let rules = zakura_header_chain::HeaderRules::for_validation_lease(&lease)
        .expect("the authenticated regtest policy is valid");
    let headers: Vec<_> = entries.iter().map(|entry| entry.header.clone()).collect();
    let batch = zakura_header_chain::prepare_headers(
        zakura_header_chain::HeaderBatchInput::new(&headers),
        lease.parent(),
        &rules,
        &zakura_header_chain::SystemClock,
    )
    .expect("the requester fixture headers prepare");
    let insert = zakura_header_chain::InsertHeaders {
        owner,
        source,
        parent_hash: anchor.hash,
        target_tip_hash: target.hash,
        completion: zakura_header_chain::TargetCompletion::TargetComplete {
            common_ancestor: anchor,
        },
        batch,
        aux: Vec::new(),
    };
    let adapter_key = zakura_node_services::header_chain::AdapterKey::new();
    let foreign_key = zakura_node_services::header_chain::AdapterKey::new();
    let sealed = zakura_node_services::header_chain::PreparedHeaderTarget::from_insert(
        &adapter_key,
        Box::new(insert.clone()),
    );
    assert!(
        sealed.into_insert(&foreign_key).is_err(),
        "a different port instance cannot unseal and rebind a prepared target"
    );
    let exact_owner = owner
        .header_owner()
        .expect("the fixture is ordinary header work");
    let stale_owner: zakura_header_chain::HeaderSyncWorkOwner =
        zakura_header_chain::HeaderWorkOwner {
            session_id: exact_owner.session_id.saturating_add(1),
            ..exact_owner
        }
        .into();
    let mut stale_insert = insert.clone();
    stale_insert.owner = stale_owner;
    handle
        .send(Event::HeaderTargetPrepared {
            peer: peer.clone(),
            source,
            owner: stale_owner,
            result: HeaderTargetPreparationResult::Prepared(
                zakura_node_services::header_chain::PreparedHeaderTarget::from_insert(
                    &adapter_key,
                    Box::new(stale_insert),
                ),
            ),
        })
        .await
        .expect("the stale preparation reaches the completion gate");
    assert!(
        time::timeout(std::time::Duration::from_millis(20), actions.recv())
            .await
            .is_err(),
        "a stale preparation has no state-call or peer-score action"
    );
    let mut mismatched_insert = insert.clone();
    mismatched_insert.source = zakura_header_chain::SourceId::from_digest([7; 32]);
    handle
        .send(Event::HeaderTargetPrepared {
            peer: peer.clone(),
            source,
            owner,
            result: HeaderTargetPreparationResult::Prepared(
                zakura_node_services::header_chain::PreparedHeaderTarget::from_insert(
                    &adapter_key,
                    Box::new(mismatched_insert),
                ),
            ),
        })
        .await
        .expect("the contradictory sealed evidence reaches the reactor");
    assert!(
        time::timeout(std::time::Duration::from_millis(20), actions.recv())
            .await
            .is_err(),
        "contradictory sealed evidence has no state-call or peer-score action"
    );
    handle
        .send(Event::HeaderTargetPrepared {
            peer: peer.clone(),
            source,
            owner,
            result: HeaderTargetPreparationResult::Prepared(
                zakura_node_services::header_chain::PreparedHeaderTarget::from_insert(
                    &adapter_key,
                    Box::new(insert.clone()),
                ),
            ),
        })
        .await
        .expect("the preparation result reaches the reactor");
    let HeaderPortOperation::ApplyHeaderTarget {
        owner: actual_owner,
        target: actual_target,
        ..
    } = next_action(&mut actions).await
    else {
        panic!("the prepared target must produce one apply operation");
    };
    assert_eq!(actual_owner, owner);
    assert_eq!(
        *actual_target
            .into_insert(&adapter_key)
            .expect("the fixture adapter opens its own sealed target"),
        insert
    );
    handle
        .send(Event::HeaderTargetPrepared {
            peer: peer.clone(),
            source,
            owner,
            result: HeaderTargetPreparationResult::Prepared(
                zakura_node_services::header_chain::PreparedHeaderTarget::from_insert(
                    &adapter_key,
                    Box::new(insert.clone()),
                ),
            ),
        })
        .await
        .expect("the duplicate preparation reaches the reactor");
    assert!(
        time::timeout(std::time::Duration::from_millis(20), actions.recv())
            .await
            .is_err(),
        "a duplicate preparation cannot submit a second state call"
    );
    handle
        .send(Event::HeaderTargetAdmissionReady {
            peer: peer.clone(),
            source: zakura_header_chain::SourceId::from_digest([8; 32]),
            owner,
            result: HeaderTargetAdmissionResult::Failed(invalid_header_failure(source, owner)),
        })
        .await
        .expect("the wrong-source state result reaches the reactor");
    assert!(
        time::timeout(std::time::Duration::from_millis(20), actions.recv())
            .await
            .is_err(),
        "a wrong-source state result cannot score or retire current work"
    );
    handle
        .send(Event::HeaderTargetAdmissionReady {
            peer: peer.clone(),
            source,
            owner,
            result: HeaderTargetAdmissionResult::Applied,
        })
        .await
        .expect("the admission result reaches the reactor");
    let mut advisory_height_changed = remote_status;
    advisory_height_changed.selected_tip_height = block::Height(200);
    handle
        .send(Event::Status {
            peer,
            session_id: 0,
            status: advisory_height_changed,
        })
        .await
        .expect("the duplicate target with a changed advisory height reaches the reactor");
    assert!(
        time::timeout(std::time::Duration::from_millis(20), actions.recv())
            .await
            .is_err(),
        "exact target completion ignores a peer's changed advisory height"
    );

    drop(snapshots_tx);
    shutdown.cancel();
    task.await.expect("the reactor exits cleanly");
}

#[tokio::test]
async fn explicit_outcomes_are_nonpunitive_and_reschedule_after_status_refresh() {
    let shutdown = CancellationToken::new();
    let mut startup = startup(shutdown.clone());
    let anchor = zakura_header_chain::Frontier::new(startup.anchor.0, startup.anchor.1);
    let (_snapshots_tx, snapshots_rx) = watch::channel(Some(committed_snapshot(anchor)));
    startup.committed_snapshots = Some(snapshots_rx);
    let (handle, mut actions, task) =
        spawn_header_sync_reactor(startup).expect("the requester fixture starts");
    let (send, mut outbound) = framed_channel(16);
    let peer = peer();
    let session = PeerSession::from_parts(peer.clone(), send, CancellationToken::new());
    handle
        .send(Event::PeerConnected(session.clone()))
        .await
        .expect("the peer connects");
    let _initial_status = outbound.recv().await.expect("initial status is sent");

    let target = block::Hash([0x42; 32]);
    let remote_status = Status {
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
    };

    // `HistoryPruned` pauses or downgrades the peer instead; the
    // `aux_fallback` tests cover it. `NoLocatorIntersection` can refute the
    // target for the session; the refusal tests below cover it.
    for outcome in [
        HeadersOutcomeCode::TargetNotRetained,
        HeadersOutcomeCode::TargetNotSelected,
        HeadersOutcomeCode::SubscriptionSuperseded,
    ] {
        handle
            .send(Event::Status {
                peer: peer.clone(),
                session_id: 0,
                status: remote_status.clone(),
            })
            .await
            .expect("the refreshed status reaches the reactor");
        let scope = match next_action(&mut actions).await {
            HeaderPortOperation::QueryHeaderLocator {
                target_tip_hash,
                scope,
                ..
            } if target_tip_hash == target => scope,
            other => panic!("expected locator query for target, got {other:?}"),
        };
        handle
            .send(Event::HeaderLocatorReady {
                peer: peer.clone(),
                session_id: 0,
                target_tip_hash: target,
                scope,
                locator: Some(zakura_header_chain::HeaderLocator::for_continuation(anchor)),
            })
            .await
            .expect("the locator reaches the reactor");
        let open = update(outbound.recv().await.expect("Open is sent"));
        handle
            .send(outcome_event(
                &session,
                HeadersOutcome {
                    subscription_id: open.subscription_id,
                    initial_target_tip_hash: target,
                    outcome,
                },
            ))
            .await
            .expect("the explicit outcome reaches the reactor");
    }

    handle
        .send(Event::Status {
            peer,
            session_id: 0,
            status: remote_status,
        })
        .await
        .expect("the next bounded status refresh reaches the reactor");
    assert!(matches!(
        next_action(&mut actions).await,
        HeaderPortOperation::QueryHeaderLocator {
            target_tip_hash,
            ..
        } if target_tip_hash == target
    ));

    shutdown.cancel();
    task.await.expect("the reactor exits cleanly");
}

/// A reactor whose selected tip is its finalized anchor, with `peer()`
/// connected on session 0. Returns the reactor, its actions, the session's
/// outbound frames, and the anchor.
fn refusal_fixture() -> (
    HeaderSyncReactor,
    mpsc::Receiver<HeaderPortOperation>,
    crate::zakura::FramedRecv,
    zakura_header_chain::Frontier,
) {
    let mut startup = startup(CancellationToken::new());
    let anchor = zakura_header_chain::Frontier::new(startup.anchor.0, startup.anchor.1);
    let (_snapshots_tx, snapshots_rx) = watch::channel(Some(committed_snapshot(anchor)));
    startup.committed_snapshots = Some(snapshots_rx);
    let (_handle, actions, mut reactor) =
        build_header_sync_reactor(startup).expect("the refusal fixture starts");
    let (send, mut outbound) = framed_channel(16);
    reactor.handle_peer_connected(PeerSession::from_parts(
        peer(),
        send,
        CancellationToken::new(),
    ));
    outbound.try_recv().expect("the initial status is sent");
    (reactor, actions, outbound, anchor)
}

/// A `Status` above `anchor` that advertises `tip`.
fn tip_status(anchor: zakura_header_chain::Frontier, tip: block::Hash) -> Status {
    Status {
        work_anchor_height: anchor.height,
        work_anchor_hash: anchor.hash,
        selected_tip_height: block::Height(2),
        selected_tip_hash: tip,
        suffix_cumulative_work: zakura_chain::work::difficulty::U256::from(2_u8),
        oldest_retained_height: anchor.height,
        max_headers_per_response: 1,
        max_subscriptions: 1,
        max_message_bytes: 2_000_000,
        tree_aux_schema_mask: 0,
    }
}

/// Deliver `status` from `peer()`'s session `session_id`. Return the `Open`
/// that the reactor sends with `locator`, or `None` when it stages nothing.
fn offer(
    reactor: &mut HeaderSyncReactor,
    actions: &mut mpsc::Receiver<HeaderPortOperation>,
    outbound: &mut crate::zakura::FramedRecv,
    session_id: u64,
    status: Status,
    locator: &zakura_header_chain::HeaderLocator,
) -> Option<v9::SubscribeHeaders> {
    let target = status.selected_tip_hash;
    reactor.handle_event(Event::Status {
        peer: peer(),
        session_id,
        status,
    });
    let scope = match actions.try_recv() {
        Ok(HeaderPortOperation::QueryHeaderLocator {
            target_tip_hash,
            scope,
            ..
        }) if target_tip_hash == target => scope,
        Ok(other) => panic!("expected a locator query for the target, got {other:?}"),
        Err(_) => {
            assert!(
                outbound.try_recv().is_err(),
                "an unstaged status sends nothing"
            );
            return None;
        }
    };
    reactor.handle_event(Event::HeaderLocatorReady {
        peer: peer(),
        session_id,
        target_tip_hash: target,
        scope,
        locator: Some(locator.clone()),
    });
    Some(update(
        outbound.try_recv().expect("the locator starts an `Open`"),
    ))
}

/// End `open` on `peer()`'s session `session_id` with `NoLocatorIntersection`.
fn refuse(reactor: &mut HeaderSyncReactor, session_id: u64, open: &v9::SubscribeHeaders) {
    reactor.deliver_outcome(
        peer(),
        session_id,
        HeadersOutcome {
            subscription_id: open.subscription_id,
            initial_target_tip_hash: open.initial_target_tip_hash,
            outcome: HeadersOutcomeCode::NoLocatorIntersection,
        },
    );
}

/// `NoLocatorIntersection` for a locator that held the finalized anchor proves
/// that the anchor is not an ancestor of the target. The session never opens
/// that target again, whatever work anchor or limits a later `Status` carries,
/// and the refusal costs no strike. Another target from the peer still opens.
#[test]
fn a_refusal_of_the_finalized_anchor_refutes_the_target_for_the_session() {
    let (mut reactor, mut actions, mut outbound, anchor) = refusal_fixture();
    let with_anchor = zakura_header_chain::HeaderLocator::for_continuation(anchor);
    let (refuted, next) = (block::Hash([0x42; 32]), block::Hash([0x43; 32]));
    let open = offer(
        &mut reactor,
        &mut actions,
        &mut outbound,
        0,
        tip_status(anchor, refuted),
        &with_anchor,
    )
    .expect("the first status opens its target");
    refuse(&mut reactor, 0, &open);

    let mut readvertised = tip_status(anchor, refuted);
    readvertised.work_anchor_hash = block::Hash([0x24; 32]);
    readvertised.max_headers_per_response = 2;
    for status in [tip_status(anchor, refuted), readvertised] {
        assert!(
            offer(
                &mut reactor,
                &mut actions,
                &mut outbound,
                0,
                status,
                &with_anchor
            )
            .is_none(),
            "the session never opens a refuted target again"
        );
    }
    assert_eq!(reactor.state.peers[&peer()].unproductive_requests, 0);

    let open = offer(
        &mut reactor,
        &mut actions,
        &mut outbound,
        0,
        tip_status(anchor, next),
        &with_anchor,
    )
    .expect("a new target from the same peer opens");
    // The record holds one target, so refusing the new one forgets the old one.
    refuse(&mut reactor, 0, &open);
    assert!(offer(
        &mut reactor,
        &mut actions,
        &mut outbound,
        0,
        tip_status(anchor, refuted),
        &with_anchor
    )
    .is_some());
}

/// A locator without the finalized anchor proves nothing about it, so its
/// `NoLocatorIntersection` leaves the target open to the next `Status`.
#[test]
fn a_refusal_without_the_finalized_anchor_refutes_nothing() {
    let (mut reactor, mut actions, mut outbound, anchor) = refusal_fixture();
    let target = block::Hash([0x42; 32]);
    let without_anchor = zakura_header_chain::HeaderLocator::for_continuation(
        zakura_header_chain::Frontier::new(block::Height(1), block::Hash([0x41; 32])),
    );
    let open = offer(
        &mut reactor,
        &mut actions,
        &mut outbound,
        0,
        tip_status(anchor, target),
        &without_anchor,
    )
    .expect("the first status opens its target");
    refuse(&mut reactor, 0, &open);
    assert!(offer(
        &mut reactor,
        &mut actions,
        &mut outbound,
        0,
        tip_status(anchor, target),
        &without_anchor
    )
    .is_some());
}

/// A refused target belongs to the session that refused it, so the peer's
/// next session opens it again.
#[test]
fn a_new_session_starts_without_refuted_targets() {
    let (mut reactor, mut actions, mut outbound, anchor) = refusal_fixture();
    let with_anchor = zakura_header_chain::HeaderLocator::for_continuation(anchor);
    let target = block::Hash([0x42; 32]);
    let open = offer(
        &mut reactor,
        &mut actions,
        &mut outbound,
        0,
        tip_status(anchor, target),
        &with_anchor,
    )
    .expect("the first status opens its target");
    refuse(&mut reactor, 0, &open);

    reactor.handle_event(Event::PeerDisconnected {
        peer: peer(),
        session_id: 0,
        reason: "test",
    });
    let (send, mut outbound) = framed_channel(16);
    reactor.handle_peer_connected(PeerSession::from_parts_with_session_id(
        peer(),
        1,
        send,
        CancellationToken::new(),
    ));
    outbound.try_recv().expect("the initial status is sent");
    assert!(offer(
        &mut reactor,
        &mut actions,
        &mut outbound,
        1,
        tip_status(anchor, target),
        &with_anchor
    )
    .is_some());
}

/// A peer that reorganizes ends its subscription with
/// `SubscriptionSuperseded` and advertises the new tip. The new target starts
/// once both arrive, in either order, without waiting for another `Status`.
/// The specification lets the peer send that `Status` up to two seconds after
/// its commit, and `StatusPublisher` sends it within its one-second floor, so
/// recovery takes at most that delay plus the round trips.
#[tokio::test(start_paused = true)]
async fn superseded_recovery_starts_at_once_in_either_order() {
    let shutdown = CancellationToken::new();
    let mut startup = startup(shutdown.clone());
    let anchor = zakura_header_chain::Frontier::new(startup.anchor.0, startup.anchor.1);
    let (_snapshots_tx, snapshots_rx) = watch::channel(Some(committed_snapshot(anchor)));
    startup.committed_snapshots = Some(snapshots_rx);
    let (handle, mut actions, task) =
        spawn_header_sync_reactor(startup).expect("the requester fixture starts");
    let (send, mut outbound) = framed_channel(16);
    let peer = peer();
    let session = PeerSession::from_parts(peer.clone(), send, CancellationToken::new());
    handle
        .send(Event::PeerConnected(session.clone()))
        .await
        .expect("the peer connects");
    let _initial_status = outbound.recv().await.expect("initial status is sent");
    let status = |height: u32, tip: block::Hash| Event::Status {
        peer: peer.clone(),
        session_id: 0,
        status: Status {
            work_anchor_height: anchor.height,
            work_anchor_hash: anchor.hash,
            selected_tip_height: block::Height(height),
            selected_tip_hash: tip,
            suffix_cumulative_work: zakura_chain::work::difficulty::U256::from(height),
            oldest_retained_height: anchor.height,
            max_headers_per_response: 1,
            max_subscriptions: 1,
            max_message_bytes: 2_000_000,
            tree_aux_schema_mask: 0,
        },
    };
    /// Answer the locator query for `target`, and return the sent `Open`.
    async fn open(
        handle: &HeaderSyncHandle,
        actions: &mut mpsc::Receiver<HeaderPortOperation>,
        outbound: &mut crate::zakura::FramedRecv,
        anchor: zakura_header_chain::Frontier,
        target: block::Hash,
    ) -> v9::SubscribeHeaders {
        let (peer, session_id, scope) = match next_action(actions).await {
            HeaderPortOperation::QueryHeaderLocator {
                peer,
                session_id,
                target_tip_hash,
                scope,
            } if target_tip_hash == target => (peer, session_id, scope),
            other => panic!("expected a locator query for the new tip, got {other:?}"),
        };
        handle
            .send(Event::HeaderLocatorReady {
                peer,
                session_id,
                target_tip_hash: target,
                scope,
                locator: Some(zakura_header_chain::HeaderLocator::for_continuation(anchor)),
            })
            .await
            .expect("the locator reaches the reactor");
        update(outbound.recv().await.expect("Open is sent"))
    }
    let superseded = |open: &v9::SubscribeHeaders| {
        outcome_event(
            &session,
            HeadersOutcome {
                subscription_id: open.subscription_id,
                initial_target_tip_hash: open.initial_target_tip_hash,
                outcome: HeadersOutcomeCode::SubscriptionSuperseded,
            },
        )
    };

    handle
        .send(status(2, block::Hash([0x42; 32])))
        .await
        .unwrap();
    let mut live = open(
        &handle,
        &mut actions,
        &mut outbound,
        anchor,
        block::Hash([0x42; 32]),
    )
    .await;
    for (status_first, tip) in [(true, [0x43; 32]), (false, [0x44; 32])] {
        let (reorganized, ended) = (status(3, block::Hash(tip)), superseded(&live));
        let started = Instant::now();
        let (first, second) = if status_first {
            (reorganized, ended)
        } else {
            (ended, reorganized)
        };
        handle.send(first).await.expect("the reactor is running");
        handle.send(second).await.expect("the reactor is running");
        live = open(
            &handle,
            &mut actions,
            &mut outbound,
            anchor,
            block::Hash(tip),
        )
        .await;
        assert_eq!(Instant::now(), started, "status_first={status_first}");
    }
    handle.send(superseded(&live)).await.unwrap();
    shutdown.cancel();
    task.await.expect("the reactor exits cleanly");
}

#[test]
fn header_continuation_uses_credits_released_after_a_small_first_request() {
    for advertised_limit in [1, 1_000] {
        let shutdown = CancellationToken::new();
        let mut startup = startup(shutdown);
        let anchor = zakura_header_chain::Frontier::new(startup.anchor.0, startup.anchor.1);
        let mut snapshot = committed_snapshot(anchor);
        snapshot.frontiers.header_best.height = block::Height(1_999);
        let (_snapshots_tx, snapshots_rx) = watch::channel(Some(snapshot.clone()));
        startup.committed_snapshots = Some(snapshots_rx);
        let (_, mut actions, mut reactor) = build_header_sync_reactor(startup).unwrap();
        let supplier = peer();
        let (send, mut outbound) = framed_channel(8);
        reactor.handle_peer_connected(PeerSession::from_parts(
            supplier.clone(),
            send,
            CancellationToken::new(),
        ));
        outbound.try_recv().expect("the initial status was sent");

        let other = ZakuraPeerId::new(vec![0x72; 32]).unwrap();
        seed_applying_request(&mut reactor, &snapshot, other.clone(), 1);
        reactor
            .peer_work_queue
            .set_capacity_for_test(&other, 2_000, 0);
        let target = block::Hash([0x53; 32]);
        reactor.handle_status(
            supplier.clone(),
            0,
            Status {
                work_anchor_height: anchor.height,
                work_anchor_hash: anchor.hash,
                selected_tip_height: block::Height(10_000),
                selected_tip_hash: target,
                suffix_cumulative_work: zakura_chain::work::difficulty::U256::from(2_u8),
                oldest_retained_height: anchor.height,
                max_headers_per_response: advertised_limit,
                max_subscriptions: 1,
                max_message_bytes: 2_000_000,
                tree_aux_schema_mask: 0,
            },
        );
        let HeaderPortOperation::QueryHeaderLocator { scope, .. } = actions.try_recv().unwrap()
        else {
            panic!("the advertised target requires a locator");
        };
        reactor.handle_header_locator_ready(
            supplier.clone(),
            0,
            target,
            scope,
            Some(zakura_header_chain::HeaderLocator::for_continuation(
                snapshot.frontiers.header_best,
            )),
        );
        let first = update(outbound.try_recv().unwrap());
        assert_eq!(
            first.added_credit.objects, 1,
            "the other request owns the remaining credits"
        );
        reactor.retire_peer_work(&other, HeaderRequestTerminal::LocalError);

        let mut header = *regtest_genesis_block().header;
        header.previous_block_hash = snapshot.frontiers.header_best.hash;
        header.time += chrono::Duration::seconds(1);
        let header = Arc::new(header);
        reactor.deliver_page(
            supplier.clone(),
            0,
            Headers {
                subscription_id: first.subscription_id,
                initial_target_tip_hash: target,
                common_ancestor_height: snapshot.frontiers.header_best.height,
                common_ancestor_hash: snapshot.frontiers.header_best.hash,
                reaches_initial_target: false,
                tree_aux_schema: AuxSchema::None,
                entries: vec![HeaderEntry {
                    header: header.clone(),
                    body_size: 0,
                    tree_aux: None,
                }],
            },
        );
        let next = update(outbound.try_recv().unwrap());
        assert_eq!(next.operation, v9::Operation::Grant);
        assert_eq!(
            next.added_credit.objects,
            advertised_limit.min(250),
            "the negotiated peer and byte limits still bound the page"
        );
        if advertised_limit > 1 {
            assert!(next.added_credit.objects > first.added_credit.objects);
        }
        assert_eq!(
            next.acknowledged, first.acknowledged,
            "a Grant acknowledges no header before validation"
        );
        assert_eq!(
            reactor.peer_work_queue.claimed_header_count(),
            1 + usize::try_from(next.added_credit.objects).unwrap()
        );
    }
}

/// An ordinary round asks for schema 1 records only when it ends at or below
/// the publisher's work anchor, where its finalized state holds them. A
/// publisher waits for a missing record, so a round past the anchor asks for
/// none.
#[test]
fn ordinary_rounds_ask_for_records_only_below_the_publisher_anchor() {
    for (work_anchor_height, expected) in [(0, AuxSchema::None), (5_000, AuxSchema::V1)] {
        let mut startup = startup(CancellationToken::new());
        let anchor = zakura_header_chain::Frontier::new(startup.anchor.0, startup.anchor.1);
        let (_snapshots_tx, snapshots_rx) = watch::channel(Some(committed_snapshot(anchor)));
        startup.committed_snapshots = Some(snapshots_rx);
        let (_, mut actions, mut reactor) = build_header_sync_reactor(startup).unwrap();
        let supplier = peer();
        let (send, mut outbound) = framed_channel(8);
        reactor.handle_peer_connected(PeerSession::from_parts(
            supplier.clone(),
            send,
            CancellationToken::new(),
        ));
        outbound.try_recv().expect("the initial status was sent");

        let target = block::Hash([0x53; 32]);
        reactor.handle_status(
            supplier.clone(),
            0,
            Status {
                work_anchor_height: block::Height(work_anchor_height),
                work_anchor_hash: anchor.hash,
                selected_tip_height: block::Height(10_000),
                selected_tip_hash: target,
                suffix_cumulative_work: zakura_chain::work::difficulty::U256::from(2_u8),
                oldest_retained_height: anchor.height,
                max_headers_per_response: 1_000,
                max_subscriptions: 1,
                max_message_bytes: 2_000_000,
                tree_aux_schema_mask: AuxSchema::V1.mask_bit(),
            },
        );
        let HeaderPortOperation::QueryHeaderLocator { scope, .. } = actions.try_recv().unwrap()
        else {
            panic!("the advertised target requires a locator");
        };
        reactor.handle_header_locator_ready(
            supplier,
            0,
            target,
            scope,
            Some(zakura_header_chain::HeaderLocator::for_continuation(anchor)),
        );
        let open = update(outbound.try_recv().expect("Open is sent"));
        assert_eq!(open.operation, v9::Operation::Open);
        assert_eq!(
            open.tree_aux_schema, expected,
            "a publisher anchored at {work_anchor_height} holds records for this round only below it"
        );
    }
}

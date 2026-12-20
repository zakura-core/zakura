use super::*;
use std::collections::BTreeMap;
use zakura_node_services::block_memory::Admission;

use crate::zakura::block_sync::{
    reorder::RetainedBody, wire::DecodedBlockPayload, work_queue::test_memory_pool,
};

use zakura_test::vectors::{BLOCK_MAINNET_2_BYTES, BLOCK_MAINNET_3_BYTES, BLOCK_MAINNET_5_BYTES};

/// Applies `changes` to `payloads` and settles their leases at once.
fn apply(payloads: &mut SequencerPayloads, changes: Vec<super::reorder::PayloadChange>) {
    let deferred = payloads.apply_entries(changes);
    payloads.settle_leases(deferred);
}

/// Materializes `id` under `admission`, with a memory pool that always has
/// room.
fn materialize(
    payloads: &mut SequencerPayloads,
    id: super::reorder::BodyId,
    pool: &DecodedBlockPool,
    admission: Admission,
) -> Result<MaterializedBody, MaterializeError> {
    payloads.materialize(id, pool, admission, &test_memory_pool(1 << 40))
}

/// The reorder, applying, and in-flight submission gauges, and the view
/// admission reads, equal sums over the bodies the sequencer holds through
/// out-of-order acceptance, drain, submission, detachment, completion, commit,
/// and reset. IO publishes the gauges at completed transition boundaries. Each retained body keeps its request's
/// admission estimate and its allocation's identity from reorder to applying.
/// Once the driver drops its submissions, no other holder keeps a body alive.
#[tokio::test]
async fn byte_gauges_and_view_follow_sequencer_owners() {
    let recorder = super::super::super::tests::gauge_recorder::GaugeRecorder::default();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let frontiers = genesis_frontiers();
    let input_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let input_decoded_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let (_body_tx, body_rx) = mpsc::channel(1);
    let (_control_tx, control_rx) = mpsc::unbounded_channel();
    let (actions, mut actions_rx) = mpsc::channel(8);
    let (view_tx, view_rx) = watch::channel(initial_view(frontiers, &Default::default()));
    let budget = ByteBudget::new(1);
    let mut task = SequencerIO::new(
        Sequencer::new(block::Height(0), 2),
        Arc::new(WorkQueue::with_test_pool(block::Height(0), budget)),
        Arc::new(PeerRegistry::new()),
        actions,
        ThroughputMeter::new(Instant::now()),
        frontiers,
        Some(super::super::test_work_scope()),
        crate::zakura::header_sync::SeededRetryJitter::new([0; 32]),
        Arc::new(crate::zakura::block_sync::BlockSyncClock),
        body_rx,
        control_rx,
        input_bytes.clone(),
        input_decoded_bytes.clone(),
        view_tx,
        Duration::from_secs(60),
        ZakuraTrace::noop(),
        crate::zakura::block_sync::test_decoded_pool(),
    );
    let check = |task: &mut SequencerIO, label: &str| {
        let changes = task.state.sequencer_mut().take_payload_changes();
        apply(&mut task.payloads, changes);
        let owners = task
            .state
            .sequencer()
            .ownership_snapshot(&task.payloads.entries);
        assert!(
            owners.payloads_match_policy(),
            "runtime inventory after {label}"
        );
        let reorder: u64 = owners.reorder.iter().map(|body| body.bytes).sum();
        let applying: u64 = owners.applying.iter().map(|body| body.bytes).sum();
        let submissions: u64 = owners.submissions.iter().map(|owner| owner.bytes).sum();
        task.publish_view();
        assert_eq!(
            (
                recorder.bytes("sync.block.reorder.buffered_bytes"),
                recorder.bytes("sync.block.applying.buffered_bytes"),
                recorder.bytes("sync.block.submission.in_flight_bytes"),
            ),
            (reorder, applying, submissions),
            "gauges after {label}"
        );
        let view = *view_rx.borrow();
        assert_eq!(
            view.reorder_buffered_bytes, reorder,
            "reorder bytes after {label}"
        );
        assert_eq!(
            view.applying_buffered_bytes, applying,
            "applying bytes after {label}"
        );
        assert_eq!(
            view.in_flight_submission_bytes, submissions,
            "submission bytes after {label}"
        );
        owners
    };

    // Heights 3 and 5 arrive before height 1, so they wait in the reorder
    // buffer. Height 4 never arrives, so height 5 stays there until the reset.
    let fixtures = [
        (3, BLOCK_MAINNET_3_BYTES.as_slice()),
        (5, BLOCK_MAINNET_5_BYTES.as_slice()),
        (1, BLOCK_MAINNET_1_BYTES.as_slice()),
        (2, BLOCK_MAINNET_2_BYTES.as_slice()),
    ];
    // Each request reserved a hint below the body's wire size.
    let estimate = |height: u32| 1_000 + u64::from(height);
    let mut bodies = Vec::new();
    let mut allocations = BTreeMap::new();
    for (index, (height, bytes)) in fixtures.into_iter().enumerate() {
        let height = block::Height(height);
        let block: Arc<block::Block> = Arc::new(bytes.zcash_deserialize_into().unwrap());
        let raw = DecodedBlockPayload::of_block(&block);
        let wire_bytes = raw.block_len() as u64;
        allocations.insert(height, raw.allocation());
        bodies.push((height, Arc::downgrade(&block), raw.downgrade()));
        let mut body = SequencedBody::new_queued(
            super::super::test_work_owner(),
            zakura_header_chain::SourceId::from_digest([1; 32]),
            height,
            block.hash(),
            block.header.previous_block_hash,
            BufferedBlockBody::from_decoded_block(block, Some(raw)),
            wire_bytes,
            Some(estimate(height.0)),
            ZakuraPeerId::new(vec![1; 32]).unwrap(),
            Instant::now(),
            input_bytes.clone(),
            input_decoded_bytes.clone(),
        );
        body.leave_queue();
        task.handle_accept_body(body);
        if index == 1 {
            let owners = check(&mut task, "out-of-order acceptance");
            assert_eq!(owners.reorder.len(), 2);
            assert!(owners.applying.is_empty());
        }
    }
    // Height 2 drains heights 2 and 3 after height 1.
    let owners = check(&mut task, "drain");
    assert_eq!(
        owners.reorder,
        [RetainedBody {
            payload_id: 2,
            policy_decoded_bytes: 0,
            height: block::Height(5),
            owner: super::super::test_work_owner(),
            bytes: BLOCK_MAINNET_5_BYTES.len() as u64,
            admitted_estimate_bytes: Some(estimate(5)),
            allocation: allocations[&block::Height(5)],
            decoded_attributed_memory_bytes: 0,
        }]
    );
    let applying: Vec<_> = owners
        .applying
        .iter()
        .map(|body| (body.height, body.admitted_estimate_bytes, body.allocation))
        .collect();
    assert_eq!(
        applying,
        [1, 2, 3].map(|height| {
            let height = block::Height(height);
            (height, Some(estimate(height.0)), allocations[&height])
        }),
        "draining keeps each body's estimate and allocation"
    );
    let fixture_bytes: usize = fixtures
        .iter()
        .filter(|(height, _)| *height != 5)
        .map(|(_, bytes)| bytes.len())
        .sum();
    assert_eq!(
        recorder.bytes("sync.block.applying.buffered_bytes"),
        fixture_bytes as u64,
        "the applying gauge counts the fixtures' wire bytes"
    );

    // The two-body submission window submits heights 1 and 2.
    task.submit_pending_blocks().await;
    let submitted: Vec<_> = std::iter::from_fn(|| actions_rx.try_recv().ok())
        .filter_map(|action| match action {
            BlockSyncAction::SubmitBlock {
                owner,
                source,
                token,
                block,
            } => Some((owner, source, token, block)),
            _ => None,
        })
        .collect();
    assert_eq!(submitted.len(), 2);
    assert_eq!(check(&mut task, "submission").submissions.len(), 2);

    // Height 2 leaves `applying`, but the driver still holds its submission.
    task.state.sequencer_mut().remove_applying(block::Height(2));
    let owners = check(&mut task, "detachment");
    assert!(owners
        .submissions
        .iter()
        .any(|owner| owner.height == block::Height(2) && owner.detached));

    let (owner, source, token, block) = &submitted[1];
    assert!(task.state.sequencer_mut().finish_submission(
        *owner,
        *source,
        *token,
        block::Height(2),
        block.hash()
    ));
    check(&mut task, "detached completion");

    task.state
        .sequencer_mut()
        .advance_verified_tip(block::Height(1), true);
    check(&mut task, "commit");

    let mut operations = Vec::new();
    task.state
        .destructive_reset_to(block::Height(0), false, &mut operations);
    task.execute(operations).await;
    assert!(check(&mut task, "reset").reorder.is_empty());

    let (owner, source, token, block) = &submitted[0];
    task.state.sequencer_mut().finish_submission(
        *owner,
        *source,
        *token,
        block::Height(1),
        block.hash(),
    );
    let owners = check(&mut task, "final completion");
    assert!(owners.applying.is_empty());
    assert!(owners.submissions.is_empty());

    // Once the driver drops its submissions, the sequencer holds no body.
    drop(submitted);
    for (height, block, raw) in &bodies {
        assert!(
            block.upgrade().is_none() && raw.upgrade().is_none(),
            "a holder keeps the height {} body alive",
            height.0
        );
    }
}

/// Dropping the task reports that it closed before it releases the bodies
/// left in its input, so those releases need no next holder. It then
/// reports an empty sequencer.
#[tokio::test]
async fn dropping_the_task_releases_its_queued_bodies_after_it_closes() {
    use super::super::block_sync_observe::{
        BlockEvent, BlockSyncObserver, HeldBody, Holder, HolderChange, ObserverSlot,
        SequencerOwnership,
    };

    #[derive(Debug)]
    struct Log {
        events: std::sync::Mutex<Vec<BlockEvent>>,
        retained: std::sync::Weak<block::Block>,
    }
    impl BlockSyncObserver for Log {
        fn observe(&self, event: BlockEvent) {
            if matches!(&event, BlockEvent::Sequencer(owners) if *owners == SequencerOwnership::default())
            {
                assert!(
                    self.retained.upgrade().is_none(),
                    "empty teardown snapshot must follow actual payload release"
                );
            }
            self.events.lock().unwrap().push(event);
        }
    }

    let frontiers = genesis_frontiers();
    let input_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let input_decoded_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let (body_tx, body_rx) = mpsc::channel(1);
    let (_control_tx, control_rx) = mpsc::unbounded_channel();
    let (actions, _actions_rx) = mpsc::channel(8);
    let (view_tx, _view_rx) = watch::channel(initial_view(frontiers, &Default::default()));
    let retained = test_block();
    let log = Arc::new(Log {
        events: std::sync::Mutex::new(Vec::new()),
        retained: Arc::downgrade(&retained),
    });
    let budget = ByteBudget::new(1);
    let mut task = SequencerIO::new(
        Sequencer::new(block::Height(0), 2),
        Arc::new(WorkQueue::with_test_pool(block::Height(0), budget)),
        Arc::new(PeerRegistry::new()),
        actions,
        ThroughputMeter::new(Instant::now()),
        frontiers,
        Some(super::super::test_work_scope()),
        crate::zakura::header_sync::SeededRetryJitter::new([0; 32]),
        Arc::new(crate::zakura::block_sync::BlockSyncClock),
        body_rx,
        control_rx,
        input_bytes.clone(),
        input_decoded_bytes.clone(),
        view_tx,
        Duration::from_secs(60),
        ZakuraTrace::noop(),
        crate::zakura::block_sync::test_decoded_pool(),
    )
    .with_observer(ObserverSlot(Some(log.clone())));

    let mut accepted = SequencedBody::new_queued(
        super::super::test_work_owner(),
        zakura_header_chain::SourceId::from_digest([1; 32]),
        block::Height(1),
        retained.hash(),
        retained.header.previous_block_hash,
        BufferedBlockBody::from_decoded_block(retained, None),
        1_000,
        None,
        ZakuraPeerId::new(vec![1; 32]).unwrap(),
        Instant::now(),
        input_bytes.clone(),
        input_decoded_bytes.clone(),
    );
    accepted.leave_queue();
    task.handle_accept_body(accepted);
    assert!(log.retained.upgrade().is_some());
    // Clear setup observations so the assertion below checks only drop events.
    log.events.lock().unwrap().clear();

    let block: Arc<block::Block> =
        Arc::new(BLOCK_MAINNET_2_BYTES.zcash_deserialize_into().unwrap());
    let raw = DecodedBlockPayload::of_block(&block);
    let allocation = raw.allocation();
    let bytes = raw.block_len() as u64;
    let decoded_attributed_memory_bytes = block.attributed_memory_size_bytes();
    body_tx
        .try_send(SequencedBody::new_queued(
            super::super::test_work_owner(),
            zakura_header_chain::SourceId::from_digest([1; 32]),
            block::Height(2),
            block.hash(),
            block.header.previous_block_hash,
            BufferedBlockBody::from_decoded_block(block, Some(raw)),
            bytes,
            None,
            ZakuraPeerId::new(vec![1; 32]).unwrap(),
            Instant::now(),
            input_bytes,
            input_decoded_bytes,
        ))
        .unwrap_or_else(|_| panic!("the input has room"));
    drop(task);

    let events = std::mem::take(&mut *log.events.lock().unwrap());
    assert_eq!(
        events.last(),
        Some(&BlockEvent::Sequencer(SequencerOwnership::default()))
    );
    assert_eq!(
        events[..2],
        [
            BlockEvent::SequencerClosed,
            BlockEvent::Holder {
                body: HeldBody {
                    height: block::Height(2),
                    owner: super::super::test_work_owner(),
                    bytes,
                },
                holder: Holder::Queued {
                    allocation,
                    decoded_attributed_memory_bytes,
                },
                change: HolderChange::Released,
            },
        ]
    );
}

fn runtime_payload(
    height: block::Height,
    block: Arc<block::Block>,
) -> (Sequencer, SequencerPayloads, std::sync::Weak<block::Block>) {
    let weak = Arc::downgrade(&block);
    let frame = BlockSyncMessage::Block(block.clone())
        .encode_frame()
        .unwrap();
    let (_, Some(raw)) = BlockSyncMessage::decode_frame_with_raw_block_payload(frame).unwrap()
    else {
        panic!("the block frame retains its raw payload");
    };
    let hash = block.hash();
    let previous = block.header.previous_block_hash;
    let bytes = u64::try_from(raw.block_len()).unwrap();
    let mut payloads = SequencerPayloads::default();
    let facts = payloads.insert(
        BufferedBlockBody::from_decoded_block(block, Some(raw)),
        0,
        None,
    );
    let mut policy = Sequencer::new(block::Height(0), 1);
    assert!(matches!(
        policy.accept_buffered_body(
            super::super::test_work_owner(),
            zakura_header_chain::SourceId::from_digest([1; 32]),
            height,
            hash,
            previous,
            facts,
            bytes,
            None,
            BlockSupplier {
                peer: ZakuraPeerId::new(vec![1; 32]).unwrap(),
                conn_id: 0,
            },
        ),
        super::super::sequencer::AcceptOutcome::Buffered { .. }
    ));
    policy.drain_ready_into_applying();
    apply(&mut payloads, policy.take_payload_changes());
    (policy, payloads, weak)
}

/// A raw body the pool refuses for capacity keeps its decoded size, and is
/// refused without decoding until the pool has room for that size.
#[test]
fn capacity_refused_payload_waits_for_room_for_its_size() {
    let decode = |bytes: &[u8]| -> block::Block { bytes.zcash_deserialize_into().unwrap() };
    let (_policy, mut payloads, _) = runtime_payload(
        block::Height(2),
        Arc::new(decode(BLOCK_MAINNET_2_BYTES.as_slice())),
    );
    let id = payloads.retained_ids().next().unwrap();
    let size = decode(BLOCK_MAINNET_2_BYTES.as_slice()).attributed_memory_size_bytes();
    let pool = DecodedBlockPool::for_pipeline(std::num::NonZeroU64::new(4).unwrap(), size);
    let hold = |bytes: &[u8]| {
        pool.try_admit(decode(bytes), Admission::PipelineExempt)
            .unwrap()
    };
    let (first, second) = (
        hold(BLOCK_MAINNET_3_BYTES.as_slice()),
        hold(BLOCK_MAINNET_5_BYTES.as_slice()),
    );

    let refused = materialize(&mut payloads, id, &pool, Admission::WithinLimit);
    assert!(matches!(
        refused,
        Err(MaterializeError::Admission(AdmissionFailure::Capacity))
    ));
    assert_eq!(
        payloads.capacity_refused,
        Some((id, Admission::WithinLimit, size)),
        "the refusal keeps the decoded size"
    );

    first.leave_pipeline();
    assert!(
        !pool.has_room_for(size, Admission::WithinLimit),
        "the release leaves too little room"
    );
    let skipped = materialize(&mut payloads, id, &pool, Admission::WithinLimit);
    assert!(matches!(
        skipped,
        Err(MaterializeError::Admission(AdmissionFailure::Capacity))
    ));

    second.leave_pipeline();
    assert!(pool.has_room_for(size, Admission::WithinLimit));
    let admitted = materialize(&mut payloads, id, &pool, Admission::WithinLimit);
    assert_eq!(admitted.unwrap().decoded_bytes, size);
}

#[test]
fn runtime_payload_demotion_drops_the_decoded_copy() {
    let block = Arc::new(
        BLOCK_MAINNET_2_BYTES
            .as_slice()
            .zcash_deserialize_into()
            .unwrap(),
    );
    let (policy, payloads, weak) = runtime_payload(block::Height(2), block);
    assert_eq!(policy.reorder_len(), 1);
    assert_eq!(payloads.retained_ids().count(), 1);
    assert!(
        weak.upgrade().is_none(),
        "raw retention must release the decoded payload"
    );
}

#[test]
fn runtime_payload_reset_preserves_driver_copy_but_policy_clones_retain_no_payload() {
    let (mut policy, mut payloads, weak) = runtime_payload(block::Height(1), test_block());
    let original = weak
        .upgrade()
        .expect("the runtime owner retains the input decode");
    let facts = policy.submission_body(block::Height(1)).unwrap();
    let prepared = materialize(
        &mut payloads,
        facts.id,
        &DecodedBlockPool::for_pipeline(std::num::NonZeroU64::MAX, u64::MAX),
        Admission::WithinLimit,
    )
    .unwrap();
    policy
        .prepare_submit(block::Height(1), facts.id, prepared.decoded_bytes)
        .unwrap();
    assert!(
        matches!(&prepared.block, BlockHandle::Shared(block) if Arc::ptr_eq(&original, block)),
        "submission reuses the handoff decode"
    );
    assert_eq!(prepared.newly_decoded_wire_bytes, None);
    drop(original);
    let policy_snapshot = policy.clone();
    policy.reset_to(block::Height(0), false);
    apply(&mut payloads, policy.take_payload_changes());
    assert!(
        weak.upgrade().is_some(),
        "the driver still holds its submitted copy"
    );
    drop(prepared);
    assert!(
        weak.upgrade().is_none(),
        "reset owner retained decoded payload after driver drop"
    );
    assert_eq!(payloads.retained_ids().count(), 0);
    assert_eq!(
        policy_snapshot.applying_len(),
        1,
        "the policy snapshot still holds only facts"
    );
}

#[test]
fn runtime_payload_inventory_tracks_reset_and_untracked_clone() {
    let (mut policy, mut payloads, _) = runtime_payload(block::Height(1), test_block());
    assert!(policy
        .ownership_snapshot(&payloads.entries)
        .payloads_match_policy());
    let retained = payloads.entries.values().next().unwrap().clone();
    let untracked = payloads.insert(retained, 0, None);
    let snapshot = policy.ownership_snapshot(&payloads.entries);
    assert_eq!(snapshot.payloads.len(), 2);
    assert_eq!(snapshot.applying.len(), 1);
    assert!(
        !snapshot.payloads_match_policy(),
        "capture must see an untracked shared allocation"
    );
    apply(
        &mut payloads,
        vec![super::reorder::PayloadChange::Release(untracked.id)],
    );
    assert!(policy
        .ownership_snapshot(&payloads.entries)
        .payloads_match_policy());
    policy.reset_to(block::Height(0), false);
    apply(&mut payloads, policy.take_payload_changes());
    assert!(
        policy
            .ownership_snapshot(&payloads.entries)
            .payloads_match_policy(),
        "capture must detect runtime retention after policy reset"
    );
}

#[test]
fn runtime_payload_inventory_compares_actual_size_with_policy_size() {
    let (mut policy, payloads, _) = runtime_payload(block::Height(1), test_block());
    let facts = policy.submission_body(block::Height(1)).unwrap();
    policy
        .prepare_submit(block::Height(1), facts.id, facts.decoded_bytes + 1)
        .unwrap();
    assert!(
        !policy
            .ownership_snapshot(&payloads.entries)
            .payloads_match_policy(),
        "capture must measure the actual payload independently of policy size"
    );
}

#[tokio::test]
async fn decoded_capacity_release_retries_pending_body_without_apply_completion() {
    use std::{future::Future, task::Poll};
    use zakura_node_services::block_memory::Admission;

    for (release_before_wait, reset_before_release) in
        [(false, false), (true, false), (false, true), (true, true)]
    {
        let pool = DecodedBlockPool::for_block_count(std::num::NonZeroU64::new(1).unwrap());
        let blocker = pool
            .try_admit(
                Arc::try_unwrap(test_block()).unwrap(),
                Admission::WithinLimit,
            )
            .unwrap();
        let retained = BlockHandle::Owned(blocker).transaction(0).unwrap();
        let expected_hash = retained.hash();
        let mut task = retention_test_task();
        task.decoded_pool = pool.clone();
        let (actions, mut actions_rx) = mpsc::channel(1);
        task.actions = actions;
        let (_body_tx, body_rx) = mpsc::channel(1);
        task.body_input_rx = body_rx;
        let (control_tx, control_rx) = mpsc::unbounded_channel();
        task.control_input_rx = control_rx;
        let block = test_block();
        let raw = DecodedBlockPayload::of_block(&block);
        let mut body = SequencedBody::new_queued(
            super::super::test_work_owner(),
            zakura_header_chain::SourceId::from_digest([1; 32]),
            block::Height(1),
            block.hash(),
            block.header.previous_block_hash,
            BufferedBlockBody::RawFramePayload(raw),
            BLOCK_MAINNET_1_BYTES.len() as u64,
            None,
            ZakuraPeerId::new(vec![1; 32]).unwrap(),
            Instant::now(),
            Arc::new(std::sync::atomic::AtomicU64::new(0)),
            Arc::new(std::sync::atomic::AtomicU64::new(0)),
        );
        body.leave_queue();
        task.handle_accept_body(body);
        task.submit_pending_blocks().await;
        assert!(task.decoded_capacity_blocked.is_some());
        assert!(actions_rx.try_recv().is_err());
        assert_eq!(pool.reserved_blocks(), 1);
        assert!(
            task.payloads
                .entries
                .values()
                .all(|body| !body.is_decoded()),
            "failed admission must leave the raw payload intact"
        );
        assert_eq!(
            retained.hash(),
            expected_hash,
            "the downstream payload remains readable"
        );
        if reset_before_release {
            control_tx
                .send(SequencerControlInput::FrontierReset {
                    frontiers: genesis_frontiers(),
                    preserve_active_successors: false,
                    peer_has_successor_after: false,
                    peer_outstanding_conflicts_at_tip: false,
                })
                .unwrap();
        }
        let mut retained = Some(retained);
        if release_before_wait {
            drop(retained.take());
        }
        let mut running = Box::pin(task.run());
        if !release_before_wait {
            std::future::poll_fn(|cx| {
                assert!(running.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            assert!(actions_rx.try_recv().is_err());
            drop(retained.take());
        }
        std::future::poll_fn(|cx| {
            assert!(running.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        if reset_before_release {
            assert!(
                actions_rx.try_recv().is_err(),
                "capacity release must not submit stale work"
            );
            assert_eq!(pool.reserved_blocks(), 0);
            assert_eq!(pool.reserved_bytes(), 0);
            continue;
        }
        let action = actions_rx
            .try_recv()
            .expect("last-holder release must make the pending submission ready");
        let BlockSyncAction::SubmitBlock {
            block: submitted, ..
        } = action
        else {
            panic!("capacity release must submit the pending body");
        };
        assert!(matches!(submitted, BlockHandle::Owned(_)));
        assert_eq!(submitted.hash(), block.hash());
        assert_eq!(pool.reserved_blocks(), 1);
        drop(running);
        assert_eq!(
            pool.reserved_blocks(),
            1,
            "the driver still retains the allocation"
        );
        drop(submitted);
        assert_eq!(pool.reserved_blocks(), 0);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

/// The verified tip cannot wait on the byte bound: a commit-window body decodes
/// and submits while the bound is full. The driver's terminal handoff then frees
/// the share while downstream retention keeps the retained charge.
#[tokio::test]
async fn commit_window_body_submits_at_a_full_decoded_byte_bound() {
    use zakura_node_services::block_memory::Admission;

    let pool = DecodedBlockPool::for_pipeline(std::num::NonZeroU64::new(8).unwrap(), 1);
    let blocker = pool
        .try_admit(
            Arc::try_unwrap(test_block()).unwrap(),
            Admission::PipelineExempt,
        )
        .unwrap();
    let blocker_bytes = blocker.decoded_bytes();
    let mut task = retention_test_task();
    task.decoded_pool = pool.clone();
    let (actions, mut actions_rx) = mpsc::channel(1);
    task.actions = actions;
    let block = test_block();
    let raw = DecodedBlockPayload::of_block(&block);
    let mut body = SequencedBody::new_queued(
        super::super::test_work_owner(),
        zakura_header_chain::SourceId::from_digest([1; 32]),
        block::Height(1),
        block.hash(),
        block.header.previous_block_hash,
        BufferedBlockBody::RawFramePayload(raw),
        BLOCK_MAINNET_1_BYTES.len() as u64,
        None,
        ZakuraPeerId::new(vec![1; 32]).unwrap(),
        Instant::now(),
        Arc::new(std::sync::atomic::AtomicU64::new(0)),
        Arc::new(std::sync::atomic::AtomicU64::new(0)),
    );
    body.leave_queue();
    task.handle_accept_body(body);
    assert_eq!(
        task.state
            .sequencer()
            .applying_decoded_attributed_memory_bytes(),
        0
    );
    task.submit_pending_blocks().await;

    assert_eq!(task.decoded_capacity_blocked, None);
    let BlockSyncAction::SubmitBlock {
        block: submitted, ..
    } = actions_rx.try_recv().expect("the window body submits")
    else {
        panic!("the commit-window body must submit");
    };
    let decoded_bytes = submitted.attributed_memory_size_bytes();
    assert_eq!(
        task.state
            .sequencer()
            .applying_decoded_attributed_memory_bytes(),
        decoded_bytes,
        "the policy total follows the raw body's decode"
    );
    assert_eq!(pool.pipeline_bytes(), blocker_bytes + decoded_bytes);

    submitted.leave_pipeline();
    assert_eq!(pool.pipeline_bytes(), blocker_bytes);
    assert_eq!(pool.reserved_bytes(), blocker_bytes + decoded_bytes);
    drop(blocker);
    assert_eq!(pool.pipeline_bytes(), 0);
    assert_eq!(pool.reserved_bytes(), decoded_bytes);
}

/// Teardown leaves the decoded view and the pool charged while the driver holds a
/// submitted block. Only the driver's release settles the pool.
#[tokio::test]
async fn teardown_keeps_decoded_view_and_charge_while_the_driver_holds_a_submission() {
    let pool = DecodedBlockPool::for_block_count(std::num::NonZeroU64::new(8).unwrap());
    let mut task = retention_test_task();
    task.decoded_pool = pool.clone();
    let (actions, mut actions_rx) = mpsc::channel(1);
    task.actions = actions;
    let view = task.view_tx.subscribe();
    let block = test_block();
    let raw = DecodedBlockPayload::of_block(&block);
    let mut body = SequencedBody::new_queued(
        super::super::test_work_owner(),
        zakura_header_chain::SourceId::from_digest([1; 32]),
        block::Height(1),
        block.hash(),
        block.header.previous_block_hash,
        BufferedBlockBody::RawFramePayload(raw),
        BLOCK_MAINNET_1_BYTES.len() as u64,
        None,
        ZakuraPeerId::new(vec![1; 32]).unwrap(),
        Instant::now(),
        Arc::new(std::sync::atomic::AtomicU64::new(0)),
        Arc::new(std::sync::atomic::AtomicU64::new(0)),
    );
    body.leave_queue();
    task.handle_accept_body(body);
    task.submit_pending_blocks().await;
    let BlockSyncAction::SubmitBlock {
        block: submitted, ..
    } = actions_rx.try_recv().expect("the body submits")
    else {
        panic!("the body must submit");
    };
    let decoded_bytes = submitted.attributed_memory_size_bytes();
    assert_eq!(
        view.borrow().applying_decoded_attributed_memory_bytes,
        decoded_bytes
    );

    drop(task);

    assert_eq!(
        view.borrow().applying_decoded_attributed_memory_bytes,
        decoded_bytes,
        "teardown must not erase retention the driver still holds"
    );
    assert_eq!(pool.reserved_bytes(), decoded_bytes);
    assert_eq!(pool.reserved_blocks(), 1);
    drop(submitted);
    assert_eq!(pool.reserved_bytes(), 0);
    assert_eq!(pool.reserved_blocks(), 0);
}

/// Raw bodies cost the decoded pool nothing. A refused decode keeps them raw, an
/// admitted decode charges the measured size once, and reuse charges nothing more.
#[test]
fn decoded_byte_totals_follow_raw_to_decoded_changes() {
    use zakura_node_services::block_memory::Admission;

    let block = test_block();
    let bytes = block.attributed_memory_size_bytes();
    let pool = DecodedBlockPool::for_pipeline(std::num::NonZeroU64::new(8).unwrap(), bytes);
    let blocker = pool
        .try_admit(
            Arc::try_unwrap(test_block()).unwrap(),
            Admission::WithinLimit,
        )
        .unwrap();
    let raw = DecodedBlockPayload::of_block(&block);
    let mut body = BufferedBlockBody::RawFramePayload(raw);

    assert_eq!(
        body.decoded_block(&pool, Admission::WithinLimit)
            .unwrap_err()
            .reason,
        AdmissionFailure::Capacity
    );
    assert!(!body.is_decoded(), "refusal keeps the raw fallback");
    assert_eq!(body.decoded_attributed_memory_size_bytes(), 0);
    assert_eq!(pool.pipeline_bytes(), bytes);

    blocker.leave_pipeline();
    assert_eq!(pool.pipeline_bytes(), 0);
    let decoded = body.decoded_block(&pool, Admission::WithinLimit).unwrap();
    assert_eq!(body.decoded_attributed_memory_size_bytes(), bytes);
    assert_eq!(pool.pipeline_bytes(), bytes);
    let reused = body.decoded_block(&pool, Admission::WithinLimit).unwrap();
    assert_eq!(pool.pipeline_bytes(), bytes, "reuse does not decode again");
    assert_eq!(pool.reserved_bytes(), 2 * bytes);

    body.retain_for_backlog_in_place();
    assert_eq!(body.decoded_attributed_memory_size_bytes(), 0);
    assert_eq!(pool.pipeline_bytes(), bytes, "live handles keep the charge");
    drop((decoded, reused));
    assert_eq!(pool.pipeline_bytes(), 0);
    assert_eq!(pool.reserved_bytes(), bytes, "the backend holder remains");
    drop(blocker);
    assert_eq!(pool.reserved_bytes(), 0);
    assert!(!pool.is_closed());
}

/// A sequencer task with blocks 1 and 2 submitted from raw bodies on
/// `BlockSync` leases, which decode onto Consensus. Its memory pool reports
/// its lease events to `observer`. Returns the task, its action receiver, the
/// submissions and each block's decoded bytes.
async fn two_submitted_bodies(
    observer: Option<Arc<dyn crate::zakura::memory::PoolObserver>>,
) -> (
    SequencerIO,
    mpsc::Receiver<BlockSyncAction>,
    Vec<Submitted>,
    Vec<u64>,
) {
    use crate::zakura::memory::Consumer;

    let frontiers = genesis_frontiers();
    let input_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let input_decoded_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let (_body_tx, body_rx) = mpsc::channel(1);
    let (_control_tx, control_rx) = mpsc::unbounded_channel();
    let (actions, mut actions_rx) = mpsc::channel(8);
    let (view_tx, _view_rx) = watch::channel(initial_view(frontiers, &Default::default()));
    let mut task = SequencerIO::new(
        Sequencer::new(block::Height(0), 2),
        Arc::new(WorkQueue::new(
            block::Height(0),
            ByteBudget::new(TWO_BODY_POOL_BYTES),
            test_memory_pool(TWO_BODY_POOL_BYTES).with_observer(observer),
        )),
        Arc::new(PeerRegistry::new()),
        actions,
        ThroughputMeter::new(Instant::now()),
        frontiers,
        Some(super::super::test_work_scope()),
        crate::zakura::header_sync::SeededRetryJitter::new([0; 32]),
        Arc::new(crate::zakura::block_sync::BlockSyncClock),
        body_rx,
        control_rx,
        input_bytes.clone(),
        input_decoded_bytes.clone(),
        view_tx,
        Duration::from_secs(60),
        ZakuraTrace::noop(),
        crate::zakura::block_sync::test_decoded_pool(),
    );
    let pool = task.work.memory_pool().clone();
    for (height, bytes) in [
        (1, BLOCK_MAINNET_1_BYTES.as_slice()),
        (2, BLOCK_MAINNET_2_BYTES.as_slice()),
    ] {
        let block: Arc<block::Block> = Arc::new(bytes.zcash_deserialize_into().unwrap());
        let raw = DecodedBlockPayload::of_block(&block);
        // usize always fits in u64 on supported targets.
        let wire_bytes = raw.block_len() as u64;
        let mut body = SequencedBody::new_queued(
            super::super::test_work_owner(),
            zakura_header_chain::SourceId::from_digest([1; 32]),
            block::Height(height),
            block.hash(),
            block.header.previous_block_hash,
            BufferedBlockBody::RawFramePayload(raw),
            wire_bytes,
            None,
            ZakuraPeerId::new(vec![1; 32]).unwrap(),
            Instant::now(),
            input_bytes.clone(),
            input_decoded_bytes.clone(),
        );
        body.body_lease = Some(
            pool.try_acquire(Consumer::BlockSync, Some(1), wire_bytes)
                .expect("the test pool has room for the body"),
        );
        body.leave_queue();
        task.handle_accept_body(body);
    }
    task.submit_pending_blocks().await;
    let submitted: Vec<Submitted> = std::iter::from_fn(|| actions_rx.try_recv().ok())
        .filter_map(|action| match action {
            BlockSyncAction::SubmitBlock {
                owner,
                source,
                token,
                block,
            } => Some((owner, source, token, block)),
            _ => None,
        })
        .collect();
    assert_eq!(submitted.len(), 2, "the two-body window submits both");
    let decoded: Vec<u64> = submitted
        .iter()
        .map(|(_, _, _, block)| block.attributed_memory_size_bytes())
        .collect();
    (task, actions_rx, submitted, decoded)
}

/// `BlockSync`'s cap and the shared space in [`two_submitted_bodies`]'s pool.
const TWO_BODY_POOL_BYTES: u64 = 1 << 30;

/// The bytes the pool's `BlockSync` and `Consensus` leases hold.
fn block_leased(pool: &crate::zakura::memory::MemoryPool) -> u64 {
    use crate::zakura::memory::Consumer;
    pool.consumer_leased(Consumer::BlockSync) + pool.consumer_leased(Consumer::Consensus)
}

/// A body that leaves `applying` while the driver still holds its submission
/// keeps a lease for the decoded block the driver holds, off `Consensus`,
/// for as long as the block's memory lives (F-902). A later failure and a
/// destructive reset both detach submissions this way. The lease ends when
/// the block leaves the pipeline at its commit, or when its last holder
/// drops, which can be detached verifier work after the completion.
#[tokio::test]
async fn detached_submissions_keep_their_leases_while_their_blocks_live() {
    use crate::zakura::memory::Consumer;

    let (mut task, _actions_rx, submitted, decoded) = two_submitted_bodies(None).await;
    let pool = task.work.memory_pool().clone();
    let leased = block_leased;
    assert!(
        pool.consumer_leased(Consumer::Consensus) > 0,
        "the commit-window bodies decode onto Consensus leases"
    );

    // Height 2's apply fails while its submission is still out, and then a
    // reset clears height 1. Each body leaves the sequencer, but the driver
    // still holds both decoded blocks.
    task.state
        .sequencer_mut()
        .release_applying_blocks_from(block::Height(2));
    let changes = task.state.sequencer_mut().take_payload_changes();
    task.apply_payload_changes(changes);
    let mut operations = Vec::new();
    task.state
        .destructive_reset_to(block::Height(0), false, &mut operations);
    task.execute(operations).await;
    let changes = task.state.sequencer_mut().take_payload_changes();
    task.apply_payload_changes(changes);
    assert!(task.payloads.entries.is_empty(), "IO holds no payload");
    assert_eq!(
        leased(&pool),
        decoded.iter().sum::<u64>(),
        "the leases cover exactly the decoded blocks the driver holds"
    );
    assert_eq!(
        pool.consumer_leased(Consumer::Consensus),
        0,
        "a detached submission leaves Consensus to the heights' next bodies"
    );

    let mut submitted = submitted.into_iter();
    let complete = |task: &mut SequencerIO, (owner, source, token, block): Submitted| {
        let height = block.coinbase_height().unwrap();
        assert!(task.state.sequencer_mut().finish_submission(
            owner,
            source,
            token,
            height,
            block.hash()
        ));
        let changes = task.state.sequencer_mut().take_payload_changes();
        task.apply_payload_changes(changes);
        block
    };

    // Height 1 commits. State still holds its block, but the block left the
    // pipeline, so its lease returns.
    let committed = complete(&mut task, submitted.next().unwrap());
    assert_eq!(leased(&pool), decoded.iter().sum::<u64>());
    committed.leave_pipeline();
    assert_eq!(leased(&pool), decoded[1], "a commit returns the lease");

    // Height 2 fails, and a queued script check still holds its block after
    // the completion, so its lease lasts until that check drops.
    let failed = complete(&mut task, submitted.next().unwrap());
    let script_check = failed.transaction(0).unwrap();
    drop(failed);
    assert_eq!(
        leased(&pool),
        decoded[1],
        "detached verifier work keeps the lease"
    );
    drop(script_check);
    assert_eq!(leased(&pool), 0, "the last holder returns the lease");
    drop(committed);
}

/// A completion that fails while its body is still in `applying` releases
/// the body, but detached verifier work, such as a queued script check, can
/// still hold the decoded block. The lease for the decoded bytes then lasts
/// until that work drops the block (F-902).
#[tokio::test]
async fn a_failed_apply_keeps_its_lease_while_verifier_work_holds_the_block() {
    use crate::zakura::memory::Consumer;

    let (mut task, _actions_rx, mut submitted, decoded) = two_submitted_bodies(None).await;
    let pool = task.work.memory_pool().clone();
    let (owner, source, token, block) = submitted.remove(0);
    let script_check = block.transaction(0).unwrap();
    let height = block.coinbase_height().unwrap();
    let hash = block.hash();
    drop(block);
    let outcome = BlockApplyOutcome::retryable(zakura_header_chain::TransientBodyFailure {
        hash,
        evidence: zakura_header_chain::EvidenceId::from_digest([0xa3; 32]),
        kind: zakura_header_chain::TransientBodyFailureKind::VerifierUnavailable,
        availability: zakura_header_chain::BodyUnavailableSummary::default(),
    });
    finish_apply(
        &mut task,
        owner,
        source,
        token,
        height,
        hash,
        outcome,
        BTreeSet::new(),
        None,
        Some((owner, zakura_header_chain::StateVersion::new(8))),
        Some(owner.authority.body_work_epoch),
    )
    .await;
    assert!(
        task.payloads.entries.is_empty(),
        "the failure drops both bodies"
    );
    assert_eq!(
        block_leased(&pool),
        decoded[0] + decoded[1],
        "the script check keeps block 1's lease, and the driver block 2's"
    );
    assert_eq!(
        pool.consumer_leased(Consumer::Consensus),
        0,
        "the leases leave Consensus to the heights' next bodies"
    );
    drop(script_check);
    assert_eq!(
        block_leased(&pool),
        decoded[1],
        "the last holder returns the lease"
    );
    drop(submitted);
    assert_eq!(block_leased(&pool), 0);
}

/// A committed block leaves the pipeline before the driver reports the
/// commit, and state can still hold it then. The body's release drops its
/// lease at once (F-902): no part moves to `BlockSync`, which the move would
/// charge above its cap, and a full pool counts no unmoved drain.
#[tokio::test]
async fn a_committed_release_drops_its_lease_while_state_holds_the_block() {
    use crate::zakura::memory::{Consumer, PoolEvent, PoolObserver};

    /// The bytes moves from `Consensus` to `BlockSync` took.
    #[derive(Debug, Default)]
    struct MovedToBlockSync(std::sync::atomic::AtomicU64);

    impl PoolObserver for MovedToBlockSync {
        fn observe(&self, event: PoolEvent) {
            if let PoolEvent::Moved {
                from: Consumer::Consensus,
                to: Consumer::BlockSync,
                bytes,
                ..
            } = event
            {
                self.0
                    .fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }

    for shared_space_full in [false, true] {
        let recorder = super::super::super::tests::gauge_recorder::GaugeRecorder::default();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let moved = Arc::new(MovedToBlockSync::default());
        let (mut task, _actions_rx, mut submitted, _) =
            two_submitted_bodies(Some(moved.clone())).await;
        let pool = task.work.memory_pool().clone();
        let filler = shared_space_full.then(|| {
            pool.try_acquire(
                Consumer::BlockSync,
                None,
                TWO_BODY_POOL_BYTES - pool.consumer_leased(Consumer::BlockSync),
            )
            .expect("block sync's cap is the whole shared space")
        });
        let filled = filler.as_ref().map_or(0, |filler| filler.bytes());

        let (owner, source, token, state_block) = submitted.remove(0);
        // The driver takes the committed block out of the pipeline, and then
        // reports the commit while state still holds the block.
        state_block.leave_pipeline();
        let height = state_block.coinbase_height().unwrap();
        let hash = state_block.hash();
        let outcome = BlockApplyOutcome::committed(zakura_header_chain::VerifiedBodyEvidence {
            hash,
            evidence: zakura_header_chain::EvidenceId::from_digest([0xa4; 32]),
        });
        finish_apply(
            &mut task,
            owner,
            source,
            token,
            height,
            hash,
            outcome,
            BTreeSet::new(),
            None,
            Some((owner, zakura_header_chain::StateVersion::new(8))),
            Some(owner.authority.body_work_epoch),
        )
        .await;

        assert_eq!(task.payloads.entries.len(), 1, "block 1's body left");
        assert_eq!(
            block_leased(&pool) - filled,
            task.payloads
                .leases
                .values()
                .map(|(_, lease)| lease.bytes())
                .sum::<u64>(),
            "only block 2's body holds a lease while state holds block 1"
        );
        assert_eq!(
            moved.0.load(std::sync::atomic::Ordering::Relaxed),
            0,
            "no part of a committed block's lease moves to block sync"
        );
        assert_eq!(
            recorder.bytes("sync.block.consensus.drain_unmoved_bytes"),
            0,
            "a committed block's lease counts no unmoved drain"
        );
        drop(state_block);
        drop(filler);
    }
}

/// A submitted body as the driver receives it.
type Submitted = (
    zakura_header_chain::BodyWorkOwner,
    zakura_header_chain::SourceId,
    BlockApplyToken,
    BlockHandle,
);

/// A decoded body whose lease BlockSync's own cap refuses waits for
/// BlockSync's own releases without marking BlockSync waiting, so rule 3
/// holds nobody back for it. A refusal on contention holds a wait token
/// (`02 §5`). Either refusal arms the notifier the run loop awaits.
#[tokio::test]
async fn a_lease_refusal_marks_block_sync_waiting_only_on_contention() {
    use crate::zakura::memory::{Consumer, ConsumerSpec, MemoryPool, PoolConfig};

    for contended in [true, false] {
        // `S` is 10,000 bytes. On contention Serving holds all but 500 of
        // them. Otherwise another body holds 1,000 of BlockSync's 1,500.
        // Consensus holds only the floor's headroom, which a body above the
        // commit window leaves free.
        let block_sync_cap = if contended { 10_000 } else { 1_500 };
        let consensus = super::super::admission::FLOOR_CONSENSUS_HEADROOM_BYTES;
        let pool = MemoryPool::new(
            PoolConfig::new(consensus + 10_000, 0)
                .with_consumer(Consumer::Consensus, ConsumerSpec::reserved(consensus))
                .with_consumer(
                    Consumer::BlockSync,
                    ConsumerSpec::bulk(0, block_sync_cap, 1),
                )
                .with_consumer(Consumer::Serving, ConsumerSpec::bulk(0, 10_000, 1)),
        );
        let other = if contended {
            pool.try_acquire_serving(&ZakuraPeerId::new(vec![1; 32]).unwrap(), None, 0, 9_500)
        } else {
            pool.try_acquire(Consumer::BlockSync, None, 1_000)
        }
        .unwrap();
        let (_body_tx, body_rx) = mpsc::channel(1);
        let (_control_tx, control_rx) = mpsc::unbounded_channel();
        let (actions, _actions_rx) = mpsc::channel(8);
        let frontiers = genesis_frontiers();
        let (view_tx, _view_rx) = watch::channel(initial_view(frontiers, &Default::default()));
        let mut task = SequencerIO::new(
            Sequencer::new(block::Height(0), 2),
            Arc::new(WorkQueue::new(
                block::Height(0),
                ByteBudget::new(u64::MAX),
                pool.clone(),
            )),
            Arc::new(PeerRegistry::new()),
            actions,
            ThroughputMeter::new(Instant::now()),
            frontiers,
            Some(super::super::test_work_scope()),
            crate::zakura::header_sync::SeededRetryJitter::new([0; 32]),
            Arc::new(crate::zakura::block_sync::BlockSyncClock),
            body_rx,
            control_rx,
            Arc::new(std::sync::atomic::AtomicU64::new(0)),
            Arc::new(std::sync::atomic::AtomicU64::new(0)),
            view_tx,
            Duration::from_secs(60),
            ZakuraTrace::noop(),
            crate::zakura::block_sync::test_decoded_pool(),
        );
        // A raw body's lease that the decoded copy grows by 1,000 bytes.
        let mut lease = pool.try_acquire(Consumer::BlockSync, None, 400).unwrap();
        let version = pool.capacity_version();
        let shortfall = lease_decoded_body(&mut lease, 1_400, Admission::WithinLimit, &pool)
            .expect_err("the pool can't fund the decoded copy");
        let notified = pool.notifier(Consumer::BlockSync).notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        task.wait_on_pool(version, shortfall);

        let (_, consumer, token) = task
            .pool_capacity_blocked
            .as_ref()
            .expect("the refusal blocks submission");
        assert_eq!(*consumer, Consumer::BlockSync);
        assert_eq!(token.is_some(), contended);
        assert_eq!(
            pool.snapshot().consumers[Consumer::BlockSync.index()].waiting,
            contended,
            "only contention marks BlockSync waiting"
        );
        drop(other);
        assert!(
            futures::poll!(notified.as_mut()).is_ready(),
            "the release wakes the task (contended: {contended})"
        );
        drop(task);
        drop(lease);
    }
}

/// A raw body at `height`, decoded from the Mainnet block `bytes`, whose
/// input-queue charge counts into `input_bytes`. Returns its wire bytes too.
fn raw_sequenced_body(
    height: u32,
    bytes: &[u8],
    input_bytes: &Arc<std::sync::atomic::AtomicU64>,
) -> (SequencedBody, u64) {
    let block: Arc<block::Block> = Arc::new(bytes.zcash_deserialize_into().unwrap());
    let raw = DecodedBlockPayload::of_block(&block);
    // usize always fits in u64 on supported targets.
    let wire_bytes = raw.block_len() as u64;
    let body = SequencedBody::new_queued(
        super::super::test_work_owner(),
        zakura_header_chain::SourceId::from_digest([1; 32]),
        block::Height(height),
        block.hash(),
        block.header.previous_block_hash,
        BufferedBlockBody::RawFramePayload(raw),
        wire_bytes,
        None,
        ZakuraPeerId::new(vec![1; 32]).unwrap(),
        Instant::now(),
        input_bytes.clone(),
        Arc::new(std::sync::atomic::AtomicU64::new(0)),
    );
    (body, wire_bytes)
}

/// A sequencer whose commit window ends at height 1, with raw bodies at
/// heights 1 and 2 in `applying`. Height 2 sits above the window, and
/// `Consumer::Consensus` leaves less than the floor's headroom free, so only
/// `Consumer::BlockSync` can fund height 2's decoded copy. A `blocker` lease
/// of `blocker_bytes` stops it. Uncontended, the blocker is BlockSync's, and
/// with height 2's lease it fills BlockSync's cap. Contended, the blocker is
/// `Consumer::Serving`'s, and with height 2's lease it fills `S`.
struct AboveWindowRefusal {
    task: SequencerIO,
    pool: crate::zakura::memory::MemoryPool,
    blocker: crate::zakura::memory::PoolLease,
    actions_rx: mpsc::Receiver<BlockSyncAction>,
    body_tx: mpsc::Sender<SequencedBody>,
    input_bytes: Arc<std::sync::atomic::AtomicU64>,
    refused_wire_bytes: u64,
}

fn above_window_refusal(
    contended: bool,
    action_capacity: usize,
    blocker_bytes: u64,
) -> AboveWindowRefusal {
    use crate::zakura::memory::{Consumer, ConsumerSpec, MemoryPool, PoolConfig};
    use zakura_chain::parameters::checkpoint::list::CheckpointList;

    let input_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let (first, _) = raw_sequenced_body(1, BLOCK_MAINNET_1_BYTES.as_slice(), &input_bytes);
    let (mut refused, refused_wire_bytes) =
        raw_sequenced_body(2, BLOCK_MAINNET_2_BYTES.as_slice(), &input_bytes);
    let consensus = super::super::admission::FLOOR_CONSENSUS_HEADROOM_BYTES / 2;
    let block_sync_cap = refused_wire_bytes + blocker_bytes;
    let config = |shared| {
        PoolConfig::new(consensus + shared, 0)
            .with_consumer(Consumer::Consensus, ConsumerSpec::reserved(consensus))
            .with_consumer(
                Consumer::BlockSync,
                ConsumerSpec::bulk(0, block_sync_cap, 1),
            )
    };
    let pool = MemoryPool::new(if contended {
        config(block_sync_cap)
            .with_consumer(Consumer::Serving, ConsumerSpec::bulk(0, block_sync_cap, 1))
    } else {
        config(2 * block_sync_cap)
    });
    refused.body_lease = Some(
        pool.try_acquire(Consumer::BlockSync, Some(1), refused_wire_bytes)
            .expect("BlockSync's cap fits the body's wire bytes"),
    );
    let blocker = if contended {
        pool.try_acquire_serving(
            &ZakuraPeerId::new(vec![2; 32]).unwrap(),
            None,
            0,
            blocker_bytes,
        )
    } else {
        pool.try_acquire(Consumer::BlockSync, None, blocker_bytes)
    }
    .expect("the pool fits the blocker");
    let checkpoints = CheckpointList::from_list([
        (block::Height(0), block::Hash([1; 32])),
        (block::Height(1), first.hash),
    ])
    .expect("the test list is valid");
    let frontiers = genesis_frontiers();
    let (body_tx, body_rx) = mpsc::channel(1);
    let (_control_tx, control_rx) = mpsc::unbounded_channel();
    let (actions, actions_rx) = mpsc::channel(action_capacity);
    let (view_tx, _view_rx) = watch::channel(initial_view(frontiers, &Default::default()));
    let mut task = SequencerIO::new(
        Sequencer::new(block::Height(0), 8)
            .with_commit_window(crate::zakura::CommitWindow::new(Arc::new(checkpoints))),
        Arc::new(WorkQueue::new(
            block::Height(0),
            ByteBudget::new(u64::MAX),
            pool.clone(),
        )),
        Arc::new(PeerRegistry::new()),
        actions,
        ThroughputMeter::new(Instant::now()),
        frontiers,
        Some(super::super::test_work_scope()),
        crate::zakura::header_sync::SeededRetryJitter::new([0; 32]),
        Arc::new(crate::zakura::block_sync::BlockSyncClock),
        body_rx,
        control_rx,
        input_bytes.clone(),
        Arc::new(std::sync::atomic::AtomicU64::new(0)),
        view_tx,
        Duration::from_secs(60),
        ZakuraTrace::noop(),
        crate::zakura::block_sync::test_decoded_pool(),
    );
    for mut body in [first, refused] {
        body.leave_queue();
        task.handle_accept_body(body);
    }
    AboveWindowRefusal {
        task,
        pool,
        blocker,
        actions_rx,
        body_tx,
        input_bytes,
        refused_wire_bytes,
    }
}

/// A raw body whose lease no consumer can grow decodes once. Each later pass
/// tries the lease at the measured decoded size first, so it doesn't decode
/// the body again only to drop the copy (#3047 fleet A/B).
#[tokio::test]
async fn a_refused_lease_decodes_its_body_once() {
    use crate::zakura::memory::Consumer;

    let mut fixture = above_window_refusal(false, 8, 0);
    let decoded_pool = fixture.task.decoded_pool.clone();
    let version = decoded_pool.capacity_version();
    for _ in 0..5 {
        fixture.task.submit_pending_blocks().await;
    }

    // Dropping a decoded copy releases its decoded-pool charge, which bumps
    // the pool's capacity version once.
    assert_eq!(
        decoded_pool.capacity_version() - version,
        1,
        "five passes decode the refused body once"
    );
    let Ok(BlockSyncAction::SubmitBlock { block, .. }) = fixture.actions_rx.try_recv() else {
        panic!("the commit-window body submits");
    };
    let first: block::Block = BLOCK_MAINNET_1_BYTES.zcash_deserialize_into().unwrap();
    assert_eq!(block.hash(), first.hash());
    assert!(
        fixture.actions_rx.try_recv().is_err(),
        "the refused body never submits"
    );
    let (_, consumer, _) = fixture
        .task
        .pool_capacity_blocked
        .as_ref()
        .expect("the refused lease blocks submission");
    assert_eq!(*consumer, Consumer::BlockSync);
    assert_eq!(
        fixture.pool.consumer_leased(Consumer::BlockSync),
        fixture.refused_wire_bytes,
        "the refused lease keeps only its wire bytes"
    );
    assert_eq!(fixture.pool.consumer_leased(Consumer::Consensus), 0);
}

/// The task reads a queued body before it reruns the submission pass for a
/// memory-pool wake. A wake fires on any consumer's release, so it must not
/// hold input back (#3047 fleet A/B). Here the wake's pass would submit the
/// refused body into a full verifier queue and wait there, with the queued
/// body still unread.
#[tokio::test]
async fn a_queued_body_is_read_before_a_pool_wake_reruns_submission() {
    use std::{future::Future, sync::atomic::Ordering, task::Poll};

    let mut fixture = above_window_refusal(false, 1, 100_000);
    fixture.task.submit_pending_blocks().await;
    assert!(fixture.task.pool_capacity_blocked.is_some());
    // Height 1's submission fills the verifier queue.
    assert_eq!(fixture.task.actions.capacity(), 0);

    let (queued, _) = raw_sequenced_body(3, BLOCK_MAINNET_3_BYTES.as_slice(), &fixture.input_bytes);
    fixture.body_tx.try_send(queued).unwrap();
    assert!(fixture.input_bytes.load(Ordering::Acquire) > 0);
    // The release wakes the refused lease, which can now grow.
    drop(fixture.blocker);

    let mut running = Box::pin(fixture.task.run());
    std::future::poll_fn(|cx| {
        assert!(running.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    assert_eq!(
        fixture.input_bytes.load(Ordering::Acquire),
        0,
        "the task reads the queued body first"
    );
    drop(running);
    drop(fixture.actions_rx);
}

/// A task parked on the action channel leases nothing, so it holds no pool
/// wait token, and rule 3 holds no consumer back for it (`02 §5`, F-907).
/// Here a contended refusal marks BlockSync waiting, then required evidence
/// parks on a full action channel.
#[tokio::test]
async fn parked_evidence_ends_the_memory_wait() {
    use crate::zakura::memory::{Consumer, MemoryPool};

    let waiting =
        |pool: &MemoryPool| pool.snapshot().consumers[Consumer::BlockSync.index()].waiting;
    let mut fixture = above_window_refusal(true, 1, 100_000);
    fixture.task.submit_pending_blocks().await;
    assert!(waiting(&fixture.pool), "contention marks BlockSync waiting");
    let Ok(BlockSyncAction::SubmitBlock {
        owner,
        source,
        token,
        block,
    }) = fixture.actions_rx.try_recv()
    else {
        panic!("the commit-window body submits");
    };
    fixture
        .task
        .actions
        .try_send(BlockSyncAction::Misbehavior {
            conn_id: None,
            peer: ZakuraPeerId::new(vec![0xee; 32]).unwrap(),
            reason: BlockSyncMisbehavior::InvalidBlock,
        })
        .expect("the filler fills the action channel");
    let hash = block.hash();
    let outcome = BlockApplyOutcome::retryable(zakura_header_chain::TransientBodyFailure {
        hash,
        evidence: zakura_header_chain::EvidenceId::from_digest([0xa2; 32]),
        kind: zakura_header_chain::TransientBodyFailureKind::VerifierUnavailable,
        availability: zakura_header_chain::BodyUnavailableSummary::default(),
    });
    let completion = finish_apply(
        &mut fixture.task,
        owner,
        source,
        token,
        block.coinbase_height().unwrap(),
        hash,
        outcome,
        BTreeSet::new(),
        None,
        Some((owner, zakura_header_chain::StateVersion::new(8))),
        Some(owner.authority.body_work_epoch),
    );
    tokio::pin!(completion);

    assert!(
        futures::poll!(completion.as_mut()).is_pending(),
        "the retry record waits for the driver"
    );
    assert!(
        !waiting(&fixture.pool),
        "the parked task no longer marks BlockSync waiting"
    );
    assert!(matches!(
        fixture.actions_rx.recv().await,
        Some(BlockSyncAction::Misbehavior { .. })
    ));
    let (_, recorded) = tokio::join!(completion, fixture.actions_rx.recv());
    assert!(matches!(
        recorded,
        Some(BlockSyncAction::RecordBodyUnavailable { .. })
    ));
}

use super::*;

#[test]
fn missing_vct_delivery_recovers_but_incoherent_delivery_fails_closed() {
    let _init_guard = zakura_test::init();
    let network = Network::new_regtest(Default::default());
    let state = FinalizedState::new(&Config::ephemeral(), &network).unwrap();
    let genesis = regtest_genesis_block();
    let height = genesis.coinbase_height().unwrap();
    let writer = header_writer(&state, &network, height, &genesis);
    let mut selected = writer
        .runtime
        .selected_auxiliary_window(height, genesis.hash())
        .unwrap()
        .unwrap();
    assert!(
        matches!(HeaderChainWriter::prepare_vct_auxiliary_window(height, Some(selected.clone())),
        Ok(VctAuxiliaryWindowRead::Missing { height: missing }) if missing == height)
    );
    let delivery = zakura_header_chain::AuxDelivery::new(
        EvidenceId::from_digest([0xa1; 32]),
        genesis.hash(),
        SourceId::from_digest([0xa2; 32]),
        zakura_header_chain::BodyWorkAuthority::for_snapshot(&selected.engine_snapshot)
            .bind(1, std::num::NonZeroU64::new(1).unwrap())
            .into(),
        zakura_header_chain::BodySizeHint::Unknown,
        Some(zakura_header_chain::TreeAuxRecordV1 {
            height,
            sapling_root: Default::default(),
            orchard_root: Default::default(),
            ironwood_root: Default::default(),
            sapling_tx_count: 0,
            orchard_tx_count: 0,
            ironwood_tx_count: 0,
            auth_data_root: genesis.auth_data_root(),
        }),
    );
    selected.delivery_header.auxiliary_deliveries.push(delivery);
    let VctAuxiliaryWindowRead::Ready(window) =
        HeaderChainWriter::prepare_vct_auxiliary_window(height, Some(selected.clone())).unwrap()
    else {
        panic!("the coherent replacement makes the missing roots available");
    };
    assert!(window.delivery_roots(height, genesis.hash()).is_some());

    selected.delivery_header.auxiliary_deliveries[0].header_hash = block::Hash([0xff; 32]);
    assert!(matches!(
        HeaderChainWriter::prepare_vct_auxiliary_window(height, Some(selected)),
        Err(HeaderChainStoreError::Store(
            zakura_header_chain::StoreError::Incoherent(
                "selected VCT delivery disagrees with its retained header"
            )
        ))
    ));
}

#[test]
fn only_new_vct_failure_evidence_starts_a_repair_episode() {
    assert_eq!(
        vct_failure_repair_trigger(&ApplyResult::Committed),
        Some(VctRepairTrigger::RejectedDelivery)
    );
    assert_eq!(
        vct_failure_repair_trigger(&ApplyResult::NoChange(
            zakura_header_chain::NoChangeReceipt {
                state_version: StateVersion::new(1),
                idempotency_key: None,
            }
        )),
        Some(VctRepairTrigger::MissingRootObserved),
        "replayed evidence must not retire an in-flight replacement"
    );
}

#[tokio::test]
async fn attachment_failure_exits_with_a_typed_error_before_publication() {
    let _init_guard = zakura_test::init();
    let network = Network::new_regtest(Default::default());
    let finalized_state = FinalizedState::new(&Config::ephemeral(), &network)
        .expect("the empty finalized-state fixture opens");
    let live = NonFinalizedState::new(&network);
    let (chain_tip_sender, _latest_tip, _tip_change) = ChainTipSender::new(None, &network);
    let (non_finalized_state_sender, _non_finalized_state_receiver) = watch::channel(live.clone());
    let (snapshot_sender, snapshot_receiver) = watch::channel(None);
    let (view_sender, view_receiver) = watch::channel(None);
    let (reader_sender, reader_receiver) = watch::channel(None);
    let (runtime_status_sender, runtime_status_receiver) = watch::channel(
        zakura_node_services::sync_lifecycle::HeaderRuntimeStatus::Detached {
            epoch: zakura_node_services::sync_lifecycle::LifecycleEpoch::INITIAL,
            reason:
                zakura_node_services::sync_lifecycle::HeaderRuntimeDetachedReason::AttachmentPending,
        },
    );
    let (
        mut senders,
        _invalid_reset_receiver,
        _rejected_receiver,
        _vct_repair_receiver,
        _block_commit_receiver,
        task_failure,
        task,
    ) = BlockWriteSender::spawn_with_header_chain(
        finalized_state,
        live,
        chain_tip_sender,
        non_finalized_state_sender,
        true,
        None,
        None,
        true,
        HeaderChainObservers::new(
            snapshot_sender,
            view_sender,
            reader_sender,
            runtime_status_sender,
        ),
    );

    drop(senders.finalized.take());
    let task = task.expect("the writer task was spawned");
    let held_handle = task.clone();
    let observed = tokio::time::timeout(Duration::from_secs(5), task_failure.wait())
        .await
        .expect("writer failure reaches supervision while a clone holds its join handle");
    assert!(observed
        .to_string()
        .contains("finalized state has no authenticated genesis"));
    drop(held_handle);
    let task = Arc::into_inner(task).expect("the fixture owns the only writer-task handle");
    let result = task.join().expect("attachment failure does not panic");

    assert!(matches!(
        result,
        BlockWriteTaskExit::HeaderChainAttachmentFailed(HeaderChainAttachmentError::MissingGenesis)
    ));
    assert_eq!(
        task_failure
            .get()
            .expect("every service clone can observe the failure")
            .to_string(),
        "block writer failed: finalized state has no authenticated genesis header at semantic handoff"
    );
    assert!(snapshot_receiver.borrow().is_none());
    assert!(view_receiver.borrow().is_none());
    assert!(reader_receiver.borrow().is_none());
    assert!(matches!(
        &*runtime_status_receiver.borrow(),
        zakura_node_services::sync_lifecycle::HeaderRuntimeStatus::Failed { error, .. }
            if error.contains("finalized state has no authenticated genesis header")
    ));
}

#[test]
fn rolled_back_full_state_reports_divergence_before_resizing_the_context() {
    use crate::service::finalized_state::{
        FallibleDiskValue, RawBytes, WriteDisk, HEADER_ENGINE_META, HEADER_VALIDATION_CONTEXT,
    };

    let _init_guard = zakura_test::init();
    let network = Network::new_regtest(Default::default());
    let mut finalized_state = FinalizedState::new(&Config::ephemeral(), &network)
        .expect("the fixture finalized state opens");
    let genesis = regtest_genesis_block();
    finalized_state
        .commit_finalized_direct(
            CheckpointVerifiedBlock::from(genesis.clone()).into(),
            None,
            None,
            "divergence fixture genesis",
        )
        .expect("genesis commits");
    let mut block1 = genesis.make_fake_child();
    Arc::make_mut(&mut Arc::make_mut(&mut block1).header).time += chrono::Duration::seconds(1);
    finalized_state
        .commit_finalized_direct(
            CheckpointVerifiedBlock::from(block1.clone()).into(),
            None,
            None,
            "divergence fixture block one",
        )
        .expect("block one commits");
    let live = NonFinalizedState::new(&network);
    drop(
        HeaderChainWriter::attach_at_semantic_handoff(&finalized_state, &live)
            .expect("the header engine attaches from authenticated finalized state"),
    );

    // Model a full state rolled back below the persisted header finality, with a
    // validation context that is shorter than the current build retains.
    let disk = finalized_state.db.header_chain_disk_db();
    let store = HeaderChainStore::new(disk.clone());
    let mut metadata = store.metadata().expect("the attached store has metadata");
    metadata.frontiers.finalized = Frontier::new(block::Height(2), block::Hash([0x2d; 32]));
    let metadata_cf = disk
        .cf_handle(HEADER_ENGINE_META)
        .expect("the header-chain metadata column exists");
    let context_cf = disk
        .cf_handle(HEADER_VALIDATION_CONTEXT)
        .expect("the validation context column exists");
    let mut batch = DiskWriteBatch::new();
    batch.zs_insert(
        &metadata_cf,
        RawBytes::new_raw_bytes(Vec::new()),
        RawBytes::new_raw_bytes(metadata.encode().expect("the metadata encodes")),
    );
    batch.zs_delete(&context_cf, genesis.hash());
    disk.write(batch).expect("the rolled-back fixture writes");

    assert!(matches!(
        HeaderChainWriter::attach_at_semantic_handoff(&finalized_state, &live),
        Err(HeaderChainAttachmentError::FinalizedDivergence)
    ));
}

/// Attaching to a store that a format-5 release left behind backfills its narrower
/// validation context to the full retained span.
#[test]
fn attach_backfills_a_version_five_validation_context() {
    use crate::service::finalized_state::{
        FallibleDiskValue, RawBytes, WriteDisk, HEADER_ENGINE_META, HEADER_VALIDATION_CONTEXT,
    };

    let _init_guard = zakura_test::init();
    let network = Network::new_regtest(Default::default());
    let mut finalized_state = FinalizedState::new(&Config::ephemeral(), &network)
        .expect("the fixture finalized state opens");
    let predecessor_span = zakura_header_chain::MAX_POW_PREDECESSOR_CONTEXT_SPAN;
    // Commit the finalized anchor plus every retained predecessor below it.
    let mut hashes = Vec::new();
    let mut block = regtest_genesis_block();
    while hashes.len() <= predecessor_span {
        finalized_state
            .commit_finalized_direct(
                CheckpointVerifiedBlock::from(block.clone()).into(),
                None,
                None,
                "context resize fixture",
            )
            .expect("the fixture block commits");
        hashes.push(block.hash());
        block = block.make_fake_child();
        let header = Arc::make_mut(&mut Arc::make_mut(&mut block).header);
        header.time += chrono::Duration::seconds(1);
        if let Some(history_root) = finalized_state.db.history_tree().hash() {
            header.commitment_bytes = <[u8; 32]>::from(history_root).into();
        }
    }
    let live = NonFinalizedState::new(&network);
    drop(
        HeaderChainWriter::attach_at_semantic_handoff(&finalized_state, &live)
            .expect("the header engine attaches from authenticated finalized state"),
    );

    let disk = finalized_state.db.header_chain_disk_db();
    let context_cf = disk
        .cf_handle(HEADER_VALIDATION_CONTEXT)
        .expect("the validation context column exists");
    let context_rows = || {
        disk.raw_range_cf(&context_cf, &[], None)
            .expect("the validation context rows read")
            .len()
    };
    assert_eq!(context_rows(), predecessor_span);

    // Format 5 retained only ZIP 218's averaging window and its median-time span.
    let version_five_span = zakura_chain::parameters::POST_NU7_POW_AVERAGING_WINDOW
        + zakura_header_chain::POW_MEDIAN_BLOCK_SPAN
        - 1;
    let mut metadata = HeaderChainStore::new(disk.clone())
        .metadata()
        .expect("the attached store has metadata");
    metadata.disk_format = HeaderChainDiskVersion(5);
    let metadata_cf = disk
        .cf_handle(HEADER_ENGINE_META)
        .expect("the header-chain metadata column exists");
    let mut batch = DiskWriteBatch::new();
    batch.zs_insert(
        &metadata_cf,
        RawBytes::new_raw_bytes(Vec::new()),
        RawBytes::new_raw_bytes(metadata.encode().expect("the metadata encodes")),
    );
    for hash in &hashes[..predecessor_span - version_five_span] {
        batch.zs_delete(&context_cf, *hash);
    }
    disk.write(batch).expect("the version-five fixture writes");
    assert_eq!(context_rows(), version_five_span);

    drop(
        HeaderChainWriter::attach_at_semantic_handoff(&finalized_state, &live)
            .expect("startup migrates and backfills the version-five store"),
    );
    assert_eq!(context_rows(), predecessor_span);
}

#[test]
fn vct_aux_selection_prefers_authenticated_complete_nonrejected_provenance() {
    let delivery = |byte: u8, status_code: u8, has_aux: bool| {
        let delivery = zakura_header_chain::AuxDelivery::new(
            EvidenceId::from_digest([byte; 32]),
            block::Hash([1; 32]),
            zakura_header_chain::SourceId::from_digest([byte; 32]),
            zakura_header_chain::BodyWorkOwner {
                authority: zakura_header_chain::BodyWorkAuthority {
                    header: zakura_header_chain::HeaderWorkAuthority {
                        header_generation: HeaderGeneration::new(2),
                        branch: zakura_header_chain::BranchId::new(
                            block::Hash([4; 32]),
                            block::Hash([5; 32]),
                        ),
                    },
                    verified_generation: VerifiedGeneration::new(3),
                    body_work_epoch: zakura_header_chain::BodyWorkEpoch::default(),
                },
                session_id: 6,
                request_id: std::num::NonZeroU64::new(7).expect("seven is nonzero"),
            }
            .into(),
            zakura_header_chain::BodySizeHint::Unknown,
            has_aux.then_some(zakura_header_chain::TreeAuxRecordV1 {
                height: block::Height(1),
                sapling_root: zakura_chain::sapling::tree::Root::default(),
                orchard_root: zakura_chain::orchard::tree::Root::default(),
                ironwood_root: zakura_chain::ironwood::tree::Root::default(),
                sapling_tx_count: 0,
                orchard_tx_count: 0,
                ironwood_tx_count: 0,
                auth_data_root: zakura_chain::block::merkle::AuthDataRoot::from([0; 32]),
            }),
        );
        if status_code == 0 {
            delivery
        } else {
            delivery
                .test_only_with_outcome(
                    status_code,
                    [Some([byte.wrapping_add(7); 32]), None],
                    Some(block::Hash([10; 32])),
                )
                .expect("the test outcome is coherent")
        }
    };
    let rejected = delivery(1, 2, true);
    let unauthenticated = delivery(2, 0, true);
    let authenticated = delivery(3, 1, true);
    let incomplete = delivery(0, 1, false);

    assert_eq!(
        super::select_vct_auxiliary_delivery(vec![
            rejected,
            unauthenticated,
            authenticated,
            incomplete,
        ]),
        Some(authenticated)
    );
    assert_eq!(
        super::select_vct_auxiliary_delivery(vec![rejected, incomplete]),
        None
    );

    let mut window = VctAuxiliaryWindow {
        engine_snapshot: EngineSnapshot {
            mode: EngineMode::Integrated,
            state_version: StateVersion::new(1),
            header_generation: HeaderGeneration::new(2),
            verified_generation: VerifiedGeneration::new(3),
            frontiers: FrontierSet {
                finalized: Frontier::new(block::Height(0), block::Hash([0; 32])),
                header_best: Frontier::new(block::Height(1), block::Hash([1; 32])),
                verified_best: Frontier::new(block::Height(0), block::Hash([0; 32])),
            },
            header_best_score: ChainScore::new(SuffixWork::zero(), block::Hash([1; 32])),
            oldest_retained_height: block::Height(0),
            alarms: AlarmSet::default(),
        },
        delivery_header: regtest_genesis_block().header.clone(),
        delivery: authenticated,
        successor_height: None,
        successor: None,
    };
    assert_eq!(
        missing_vct_successor_retry(window.successor_height, block::Height(1)),
        (block::Height(2), VctWriteRetryCause::MissingSuccessor),
        "an absent successor header waits for header admission"
    );
    window.successor_height = Some(block::Height(2));
    assert_eq!(
        missing_vct_successor_retry(window.successor_height, block::Height(1)),
        (
            block::Height(2),
            VctWriteRetryCause::MissingRoot {
                trigger: VctRepairTrigger::MissingRootObserved
            }
        ),
        "a retained successor without usable auxiliary data polls the open repair episode; \
         a new episode would retire the header-sync repair task twice a second"
    );
    window.successor_height = None;
    let expected_roots = authenticated
        .tree_aux
        .map(|aux| (aux.sapling_root, aux.orchard_root, aux.ironwood_root))
        .expect("the authenticated fixture contains tree auxiliary data");
    assert_eq!(
        window.delivery_roots(block::Height(1), block::Hash([1; 32])),
        Some(expected_roots)
    );
    assert_eq!(
        window.delivery_roots(block::Height(2), block::Hash([1; 32])),
        None,
        "height-mismatched provenance fails closed"
    );
    assert_eq!(
        window.delivery_roots(block::Height(1), block::Hash([2; 32])),
        None,
        "hash-mismatched provenance fails closed"
    );
    let mut rejected_at_handoff = window.clone();
    rejected_at_handoff.delivery = unauthenticated;
    assert_eq!(
        unrecorded_vct_failure_repair(
            &rejected_at_handoff,
            VctAuxiliaryFailureAttribution::CurrentDelivery,
        ),
        Some((
            block::Height(1),
            VctRepairTrigger::UnrecordedRejectedDelivery(unauthenticated.delivery_id),
        )),
        "a handoff rejection without a successor boundary starts a replacement episode"
    );
    assert_eq!(
        unrecorded_vct_failure_repair(
            &rejected_at_handoff,
            VctAuxiliaryFailureAttribution::NoDelivery,
        ),
        None,
        "failure without an attributable delivery cannot request a replacement"
    );
    assert!(
        HeaderChainWriter::vct_authentication_request(
            &window,
            VctAuthenticationProof::NotAuthenticated,
        )
        .is_none(),
        "already authenticated metadata needs no new transition"
    );

    let successor_block = zakura_test::vectors::BLOCK_MAINNET_434873_BYTES
        .zcash_deserialize_into::<Arc<zakura_chain::block::Block>>()
        .expect("the successor fixture deserializes");
    let successor_height = successor_block
        .coinbase_height()
        .expect("the successor fixture has a height");
    let successor_delivery = zakura_header_chain::AuxDelivery::new(
        unauthenticated.delivery_id,
        successor_block.hash(),
        unauthenticated.source,
        unauthenticated.owner,
        unauthenticated.body_size,
        Some(zakura_header_chain::TreeAuxRecordV1 {
            height: successor_height,
            auth_data_root: successor_block.auth_data_root(),
            ..unauthenticated
                .tree_aux
                .expect("the unauthenticated fixture contains tree auxiliary data")
        }),
    );
    let successor = VctSuccessorWitness::from_delivery(
        successor_block.header.clone(),
        successor_height,
        successor_delivery,
    )
    .expect("the exact successor delivery constructs a witness");
    let auth_window = VctAuxiliaryWindow {
        engine_snapshot: window.engine_snapshot,
        delivery_header: window.delivery_header.clone(),
        delivery: unauthenticated,
        successor_height: Some(successor_height),
        successor: Some(successor.clone()),
    };
    assert!(HeaderChainWriter::vct_authentication_request(
        &auth_window,
        VctAuthenticationProof::NotAuthenticated,
    )
    .is_none());
    let proof = VctAuthenticationProof::Successor {
        delivery_id: unauthenticated.delivery_id,
        delivery_header_hash: unauthenticated.header_hash,
        boundary_hash: successor.hash,
        boundary_auth_data_root: successor
            .auth_data_root
            .expect("the successor fixture has an auth-data root"),
    };
    let wrong_proof = VctAuthenticationProof::Successor {
        delivery_id: unauthenticated.delivery_id,
        delivery_header_hash: block::Hash([0xff; 32]),
        boundary_hash: successor.hash,
        boundary_auth_data_root: successor
            .auth_data_root
            .expect("the successor fixture has an auth-data root"),
    };
    assert!(HeaderChainWriter::vct_authentication_request(&auth_window, wrong_proof).is_none());
    let (observation_id, request) =
        HeaderChainWriter::vct_authentication_request(&auth_window, proof)
            .expect("an exact positive successor proof produces evidence");
    let TransitionEvent::AuxEvidence(event) = request.event else {
        panic!("VCT authentication uses the sole auxiliary evidence transition");
    };
    let observation = event
        .observation()
        .expect("VCT authentication supplies an observation");
    assert_eq!(observation.deliveries(), [unauthenticated]);
    assert_eq!(observation.observation_id(), observation_id);
    assert_eq!(
        observation.verification(),
        zakura_header_chain::AuxVerificationFactV1::current_delivery_verified()
    );
}

#[test]
fn stale_vct_auxiliary_failure_evidence_has_zero_durable_effects() {
    let _init_guard = zakura_test::init();
    let network = Network::new_regtest(Default::default());
    let finalized_state = FinalizedState::new(&Config::ephemeral(), &network)
        .expect("the fixture finalized state opens");
    let anchor = regtest_genesis_block();
    let anchor_height = anchor
        .coinbase_height()
        .expect("the anchor has a coinbase height");
    let writer = header_writer(&finalized_state, &network, anchor_height, &anchor);
    let before = writer.runtime.publisher().snapshot();
    let mut stale = before.clone();
    stale.verified_generation = VerifiedGeneration::new(0);
    let current = zakura_header_chain::AuxDelivery::new(
        EvidenceId::from_digest([0x73; 32]),
        anchor.hash(),
        zakura_header_chain::SourceId::from_digest([0x74; 32]),
        zakura_header_chain::BodyWorkAuthority::for_snapshot(&stale)
            .bind(1, std::num::NonZeroU64::new(1).expect("one is nonzero"))
            .into(),
        zakura_header_chain::BodySizeHint::Unknown,
        None,
    );
    let no_boundary = writer
        .record_vct_auxiliary_failure(
            &VctAuxiliaryWindow {
                engine_snapshot: stale.clone(),
                delivery_header: anchor.header.clone(),
                delivery: current,
                successor_height: None,
                successor: None,
            },
            VctAuxiliaryFailureAttribution::CurrentDelivery,
            crate::error::VctCommitFailure::CurrentRoots,
        )
        .expect("missing boundary evidence has no durable outcome");
    assert_eq!(no_boundary, None);
    assert_eq!(writer.runtime.publisher().snapshot(), before);

    let mut successor_header = *anchor.header;
    successor_header.previous_block_hash = anchor.hash();
    successor_header.nonce = [0x75; 32].into();
    let successor = VctSuccessorWitness::from_header(
        Arc::new(successor_header),
        block::Height(1),
        zakura_chain::block::merkle::AuthDataRoot::from([0x76; 32]),
    );
    let result = writer
        .record_vct_auxiliary_failure(
            &VctAuxiliaryWindow {
                engine_snapshot: stale,
                delivery_header: anchor.header.clone(),
                delivery: current,
                successor_height: Some(block::Height(1)),
                successor: Some(successor),
            },
            VctAuxiliaryFailureAttribution::CurrentDelivery,
            crate::error::VctCommitFailure::CurrentRoots,
        )
        .expect("stale auxiliary evidence returns a typed receipt");

    assert!(matches!(result, Some(ApplyResult::Stale(_))));
    assert_eq!(
        writer.runtime.publisher().snapshot(),
        before,
        "stale auxiliary evidence publishes and mutates nothing"
    );
}

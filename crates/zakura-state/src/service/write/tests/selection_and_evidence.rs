use zakura_chain::recovery_tree::Ironwood;

use super::*;

#[test]
fn startup_restores_a_missing_full_state_side_path_idempotently() {
    let _init_guard = zakura_test::init();
    let network = Network::new_regtest(Default::default());
    let finalized_state = FinalizedState::new(&Config::ephemeral(), &network)
        .expect("the fixture finalized state opens");
    let anchor = regtest_genesis_block();
    let anchor_height = anchor
        .coinbase_height()
        .expect("the anchor has a coinbase height");
    let writer = header_writer(&finalized_state, &network, anchor_height, &anchor);
    let lease = writer
        .runtime
        .reader()
        .validation_context(anchor.hash())
        .expect("the anchor context read succeeds")
        .expect("the anchor context exists");
    let rules = HeaderRules::for_validation_lease(&lease)
        .expect("the regtest validation policy is coherent");
    let mut side_header = *anchor.header;
    side_header.previous_block_hash = anchor.hash();
    side_header.time += chrono::Duration::seconds(1);
    let side_header = Arc::new(side_header);
    let prepared = zakura_header_chain::prepare_headers(
        HeaderBatchInput::new(std::slice::from_ref(&side_header)),
        lease.parent(),
        &rules,
        &SystemClock,
    )
    .expect("the full-state side header passes shared validation");
    let side = prepared
        .headers()
        .first()
        .expect("the prepared side path contains its header");
    let path = vec![VerifiedHeaderRef {
        height: side.height,
        hash: side.hash,
        header: side_header,
    }];

    restore_verified_side_paths(
        &writer.runtime,
        &writer.config,
        vec![path.clone()],
        &[side.hash],
    )
    .expect("startup restores the authenticated full-state side path");
    writer
        .runtime
        .replace_full_state_retention_references(vec![side.hash]);
    let restored = writer.runtime.publisher().snapshot();
    assert!(writer
        .runtime
        .reader()
        .validation_context(side.hash)
        .expect("the restored side context reads")
        .is_some());

    restore_verified_side_paths(&writer.runtime, &writer.config, vec![path], &[side.hash])
        .expect("replaying the same startup repair is idempotent");
    assert_eq!(writer.runtime.publisher().snapshot(), restored);
}

#[test]
fn header_candidate_pressure_preserves_every_full_state_tip() {
    let _init_guard = zakura_test::init();
    let network = Network::new_regtest(Default::default());
    let finalized_state = FinalizedState::new(&Config::ephemeral(), &network)
        .expect("the fixture finalized state opens");
    let anchor = regtest_genesis_block();
    let anchor_height = anchor
        .coinbase_height()
        .expect("the anchor has a coinbase height");
    let writer = header_writer(&finalized_state, &network, anchor_height, &anchor);
    let lease = writer
        .runtime
        .reader()
        .validation_context(anchor.hash())
        .expect("the anchor context read succeeds")
        .expect("the anchor context exists");
    let rules = HeaderRules::for_validation_lease(&lease)
        .expect("the regtest validation policy is coherent");
    let child = |marker: u8| {
        let mut header = *anchor.header;
        header.previous_block_hash = anchor.hash();
        header.time += chrono::Duration::seconds(1);
        header.nonce.0[0] = marker;
        let header = Arc::new(header);
        let prepared = zakura_header_chain::prepare_headers(
            HeaderBatchInput::new(std::slice::from_ref(&header)),
            lease.parent(),
            &rules,
            &SystemClock,
        )
        .expect("the sibling header passes shared validation");
        let prepared_header = prepared
            .headers()
            .first()
            .expect("the prepared path contains its header");
        (
            header.clone(),
            VerifiedHeaderRef {
                height: prepared_header.height,
                hash: prepared_header.hash,
                header,
            },
        )
    };
    let (_, first) = child(1);
    let (_, second) = child(2);
    let full_state_tips = vec![first.hash, second.hash];
    restore_verified_side_paths(
        &writer.runtime,
        &writer.config,
        vec![vec![first.clone()], vec![second.clone()]],
        &full_state_tips,
    )
    .expect("startup restores both full-state branches");
    writer
        .runtime
        .replace_full_state_retention_references(full_state_tips);

    for marker in 10..10
        + u8::try_from(MAX_CANDIDATE_TIPS_V1)
            .expect("the production candidate bound fits in one byte")
    {
        let (header, candidate) = child(marker);
        let snapshot = writer.runtime.publisher().snapshot();
        let owner = header_owner(&snapshot, candidate.hash, u64::from(marker), 1);
        let batch = zakura_header_chain::prepare_headers(
            HeaderBatchInput::new(std::slice::from_ref(&header)),
            lease.parent(),
            &rules,
            &SystemClock,
        )
        .expect("the candidate header passes shared validation");
        let result = writer
            .runtime
            .apply(
                TransitionRequest {
                    expected_version: snapshot.state_version,
                    event: TransitionEvent::InsertHeaders(Box::new(InsertHeaders {
                        owner,
                        source: SourceId::from_digest([marker; 32]),
                        parent_hash: anchor.hash(),
                        target_tip_hash: candidate.hash,
                        completion: TargetCompletion::TargetComplete {
                            common_ancestor: Frontier::new(anchor_height, anchor.hash()),
                        },
                        batch,
                        aux: Vec::new(),
                    })),
                },
                &writer.context(),
            )
            .expect("header-only candidate pressure remains bounded");
        assert!(!matches!(result, ApplyResult::ResourceStalled(_)));
    }

    writer
        .runtime
        .verify_full_state_headers(&[first, second])
        .expect("candidate pressure preserves every full-state branch");
}

#[test]
fn same_lower_forward_resets_use_identical_branch_path() {
    let header = regtest_genesis_block().header.clone();
    let reference = |height: u32, hash: u8| VerifiedHeaderRef {
        height: block::Height(height),
        hash: block::Hash([hash; 32]),
        header: header.clone(),
    };
    let old = vec![reference(1, 1), reference(2, 2), reference(3, 3)];
    let direct_growth = vec![
        reference(1, 1),
        reference(2, 2),
        reference(3, 3),
        reference(4, 4),
    ];
    let lower = vec![reference(1, 1), reference(2, 12)];
    let same_height = vec![reference(1, 1), reference(2, 12), reference(3, 13)];
    let forward = vec![
        reference(1, 1),
        reference(2, 12),
        reference(3, 13),
        reference(4, 14),
    ];

    let hashes = |path: &[VerifiedHeaderRef]| {
        path.iter()
            .map(|header| header.hash)
            .collect::<Vec<_>>()
            .into_iter()
    };
    let (cause, changed_start) = classify_verified_change(hashes(&old), hashes(&direct_growth));
    assert_eq!(cause, VerifiedChangeCause::Grow);
    assert_eq!(changed_start, old.len());

    let (cause, changed_start) = classify_verified_change(hashes(&[]), hashes(&old));
    assert_eq!(
        (cause, changed_start),
        (VerifiedChangeCause::Grow, 0),
        "a path growing from the finalized tip changes every header"
    );
    for shorter in [&old[..2], &[]] {
        let (cause, changed_start) = classify_verified_change(hashes(&old), hashes(shorter));
        assert_eq!(
            (cause, changed_start),
            (VerifiedChangeCause::Reset, 0),
            "a rolled-back prefix is a reset, not growth"
        );
    }

    for reset in [&lower, &same_height, &forward] {
        let (cause, changed_start) = classify_verified_change(hashes(&old), hashes(reset));
        assert_eq!(changed_start, 0);
        let changed_path = &reset[changed_start..];
        assert_eq!(
            cause,
            VerifiedChangeCause::Reset,
            "height relative to the old tip cannot turn a divergent branch into growth"
        );
        assert_eq!(
            changed_path,
            reset.as_slice(),
            "every reset shape replaces the verified path from its exact branch identity"
        );
    }
}

#[test]
fn production_body_unavailability_writer_authenticates_exact_evidence() {
    let _init_guard = zakura_test::init();
    let network = Network::new_regtest(Default::default());
    let finalized_state = FinalizedState::new(&Config::ephemeral(), &network)
        .expect("the fixture finalized state opens");
    let anchor = regtest_genesis_block();
    let anchor_height = anchor
        .coinbase_height()
        .expect("the anchor has a coinbase height");
    let writer = header_writer(&finalized_state, &network, anchor_height, &anchor);
    let authority = crate::HeaderChainBodyEvidenceAuthority::new_test();
    let result = writer.apply_prepared_body_evidence(authority.from_registered_attempt(
        StateVersion::new(1),
        TransientBodyFailure {
            hash: anchor.hash(),
            evidence: EvidenceId::from_digest([0x72; 32]),
            kind: TransientBodyFailureKind::Storage,
            availability: BodyUnavailableSummary {
                attempts: 1,
                suppliers: 1,
                alarmed: false,
                ..Default::default()
            },
        },
    ));

    assert!(matches!(
        result,
        Err(HeaderChainStoreError::Transition(
            TransitionFailure::InvalidEvidence(InvalidTransitionEvidence::Body(
                BodyViolation::RetryConflictsWithVerified
            ))
        ))
    ));
}

#[test]
// IN-02: exact authenticated body evidence invalidates only body
// eligibility, and the resulting selected frontier proves reselection.
fn header_valid_body_invalidity_reselects_after_authenticated_evidence() {
    let _init_guard = zakura_test::init();
    let network = Network::new_regtest(Default::default());
    let finalized_state = FinalizedState::new(&Config::ephemeral(), &network)
        .expect("the fixture finalized state opens");
    let anchor = regtest_genesis_block();
    let anchor_height = anchor
        .coinbase_height()
        .expect("the regtest genesis block has a height");
    let writer = header_writer(&finalized_state, &network, anchor_height, &anchor);
    let initial = writer.runtime.publisher().snapshot();
    let anchor_frontier = initial.frontiers.finalized;
    let lease = writer
        .runtime
        .reader()
        .validation_context(anchor.hash())
        .expect("the anchor context read succeeds")
        .expect("the anchor context exists");
    let rules = HeaderRules::for_validation_lease(&lease)
        .expect("the regtest validation policy is coherent");
    let mut child_header = *anchor.header;
    child_header.previous_block_hash = anchor.hash();
    child_header.time += chrono::Duration::seconds(1);
    let child_header = Arc::new(child_header);
    let batch = zakura_header_chain::prepare_headers(
        HeaderBatchInput::new(std::slice::from_ref(&child_header)),
        lease.parent(),
        &rules,
        &SystemClock,
    )
    .expect("the exact child passes production header validation");
    let child = Frontier::new(
        anchor_height
            .next()
            .expect("the genesis fixture has a next height"),
        child_header.hash(),
    );
    let owner = header_owner(&initial, child.hash, 1, 2);
    writer
        .runtime
        .apply(
            TransitionRequest {
                expected_version: initial.state_version,
                event: TransitionEvent::InsertHeaders(Box::new(InsertHeaders {
                    owner,
                    source: SourceId::from_digest([3; 32]),
                    parent_hash: anchor.hash(),
                    target_tip_hash: child.hash,
                    completion: TargetCompletion::TargetComplete {
                        common_ancestor: anchor_frontier,
                    },
                    batch,
                    aux: Vec::new(),
                })),
            },
            &TransitionContext {
                config: &writer.config,
                clock: &SystemClock,
                full_state_authority: None,
                retention_references: &[],
            },
        )
        .expect("the header-only child commits");
    let selected = writer.runtime.publisher().snapshot();
    assert_eq!(selected.frontiers.header_best, child);

    let evidence = EvidenceId::from_digest([4; 32]);
    let rule = BodyRuleId::new("test.commitment_matching_invalid");
    let authority = crate::HeaderChainBodyEvidenceAuthority::new_test();
    let result = writer
        .apply_prepared_body_evidence(authority.from_full_verifier(
            selected.state_version,
            ConsensusBodyInvalid {
                hash: child.hash,
                evidence,
                rule: rule.clone(),
                source: SourceId::from_digest([5; 32]),
            },
        ))
        .expect("the exact verifier evidence reaches the production writer");
    assert!(matches!(result, ApplyResult::Committed));
    let rejected = writer.runtime.publisher().snapshot();
    assert_eq!(rejected.frontiers.header_best, anchor_frontier);
    assert_eq!(
        rejected.state_version,
        selected
            .state_version
            .checked_next()
            .expect("the bounded fixture version advances")
    );
    assert_eq!(
        rejected.header_generation,
        selected
            .header_generation
            .checked_next()
            .expect("the bounded fixture generation advances")
    );
}

#[test]
fn contextual_finalization_commits_full_state_header_rows_and_memory_together() {
    let _init_guard = zakura_test::init();
    // Every upgrade is active from the first block, so the recovery tree also starts there.
    let network = Network::new_regtest(
        ConfiguredActivationHeights {
            nu6_3: Some(1),
            ..Default::default()
        }
        .into(),
    );
    let dir = tempfile::TempDir::new().expect("a temporary directory is created");
    let config = Config {
        cache_dir: dir.path().to_path_buf(),
        ephemeral: false,
        ..Config::default()
    };
    let mut finalized_state =
        FinalizedState::new(&config, &network).expect("the fixture finalized state opens");
    let genesis = regtest_genesis_block();
    finalized_state
        .commit_finalized_direct(
            CheckpointVerifiedBlock::from(genesis.clone()).into(),
            None,
            None,
            "shared finalization fixture genesis",
        )
        .expect("genesis commits");
    let block1 = make_child(&genesis, &network, &finalized_state.db.history_tree());
    finalized_state
        .commit_finalized_direct(
            CheckpointVerifiedBlock::from(block1.clone()).into(),
            None,
            None,
            "shared finalization fixture block one",
        )
        .expect("block one commits");
    // The finalized chain only gets its recovery tree with the next block that it finalizes, so
    // the live chain starts without one.
    drop(finalized_state);
    let config = Config {
        recovery_trees: true,
        ..config
    };
    let mut finalized_state =
        FinalizedState::new(&config, &network).expect("the fixture finalized state reopens");

    let mut live = NonFinalizedState::new(&network);
    let writer = HeaderChainWriter::attach_at_semantic_handoff(&finalized_state, &live)
        .expect("the header engine attaches from authenticated finalized state");
    let block2 = make_child(&block1, &network, &finalized_state.db.history_tree());
    let block2_frontier = commit_live_child(&writer, &finalized_state, &mut live, &block2);
    let history_tree = live
        .best_chain()
        .expect("block two is in the live chain")
        .history_tree(block2.hash().into())
        .expect("the live chain has the history tree of its tip");
    let block3 = make_child(&block2, &network, &history_tree);
    let block3_frontier = commit_live_child(&writer, &finalized_state, &mut live, &block3);
    assert!(live
        .chain_iter()
        .all(|chain| chain.lacks_recovery_trees::<Ironwood, _>()));

    finalize_best_chain_root(Some(&writer), &mut finalized_state, &mut live, None)
        .expect("block two and its header transition commit together");

    assert_eq!(live.chain_iter().count(), 1);
    assert!(live
        .chain_iter()
        .all(|chain| !chain.lacks_recovery_trees::<Ironwood, _>()));
    let snapshot = writer.runtime.publisher().snapshot();
    assert_eq!(snapshot.frontiers.finalized, block2_frontier);
    assert_eq!(snapshot.frontiers.verified_best, block3_frontier);

    finalize_best_chain_root(Some(&writer), &mut finalized_state, &mut live, None)
        .expect("block three and its header transition commit together");

    assert!(live.is_chain_set_empty());
    assert_eq!(
        finalized_state.db.tip(),
        Some((block3_frontier.height, block3_frontier.hash))
    );
    let snapshot = writer.runtime.publisher().snapshot();
    assert_eq!(snapshot.frontiers.finalized, block3_frontier);
    assert_eq!(snapshot.frontiers.verified_best, block3_frontier);
    let (reopened, _) = HeaderChainStore::new(finalized_state.db.db().clone())
        .startup(&writer.config)
        .expect("the combined finalized/header transaction reopens coherently");
    assert_eq!(reopened.publisher().snapshot(), snapshot);
}

/// Returns a child of `parent` that is valid on a `network` where NU5 is active, given the history
/// tree after `parent`.
fn make_child(parent: &Arc<Block>, network: &Network, history_tree: &HistoryTree) -> Arc<Block> {
    let mut child = parent.make_fake_child();
    let height = child.coinbase_height().expect("the child has a height");
    let mut transaction = transaction_to_fake_v5(&child.transactions[0], network, height);
    let Transaction::V5 {
        network_upgrade,
        expiry_height,
        ..
    } = &mut transaction
    else {
        unreachable!("the fake-v5 converter always returns v5 for genesis transactions")
    };
    *network_upgrade = NetworkUpgrade::current(network, height);
    // This also gives every coinbase transaction another ID.
    *expiry_height = height;
    // There is no history tree before the block that activates Heartwood.
    let history_root = history_tree.hash().unwrap_or([0; 32].into());

    let block = Arc::make_mut(&mut child);
    block.transactions[0] = Arc::new(transaction);
    let merkle_root = block.transactions.iter().cloned().collect();
    let commitment: [u8; 32] = ChainHistoryBlockTxAuthCommitmentHash::from_commitments(
        &history_root,
        &block.auth_data_root(),
    )
    .into();
    let header = Arc::make_mut(&mut block.header);
    header.time += chrono::Duration::seconds(1);
    header.merkle_root = merkle_root;
    header.commitment_bytes = commitment.into();
    child
}

/// Commits `block`, a child of the best tip, to the header chain and to `live`.
fn commit_live_child(
    writer: &HeaderChainWriter,
    finalized_state: &FinalizedState,
    live: &mut NonFinalizedState,
    block: &Arc<Block>,
) -> Frontier {
    let height = block.coinbase_height().expect("the block has a height");
    let frontier = Frontier::new(height, block.hash());
    let lease = writer
        .runtime
        .reader()
        .validation_context(block.header.previous_block_hash)
        .expect("the parent's validation context is coherent")
        .expect("the parent has a validation context");
    let rules = HeaderRules::for_validation_lease(&lease)
        .expect("the validation lease carries the configured rules");
    zakura_header_chain::prepare_headers(
        HeaderBatchInput::new(std::slice::from_ref(&block.header)),
        lease.parent(),
        &rules,
        &SystemClock,
    )
    .expect("the full-state test block passes shared header validation");
    let mut staged = live.clone();
    if live.is_chain_set_empty() {
        staged.commit_new_chain(block.clone().prepare(), &finalized_state.db)
    } else {
        staged.commit_block(block.clone().prepare(), &finalized_state.db)
    }
    .expect("the block validates into staged full state");
    let (evidence, event_path, request) = verified_request(writer, live, &staged, frontier)
        .expect("the block produces exact verified growth");
    PreparedFullStateTransition::new(
        evidence,
        writer
            .runtime
            .publisher()
            .snapshot()
            .frontiers
            .verified_best,
        event_path,
        staged,
        None,
        request,
    )
    .expect("the staging facts agree")
    .commit(&writer.runtime, live, &writer.context())
    .expect("the block commits to both live views");
    frontier
}

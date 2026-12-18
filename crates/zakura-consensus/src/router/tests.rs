//! Tests for chain verification

#![allow(clippy::unwrap_in_result)]

use std::{
    sync::{Arc, LazyLock},
    time::Duration,
};

use eyre::Report;
use tower::{layer::Layer, timeout::TimeoutLayer};

use zakura_chain::{
    block::Block,
    serialization::{ZcashDeserialize, ZcashDeserializeInto, ZcashSerialize},
};
use zakura_state as zs;
use zakura_test::transcript::{ExpectedTranscriptError, Transcript};

use super::*;

#[tokio::test]
async fn transaction_state_router_separates_reads_from_waiting_state_requests() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tower::service_fn;
    use zakura_chain::{serialization::DateTime32, transaction, transparent};

    let write_calls = Arc::new(AtomicUsize::new(0));
    let write_state = service_fn({
        let write_calls = write_calls.clone();
        move |_request: zs::Request| {
            write_calls.fetch_add(1, Ordering::SeqCst);
            async move { Err::<zs::Response, BoxError>("write-state sentinel".into()) }
        }
    });

    let read_calls = Arc::new(AtomicUsize::new(0));
    let read_state = service_fn({
        let read_calls = read_calls.clone();
        move |request: zs::ReadRequest| {
            read_calls.fetch_add(1, Ordering::SeqCst);
            async move {
                match request {
                    zs::ReadRequest::BestChainNextMedianTimePast => Ok::<_, BoxError>(
                        zs::ReadResponse::BestChainNextMedianTimePast(DateTime32::MIN),
                    ),
                    zs::ReadRequest::CheckBestChainTipNullifiersAndAnchors(_) => {
                        Ok(zs::ReadResponse::ValidBestChainTipNullifiersAndAnchors)
                    }
                    zs::ReadRequest::UnspentBestChainUtxo(_) => {
                        Ok(zs::ReadResponse::UnspentBestChainUtxo(None))
                    }
                    request => panic!("unexpected direct read request: {request:?}"),
                }
            }
        }
    });

    let router = TransactionStateRouter::new(write_state, read_state);
    let response = router
        .clone()
        .oneshot(zs::Request::BestChainNextMedianTimePast)
        .await
        .expect("the read service answers the direct query");
    assert_eq!(
        response,
        zs::Response::BestChainNextMedianTimePast(DateTime32::MIN)
    );

    let block: Block = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
        .zcash_deserialize_into()
        .expect("the genesis block is valid");
    let transaction = transaction::UnminedTx::from(block.transactions[0].clone());
    let response = router
        .clone()
        .oneshot(zs::Request::CheckBestChainTipNullifiersAndAnchors(
            transaction,
        ))
        .await
        .expect("the read service checks nullifiers and anchors");
    assert_eq!(
        response,
        zs::Response::ValidBestChainTipNullifiersAndAnchors
    );

    let outpoint = transparent::OutPoint {
        hash: transaction::Hash([0; 32]),
        index: 0,
    };
    let response = router
        .clone()
        .oneshot(zs::Request::UnspentBestChainUtxo(outpoint))
        .await
        .expect("the read service checks the best-chain UTXO set");
    assert_eq!(response, zs::Response::UnspentBestChainUtxo(None));

    assert_eq!(read_calls.load(Ordering::SeqCst), 3);
    assert_eq!(write_calls.load(Ordering::SeqCst), 0);

    let error = router
        .oneshot(zs::Request::AwaitUtxo(outpoint))
        .await
        .expect_err("the write-state sentinel rejects the waiting query");
    assert!(error.to_string().contains("write-state sentinel"));
    assert_eq!(read_calls.load(Ordering::SeqCst), 3);
    assert_eq!(write_calls.load(Ordering::SeqCst), 1);
}

/// The timeout we apply to each verify future during testing.
///
/// The checkpoint verifier uses `tokio::sync::oneshot` channels as futures.
/// If the verifier doesn't send a message on the channel, any tests that
/// await the channel future will hang.
///
/// The block verifier waits for the previous block to reach the state service.
/// If that never happens, the test can hang.
///
/// This value is set to a large value, to avoid spurious failures due to
/// high system load.
const VERIFY_TIMEOUT_SECONDS: u64 = 10;

#[test]
fn routed_body_failures_keep_payload_consensus_and_local_results_distinct() {
    use zakura_header_chain::{
        BodyCommitmentKind, BodyRuleId, BodyVerificationClass, TransientBodyFailureKind,
    };

    let payload = RouterError::Block {
        source: Box::new(VerifyBlockError::Block {
            source: crate::error::BlockError::BadMerkleRoot {
                actual: zakura_chain::block::merkle::Root([0; 32]),
                expected: zakura_chain::block::merkle::Root([1; 32]),
            },
        }),
    };
    assert_eq!(
        payload.body_verification_class(),
        BodyVerificationClass::PayloadMismatch(BodyCommitmentKind::TransactionMerkleRoot)
    );

    let consensus = RouterError::Block {
        source: Box::new(VerifyBlockError::Transaction(TransactionError::NoInputs)),
    };
    assert_eq!(
        consensus.body_verification_class(),
        BodyVerificationClass::ConsensusInvalid(BodyRuleId::new("transaction.no_inputs"))
    );

    let local = RouterError::Block {
        source: Box::new(VerifyBlockError::StateService {
            source: BoxError::from("state unavailable"),
            hash: block::Hash([2; 32]),
        }),
    };
    assert_eq!(
        local.body_verification_class(),
        BodyVerificationClass::Retryable(TransientBodyFailureKind::VerifierUnavailable)
    );

    let checkpoint = RouterError::Checkpoint {
        source: Box::new(VerifyCheckpointError::Dropped),
    };
    assert_eq!(
        checkpoint.body_verification_class(),
        BodyVerificationClass::Retryable(TransientBodyFailureKind::VerifierUnavailable)
    );
}

#[test]
// DF-02: each representative full-state failure maps to the precise shared
// body classification, covering retry, payload, and consensus-invalid paths.
fn full_state_failure_classes_match_header_engine_contract() {
    use zakura_header_chain::{
        BodyCommitmentKind, BodyRuleId, BodyVerificationClass, TransientBodyFailureKind,
    };

    let cases = [
        (
            VerifyCheckpointError::CoinbaseHeight {
                hash: block::Hash([1; 32]),
            }
            .body_verification_class(),
            BodyVerificationClass::PayloadMismatch(BodyCommitmentKind::Other(
                "missing_coinbase_height",
            )),
        ),
        (
            VerifyCheckpointError::BadMerkleRoot {
                actual: zakura_chain::block::merkle::Root([2; 32]),
                expected: zakura_chain::block::merkle::Root([3; 32]),
            }
            .body_verification_class(),
            BodyVerificationClass::PayloadMismatch(BodyCommitmentKind::TransactionMerkleRoot),
        ),
        (
            VerifyBlockError::Transaction(TransactionError::NoInputs).body_verification_class(),
            BodyVerificationClass::ConsensusInvalid(BodyRuleId::new("transaction.no_inputs")),
        ),
        (
            VerifyBlockError::Transaction(TransactionError::Script(
                zakura_script::Error::ScriptInvalid,
            ))
            .body_verification_class(),
            BodyVerificationClass::ConsensusInvalid(BodyRuleId::new("transaction.script")),
        ),
        (
            VerifyBlockError::Transaction(TransactionError::SaplingVerificationFailed)
                .body_verification_class(),
            BodyVerificationClass::ConsensusInvalid(BodyRuleId::new(
                "transaction.sapling_verification",
            )),
        ),
        (
            VerifyBlockError::Transaction(TransactionError::Halo2VerificationFailed)
                .body_verification_class(),
            BodyVerificationClass::ConsensusInvalid(BodyRuleId::new(
                "transaction.halo2_verification",
            )),
        ),
        (
            VerifyBlockError::Transaction(TransactionError::Groth16("invalid proof".to_owned()))
                .body_verification_class(),
            BodyVerificationClass::ConsensusInvalid(BodyRuleId::new("transaction.groth16")),
        ),
        (
            VerifyBlockError::Block {
                source: crate::error::BlockError::MissingHeight(block::Hash([4; 32])),
            }
            .body_verification_class(),
            BodyVerificationClass::Retryable(TransientBodyFailureKind::VerifierUnavailable),
        ),
        (
            VerifyCheckpointError::QueuedLimit.body_verification_class(),
            BodyVerificationClass::Retryable(TransientBodyFailureKind::ResourceExhausted),
        ),
    ];

    for (actual, expected) in cases {
        assert_eq!(actual, expected);
    }
}

/// Generate a block with no transactions (not even a coinbase transaction).
///
/// The generated block should fail validation.
pub fn block_no_transactions() -> Block {
    Block {
        header: zakura_test::vectors::DUMMY_HEADER[..]
            .zcash_deserialize_into()
            .unwrap(),
        transactions: Vec::new(),
    }
}

/// Return a new chain verifier and state service,
/// using the hard-coded checkpoint list for `network`.
async fn verifiers_from_network(
    network: Network,
) -> (
    impl Service<
            Request,
            Response = block::Hash,
            Error = BoxError,
            Future = impl Future<Output = Result<block::Hash, BoxError>>,
        > + Send
        + Clone
        + 'static,
    impl Service<
            zs::Request,
            Response = zs::Response,
            Error = BoxError,
            Future = impl Future<Output = Result<zs::Response, BoxError>>,
        > + Send
        + Clone
        + 'static,
) {
    let state_service = zs::init_test(&network).await;
    let (
        block_verifier_router,
        _transaction_verifier,
        _groth16_download_handle,
        _max_checkpoint_height,
    ) = crate::router::init_test(Config::default(), &network, state_service.clone()).await;

    // We can drop the download task handle here, because:
    // - if the download task fails, the tests will panic, and
    // - if the download task hangs, the tests will hang.

    (block_verifier_router, state_service)
}

static BLOCK_VERIFY_TRANSCRIPT_GENESIS: LazyLock<
    Vec<(Request, Result<block::Hash, ExpectedTranscriptError>)>,
> = LazyLock::new(|| {
    let block: Arc<_> =
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
            .unwrap()
            .into();
    let hash = Ok(block.hash());

    vec![(Request::Commit(block.into()), hash)]
});

static BLOCK_VERIFY_TRANSCRIPT_GENESIS_FAIL: LazyLock<
    Vec<(Request, Result<block::Hash, ExpectedTranscriptError>)>,
> = LazyLock::new(|| {
    let block: Arc<_> =
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
            .unwrap()
            .into();

    vec![(
        Request::Commit(block.into()),
        Err(ExpectedTranscriptError::Any),
    )]
});

static NO_COINBASE_TRANSCRIPT: LazyLock<
    Vec<(Request, Result<block::Hash, ExpectedTranscriptError>)>,
> = LazyLock::new(|| {
    let block = block_no_transactions();

    vec![(
        Request::Commit(Arc::new(block).into()),
        Err(ExpectedTranscriptError::Any),
    )]
});

static NO_COINBASE_STATE_TRANSCRIPT: LazyLock<
    Vec<(zs::Request, Result<zs::Response, ExpectedTranscriptError>)>,
> = LazyLock::new(|| {
    let block = block_no_transactions();
    let hash = block.hash();

    vec![(
        zs::Request::Block(hash.into()),
        Ok(zs::Response::Block(None)),
    )]
});

static STATE_VERIFY_TRANSCRIPT_GENESIS: LazyLock<
    Vec<(zs::Request, Result<zs::Response, ExpectedTranscriptError>)>,
> = LazyLock::new(|| {
    let block: Arc<_> =
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
            .unwrap()
            .into();
    let hash = block.hash();

    vec![(
        zs::Request::Block(hash.into()),
        Ok(zs::Response::Block(Some(block.into()))),
    )]
});

#[tokio::test(flavor = "multi_thread")]
async fn verify_checkpoint_test() -> Result<(), Report> {
    verify_checkpoint(Config {
        checkpoint_sync: true,
        vct_fast_sync: None,
        ..Config::default()
    })
    .await?;
    verify_checkpoint(Config {
        checkpoint_sync: false,
        vct_fast_sync: None,
        ..Config::default()
    })
    .await?;

    Ok(())
}

/// Test that checkpoint verifies work.
///
/// Also tests the `chain::init` function.
async fn verify_checkpoint(config: Config) -> Result<(), Report> {
    let _init_guard = zakura_test::init();

    let network = Network::Mainnet;

    // Test that the chain::init function works. Most of the other tests use
    // init_from_verifiers.
    //
    // Download task panics and timeouts are propagated to the tests that use Groth16 verifiers.
    let (
        block_verifier_router,
        _transaction_verifier,
        _groth16_download_handle,
        _max_checkpoint_height,
    ) = super::init_test(config.clone(), &network, zs::init_test(&network).await).await;

    // Add a timeout layer
    let block_verifier_router =
        TimeoutLayer::new(Duration::from_secs(VERIFY_TIMEOUT_SECONDS)).layer(block_verifier_router);

    let transcript = Transcript::from(BLOCK_VERIFY_TRANSCRIPT_GENESIS.iter().cloned());
    transcript.check(block_verifier_router).await.unwrap();

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn verify_fail_no_coinbase_test() -> Result<(), Report> {
    verify_fail_no_coinbase().await
}

/// Test that blocks with no coinbase height are rejected by the BlockVerifierRouter
///
/// BlockVerifierRouter uses the block height to decide between the CheckpointVerifier
/// and SemanticBlockVerifier. This is the error case, where there is no height.
async fn verify_fail_no_coinbase() -> Result<(), Report> {
    let _init_guard = zakura_test::init();

    let (router, state_service) = verifiers_from_network(Network::Mainnet).await;

    // Add a timeout layer
    let block_verifier_router =
        TimeoutLayer::new(Duration::from_secs(VERIFY_TIMEOUT_SECONDS)).layer(router);

    let transcript = Transcript::from(NO_COINBASE_TRANSCRIPT.iter().cloned());
    transcript.check(block_verifier_router).await.unwrap();

    let transcript = Transcript::from(NO_COINBASE_STATE_TRANSCRIPT.iter().cloned());
    transcript.check(state_service).await.unwrap();

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn round_trip_checkpoint_test() -> Result<(), Report> {
    round_trip_checkpoint().await
}

/// Test that state updates work
async fn round_trip_checkpoint() -> Result<(), Report> {
    let _init_guard = zakura_test::init();

    let (block_verifier_router, state_service) = verifiers_from_network(Network::Mainnet).await;

    // Add a timeout layer
    let block_verifier_router =
        TimeoutLayer::new(Duration::from_secs(VERIFY_TIMEOUT_SECONDS)).layer(block_verifier_router);

    let transcript = Transcript::from(BLOCK_VERIFY_TRANSCRIPT_GENESIS.iter().cloned());
    transcript.check(block_verifier_router).await.unwrap();

    let transcript = Transcript::from(STATE_VERIFY_TRANSCRIPT_GENESIS.iter().cloned());
    transcript.check(state_service).await.unwrap();

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn verify_fail_add_block_checkpoint_test() -> Result<(), Report> {
    verify_fail_add_block_checkpoint().await
}

/// Test that the state rejects duplicate block adds
async fn verify_fail_add_block_checkpoint() -> Result<(), Report> {
    let _init_guard = zakura_test::init();

    let (block_verifier_router, state_service) = verifiers_from_network(Network::Mainnet).await;

    // Add a timeout layer
    let block_verifier_router =
        TimeoutLayer::new(Duration::from_secs(VERIFY_TIMEOUT_SECONDS)).layer(block_verifier_router);

    let transcript = Transcript::from(BLOCK_VERIFY_TRANSCRIPT_GENESIS.iter().cloned());
    transcript
        .check(block_verifier_router.clone())
        .await
        .unwrap();

    let transcript = Transcript::from(STATE_VERIFY_TRANSCRIPT_GENESIS.iter().cloned());
    transcript.check(state_service.clone()).await.unwrap();

    let transcript = Transcript::from(BLOCK_VERIFY_TRANSCRIPT_GENESIS_FAIL.iter().cloned());
    transcript
        .check(block_verifier_router.clone())
        .await
        .unwrap();

    let transcript = Transcript::from(STATE_VERIFY_TRANSCRIPT_GENESIS.iter().cloned());
    transcript.check(state_service.clone()).await.unwrap();

    Ok(())
}

/// A semantic child must not end checkpoint sync before the configured boundary,
/// even when its parent is the last durably committed checkpoint.
#[tokio::test(flavor = "multi_thread")]
async fn semantic_child_cannot_end_checkpoint_sync_early() {
    use zakura_chain::{
        local_genesis::{generate_local_testnet_with_funded_keys, LocalTestnetGenesisOptions},
        parameters::{subsidy::block_subsidy, NetworkUpgrade},
        transaction::{LockTime, Transaction},
        transparent,
    };

    let _guard = zakura_test::init();
    let generated = generate_local_testnet_with_funded_keys(
        vec!["checkpoint_fixture".to_owned()],
        LocalTestnetGenesisOptions {
            latest_network_upgrade: NetworkUpgrade::Nu5,
            maturity_padding_blocks: 1,
            ..Default::default()
        },
    )
    .expect("the custom network has valid genesis and checkpoint blocks");
    let network = generated.network;
    let (_, boundary) = init_checkpoint_list(Config::default(), &network);
    assert_eq!(boundary, Height(2));
    assert_eq!(network.mandatory_checkpoint_height(), boundary);

    for mined in [true, false] {
        let mut state_config = zs::Config::ephemeral();
        state_config.vct_fast_sync = false;
        let zakura_state::InitializedState {
            state,
            read_state: _read,
            ..
        } = zs::init(state_config, &network, boundary, 0)
            .await
            .expect("ephemeral state opens");
        let state = Buffer::new(state, 32);
        let transaction = Buffer::new(
            BoxService::new(transaction::Verifier::new_for_tests(
                &network,
                state.clone(),
            )),
            8,
        );
        let router = BlockVerifierRouter {
            checkpoint: CheckpointVerifier::from_checkpoint_list(
                network.checkpoint_list(),
                &network,
                None,
                boundary,
                crate::transaction::boxed_state(state.clone()),
            ),
            max_checkpoint_height: boundary,
            block: SemanticBlockVerifier::new(
                &network,
                crate::transaction::boxed_state(state.clone()),
                crate::transaction::boxed_transaction_verifier(transaction),
            ),
        };
        let mut router =
            TimeoutLayer::new(Duration::from_secs(VERIFY_TIMEOUT_SECONDS)).layer(router);
        let genesis = Arc::new(generated.blocks[0].clone());
        assert_eq!(
            router
                .ready()
                .await
                .unwrap()
                .call(Request::Commit(genesis.clone().into()))
                .await
                .unwrap(),
            genesis.hash()
        );

        // Both heights and the Merkle root agree, so this block passes semantic checks.
        // Its height gap is only detectable using the parent, after the state queues it.
        let height = Height(3);
        let coinbase = Transaction::V5 {
            network_upgrade: NetworkUpgrade::Nu5,
            lock_time: LockTime::unlocked(),
            expiry_height: height,
            inputs: vec![transparent::Input::Coinbase {
                height,
                data: b"checkpoint handoff".to_vec(),
                sequence: u32::MAX,
            }],
            outputs: vec![transparent::Output {
                value: block_subsidy(height, &network, None).unwrap(),
                lock_script: transparent::Script::new(&[0]),
            }],
            sapling_shielded_data: None,
            orchard_shielded_data: None,
        };
        let mut candidate = generated.blocks[0].clone();
        candidate.transactions = vec![Arc::new(coinbase)];
        let merkle_root = candidate.transactions.iter().collect();
        let header = Arc::make_mut(&mut candidate.header);
        header.previous_block_hash = genesis.hash();
        header.merkle_root = merkle_root;
        let candidate = Arc::new(candidate);
        let candidate_outpoint = transparent::OutPoint {
            hash: candidate.transactions[0].hash(),
            index: 0,
        };
        let request = if mined {
            Request::CommitMined {
                size: candidate.zcash_serialized_size(),
                block: candidate.into(),
                admission: zs::BlockAdmission::pending(),
            }
        } else {
            Request::Commit(candidate.into())
        };
        let candidate_response = tokio::spawn(router.ready().await.unwrap().call(request));

        if mined {
            let error = candidate_response.await.unwrap().unwrap_err();
            let error = error.downcast_ref::<RouterError>().unwrap();
            assert!(
                matches!(error, RouterError::Block { source }
                    if matches!(source.as_ref(), VerifyBlockError::Commit(zs::CommitBlockError::MissingMinedParent))),
                "mined admission must reject a parent that cannot drain the queue: {error:?}"
            );
        } else {
            // AwaitUtxo observes outputs once semantic verification submits the child to state.
            tokio::time::timeout(
                Duration::from_secs(VERIFY_TIMEOUT_SECONDS),
                state
                    .clone()
                    .oneshot(zs::Request::AwaitUtxo(candidate_outpoint)),
            )
            .await
            .expect("the semantically verified child reaches state")
            .expect("state exposes the queued child's output");
            assert!(
                !candidate_response.is_finished(),
                "the child must wait for checkpoint completion"
            );
            // Dropping a caller must not change the queued child's effect on the handoff.
            candidate_response.abort();
        }

        for block in &generated.blocks[1..] {
            let block = Arc::new(block.clone());
            assert_eq!(
                router
                    .ready()
                    .await
                    .unwrap()
                    .call(Request::Commit(block.clone().into()))
                    .await
                    .unwrap(),
                block.hash(),
                "checkpoint sync must reach its configured boundary after the invalid child"
            );
        }
    }
}

#[test]
fn regtest_checkpoint_boundaries_cover_mandatory_height() {
    use zakura_chain::parameters::testnet::{
        ConfiguredActivationHeights, ConfiguredCheckpoints, RegtestParameters,
    };

    let default_network = Network::new_regtest(Default::default());
    let delayed_canopy = Network::new_regtest(RegtestParameters {
        activation_heights: ConfiguredActivationHeights {
            canopy: Some(10),
            ..Default::default()
        },
        checkpoints: Some(ConfiguredCheckpoints::HeightsAndHashes(vec![
            (Height(0), default_network.genesis_hash()),
            (Height(9), block::Hash([1; 32])),
            (Height(12), block::Hash([2; 32])),
        ])),
        ..Default::default()
    });

    for checkpoint_sync in [true, false] {
        let config = Config {
            checkpoint_sync,
            ..Default::default()
        };
        assert_eq!(
            init_checkpoint_list(config.clone(), &default_network).1,
            Height(0)
        );
        let (_, boundary) = init_checkpoint_list(config, &delayed_canopy);
        assert_eq!(
            boundary,
            if checkpoint_sync {
                Height(12)
            } else {
                Height(9)
            }
        );
        assert!(boundary >= delayed_canopy.mandatory_checkpoint_height());
    }
}

/// A forged lookahead height cannot route a block into a finished checkpoint verifier.
#[tokio::test]
async fn forged_lookahead_height_is_rejected_before_checkpoint_routing() {
    use tower::service_fn;
    use zakura_chain::transparent;
    use zakura_header_chain::{BodyCommitmentKind, BodyRuleId, BodyVerificationClass};

    let _init_guard = zakura_test::init();
    for rewrite_expiry in [false, true] {
        let mut block: Block = zakura_test::vectors::BLOCK_MAINNET_1687107_BYTES
            .zcash_deserialize_into()
            .unwrap();
        let hash = block.hash();
        let checkpoint_height = Height(1_687_105);
        let checkpoint_hash = block::Hash([0xCA; 32]);
        let coinbase_hash = block.transactions[0].hash();
        let coinbase = Arc::make_mut(&mut block.transactions[0]);
        match &mut coinbase.inputs_mut()[0] {
            transparent::Input::Coinbase { height, .. } => *height = checkpoint_height,
            _ => panic!("the first transaction is coinbase"),
        }
        assert_eq!(block.hash(), hash);
        assert_eq!(block.transactions[0].hash(), coinbase_hash);
        if rewrite_expiry {
            *Arc::make_mut(&mut block.transactions[0]).expiry_height_mut() = checkpoint_height;
            assert_ne!(block.transactions[0].hash(), coinbase_hash);
            assert_eq!(block.hash(), hash);
        }
        assert_ne!(block.header.previous_block_hash, checkpoint_hash);

        let state = service_fn(|_| -> std::future::Ready<Result<zs::Response, BoxError>> {
            panic!("the router must reject the forged height before state queries")
        });
        let transaction = service_fn(
            |_| -> std::future::Ready<Result<transaction::Response, BoxError>> {
                panic!("the router must reject the forged height before transaction verification")
            },
        );
        let genesis: Block = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
            .zcash_deserialize_into()
            .unwrap();
        let checkpoint = CheckpointVerifier::from_list(
            [
                (Height(0), genesis.hash()),
                (checkpoint_height, checkpoint_hash),
            ],
            &Network::Mainnet,
            Some((checkpoint_height, checkpoint_hash)),
            crate::transaction::boxed_state(state),
        )
        .unwrap();
        let router = BlockVerifierRouter {
            checkpoint,
            max_checkpoint_height: checkpoint_height,
            block: SemanticBlockVerifier::new(
                &Network::Mainnet,
                crate::transaction::boxed_state(state),
                crate::transaction::boxed_transaction_verifier(transaction),
            ),
        };
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            router.oneshot(Request::Commit(Arc::new(block).into())),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(
            !matches!(
                &error,
                RouterError::Checkpoint { source } if matches!(**source, VerifyCheckpointError::Finished)
            ),
            "{error:?}"
        );
        assert!(
            error.misbehavior_score() > 0,
            "the forged body must penalize its supplier: {error:?}"
        );
        // A body that fails its transaction Merkle root is a payload mismatch.
        // A legacy peer can rewrite only the coinbase height, which v2 binds to the block hash.
        let expected_class = if rewrite_expiry {
            BodyVerificationClass::PayloadMismatch(BodyCommitmentKind::TransactionMerkleRoot)
        } else {
            BodyVerificationClass::ConsensusInvalid(BodyRuleId::new(
                "transaction.coinbase_expiry_block_height",
            ))
        };
        assert_eq!(error.body_verification_class(), expected_class, "{error:?}");
    }
}

/// A rewritten V5 coinbase expiry or consensus branch ID breaks the transaction Merkle root.
/// The verifiers must report the payload mismatch, because v2 block sync records a
/// consensus-invalid body as permanent evidence against the requested hash.
#[tokio::test]
async fn forged_expiry_with_authentic_height_is_a_payload_mismatch() {
    use tower::service_fn;
    use zakura_chain::parameters::NetworkUpgrade;
    use zakura_header_chain::{BodyCommitmentKind, BodyVerificationClass};

    let _init_guard = zakura_test::init();
    for rewrite_branch_id in [false, true] {
        let mut block: Block = zakura_test::vectors::BLOCK_MAINNET_1687107_BYTES
            .zcash_deserialize_into()
            .unwrap();
        let hash = block.hash();
        let height = block.coinbase_height().unwrap();
        assert_eq!(block.transactions[0].version(), 5);
        let coinbase = Arc::make_mut(&mut block.transactions[0]);
        if rewrite_branch_id {
            coinbase
                .update_network_upgrade(NetworkUpgrade::Nu6)
                .expect("V5 transactions have a consensus branch ID");
        } else {
            *coinbase.expiry_height_mut() = Height(height.0 - 1);
        }
        assert_eq!(block.hash(), hash, "the canonical header hash is unchanged");
        assert_eq!(
            block.coinbase_height(),
            Some(height),
            "the coinbase height is authentic"
        );
        let block = Arc::new(block);
        let payload_mismatch =
            BodyVerificationClass::PayloadMismatch(BodyCommitmentKind::TransactionMerkleRoot);

        let genesis: Block = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
            .zcash_deserialize_into()
            .unwrap();
        let unknown_block_state = service_fn(|request: zs::Request| match request {
            zs::Request::KnownBlock(_) => {
                std::future::ready(Ok::<_, BoxError>(zs::Response::KnownBlock(None)))
            }
            request => panic!("unexpected state request: {request:?}"),
        });
        let transaction = service_fn(
            |_| -> std::future::Ready<Result<transaction::Response, BoxError>> {
                panic!("no transaction is verified")
            },
        );

        // Reference 1: the checkpoint verifier, still in progress, rejects the body on its Merkle root.
        let in_progress_checkpoint = || {
            CheckpointVerifier::from_list(
                [
                    (Height(0), genesis.hash()),
                    (Height(1_687_110), block::Hash([0xCA; 32])),
                ],
                &Network::Mainnet,
                None,
                crate::transaction::boxed_state(unknown_block_state),
            )
            .unwrap()
        };
        let checkpoint_error = in_progress_checkpoint()
            .oneshot(block.clone().into())
            .await
            .unwrap_err();
        assert_eq!(
            checkpoint_error.body_verification_class(),
            payload_mismatch,
            "{checkpoint_error:?}"
        );

        // Reference 2: the semantic verifier rejects the body on its Merkle root.
        let semantic_error = SemanticBlockVerifier::new(
            &Network::Mainnet,
            crate::transaction::boxed_state(unknown_block_state),
            crate::transaction::boxed_transaction_verifier(transaction),
        )
        .oneshot(Request::Commit(block.clone().into()))
        .await
        .unwrap_err();
        assert_eq!(
            semantic_error.body_verification_class(),
            payload_mismatch,
            "{semantic_error:?}"
        );

        // The router must not turn the same commitment mismatch into durable invalidity evidence.
        for max_checkpoint_height in [Height(1_687_105), Height(1_687_110)] {
            let router = BlockVerifierRouter {
                checkpoint: in_progress_checkpoint(),
                max_checkpoint_height,
                block: SemanticBlockVerifier::new(
                    &Network::Mainnet,
                    crate::transaction::boxed_state(unknown_block_state),
                    crate::transaction::boxed_transaction_verifier(transaction),
                ),
            };
            let error = router
                .oneshot(Request::Commit(block.clone().into()))
                .await
                .unwrap_err();
            assert_eq!(
                error.body_verification_class(),
                payload_mismatch,
                "max checkpoint {max_checkpoint_height:?}: {error:?}"
            );
        }
    }
}

/// A forged height across a network upgrade must fail the Merkle root check before the
/// network upgrade check. The syncer requeues a payload mismatch instead of restarting.
#[tokio::test]
async fn forged_height_across_upgrade_is_a_payload_mismatch() {
    use tower::service_fn;
    use zakura_chain::transparent;
    use zakura_header_chain::{BodyCommitmentKind, BodyVerificationClass};

    let _init_guard = zakura_test::init();
    let mut block: Block = zakura_test::vectors::BLOCK_MAINNET_1687107_BYTES
        .zcash_deserialize_into()
        .unwrap();
    let hash = block.hash();
    // Final checkpoint below the NU5 activation height 1_687_104.
    let checkpoint_height = Height(1_687_100);
    let checkpoint_hash = block::Hash([0xCA; 32]);
    let coinbase = Arc::make_mut(&mut block.transactions[0]);
    match &mut coinbase.inputs_mut()[0] {
        transparent::Input::Coinbase { height, .. } => *height = checkpoint_height,
        _ => panic!("the first transaction is coinbase"),
    }
    *coinbase.expiry_height_mut() = checkpoint_height;
    assert_eq!(block.hash(), hash);

    let state = service_fn(|_| -> std::future::Ready<Result<zs::Response, BoxError>> {
        panic!("no state request is expected")
    });
    let transaction = service_fn(
        |_| -> std::future::Ready<Result<transaction::Response, BoxError>> {
            panic!("no transaction is verified")
        },
    );
    let genesis: Block = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
        .zcash_deserialize_into()
        .unwrap();
    let checkpoint = CheckpointVerifier::from_list(
        [
            (Height(0), genesis.hash()),
            (checkpoint_height, checkpoint_hash),
        ],
        &Network::Mainnet,
        Some((checkpoint_height, checkpoint_hash)),
        crate::transaction::boxed_state(state),
    )
    .unwrap();
    let router = BlockVerifierRouter {
        checkpoint,
        max_checkpoint_height: checkpoint_height,
        block: SemanticBlockVerifier::new(
            &Network::Mainnet,
            crate::transaction::boxed_state(state),
            crate::transaction::boxed_transaction_verifier(transaction),
        ),
    };
    let error = router
        .oneshot(Request::Commit(Arc::new(block).into()))
        .await
        .unwrap_err();
    assert_eq!(
        error.body_verification_class(),
        BodyVerificationClass::PayloadMismatch(BodyCommitmentKind::TransactionMerkleRoot),
        "{error:?}"
    );
}

/// A shielded pool freeze height in the config reaches the mempool transaction verifier that the
/// router returns.
#[tokio::test]
async fn router_applies_configured_shielded_pool_freeze_heights() {
    use zakura_chain::{
        parameters::ShieldedPoolFreezeHeights,
        shielded_pool::ShieldedPool::Sapling,
        transaction::{arbitrary::test_transactions, Transaction},
    };

    use crate::{error::TransactionError, transaction::Request as TransactionRequest};

    let _init_guard = zakura_test::init();

    // The only checkpoint on Regtest is its genesis block, so the freeze height can be low.
    let network = Network::new_regtest(Default::default());
    let (_, sapling_spend) = test_transactions(&Network::Mainnet)
        .find(|(_, tx): &(Height, Arc<Transaction>)| {
            !tx.has_transparent_inputs() && tx.sapling_spends_per_anchor().next().is_some()
        })
        .expect("the Mainnet test vectors have a shielded Sapling spend");
    let freeze_height = Height(10);

    let verify = |config: Config| {
        let network = network.clone();
        let sapling_spend = sapling_spend.clone();
        async move {
            let state = zs::init_test(&network).await;
            let (_router, mempool_verifier, _handles, _max_checkpoint_height) =
                init_test(config, &network, state).await;
            mempool_verifier
                .oneshot(TransactionRequest::Mempool {
                    transaction: sapling_spend.into(),
                    height: freeze_height,
                })
                .await
                .map(|_response| ())
                .map_err(|error| {
                    *error
                        .downcast::<TransactionError>()
                        .expect("the mempool verifier returns transaction errors")
                })
        }
    };

    let frozen = Config {
        shielded_pool_freeze_heights: ShieldedPoolFreezeHeights {
            sapling: Some(freeze_height),
            ..Default::default()
        },
        ..Config::default()
    };
    assert_eq!(
        verify(frozen).await,
        Err(TransactionError::FrozenShieldedPool {
            pool: Sapling,
            freeze_height,
        })
    );

    // Without the config, the transaction fails a later check.
    let result = verify(Config::default()).await;
    assert!(
        !matches!(result, Err(TransactionError::FrozenShieldedPool { .. })),
        "{result:?}"
    );
}

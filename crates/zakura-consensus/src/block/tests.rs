//! Tests for block verification

#![allow(clippy::unwrap_in_result)]

use chrono::DateTime;
use eyre::{eyre, Report};
use tower::{buffer::Buffer, service_fn, util::BoxService, Service, ServiceExt};

use zakura_chain::{amount::NegativeAllowed, ironwood};
use zakura_chain::{
    amount::MAX_MONEY,
    block::{
        tests::generate::{
            large_multi_transaction_block, large_single_transaction_block_many_inputs,
        },
        Block, Height,
    },
    local_genesis::generate_local_testnet_with_funded_keys,
    orchard,
    parameters::{
        subsidy::block_subsidy,
        testnet::{ConfiguredActivationHeights, ConfiguredCheckpoints, Parameters},
        NetworkUpgrade,
    },
    primitives::Halo2Proof,
    serialization::{ZcashDeserialize, ZcashDeserializeInto, ZcashSerialize},
    transaction::{
        arbitrary::{transaction_to_fake_v5, v5_transactions},
        LockTime, Transaction, UnminedTxId,
    },
    work::difficulty::{ParameterDifficulty as _, INVALID_COMPACT_DIFFICULTY},
};
use zakura_script::Sigops;

use crate::{block::check::subsidy_is_valid, transaction};

use super::*;

mod mined_duplicates;
mod nsm_fees;
mod v7_coinbase;

fn prepared_test_verifier(
    network: &Network,
) -> impl Service<Request, Response = block::Hash, Error = VerifyBlockError> {
    let state = service_fn(|request: zs::Request| async move {
        let response = match request {
            zs::Request::KnownBlock(hash) => zs::Response::KnownBlock(
                (hash == block::Hash([0; 32]) || hash == block::Hash([1; 32]))
                    .then_some(zs::KnownBlock::Finalized),
            ),
            zs::Request::CheckBlockProposalValidity(_) => zs::Response::ValidBlockProposal,
            zs::Request::CheckParentInputs { .. } => {
                zs::Response::ParentInputs(zs::ParentInputs::Inconclusive)
            }
            // A rejected candidate confirms that its header commits to its body.
            zs::Request::CheckAuthDataCommitment(_) => {
                zs::Response::AuthDataCommitment(zs::AuthDataCommitment::Bound)
            }
            _ => panic!("prepared-path test received an unexpected state request: {request:?}"),
        };
        Ok::<_, BoxError>(response)
    });
    let transaction =
        service_fn(|request| async move { Ok::<_, BoxError>(accept_block_transaction(request)) });

    SemanticBlockVerifier::new(
        network,
        crate::transaction::boxed_state(state),
        crate::transaction::boxed_transaction_verifier(transaction),
    )
}

#[tokio::test(start_paused = true)]
async fn missing_input_requires_committed_parent_evidence() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let _init_guard = zakura_test::init();
    let block = Arc::new(
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_347499_BYTES[..])
            .expect("the test block deserializes"),
    );
    let outpoint = block
        .transactions
        .iter()
        .flat_map(|tx| tx.inputs())
        .find_map(transparent::Input::outpoint)
        .expect("the test block spends an external output");
    #[derive(Clone, Copy, Debug)]
    enum ContextRead {
        Missing,
        ParentUnavailable,
        Inconclusive,
        Failed,
        TimedOut,
    }
    #[derive(Debug)]
    enum Expected {
        Missing,
        ParentUnavailable,
        Timeout,
    }
    use ContextRead::*;
    // The first read runs before the UTXO wait, and the second runs after the wait expires.
    for (reads, expected) in [
        (vec![Missing], Expected::Missing),
        (vec![Inconclusive, Missing], Expected::Missing),
        (vec![ParentUnavailable, Missing], Expected::Missing),
        (
            vec![ParentUnavailable, ParentUnavailable],
            Expected::ParentUnavailable,
        ),
        (vec![Inconclusive, Inconclusive], Expected::Timeout),
        (vec![Failed, Failed], Expected::Timeout),
        (vec![TimedOut, TimedOut], Expected::Timeout),
    ] {
        let reads = Arc::new(reads);
        let read_count = Arc::new(AtomicUsize::new(0));
        let state = service_fn({
            let reads = reads.clone();
            let read_count = read_count.clone();
            move |request: zs::Request| {
                let reads = reads.clone();
                let read_count = read_count.clone();
                async move {
                    Ok::<_, BoxError>(match request {
                        zs::Request::KnownBlock(_) => zs::Response::KnownBlock(None),
                        zs::Request::CheckParentInputs { parent, outpoints } => {
                            assert!(outpoints.contains(&outpoint));
                            assert_ne!(parent, block::Hash([0; 32]));
                            let read = reads[read_count.fetch_add(1, Ordering::SeqCst)];
                            zs::Response::ParentInputs(match read {
                                Failed => {
                                    return Err(std::io::Error::other("state unavailable").into())
                                }
                                TimedOut => return std::future::pending().await,
                                Missing => zs::ParentInputs::Missing(outpoint),
                                ParentUnavailable => zs::ParentInputs::ParentUnavailable,
                                Inconclusive => zs::ParentInputs::Inconclusive,
                            })
                        }
                        _ => panic!("unexpected state request: {request:?}"),
                    })
                }
            }
        });
        let proven_before_wait = matches!(reads[0], Missing);
        let transaction = service_fn(move |_: tx::Request| async move {
            assert!(
                !proven_before_wait,
                "proven missing inputs must fail before transaction checks"
            );
            Err::<tx::Response, BoxError>(TransactionError::TransparentInputNotFound.into())
        });
        let error = SemanticBlockVerifier::new(
            &Network::Mainnet,
            crate::transaction::boxed_state(state),
            crate::transaction::boxed_transaction_verifier(transaction),
        )
        .oneshot(Request::Commit(block.clone().into()))
        .await
        .expect_err("the input cannot be resolved");
        assert_eq!(read_count.load(Ordering::SeqCst), reads.len(), "{reads:?}");
        match expected {
            Expected::Missing => {
                assert!(
                    matches!(error, VerifyBlockError::MissingTransparentInput { .. }),
                    "{reads:?}: {error:?}"
                );
                assert_eq!(error.misbehavior_score(), 100);
            }
            Expected::ParentUnavailable => {
                assert!(
                    matches!(error, VerifyBlockError::ParentUnavailable { .. }),
                    "{reads:?}: {error:?}"
                );
                assert_eq!(error.misbehavior_score(), 0);
                assert!(matches!(
                    error.body_verification_class(),
                    zakura_header_chain::BodyVerificationClass::Retryable(_)
                ));
            }
            Expected::Timeout => {
                assert!(
                    matches!(
                        error,
                        VerifyBlockError::Transaction(TransactionError::TransparentInputNotFound)
                    ),
                    "{reads:?}: {error:?}"
                );
                assert_eq!(error.misbehavior_score(), 0);
            }
        }
    }
}

/// A semantic failure on an NU5 block is only intrinsic once its header commits to the
/// delivered authorizing data.
///
/// From NU5, transaction IDs do not commit to signatures, proofs, or scripts (ZIP 244), so a
/// body can differ in one of them under the same block hash. The verifier must then report the
/// commitment mismatch rather than the rule the differing data fails.
///
/// The check must not wait for the parent: a parent that failed semantic verification never
/// reaches state, so the state mock panics on `AwaitBlockInfo`. A stalled check leaves the
/// binding unconfirmed.
#[tokio::test(start_paused = true)]
async fn nu5_semantic_failures_defer_to_the_auth_data_commitment() {
    use zakura_header_chain::{BodyVerificationClass, TransientBodyFailureKind};

    #[derive(Clone, Copy, Debug)]
    enum Binding {
        Bound,
        Mismatch,
        Unavailable,
        Stalled,
    }

    let _init_guard = zakura_test::init();
    let network = librustzcash_conversion_test_network(NetworkUpgrade::Nu5);
    let block = Arc::new(nu5_prepared_test_block(
        &network,
        Some(LockTime::unlocked()),
    ));

    for binding in [
        Binding::Bound,
        Binding::Mismatch,
        Binding::Unavailable,
        Binding::Stalled,
    ] {
        let state = service_fn(move |request: zs::Request| async move {
            Ok::<_, BoxError>(match request {
                zs::Request::KnownBlock(_) => zs::Response::KnownBlock(None),
                zs::Request::CheckParentInputs { .. } => {
                    zs::Response::ParentInputs(zs::ParentInputs::Inconclusive)
                }
                zs::Request::CheckAuthDataCommitment(commitment) => {
                    assert_eq!(
                        commitment.auth_data_root,
                        Some(commitment.block.auth_data_root()),
                        "the binding check reuses the delivered body's root"
                    );
                    if matches!(binding, Binding::Stalled) {
                        return std::future::pending().await;
                    }
                    zs::Response::AuthDataCommitment(match binding {
                        Binding::Bound => zs::AuthDataCommitment::Bound,
                        Binding::Mismatch => zs::AuthDataCommitment::Mismatch(
                            block::CommitmentError::InvalidChainHistoryBlockTxAuthCommitment {
                                actual: [0x42; 32],
                                expected: [0x24; 32],
                            },
                        ),
                        Binding::Unavailable | Binding::Stalled => {
                            zs::AuthDataCommitment::Unavailable
                        }
                    })
                }
                _ => panic!("unexpected state request: {request:?}"),
            })
        });
        let transaction = service_fn(|request: tx::Request| async move {
            let tx::Request::Block { transaction, .. } = &request else {
                panic!("block verification sent a mempool transaction request");
            };
            if transaction.is_coinbase() {
                Ok(accept_block_transaction(request))
            } else {
                Err::<tx::Response, BoxError>(TransactionError::Halo2VerificationFailed.into())
            }
        });

        let error = SemanticBlockVerifier::new(
            &network,
            crate::transaction::boxed_state(state),
            crate::transaction::boxed_transaction_verifier(transaction),
        )
        .oneshot(Request::Commit(block.clone().into()))
        .await
        .expect_err("the altered proof fails verification");
        let class = error.body_verification_class();

        match binding {
            Binding::Bound => assert!(
                matches!(class, BodyVerificationClass::ConsensusInvalid(_)),
                "{binding:?}: {error:?}"
            ),
            Binding::Mismatch => {
                assert!(
                    matches!(class, BodyVerificationClass::PayloadMismatch(kind)
                        if kind.proves_tampered_body()),
                    "{binding:?}: {error:?}"
                );
                assert!(error.is_auth_commitment_mismatch(), "{error:?}");
            }
            Binding::Unavailable | Binding::Stalled => {
                assert_eq!(
                    class,
                    BodyVerificationClass::Retryable(TransientBodyFailureKind::MissingContext),
                    "{binding:?}: {error:?}"
                );
                assert_eq!(error.misbehavior_score(), 0, "{binding:?}");
            }
        }
    }
}

/// Failures before digest computation still ask state to compute the body's root.
#[tokio::test]
async fn auth_data_binding_without_precomputation_requests_recomputation() {
    let _init_guard = zakura_test::init();
    let network = librustzcash_conversion_test_network(NetworkUpgrade::Nu5);
    let block = Arc::new(nu5_prepared_test_block(
        &network,
        Some(LockTime::unlocked()),
    ));
    let expected_hash = block.hash();
    let state = service_fn(move |request: zs::Request| async move {
        let zs::Request::CheckAuthDataCommitment(commitment) = request else {
            panic!("the binding check only requests the body commitment");
        };
        assert_eq!(commitment.block.hash(), expected_hash);
        assert_eq!(commitment.auth_data_root, None);
        Ok::<_, BoxError>(zs::Response::AuthDataCommitment(
            zs::AuthDataCommitment::Mismatch(
                block::CommitmentError::InvalidChainHistoryBlockTxAuthCommitment {
                    actual: [0x42; 32],
                    expected: [0x24; 32],
                },
            ),
        ))
    });
    let error = confirm_auth_data_binding(
        state,
        &network,
        block.into(),
        None,
        VerifyBlockError::Transaction(TransactionError::Halo2VerificationFailed),
    )
    .await;
    assert!(error.is_auth_commitment_mismatch(), "{error:?}");
}

/// Duplicate spends and nullifiers are part of the transaction ID, so a semantic duplicate stays
/// the block's own failure without asking state for the authorizing data binding.
#[tokio::test]
async fn txid_committed_semantic_failures_skip_the_binding_check() {
    use zakura_header_chain::BodyVerificationClass;

    let _init_guard = zakura_test::init();
    let network = librustzcash_conversion_test_network(NetworkUpgrade::Nu5);
    let block = Arc::new(nu5_prepared_test_block(
        &network,
        Some(LockTime::unlocked()),
    ));
    let orchard_nullifier = orchard::Nullifier::try_from([0; 32])
        .expect("zero is a canonical Orchard nullifier encoding");

    for duplicate in [
        TransactionError::DuplicateTransparentSpend(transparent::OutPoint {
            hash: zakura_chain::transaction::Hash([1; 32]),
            index: 0,
        }),
        TransactionError::DuplicateSproutNullifier(zakura_chain::sprout::Nullifier::from([0; 32])),
        TransactionError::DuplicateSaplingNullifier(zakura_chain::sapling::Nullifier::from(
            [0; 32],
        )),
        TransactionError::DuplicateOrchardNullifier(orchard_nullifier),
        TransactionError::DuplicateIronwoodNullifier(orchard_nullifier),
    ] {
        let state = service_fn(|request: zs::Request| async move {
            Ok::<_, BoxError>(match request {
                zs::Request::KnownBlock(_) => zs::Response::KnownBlock(None),
                zs::Request::CheckParentInputs { .. } => {
                    zs::Response::ParentInputs(zs::ParentInputs::Inconclusive)
                }
                _ => panic!("unexpected state request: {request:?}"),
            })
        });
        let failure = duplicate.clone();
        let transaction = service_fn(move |request: tx::Request| {
            let failure = failure.clone();
            async move {
                let tx::Request::Block { transaction, .. } = &request else {
                    panic!("block verification sent a mempool transaction request");
                };
                if transaction.is_coinbase() {
                    Ok(accept_block_transaction(request))
                } else {
                    Err::<tx::Response, BoxError>(failure.into())
                }
            }
        });

        let error = SemanticBlockVerifier::new(
            &network,
            crate::transaction::boxed_state(state),
            crate::transaction::boxed_transaction_verifier(transaction),
        )
        .oneshot(Request::Commit(block.clone().into()))
        .await
        .expect_err("the duplicate fails verification");

        assert!(
            matches!(&error, VerifyBlockError::Transaction(found) if *found == duplicate),
            "{error:?}"
        );
        assert!(
            matches!(
                error.body_verification_class(),
                BodyVerificationClass::ConsensusInvalid(_)
            ),
            "{error:?}"
        );
    }
}

fn accept_block_transaction(request: tx::Request) -> tx::Response {
    let tx::Request::Block { transaction, .. } = request else {
        panic!("prepared-path test received a mempool transaction request");
    };
    let miner_fee = (!transaction.is_coinbase()).then(Amount::zero);
    tx::Response::Block {
        tx_id: transaction.as_ref().into(),
        miner_fee,
        sigops: 0,
    }
}

async fn prepare_for_test<V>(verifier: &mut V, block: Arc<Block>)
where
    V: Service<Request, Response = block::Hash, Error = VerifyBlockError>,
{
    verifier
        .ready()
        .await
        .expect("the verifier is ready")
        .call(Request::Prepare {
            block: block.into(),
            source: PreparedCandidateSource::ServerTemplate,
        })
        .await
        .expect("the candidate prepares successfully");
}

fn nu5_prepared_test_block(network: &Network, lock_time: Option<LockTime>) -> Block {
    let height = Height(1);
    let mut block =
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
            .expect("the genesis block deserializes");
    block.transactions = vec![Arc::new(v5_coinbase_transaction(
        NetworkUpgrade::Nu5,
        height,
        network,
    ))];
    if let Some(lock_time) = lock_time {
        block.transactions.push(Arc::new(Transaction::V5 {
            network_upgrade: NetworkUpgrade::Nu5,
            lock_time,
            expiry_height: height,
            inputs: vec![transparent::Input::PrevOut {
                outpoint: transparent::OutPoint {
                    hash: zakura_chain::transaction::Hash([1; 32]),
                    index: 0,
                },
                unlock_script: transparent::Script::new(&[]),
                sequence: 0,
            }],
            outputs: vec![],
            sapling_shielded_data: None,
            orchard_shielded_data: None,
        }));
    }
    Arc::make_mut(&mut block.header).merkle_root = block.transactions.iter().collect();
    block
}

/// A historical shielded spend for tests of blocks without transparent inputs.
fn shielded_spend_without_transparent_inputs() -> Arc<Transaction> {
    zakura_test::vectors::BLOCKS
        .iter()
        .find_map(|bytes| {
            bytes
                .zcash_deserialize_into::<Block>()
                .expect("historical blocks deserialize")
                .transactions
                .into_iter()
                .find(|tx| tx.has_shielded_inputs() && !tx.has_transparent_inputs())
        })
        .expect("historical fixtures include a shielded spend without transparent inputs")
}

#[test]
fn coinbase_is_first_checks_transactions_after_shielded_and_transparent_spends() {
    let network = librustzcash_conversion_test_network(NetworkUpgrade::Nu5);
    let mut block = nu5_prepared_test_block(&network, Some(LockTime::unlocked()));
    block
        .transactions
        .insert(1, shielded_spend_without_transparent_inputs());
    let coinbase = check::coinbase_is_first(&block).unwrap();
    assert!(std::ptr::eq(coinbase, block.transactions[0].as_ref()));

    block.transactions.push(block.transactions[0].clone());
    assert_eq!(
        check::coinbase_is_first(&block).unwrap_err(),
        BlockError::Transaction(TransactionError::CoinbaseAfterFirst),
    );
}

/// Cross-transaction duplicates need no parent or script work, but the body must first
/// match the transaction Merkle root before its failure can be attributed to the header.
#[tokio::test]
async fn duplicate_transparent_spends_reject_before_parent_reads_and_transaction_checks() {
    use zakura_header_chain::{BodyCommitmentKind, BodyRuleId, BodyVerificationClass};

    let _init_guard = zakura_test::init();
    let network = librustzcash_conversion_test_network(NetworkUpgrade::Nu5);
    let mut block = nu5_prepared_test_block(&network, Some(LockTime::unlocked()));
    let outpoint = block.transactions[1].spent_outpoints().next().unwrap();
    let mut second = block.transactions[1].as_ref().clone();
    let Transaction::V5 { inputs, .. } = &mut second else {
        unreachable!("the prepared transaction is V5")
    };
    let transparent::Input::PrevOut { sequence, .. } = &mut inputs[0] else {
        unreachable!("the prepared transaction spends a transparent output")
    };
    *sequence = 1;
    block.transactions.push(Arc::new(second));
    assert_ne!(block.transactions[1].hash(), block.transactions[2].hash());
    block
        .transactions
        .insert(1, shielded_spend_without_transparent_inputs());
    Arc::make_mut(&mut block.header).merkle_root = block.transactions.iter().collect();

    for matching_root in [false, true] {
        let mut block = block.clone();
        if !matching_root {
            Arc::make_mut(&mut block.header).merkle_root.0[0] ^= 1;
        }
        let block = Arc::new(block);
        for proposal in [false, true] {
            let state = service_fn(|request: zs::Request| async move {
                match request {
                    zs::Request::KnownBlock(_) => Ok::<_, BoxError>(zs::Response::KnownBlock(None)),
                    _ => panic!("duplicate spends require no parent or binding read: {request:?}"),
                }
            });
            let transaction =
                service_fn(|_| -> std::future::Ready<Result<tx::Response, BoxError>> {
                    panic!("duplicate spends must be rejected before transaction verification");
                });
            let request = if proposal {
                Request::CheckProposal(block.clone().into())
            } else {
                Request::Commit(block.clone().into())
            };
            let error = SemanticBlockVerifier::new(
                &network,
                crate::transaction::boxed_state(state),
                crate::transaction::boxed_transaction_verifier(transaction),
            )
            .oneshot(request)
            .await
            .expect_err("the block has a mismatched root or a duplicate spend");
            if matching_root {
                assert!(
                    matches!(&error, VerifyBlockError::Commit(
                        zs::CommitBlockError::ValidateContextError(source)
                    ) if matches!(source.as_ref(), zs::ValidateContextError::DuplicateTransparentSpend {
                        outpoint: found, ..
                    } if *found == outpoint)),
                    "{error:?}"
                );
                assert_eq!(error.misbehavior_score(), 100);
                assert_eq!(
                    error.body_verification_class(),
                    BodyVerificationClass::ConsensusInvalid(BodyRuleId::new(
                        "context.duplicate_transparent_spend"
                    ))
                );
                assert!(error.rejects_template());
            } else {
                assert_eq!(
                    error.body_verification_class(),
                    BodyVerificationClass::PayloadMismatch(
                        BodyCommitmentKind::TransactionMerkleRoot
                    )
                );
            }
        }
    }
}

#[test]
fn duplicate_transparent_spends_keep_internal_duplicates_in_transaction_checks() {
    let network = librustzcash_conversion_test_network(NetworkUpgrade::Nu5);
    let mut block = nu5_prepared_test_block(&network, Some(LockTime::unlocked()));
    let transaction = Arc::make_mut(&mut block.transactions[1]);
    let Transaction::V5 { inputs, .. } = transaction else {
        unreachable!("the prepared transaction is V5")
    };
    inputs.push(inputs[0].clone());
    assert!(check::transparent_spends_are_unique(&index::BodyIndex::spends(&block)).is_ok());
    let error = tx::check::spend_conflicts(&block.transactions[1]).unwrap_err();
    assert!(matches!(
        error,
        TransactionError::DuplicateTransparentSpend(_)
    ));
    assert_eq!(error.mempool_misbehavior_score(), 0);
}

#[test]
fn duplicate_transparent_spends_distinguish_output_indices() {
    let network = librustzcash_conversion_test_network(NetworkUpgrade::Nu5);
    let mut block = nu5_prepared_test_block(&network, Some(LockTime::unlocked()));
    let mut second = block.transactions[1].as_ref().clone();
    let Transaction::V5 { inputs, .. } = &mut second else {
        unreachable!("the prepared transaction is V5")
    };
    let transparent::Input::PrevOut { outpoint, .. } = &mut inputs[0] else {
        unreachable!("the prepared transaction spends a transparent output")
    };
    outpoint.index = 1;
    block.transactions.push(Arc::new(second));
    assert!(check::transparent_spends_are_unique(&index::BodyIndex::spends(&block)).is_ok());
}

/// A future header time is rejected before any transaction is verified. Proposals fail on it at
/// once; a committed block first checks that the delivered body is the header's, so a tampered
/// body under a future-timed header is still reported as a payload mismatch.
#[tokio::test]
async fn quick_header_time_failure_keeps_committed_merkle_binding() {
    use zakura_header_chain::{BodyCommitmentKind, BodyVerificationClass};

    let _init_guard = zakura_test::init();
    let network = librustzcash_conversion_test_network(NetworkUpgrade::Nu5);
    let mut block = nu5_prepared_test_block(&network, None);
    Arc::make_mut(&mut block.header).time = Utc::now()
        .checked_add_signed(chrono::Duration::hours(3))
        .expect("three hours fits in the supported time range");

    for matching_root in [false, true] {
        let mut block = block.clone();
        if !matching_root {
            Arc::make_mut(&mut block.header).merkle_root.0[0] ^= 1;
        }
        let block = Arc::new(block);
        for proposal in [false, true] {
            let state = service_fn(|request: zs::Request| async move {
                match request {
                    zs::Request::KnownBlock(_) => Ok::<_, BoxError>(zs::Response::KnownBlock(None)),
                    _ => panic!("a future header time needs no contextual or binding check"),
                }
            });
            let transaction =
                service_fn(|_| -> std::future::Ready<Result<tx::Response, BoxError>> {
                    panic!("a future header time must precede transaction verification");
                });
            let request = if proposal {
                Request::CheckProposal(block.clone().into())
            } else {
                Request::Commit(block.clone().into())
            };
            let error = SemanticBlockVerifier::new(
                &network,
                crate::transaction::boxed_state(state),
                crate::transaction::boxed_transaction_verifier(transaction),
            )
            .oneshot(request)
            .await
            .expect_err("a future header time is rejected");
            if !proposal && !matching_root {
                assert_eq!(
                    error.body_verification_class(),
                    BodyVerificationClass::PayloadMismatch(
                        BodyCommitmentKind::TransactionMerkleRoot
                    ),
                    "{error:?}"
                );
            } else {
                assert!(matches!(error, VerifyBlockError::Time(_)), "{error:?}");
            }
        }
    }
}

/// Proposals fail cheap body checks immediately; committed bodies must first match the header.
/// Neither hashes authorizing data before reporting the failure.
#[tokio::test]
async fn quick_body_failures_preserve_committed_merkle_binding() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use zakura_chain::parameters::ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT;
    use zakura_chain::transaction::arbitrary::fake_v5_with_orchard_actions;
    use zakura_header_chain::{BodyCommitmentKind, BodyVerificationClass};

    let _init_guard = zakura_test::init();
    let network = zip234_test_network(Height(100));
    let mut bad_coinbase = zip234_test_block(&network, Height(1), Amount::zero());
    bad_coinbase
        .transactions
        .push(Arc::new(v5_coinbase_transaction(
            NetworkUpgrade::Nu7,
            Height(2),
            &network,
        )));
    let mut over_limit = zip234_test_block(&network, Height(1), Amount::zero());
    let mut transaction = fake_v5_with_orchard_actions(
        usize::try_from(ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT + 1)
            .expect("the action count fits in usize"),
    );
    let Transaction::V5 {
        network_upgrade, ..
    } = Arc::make_mut(&mut transaction)
    else {
        unreachable!("the V5 fixture helper returns a V5 transaction");
    };
    *network_upgrade = NetworkUpgrade::Nu7;
    over_limit.transactions.push(transaction);
    let cases = [
        (bad_coinbase, TransactionError::CoinbaseAfterFirst),
        (
            over_limit,
            TransactionError::OrchardActionsExceedBlockLimit {
                actions: ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT + 1,
                limit: ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT,
            },
        ),
    ];

    for (mut block, expected) in cases {
        Arc::make_mut(&mut block.header).merkle_root = block.transactions.iter().collect();
        for matching_root in [false, true] {
            let mut block = block.clone();
            if !matching_root {
                Arc::make_mut(&mut block.header).merkle_root.0[0] ^= 1;
            }
            let block = Arc::new(block);
            for proposal in [false, true] {
                let binding_checks = Arc::new(AtomicUsize::new(0));
                let state = {
                    let binding_checks = binding_checks.clone();
                    service_fn(move |request: zs::Request| {
                        let binding_checks = binding_checks.clone();
                        async move {
                            Ok::<_, BoxError>(match request {
                                zs::Request::KnownBlock(_) => zs::Response::KnownBlock(None),
                                zs::Request::CheckAuthDataCommitment(commitment) => {
                                    assert!(!proposal && matching_root);
                                    // A cheap body failure is reported before any
                                    // authorizing data is hashed, so state computes the root.
                                    assert_eq!(commitment.auth_data_root, None);
                                    binding_checks.fetch_add(1, Ordering::SeqCst);
                                    zs::Response::AuthDataCommitment(zs::AuthDataCommitment::Bound)
                                }
                                _ => panic!("cheap failures precede contextual validation"),
                            })
                        }
                    })
                };
                let transaction =
                    service_fn(|_| -> std::future::Ready<Result<tx::Response, BoxError>> {
                        panic!("cheap body failures must precede transaction verification");
                    });
                let request = if proposal {
                    Request::CheckProposal(block.clone().into())
                } else {
                    Request::Commit(block.clone().into())
                };
                let error = SemanticBlockVerifier::new(
                    &network,
                    crate::transaction::boxed_state(state),
                    crate::transaction::boxed_transaction_verifier(transaction),
                )
                .oneshot(request)
                .await
                .expect_err("the invalid body is rejected");
                if !proposal && !matching_root {
                    assert_eq!(
                        error.body_verification_class(),
                        BodyVerificationClass::PayloadMismatch(
                            BodyCommitmentKind::TransactionMerkleRoot
                        ),
                        "{error:?}"
                    );
                } else if matches!(expected, TransactionError::CoinbaseAfterFirst) {
                    assert!(
                        matches!(error, VerifyBlockError::Block {
                        source: BlockError::Transaction(ref found)
                    } if *found == expected),
                        "{error:?}"
                    );
                } else {
                    assert!(
                        matches!(error, VerifyBlockError::Transaction(ref found)
                        if *found == expected),
                        "{error:?}"
                    );
                }
                assert_eq!(
                    binding_checks.load(Ordering::SeqCst),
                    usize::from(!proposal && matching_root)
                );
            }
        }
    }
}

/// The block verifier hashes each transaction's ZIP-244 tree once, and hands the results to the
/// transaction verifier and the state instead of letting each recompute them.
#[tokio::test]
async fn verifier_passes_precomputed_transaction_ids_and_auth_data_root() {
    use std::sync::Mutex;

    let _init_guard = zakura_test::init();
    let network = librustzcash_conversion_test_network(NetworkUpgrade::Nu5);
    let block = Arc::new(nu5_prepared_test_block(
        &network,
        Some(LockTime::unlocked()),
    ));
    assert!(block.transactions.iter().all(|tx| tx.version() == 5));

    let proposed = Arc::new(Mutex::new(None));
    let state = {
        let proposed = proposed.clone();
        service_fn(move |request: zs::Request| {
            let proposed = proposed.clone();
            async move {
                let response = match request {
                    zs::Request::KnownBlock(_) => zs::Response::KnownBlock(None),
                    zs::Request::CheckParentInputs { .. } => {
                        zs::Response::ParentInputs(zs::ParentInputs::Inconclusive)
                    }
                    zs::Request::CheckBlockProposalValidity(block) => {
                        *proposed
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(block);
                        zs::Response::ValidBlockProposal
                    }
                    _ => panic!("unexpected state request: {request:?}"),
                };
                Ok::<_, BoxError>(response)
            }
        })
    };
    let requested_ids = Arc::new(Mutex::new(Vec::new()));
    let transaction = {
        let requested_ids = requested_ids.clone();
        service_fn(move |request: tx::Request| {
            let requested_ids = requested_ids.clone();
            async move {
                let tx::Request::Block {
                    transaction_id,
                    ref transaction,
                    ..
                } = request
                else {
                    panic!("block verification sends block transaction requests");
                };
                requested_ids
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push((transaction_id, transaction.unmined_id()));
                Ok::<_, BoxError>(accept_block_transaction(request))
            }
        })
    };
    let mut verifier = SemanticBlockVerifier::new(
        &network,
        crate::transaction::boxed_state(state),
        crate::transaction::boxed_transaction_verifier(transaction),
    );

    prepare_for_test(&mut verifier, block.clone()).await;

    let requested_ids = requested_ids
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    assert_eq!(requested_ids.len(), block.transactions.len());
    for (supplied, recomputed) in requested_ids.iter() {
        assert!(matches!(supplied, UnminedTxId::Witnessed(_)));
        assert_eq!(supplied, recomputed);
    }
    let proposed = proposed
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take()
        .expect("the verifier sends the block to state");
    assert_eq!(proposed.auth_data_root, Some(block.auth_data_root()));
}

#[test]
fn template_rejection_distinguishes_expiry_from_service_failure() {
    let network = Network::new_regtest(Default::default());
    let block = nu5_prepared_test_block(&network, Some(LockTime::unlocked()));
    let transaction = &block.transactions[1];
    tx::check::non_coinbase_expiry_height(&Height(1), transaction).unwrap();
    let error = tx::check::non_coinbase_expiry_height(&Height(2), transaction).unwrap_err();
    assert!(VerifyBlockError::Transaction(error).rejects_template());
    assert!(
        !VerifyBlockError::ValidateProposal("proposal parent changed".into()).rejects_template()
    );
    assert!(!VerifyBlockError::Commit(zs::CommitBlockError::QueueFull).rejects_template());
    assert!(!VerifyBlockError::ValidateProposal(Box::new(
        zs::ValidateContextError::InvalidAncestorBlock(block.hash())
    ))
    .rejects_template());
    assert!(VerifyBlockError::ValidateProposal(Box::new(
        zs::ValidateContextError::InvalidBlockCommitment(
            zakura_chain::block::CommitmentError::InvalidSapingRootBytes,
        )
    ))
    .rejects_template());
    assert!(VerifyBlockError::from(BlockError::MissingHeight(block.hash())).rejects_template());
    let frozen = || TransactionError::FrozenShieldedPool {
        pool: zakura_chain::shielded_pool::ShieldedPool::Sapling,
        freeze_height: Height(2),
    };
    assert!(VerifyBlockError::Transaction(frozen()).rejects_template());
    assert!(VerifyBlockError::from(BlockError::Transaction(frozen())).rejects_template());
    assert!(!VerifyBlockError::StateService {
        source: "service unavailable".into(),
        hash: block.hash()
    }
    .rejects_template());
}

#[tokio::test]
async fn mined_orphan_replays_skip_transaction_verification() {
    let _init_guard = zakura_test::init();
    let network = librustzcash_conversion_test_network(NetworkUpgrade::Nu5);
    let candidate = Arc::new(nu5_prepared_test_block(&network, None));
    let state = service_fn(|request| async move {
        assert!(matches!(request, zs::Request::KnownBlock(_)));
        Ok::<_, BoxError>(zs::Response::KnownBlock(None))
    });
    let transaction = service_fn(|_| -> std::future::Ready<Result<tx::Response, BoxError>> {
        panic!("orphan replay must not reach transaction verification")
    });
    let mut verifier = SemanticBlockVerifier::new(
        &network,
        crate::transaction::boxed_state(state),
        crate::transaction::boxed_transaction_verifier(transaction),
    );
    let result = verifier
        .ready()
        .await
        .unwrap()
        .call(Request::CommitMined {
            size: candidate.zcash_serialized_size(),
            block: candidate.into(),
            admission: zs::BlockAdmission::pending(),
        })
        .await;

    assert!(matches!(
        result,
        Err(VerifyBlockError::Commit(
            zs::CommitBlockError::MissingMinedParent
        ))
    ));
}

/// Prepares `candidate`, then commits it with `solve` applied, and checks the resulting error.
///
/// A cache hit skips full semantic verification, so every header field a solution may set has to
/// be rechecked on the fast path. Each of these tests changes one of them.
async fn assert_prepared_commit_rejects(
    network: &Network,
    candidate: Arc<Block>,
    solve: impl FnOnce(&mut Block),
    expected: impl Fn(&VerifyBlockError) -> bool,
) {
    let mut verifier = prepared_test_verifier(network);
    prepare_for_test(&mut verifier, candidate.clone()).await;

    let mut solved = (*candidate).clone();
    solve(&mut solved);
    let result = verifier
        .ready()
        .await
        .expect("the verifier is ready")
        .call(Request::CommitMined {
            size: solved.zcash_serialized_size(),
            block: Arc::new(solved).into(),
            admission: zs::BlockAdmission::pending(),
        })
        .await;

    let error = result.expect_err("the recheck rejects the solved block");
    assert!(expected(&error), "unexpected recheck error: {error:?}");
}

#[tokio::test]
async fn prepared_mined_commit_rechecks_equihash() {
    let _init_guard = zakura_test::init();
    let network = Network::Mainnet;
    let candidate = Arc::new(
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
            .expect("the genesis block deserializes"),
    );

    assert_prepared_commit_rejects(
        &network,
        candidate,
        |solved| {
            Arc::make_mut(&mut solved.header).solution =
                zakura_chain::work::equihash::Solution::for_proposal_for_network(&Network::Mainnet);
            let height = solved
                .coinbase_height()
                .expect("the candidate has a coinbase height");
            for nonce in 0u32.. {
                Arc::make_mut(&mut solved.header).nonce.0[..4]
                    .copy_from_slice(&nonce.to_le_bytes());
                let hash = solved.hash();
                if check::difficulty_is_valid(&solved.header, &Network::Mainnet, &height, &hash)
                    .is_ok()
                {
                    break;
                }
            }
        },
        |error| matches!(error, VerifyBlockError::Equihash { .. }),
    )
    .await;
}

#[tokio::test]
async fn prepared_mined_commit_rechecks_difficulty() {
    let _init_guard = zakura_test::init();
    let network = Network::Mainnet;
    let candidate = Arc::new(
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
            .expect("the genesis block deserializes"),
    );
    let mut verifier = prepared_test_verifier(&network);
    prepare_for_test(&mut verifier, candidate.clone()).await;

    let mut solved = (*candidate).clone();
    Arc::make_mut(&mut solved.header).difficulty_threshold = INVALID_COMPACT_DIFFICULTY;
    let result = verifier
        .ready()
        .await
        .expect("the verifier is ready")
        .call(Request::CommitMined {
            size: solved.zcash_serialized_size(),
            block: Arc::new(solved).into(),

            admission: zs::BlockAdmission::pending(),
        })
        .await;

    assert!(matches!(
        result,
        Err(VerifyBlockError::Block {
            source: BlockError::InvalidDifficulty(_, _)
        })
    ));
}

#[tokio::test]
async fn prepared_mined_commit_rechecks_header_time() {
    let _init_guard = zakura_test::init();
    let network = librustzcash_conversion_test_network(NetworkUpgrade::Nu5);
    let candidate = Arc::new(nu5_prepared_test_block(&network, None));

    assert_prepared_commit_rejects(
        &network,
        candidate,
        |solved| {
            Arc::make_mut(&mut solved.header).time = Utc::now()
                .checked_add_signed(chrono::Duration::hours(3))
                .expect("three hours fits in the supported time range");
        },
        |error| matches!(error, VerifyBlockError::Time(_)),
    )
    .await;
}

#[tokio::test]
async fn prepared_mined_commit_rechecks_transaction_lock_time() {
    let _init_guard = zakura_test::init();
    let network = librustzcash_conversion_test_network(NetworkUpgrade::Nu5);
    let unlock_time = DateTime::from_timestamp(Utc::now().timestamp() - 60, 0)
        .expect("the recent timestamp is valid");
    let mut candidate = nu5_prepared_test_block(&network, Some(LockTime::Time(unlock_time)));
    Arc::make_mut(&mut candidate.header).time = unlock_time + chrono::Duration::seconds(1);

    assert_prepared_commit_rejects(
        &network,
        Arc::new(candidate),
        |solved| Arc::make_mut(&mut solved.header).time = unlock_time,
        |error| {
            matches!(
                error,
                VerifyBlockError::Transaction(TransactionError::LockedUntilAfterBlockTime(_))
            )
        },
    )
    .await;
}

#[tokio::test]
async fn preparation_rejects_invalid_merkle_content_before_caching() {
    let _init_guard = zakura_test::init();
    let network = librustzcash_conversion_test_network(NetworkUpgrade::Nu5);
    let candidate = nu5_prepared_test_block(&network, None);

    let mut bad_root = candidate.clone();
    Arc::make_mut(&mut bad_root.header).merkle_root.0[0] ^= 1;
    let bad_root_error = BlockError::BadMerkleRoot {
        actual: candidate.header.merkle_root,
        expected: bad_root.header.merkle_root,
    };

    let mut duplicate = candidate.clone();
    duplicate
        .transactions
        .push(duplicate.transactions[0].clone());
    Arc::make_mut(&mut duplicate.header).merkle_root = duplicate.transactions.iter().collect();

    let mut wrong_upgrade = candidate;
    let Transaction::V5 {
        network_upgrade, ..
    } = Arc::make_mut(&mut wrong_upgrade.transactions[0])
    else {
        panic!("the fixture contains a V5 coinbase transaction");
    };
    *network_upgrade = NetworkUpgrade::Nu6;
    Arc::make_mut(&mut wrong_upgrade.header).merkle_root =
        wrong_upgrade.transactions.iter().collect();

    for (description, candidate, expected) in [
        ("incorrect Merkle root", bad_root, bad_root_error),
        (
            "duplicate transaction with a matching Merkle root",
            duplicate,
            BlockError::DuplicateTransaction,
        ),
        (
            "wrong transaction network upgrade with a matching Merkle root",
            wrong_upgrade,
            BlockError::WrongTransactionConsensusBranchId,
        ),
    ] {
        for source in [
            PreparedCandidateSource::ServerTemplate,
            PreparedCandidateSource::ClientProposal,
        ] {
            let candidate = Arc::new(candidate.clone());
            let state = service_fn(|request: zs::Request| async move {
                Ok::<_, BoxError>(match request {
                    zs::Request::KnownBlock(hash) => zs::Response::KnownBlock(
                        (hash == block::Hash([0; 32])).then_some(zs::KnownBlock::Finalized),
                    ),
                    // A mined commit's rejection confirms the auth data binding afterwards.
                    zs::Request::CheckAuthDataCommitment(_) => {
                        zs::Response::AuthDataCommitment(zs::AuthDataCommitment::Bound)
                    }
                    _ => panic!("invalid content must be rejected before contextual validation"),
                })
            });
            let transaction =
                service_fn(|_| -> std::future::Ready<Result<tx::Response, BoxError>> {
                    panic!("invalid content must be rejected before transaction verification");
                });
            let mut verifier = SemanticBlockVerifier::new(
                &network,
                crate::transaction::boxed_state(state),
                crate::transaction::boxed_transaction_verifier(transaction),
            );

            for request in [
                Request::Prepare {
                    block: candidate.clone().into(),
                    source,
                },
                Request::CommitMined {
                    size: candidate.zcash_serialized_size(),
                    block: candidate.clone().into(),
                    admission: zs::BlockAdmission::pending(),
                },
            ] {
                let is_proposal = request.is_proposal();
                let result = verifier
                    .ready()
                    .await
                    .expect("the verifier is ready")
                    .call(request)
                    .await;
                let Err(VerifyBlockError::Block { source: error }) = result else {
                    panic!("{description}: expected block rejection, got {result:?}");
                };
                if is_proposal && matches!(expected, BlockError::DuplicateTransaction) {
                    assert_eq!(
                        error,
                        BlockError::Transaction(TransactionError::CoinbaseAfterFirst),
                        "the duplicate coinbase fails before proposal hashing"
                    );
                } else {
                    assert_eq!(error, expected, "{description}");
                }
                assert!(
                    verifier
                        .prepared_candidates
                        .lookup(&candidate, &network,)
                        .is_none(),
                    "{description}: rejected content must not enter the cache",
                );
            }
        }
    }
}

#[tokio::test]
async fn failed_preparation_does_not_populate_the_cache() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let _init_guard = zakura_test::init();
    let network = librustzcash_conversion_test_network(NetworkUpgrade::Nu5);
    let candidate = Arc::new(nu5_prepared_test_block(&network, None));
    let transaction_calls = Arc::new(AtomicUsize::new(0));
    let transaction = service_fn({
        let transaction_calls = transaction_calls.clone();
        move |request| {
            transaction_calls.fetch_add(1, Ordering::Relaxed);
            async move { Ok::<_, BoxError>(accept_block_transaction(request)) }
        }
    });
    let state = service_fn(|request: zs::Request| async move {
        match request {
            zs::Request::KnownBlock(hash) => Ok(zs::Response::KnownBlock(
                (hash == block::Hash([0; 32])).then_some(zs::KnownBlock::Finalized),
            )),
            zs::Request::CheckBlockProposalValidity(_) => {
                Err(std::io::Error::other("proposal rejected").into())
            }
            zs::Request::CommitSemanticallyVerifiedBlockWithAdmission { block, .. } => {
                Ok(zs::Response::Committed(block.hash))
            }
            _ => panic!("failed-preparation test received an unexpected request: {request:?}"),
        }
    });
    let mut verifier = SemanticBlockVerifier::new(
        &network,
        crate::transaction::boxed_state(state),
        crate::transaction::boxed_transaction_verifier(transaction),
    );

    let prepare_result = verifier
        .ready()
        .await
        .expect("the verifier is ready")
        .call(Request::Prepare {
            block: candidate.clone().into(),
            source: PreparedCandidateSource::ServerTemplate,
        })
        .await;
    assert!(matches!(
        prepare_result,
        Err(VerifyBlockError::ValidateProposal(_))
    ));
    assert_eq!(transaction_calls.load(Ordering::Relaxed), 1);

    let commit_result = verifier
        .ready()
        .await
        .expect("the verifier is ready")
        .call(Request::CommitMined {
            size: candidate.zcash_serialized_size(),
            block: candidate.into(),
            admission: zs::BlockAdmission::pending(),
        })
        .await;
    assert!(commit_result.is_ok());
    assert_eq!(transaction_calls.load(Ordering::Relaxed), 2);
}

/// Counts the work each preparation request costs.
///
/// The transaction counter covers script verification and the signature and proof batches; the
/// proposal counter covers contextual validation against a cloned non-finalized state.
fn counting_prepared_test_verifier(
    network: &Network,
) -> (
    impl Service<Request, Response = block::Hash, Error = VerifyBlockError>,
    Arc<std::sync::atomic::AtomicUsize>,
    Arc<std::sync::atomic::AtomicUsize>,
) {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let transaction_calls = Arc::new(AtomicUsize::new(0));
    let proposal_calls = Arc::new(AtomicUsize::new(0));
    let transaction = service_fn({
        let transaction_calls = transaction_calls.clone();
        move |request| {
            transaction_calls.fetch_add(1, Ordering::Relaxed);
            async move { Ok::<_, BoxError>(accept_block_transaction(request)) }
        }
    });
    let state = service_fn({
        let proposal_calls = proposal_calls.clone();
        move |request: zs::Request| {
            let proposal_calls = proposal_calls.clone();
            async move {
                let response = match request {
                    zs::Request::KnownBlock(_) => zs::Response::KnownBlock(None),
                    zs::Request::CheckBlockProposalValidity(_) => {
                        proposal_calls.fetch_add(1, Ordering::Relaxed);
                        zs::Response::ValidBlockProposal
                    }
                    _ => panic!("reuse test received an unexpected state request: {request:?}"),
                };
                Ok::<_, BoxError>(response)
            }
        }
    });

    let verifier = SemanticBlockVerifier::new(
        network,
        crate::transaction::boxed_state(state),
        crate::transaction::boxed_transaction_verifier(transaction),
    );
    (verifier, transaction_calls, proposal_calls)
}

async fn prepare_server_candidate<V>(verifier: &mut V, block: Arc<Block>)
where
    V: Service<Request, Response = block::Hash, Error = VerifyBlockError>,
{
    verifier
        .ready()
        .await
        .expect("the verifier is ready")
        .call(Request::Prepare {
            block: block.into(),

            source: PreparedCandidateSource::ServerTemplate,
        })
        .await
        .expect("the candidate prepares successfully");
}

/// A miner polling an unchanged tip and mempool must not make the node prepare the same
/// candidate again.
///
/// Every template response carries a fresh random work ID, so without reuse each poll re-runs
/// script verification, the signature batches and proposal validation for transactions the node
/// has already prepared.
#[tokio::test]
async fn unchanged_server_template_polls_reuse_the_prepared_candidate() {
    use std::sync::atomic::Ordering;

    let _init_guard = zakura_test::init();
    let network = Network::Mainnet;
    let candidate = Arc::new(
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
            .expect("the genesis block deserializes"),
    );
    let (mut verifier, transaction_calls, proposal_calls) =
        counting_prepared_test_verifier(&network);

    prepare_server_candidate(&mut verifier, candidate.clone()).await;
    let transactions_after_first = transaction_calls.load(Ordering::Relaxed);
    assert_eq!(transactions_after_first, candidate.transactions.len());
    assert_eq!(proposal_calls.load(Ordering::Relaxed), 1);

    // A later poll of the same template content, under a new work ID.
    prepare_server_candidate(&mut verifier, candidate.clone()).await;
    assert_eq!(
        transaction_calls.load(Ordering::Relaxed),
        transactions_after_first,
        "an unchanged template must not be verified again",
    );
    assert_eq!(
        proposal_calls.load(Ordering::Relaxed),
        1,
        "an unchanged template must not be validated against the state again",
    );

    // A template whose content changed is prepared as usual.
    let mut changed = (*candidate).clone();
    Arc::make_mut(&mut changed.header).previous_block_hash = block::Hash([9; 32]);
    prepare_server_candidate(&mut verifier, Arc::new(changed)).await;
    assert!(
        transaction_calls.load(Ordering::Relaxed) > transactions_after_first,
        "a changed template is verified",
    );
    assert_eq!(proposal_calls.load(Ordering::Relaxed), 2);
}

/// Speculative `ServerTemplate` preparation must preempt immediately when a live
/// block commit is in flight so it does not compete on the shared Rayon pool,
/// and the preemption error must not condemn the template.
#[tokio::test]
async fn server_template_preparation_preempts_when_commit_is_active() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    let _init_guard = zakura_test::init();
    let network = Network::Mainnet;
    let candidate = Arc::new(
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
            .expect("the genesis block deserializes"),
    );
    let mut live_block = (*candidate).clone();
    Arc::make_mut(&mut live_block.header).previous_block_hash = block::Hash([7; 32]);
    let live_block = Arc::new(live_block);
    let live_hash = live_block.hash();

    let commit_entered = Arc::new(Notify::new());
    let release_commit = Arc::new(Notify::new());
    let transaction_calls = Arc::new(AtomicUsize::new(0));
    let proposal_calls = Arc::new(AtomicUsize::new(0));

    let transaction = service_fn({
        let transaction_calls = transaction_calls.clone();
        move |request| {
            transaction_calls.fetch_add(1, Ordering::Relaxed);
            async move { Ok::<_, BoxError>(accept_block_transaction(request)) }
        }
    });
    let state = service_fn({
        let commit_entered = commit_entered.clone();
        let release_commit = release_commit.clone();
        let proposal_calls = proposal_calls.clone();
        move |request: zs::Request| {
            let commit_entered = commit_entered.clone();
            let release_commit = release_commit.clone();
            let proposal_calls = proposal_calls.clone();
            async move {
                match request {
                    zs::Request::KnownBlock(hash) if hash == live_hash => {
                        commit_entered.notify_one();
                        release_commit.notified().await;
                        Ok::<_, BoxError>(zs::Response::KnownBlock(Some(zs::KnownBlock::BestChain)))
                    }
                    zs::Request::KnownBlock(_) => Ok(zs::Response::KnownBlock(None)),
                    zs::Request::CheckBlockProposalValidity(_) => {
                        proposal_calls.fetch_add(1, Ordering::Relaxed);
                        Ok(zs::Response::ValidBlockProposal)
                    }
                    other => panic!("preemption test received unexpected state request: {other:?}"),
                }
            }
        }
    });

    let mut verifier = SemanticBlockVerifier::new(
        &network,
        crate::transaction::boxed_state(state),
        crate::transaction::boxed_transaction_verifier(transaction),
    );

    // Start a live `Request::Commit` and pause it inside state lookup.
    let commit_fut = verifier
        .ready()
        .await
        .expect("the verifier is ready")
        .call(Request::Commit(live_block.into()));
    let commit_task = tokio::spawn(commit_fut);
    commit_entered.notified().await;

    // While that commit is active, a `ServerTemplate` prepare yields before
    // dispatching any transactions and does not condemn the template.
    let err = verifier
        .ready()
        .await
        .expect("the verifier is ready")
        .call(Request::Prepare {
            block: candidate.clone().into(),
            source: PreparedCandidateSource::SpeculativeTemplate,
        })
        .await
        .expect_err("server template preparation must yield while a live commit is active");
    assert!(
        !err.rejects_template(),
        "preemption must not reject the mining template: {err:?}"
    );
    assert_eq!(
        transaction_calls.load(Ordering::Relaxed),
        0,
        "preempted template must dispatch no transaction checks"
    );
    assert_eq!(proposal_calls.load(Ordering::Relaxed), 0);

    // The miner waiting for the same candidate still gets a verdict.
    prepare_server_candidate(&mut verifier, candidate.clone()).await;
    assert_eq!(transaction_calls.load(Ordering::Relaxed), 1);
    assert_eq!(proposal_calls.load(Ordering::Relaxed), 1);

    // The next request reuses the foreground result.
    release_commit.notify_one();
    let _ = commit_task.await.expect("commit task finished");

    prepare_server_candidate(&mut verifier, candidate).await;
    assert_eq!(transaction_calls.load(Ordering::Relaxed), 1);
    assert_eq!(proposal_calls.load(Ordering::Relaxed), 1);
}

/// A client proposal's response is a verdict the client acts on, so it is verified even when an
/// equivalent server candidate is already prepared.
#[tokio::test]
async fn a_client_proposal_is_verified_even_when_a_server_candidate_matches() {
    use std::sync::atomic::Ordering;

    let _init_guard = zakura_test::init();
    let network = Network::Mainnet;
    let candidate = Arc::new(
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
            .expect("the genesis block deserializes"),
    );
    let (mut verifier, transaction_calls, proposal_calls) =
        counting_prepared_test_verifier(&network);

    prepare_server_candidate(&mut verifier, candidate.clone()).await;
    let transactions_after_server = transaction_calls.load(Ordering::Relaxed);

    verifier
        .ready()
        .await
        .expect("the verifier is ready")
        .call(Request::Prepare {
            block: candidate.into(),

            source: PreparedCandidateSource::ClientProposal,
        })
        .await
        .expect("the proposal is valid");

    assert!(
        transaction_calls.load(Ordering::Relaxed) > transactions_after_server,
        "a client proposal is verified even when a server candidate matches",
    );
    assert_eq!(proposal_calls.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn cache_eviction_between_resolution_and_commit_uses_full_verification() {
    const SERVER_CANDIDATE_LIMIT: u32 = 24;

    let _init_guard = zakura_test::init();
    let network = Network::Mainnet;
    let candidate = Arc::new(
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
            .expect("the genesis block deserializes"),
    );
    let state = service_fn(|request: zs::Request| async move {
        let response = match request {
            zs::Request::KnownBlock(hash) => zs::Response::KnownBlock(
                (hash == block::Hash([0; 32])).then_some(zs::KnownBlock::Finalized),
            ),
            zs::Request::CheckBlockProposalValidity(_) => zs::Response::ValidBlockProposal,
            _ => panic!("cache-eviction test received an unexpected state request: {request:?}"),
        };
        Ok::<_, BoxError>(response)
    });
    let transaction =
        service_fn(|request| async move { Ok::<_, BoxError>(accept_block_transaction(request)) });
    let mut verifier = SemanticBlockVerifier::new(
        &network,
        crate::transaction::boxed_state(state),
        crate::transaction::boxed_transaction_verifier(transaction),
    );
    prepare_for_test(&mut verifier, candidate.clone()).await;

    let resolved = candidate.clone();
    for index in 0..=SERVER_CANDIDATE_LIMIT {
        let mut replacement = (*candidate).clone();
        Arc::make_mut(&mut replacement.header).version = index.saturating_add(5);
        verifier.prepared_candidates.insert(
            PreparedCandidateSource::ServerTemplate,
            zs::SemanticallyVerifiedBlock::from(Arc::new(replacement)),
            &network,
        );
    }
    assert!(verifier
        .prepared_candidates
        .lookup(&candidate, &network,)
        .is_none());

    let mut tampered = (*resolved).clone();
    let extra_transaction: Transaction = zakura_test::vectors::DUMMY_TX1
        .zcash_deserialize_into()
        .expect("the dummy transaction deserializes");
    tampered.transactions.push(Arc::new(extra_transaction));
    let result = verifier
        .ready()
        .await
        .expect("the verifier is ready")
        .call(Request::CommitMined {
            size: tampered.zcash_serialized_size(),
            block: Arc::new(tampered).into(),

            admission: zs::BlockAdmission::pending(),
        })
        .await;

    assert!(matches!(
        result,
        Err(VerifyBlockError::Block {
            source: BlockError::BadMerkleRoot { .. }
        })
    ));
}

#[tokio::test]
async fn proposal_validation_succeeds_when_cache_insertion_conflicts() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let _init_guard = zakura_test::init();
    let network = librustzcash_conversion_test_network(NetworkUpgrade::Nu5);
    let candidate = Arc::new(nu5_prepared_test_block(&network, None));
    let mut conflicting_proposal = (*candidate).clone();
    Arc::make_mut(&mut conflicting_proposal.header).previous_block_hash = block::Hash([1; 32]);
    let conflicting_proposal = Arc::new(conflicting_proposal);
    let transaction_calls = Arc::new(AtomicUsize::new(0));
    let transaction = service_fn({
        let transaction_calls = transaction_calls.clone();
        move |request| {
            transaction_calls.fetch_add(1, Ordering::Relaxed);
            async move { Ok::<_, BoxError>(accept_block_transaction(request)) }
        }
    });
    let state = service_fn(|request: zs::Request| async move {
        let response = match request {
            zs::Request::KnownBlock(hash) => zs::Response::KnownBlock(
                (hash == block::Hash([0; 32]) || hash == block::Hash([1; 32]))
                    .then_some(zs::KnownBlock::Finalized),
            ),
            zs::Request::CheckBlockProposalValidity(_) => zs::Response::ValidBlockProposal,
            zs::Request::CheckParentInputs { .. } => {
                zs::Response::ParentInputs(zs::ParentInputs::Inconclusive)
            }
            zs::Request::CommitSemanticallyVerifiedBlockWithAdmission { block, .. } => {
                zs::Response::Committed(block.hash)
            }
            _ => panic!("cache-conflict test received an unexpected request: {request:?}"),
        };
        Ok::<_, BoxError>(response)
    });
    let mut verifier = SemanticBlockVerifier::new(
        &network,
        crate::transaction::boxed_state(state),
        crate::transaction::boxed_transaction_verifier(transaction),
    );

    prepare_for_test(&mut verifier, candidate).await;
    let proposal_result = verifier
        .ready()
        .await
        .expect("the verifier is ready")
        .call(Request::Prepare {
            block: conflicting_proposal.clone().into(),
            source: PreparedCandidateSource::ClientProposal,
        })
        .await;
    assert!(proposal_result.is_ok());
    assert_eq!(transaction_calls.load(Ordering::Relaxed), 2);

    let admission = zs::BlockAdmission::pending();
    let commit_result = verifier
        .ready()
        .await
        .expect("the verifier is ready")
        .call(Request::CommitMined {
            size: conflicting_proposal.zcash_serialized_size(),
            block: conflicting_proposal.into(),
            admission: admission.clone(),
        })
        .await;
    assert!(commit_result.is_ok());
    assert!(
        !admission.optimistic_relay_authorized(),
        "a proposal-only candidate stays commit-first"
    );
    assert_eq!(transaction_calls.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn prepared_and_full_commits_produce_the_same_state_input() {
    use std::sync::Mutex;

    let state_service = |committed: Arc<Mutex<Option<zs::SemanticallyVerifiedBlock>>>| {
        service_fn(move |request: zs::Request| {
            let committed = committed.clone();
            async move {
                let response = match request {
                    zs::Request::KnownBlock(hash) => zs::Response::KnownBlock(
                        (hash == block::Hash([0; 32])).then_some(zs::KnownBlock::Finalized),
                    ),
                    zs::Request::CheckBlockProposalValidity(_) => zs::Response::ValidBlockProposal,
                    zs::Request::CheckPreparedMinedRelayEligibility(_) => {
                        zs::Response::PreparedMinedRelayEligibility(
                            zs::PreparedMinedRelayEligibility::CommitFirst,
                        )
                    }
                    zs::Request::CommitSemanticallyVerifiedBlock(block)
                    | zs::Request::CommitSemanticallyVerifiedBlockWithAdmission { block, .. } => {
                        let hash = block.hash;
                        *committed
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(block);
                        zs::Response::Committed(hash)
                    }
                    _ => {
                        panic!("equivalence test received an unexpected state request: {request:?}")
                    }
                };
                Ok(response)
            }
        })
    };

    let _init_guard = zakura_test::init();
    let network = Network::Mainnet;
    let block = Arc::new(
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
            .expect("the genesis block deserializes"),
    );
    let full_commit = Arc::new(Mutex::new(None));
    let prepared_commit = Arc::new(Mutex::new(None));
    let transaction = || {
        service_fn(|request| async move { Ok::<_, BoxError>(accept_block_transaction(request)) })
    };

    let mut full_verifier = SemanticBlockVerifier::new(
        &network,
        crate::transaction::boxed_state(state_service(full_commit.clone())),
        crate::transaction::boxed_transaction_verifier(transaction()),
    );
    let full_hash = full_verifier
        .ready()
        .await
        .expect("the full verifier is ready")
        .call(Request::Commit(block.clone().into()))
        .await
        .expect("full verification commits the block");

    let mut prepared_verifier = SemanticBlockVerifier::new(
        &network,
        crate::transaction::boxed_state(state_service(prepared_commit.clone())),
        crate::transaction::boxed_transaction_verifier(transaction()),
    );
    prepare_for_test(&mut prepared_verifier, block.clone()).await;
    let prepared_hash = prepared_verifier
        .ready()
        .await
        .expect("the prepared verifier is ready")
        .call(Request::CommitMined {
            size: block.zcash_serialized_size(),
            block: block.into(),

            admission: zs::BlockAdmission::pending(),
        })
        .await
        .expect("prepared verification commits the block");

    assert_eq!(prepared_hash, full_hash);

    // Each submission takes a fresh process-wide receipt order, so compare the rest.
    let take_commit = |commit: &Mutex<Option<zs::SemanticallyVerifiedBlock>>| {
        let mut block = commit
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
            .expect("the verifier committed the block");
        assert!(block.receipt_order.take().is_some());
        block
    };
    let mut prepared = take_commit(&prepared_commit);
    let full = take_commit(&full_commit);
    assert_eq!(full.origin, zs::BlockOrigin::Network);
    assert_eq!(
        prepared.origin,
        zs::BlockOrigin::LocalSubmission {
            size: prepared.block.zcash_serialized_size(),
        }
    );
    // Origin selects relay ordering; it does not change the verified block's state effects.
    prepared.origin = full.origin;
    assert_eq!(prepared, full);
}

/// Outputs read at the parent go to the transaction checks but never join the block's own
/// outputs. A spend of a later output in the same block therefore still reaches state's
/// in-block ordering check, which rejects it as an early spend.
#[tokio::test]
async fn parent_outputs_stay_out_of_the_in_block_ordering_check() {
    use std::sync::Mutex;

    let _init_guard = zakura_test::init();
    let network = librustzcash_conversion_test_network(NetworkUpgrade::Nu5);
    let mut block = nu5_prepared_test_block(&network, None);
    let height = Height(1);

    let external = |byte| transparent::OutPoint {
        hash: zakura_chain::transaction::Hash([byte; 32]),
        index: 0,
    };
    let spend = |outpoint| transparent::Input::PrevOut {
        outpoint,
        unlock_script: transparent::Script::new(&[]),
        sequence: 0,
    };
    let output = transparent::Output {
        value: Amount::try_from(1).expect("one zatoshi is a valid amount"),
        lock_script: transparent::Script::new(&[]),
    };
    let v5 = |inputs, outputs| Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        lock_time: LockTime::unlocked(),
        expiry_height: height,
        inputs,
        outputs,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };
    let later = v5(vec![spend(external(2))], vec![output.clone()]);
    let later_output = transparent::OutPoint {
        hash: later.hash(),
        index: 0,
    };
    // Index 1 spends the output created at index 2.
    let early = v5(vec![spend(later_output), spend(external(1))], Vec::new());
    block.transactions.push(Arc::new(early));
    block.transactions.push(Arc::new(later));
    Arc::make_mut(&mut block.header).merkle_root = block.transactions.iter().collect();
    let block = Arc::new(block);

    let parent_utxos = Arc::new(zs::ParentUtxos::new_for_test(
        block.header.previous_block_hash,
        [external(1), external(2)]
            .into_iter()
            .map(|outpoint| {
                (
                    outpoint,
                    transparent::OrderedUtxo::from_utxo(
                        transparent::Utxo::new(output.clone(), height, false),
                        1,
                    ),
                )
            })
            .collect(),
    ));
    let committed = Arc::new(Mutex::new(None));
    let state = service_fn({
        let parent_utxos = parent_utxos.clone();
        let committed = committed.clone();
        move |request: zs::Request| {
            let parent_utxos = parent_utxos.clone();
            let committed = committed.clone();
            async move {
                Ok::<_, BoxError>(match request {
                    zs::Request::KnownBlock(hash) => zs::Response::KnownBlock(
                        (hash == block::Hash([0; 32])).then_some(zs::KnownBlock::Finalized),
                    ),
                    zs::Request::CheckParentInputs { outpoints, .. } => {
                        assert_eq!(*outpoints, [external(1), external(2)]);
                        zs::Response::ParentInputs(zs::ParentInputs::Unspent(parent_utxos))
                    }
                    zs::Request::CommitSemanticallyVerifiedBlock(block)
                    | zs::Request::CommitSemanticallyVerifiedBlockWithAdmission { block, .. } => {
                        let hash = block.hash;
                        *committed
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(block);
                        zs::Response::Committed(hash)
                    }
                    _ => panic!("unexpected state request: {request:?}"),
                })
            }
        }
    });
    let transaction = service_fn({
        let parent_utxos = parent_utxos.clone();
        move |request: tx::Request| {
            let tx::Request::Block {
                known_utxos,
                parent_utxos: request_parent_utxos,
                ..
            } = &request
            else {
                panic!("block verification sent a mempool transaction request");
            };
            assert_eq!(*request_parent_utxos, parent_utxos);
            assert_eq!(known_utxos[&later_output].tx_index_in_block, 2);
            async move { Ok::<_, BoxError>(accept_block_transaction(request)) }
        }
    });

    SemanticBlockVerifier::new(
        &network,
        crate::transaction::boxed_state(state),
        crate::transaction::boxed_transaction_verifier(transaction),
    )
    .oneshot(Request::Commit(block.clone().into()))
    .await
    .expect("the block reaches state");

    let committed = committed
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take()
        .expect("the verifier committed the block");
    // State checks spends against these outputs. The later output keeps its index, so the spend
    // at index 1 fails there, and no parent output can stand in for it.
    let transaction_hashes: Vec<_> = block.transactions.iter().map(|tx| tx.hash()).collect();
    assert_eq!(
        *committed.new_outputs,
        transparent::new_ordered_outputs(&block, &transaction_hashes)
    );
    assert_eq!(committed.new_outputs[&later_output].tx_index_in_block, 2);
    assert!(!committed.new_outputs.contains_key(&external(1)));
    assert!(!committed.new_outputs.contains_key(&external(2)));
    // State reuses the parent outputs instead of reading them again.
    assert_eq!(committed.parent_utxos, parent_utxos);
}

#[tokio::test]
async fn cancelled_block_verification_keeps_downstream_payloads_charged() {
    use std::sync::Mutex;
    use zakura_node_services::block_memory::{
        Admission, BlockHandle, DecodedBlockPool, TransactionHandle,
    };

    let _init_guard = zakura_test::init();
    for stop_at_transaction in [true, false] {
        let block =
            Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
                .expect("the genesis block deserializes");
        let bytes = block.attributed_memory_size_bytes();
        let pool = DecodedBlockPool::for_pipeline(std::num::NonZeroU64::MAX, bytes);
        let block = pool.try_admit(block, Admission::WithinLimit).unwrap();
        let transaction_holder = Arc::new(Mutex::new(None));
        let state_holder = Arc::new(Mutex::new(None));
        let reached = Arc::new(tokio::sync::Notify::new());
        let transaction = service_fn({
            let holder = transaction_holder.clone();
            let reached = reached.clone();
            move |request: tx::Request| {
                let tx::Request::Block { transaction, .. } = &request else {
                    panic!("block verification sends a block transaction");
                };
                assert!(matches!(transaction, TransactionHandle::Block { .. }));
                if stop_at_transaction {
                    *holder.lock().unwrap() = Some(transaction.clone());
                    reached.notify_one();
                }
                async move {
                    if stop_at_transaction {
                        std::future::pending().await
                    } else {
                        Ok::<_, BoxError>(accept_block_transaction(request))
                    }
                }
            }
        });
        let state = service_fn({
            let holder = state_holder.clone();
            let reached = reached.clone();
            move |request: zs::Request| {
                let holder = holder.clone();
                let reached = reached.clone();
                async move {
                    match request {
                        zs::Request::KnownBlock(hash) => Ok(zs::Response::KnownBlock(
                            (hash == block::Hash([0; 32])).then_some(zs::KnownBlock::Finalized),
                        )),
                        zs::Request::CommitSemanticallyVerifiedBlock(block) => {
                            assert!(matches!(block.block, BlockHandle::Owned(_)));
                            *holder.lock().unwrap() = Some(block);
                            reached.notify_one();
                            std::future::pending::<Result<zs::Response, BoxError>>().await
                        }
                        other => panic!("unexpected state request: {other:?}"),
                    }
                }
            }
        });
        let verifier = SemanticBlockVerifier::new(
            &Network::Mainnet,
            crate::transaction::boxed_state(state),
            crate::transaction::boxed_transaction_verifier(transaction),
        );
        let task = tokio::spawn(verifier.oneshot(Request::Commit(block.into())));
        tokio::time::timeout(std::time::Duration::from_secs(10), reached.notified())
            .await
            .expect("verification reaches the selected downstream boundary");
        assert!(bytes > 0);
        assert_eq!(pool.reserved_bytes(), bytes);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(
            pool.reserved_bytes(),
            bytes,
            "cancelled verifier must leave downstream payloads charged"
        );
        if stop_at_transaction {
            assert!(state_holder.lock().unwrap().is_none());
            assert!(transaction_holder.lock().unwrap().take().is_some());
        } else {
            assert!(transaction_holder.lock().unwrap().is_none());
            assert!(state_holder.lock().unwrap().take().is_some());
        }
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn owned_block_view_preserves_consensus_checks_and_charge() -> Result<(), Report> {
    use zakura_chain::block::BlockRef;
    use zakura_chain::serialization::ZcashSerialize;
    use zakura_node_services::block_memory::{Admission, DecodedBlockPool};

    let block = Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_434873_BYTES[..])?;
    let network = Network::Mainnet;
    let height = block
        .coinbase_height()
        .expect("the fixture has a coinbase height");
    let subsidy = block_subsidy(height, &network, None)?;
    let hashes: Vec<_> = block.transactions.iter().map(|tx| tx.hash()).collect();
    let encoded = block.zcash_serialize_to_vec()?;
    let bytes = block.attributed_memory_size_bytes();
    let pool = DecodedBlockPool::for_pipeline(std::num::NonZeroU64::MAX, bytes);
    let owner = pool.try_admit(block, Admission::WithinLimit).unwrap();
    let view: &BlockRef = &owner;
    let coinbase = check::coinbase_is_first(&owner)?;
    let retained = owner.transaction(0).unwrap();
    assert!(std::ptr::eq(coinbase, &*retained));
    assert!(std::ptr::eq(
        view.transactions().next().unwrap(),
        &*retained
    ));
    assert_eq!(view.transactions().len(), hashes.len());
    assert_eq!(view.coinbase_height(), Some(height));
    assert_eq!(owner.zcash_serialize_to_vec()?, encoded);
    check::merkle_root_validity(&network, &owner, &hashes)?;
    check::subsidy_is_valid(&owner, &network, subsidy)?;
    assert!(check::merkle_root_validity(&network, &owner, &hashes[1..]).is_err());
    assert_eq!(pool.reserved_bytes(), bytes);
    drop(owner);
    assert_eq!(pool.reserved_bytes(), bytes);
    drop(retained);
    assert_eq!(pool.reserved_bytes(), 0);
    Ok(())
}

#[test]
fn coinbase_is_first_for_historical_blocks() -> Result<(), Report> {
    let _init_guard = zakura_test::init();

    let block_iter = zakura_test::vectors::BLOCKS.iter();

    for block in block_iter {
        let block = block
            .zcash_deserialize_into::<Block>()
            .expect("block is structurally valid");

        check::coinbase_is_first(&block)
            .expect("the coinbase in a historical block should be valid");
    }

    Ok(())
}

#[test]
fn difficulty_is_valid_for_historical_blocks() -> Result<(), Report> {
    let _init_guard = zakura_test::init();
    for network in Network::iter() {
        difficulty_is_valid_for_network(network)?;
    }

    Ok(())
}

fn difficulty_is_valid_for_network(network: Network) -> Result<(), Report> {
    let block_iter = network.block_iter();

    for (&height, block) in block_iter {
        let block = block
            .zcash_deserialize_into::<Block>()
            .expect("block is structurally valid");

        check::difficulty_is_valid(&block.header, &network, &Height(height), &block.hash())
            .expect("the difficulty from a historical block should be valid");
    }

    Ok(())
}

#[test]
fn difficulty_validation_failure() -> Result<(), Report> {
    let _init_guard = zakura_test::init();

    // Get a block in the mainnet, and mangle its difficulty field
    let block =
        Arc::<Block>::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_415000_BYTES[..])
            .expect("block should deserialize");
    let mut block = Arc::try_unwrap(block).expect("block should unwrap");
    let height = block.coinbase_height().unwrap();
    let hash = block.hash();

    // Set the difficulty field to an invalid value
    Arc::make_mut(&mut block.header).difficulty_threshold = INVALID_COMPACT_DIFFICULTY;

    // Validate the block
    let result =
        check::difficulty_is_valid(&block.header, &Network::Mainnet, &height, &hash).unwrap_err();
    let expected = BlockError::InvalidDifficulty(height, hash);
    assert_eq!(expected, result);

    // Get a block in the testnet, but tell the validator it's from the mainnet
    let block =
        Arc::<Block>::zcash_deserialize(&zakura_test::vectors::BLOCK_TESTNET_925483_BYTES[..])
            .expect("block should deserialize");
    let block = Arc::try_unwrap(block).expect("block should unwrap");
    let height = block.coinbase_height().unwrap();
    let hash = block.hash();
    let difficulty_threshold = block.header.difficulty_threshold.to_expanded().unwrap();

    // Validate the block as if it is a mainnet block
    let result =
        check::difficulty_is_valid(&block.header, &Network::Mainnet, &height, &hash).unwrap_err();
    let expected = BlockError::TargetDifficultyLimit(
        height,
        hash,
        difficulty_threshold,
        Network::Mainnet,
        Network::Mainnet.target_difficulty_limit(),
    );
    assert_eq!(expected, result);

    // Get a block in the mainnet, but pass an easy hash to the validator
    let block =
        Arc::<Block>::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_415000_BYTES[..])
            .expect("block should deserialize");
    let block = Arc::try_unwrap(block).expect("block should unwrap");
    let height = block.coinbase_height().unwrap();
    let bad_hash = block::Hash([0xff; 32]);
    let difficulty_threshold = block.header.difficulty_threshold.to_expanded().unwrap();

    // Validate the block
    let result = check::difficulty_is_valid(&block.header, &Network::Mainnet, &height, &bad_hash)
        .unwrap_err();
    let expected =
        BlockError::DifficultyFilter(height, bad_hash, difficulty_threshold, Network::Mainnet);
    assert_eq!(expected, result);

    Ok(())
}

#[test]
fn equihash_is_valid_for_historical_blocks() -> Result<(), Report> {
    let _init_guard = zakura_test::init();

    let block_iter = zakura_test::vectors::BLOCKS.iter();

    for block in block_iter {
        let block = block
            .zcash_deserialize_into::<Block>()
            .expect("block is structurally valid");

        check::equihash_solution_is_valid(&block.header, &Network::Mainnet)
            .expect("the equihash solution from a historical block should be valid");
    }

    Ok(())
}

#[test]
fn subsidy_is_valid_for_historical_blocks() -> Result<(), Report> {
    let _init_guard = zakura_test::init();
    for network in Network::iter() {
        subsidy_is_valid_for_network(network)?;
    }

    Ok(())
}

fn subsidy_is_valid_for_network(network: Network) -> Result<(), Report> {
    let block_iter = network.block_iter();

    for (&height, block) in block_iter {
        let height = block::Height(height);
        let block = block
            .zcash_deserialize_into::<Block>()
            .expect("block is structurally valid");

        let canopy_activation_height = NetworkUpgrade::Canopy
            .activation_height(&network)
            .expect("Canopy activation height is known");

        // TODO: first halving, second halving, third halving, and very large halvings
        if height >= canopy_activation_height {
            let expected_block_subsidy =
                zakura_chain::parameters::subsidy::block_subsidy(height, &network, None)
                    .expect("valid block subsidy");

            check::subsidy_is_valid(&block, &network, expected_block_subsidy)
                .expect("subsidies should pass for this block");
        }
    }

    Ok(())
}

/// A generated local testnet's NU6.3 activation block must be able to satisfy
/// the ZIP-271 lockbox-disbursement subsidy rule.
///
/// NU6.1's activation height falls through to the shared activation height of
/// the local network, so `subsidy_is_valid` demands its one-time disbursement
/// outputs there. The generated network configures a zero-value P2SH marker
/// for this, so a coinbase that pays that marker must pass with no deferred
/// pool change.
#[test]
fn local_genesis_nu6_3_activation_has_satisfiable_lockbox_rule() -> Result<(), Report> {
    let generated = generate_local_testnet_with_funded_keys(
        vec!["alice".to_string(), "bob".to_string()],
        Default::default(),
    )
    .map_err(|error| eyre!(error.to_string()))?;
    let network = generated.network;
    let height = NetworkUpgrade::Nu6_3
        .activation_height(&network)
        .expect("the default local network activates NU6.3");
    let lockbox_disbursements = network.lockbox_disbursements(height);
    let [(lockbox_address, lockbox_amount)] = lockbox_disbursements.as_slice() else {
        panic!("the local network configures one lockbox marker output");
    };
    let coinbase = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: height,
        inputs: vec![zakura_chain::transparent::Input::Coinbase {
            height,
            data: b"local activation".to_vec(),
            sequence: 0,
        }],
        outputs: vec![zakura_chain::transparent::Output::new(
            *lockbox_amount,
            lockbox_address.script(),
        )],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };
    let block = Block {
        header: generated
            .blocks
            .last()
            .expect("the generated chain contains genesis")
            .header
            .clone(),
        transactions: vec![Arc::new(coinbase)],
    };
    let expected_block_subsidy = block_subsidy(height, &network, None)
        .expect("the local activation height has a block subsidy");

    // `subsidy_is_valid` skips all checks (including the lockbox rule) for a
    // zero subsidy, which would make this test vacuous.
    assert!(!expected_block_subsidy.is_zero());
    assert_eq!(
        subsidy_is_valid(&block, &network, expected_block_subsidy)?,
        check::LockboxFlows::default()
    );

    Ok(())
}

#[test]
fn coinbase_validation_failure() -> Result<(), Report> {
    let _init_guard = zakura_test::init();
    let network = Network::Mainnet;

    // Get a block in the mainnet that is inside the funding stream period,
    // and delete the coinbase transaction
    let block =
        Arc::<Block>::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_1046400_BYTES[..])
            .expect("block should deserialize");
    let mut block = Arc::try_unwrap(block).expect("block should unwrap");

    let expected_block_subsidy = zakura_chain::parameters::subsidy::block_subsidy(
        block
            .coinbase_height()
            .expect("block should have coinbase height"),
        &network,
        None,
    )
    .expect("valid block subsidy");

    // Remove coinbase transaction
    block.transactions.remove(0);

    // Validate the block using coinbase_is_first
    let result = check::coinbase_is_first(&block).unwrap_err();
    let expected = BlockError::NoTransactions;
    assert_eq!(expected, result);

    let result = check::subsidy_is_valid(&block, &network, expected_block_subsidy).unwrap_err();
    let expected = BlockError::Transaction(TransactionError::Subsidy(SubsidyError::NoCoinbase));
    assert_eq!(expected, result);

    // Get another funding stream block, and delete the coinbase transaction
    let block =
        Arc::<Block>::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_1046401_BYTES[..])
            .expect("block should deserialize");
    let mut block = Arc::try_unwrap(block).expect("block should unwrap");

    let expected_block_subsidy = zakura_chain::parameters::subsidy::block_subsidy(
        block
            .coinbase_height()
            .expect("block should have coinbase height"),
        &network,
        None,
    )
    .expect("valid block subsidy");

    // Remove coinbase transaction
    block.transactions.remove(0);

    // Validate the block using coinbase_is_first
    let result = check::coinbase_is_first(&block).unwrap_err();
    let expected = BlockError::Transaction(TransactionError::CoinbasePosition);
    assert_eq!(expected, result);

    let result = check::subsidy_is_valid(&block, &network, expected_block_subsidy).unwrap_err();
    let expected = BlockError::Transaction(TransactionError::Subsidy(SubsidyError::NoCoinbase));
    assert_eq!(expected, result);

    // Get another funding stream, and duplicate the coinbase transaction
    let block =
        Arc::<Block>::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_1180900_BYTES[..])
            .expect("block should deserialize");
    let mut block = Arc::try_unwrap(block).expect("block should unwrap");

    // Remove coinbase transaction
    block.transactions.push(
        block
            .transactions
            .first()
            .expect("block has coinbase")
            .clone(),
    );

    // Validate the block using coinbase_is_first
    let result = check::coinbase_is_first(&block).unwrap_err();
    let expected = BlockError::Transaction(TransactionError::CoinbaseAfterFirst);
    assert_eq!(expected, result);

    let expected_block_subsidy = zakura_chain::parameters::subsidy::block_subsidy(
        block
            .coinbase_height()
            .expect("block should have coinbase height"),
        &network,
        None,
    )
    .expect("valid block subsidy");

    check::subsidy_is_valid(&block, &network, expected_block_subsidy)
        .expect("subsidy does not check for extra coinbase transactions");

    Ok(())
}

#[test]
fn funding_stream_validation() -> Result<(), Report> {
    let _init_guard = zakura_test::init();
    for network in Network::iter() {
        funding_stream_validation_for_network(network)?;
    }

    Ok(())
}

fn funding_stream_validation_for_network(network: Network) -> Result<(), Report> {
    let block_iter = network.block_iter();

    let canopy_activation_height = NetworkUpgrade::Canopy
        .activation_height(&network)
        .expect("Canopy activation height is known");

    for (&height, block) in block_iter {
        let height = Height(height);

        if height >= canopy_activation_height {
            let block = Block::zcash_deserialize(&block[..]).expect("block should deserialize");
            let expected_block_subsidy =
                zakura_chain::parameters::subsidy::block_subsidy(height, &network, None)
                    .expect("valid block subsidy");

            // Validate
            let result = check::subsidy_is_valid(&block, &network, expected_block_subsidy);
            assert!(result.is_ok());
        }
    }

    Ok(())
}

#[test]
fn funding_stream_validation_failure() -> Result<(), Report> {
    let _init_guard = zakura_test::init();
    let network = Network::Mainnet;

    // Get a block in the mainnet that is inside the funding stream period.
    let block =
        Arc::<Block>::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_1046400_BYTES[..])
            .expect("block should deserialize");

    // Build the new transaction with modified coinbase outputs
    let tx = block
        .transactions
        .first()
        .map(|transaction| {
            let mut output = transaction.outputs()[0].clone();
            output.value = Amount::try_from(i32::MAX).unwrap();
            Transaction::V4 {
                inputs: transaction.inputs().to_vec(),
                outputs: vec![output],
                lock_time: transaction.lock_time().unwrap_or_else(LockTime::unlocked),
                expiry_height: Height(0),
                joinsplit_data: None,
                sapling_shielded_data: None,
            }
        })
        .unwrap();

    // Build new block
    let transactions: Vec<Arc<zakura_chain::transaction::Transaction>> = vec![Arc::new(tx)];
    let block = Block {
        header: block.header.clone(),
        transactions,
    };

    // Validate it
    let expected_block_subsidy = zakura_chain::parameters::subsidy::block_subsidy(
        block
            .coinbase_height()
            .expect("block should have coinbase height"),
        &network,
        None,
    )
    .expect("valid block subsidy");

    let result = check::subsidy_is_valid(&block, &network, expected_block_subsidy);
    let expected = Err(BlockError::Transaction(TransactionError::Subsidy(
        SubsidyError::FundingStreamNotFound,
    )));
    assert_eq!(expected, result);

    Ok(())
}

#[test]
fn miner_fees_validation_success() -> Result<(), Report> {
    let _init_guard = zakura_test::init();
    for network in Network::iter() {
        miner_fees_validation_for_network(network)?;
    }

    Ok(())
}

fn miner_fees_validation_for_network(network: Network) -> Result<(), Report> {
    let block_iter = network.block_iter();

    for (&height, block) in block_iter {
        let height = Height(height);
        if height > network.slow_start_shift() {
            let block = Block::zcash_deserialize(&block[..]).expect("block should deserialize");
            let coinbase_tx = check::coinbase_is_first(&block)?;

            let expected_block_subsidy = block_subsidy(height, &network, None)?;
            // See [ZIP-1015](https://zips.z.cash/zip-1015).
            let deferred_pool_balance_change =
                match NetworkUpgrade::Canopy.activation_height(&network) {
                    Some(activation_height) if height >= activation_height => {
                        subsidy_is_valid(&block, &network, expected_block_subsidy)?
                    }
                    _other => check::LockboxFlows::default(),
                };

            assert!(check::miner_fees_are_valid(
                coinbase_tx,
                height,
                // Set the miner fees to a high-enough amount.
                Amount::try_from(MAX_MONEY / 2).unwrap(),
                expected_block_subsidy,
                deferred_pool_balance_change,
                &network,
            )
            .is_ok(),);
        }
    }

    Ok(())
}

#[test]
fn miner_fees_validation_failure() -> Result<(), Report> {
    let _init_guard = zakura_test::init();
    let network = Network::Mainnet;
    let block = Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_347499_BYTES[..])
        .expect("block should deserialize");
    let height = block.coinbase_height().expect("valid coinbase height");
    let expected_block_subsidy = block_subsidy(height, &network, None)?;
    // See [ZIP-1015](https://zips.z.cash/zip-1015).
    let deferred_pool_balance_change = match NetworkUpgrade::Canopy.activation_height(&network) {
        Some(activation_height) if height >= activation_height => {
            subsidy_is_valid(&block, &network, expected_block_subsidy)?
        }
        _other => check::LockboxFlows::default(),
    };

    assert_eq!(
        check::miner_fees_are_valid(
            check::coinbase_is_first(&block)?,
            height,
            // Set the miner fee to an invalid amount.
            Amount::zero(),
            expected_block_subsidy,
            deferred_pool_balance_change,
            &network
        ),
        Err(BlockError::Transaction(TransactionError::Subsidy(
            SubsidyError::InvalidMinerFees,
        )))
    );

    Ok(())
}

#[derive(Copy, Clone)]
struct LibrustzcashConversionFailure {
    name: &'static str,
    network_upgrade: NetworkUpgrade,
    rk: [u8; 32],
}

/// Every consensus branch ID in Zakura's table is known to librustzcash, so the
/// conversion can only fail on malformed Orchard data.
#[tokio::test]
async fn block_rejects_transactions_failing_librustzcash_conversion() {
    let _init_guard = zakura_test::init();

    let cases = [
        LibrustzcashConversionFailure {
            name: "incorrect curve point encoding",
            network_upgrade: NetworkUpgrade::Nu5,
            rk: [0xff; 32],
        },
        LibrustzcashConversionFailure {
            name: "rk=identity",
            network_upgrade: NetworkUpgrade::Nu5,
            rk: [0; 32],
        },
    ];

    for case in cases {
        let network = librustzcash_conversion_test_network(case.network_upgrade);
        let block = block_with_librustzcash_conversion_failure(case, &network);
        let state_service = zakura_state::init_test(&network).await;
        let genesis =
            Arc::<Block>::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
                .expect("genesis block should deserialize");
        state_service
            .clone()
            .oneshot(zs::Request::CommitCheckpointVerifiedBlock(genesis.into()))
            .await
            .expect("genesis block should commit");
        let transaction = transaction::Verifier::new_for_tests(&network, state_service.clone());
        let transaction = Buffer::new(BoxService::new(transaction), 1);
        let block_verifier = SemanticBlockVerifier::new(
            &network,
            crate::transaction::boxed_state(state_service.clone()),
            crate::transaction::boxed_transaction_verifier(transaction),
        );

        let result = block_verifier
            .oneshot(Request::CheckProposal(Arc::new(block).into()))
            .await;

        assert!(
            matches!(
                result,
                Err(VerifyBlockError::Transaction(
                    TransactionError::UnsupportedByNetworkUpgrade(5, nu),
                )) if nu == case.network_upgrade
            ),
            "{}: expected librustzcash conversion failure, got {result:?}",
            case.name,
        );
    }
}

fn librustzcash_conversion_test_network(network_upgrade: NetworkUpgrade) -> Network {
    let genesis_block =
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
            .expect("genesis block should deserialize");
    let target_difficulty_limit = genesis_block
        .header
        .difficulty_threshold
        .to_expanded()
        .expect("genesis difficulty threshold should be valid");

    let activation_heights = match network_upgrade {
        NetworkUpgrade::Nu5 => ConfiguredActivationHeights {
            nu5: Some(1),
            ..Default::default()
        },
        _ => panic!("test cases only use NU5"),
    };

    Parameters::build()
        .with_genesis_hash(genesis_block.hash())
        .expect("failed to set genesis hash")
        .with_checkpoints(ConfiguredCheckpoints::HeightsAndHashes(vec![(
            Height(0),
            genesis_block.hash(),
        )]))
        .expect("failed to set genesis checkpoint")
        .with_activation_heights(activation_heights)
        .expect("failed to set test activation heights")
        .clear_funding_streams()
        .with_slow_start_interval(Height::MIN)
        .with_disable_pow(true)
        .disable_temporary_orchard_disabling_soft_fork()
        .with_target_difficulty_limit(target_difficulty_limit)
        .expect("failed to set target difficulty limit")
        .to_network()
        .expect("failed to build configured network")
}

fn block_with_librustzcash_conversion_failure(
    case: LibrustzcashConversionFailure,
    network: &Network,
) -> Block {
    let height = Height(1);
    let mut block =
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
            .expect("genesis block should deserialize");
    let parent_hash = block.hash();

    block.transactions = vec![
        Arc::new(v5_coinbase_transaction(
            case.network_upgrade,
            height,
            network,
        )),
        Arc::new(failing_librustzcash_v5_transaction(case, height)),
    ];
    let header = Arc::make_mut(&mut block.header);
    header.previous_block_hash = parent_hash;
    header.merkle_root = block.transactions.iter().collect();

    block
}

fn v5_coinbase_transaction(
    network_upgrade: NetworkUpgrade,
    height: Height,
    network: &Network,
) -> Transaction {
    let mut outputs = vec![transparent::Output {
        value: block_subsidy(
            height,
            network,
            Some(MAX_MONEY.try_into().expect("valid money reserve")),
        )
        .expect("valid test block subsidy"),
        lock_script: transparent::Script::new(&[0]),
    }];

    outputs.extend(
        network
            .lockbox_disbursements(height)
            .into_iter()
            .map(|(address, value)| transparent::Output {
                value,
                lock_script: address.script(),
            }),
    );

    Transaction::V5 {
        network_upgrade,
        lock_time: LockTime::unlocked(),
        expiry_height: height,
        inputs: vec![transparent::Input::Coinbase {
            height,
            data: vec![],
            sequence: u32::MAX,
        }],
        outputs,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    }
}

fn failing_librustzcash_v5_transaction(
    case: LibrustzcashConversionFailure,
    height: Height,
) -> Transaction {
    let mut shielded_data = orchard_fixture();
    shielded_data.flags = orchard::Flags::ENABLE_SPENDS | orchard::Flags::ENABLE_OUTPUTS;
    shielded_data.value_balance = Amount::zero();
    shielded_data.proof = Halo2Proof(vec![
        0;
        ::orchard::Proof::expected_proof_size(
            shielded_data.actions.len()
        )
    ]);

    shielded_data
        .actions
        .iter_mut()
        .next()
        .expect("Orchard fixture has at least one action")
        .action
        .rk = case.rk.into();

    Transaction::V5 {
        network_upgrade: case.network_upgrade,
        lock_time: LockTime::unlocked(),
        expiry_height: height,
        inputs: vec![],
        outputs: vec![],
        sapling_shielded_data: None,
        orchard_shielded_data: Some(Box::new(shielded_data)),
    }
}

fn orchard_fixture() -> orchard::ShieldedData {
    v5_transactions(Network::new_default_testnet().block_iter())
        .find_map(|transaction| transaction.orchard_shielded_data().cloned())
        .expect("test vectors include a transaction with Orchard shielded data")
}

#[test]
fn miner_fees_validation_includes_ironwood_balance() {
    let _init_guard = zakura_test::init();

    let network = Parameters::build()
        .with_activation_heights(ConfiguredActivationHeights {
            nu6_3: Some(1),
            ..Default::default()
        })
        .expect("failed to set NU6.3 activation height")
        .clear_funding_streams()
        .to_network()
        .expect("failed to build configured network");
    let height = Height(1);
    let output_value = Amount::try_from(10).expect("valid test amount");
    let coinbase_tx = Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::Height(Height(0)),
        expiry_height: height,
        inputs: vec![transparent::Input::Coinbase {
            height,
            data: vec![],
            sequence: u32::MAX,
        }],
        outputs: vec![transparent::Output {
            value: output_value,
            lock_script: transparent::Script::new(&[0]),
        }],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: Some(ironwood_shielded_data(1)),
    };

    assert_eq!(
        check::miner_fees_are_valid(
            &coinbase_tx,
            height,
            Amount::zero(),
            output_value,
            check::LockboxFlows::default(),
            &network,
        ),
        Err(BlockError::Transaction(TransactionError::Subsidy(
            SubsidyError::InvalidMinerFees,
        )))
    );

    assert_eq!(
        check::miner_fees_are_valid(
            &coinbase_tx,
            height,
            Amount::zero(),
            Amount::try_from(9).expect("valid test amount"),
            check::LockboxFlows::default(),
            &network,
        ),
        Ok(())
    );
}

fn ironwood_shielded_data(value_balance: i64) -> ironwood::ShieldedData {
    let mut shielded_data = orchard_fixture();

    shielded_data.value_balance =
        Amount::<NegativeAllowed>::try_from(value_balance).expect("valid test amount");

    shielded_data
}

#[test]
fn time_is_valid_for_historical_blocks() -> Result<(), Report> {
    let _init_guard = zakura_test::init();

    let block_iter = zakura_test::vectors::BLOCKS.iter();
    let now = Utc::now();

    for block in block_iter {
        let block = block
            .zcash_deserialize_into::<Block>()
            .expect("block is structurally valid");

        // This check is non-deterministic, but the block test vectors are
        // all in the past. So it's unlikely that the test machine will have
        // a clock that's far enough in the past for the test to fail.
        check::time_is_valid_at(
            &block.header,
            now,
            &block
                .coinbase_height()
                .expect("block test vector height should be valid"),
            &block.hash(),
        )
        .expect("the header time from a historical block should be valid, based on the test machine's local clock. Hint: check the test machine's time, date, and timezone.");
    }

    Ok(())
}

#[test]
fn merkle_root_is_valid() -> Result<(), Report> {
    let _init_guard = zakura_test::init();

    // test all original blocks available, all blocks validate
    for network in Network::iter() {
        merkle_root_is_valid_for_network(network)?;
    }

    // create and test fake blocks with v5 transactions, all blocks fail validation
    for network in Network::iter() {
        merkle_root_fake_v5_for_network(network)?;
    }

    Ok(())
}

fn merkle_root_is_valid_for_network(network: Network) -> Result<(), Report> {
    let block_iter = network.block_iter();

    for (_height, block) in block_iter {
        let block = block
            .zcash_deserialize_into::<Block>()
            .expect("block is structurally valid");

        let transaction_hashes = block
            .transactions
            .iter()
            .map(|tx| tx.hash())
            .collect::<Vec<_>>();

        check::merkle_root_validity(&network, &block, &transaction_hashes)
            .expect("merkle root should be valid for this block");
    }

    Ok(())
}

fn merkle_root_fake_v5_for_network(network: Network) -> Result<(), Report> {
    let block_iter = network.block_iter();

    for (height, block) in block_iter {
        let mut block = block
            .zcash_deserialize_into::<Block>()
            .expect("block is structurally valid");

        // skip blocks that are before overwinter as they will not have a valid consensus branch id
        if *height
            < NetworkUpgrade::Overwinter
                .activation_height(&network)
                .expect("a valid overwinter activation height")
                .0
        {
            continue;
        }

        // convert all transactions from the block to V5
        let transactions: Vec<Arc<Transaction>> = block
            .transactions
            .iter()
            .map(AsRef::as_ref)
            .map(|t| transaction_to_fake_v5(t, &network, Height(*height)))
            .map(Into::into)
            .collect();

        block.transactions = transactions;

        let transaction_hashes = block
            .transactions
            .iter()
            .map(|tx| tx.hash())
            .collect::<Vec<_>>();

        // Replace the merkle root so that it matches the modified transactions.
        // This test provides some transaction id and merkle root coverage,
        // but we also need to test against zcashd test vectors.
        Arc::make_mut(&mut block.header).merkle_root = transaction_hashes.iter().cloned().collect();

        check::merkle_root_validity(&network, &block, &transaction_hashes)
            .expect("merkle root should be valid for this block");
    }

    Ok(())
}

/// A block whose transaction list contains the same `transaction::Hash`
/// twice must be rejected with [`BlockError::DuplicateTransaction`].
///
/// This guards against Bitcoin's Merkle tree malleability (CVE-2012-2459),
/// where two identical transaction hashes can produce the same Merkle root
/// as the underlying unique list.
#[test]
fn merkle_root_validity_rejects_duplicate_transaction_hash() -> Result<(), Report> {
    let _init_guard = zakura_test::init();

    let network = Network::Mainnet;

    let mut block =
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_1180900_BYTES[..])
            .expect("block should deserialize");

    // Duplicate the coinbase transaction so the block contains two
    // transactions with the same hash.
    let duplicate = block
        .transactions
        .first()
        .expect("block has coinbase")
        .clone();
    block.transactions.push(duplicate);

    let transaction_hashes: Vec<_> = block.transactions.iter().map(|tx| tx.hash()).collect();

    // Recompute the Merkle root from the duplicated transaction list so
    // that `merkle_root_validity` passes the `BadMerkleRoot` check and
    // reaches the duplicate-hash check.
    Arc::make_mut(&mut block.header).merkle_root = transaction_hashes.iter().cloned().collect();

    let result = check::merkle_root_validity(&network, &block, &transaction_hashes);
    assert_eq!(result, Err(BlockError::DuplicateTransaction));

    Ok(())
}

#[test]
fn legacy_sigops_count_for_large_generated_blocks() {
    let _init_guard = zakura_test::init();

    // We can't test sigops using the transaction verifier, because it looks up UTXOs.

    let block = large_single_transaction_block_many_inputs();
    let mut legacy_sigop_count = 0;
    for tx in block.transactions {
        let tx_sigop_count = tx.sigops();
        assert_eq!(tx_sigop_count, 0);
        legacy_sigop_count += tx_sigop_count;
    }
    // We know this block has no sigops.
    assert_eq!(legacy_sigop_count, 0);

    let block = large_multi_transaction_block();
    let mut sigops = 0;
    for tx in block.transactions {
        let tx_sigop_count = tx.sigops();
        assert_eq!(tx_sigop_count, 1);
        sigops += tx_sigop_count;
    }
    // Test that large blocks can actually fail the sigops check.
    assert!(sigops > MAX_BLOCK_SIGOPS);
}

#[test]
fn legacy_sigops_count_for_historic_blocks() {
    let _init_guard = zakura_test::init();

    // We can't test sigops using the transaction verifier, because it looks up UTXOs.

    for block in zakura_test::vectors::BLOCKS.iter() {
        let mut sigops = 0;

        let block: Block = block
            .zcash_deserialize_into()
            .expect("block test vector is valid");
        for tx in block.transactions {
            sigops += tx.sigops();
        }

        // Test that historic blocks pass the sigops check.
        assert!(sigops <= MAX_BLOCK_SIGOPS);
    }
}

#[test]
fn transaction_expiration_height_validation() -> Result<(), Report> {
    let _init_guard = zakura_test::init();

    for network in Network::iter() {
        transaction_expiration_height_for_network(&network)?;
    }

    Ok(())
}

fn transaction_expiration_height_for_network(network: &Network) -> Result<(), Report> {
    let block_iter = network.block_iter();

    for (&height, block) in block_iter {
        let block = Block::zcash_deserialize(&block[..]).expect("block should deserialize");

        for (n, transaction) in block.transactions.iter().enumerate() {
            if n == 0 {
                // coinbase
                let result = transaction::check::coinbase_expiry_height(
                    &Height(height),
                    transaction,
                    network,
                );
                assert!(result.is_ok());
            } else {
                // non coinbase
                let result =
                    transaction::check::non_coinbase_expiry_height(&Height(height), transaction);
                assert!(result.is_ok());
            }
        }
    }

    Ok(())
}

#[test]
fn block_error_misbehavior_scores() {
    use crate::error::BlockError;

    assert_eq!(BlockError::NoTransactions.misbehavior_score(), 100);
    assert_eq!(
        BlockError::BadMerkleRoot {
            actual: zakura_chain::block::merkle::Root([0; 32]),
            expected: zakura_chain::block::merkle::Root([1; 32]),
        }
        .misbehavior_score(),
        100
    );
    assert_eq!(
        BlockError::WrongTransactionConsensusBranchId.misbehavior_score(),
        100
    );
    assert_eq!(
        BlockError::MissingHeight(zakura_chain::block::Hash([0; 32])).misbehavior_score(),
        100
    );
}

/// Duplicate block errors must stay classified as duplicate requests after the
/// state wraps them, so they don't restart the syncer or turn `submitblock`
/// duplicates into rejections.
#[test]
fn state_commit_duplicate_errors_are_duplicate_requests() {
    let duplicate = zakura_state::CommitBlockError::Duplicate {
        hash_or_height: None,
        location: zakura_state::KnownBlock::BestChain,
    };

    // Box the error the same way the state's `CommitSemanticallyVerifiedBlock`
    // handler does. This mirrors the wrapping manually, so it won't fail
    // automatically if the state changes its error type — keep it in sync by hand.
    let source: BoxError = Box::new(zakura_state::CommitSemanticallyVerifiedError::from(
        duplicate,
    ));

    let err = map_commit_error(source, zakura_chain::block::Hash([0; 32]));

    assert!(
        matches!(err, VerifyBlockError::Commit(_)),
        "state commit errors must be unwrapped into VerifyBlockError::Commit, got: {err:?}"
    );
    assert!(err.is_duplicate_request());
    assert_eq!(
        err.duplicate_location(),
        Some(&zakura_state::KnownBlock::BestChain)
    );
    assert_eq!(err.misbehavior_score(), 0);
}

/// Peer-attributable contextual errors must keep their misbehavior score after
/// the state wraps them for the consensus verifier.
#[test]
fn state_commit_context_errors_keep_misbehavior_scores() {
    let invalid_commitment = zakura_state::CommitBlockError::ValidateContextError(Box::new(
        zakura_state::ValidateContextError::InvalidBlockCommitment(
            zakura_chain::block::CommitmentError::InvalidChainHistoryActivationReserved {
                actual: [1; 32],
            },
        ),
    ));
    let source: BoxError = Box::new(zakura_state::CommitSemanticallyVerifiedError::from(
        invalid_commitment,
    ));

    let err = map_commit_error(source, zakura_chain::block::Hash([0; 32]));

    assert!(
        matches!(err, VerifyBlockError::Commit(_)),
        "state commit errors must be unwrapped into VerifyBlockError::Commit, got: {err:?}"
    );
    assert_eq!(err.misbehavior_score(), 100);

    let router_error = crate::router::RouterError::from(err);
    assert_eq!(router_error.misbehavior_score(), 100);
}
/// A balance that pays a nonzero ZIP 234 bonus.
const ZIP234_TEST_DEFICIT: i64 = 400_000_000;

/// Restates the default-interval NU7 ceiling payout independently of `block_subsidy`.
fn zip234_bonus(balance: i64) -> i64 {
    let bonus = (i128::from(balance) * 1_375 + 9_999_999_999) / 10_000_000_000;

    i64::try_from(bonus).expect("the bonus fits in i64")
}

/// The default-interval NU7 ceiling payout for [`ZIP234_TEST_DEFICIT`].
fn zip234_test_bonus() -> i64 {
    zip234_bonus(ZIP234_TEST_DEFICIT)
}

/// Returns the chain value pools after `parent` on `network`, `balance` zatoshi behind the
/// halving schedule.
///
/// The balance is stored in its own value pool leg, and the transparent pool is set so that
/// the test can isolate subsidy validation from the historical-baseline policy.
fn zip234_parent_pools(
    network: &Network,
    parent: Height,
    balance: i64,
) -> zakura_chain::value_balance::ValueBalance<zakura_chain::amount::NonNegative> {
    let scheduled_supply: i64 = (1..=parent.0)
        .map(|height| {
            i64::from(
                zakura_chain::parameters::subsidy::halving_block_subsidy(Height(height), network)
                    .expect("valid halving subsidy"),
            )
        })
        .sum();

    let mut pools = zakura_chain::value_balance::ValueBalance::from_transparent_amount(
        Amount::try_from(scheduled_supply - balance).expect("the issued supply is valid"),
    );
    pools.set_nsm_value_balance_amount(Amount::try_from(balance).expect("valid balance"));

    pools
}

/// Semantic verification checks the coinbase against the ZIP 234 subsidy, which depends on
/// the parent's chain value pools.
#[tokio::test]
async fn zip234_block_verification_checks_the_reissuance_bonus() {
    check_zip234_block_verification(zip234_test_network(Height(3)), 1_375).await;
}

#[tokio::test]
async fn zip234_custom_interval_block_verification() {
    let network = zip234_test_network_builder()
        .with_halving_interval(144)
        .unwrap()
        .with_test_nsm_reissuance_height(Height(3))
        .to_network()
        .unwrap();
    check_zip234_block_verification(network, 8_022_777).await;
}

async fn check_zip234_block_verification(network: Network, numerator: i128) {
    use zakura_chain::{block_info::BlockInfo, parameters::subsidy::halving_block_subsidy};

    let _init_guard = zakura_test::init();

    let start = Height(3);
    let bonus = |balance: i64| {
        i64::try_from((i128::from(balance) * numerator + 9_999_999_999) / 10_000_000_000).unwrap()
    };
    let parent = start.previous().expect("the start is above genesis");
    let halving_subsidy = halving_block_subsidy(start, &network).expect("valid halving subsidy");
    let with_bonus = (halving_subsidy
        + Amount::try_from(bonus(ZIP234_TEST_DEFICIT)).expect("valid bonus"))
    .expect("valid subsidy");

    let verify =
        |parent_balance: i64, coinbase_value: Amount<zakura_chain::amount::NonNegative>| {
            let network = network.clone();
            let parent_pools = zip234_parent_pools(&network, parent, parent_balance);
            let block = zip234_test_block(&network, start, coinbase_value);
            let expected_parent = block.header.previous_block_hash;

            let state = service_fn(move |request: zs::Request| async move {
                let response = match request {
                    zs::Request::KnownBlock(_) => zs::Response::KnownBlock(None),
                    zs::Request::AwaitBlockInfo(requested_parent) => {
                        assert_eq!(requested_parent, expected_parent);
                        zs::Response::BlockInfo(Some(BlockInfo::new(parent_pools, 0)))
                    }
                    zs::Request::CommitSemanticallyVerifiedBlock(block) => {
                        zs::Response::Committed(block.hash)
                    }
                    zs::Request::CheckAuthDataCommitment(_) => {
                        zs::Response::AuthDataCommitment(zs::AuthDataCommitment::Bound)
                    }
                    _ => panic!("ZIP 234 test received an unexpected state request: {request:?}"),
                };
                Ok::<_, BoxError>(response)
            });
            // The real transaction verifier rejects every NU7 transaction until NU7 has a
            // production consensus branch ID, so this test accepts them unchecked.
            let transaction = service_fn(|request| async move {
                Ok::<_, BoxError>(accept_block_transaction(request))
            });
            let verifier = SemanticBlockVerifier::new(
                &network,
                crate::transaction::boxed_state(state),
                crate::transaction::boxed_transaction_verifier(transaction),
            );

            verifier.oneshot(Request::Commit(Arc::new(block).into()))
        };

    // Exercise zero, single-zatoshi rounding, a rounding boundary, and a larger deficit.
    // The largest deficit that still rounds up to a one-zatoshi bonus.
    let boundary = i64::try_from(10_000_000_000 / numerator).expect("the boundary fits in i64");
    for deficit in [0i64, 1, 2, boundary, boundary + 1, ZIP234_TEST_DEFICIT] {
        let bonus = bonus(deficit);
        let allowed = (halving_subsidy + Amount::try_from(bonus).unwrap()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), verify(deficit, allowed))
            .await
            .expect("verification completes")
            .expect("exact claim passes");
        let excess = (allowed + Amount::try_from(1).unwrap()).unwrap();
        let result =
            tokio::time::timeout(std::time::Duration::from_secs(10), verify(deficit, excess))
                .await
                .expect("verification completes");
        assert!(
            matches!(
                result,
                Err(VerifyBlockError::Block {
                    source: BlockError::Transaction(TransactionError::Subsidy(
                        SubsidyError::InvalidMinerFees
                    ))
                })
            ),
            "deficit {deficit}: {result:?}"
        );
    }

    if numerator != 1_375 {
        let old_claim = (halving_subsidy + Amount::try_from(zip234_test_bonus()).unwrap()).unwrap();
        assert!(matches!(
            verify(ZIP234_TEST_DEFICIT, old_claim).await,
            Err(VerifyBlockError::Block {
                source: BlockError::Transaction(TransactionError::Subsidy(
                    SubsidyError::InvalidMinerFees
                )),
            }),
        ));
    }

    // The coinbase claims the halving subsidy plus the reissuance bonus.
    let block = zip234_test_block(&network, start, with_bonus);
    assert_eq!(
        verify(ZIP234_TEST_DEFICIT, with_bonus)
            .await
            .expect("the coinbase claims the ZIP 234 subsidy"),
        block.hash(),
    );

    // A one-zatoshi overclaim must fail the semantic subsidy check.
    assert!(matches!(
        verify(
            ZIP234_TEST_DEFICIT,
            (with_bonus + Amount::try_from(1).unwrap()).unwrap()
        )
        .await,
        Err(VerifyBlockError::Block {
            source: BlockError::Transaction(TransactionError::Subsidy(
                SubsidyError::InvalidMinerFees
            )),
        }),
    ));

    // A coinbase without the bonus does not balance.
    assert!(matches!(
        verify(ZIP234_TEST_DEFICIT, halving_subsidy).await,
        Err(VerifyBlockError::Block {
            source: BlockError::Transaction(TransactionError::Subsidy(
                SubsidyError::InvalidMinerFees
            )),
        }),
    ));

    // A parent that issued more than the schedule has a negative balance, which
    // semantic verification reports instead of computing a subsidy from it.
    assert!(matches!(
        verify(-1, halving_subsidy).await,
        Err(VerifyBlockError::Subsidy(
            SubsidyError::NegativeNsmValueBalance
        )),
    ));
}

/// The derived crossing gates parent lookups and coinbase claims in semantic verification.
#[tokio::test]
async fn derived_nsm_crossing_gates_block_verification() {
    use zakura_chain::{
        block_info::BlockInfo,
        parameters::subsidy::{
            halving_block_subsidy, nsm_reissuance_height, scheduled_issuance_zatoshis,
        },
        value_balance::ValueBalance,
    };

    let _init_guard = zakura_test::init();
    let network = zip234_test_network_builder()
        .to_network()
        .expect("the fixture has valid network parameters");
    let start = nsm_reissuance_height(&network)
        .expect("the full-length halving schedule has a reissuance crossing");
    assert!(start > Height(1), "NU7 must precede the derived crossing");

    for height in [start.previous().unwrap(), start, start.next().unwrap()] {
        let active = height >= start;
        let parent = height.previous().unwrap();
        let supply = i64::try_from(scheduled_issuance_zatoshis(parent, &network).unwrap())
            .expect("the scheduled supply fits in i64");
        let mut parent_pools = ValueBalance::from_transparent_amount(
            Amount::try_from(supply - ZIP234_TEST_DEFICIT).unwrap(),
        );
        parent_pools.set_nsm_value_balance_amount(Amount::try_from(ZIP234_TEST_DEFICIT).unwrap());
        let scheduled = halving_block_subsidy(height, &network).unwrap();
        let bonus = zip234_test_bonus();

        // The exact claim changes at the crossing. Also reject an early bonus,
        // a missing bonus once active, and a one-zatoshi overclaim on either side.
        for claimed_bonus in [0, bonus, if active { bonus + 1 } else { 1 }] {
            let valid = claimed_bonus == if active { bonus } else { 0 };
            let claim = (scheduled + Amount::try_from(claimed_bonus).unwrap()).unwrap();
            let block = zip234_test_block(&network, height, claim);
            let hash = block.hash();
            let expected_parent = block.header.previous_block_hash;
            let state = service_fn(move |request: zs::Request| async move {
                Ok::<_, BoxError>(match request {
                    zs::Request::KnownBlock(requested_hash) => {
                        assert_eq!(requested_hash, hash);
                        zs::Response::KnownBlock(None)
                    }
                    zs::Request::AwaitBlockInfo(requested_parent) => {
                        assert!(
                            active,
                            "the pre-crossing block must not request an NSM balance"
                        );
                        assert_eq!(requested_parent, expected_parent);
                        zs::Response::BlockInfo(Some(BlockInfo::new(parent_pools, 0)))
                    }
                    zs::Request::CommitSemanticallyVerifiedBlock(block) => {
                        assert!(valid, "an invalid coinbase must not reach state commit");
                        assert_eq!(block.hash, hash);
                        zs::Response::Committed(block.hash)
                    }
                    zs::Request::CheckAuthDataCommitment(_) => {
                        assert!(!valid, "a valid block needs no binding check");
                        zs::Response::AuthDataCommitment(zs::AuthDataCommitment::Bound)
                    }
                    _ => panic!("unexpected state request: {request:?}"),
                })
            });
            // Use the existing transaction stub so the test isolates the real semantic
            // block and subsidy checks from transaction verification.
            let transaction = service_fn(|request| async move {
                Ok::<_, BoxError>(accept_block_transaction(request))
            });
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                SemanticBlockVerifier::new(
                    &network,
                    crate::transaction::boxed_state(state),
                    crate::transaction::boxed_transaction_verifier(transaction),
                )
                .oneshot(Request::Commit(Arc::new(block).into())),
            )
            .await
            .expect("semantic verification completes");

            if valid {
                assert_eq!(result.unwrap(), hash);
            } else {
                assert!(
                    matches!(
                        result,
                        Err(VerifyBlockError::Block {
                            source: BlockError::Transaction(TransactionError::Subsidy(
                                SubsidyError::InvalidMinerFees
                            ))
                        })
                    ),
                    "height {height:?}, claimed bonus {claimed_bonus}: {result:?}"
                );
            }
        }
    }
}

/// A proposal uses its committed parent's balance and rejects an excessive bonus.
#[tokio::test]
async fn zip234_proposal_with_committed_parent_checks_the_bonus_without_waiting() {
    use zakura_chain::{block_info::BlockInfo, parameters::subsidy::halving_block_subsidy};

    let _init_guard = zakura_test::init();
    let start = Height(3);
    let network = zip234_test_network(start);
    let parent_pools =
        zip234_parent_pools(&network, start.previous().unwrap(), ZIP234_TEST_DEFICIT);
    let subsidy = (halving_block_subsidy(start, &network).unwrap()
        + Amount::try_from(zip234_test_bonus()).unwrap())
    .unwrap();
    for excess in [0, 1] {
        let claim = (subsidy + Amount::try_from(excess).unwrap()).unwrap();
        let block = zip234_test_block(&network, start, claim);
        let hash = block.hash();
        let expected_parent = block.header.previous_block_hash;
        let state = service_fn(move |request: zs::Request| async move {
            Ok::<_, BoxError>(match request {
                zs::Request::KnownBlock(_) => zs::Response::KnownBlock(None),
                zs::Request::BlockInfo(parent) => {
                    assert_eq!(parent, expected_parent);
                    zs::Response::BlockInfo(Some(BlockInfo::new(parent_pools, 0)))
                }
                zs::Request::CheckBlockProposalValidity(_) => zs::Response::ValidBlockProposal,
                _ => panic!("a proposal must neither wait nor commit: {request:?}"),
            })
        });
        let transaction =
            service_fn(
                |request| async move { Ok::<_, BoxError>(accept_block_transaction(request)) },
            );
        let verifier = SemanticBlockVerifier::new(
            &network,
            crate::transaction::boxed_state(state),
            crate::transaction::boxed_transaction_verifier(transaction),
        );
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            verifier.oneshot(Request::CheckProposal(Arc::new(block).into())),
        )
        .await
        .expect("proposal verification completes");
        if excess == 0 {
            assert_eq!(result.unwrap(), hash);
        } else {
            assert!(
                matches!(
                    result,
                    Err(VerifyBlockError::Block {
                        source: BlockError::Transaction(TransactionError::Subsidy(
                            SubsidyError::InvalidMinerFees
                        ))
                    })
                ),
                "{result:?}"
            );
        }
    }
}

/// A proposal must reject an uncommitted parent without waiting for its commit.
#[tokio::test]
async fn zip234_proposal_with_uncommitted_parent_is_rejected_without_waiting() {
    use zakura_chain::parameters::subsidy::halving_block_subsidy;

    let _init_guard = zakura_test::init();

    let start = Height(3);
    let network = zip234_test_network(start);
    let halving_subsidy = halving_block_subsidy(start, &network).expect("valid halving subsidy");
    let block = zip234_test_block(&network, start, halving_subsidy);
    let expected_parent = block.header.previous_block_hash;

    let state = service_fn(move |request: zs::Request| async move {
        let response = match request {
            zs::Request::KnownBlock(_) => zs::Response::KnownBlock(None),
            zs::Request::BlockInfo(requested_parent) => {
                assert_eq!(requested_parent, expected_parent);
                zs::Response::BlockInfo(None)
            }
            _ => panic!("a proposal must not wait for its parent: {request:?}"),
        };
        Ok::<_, BoxError>(response)
    });
    let transaction =
        service_fn(|request| async move { Ok::<_, BoxError>(accept_block_transaction(request)) });
    let verifier = SemanticBlockVerifier::new(
        &network,
        crate::transaction::boxed_state(state),
        crate::transaction::boxed_transaction_verifier(transaction),
    );

    let result = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        verifier.oneshot(Request::CheckProposal(Arc::new(block).into())),
    )
    .await
    .expect("proposal verification does not wait for the parent");

    assert!(
        matches!(result, Err(VerifyBlockError::ValidateProposal(_))),
        "{result:?}"
    );
}

/// A network with NU7 at height 1 and ZIP 234 reissuance from `start`.
fn zip234_test_network(start: Height) -> Network {
    zip234_test_network_builder()
        .with_test_nsm_reissuance_height(start)
        .to_network()
        .expect("failed to build configured network")
}

/// NU7 fixture parameters with the full halving schedule and no reissuance override.
fn zip234_test_network_builder() -> zakura_chain::parameters::testnet::ParametersBuilder {
    let genesis_block =
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
            .expect("genesis block should deserialize");
    let target_difficulty_limit = genesis_block
        .header
        .difficulty_threshold
        .to_expanded()
        .expect("genesis difficulty threshold should be valid");

    Parameters::build()
        .with_genesis_hash(genesis_block.hash())
        .expect("failed to set genesis hash")
        .with_checkpoints(ConfiguredCheckpoints::HeightsAndHashes(vec![(
            Height(0),
            genesis_block.hash(),
        )]))
        .expect("failed to set genesis checkpoint")
        .with_activation_heights(ConfiguredActivationHeights {
            nu7: Some(1),
            ..Default::default()
        })
        .expect("failed to set test activation heights")
        .clear_funding_streams()
        .with_slow_start_interval(Height::MIN)
        .with_disable_pow(true)
        .disable_temporary_orchard_disabling_soft_fork()
        .with_target_difficulty_limit(target_difficulty_limit)
        .expect("failed to set target difficulty limit")
}

/// A block at `height` whose coinbase pays `coinbase_value`.
fn zip234_test_block(
    network: &Network,
    height: Height,
    coinbase_value: Amount<zakura_chain::amount::NonNegative>,
) -> Block {
    let mut block =
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
            .expect("the genesis block deserializes");
    let mut coinbase = v5_coinbase_transaction(NetworkUpgrade::Nu7, height, network);
    if let Transaction::V5 { outputs, .. } = &mut coinbase {
        outputs[0].value = coinbase_value;
    }
    block.transactions = vec![Arc::new(coinbase)];
    Arc::make_mut(&mut block.header).merkle_root = block.transactions.iter().collect();

    block
}

/// A server template's verification does not report completion while its own checks still run.
///
/// The response to a server-template preparation is what the mining RPC uses to decide that this
/// block's verification is over, and it bounds speculative work on that. Returning the first
/// transaction error would abandon the checks still in flight without stopping the batch work
/// they dispatched, so the RPC would release its one speculative worker while compute continues
/// and let the next preparation overlap it.
#[tokio::test]
async fn a_server_template_error_waits_for_the_checks_it_dispatched() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let _init_guard = zakura_test::init();
    let network = librustzcash_conversion_test_network(NetworkUpgrade::Nu5);
    // Two transactions: the coinbase, and one that this test holds.
    let candidate = Arc::new(nu5_prepared_test_block(
        &network,
        Some(LockTime::unlocked()),
    ));

    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let held_finished = Arc::new(AtomicBool::new(false));
    let state = service_fn(|request: zs::Request| async move {
        let response = match request {
            zs::Request::KnownBlock(_) => zs::Response::KnownBlock(None),
            zs::Request::CheckBlockProposalValidity(_) => zs::Response::ValidBlockProposal,
            zs::Request::CheckParentInputs { .. } => {
                zs::Response::ParentInputs(zs::ParentInputs::Inconclusive)
            }
            _ => panic!("the drain test received an unexpected state request: {request:?}"),
        };
        Ok::<_, BoxError>(response)
    });
    let transaction = {
        let released = Arc::new(tokio::sync::Mutex::new(Some(released)));
        let held_finished = held_finished.clone();
        service_fn(move |request: tx::Request| {
            let tx::Request::Block { transaction, .. } = &request else {
                panic!("the drain test received a mempool transaction request");
            };
            let is_coinbase = transaction.is_coinbase();
            let released = released.clone();
            let held_finished = held_finished.clone();
            async move {
                if is_coinbase {
                    // The failing check returns straight away.
                    return Err::<tx::Response, BoxError>("invalid coinbase".into());
                }
                // The check still in flight, standing in for dispatched batch work.
                if let Some(receiver) = released.lock().await.take() {
                    let _ = receiver.await;
                }
                held_finished.store(true, Ordering::SeqCst);
                Ok(accept_block_transaction(request))
            }
        })
    };
    let mut verifier = SemanticBlockVerifier::new(
        &network,
        crate::transaction::boxed_state(state),
        crate::transaction::boxed_transaction_verifier(transaction),
    );

    let preparation = tokio::spawn(verifier.ready().await.expect("the verifier is ready").call(
        Request::Prepare {
            block: candidate.into(),
            source: PreparedCandidateSource::ServerTemplate,
        },
    ));

    // The failing check has returned, but the other one has not.
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert!(
        !preparation.is_finished(),
        "the preparation must not report completion while a check it dispatched still runs",
    );

    release.send(()).expect("the held check is still running");
    let result = preparation
        .await
        .expect("the preparation task does not panic");

    assert!(
        held_finished.load(Ordering::SeqCst),
        "every dispatched check finished before the error was reported",
    );
    assert!(matches!(result, Err(VerifyBlockError::Transaction(_))));
}

/// A retry must observe the queued commit's outcome before reporting a duplicate.
#[tokio::test(start_paused = true)]
async fn pending_commit_retry_waits_for_state_outcome() {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    for committed in [true, false] {
        let mut block: Block = zakura_test::vectors::BLOCK_MAINNET_1_BYTES
            .zcash_deserialize_into()
            .unwrap();
        // If the previous commit fails, revalidation must reach this malformed body.
        block.transactions.clear();
        let hash = block.hash();
        let locations = Arc::new(Mutex::new(VecDeque::from([
            Some(zs::KnownBlock::WriteChannel),
            Some(zs::KnownBlock::WriteChannel),
            committed.then_some(zs::KnownBlock::BestChain),
        ])));
        let state = service_fn({
            let locations = locations.clone();
            move |request| {
                assert_eq!(request, zs::Request::KnownBlock(hash));
                let location = locations
                    .lock()
                    .unwrap()
                    .pop_front()
                    .expect("three state queries");
                async move { Ok::<_, BoxError>(zs::Response::KnownBlock(location)) }
            }
        });
        let transaction = service_fn(|_| -> std::future::Ready<Result<tx::Response, BoxError>> {
            panic!("duplicate and missing-height blocks cannot reach transaction verification")
        });
        let verifier = SemanticBlockVerifier::new(
            &Network::Mainnet,
            crate::transaction::boxed_state(state),
            crate::transaction::boxed_transaction_verifier(transaction),
        );
        let start = tokio::time::Instant::now();
        let error = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            verifier.oneshot(Request::Commit(Arc::new(block).into())),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(start.elapsed() >= std::time::Duration::from_secs(2));
        assert!(locations.lock().unwrap().is_empty());
        if committed {
            assert_eq!(error.duplicate_location(), Some(&zs::KnownBlock::BestChain));
        } else {
            assert!(
                matches!(error, VerifyBlockError::Block { source: BlockError::MissingHeight(h) } if h == hash)
            );
        }
    }
}

/// A pending commit that never resolves must not hold a caller without its own timeout.
#[tokio::test(start_paused = true)]
async fn pending_commit_wait_reports_the_duplicate_after_its_limit() {
    let block: Block = zakura_test::vectors::BLOCK_MAINNET_1_BYTES
        .zcash_deserialize_into()
        .unwrap();
    let hash = block.hash();
    let state = service_fn(move |request| {
        assert_eq!(request, zs::Request::KnownBlock(hash));
        async move { Ok::<_, BoxError>(zs::Response::KnownBlock(Some(zs::KnownBlock::WriteChannel))) }
    });
    let transaction = service_fn(|_| -> std::future::Ready<Result<tx::Response, BoxError>> {
        panic!("a pending duplicate cannot reach transaction verification")
    });
    let start = tokio::time::Instant::now();
    let error = tokio::time::timeout(
        super::PENDING_COMMIT_WAIT_LIMIT * 2,
        SemanticBlockVerifier::new(
            &Network::Mainnet,
            crate::transaction::boxed_state(state),
            crate::transaction::boxed_transaction_verifier(transaction),
        )
        .oneshot(Request::Commit(Arc::new(block).into())),
    )
    .await
    .expect("the pending commit wait has a limit")
    .unwrap_err();
    assert!(start.elapsed() >= super::PENDING_COMMIT_WAIT_LIMIT);
    assert!(start.elapsed() < super::PENDING_COMMIT_WAIT_LIMIT * 2);
    assert_eq!(
        error.duplicate_location(),
        Some(&zs::KnownBlock::WriteChannel)
    );
}

/// Tests for the ZIP 218 per-block shielded action limits.
///
/// The limits only apply once NU7 is active.
mod zip218_shielded_action_limits {
    use std::sync::Arc;

    use proptest::{
        arbitrary::any,
        strategy::{Strategy, ValueTree},
        test_runner::TestRunner,
    };
    use zakura_chain::{
        block::{Block, Height},
        parameters::{
            testnet::{ConfiguredActivationHeights, Parameters},
            Network, NetworkUpgrade, GLOBAL_SHIELDED_BUDGET, ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT,
            SAPLING_BLOCK_IO_LIMIT, SPROUT_BLOCK_JOINSPLIT_LIMIT,
        },
        primitives::Groth16Proof,
        serialization::{ZcashDeserialize, ZcashDeserializeInto},
        transaction::{
            arbitrary::{
                fake_v5_with_orchard_actions, fake_v5_with_sapling_outputs,
                fake_v6_with_orchard_and_ironwood_actions,
            },
            JoinSplitData, LockTime, Transaction,
        },
    };

    use crate::block::check;
    use crate::error::TransactionError;

    /// Every historical block satisfies the limits, because NU7 is not active on
    /// Mainnet. A block with no shielded data also satisfies them once NU7 is
    /// active.
    #[test]
    fn historical_blocks_satisfy_the_limits() {
        let _init_guard = zakura_test::init();

        for block in zakura_test::vectors::BLOCKS.iter() {
            let block = block
                .zcash_deserialize_into::<Block>()
                .expect("block is structurally valid");

            check::shielded_action_limits_are_valid(
                &block.transactions,
                block
                    .coinbase_height()
                    .expect("block has a coinbase height"),
                &Network::Mainnet,
            )
            .expect("a historical Mainnet block satisfies the shielded action limits");
        }

        let genesis =
            Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
                .expect("mainnet genesis deserializes");

        check::shielded_action_limits_are_valid(
            &genesis.transactions,
            Height(1),
            &nu7_active_testnet(),
        )
        .expect("a block with no shielded data satisfies the post-NU7 limits");
    }

    #[test]
    fn limits_activate_at_the_nu7_height() {
        let network = nu7_activation_testnet(2);
        let over_limit_tx =
            fake_v5_with_orchard_actions(limit_plus_one(ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT));

        check::shielded_action_limits_are_valid(
            [over_limit_tx.clone()].iter(),
            Height(1),
            &network,
        )
        .expect("the limits are inactive below the NU7 activation height");

        let err =
            check::shielded_action_limits_are_valid([over_limit_tx].iter(), Height(2), &network)
                .expect_err("the limits are enforced at the NU7 activation height");

        assert_eq!(
            err,
            TransactionError::OrchardActionsExceedBlockLimit {
                actions: ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT + 1,
                limit: ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT,
            }
        );
    }

    #[test]
    fn counts_at_the_per_pool_limits_are_accepted() {
        let cases: [(&str, Arc<Transaction>); 3] = [
            (
                "Orchard actions",
                fake_v5_with_orchard_actions(limit_as_usize(ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT)),
            ),
            (
                "Sapling spends and outputs",
                fake_v5_with_sapling_outputs(limit_as_usize(SAPLING_BLOCK_IO_LIMIT)),
            ),
            (
                "Sprout JoinSplits",
                fake_v4_with_sprout_joinsplits(limit_as_usize(SPROUT_BLOCK_JOINSPLIT_LIMIT)),
            ),
        ];

        for (pool, tx) in cases {
            check::shielded_action_limits_are_valid([tx].iter(), Height(1), &nu7_active_testnet())
                .unwrap_or_else(|error| {
                    panic!("{pool} exactly at the per-block limit must pass, got {error}")
                });
        }
    }

    #[test]
    fn a_cost_at_the_global_budget_is_accepted() {
        // One Sapling output costs 1, so the rest of the budget can hold one
        // fewer Orchard action.
        let orchard_actions = limit_as_usize(
            GLOBAL_SHIELDED_BUDGET
                .checked_sub(1)
                .expect("the global shielded budget covers at least one Sapling output"),
        );

        check::shielded_action_limits_are_valid(
            [
                fake_v5_with_orchard_actions(orchard_actions),
                fake_v5_with_sapling_outputs(1),
            ]
            .iter(),
            Height(1),
            &nu7_active_testnet(),
        )
        .expect("a combined shielded cost exactly at the global budget must pass");
    }

    #[test]
    fn sapling_ios_above_the_limit_are_rejected() {
        let err = check::shielded_action_limits_are_valid(
            [fake_v5_with_sapling_outputs(limit_plus_one(
                SAPLING_BLOCK_IO_LIMIT,
            ))]
            .iter(),
            Height(1),
            &nu7_active_testnet(),
        )
        .expect_err("Sapling spends and outputs above the per-block limit must fail");

        assert_eq!(
            err,
            TransactionError::SaplingIOsExceedBlockLimit {
                ios: SAPLING_BLOCK_IO_LIMIT + 1,
                limit: SAPLING_BLOCK_IO_LIMIT,
            }
        );
    }

    /// The Sprout limit is zero, so a block containing any JoinSplit is
    /// rejected once NU7 is active.
    #[test]
    fn sprout_joinsplits_above_the_limit_are_rejected() {
        let err = check::shielded_action_limits_are_valid(
            [fake_v4_with_sprout_joinsplits(limit_plus_one(
                SPROUT_BLOCK_JOINSPLIT_LIMIT,
            ))]
            .iter(),
            Height(1),
            &nu7_active_testnet(),
        )
        .expect_err("Sprout JoinSplits above the per-block limit must fail");

        assert_eq!(
            err,
            TransactionError::SproutJoinSplitsExceedBlockLimit {
                joinsplits: SPROUT_BLOCK_JOINSPLIT_LIMIT + 1,
                limit: SPROUT_BLOCK_JOINSPLIT_LIMIT,
            }
        );
    }

    /// A block can satisfy every per-pool limit and still exceed the global
    /// budget.
    #[test]
    fn a_cost_above_the_global_budget_is_rejected() {
        let err = check::shielded_action_limits_are_valid(
            [
                fake_v5_with_orchard_actions(limit_as_usize(ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT)),
                fake_v5_with_sapling_outputs(1),
            ]
            .iter(),
            Height(1),
            &nu7_active_testnet(),
        )
        .expect_err("a combined shielded cost above the global budget must fail");

        assert_eq!(
            err,
            TransactionError::ShieldedCostExceedsBlockBudget {
                cost: GLOBAL_SHIELDED_BUDGET + 1,
                limit: GLOBAL_SHIELDED_BUDGET,
            }
        );
    }

    /// Ironwood has its own per-pool limit, which Orchard actions do not
    /// consume.
    #[test]
    fn ironwood_actions_above_the_ironwood_limit_are_rejected() {
        let over_limit = limit_plus_one(ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT);

        let cases: [(&str, Vec<Arc<Transaction>>); 2] = [
            ("Ironwood actions alone", vec![ironwood_tx(0, over_limit)]),
            (
                "Ironwood actions across transactions",
                vec![ironwood_tx(0, over_limit - 1), ironwood_tx(0, 1)],
            ),
        ];

        for (case, transactions) in cases {
            let err = check::shielded_action_limits_are_valid(
                transactions.iter(),
                Height(1),
                &nu7_active_testnet(),
            )
            .expect_err("Ironwood actions above the Ironwood limit must fail");

            assert_eq!(
                err,
                TransactionError::IronwoodActionsExceedBlockLimit {
                    actions: ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT + 1,
                    limit: ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT,
                },
                "{case}"
            );
        }
    }

    /// Each Orchard-protocol pool can reach its own per-pool limit, but the two
    /// pools share one global budget, so together they cannot exceed it.
    #[test]
    fn orchard_and_ironwood_actions_share_the_global_budget() {
        let over_budget = limit_plus_one(GLOBAL_SHIELDED_BUDGET);
        let orchard_half = over_budget / 2;
        let ironwood_half = over_budget - orchard_half;

        let cases: [(&str, Vec<Arc<Transaction>>); 2] = [
            (
                "Orchard and Ironwood actions in one transaction",
                vec![ironwood_tx(orchard_half, ironwood_half)],
            ),
            (
                "Orchard and Ironwood actions in separate transactions",
                vec![
                    fake_v5_with_orchard_actions(orchard_half),
                    ironwood_tx(0, ironwood_half),
                ],
            ),
        ];

        for (case, transactions) in cases {
            let err = check::shielded_action_limits_are_valid(
                transactions.iter(),
                Height(1),
                &nu7_active_testnet(),
            )
            .expect_err("Orchard plus Ironwood actions above the global budget must fail");

            assert_eq!(
                err,
                TransactionError::ShieldedCostExceedsBlockBudget {
                    cost: GLOBAL_SHIELDED_BUDGET + 1,
                    limit: GLOBAL_SHIELDED_BUDGET,
                },
                "{case}"
            );
        }
    }

    #[test]
    fn ironwood_actions_at_the_ironwood_limit_are_accepted() {
        let limit = limit_as_usize(ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT);
        let orchard_half = limit / 2;

        for tx in [
            ironwood_tx(0, limit),
            ironwood_tx(orchard_half, limit - orchard_half),
        ] {
            check::shielded_action_limits_are_valid([tx].iter(), Height(1), &nu7_active_testnet())
                .expect("Orchard and Ironwood actions exactly at the global budget must pass");
        }
    }

    /// Ironwood actions add to the global budget like Orchard actions.
    #[test]
    fn ironwood_actions_count_in_the_global_budget() {
        let err = check::shielded_action_limits_are_valid(
            [
                ironwood_tx(0, limit_as_usize(ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT)),
                fake_v5_with_sapling_outputs(1),
            ]
            .iter(),
            Height(1),
            &nu7_active_testnet(),
        )
        .expect_err("Ironwood actions plus a Sapling output above the global budget must fail");

        assert_eq!(
            err,
            TransactionError::ShieldedCostExceedsBlockBudget {
                cost: GLOBAL_SHIELDED_BUDGET + 1,
                limit: GLOBAL_SHIELDED_BUDGET,
            }
        );
    }

    /// Signed post-quantum shielded transactions and what each costs.
    const PQ_SHIELDED: [(&[u8], u32); 6] = [
        // A payment with two inputs and two outputs.
        (
            include_bytes!("../../../zakura-chain/src/transaction/v7/tests/payment-2x2.bin"),
            2,
        ),
        // A payment with five inputs and five outputs.
        (
            include_bytes!("../../../zakura-chain/src/transaction/v7/tests/payment-5x5.bin"),
            5,
        ),
        // A payment with one JoinSplit of each size.
        (
            include_bytes!("../../../zakura-chain/src/transaction/v7/tests/mixed-payment.bin"),
            7,
        ),
        // A withdrawal of two Sapling notes.
        (
            include_bytes!("../../../zakura-chain/src/transaction/v7/tests/sapling-two.bin"),
            2,
        ),
        // A key switch JoinSplit with ten inputs and two outputs.
        (
            include_bytes!("../../../zakura-chain/src/transaction/v7/tests/ironwood-switch.bin"),
            10,
        ),
        // The same with two Orchard proofs of ten inputs each.
        (
            include_bytes!("../../../zakura-chain/src/transaction/v7/tests/orchard-switch.bin"),
            30,
        ),
    ];

    fn pq_shielded_txs() -> [Arc<Transaction>; 6] {
        PQ_SHIELDED.map(|(bytes, _)| {
            Arc::new(Transaction::zcash_deserialize(bytes).expect("the test vector is valid"))
        })
    }

    /// Checks a block with `pq_counts[i]` copies of each post-quantum transaction beside
    /// ordinary Orchard actions, Ironwood actions and Sapling outputs. The limits only add up
    /// costs, so copies of a transaction stand for different ones of its kind.
    ///
    /// These blocks only exercise the sum. The transaction rules never allow both kinds at one
    /// height: recovery activation closes the pools to ordinary transactions and admits the
    /// post-quantum ones. Many of these blocks are also larger than a block can be.
    fn assert_budget_for_block(
        txs: &[Arc<Transaction>; 6],
        pq_counts: [u32; 6],
        [orchard, ironwood, sapling]: [u32; 3],
    ) {
        let mut block = Vec::new();
        let mut cost = orchard + ironwood + sapling;
        for ((tx, count), (_, units)) in txs.iter().zip(pq_counts).zip(PQ_SHIELDED) {
            block.extend(std::iter::repeat_n(tx.clone(), limit_as_usize(count)));
            cost += count * units;
        }
        if orchard + ironwood > 0 {
            block.push(ironwood_tx(
                limit_as_usize(orchard),
                limit_as_usize(ironwood),
            ));
        }
        if sapling > 0 {
            block.push(fake_v5_with_sapling_outputs(limit_as_usize(sapling)));
        }

        let expected = if cost > GLOBAL_SHIELDED_BUDGET {
            Err(TransactionError::ShieldedCostExceedsBlockBudget {
                cost,
                limit: GLOBAL_SHIELDED_BUDGET,
            })
        } else {
            Ok(())
        };
        assert_eq!(
            check::shielded_action_limits_are_valid(block.iter(), Height(1), &nu7_active_testnet()),
            expected,
            "{pq_counts:?} beside {orchard} Orchard, {ironwood} Ironwood and {sapling} Sapling"
        );
    }

    /// Every kind and every pair of kinds fits beside ordinary actions up to exactly the
    /// global budget, and no further.
    #[test]
    fn pq_shielded_transactions_share_the_global_budget() {
        let txs = pq_shielded_txs();
        for first in 0..PQ_SHIELDED.len() {
            for second in first..PQ_SHIELDED.len() {
                let mut counts = [0; 6];
                counts[first] = 1;
                counts[second] = 1;
                let units = counts.iter().zip(PQ_SHIELDED).map(|(n, (_, u))| n * u);
                let left = GLOBAL_SHIELDED_BUDGET - units.sum::<u32>();
                assert_budget_for_block(&txs, counts, [0, left, 0]);
                assert_budget_for_block(&txs, counts, [0, left + 1, 0]);
            }
        }
    }

    /// Blocks that mix several kinds, with and without ordinary actions.
    #[test]
    fn mixed_blocks_add_up_the_cost_of_every_part() {
        let txs = pq_shielded_txs();
        for (pq_counts, ordinary, cost) in [
            // Only one kind, at the budget and one transaction past it.
            ([165, 0, 0, 0, 0, 0], [0, 0, 0], 330),
            ([166, 0, 0, 0, 0, 0], [0, 0, 0], 332),
            ([0, 66, 0, 0, 0, 0], [0, 0, 0], 330),
            ([0, 67, 0, 0, 0, 0], [0, 0, 0], 335),
            ([0, 0, 0, 0, 33, 0], [0, 0, 0], 330),
            ([0, 0, 0, 0, 0, 11], [0, 0, 0], 330),
            ([0, 0, 0, 0, 0, 12], [0, 0, 0], 360),
            // One of every kind costs 56, which leaves 274 for ordinary actions.
            ([1, 1, 1, 1, 1, 1], [0, 0, 0], 56),
            ([1, 1, 1, 1, 1, 1], [100, 100, 74], 330),
            ([1, 1, 1, 1, 1, 1], [100, 100, 75], 331),
            // The cheapest and the dearest kinds, with no ordinary actions.
            ([15, 0, 0, 0, 0, 10], [0, 0, 0], 330),
            ([14, 1, 0, 0, 0, 10], [0, 0, 0], 333),
            // Ordinary actions at their own limit leave no room for anything else.
            ([0, 10, 0, 0, 0, 0], [0, 330, 0], 380),
            ([0, 10, 0, 0, 0, 0], [0, 280, 0], 330),
        ] {
            let units = pq_counts.iter().zip(PQ_SHIELDED).map(|(n, (_, u))| n * u);
            assert_eq!(units.sum::<u32>() + ordinary.iter().sum::<u32>(), cost);
            assert_budget_for_block(&txs, pq_counts, ordinary);
        }
    }

    /// Any mix within the limit of each pool is accepted up to exactly the global budget.
    #[test]
    fn any_mix_of_shielded_transactions_obeys_the_global_budget() {
        let txs = pq_shielded_txs();
        proptest::proptest!(|(
            pq_counts in proptest::array::uniform6(0u32..=5),
            orchard_share in 0u32..=100,
            // At least the most that `total` exceeds the budget by, so that neither Orchard nor
            // Ironwood can exceed its own limit, which is checked first.
            sapling in 2u32..=20,
            total in GLOBAL_SHIELDED_BUDGET - 2..=GLOBAL_SHIELDED_BUDGET + 2,
        )| {
            // The mix costs at most 5 * 56 + 20 = 300, so ordinary actions make up `total`.
            let units = pq_counts.iter().zip(PQ_SHIELDED).map(|(n, (_, u))| n * u);
            let actions = total - units.sum::<u32>() - sapling;
            let orchard = actions * orchard_share / 100;
            assert_budget_for_block(&txs, pq_counts, [orchard, actions - orchard, sapling]);
        });
    }

    /// Returns a V6 transaction with `orchard_actions` Orchard actions and
    /// `ironwood_actions` Ironwood actions.
    fn ironwood_tx(orchard_actions: usize, ironwood_actions: usize) -> Arc<Transaction> {
        fake_v6_with_orchard_and_ironwood_actions(
            NetworkUpgrade::Nu7,
            orchard_actions,
            ironwood_actions,
        )
    }

    fn nu7_active_testnet() -> Network {
        nu7_activation_testnet(1)
    }

    fn nu7_activation_testnet(nu7_activation_height: u32) -> Network {
        Parameters::build()
            .with_slow_start_interval(Height(0))
            .with_activation_heights(ConfiguredActivationHeights {
                nu7: Some(nu7_activation_height),
                ..Default::default()
            })
            .expect("activation heights are valid")
            .clear_funding_streams()
            .to_network()
            .expect("configured testnet is valid")
    }

    fn limit_as_usize(limit: u32) -> usize {
        usize::try_from(limit).expect("a shielded action limit fits in usize")
    }

    fn limit_plus_one(limit: u32) -> usize {
        usize::try_from(limit + 1).expect("a shielded action limit fits in usize")
    }

    /// Returns a V4 transaction containing `count` Sprout JoinSplits.
    fn fake_v4_with_sprout_joinsplits(count: usize) -> Arc<Transaction> {
        let joinsplit_data = count.checked_sub(1).map(|rest_len| {
            let mut runner = TestRunner::default();
            let mut joinsplit_data = any::<JoinSplitData<Groth16Proof>>()
                .new_tree(&mut runner)
                .expect("sprout JoinSplit data strategy is valid")
                .current();
            joinsplit_data.rest = vec![joinsplit_data.first.clone(); rest_len];
            joinsplit_data
        });

        Arc::new(Transaction::V4 {
            inputs: Vec::new(),
            outputs: Vec::new(),
            lock_time: LockTime::unlocked(),
            expiry_height: Height(100),
            joinsplit_data: joinsplit_data.map(Box::new),
            sapling_shielded_data: None,
        })
    }
}

#[tokio::test]
async fn malformed_headers_do_not_stop_buffered_verification() {
    let block: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_1_BYTES
        .zcash_deserialize_into()
        .unwrap();
    let hash = block.hash();
    let state = service_fn(move |request| async move {
        assert!(matches!(request, zs::Request::KnownBlock(requested) if requested == hash));
        Ok::<_, BoxError>(zs::Response::KnownBlock(Some(zs::KnownBlock::Finalized)))
    });
    let transaction = service_fn(|_| -> std::future::Ready<Result<tx::Response, BoxError>> {
        panic!("malformed headers and committed duplicates stop before transaction verification")
    });
    let verifier = Buffer::new(
        SemanticBlockVerifier::new(
            &Network::Mainnet,
            crate::transaction::boxed_state(state),
            crate::transaction::boxed_transaction_verifier(transaction),
        ),
        1,
    );

    for (version, time) in [
        (3, block.header.time),
        (1 << 31, block.header.time),
        (4, DateTime::from_timestamp(-1, 0).unwrap()),
        (
            4,
            DateTime::from_timestamp(i64::from(u32::MAX) + 1, 0).unwrap(),
        ),
    ] {
        let mut malformed = block.as_ref().clone();
        let header = Arc::make_mut(&mut malformed.header);
        header.version = version;
        header.time = time;
        let malformed = Arc::new(malformed);
        for request in [
            Request::Commit(malformed.clone().into()),
            Request::CommitMined {
                // An invalid header must be rejected before its body or size is used.
                size: 0,
                block: malformed.into(),
                admission: zs::BlockAdmission::pending(),
            },
        ] {
            let error = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                verifier.clone().oneshot(request),
            )
            .await
            .expect("malformed headers must return without waiting on state")
            .unwrap_err();
            assert!(matches!(
                error.downcast_ref::<VerifyBlockError>(),
                Some(VerifyBlockError::Block {
                    source: BlockError::InvalidHeaderEncoding(_),
                })
            ));
        }
    }

    let error = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        verifier.oneshot(Request::Commit(block.into())),
    )
    .await
    .expect("the verifier worker must still accept subsequent requests")
    .unwrap_err();
    assert!(matches!(
        error.downcast_ref::<VerifyBlockError>(),
        Some(VerifyBlockError::Block {
            source: BlockError::AlreadyInChain(duplicate, zs::KnownBlock::Finalized),
        }) if *duplicate == hash
    ));
}

#[tokio::test]
async fn receipt_order_precedes_polling_and_cached_mining_uses_solved_submission() {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Mutex,
    };
    let _init_guard = zakura_test::init();
    for cache_hit in [false, true] {
        let network = librustzcash_conversion_test_network(NetworkUpgrade::Nu5);
        let candidate = Arc::new(nu5_prepared_test_block(&network, None));
        let received = Arc::new(Mutex::new(Vec::new()));
        let state = service_fn({
            let received = received.clone();
            move |request: zs::Request| {
                let received = received.clone();
                async move {
                    let response = match request {
                        zs::Request::KnownBlock(hash) => zs::Response::KnownBlock(
                            (hash == block::Hash([0; 32])).then_some(zs::KnownBlock::Finalized),
                        ),
                        zs::Request::CheckBlockProposalValidity(block) => {
                            assert!(block.receipt_order.is_none());
                            zs::Response::ValidBlockProposal
                        }
                        zs::Request::CheckParentInputs { .. } => {
                            zs::Response::ParentInputs(zs::ParentInputs::Inconclusive)
                        }
                        zs::Request::CommitSemanticallyVerifiedBlockWithAdmission {
                            block, ..
                        } => {
                            assert_eq!(
                                block.origin,
                                zs::BlockOrigin::LocalSubmission {
                                    size: block.block.zcash_serialized_size(),
                                }
                            );
                            received.lock().unwrap().push(
                                block
                                    .receipt_order
                                    .expect("solved submissions have receipt order"),
                            );
                            zs::Response::Committed(block.hash)
                        }
                        _ => panic!("unexpected receipt-order test request: {request:?}"),
                    };
                    Ok::<_, BoxError>(response)
                }
            }
        });
        let transaction_calls = Arc::new(AtomicUsize::new(0));
        let transaction = service_fn({
            let calls = transaction_calls.clone();
            move |request| {
                calls.fetch_add(1, Ordering::Relaxed);
                async move { Ok::<_, BoxError>(accept_block_transaction(request)) }
            }
        });
        let mut verifier = SemanticBlockVerifier::new(
            &network,
            crate::transaction::boxed_state(state),
            crate::transaction::boxed_transaction_verifier(transaction),
        );
        if cache_hit {
            verifier
                .call(Request::Prepare {
                    block: candidate.clone().into(),
                    source: PreparedCandidateSource::ClientProposal,
                })
                .await
                .unwrap();
        }
        let request = || Request::CommitMined {
            size: candidate.zcash_serialized_size(),
            block: candidate.clone().into(),
            admission: zs::BlockAdmission::pending(),
        };
        let early = verifier.call(request());
        let late = verifier.call(request());
        late.await.unwrap();
        early.await.unwrap();
        let receipts = received.lock().unwrap();
        assert_eq!(receipts.len(), 2);
        assert_eq!(
            receipts[1], receipts[0],
            "overlapping copies share their first receipt"
        );
        assert_eq!(
            transaction_calls.load(Ordering::Relaxed),
            if cache_hit { 1 } else { 2 }
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn duplicate_receipt_keeps_first_priority_through_real_state_deduplication() {
    use zakura_chain::chain_tip::ChainTip;

    let _init_guard = zakura_test::init();
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        for cache_hit in [false, true] {
            let network = librustzcash_conversion_test_network(NetworkUpgrade::Nu5);
            let zakura_state::InitializedState {
                state,
                latest_chain_tip: tip,
                ..
            } = zs::init_test_services(&network).await;
            let genesis: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
                .zcash_deserialize_into()
                .unwrap();
            state
                .clone()
                .oneshot(zs::Request::CommitCheckpointVerifiedBlock(
                    genesis.clone().into(),
                ))
                .await
                .unwrap();
            let mut a = nu5_prepared_test_block(&network, None);
            let commitment = block::ChainHistoryBlockTxAuthCommitmentHash::from_commitments(
                &block::CHAIN_HISTORY_ACTIVATION_RESERVED.into(),
                &a.auth_data_root(),
            );
            let header = Arc::make_mut(&mut a.header);
            header.previous_block_hash = genesis.hash();
            header.time = genesis.header.time + chrono::Duration::seconds(150);
            header.commitment_bytes = <[u8; 32]>::from(commitment).into();
            let a = Arc::new(a);
            let mut b = a.as_ref().clone();
            Arc::make_mut(&mut b.header).nonce.0[0] ^= 1;
            let b = Arc::new(b);
            let transaction = service_fn(|request| async move {
                Ok::<_, BoxError>(accept_block_transaction(request))
            });
            let mut verifier = SemanticBlockVerifier::new(
                &network,
                crate::transaction::boxed_state(state.clone()),
                crate::transaction::boxed_transaction_verifier(transaction),
            );
            if cache_hit {
                for block in [a.clone(), b.clone()] {
                    verifier
                        .call(Request::Prepare {
                            block: block.into(),
                            source: PreparedCandidateSource::ClientProposal,
                        })
                        .await
                        .unwrap();
                }
            }

            // A arrives first but its first verification is held. B and the
            // duplicate A finish before it, using the real state's deduplication.
            let early_a = verifier.call(Request::Commit(a.clone().into()));
            let later_b = verifier.call(Request::CommitMined {
                size: b.zcash_serialized_size(),
                block: b.clone().into(),
                admission: zs::BlockAdmission::pending(),
            });
            let duplicate_a = verifier.call(Request::CommitMined {
                size: a.zcash_serialized_size(),
                block: Arc::new(a.as_ref().clone()).into(),
                admission: zs::BlockAdmission::pending(),
            });
            later_b.await.unwrap();
            assert_eq!(tip.best_tip_hash(), Some(b.hash()));
            duplicate_a.await.unwrap();
            assert_eq!(tip.best_tip_hash(), Some(a.hash()));
            assert!(early_a.await.unwrap_err().is_duplicate_request());
            assert_eq!(tip.best_tip_hash(), Some(a.hash()));

            // Cancellation releases an unpolled request's registration.
            let mut c = a.as_ref().clone();
            Arc::make_mut(&mut c.header).nonce.0[1] ^= 1;
            let c = Arc::new(c);
            let cancelled = verifier.call(Request::Commit(c.clone().into()));
            drop(cancelled);
            verifier.call(Request::Commit(c.into())).await.unwrap();
            assert_eq!(tip.best_tip_hash(), Some(a.hash()));
        }
    })
    .await
    .expect("duplicate receipt regression must finish");
}

/// Two equal-work blocks on genesis, and a verifier over real state that ranks them by the
/// claims in `claims`.
struct EqualWorkTips {
    a: Arc<Block>,
    b: Arc<Block>,
    tip: zs::LatestChainTip,
    claims: AnnouncementClaims,
    /// Transaction verifications, one per transaction of each block that is verified.
    transaction_calls: Arc<std::sync::atomic::AtomicUsize>,
    verifier: SemanticBlockVerifier<
        crate::transaction::TestStateService,
        tower::util::BoxCloneService<tx::Request, tx::Response, BoxError>,
    >,
}

impl EqualWorkTips {
    async fn new() -> Self {
        let network = librustzcash_conversion_test_network(NetworkUpgrade::Nu5);
        let zakura_state::InitializedState {
            state,
            read_state,
            latest_chain_tip: tip,
            ..
        } = zs::init_test_services(&network).await;
        let genesis: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
            .zcash_deserialize_into()
            .unwrap();
        state
            .clone()
            .oneshot(zs::Request::CommitCheckpointVerifiedBlock(
                genesis.clone().into(),
            ))
            .await
            .unwrap();
        let mut a = nu5_prepared_test_block(&network, None);
        let commitment = block::ChainHistoryBlockTxAuthCommitmentHash::from_commitments(
            &block::CHAIN_HISTORY_ACTIVATION_RESERVED.into(),
            &a.auth_data_root(),
        );
        let header = Arc::make_mut(&mut a.header);
        header.previous_block_hash = genesis.hash();
        header.time = genesis.header.time + chrono::Duration::seconds(150);
        header.commitment_bytes = <[u8; 32]>::from(commitment).into();
        let a = Arc::new(a);
        let mut b = a.as_ref().clone();
        Arc::make_mut(&mut b.header).nonce.0[0] ^= 1;
        let b = Arc::new(b);
        let transaction_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let transaction = service_fn({
            let transaction_calls = transaction_calls.clone();
            move |request| {
                transaction_calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                async move { Ok::<_, BoxError>(accept_block_transaction(request)) }
            }
        });
        let claims = AnnouncementClaims::default();
        let verifier = SemanticBlockVerifier::new(
            &network,
            crate::transaction::boxed_state(state),
            crate::transaction::boxed_transaction_verifier(transaction),
        )
        .with_announcement_claims(claims.clone(), read_state.subscribe_non_finalized_state());

        Self {
            a,
            b,
            tip,
            claims,
            transaction_calls,
            verifier,
        }
    }

    /// Claims `block` the way header sync does when it applies the block's header on genesis.
    fn admit_header(&self, block: &Block) {
        let height = block
            .coinbase_height()
            .expect("the test blocks have a coinbase height");
        self.claims
            .begin([(block.hash(), height)], block::Height(0))
            .commit();
    }

    fn tip_hash(&self) -> Option<block::Hash> {
        use zakura_chain::chain_tip::ChainTip;

        self.tip.best_tip_hash()
    }
}

/// Legacy gossip, native block sync and BPv1 can deliver the same block at once. Only the first
/// delivery verifies it. The others wait for it and report a duplicate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overlapping_deliveries_of_one_body_verify_it_once() {
    use std::sync::atomic::Ordering;

    let _init_guard = zakura_test::init();
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let mut tips = EqualWorkTips::new().await;
        let a = tips.a.clone();
        let deliveries: Vec<_> = (0..3)
            .map(|_| tips.verifier.call(Request::Commit(a.clone().into())))
            .collect();
        let results = futures::future::join_all(deliveries).await;

        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        assert!(results
            .iter()
            .filter_map(|result| result.as_ref().err())
            .all(VerifyBlockError::is_duplicate_request));
        assert_eq!(tips.tip_hash(), Some(a.hash()));
        assert_eq!(
            tips.transaction_calls.load(Ordering::Relaxed),
            a.transactions.len(),
            "the block's transactions are verified once",
        );
    })
    .await
    .expect("overlapping deliveries must finish");
}

/// Deliveries of different bodies under one hash do not wait for each other, so an invalid body
/// cannot delay the valid one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_different_body_under_the_same_hash_does_not_wait() {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let tips = EqualWorkTips::new().await;
        let a = tips.a.clone();
        let registry = tips.verifier.receipt_orders.clone();
        let mut variant = a.as_ref().clone();
        let coinbase = Arc::make_mut(&mut variant.transactions[0]);
        let zakura_chain::transparent::Input::Coinbase { data, .. } = &mut coinbase.inputs_mut()[0]
        else {
            panic!("the fixture starts with a coinbase input");
        };
        data.push(1);
        let variant: BlockHandle = Arc::new(variant).into();
        let first = registry.register(a.hash(), &a.clone().into());
        let same = registry.register(a.hash(), &a.clone().into());
        let other = registry.register(a.hash(), &variant);

        let _held = first.verification_turn().await;
        assert!(
            futures::FutureExt::now_or_never(other.verification_turn()).is_some(),
            "a different body verifies at once",
        );
        assert!(
            futures::FutureExt::now_or_never(same.verification_turn()).is_none(),
            "an equal body waits for the delivery that is verifying",
        );
    })
    .await
    .expect("the turn test must finish");
}

/// A relay can push this node's solved block back while its own submission is in flight. The
/// submission must not wait for that copy, or it would lose its prepared fast path and return a
/// duplicate that never publishes the block over BPv1.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mined_submission_does_not_wait_for_a_network_delivery() {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let mut tips = EqualWorkTips::new().await;
        let a = tips.a.clone();
        let network_copy = tips
            .verifier
            .receipt_orders
            .register(a.hash(), &a.clone().into());
        let _verifying = network_copy.verification_turn().await;

        let mined = tips.verifier.call(Request::CommitMined {
            size: a.zcash_serialized_size(),
            block: a.clone().into(),
            admission: zs::BlockAdmission::pending(),
        });
        tokio::time::timeout(std::time::Duration::from_secs(10), mined)
            .await
            .expect("the mined submission runs while a network copy holds the turn")
            .unwrap();
        assert_eq!(tips.tip_hash(), Some(a.hash()));
    })
    .await
    .expect("the mined turn test must finish");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_block_whose_header_came_first_wins_the_tie_when_its_body_follows_in_time() {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let mut tips = EqualWorkTips::new().await;
        let (a, b) = (tips.a.clone(), tips.b.clone());

        // A's header is admitted first, but B's body reaches the verifier before A's does.
        tips.admit_header(&a);
        let b_commit = tips.verifier.call(Request::Commit(b.clone().into()));
        let a_commit = tips.verifier.call(Request::Commit(a.clone().into()));

        b_commit.await.unwrap();
        assert_eq!(tips.tip_hash(), Some(b.hash()));
        a_commit.await.unwrap();
        assert_eq!(tips.tip_hash(), Some(a.hash()));
    })
    .await
    .expect("announcement priority test must finish");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mined_block_keeps_the_tip_from_a_rival_whose_header_came_first() {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let mut tips = EqualWorkTips::new().await;
        let (a, b) = (tips.a.clone(), tips.b.clone());

        // A rival's header is admitted, then this node mines B before A's body arrives.
        tips.admit_header(&a);
        let b_commit = tips.verifier.call(Request::CommitMined {
            size: b.zcash_serialized_size(),
            block: b.clone().into(),
            admission: zs::BlockAdmission::pending(),
        });
        let a_commit = tips.verifier.call(Request::Commit(a.clone().into()));

        b_commit.await.unwrap();
        assert_eq!(tips.tip_hash(), Some(b.hash()));
        a_commit.await.unwrap();
        assert_eq!(
            tips.tip_hash(),
            Some(b.hash()),
            "a node does not abandon the block it mined",
        );
    })
    .await
    .expect("mined block priority test must finish");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_invalid_mined_block_leaves_a_rival_claim_in_force() {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        let mut tips = EqualWorkTips::new().await;
        let (a, b) = (tips.a.clone(), tips.b.clone());

        // A submitted block at A's height is rejected, because its parent is unknown.
        tips.admit_header(&a);
        let mut orphan = b.as_ref().clone();
        Arc::make_mut(&mut orphan.header).previous_block_hash = block::Hash([0xff; 32]);
        let rejected = tips
            .verifier
            .call(Request::CommitMined {
                size: orphan.zcash_serialized_size(),
                block: Arc::new(orphan).into(),
                admission: zs::BlockAdmission::pending(),
            })
            .await;
        assert!(matches!(
            rejected,
            Err(VerifyBlockError::Commit(
                zs::CommitBlockError::MissingMinedParent
            ))
        ));

        // The rejected block no longer outranks A, so A still wins the tie against B.
        let b_commit = tips.verifier.call(Request::Commit(b.clone().into()));
        let a_commit = tips.verifier.call(Request::Commit(a.clone().into()));
        b_commit.await.unwrap();
        assert_eq!(tips.tip_hash(), Some(b.hash()));
        a_commit.await.unwrap();
        assert_eq!(tips.tip_hash(), Some(a.hash()));
    })
    .await
    .expect("invalid mined block test must finish");
}

/// Verifies that `SemanticBlockVerifier` (`Request::Prepare`) accumulates signature operations
/// across every transaction including the last one, accepting 19,999 and 20,000 and rejecting
/// 20,001 with `TooManyTransparentSignatureOperations`.
///
/// Properties: N-T4, PP-91, PP-92.
#[tokio::test]
async fn bonsai_block_totals_include_the_last_transaction_at_the_limit() {
    let _guard = zakura_test::init();
    let network = librustzcash_conversion_test_network(NetworkUpgrade::Nu5);
    let block = Arc::new(nu5_prepared_test_block(
        &network,
        Some(LockTime::unlocked()),
    ));
    assert_eq!(block.transactions.len(), 2);
    for (first, last) in [(19_996u32, 3u32), (19_997, 3), (19_998, 3)] {
        let state = service_fn(|request| async move {
            Ok::<_, BoxError>(match request {
                zs::Request::KnownBlock(_) => zs::Response::KnownBlock(None),
                zs::Request::CheckParentInputs { .. } => {
                    zs::Response::ParentInputs(zs::ParentInputs::Inconclusive)
                }
                zs::Request::CheckBlockProposalValidity(_) => zs::Response::ValidBlockProposal,
                _ => panic!("unexpected state request {request:?}"),
            })
        });
        let transaction = service_fn(move |request| async move {
            let mut response = accept_block_transaction(request);
            let tx::Response::Block {
                miner_fee, sigops, ..
            } = &mut response
            else {
                unreachable!()
            };
            *sigops = if miner_fee.is_none() { first } else { last };
            Ok::<_, BoxError>(response)
        });
        let result = SemanticBlockVerifier::new(
            &network,
            crate::transaction::boxed_state(state),
            crate::transaction::boxed_transaction_verifier(transaction),
        )
        .oneshot(Request::Prepare {
            block: block.clone().into(),
            source: PreparedCandidateSource::ServerTemplate,
        })
        .await;
        if first + last <= MAX_BLOCK_SIGOPS {
            result.unwrap();
        } else {
            assert!(
                matches!(result, Err(VerifyBlockError::Block {
                    source: BlockError::TooManyTransparentSignatureOperations { sigops, .. }
                }) if sigops == first + last),
                "{result:?}"
            );
        }
    }
}

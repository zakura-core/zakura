//! Tests of the rule that no transaction has Orchard Actions from the activation of post-quantum
//! recovery on, see `docs/design/pq-recovery-trees.md`.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use zakura_chain::transaction::v7::PoolBundle;

use chrono::{DateTime, Utc};
use tower::{service_fn, ServiceExt};

use zakura_chain::{
    block::Height,
    orchard::Flags,
    parameters::{
        testnet::{self, ConfiguredActivationHeights},
        Magic, Network, NetworkUpgrade,
    },
    transaction::{
        arbitrary::test_transactions,
        v7::{V7Fields, ValueDeltas},
        LockTime, Transaction,
    },
    transparent::{Input, PqSighashVariant},
};

use zakura_header_chain::BodyVerificationClass;

use crate::{
    error::TransactionError,
    transaction::{check, Request, Verifier},
};

const ACTIVATION: Height = Height(100);

/// Returns a Regtest network on NU5 where recovery activates at [`ACTIVATION`].
fn recovering_regtest() -> Network {
    let activation_heights = ConfiguredActivationHeights {
        nu5: Some(1),
        ..Default::default()
    };
    let parameters = testnet::Parameters::new_regtest(activation_heights.into())
        .expect("the Regtest parameters are valid")
        .with_recovery_activation_height(ACTIVATION)
        .expect("these are Regtest parameters");
    Network::new_configured_testnet(parameters)
}

/// Returns a Mainnet test vector transaction of a kind.
fn transaction(kind: impl Fn(&Transaction) -> bool) -> Transaction {
    test_transactions(&Network::Mainnet)
        .find(|(_, tx)| kind(tx))
        .map(|(_, tx)| Transaction::clone(&tx))
        .expect("the Mainnet test vectors have a transaction of each kind")
}

/// Returns a transaction for the block at [`ACTIVATION`] with only Orchard Actions, and these flags.
fn orchard_transaction(flags: Flags) -> Transaction {
    let mut tx = transaction(|tx| {
        tx.has_standard_orchard_bundle()
            && !tx.has_standard_sapling_bundle()
            && !tx.has_transparent_inputs()
    });
    *tx.expiry_height_mut() = ACTIVATION;
    tx.orchard_shielded_data_mut()
        .expect("the transaction has Orchard Actions")
        .flags = flags;
    tx
}

/// Returns a transaction with only Ironwood Actions.
fn ironwood_transaction() -> Transaction {
    // Both pools have the same kind of bundle.
    let orchard = orchard_transaction(Flags::ENABLE_SPENDS | Flags::ENABLE_OUTPUTS);
    Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: ACTIVATION,
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: orchard.orchard_shielded_data().cloned(),
    }
}

/// Returns a version 7 transaction with only Orchard Actions.
fn orchard_v7_transaction() -> Transaction {
    let orchard = orchard_transaction(Flags::ENABLE_SPENDS | Flags::ENABLE_OUTPUTS);
    Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: ACTIVATION,
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: orchard
            .orchard_shielded_data()
            .cloned()
            .map(PoolBundle::new_standard),
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas::default(),
            coinbase: None,
            pq_inputs: Vec::new(),
            pq_sighash_variant: PqSighashVariant::Individual,
            pq_outputs: Vec::new(),
        }),
    }
}

/// Returns a coinbase transaction for the block at [`ACTIVATION`] that creates an Orchard note.
fn orchard_coinbase() -> Transaction {
    let mut tx = orchard_transaction(Flags::ENABLE_OUTPUTS);
    *tx.inputs_mut() = vec![Input::Coinbase {
        height: ACTIVATION,
        data: vec![0; 8],
        sequence: u32::MAX,
    }];
    tx
}

#[test]
fn recovery_activation_only_rejects_orchard_actions() {
    let _init_guard = zakura_test::init();

    // The transaction, and whether it has Orchard Actions.
    let cases = [
        (
            "Orchard Actions that can spend and create notes",
            orchard_transaction(Flags::ENABLE_SPENDS | Flags::ENABLE_OUTPUTS),
            true,
        ),
        (
            "Orchard Actions that can only spend notes",
            orchard_transaction(Flags::ENABLE_SPENDS),
            true,
        ),
        (
            "Orchard Actions in a version 7 transaction",
            orchard_v7_transaction(),
            true,
        ),
        ("a coinbase with an Orchard note", orchard_coinbase(), true),
        ("Ironwood Actions", ironwood_transaction(), false),
        (
            "Sapling spends and outputs",
            transaction(|tx| {
                tx.sapling_spends_per_anchor().next().is_some()
                    && tx.sapling_outputs().next().is_some()
                    && !tx.has_standard_orchard_bundle()
            }),
            false,
        ),
    ];

    let recovering = recovering_regtest();
    for (name, tx, uses_orchard) in cases {
        let check = |network: &Network, height| {
            check::no_orchard_actions_after_recovery_activation(&tx, Height(height), network)
        };

        assert_eq!(
            check(&recovering, ACTIVATION.0 - 1),
            Ok(()),
            "{name}, before"
        );
        let expected = if uses_orchard {
            Err(TransactionError::OrchardAfterRecoveryActivation)
        } else {
            Ok(())
        };
        for height in [ACTIVATION.0, ACTIVATION.0 + 1] {
            assert_eq!(check(&recovering, height), expected, "{name}, at {height}");
        }

        for network in [
            Network::Mainnet,
            Network::new_default_testnet(),
            Network::new_regtest(Default::default()),
        ] {
            assert_eq!(
                check(&network, Height::MAX.0),
                Ok(()),
                "{name}, on {network} recovery never activates",
            );
        }
    }
}

/// The block and the mempool transaction verifiers both apply the rule, before they look up any
/// state. The block stays invalid, unlike one that breaks a shielded pool freeze.
#[test]
fn verifier_applies_recovery_activation() {
    let _init_guard = zakura_test::init();

    let network = recovering_regtest();
    let coinbase = Arc::new(orchard_coinbase());
    let tx = Arc::new(orchard_transaction(
        Flags::ENABLE_SPENDS | Flags::ENABLE_OUTPUTS,
    ));
    let expected = TransactionError::OrchardAfterRecoveryActivation;
    assert!(matches!(
        expected.body_verification_class(),
        BodyVerificationClass::ConsensusInvalid(_)
    ));
    assert_eq!(expected.mempool_misbehavior_score(), 100);
    let verifier = || {
        Verifier::new_for_tests(
            &network,
            service_fn(|_| async { unreachable!("the state service should not be called") }),
        )
    };

    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        for (name, tx) in [("coinbase", &coinbase), ("other transaction", &tx)] {
            let block = verifier()
                .oneshot(Request::Block {
                    transaction_id: tx.unmined_id(),
                    transaction: tx.clone().into(),
                    known_utxos: Arc::new(HashMap::new()),
                    parent_utxos: Arc::default(),
                    known_outpoint_hashes: Arc::new(HashSet::new()),
                    height: ACTIVATION,
                    time: DateTime::<Utc>::MAX_UTC,
                })
                .await;
            assert_eq!(
                block.map(|response| response.tx_id()),
                Err(expected.clone()),
                "{name}"
            );
        }

        let mempool = verifier()
            .oneshot(Request::Mempool {
                transaction: tx.into(),
                height: ACTIVATION,
            })
            .await;
        assert_eq!(mempool.map(|response| response.tx_id()), Err(expected));
    });
}

/// The state service separately tests eligibility on forks. Here it reports
/// unspent notes so the verifier must still validate every proof in both paths.
#[test]
fn recovery_proofs_are_checked_in_blocks_and_the_mempool() {
    use zakura_chain::serialization::ZcashDeserialize;
    use zakura_state::{Request as StateRequest, Response as StateResponse};
    let _init = zakura_test::init();
    let network = nu9_regtest(Some(ACTIVATION));
    let private = nu9_testnet(Some(ACTIVATION));
    let verifier = |network: &Network| {
        Verifier::new_for_tests(
            network,
            service_fn(|req| async move {
                match req {
                    StateRequest::CheckBestChainTipNullifiersAndAnchors(_) => {
                        Ok(StateResponse::ValidBestChainTipNullifiersAndAnchors)
                    }
                    _ => panic!("unexpected state request {req:?}"),
                }
            }),
        )
    };
    let requests = |tx: Arc<Transaction>| {
        [
            Request::Block {
                transaction_id: tx.unmined_id(),
                transaction: tx.clone().into(),
                known_utxos: Arc::default(),
                parent_utxos: Arc::default(),
                known_outpoint_hashes: Arc::default(),
                height: ACTIVATION,
                time: DateTime::<Utc>::MAX_UTC,
            },
            Request::Mempool {
                transaction: tx.into(),
                height: ACTIVATION,
            },
        ]
    };
    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        let old_payments: [&[u8]; 4] = [
            include_bytes!("../../../../zakura-chain/src/transaction/v7/tests/inline/sapling-recovery.bin"),
            include_bytes!("../../../../zakura-chain/src/transaction/v7/tests/inline/orchard-recovery.bin"),
            include_bytes!("../../../../zakura-chain/src/transaction/v7/tests/inline/ironwood-joinsplit-2x2.bin"),
            include_bytes!("../../../../zakura-chain/src/transaction/v7/tests/inline/ironwood-joinsplit-5x5.bin"),
        ];
        for (index, (payment, bytes)) in RECOVERY_PAYMENTS.into_iter().enumerate() {
            // The last payments never had the old layout.
            if let Some(old) = old_payments.get(index) {
                for request in requests(Arc::new(replay_inline_proofs(bytes, old))) {
                    let err = verifier(&network).oneshot(request).await.unwrap_err();
                    assert_eq!(err, TransactionError::InvalidRecoveryPayment, "{payment}");
                }
            }
            let tx = Arc::new(Transaction::zcash_deserialize(bytes).unwrap());
            for active in [&network, &private] {
                for request in requests(tx.clone()) {
                    let accepted = verifier(active).oneshot(request).await.unwrap();
                    assert_eq!(accepted.tx_id(), tx.unmined_id(), "{payment}");
                }
            }

            use zakura_chain::{parameters::ShieldedPoolFreezes, shielded_pool::ShieldedPool::*};
            let freeze_height = ACTIVATION.next().unwrap();
            for pool in [Ironwood, Sapling, Orchard] {
                let present = match pool {
                    Ironwood => true,
                    Sapling => tx.sapling_nullifiers().next().is_some(),
                    Orchard => tx.orchard_nullifiers().next().is_some(),
                };
                let freezes =
                    ShieldedPoolFreezes::default().with_configured_height(pool, freeze_height);
                assert_eq!(
                    check::shielded_pools_not_frozen(&tx, ACTIVATION, &freezes),
                    Ok(())
                );
                if !present {
                    assert_eq!(
                        check::shielded_pools_not_frozen(&tx, freeze_height, &freezes),
                        Ok(())
                    );
                    continue;
                }
                for mut request in requests(tx.clone()) {
                    match &mut request {
                        Request::Block { height, .. } | Request::Mempool { height, .. } => {
                            *height = freeze_height
                        }
                    }
                    let frozen = Verifier::new_for_tests(
                        &network,
                        service_fn(|_| async {
                            unreachable!("frozen spends need no state lookup")
                        }),
                    )
                    .with_shielded_pool_freezes(freezes);
                    assert_eq!(
                        frozen.oneshot(request).await.unwrap_err(),
                        TransactionError::FrozenShieldedPool {
                            pool,
                            freeze_height
                        },
                        "{payment}"
                    );
                }
            }

            // Change only the authorization, leaving the transaction effects intact.
            let mut damaged = bytes.to_vec();
            *damaged.last_mut().unwrap() ^= 1;
            let bad = Arc::new(Transaction::zcash_deserialize(&damaged[..]).unwrap());
            assert_eq!(bad.hash(), tx.hash());
            assert_ne!(bad.unmined_id(), tx.unmined_id());
            for request in requests(bad) {
                let err = verifier(&network).oneshot(request).await.unwrap_err();
                assert_eq!(err, TransactionError::InvalidRecoveryPayment, "{payment}");
                // A block with such a payment is invalid for good, and a peer that relays one
                // is penalized, as for any other proof that fails.
                assert!(matches!(
                    err.body_verification_class(),
                    BodyVerificationClass::ConsensusInvalid(_)
                ));
                assert_eq!(err.mempool_misbehavior_score(), 100);
            }
        }
    });
}

/// Reframe the original inline effects without replacing the proofs. This
/// isolates authorization failures from point decoding and framing errors.
fn replay_inline_proofs(bytes: &[u8], old: &[u8]) -> Transaction {
    use zakura_chain::serialization::ZcashDeserialize;
    use zcash_primitives::transaction::v7::Envelope;
    let (header, deltas, effects, _) = Envelope::read(bytes).unwrap().into_parts();
    let (old_header, old_deltas, mut old_effects, proofs) =
        Envelope::read(old).unwrap().into_parts();
    assert_eq!(header, old_header);
    assert_eq!(deltas, old_deltas);
    let data = &mut old_effects.last_mut().unwrap().data;
    let inline = data.split_off(33);
    for record in inline.as_chunks::<2356>().0 {
        data.extend_from_slice(&record[..756]);
    }
    for record in inline.as_chunks::<2356>().0 {
        data.extend_from_slice(&record[756..]);
    }
    assert_eq!(effects, old_effects);
    let mut replay = Vec::new();
    Envelope::new(header, deltas, effects, proofs)
        .unwrap()
        .write(&mut replay)
        .unwrap();
    Transaction::zcash_deserialize(&replay[..]).unwrap()
}

/// The payments that the verifier accepts when recovery is active.
const RECOVERY_PAYMENTS: [(&str, &[u8]); 6] = [
    (
        "a withdrawal from Sapling",
        include_bytes!("../../../../zakura-chain/src/transaction/v7/tests/sapling-recovery.bin"),
    ),
    (
        "a withdrawal from Orchard",
        include_bytes!("../../../../zakura-chain/src/transaction/v7/tests/orchard-recovery.bin"),
    ),
    (
        "a 2x2 Ironwood payment",
        include_bytes!(
            "../../../../zakura-chain/src/transaction/v7/tests/ironwood-joinsplit-2x2.bin"
        ),
    ),
    (
        "a 5x5 Ironwood payment",
        include_bytes!(
            "../../../../zakura-chain/src/transaction/v7/tests/ironwood-joinsplit-5x5.bin"
        ),
    ),
    (
        "a key switch",
        include_bytes!("../../../../zakura-chain/src/transaction/v7/tests/key-switch.bin"),
    ),
    (
        "a payment with a Bonsai signature",
        include_bytes!("../../../../zakura-chain/src/transaction/v7/tests/bonsai-payment.bin"),
    ),
];

/// Returns a Regtest network on NU9 where recovery activates at `recovery`, or never.
fn nu9_regtest(recovery: Option<Height>) -> Network {
    let activation_heights = ConfiguredActivationHeights {
        nu9: Some(1),
        ..Default::default()
    };
    let parameters = testnet::Parameters::new_regtest(activation_heights.into())
        .expect("the Regtest parameters are valid");
    let parameters = match recovery {
        Some(height) => parameters
            .with_recovery_activation_height(height)
            .expect("these are Regtest parameters"),
        None => parameters,
    };
    Network::new_configured_testnet(parameters)
}

/// A private Testnet on NU9 with an optional recovery height.
fn nu9_testnet(recovery: Option<Height>) -> Network {
    let network = testnet::Parameters::build()
        .with_network_magic(Magic(*b"test"))
        .unwrap()
        .with_activation_heights(ConfiguredActivationHeights {
            nu9: Some(1),
            ..Default::default()
        })
        .expect("one activation height is ordered")
        .clear_funding_streams()
        .to_network()
        .expect("the Testnet parameters are valid");
    let Some(height) = recovery else {
        return network;
    };
    let params = network.parameters().unwrap();
    Network::new_configured_testnet(
        (*params)
            .clone()
            .with_recovery_activation_height(height)
            .unwrap(),
    )
}

/// Returns the height at which the last network upgrade of `network` activates.
fn last_upgrade_height(network: &Network) -> Height {
    NetworkUpgrade::current(network, Height::MAX)
        .activation_height(network)
        .expect("the upgrade at the last height has activated")
}

/// Both verification paths reject valid proofs until NU9 and the configured recovery height.
#[test]
fn recovery_payments_are_rejected_where_recovery_is_not_active() {
    use zakura_chain::serialization::ZcashDeserialize;
    use zakura_state::Request as StateRequest;

    let _init_guard = zakura_test::init();

    // A payment names NU9. Mainnet and the default Testnet are not on it.
    let wrong_branch = TransactionError::WrongConsensusBranchId;
    // On NU9 a payment is refused until recovery activates, before the state is asked.
    let inactive = TransactionError::RecoveryNotActive;
    assert!(matches!(
        inactive.body_verification_class(),
        BodyVerificationClass::ConsensusInvalid(_)
    ));

    let mainnet = Network::Mainnet;
    let default_testnet = Network::new_default_testnet();
    let before_nu9 = testnet::Parameters::new_regtest(
        ConfiguredActivationHeights {
            nu8: Some(1),
            nu9: Some(ACTIVATION.0 + 1),
            ..Default::default()
        }
        .into(),
    )
    .unwrap()
    .with_recovery_activation_height(ACTIVATION)
    .unwrap();
    let networks = [
        (
            "Regtest with recovery configured before NU9",
            ACTIVATION,
            Network::new_configured_testnet(before_nu9),
            &wrong_branch,
        ),
        (
            "Mainnet",
            last_upgrade_height(&mainnet),
            mainnet,
            &wrong_branch,
        ),
        (
            "the default Testnet",
            last_upgrade_height(&default_testnet),
            default_testnet,
            &wrong_branch,
        ),
        (
            "Testnet without recovery",
            ACTIVATION,
            nu9_testnet(None),
            &inactive,
        ),
        (
            "Testnet in the block before recovery",
            ACTIVATION,
            nu9_testnet(Some(ACTIVATION.next().unwrap())),
            &inactive,
        ),
        (
            "Regtest without recovery",
            ACTIVATION,
            nu9_regtest(None),
            &inactive,
        ),
        (
            "Regtest in the block before recovery",
            ACTIVATION,
            nu9_regtest(Some(Height(ACTIVATION.0 + 1))),
            &inactive,
        ),
    ];

    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        for (network_name, height, network, expected) in &networks {
            // Inactive payments must fail before checking anchors or spent notes.
            let verifier = || {
                Verifier::new_for_tests(
                    network,
                    service_fn(|req: StateRequest| async move {
                        panic!("inactive payment reached state: {req:?}")
                    }),
                )
            };

            for (payment, bytes) in RECOVERY_PAYMENTS {
                let tx = Arc::new(
                    Transaction::zcash_deserialize(bytes).expect("the payment is well-formed"),
                );

                let block = verifier()
                    .oneshot(Request::Block {
                        transaction_id: tx.unmined_id(),
                        transaction: tx.clone().into(),
                        known_utxos: Arc::default(),
                        parent_utxos: Arc::default(),
                        known_outpoint_hashes: Arc::default(),
                        height: *height,
                        time: DateTime::<Utc>::MAX_UTC,
                    })
                    .await;
                assert_eq!(
                    block.map(|response| response.tx_id()),
                    Err((*expected).clone()),
                    "{payment} in a block of {network_name}",
                );

                let mempool = verifier()
                    .oneshot(Request::Mempool {
                        transaction: tx.into(),
                        height: *height,
                    })
                    .await;
                assert_eq!(
                    mempool.map(|response| response.tx_id()),
                    Err((*expected).clone()),
                    "{payment} in the mempool of {network_name}",
                );
            }
        }
    });
}

#[test]
fn recovery_requires_nu9_even_when_orchard_is_closed() {
    let earlier = recovering_regtest();
    assert!(earlier.orchard_closed_by_recovery(ACTIVATION));
    assert!(!earlier.recovery_active(ACTIVATION));

    let network = nu9_regtest(Some(ACTIVATION));
    assert!(!network.recovery_active(ACTIVATION.previous().unwrap()));
    assert!(network.recovery_active(ACTIVATION));
    assert!(network.recovery_active(ACTIVATION.next().unwrap()));
    assert!(!nu9_regtest(None).recovery_active(ACTIVATION));
    assert!(!nu9_testnet(None).recovery_active(ACTIVATION));
    let private = nu9_testnet(Some(ACTIVATION));
    assert!(!private.is_regtest());
    assert!(private.recovery_can_activate());
    assert!(!private.recovery_active(ACTIVATION.previous().unwrap()));
    assert!(private.recovery_active(ACTIVATION));
    assert!(private.recovery_active(ACTIVATION.next().unwrap()));
}

/// Ordinary Sapling and Ironwood transactions end when recovery activates on NU9. A block that
/// has one is invalid, like a block with Orchard Actions.
#[test]
fn verifier_closes_sapling_and_ironwood_when_recovery_is_active() {
    let _init_guard = zakura_test::init();

    let sapling = transaction(|tx| {
        tx.version() == 5
            && tx.has_standard_sapling_bundle()
            && !tx.has_standard_orchard_bundle()
            && !tx.has_transparent_inputs()
    });
    let cases = [
        (sapling, TransactionError::SaplingAfterRecoveryActivation),
        (
            ironwood_transaction(),
            TransactionError::IronwoodAfterRecoveryActivation,
        ),
    ];
    for (mut tx, expected) in cases {
        *tx.expiry_height_mut() = ACTIVATION;
        tx.update_network_upgrade(NetworkUpgrade::Nu9)
            .expect("version 5 and later transactions have a network upgrade");
        let tx = Arc::new(tx);

        assert!(matches!(
            expected.body_verification_class(),
            BodyVerificationClass::ConsensusInvalid(_)
        ));
        assert_eq!(expected.mempool_misbehavior_score(), 100);

        let verify = |network: Network, height: Height| {
            let tx = tx.clone();
            async move {
                Verifier::new_for_tests(
                    &network,
                    service_fn(|_| async {
                        unreachable!("the state service should not be called")
                    }),
                )
                .oneshot(Request::Block {
                    transaction_id: tx.unmined_id(),
                    transaction: tx.clone().into(),
                    known_utxos: Arc::default(),
                    parent_utxos: Arc::default(),
                    known_outpoint_hashes: Arc::default(),
                    height,
                    time: DateTime::<Utc>::MAX_UTC,
                })
                .await
                .map(|response| response.tx_id())
            }
        };

        zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
            assert_eq!(
                verify(nu9_regtest(Some(ACTIVATION)), ACTIVATION).await,
                Err(expected.clone())
            );
            assert_eq!(
                verify(nu9_testnet(Some(ACTIVATION)), ACTIVATION).await,
                Err(expected.clone())
            );
            // The rule starts with recovery, not with NU9.
            let before = ACTIVATION.previous().expect("the height is above zero");
            assert_ne!(
                verify(nu9_regtest(Some(ACTIVATION)), before).await,
                Err(expected)
            );
        });
    }
}

//! Tests of the rule that no transaction has Orchard Actions from the activation of post-quantum
//! recovery on, see `docs/design/pq-recovery-trees.md`.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use chrono::{DateTime, Utc};
use tower::{service_fn, ServiceExt};

use zakura_chain::{
    block::Height,
    orchard::Flags,
    parameters::{
        testnet::{self, ConfiguredActivationHeights},
        Network, NetworkUpgrade,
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
        tx.has_orchard_shielded_data()
            && !tx.has_sapling_shielded_data()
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
        orchard_shielded_data: orchard.orchard_shielded_data().cloned().map(Box::new),
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            recovery: None,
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
                    && !tx.has_orchard_shielded_data()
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
    let network = Network::new_configured_testnet(
        testnet::Parameters::new_regtest(
            ConfiguredActivationHeights {
                nu9: Some(1),
                ..Default::default()
            }
            .into(),
        )
        .unwrap()
        .with_recovery_activation_height(ACTIVATION)
        .unwrap(),
    );
    let verifier = || {
        Verifier::new_for_tests(
            &network,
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
    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        for bytes in [
            include_bytes!(
                "../../../../zakura-chain/src/transaction/v7/tests/sapling-recovery.bin"
            )
            .as_slice(),
            include_bytes!(
                "../../../../zakura-chain/src/transaction/v7/tests/orchard-recovery.bin"
            )
            .as_slice(),
            include_bytes!(
                "../../../../zakura-chain/src/transaction/v7/tests/ironwood-joinsplit-2x2.bin"
            )
            .as_slice(),
        ] {
            let tx = Arc::new(Transaction::zcash_deserialize(bytes).unwrap());
            let block = verifier()
                .oneshot(Request::Block {
                    transaction_id: tx.unmined_id(),
                    transaction: tx.clone().into(),
                    known_utxos: Arc::default(),
                    parent_utxos: Arc::default(),
                    known_outpoint_hashes: Arc::default(),
                    height: ACTIVATION,
                    time: DateTime::<Utc>::MAX_UTC,
                })
                .await
                .unwrap();
            assert_eq!(block.tx_id(), tx.unmined_id());
            let accepted = verifier()
                .oneshot(Request::Mempool {
                    transaction: tx.clone().into(),
                    height: ACTIVATION,
                })
                .await
                .unwrap();
            assert_eq!(accepted.tx_id(), tx.unmined_id());
            let mut damaged = bytes.to_vec();
            *damaged.last_mut().unwrap() ^= 1;
            let bad = Arc::new(Transaction::zcash_deserialize(&damaged[..]).unwrap());
            assert!(verifier()
                .oneshot(Request::Mempool {
                    transaction: bad.into(),
                    height: ACTIVATION
                })
                .await
                .is_err());
        }
    });
}

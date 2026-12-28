//! Tests of the shielded pool freeze rule, from the draft ZIP "Emergency Freeze of Shielded
//! Pools".

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use chrono::{DateTime, Utc};
use tower::{service_fn, ServiceExt};

use zakura_chain::{
    block::Height,
    parameters::{Network, NetworkUpgrade, ShieldedPoolFreezes},
    shielded_pool::ShieldedPool::{self, *},
    transaction::{arbitrary::test_transactions, LockTime, Transaction},
};

use zakura_header_chain::{BodyVerificationClass, TransientBodyFailureKind};

use crate::{
    error::{BlockError, TransactionError},
    transaction::{check, Request, Verifier},
};

/// Returns a Mainnet test vector transaction of a kind, with its height.
fn mainnet_transaction(kind: impl Fn(&Transaction) -> bool) -> (Height, Arc<Transaction>) {
    test_transactions(&Network::Mainnet)
        .find(|(_, tx)| kind(tx))
        .expect("the Mainnet test vectors have a transaction of each kind")
}

/// Returns a V6 transaction with an Ironwood bundle, made from the Orchard bundle of a test
/// vector.
fn ironwood_transaction() -> Transaction {
    let (_, orchard) = mainnet_transaction(|tx| tx.has_standard_orchard_bundle());
    Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: orchard.orchard_shielded_data().cloned(),
    }
}

/// From a pool's freeze height, a transaction with a component in the pool breaks the rule,
/// coinbase transactions included. Below the freeze height, and when only the other pools are
/// frozen, it doesn't.
#[test]
fn shielded_pool_freeze_rejects_pool_components() {
    let _init_guard = zakura_test::init();

    let has_sapling_spends = |tx: &Transaction| tx.sapling_spends_per_anchor().next().is_some();
    let has_sapling_outputs = |tx: &Transaction| tx.sapling_outputs().next().is_some();

    // The name of the case, the pool it has a component in, and the transaction.
    let cases: [(&str, ShieldedPool, Arc<Transaction>); 5] = [
        (
            "a Sapling spend",
            Sapling,
            mainnet_transaction(|tx| has_sapling_spends(tx) && !tx.has_standard_orchard_bundle()).1,
        ),
        (
            "a Sapling output",
            Sapling,
            mainnet_transaction(|tx| {
                !tx.is_coinbase()
                    && !has_sapling_spends(tx)
                    && has_sapling_outputs(tx)
                    && !tx.has_standard_orchard_bundle()
            })
            .1,
        ),
        (
            "a coinbase with a Sapling output",
            Sapling,
            mainnet_transaction(|tx| tx.is_coinbase() && has_sapling_outputs(tx)).1,
        ),
        (
            "Orchard actions",
            Orchard,
            mainnet_transaction(|tx| {
                tx.has_standard_orchard_bundle() && !tx.has_standard_sapling_bundle()
            })
            .1,
        ),
        (
            "Ironwood actions",
            Ironwood,
            Arc::new(ironwood_transaction()),
        ),
    ];

    let height = Height(100);
    for (name, pool, tx) in cases {
        let frozen_from =
            |height| ShieldedPoolFreezes::default().with_configured_height(pool, height);

        for freeze_height in [Height(99), height] {
            assert_eq!(
                check::shielded_pools_not_frozen(&tx, height, &frozen_from(freeze_height)),
                Err(TransactionError::FrozenShieldedPool {
                    pool,
                    freeze_height
                }),
                "{name}, frozen from {freeze_height:?}",
            );
        }

        assert_eq!(
            check::shielded_pools_not_frozen(&tx, height, &frozen_from(Height(101))),
            Ok(()),
            "{name}, frozen above its height",
        );
        assert_eq!(
            check::shielded_pools_not_frozen(&tx, height, &ShieldedPoolFreezes::default()),
            Ok(()),
            "{name}, not frozen",
        );
        for other_pool in ShieldedPool::ALL {
            if !tx.uses_shielded_pool(other_pool) {
                let freezes =
                    ShieldedPoolFreezes::default().with_configured_height(other_pool, Height(0));
                assert_eq!(
                    check::shielded_pools_not_frozen(&tx, height, &freezes),
                    Ok(()),
                    "{name}, with only the {other_pool} pool frozen",
                );
            }
        }
    }
}

/// The block and the mempool transaction verifiers apply their freeze heights before they look up
/// any state. A frozen-pool rejection doesn't penalize the peer that sent the transaction, and
/// doesn't durably mark the block invalid, because a later freeze announcement can move the height.
#[test]
fn verifier_applies_shielded_pool_freezes() {
    let _init_guard = zakura_test::init();

    let frozen = TransactionError::FrozenShieldedPool {
        pool: Sapling,
        freeze_height: Height(1),
    };
    assert_eq!(frozen.mempool_misbehavior_score(), 0);
    assert_eq!(
        frozen.body_verification_class(),
        BodyVerificationClass::Retryable(TransientBodyFailureKind::VerifierUnavailable)
    );
    assert_eq!(BlockError::Transaction(frozen).misbehavior_score(), 0);

    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        let network = Network::Mainnet;
        let (height, tx) = mainnet_transaction(|tx| {
            !tx.is_coinbase() && tx.has_standard_sapling_bundle() && !tx.has_transparent_inputs()
        });
        let freezes = ShieldedPoolFreezes::default().with_configured_height(Sapling, height);
        let verifier = || {
            Verifier::new_for_tests(
                &network,
                service_fn(|_| async { unreachable!("the state service should not be called") }),
            )
            .with_shielded_pool_freezes(freezes)
        };
        let expected = Err(TransactionError::FrozenShieldedPool {
            pool: Sapling,
            freeze_height: height,
        });

        let block = verifier()
            .oneshot(Request::Block {
                transaction_id: tx.unmined_id(),
                transaction: tx.clone().into(),
                known_utxos: Arc::new(HashMap::new()),
                parent_utxos: Arc::default(),
                known_outpoint_hashes: Arc::new(HashSet::new()),
                height,
                time: DateTime::<Utc>::MAX_UTC,
            })
            .await;
        assert_eq!(block.map(|response| response.tx_id()), expected);

        let mempool = verifier()
            .oneshot(Request::Mempool {
                transaction: tx.into(),
                height,
            })
            .await;
        assert_eq!(mempool.map(|response| response.tx_id()), expected);
    });
}

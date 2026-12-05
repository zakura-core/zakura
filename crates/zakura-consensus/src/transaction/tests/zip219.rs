//! Tests of the [ZIP 219] rules that stop new value entering the Sapling pool from NU8.
//!
//! [ZIP 219]: https://zips.z.cash/zip-0219

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use chrono::{DateTime, Utc};
use tower::{service_fn, ServiceExt};

use zakura_chain::{
    amount::{Amount, NegativeAllowed},
    block::Height,
    parameters::Network,
    transaction::{
        arbitrary::{test_transactions, transaction_to_fake_v5},
        Transaction,
    },
};

use crate::{
    error::TransactionError,
    transaction::{check, Request, Verifier},
};

use super::v7::{network, NU8_HEIGHT};

/// The last height before [`NU8_HEIGHT`].
fn before_nu8() -> Height {
    (NU8_HEIGHT - 1).expect("NU8 is not genesis")
}

fn set_sapling_balance(tx: &mut Transaction, zatoshis: i64) {
    *tx.sapling_value_balance_mut()
        .expect("the transaction has Sapling data") =
        Amount::<NegativeAllowed>::try_from(zatoshis).expect("valid test amount");
}

/// Returns a Mainnet v4 transaction with Sapling spends and outputs and no JoinSplits.
fn v4_sapling_transfer() -> Transaction {
    test_transactions(&Network::Mainnet)
        .map(|(_, tx)| tx.as_ref().clone())
        .find(|tx| {
            !tx.is_coinbase()
                && tx.joinsplit_count() == 0
                && tx.sapling_spends_per_anchor().next().is_some()
                && tx.sapling_outputs().next().is_some()
        })
        .expect("test vectors include a v4 Sapling transfer")
}

/// Returns the v4 Sapling transfer with the v5 layout.
///
/// The test vectors have no v5 transaction with both Sapling spends and outputs.
fn v5_sapling_transfer() -> Transaction {
    let tx = transaction_to_fake_v5(&v4_sapling_transfer(), &network(), NU8_HEIGHT);
    assert!(
        tx.sapling_spends_per_anchor().next().is_some() && tx.sapling_outputs().next().is_some(),
        "the conversion keeps the Sapling spends and outputs",
    );
    tx
}

/// Returns the v5 Sapling transfer with the v6 layout.
fn v6_sapling_transfer() -> Transaction {
    let Transaction::V5 {
        network_upgrade,
        lock_time,
        expiry_height,
        inputs,
        outputs,
        sapling_shielded_data,
        orchard_shielded_data,
    } = v5_sapling_transfer()
    else {
        unreachable!("v5_sapling_transfer returns a v5 transaction")
    };

    Transaction::V6 {
        network_upgrade,
        lock_time,
        expiry_height,
        inputs,
        outputs,
        sapling_shielded_data,
        orchard_shielded_data,
        ironwood_shielded_data: None,
    }
}

/// Returns a Mainnet v4 coinbase transaction with Sapling outputs.
fn v4_sapling_coinbase() -> Transaction {
    test_transactions(&Network::Mainnet)
        .map(|(_, tx)| tx.as_ref().clone())
        .find(|tx| tx.is_coinbase() && tx.sapling_outputs().next().is_some())
        .expect("test vectors include a v4 coinbase with Sapling outputs")
}

#[test]
fn sapling_deposits_are_rejected_from_nu8() {
    let _init_guard = zakura_test::init();
    let network = network();

    for mut tx in [
        v4_sapling_transfer(),
        v5_sapling_transfer(),
        v6_sapling_transfer(),
    ] {
        let version = tx.version();

        set_sapling_balance(&mut tx, -1);
        assert_eq!(
            check::disabled_add_to_sapling_pool(&tx, before_nu8(), &network),
            Ok(()),
            "v{version} deposits into Sapling are allowed before NU8",
        );
        assert_eq!(
            check::disabled_add_to_sapling_pool(&tx, NU8_HEIGHT, &network),
            Err(TransactionError::DisabledAddToSaplingPool),
            "v{version} deposits into Sapling are rejected from NU8",
        );

        for balance in [0, 1] {
            set_sapling_balance(&mut tx, balance);
            assert_eq!(
                check::disabled_add_to_sapling_pool(&tx, NU8_HEIGHT, &network),
                Ok(()),
                "v{version} Sapling transfers with balance {balance} are allowed from NU8",
            );
        }
    }
}

#[test]
fn coinbase_sapling_outputs_are_rejected_from_nu8() {
    let _init_guard = zakura_test::init();
    let network = network();

    // A zero balance is what a coinbase paying only zero-valued Sapling outputs has, so
    // only the coinbase rule rejects it.
    let mut coinbase = v4_sapling_coinbase();
    set_sapling_balance(&mut coinbase, 0);

    assert_eq!(
        check::coinbase_has_no_sapling_outputs(&coinbase, before_nu8(), &network),
        Ok(()),
        "coinbase Sapling outputs are allowed before NU8",
    );
    assert_eq!(
        check::coinbase_has_no_sapling_outputs(&coinbase, NU8_HEIGHT, &network),
        Err(TransactionError::CoinbaseHasSaplingOutputs),
        "coinbase Sapling outputs are rejected from NU8",
    );
    assert_eq!(
        check::disabled_add_to_sapling_pool(&coinbase, NU8_HEIGHT, &network),
        Ok(()),
        "zero-valued coinbase Sapling outputs need the coinbase rule",
    );
}

/// The transaction verifier runs both rules before it looks up any state.
///
/// This uses v5 transactions, because ZIP 2003 already rejects v4 transactions from NU7.
#[test]
fn verifier_applies_zip219_from_nu8() {
    let _init_guard = zakura_test::init();
    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        let network = network();

        let mut deposit = v5_sapling_transfer();
        set_sapling_balance(&mut deposit, -1);
        let coinbase = transaction_to_fake_v5(&v4_sapling_coinbase(), &network, NU8_HEIGHT);

        for (tx, expected) in [
            (deposit, TransactionError::DisabledAddToSaplingPool),
            (coinbase, TransactionError::CoinbaseHasSaplingOutputs),
        ] {
            let state_service =
                service_fn(|_| async { unreachable!("State service should not be called") });
            let verifier = Verifier::new_for_tests(&network, state_service);

            let result = verifier
                .oneshot(Request::Block {
                    transaction_id: tx.unmined_id(),
                    transaction: Arc::new(tx).into(),
                    known_utxos: Arc::new(HashMap::new()),
                    parent_utxos: Arc::new(HashMap::new()),
                    known_outpoint_hashes: Arc::new(HashSet::new()),
                    height: NU8_HEIGHT,
                    time: DateTime::<Utc>::MAX_UTC,
                })
                .await;

            assert_eq!(result.map(|response| response.tx_id()), Err(expected));
        }
    });
}

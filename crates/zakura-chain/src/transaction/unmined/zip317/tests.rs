//! ZIP-317 tests.

use super::{
    conventional_actions, conventional_fee, conventional_fee_weight_ratio, mempool_checks,
    unpaid_actions, Amount, Error,
};

use crate::{
    amount::NonNegative,
    block::Height,
    parameters::NetworkUpgrade,
    transaction::{LockTime, Transaction, UnminedTx},
};

#[test]
fn zip317_unpaid_actions_err() {
    let check = mempool_checks(1, Amount::try_from(1).unwrap(), 1);

    assert!(check.is_err());
    assert_eq!(check.err(), Some(Error::UnpaidActions));
}

#[test]
fn zip317_minimum_rate_fee_err() {
    let check = mempool_checks(0, Amount::try_from(1).unwrap(), 1000);

    assert!(check.is_err());
    assert_eq!(check.err(), Some(Error::FeeBelowMinimumRate));
}

#[test]
fn zip317_mempool_checks_ok() {
    assert!(mempool_checks(0, Amount::try_from(100).unwrap(), 1000).is_ok())
}

#[test]
fn zakura_conventional_fee_is_400_per_action() {
    let transaction = UnminedTx::from(Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    });

    assert_eq!(conventional_actions(&transaction.transaction), 2);
    assert_eq!(
        conventional_fee(&transaction.transaction),
        Amount::<NonNegative>::try_from(800).unwrap()
    );
    assert_eq!(
        unpaid_actions(&transaction, Amount::try_from(799).unwrap()),
        1
    );
    assert_eq!(
        unpaid_actions(&transaction, Amount::try_from(800).unwrap()),
        0
    );
    assert_eq!(
        mempool_checks(1, Amount::try_from(799).unwrap(), transaction.size),
        Err(Error::UnpaidActions)
    );
    assert!(mempool_checks(0, Amount::try_from(800).unwrap(), transaction.size).is_ok());
}

#[test]
fn legacy_relay_fee_cannot_exceed_two_action_fee() {
    assert!(mempool_checks(0, Amount::try_from(800).unwrap(), 2_000_000).is_ok());
}

#[test]
fn zip317_weight_ratio_is_uncapped() {
    let transaction = UnminedTx::from(Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    });

    let legacy_conventional_fee = Amount::try_from(10_000).expect("fee is a valid amount");
    assert_eq!(
        conventional_fee_weight_ratio(&transaction, legacy_conventional_fee),
        12.5
    );

    let miner_fee = Amount::try_from(200_000).expect("fee is a valid amount");
    assert_eq!(
        conventional_fee_weight_ratio(&transaction, miner_fee),
        250.0
    );
}

#[test]
fn zip317_counts_ironwood_actions() {
    use proptest::{
        prelude::any,
        strategy::{Strategy, ValueTree},
        test_runner::TestRunner,
    };

    use crate::{
        amount::{Amount, NegativeAllowed},
        at_least_one, ironwood,
        primitives::Halo2Proof,
    };

    let mut runner = TestRunner::default();
    let action = any::<ironwood::AuthorizedAction>()
        .new_tree(&mut runner)
        .expect("test action strategy creates a value")
        .current();
    let ironwood_shielded_data = ironwood::ShieldedData {
        flags: ironwood::Flags::ENABLE_SPENDS | ironwood::Flags::ENABLE_OUTPUTS,
        value_balance: Amount::<NegativeAllowed>::zero(),
        shared_anchor: ironwood::tree::Root::default(),
        proof: Halo2Proof(vec![]),
        actions: at_least_one![action; 3],
        binding_sig: [0u8; 64].into(),
    };
    let transaction = Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: crate::block::Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: Some(ironwood_shielded_data),
    };

    assert_eq!(conventional_actions(&transaction), 3);
    assert_eq!(
        conventional_fee(&transaction),
        Amount::<NonNegative>::try_from(1_200).unwrap()
    );
}

/// A v7 transaction whose only transparent parts are a PQ bundle with `inputs` inputs,
/// each with a `script_len`-byte script, and `outputs` outputs.
fn pq_only_transaction(inputs: usize, script_len: usize, outputs: usize) -> Transaction {
    use crate::{
        transaction::v7::{PqBundle, V7Fields},
        transparent,
    };

    let input = transparent::PqInput {
        outpoint: transparent::OutPoint {
            hash: crate::transaction::Hash([1; 32]),
            index: 0,
        },
        sequence: u32::MAX,
        unlock_script: transparent::Script::new(&vec![0x51; script_len]),
    };
    let output = transparent::PqOutput {
        value: Amount::try_from(1_000).unwrap(),
        lock: transparent::PqLock {
            parameters: transparent::PqParameters::Bonsai,
            commitment: [2; 32],
        },
    };
    Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu7_1,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            pq: Some(PqBundle {
                inputs: vec![input; inputs],
                outputs: vec![output; outputs],
                value_balance: Amount::zero(),
            }),
            ..V7Fields::default()
        }),
    }
}

#[test]
fn zip317_counts_pq_inputs_and_outputs() {
    // Five 42-byte outputs are 210 bytes, which is seven 34-byte standard outputs.
    assert_eq!(conventional_actions(&pq_only_transaction(0, 0, 5)), 7);
    // A PQ input is 42 bytes plus its script with its length prefix: three with 107-byte
    // scripts are 450 bytes, three 150-byte standard inputs, and one more script byte
    // each pushes the total past that.
    assert_eq!(conventional_actions(&pq_only_transaction(3, 107, 0)), 3);
    assert_eq!(conventional_actions(&pq_only_transaction(3, 108, 0)), 4);
}

#[test]
fn pq_inputs_and_outputs_are_transparent() {
    let outputs_only = pq_only_transaction(0, 0, 1);
    assert!(outputs_only.has_transparent_outputs());
    assert!(!outputs_only.has_transparent_inputs());

    let inputs_only = pq_only_transaction(1, 1, 0);
    assert!(inputs_only.has_transparent_inputs());
    assert!(!inputs_only.has_transparent_outputs());

    // A coinbase coin spent into PQ outputs alone is not shielded.
    let network = crate::parameters::Network::Mainnet;
    assert_eq!(
        outputs_only.coinbase_spend_restriction(&network, Height(10)),
        crate::transparent::CoinbaseSpendRestriction::DisallowCoinbaseSpend
    );
}

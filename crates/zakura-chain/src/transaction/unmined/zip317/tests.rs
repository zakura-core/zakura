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

/// A v7 transaction whose only transparent parts are `inputs` PQ inputs, each with a
/// `script_len`-byte script, and `outputs` PQ outputs.
fn pq_only_transaction(inputs: usize, script_len: usize, outputs: usize) -> Transaction {
    use crate::{transaction::v7::V7Fields, transparent};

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
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            pq_inputs: vec![input; inputs],
            pq_outputs: vec![output; outputs],
            ..V7Fields::default()
        }),
    }
}

#[test]
fn legacy_inputs_use_160_bytes_per_action_across_versions() {
    use crate::transparent::{Input, OutPoint, Script};

    // Two 160-byte legacy inputs exactly fill two actions before v7.
    let input = Input::PrevOut {
        outpoint: OutPoint {
            hash: crate::transaction::Hash([1; 32]),
            index: 0,
        },
        sequence: u32::MAX,
        unlock_script: Script::new(&[0x51; 119]),
    };
    let inputs = vec![input; 2];
    let v5 = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: inputs.clone(),
        outputs: vec![],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };
    let mut v7 = pq_only_transaction(0, 0, 0);
    if let Transaction::V7 {
        inputs: legacy_inputs,
        ..
    } = &mut v7
    {
        *legacy_inputs = inputs;
    }
    use crate::parameters::Network;
    let network = Network::new_default_testnet();
    let activation = NetworkUpgrade::Nu8.activation_height(&network).unwrap();
    let mut candidate = UnminedTx::from(v5);
    for (height, expected) in [((activation - 1).unwrap(), 1_200), (activation, 800)] {
        candidate.set_fee_upgrade(NetworkUpgrade::current(&network, height));
        assert_eq!(
            candidate.conventional_fee(),
            Amount::<NonNegative>::try_from(expected).unwrap()
        );
        assert_eq!(
            unpaid_actions(&candidate, Amount::try_from(800).unwrap()),
            u32::from(height < activation)
        );
    }
    // V7 encodes two additional sighash bytes per input, crossing the boundary.
    assert_eq!(conventional_actions(&v7), 3);
}

#[test]
fn zip317_counts_pq_inputs_and_outputs() {
    // Five 42-byte outputs are 210 bytes, which is seven 34-byte standard outputs.
    assert_eq!(conventional_actions(&pq_only_transaction(0, 0, 5)), 7);
    // A PQ input is 42 bytes plus its script with its length prefix: three with 117-byte
    // scripts are 480 bytes, three 160-byte standard inputs, and one more script byte
    // each pushes the total past that.
    assert_eq!(conventional_actions(&pq_only_transaction(3, 117, 0)), 3);
    assert_eq!(conventional_actions(&pq_only_transaction(3, 118, 0)), 4);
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

/// Exact ZIP 317 input/output byte sizes and action boundaries for PQ entries across
/// CompactSize thresholds (252/253, 65,535/65,536), the single-key 7,858-byte spend,
/// and the 40/41 PQ-output threshold beside one single-key input.
///
/// Properties: N-T15, PP-94, PP-95, PP-96.
#[test]
fn zip317_pq_input_and_output_size_vectors() {
    // Each PQ input contributes 36 (outpoint) + 4 (sequence) + 2 (sighashInfo)
    // + CompactSizeLen(L) + L bytes; P2PKH_STANDARD_INPUT_SIZE = 160.
    for (script_len, expected_input_bytes, expected_actions) in [
        (252usize, 295usize, 2u32),
        (253, 298, 2),
        (7_858, 7_903, 50),
        (15_761, 15_806, 99),
        (7_955, 8_000, 50), // 50 * 160 exactly
        (7_956, 8_001, 51), // 50 * 160 + 1 -> 51 actions
        (65_535, 65_580, 410),
        (65_536, 65_583, 410),
    ] {
        let cs_len = if script_len < 253 {
            1
        } else if script_len <= 0xffff {
            3
        } else {
            5
        };
        assert_eq!(42 + cs_len + script_len, expected_input_bytes);
        assert_eq!(
            conventional_actions(&pq_only_transaction(1, script_len, 0)),
            expected_actions,
            "script_len = {script_len}"
        );
    }

    // One 7,858-byte single-key PQ input counts 50 input actions (7,903 bytes).
    // 40 PQ outputs total 1,680 bytes, which take 50 output actions.
    // 41 PQ outputs total 1,722 bytes, which take 51 output actions.
    assert_eq!(conventional_actions(&pq_only_transaction(1, 7_858, 40)), 50);
    assert_eq!(conventional_actions(&pq_only_transaction(1, 7_858, 41)), 51);
}

proptest::proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig { cases: 64, failure_persistence: None, ..Default::default() })]

    /// Differential check: Zakura's ZIP 317 `conventional_actions` matches Common's
    /// `FeeRule` action count (`fee_required / marginal_fee`) for mixed
    /// legacy and PQ inputs and outputs.
    ///
    /// Properties: N-T15, PP-94, PP-95, PP-96.
    #[test]
    fn prop_zip317_conventional_actions_matches_common_fee_rule(
        legacy_in_lens in proptest::collection::vec(0usize..=200, 0..=4),
        legacy_out_lens in proptest::collection::vec(0usize..=64, 0..=4),
        pq_in_lens in proptest::collection::vec(0usize..=8_000, 0..=4),
        n_pq_out in 0usize..=10,
    ) {
        use crate::{
            serialization::ZcashSerialize,
            transaction::{v7::V7Fields, Hash},
            transparent,
        };
        use zcash_primitives::transaction::fees::{
            transparent::InputSize, zip317::FeeRule, FeeRule as _,
        };
        use zcash_protocol::consensus::{BlockHeight, MainNetwork};

        let inputs: Vec<transparent::Input> = legacy_in_lens
            .iter()
            .enumerate()
            .map(|(i, &len)| transparent::Input::PrevOut {
                outpoint: transparent::OutPoint {
                    hash: Hash([0x10 + i as u8; 32]),
                    index: i as u32,
                },
                unlock_script: transparent::Script::new(&vec![0x51; len]),
                sequence: u32::MAX,
            })
            .collect();
        let outputs: Vec<transparent::Output> = legacy_out_lens
            .iter()
            .map(|&len| {
                transparent::Output::new(
                    Amount::try_from(1_000).unwrap(),
                    transparent::Script::new(&vec![0x51; len]),
                )
            })
            .collect();
        let pq_inputs: Vec<transparent::PqInput> = pq_in_lens
            .iter()
            .enumerate()
            .map(|(i, &len)| transparent::PqInput {
                outpoint: transparent::OutPoint {
                    hash: Hash([0x40 + i as u8; 32]),
                    index: i as u32,
                },
                sequence: u32::MAX,
                unlock_script: transparent::Script::new(&vec![0x51; len]),
            })
            .collect();
        let pq_outputs: Vec<transparent::PqOutput> = (0..n_pq_out)
            .map(|i| transparent::PqOutput {
                value: Amount::try_from(1_000).unwrap(),
                lock: transparent::PqLock {
                    parameters: transparent::PqParameters::Bonsai,
                    commitment: [i as u8; 32],
                },
            })
            .collect();

        let input_sizes: Vec<InputSize> = inputs
            .iter()
            .map(|i| InputSize::Known(i.zcash_serialized_size() + 2))
            .chain(pq_inputs.iter().map(|i| {
                InputSize::Known(
                    36 + 4
                        + crate::transaction::v7::SIGHASH_INFO_V0.len()
                        + i.unlock_script.zcash_serialized_size(),
                )
            }))
            .collect();
        let output_sizes: Vec<usize> = outputs
            .iter()
            .map(|o| o.zcash_serialized_size())
            .chain(pq_outputs.iter().map(|_| transparent::PQ_OUTPUT_BYTES))
            .collect();

        let tx = Transaction::V7 {
            network_upgrade: NetworkUpgrade::Nu8,
            lock_time: LockTime::unlocked(),
            expiry_height: Height(1),
            inputs,
            outputs,
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
            v7_fields: Box::new(V7Fields {
                pq_inputs,
                pq_outputs,
                ..V7Fields::default()
            }),
        };

        // The published Common dependency supports the updated divisors via its configurable rule.
        let standard = FeeRule::standard();
        let fee_rule = FeeRule::non_standard(standard.marginal_fee(), standard.grace_actions(), 160, 34).unwrap();
        let common_fee = fee_rule
            .fee_required(
                &MainNetwork,
                BlockHeight::from_u32(1),
                input_sizes,
                output_sizes,
                0,
                0,
                0,
                0,
            )
            .expect("common ZIP 317 fee calculation succeeds");
        let common_actions =
            u32::try_from(u64::from(common_fee) / u64::from(fee_rule.marginal_fee())).unwrap();

        proptest::prop_assert_eq!(conventional_actions(&tx), common_actions);
    }
}

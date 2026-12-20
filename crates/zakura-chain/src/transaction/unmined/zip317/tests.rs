//! ZIP-317 tests.

use super::{
    conventional_actions, conventional_fee, conventional_fee_weight_ratio, mempool_checks,
    unpaid_actions, Amount, Error,
};

use crate::{
    amount::NonNegative,
    block::Height,
    parameters::NetworkUpgrade,
    serialization::ZcashSerialize,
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

fn ironwood_bundle(count: usize) -> crate::ironwood::ShieldedData {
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
    ironwood::ShieldedData::new(
        ironwood::Flags::ENABLE_SPENDS | ironwood::Flags::ENABLE_OUTPUTS,
        Amount::<NegativeAllowed>::zero(),
        ironwood::tree::Root::default(),
        Halo2Proof(vec![]),
        at_least_one![action; count],
        [0u8; 64].into(),
    )
}

#[test]
fn zip317_counts_ironwood_actions() {
    let ironwood_shielded_data = ironwood_bundle(3);
    let transaction = Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: crate::block::Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: Some(ironwood_shielded_data.clone()),
    };

    assert_eq!(conventional_actions(&transaction), 3);
    assert_eq!(
        conventional_fee(&transaction),
        Amount::<NonNegative>::try_from(1_200).unwrap()
    );

    // Add the one PQ action before applying the two-action minimum.
    let mut mixed = pq_only_transaction(1, 755, 0);
    let Transaction::V7 {
        ironwood_shielded_data: data,
        ..
    } = &mut mixed
    else {
        unreachable!()
    };
    *data = Some(Box::new(ironwood_shielded_data));
    assert_eq!(conventional_actions(&mixed), 4);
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
    assert_eq!(conventional_actions(&v5), 2);
    // V7 encodes two additional sighash bytes per input, crossing the boundary.
    assert_eq!(conventional_actions(&v7), 3);
}

#[test]
fn zip317_counts_pq_inputs_and_outputs() {
    // Five 42-byte outputs are 210 bytes, which is seven 34-byte standard outputs.
    assert_eq!(conventional_actions(&pq_only_transaction(0, 0, 5)), 7);
    // Three 1,600-byte inputs with no transparent outputs are billed as 2,400 bytes.
    assert_eq!(conventional_actions(&pq_only_transaction(3, 1_555, 0)), 3);
    assert_eq!(conventional_actions(&pq_only_transaction(3, 1_556, 0)), 4);
}

#[test]
fn shielding_pq_rewards_pays_full_price_for_ironwood() {
    let mut tx = pq_only_transaction(20, 7_858, 0);
    let Transaction::V7 {
        ironwood_shielded_data,
        ..
    } = &mut tx
    else {
        unreachable!()
    };
    *ironwood_shielded_data = Some(Box::new(ironwood_bundle(2)));
    let tx = UnminedTx::from(tx);
    assert_eq!(tx.conventional_actions, 101);
    assert!(tx.size > 158_000);
    for (fee, expected) in [(40_400, Ok(())), (40_399, Err(Error::UnpaidActions))] {
        let fee = Amount::try_from(fee).unwrap();
        assert_eq!(
            mempool_checks(unpaid_actions(&tx, fee), fee, tx.size),
            expected
        );
    }
}

#[test]
fn consolidation_counts_all_transparent_outputs_and_only_discounts_pq_inputs() {
    use crate::transparent::{Input, OutPoint, Output, Script};

    for (outputs, actions) in [(0, 10), (1, 15), (2, 20), (3, 20)] {
        assert_eq!(
            conventional_actions(&pq_only_transaction(2, 7_858, outputs)),
            actions
        );
    }
    let mut tx = pq_only_transaction(20, 7_858, 1);
    let Transaction::V7 {
        inputs, outputs, ..
    } = &mut tx
    else {
        unreachable!()
    };
    inputs.push(Input::PrevOut {
        outpoint: OutPoint {
            hash: crate::transaction::Hash([2; 32]),
            index: 0,
        },
        sequence: u32::MAX,
        unlock_script: Script::new(&[0x51; 117]),
    });
    outputs.push(Output::new(
        Amount::try_from(1_000).unwrap(),
        Script::new(&[0x51; 25]),
    ));
    // One 160-byte legacy input plus 55% of 158,060 PQ bytes.
    assert_eq!(conventional_actions(&tx), 110);
}

#[test]
fn zip317_rounds_once_across_transparent_inputs() {
    use crate::transparent::{Input, OutPoint, Script};

    for (script_len, actions) in [(1_460, 3), (1_461, 4)] {
        let mut tx = pq_only_transaction(1, script_len, 0);
        let Transaction::V7 { inputs, .. } = &mut tx else {
            unreachable!()
        };
        // 179 legacy bytes and 1,505 PQ bytes exactly fill three actions.
        inputs.push(Input::PrevOut {
            outpoint: OutPoint {
                hash: crate::transaction::Hash([2; 32]),
                index: 0,
            },
            sequence: u32::MAX,
            unlock_script: Script::new(&[0x51; 136]),
        });
        assert_eq!(conventional_actions(&tx), actions);
    }

    // 801 + 3,999 bytes fill three discounted actions. Round only after summing.
    for (script_len, actions) in [(3_954, 3), (3_955, 4)] {
        let mut tx = pq_only_transaction(2, 756, 0);
        let Transaction::V7 { v7_fields, .. } = &mut tx else {
            unreachable!()
        };
        v7_fields.pq_inputs[1].unlock_script = Script::new(&vec![0x51; script_len]);
        assert_eq!(conventional_actions(&tx), actions);
    }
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
/// and the 8/9 PQ-output threshold beside one single-key input.
///
/// Properties: N-T15, PP-94, PP-95, PP-96.
#[test]
fn zip317_pq_input_and_output_size_vectors() {
    // Each PQ input contributes 36 (outpoint) + 4 (sequence) + 2 (sighashInfo)
    // + CompactSizeLen(L) + L bytes; 800 bytes per input action.
    for (script_len, expected_input_bytes, expected_actions) in [
        (252usize, 295usize, 2u32),
        (253, 298, 2),
        (7_858, 7_903, 10),
        (15_761, 15_806, 20),
        (7_955, 8_000, 10),
        (7_956, 8_001, 11),
        (65_535, 65_580, 82),
        (65_536, 65_583, 82),
    ] {
        let tx = pq_only_transaction(1, script_len, 0);
        assert_eq!(
            42 + tx.pq_inputs()[0].unlock_script.zcash_serialized_size(),
            expected_input_bytes
        );
        assert_eq!(
            conventional_actions(&tx),
            expected_actions,
            "script_len = {script_len}"
        );
    }

    // Eight outputs occupy 336 bytes. Nine occupy 378 bytes and require 12 actions.
    assert_eq!(conventional_actions(&pq_only_transaction(1, 7_858, 8)), 10);
    assert_eq!(conventional_actions(&pq_only_transaction(1, 7_858, 9)), 12);
}

proptest::proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig { cases: 64, failure_persistence: None, ..Default::default() })]

    /// Check mixed inputs against the weighted byte formula and Common's fee rule
    /// with an adapter for the aggregate PQ size.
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

        // These legacy scripts have one-byte lengths. PQ lengths need one or three bytes.
        let legacy_bytes: usize = legacy_in_lens.iter().map(|len| 43 + len).sum();
        let pq_bytes: usize = pq_in_lens.iter()
            .map(|&len| 42 + if len < 253 { 1 } else { 3 } + len)
            .sum();
        // Independently round up the retained share instead of rounding down the credit.
        let n = pq_inputs.len();
        let m = outputs.len() + pq_outputs.len();
        let pq_bytes = if n >= 2 && n > m {
            (pq_bytes * (n + m)).div_ceil(2 * n)
        } else {
            pq_bytes
        };
        let input_actions = (5 * legacy_bytes + pq_bytes).div_ceil(800);
        let output_bytes = legacy_out_lens.iter().map(|len| 9 + len).sum::<usize>() + 42 * n_pq_out;
        let expected = input_actions.max(output_bytes.div_ceil(34)).max(2);

        // Common's InputSize has no PQ variant. Supply one effective size for all PQ inputs.
        let input_sizes: Vec<InputSize> = inputs
            .iter()
            .map(|i| InputSize::Known(i.zcash_serialized_size() + 2))
            .chain((pq_bytes > 0).then(|| InputSize::Known(pq_bytes.div_ceil(5))))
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

        let actions = conventional_actions(&tx);
        proptest::prop_assert_eq!(actions as usize, expected);
        proptest::prop_assert_eq!(actions, common_actions);
    }
}

/// [`pq_only_transaction`] with `inputs` PQ inputs that share one authorization: the first
/// carries a `script_len`-byte script and every later one an empty script.
fn shared_pq_transaction(inputs: usize, script_len: usize, outputs: usize) -> Transaction {
    let mut tx = pq_only_transaction(inputs, 0, outputs);
    let Transaction::V7 { v7_fields, .. } = &mut tx else {
        unreachable!("`pq_only_transaction` builds a v7 transaction");
    };
    v7_fields.pq_sighash_variant = crate::transparent::PqSighashVariant::Shared;
    v7_fields.pq_inputs[0].unlock_script = crate::transparent::Script::new(&vec![0x51; script_len]);
    tx
}

/// The bytes that the PQ inputs of `tx` occupy: each input's outpoint, sequence number,
/// `sighashInfo` and length-prefixed script.
fn pq_input_bytes(tx: &Transaction) -> usize {
    tx.pq_inputs()
        .iter()
        .map(|input| 36 + 4 + 2 + input.unlock_script.zcash_serialized_size())
        .sum()
}

/// A later shared input is 43 bytes and counts at the legacy weight of 160 bytes per
/// action, while the first input's bytes count at the PQ weight of 800. Apply the
/// consolidation discount to both contributions before rounding to whole actions.
#[test]
fn zip317_counts_shared_pq_inputs_by_their_bytes() {
    const SINGLE_KEY_SCRIPT_BYTES: usize = 7_858;

    let individual = pq_only_transaction(10, SINGLE_KEY_SCRIPT_BYTES, 1);
    assert_eq!(pq_input_bytes(&individual), 79_030);
    assert_eq!(conventional_actions(&individual), 55);

    let shared = shared_pq_transaction(10, SINGLE_KEY_SCRIPT_BYTES, 1);
    assert_eq!(pq_input_bytes(&shared), 8_290);
    // One output leaves nine removals, so 55% of (7,903 + 9 × 43 × 5) bytes count.
    assert_eq!(conventional_actions(&shared), 7);

    let three = shared_pq_transaction(3, SINGLE_KEY_SCRIPT_BYTES, 1);
    assert_eq!(pq_input_bytes(&three), 7_989);
    assert_eq!(conventional_actions(&three), 7);

    let all_removed = shared_pq_transaction(20, SINGLE_KEY_SCRIPT_BYTES, 0);
    assert_eq!(conventional_actions(&all_removed), 8);

    let large = shared_pq_transaction(7_250, SINGLE_KEY_SCRIPT_BYTES, 1);
    assert_eq!(
        pq_input_bytes(&large)
            - pq_input_bytes(&shared_pq_transaction(7_249, SINGLE_KEY_SCRIPT_BYTES, 1)),
        43
    );
    assert_eq!(pq_input_bytes(&large), 319_610);
    assert_eq!(conventional_actions(&large), 980);
}

/// A v7 transaction whose only part is an Ironwood bundle of `actions` actions, each with
/// an opaque payload of `payload_len` bytes.
fn opaque_payload_transaction(actions: usize, payload_len: usize) -> Transaction {
    use proptest::{
        prelude::any,
        strategy::{Strategy, ValueTree},
        test_runner::TestRunner,
    };

    use crate::{
        amount::NegativeAllowed,
        ironwood::{self, OpaquePayloads},
        primitives::Halo2Proof,
    };

    let action = any::<ironwood::AuthorizedAction>()
        .new_tree(&mut TestRunner::default())
        .expect("test action strategy creates a value")
        .current();
    let opaque_payloads = OpaquePayloads::from_payloads(vec![vec![0xd1; payload_len]; actions])
        .expect("the test payloads are valid");
    let bundle = ironwood::ShieldedData::new(
        ironwood::Flags::ENABLE_SPENDS | ironwood::Flags::ENABLE_OUTPUTS,
        Amount::<NegativeAllowed>::zero(),
        ironwood::tree::Root::default(),
        Halo2Proof(vec![]),
        vec![action; actions]
            .try_into()
            .expect("the tests use at least one action"),
        [0u8; 64].into(),
    )
    .with_opaque_payloads(opaque_payloads)
    .expect("there is one payload per action");
    let mut transaction = pq_only_transaction(0, 0, 0);
    let Transaction::V7 {
        network_upgrade,
        ironwood_shielded_data,
        ..
    } = &mut transaction
    else {
        unreachable!("pq_only_transaction builds a v7 transaction")
    };
    *network_upgrade = NetworkUpgrade::Nu9;
    *ironwood_shielded_data = Some(Box::new(bundle));
    transaction
}

/// Each action of the opaque payload variant adds one logical action per started 500 bytes of
/// its payload, to the conventional fee and to the unpaid actions of a transaction that
/// pays only for its actions.
#[test]
fn zip317_counts_payload_chunks() {
    use super::{payload_chunks, MARGINAL_FEE};

    let _init_guard = zakura_test::init();
    for (payload_len, chunks_per_payload) in [
        (0, 0),
        (1, 1),
        (499, 1),
        (500, 1),
        (501, 2),
        (1088, 3),
        (1120, 3),
        (1188, 3),
        (1600, 4),
        (2000, 4),
        (2001, 5),
        (2048, 5),
    ] {
        let transaction = opaque_payload_transaction(3, payload_len);
        let chunks = 3 * chunks_per_payload;
        assert_eq!(payload_chunks(&transaction), chunks, "{payload_len} bytes");
        let payload_len_of_library =
            ::orchard::bundle::opaque_payloads::OpaquePayloadLen::new(payload_len)
                .expect("a valid length");
        assert_eq!(
            zcash_primitives::transaction::fees::zip317::ironwood_logical_actions(
                3,
                Some(payload_len_of_library),
            ),
            3 + chunks,
            "zcash_primitives counts the same logical actions for {payload_len} bytes",
        );
        let actions = 3 + u32::try_from(chunks).expect("few chunks");
        assert_eq!(
            conventional_actions(&transaction),
            actions,
            "{payload_len} bytes"
        );
        assert_eq!(
            conventional_fee(&transaction),
            Amount::<NonNegative>::try_from(u64::from(actions) * MARGINAL_FEE).unwrap(),
            "{payload_len} bytes"
        );

        let unmined = UnminedTx::from(transaction);
        let per_action_fee = Amount::try_from(3 * MARGINAL_FEE).unwrap();
        assert_eq!(
            unpaid_actions(&unmined, per_action_fee),
            actions - 3,
            "{payload_len} bytes"
        );
        assert_eq!(
            unpaid_actions(&unmined, unmined.conventional_fee()),
            0,
            "{payload_len} bytes"
        );
    }

    // The same bundle without opaque payloads adds nothing.
    let mut base = opaque_payload_transaction(3, 1);
    if let Transaction::V7 {
        ironwood_shielded_data: Some(bundle),
        ..
    } = &mut base
    {
        **bundle = ironwood_without_opaque_payloads(bundle);
    }
    assert_eq!(payload_chunks(&base), 0);
    assert_eq!(conventional_actions(&base), 3);
    assert_eq!(
        zcash_primitives::transaction::fees::zip317::ironwood_logical_actions(3, None),
        3
    );
}

/// `bundle` without its opaque payloads.
fn ironwood_without_opaque_payloads(
    bundle: &crate::ironwood::ShieldedData,
) -> crate::ironwood::ShieldedData {
    crate::ironwood::ShieldedData::new(
        bundle.flags,
        bundle.value_balance,
        bundle.shared_anchor,
        bundle.proof.clone(),
        bundle.actions.clone(),
        bundle.binding_sig,
    )
}

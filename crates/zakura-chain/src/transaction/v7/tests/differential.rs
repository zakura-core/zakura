//! Differential tests against `zcash_primitives`: both implementations agree on the
//! encoding, the transaction identifier, the authorizing data commitment, and every
//! signature digest of arbitrary v7 transactions, with and without post-quantum (PQ)
//! inputs.

use proptest::{collection::vec, prelude::*};

use crate::{
    parameters::NetworkUpgrade,
    primitives::zcash_primitives::{
        v7_shielded_sighash_via_librustzcash, v7_transparent_sighash_via_librustzcash,
        PrecomputedTxData,
    },
    serialization::ZcashSerialize,
    transaction::{HashType, Transaction},
    transparent,
};

use super::{
    common_read, decode, encode, native_sighashes, previous_output, sighasher, vector_transaction,
    vectors::TEST_VECTORS,
};

/// An arbitrary v7 transaction with up to three PQ inputs and outputs unless it is a
/// coinbase transaction, an arbitrary output spent by each legacy input, and an
/// arbitrary coin spent by each PQ input.
fn tx_with_previous_outputs() -> impl Strategy<
    Value = (
        Transaction,
        Vec<transparent::Output>,
        Vec<transparent::PqOutput>,
    ),
> {
    (
        Transaction::v7_strategy(),
        vec(any::<transparent::PqInput>(), 0..4),
        vec(any::<transparent::PqOutput>(), 0..4),
    )
        .prop_flat_map(|(mut tx, pq_inputs, pq_outputs)| {
            // A coinbase transaction spends nothing, which `zcash_primitives` checks when
            // decoding.
            if !tx.is_coinbase() {
                let fields = fields_mut(&mut tx);
                fields.pq_inputs = pq_inputs;
                fields.pq_outputs = pq_outputs;
            }
            let count = tx.inputs().len();
            let pq_count = tx.pq_inputs().len();
            (
                Just(tx),
                vec(any::<transparent::Output>(), count),
                vec(any::<transparent::PqOutput>(), pq_count),
            )
        })
}

/// The network upgrade that `tx` names in its header.
fn network_upgrade(tx: &Transaction) -> NetworkUpgrade {
    tx.network_upgrade()
        .expect("v7 transactions name their network upgrade")
}

fn fields_mut(tx: &mut Transaction) -> &mut super::super::V7Fields {
    let Transaction::V7 { v7_fields, .. } = tx else {
        panic!("the transaction is v7");
    };
    v7_fields
}

/// Computes the digest that `label` names with `zcash_primitives`, whose PQ inputs spend
/// `previous_pq_outputs`.
pub(super) fn common_sighash(
    precomputed: &PrecomputedTxData,
    previous_pq_outputs: &[transparent::PqOutput],
    label: &str,
) -> [u8; 32] {
    let parts: Vec<&str> = label.split(' ').collect();
    let digest = match parts[..] {
        ["t", index] => v7_transparent_sighash_via_librustzcash(
            precomputed,
            previous_pq_outputs,
            index.parse().expect("an input index"),
        )
        .expect("the input exists"),
        ["s", bundle_type, "b"] => v7_shielded_sighash_via_librustzcash(
            precomputed,
            previous_pq_outputs,
            bundle_type.parse().expect("a bundle type"),
            None,
        )
        .expect("the binding signature exists"),
        ["s", bundle_type, index] => v7_shielded_sighash_via_librustzcash(
            precomputed,
            previous_pq_outputs,
            bundle_type.parse().expect("a bundle type"),
            Some(index.parse().expect("a spend index")),
        )
        .expect("the spend exists"),
        _ => unreachable!("native_sighashes labels every digest"),
    };
    digest.0
}

/// Returns every signature digest of `tx` as the node computes it: each legacy
/// transparent and shielded digest, labelled as in [`native_sighashes`], then each PQ
/// input's digest, labelled `p <input>`.
pub(super) fn every_native_sighash(
    tx: &Transaction,
    previous_outputs: &[transparent::Output],
    previous_pq_outputs: &[transparent::PqOutput],
) -> Vec<(String, [u8; 32])> {
    let mut digests = native_sighashes(tx, previous_outputs.to_vec(), previous_pq_outputs);
    for index in 0..tx.pq_inputs().len() {
        let digest = tx
            .v7_pq_input_sighash(previous_outputs, previous_pq_outputs, HashType::ALL, index)
            .expect("each PQ input has a digest");
        digests.push((format!("p {index}"), digest.0));
    }
    digests
}

/// Checks that the node's legacy transparent, PQ, and shielded digests of `tx` equal
/// `zcash_primitives`' for the same spent outputs and PQ coins, both with and without
/// a precomputed txid.
fn check_native_matches_common(
    tx: &Transaction,
    previous_outputs: &[transparent::Output],
    previous_pq_outputs: &[transparent::PqOutput],
) -> Result<(), TestCaseError> {
    let precomputed =
        PrecomputedTxData::new(tx, network_upgrade(tx), previous_outputs.to_vec().into()).map_err(
            |error| {
                TestCaseError::fail(format!("zcash_primitives rejects the transaction: {error}"))
            },
        )?;
    for (label, digest) in native_sighashes(tx, previous_outputs.to_vec(), previous_pq_outputs) {
        prop_assert_eq!(
            digest,
            common_sighash(&precomputed, previous_pq_outputs, &label),
            "{}",
            label
        );
    }
    let with_txid = tx
        .sighasher_with_txid(
            network_upgrade(tx),
            Some(tx.hash()),
            previous_outputs.to_vec().into(),
            previous_pq_outputs,
        )
        .map_err(|error| TestCaseError::fail(format!("sighasher_with_txid failed: {error}")))?;
    for (index, (input, previous)) in tx.pq_inputs().iter().zip(previous_pq_outputs).enumerate() {
        prop_assert_eq!(
            with_txid.v7_pq_sighash(input, previous, index),
            precomputed.pq_signature_hash(index, previous_pq_outputs),
            "pq input {}",
            index
        );
    }
    for index in 0..tx.inputs().len() {
        prop_assert_eq!(
            with_txid
                .v7_transparent_sighash(HashType::ALL, index)
                .map(|h| h.0),
            Some(common_sighash(
                &precomputed,
                previous_pq_outputs,
                &format!("t {index}")
            )),
            "with_txid transparent input {}",
            index
        );
    }
    Ok(())
}

/// Descriptions of the PQ coins that differ from `truth`, for the same transaction: the
/// values swapped, coin 0 locked to another commitment, and the coins swapped, which all
/// keep the total that the transparent delta pins, then one value one zatoshi higher.
fn other_coin_stories(
    truth: &[transparent::PqOutput; 2],
) -> Vec<(&'static str, [transparent::PqOutput; 2])> {
    let mut values_swapped = *truth;
    values_swapped[0].value = truth[1].value;
    values_swapped[1].value = truth[0].value;
    let mut relocked = *truth;
    relocked[0].lock.commitment = [0x99; 32];
    let coins_swapped = [truth[1], truth[0]];
    let mut value_changed = *truth;
    value_changed[0].value = (u64::from(truth[0].value) + 1)
        .try_into()
        .expect("the test value is far below the maximum");
    vec![
        ("values swapped", values_swapped),
        ("coin 0 relocked", relocked),
        ("coins swapped", coins_swapped),
        ("one value changed", value_changed),
    ]
}

/// Every signer of a transaction with legacy inputs, Sapling, Orchard and Ironwood
/// bundles, and PQ inputs commits to each spent PQ coin: any other description of the
/// coins changes every digest, and `zcash_primitives` computes the same digests for
/// every description.
#[test]
fn every_signer_commits_to_each_spent_pq_coin() {
    let _init_guard = zakura_test::init();

    // The first frozen ZIP 248 vector has two legacy inputs and every shielded bundle.
    let vector = &TEST_VECTORS[0];
    let mut tx = vector_transaction(&hex::decode(vector.tx).expect("vectors are hex"));
    fields_mut(&mut tx).pq_inputs = vec![
        transparent::PqInput {
            outpoint: transparent::OutPoint {
                hash: crate::transaction::Hash([2; 32]),
                index: 5,
            },
            sequence: 0xffff_fffe,
            unlock_script: transparent::Script::new(&[0x51]),
        },
        transparent::PqInput {
            outpoint: transparent::OutPoint {
                hash: crate::transaction::Hash([3; 32]),
                index: 1,
            },
            sequence: 0,
            unlock_script: transparent::Script::new(&[0xaa, 0xbb]),
        },
    ];
    let tx = decode(&tx.zcash_serialize_to_vec().expect("encodes")).expect("decodes");
    let previous_outputs: Vec<_> = vector
        .amounts
        .iter()
        .zip(vector.script_pubkeys)
        .map(|(value, script)| previous_output(*value, &hex::decode(script).expect("hex")))
        .collect();
    let truth = [(2_000u64, 0x33), (1, 0x44)].map(|(value, commitment)| transparent::PqOutput {
        value: value.try_into().expect("valid"),
        lock: transparent::PqLock {
            parameters: transparent::PqParameters::Bonsai,
            commitment: [commitment; 32],
        },
    });

    let truth_digests = every_native_sighash(&tx, &previous_outputs, &truth);
    // 2 legacy inputs, 3 signatures in each of 3 shielded bundles, and 2 PQ inputs.
    assert_eq!(truth_digests.len(), 13);
    let stories = other_coin_stories(&truth);
    for (story, coins) in &stories {
        let digests = every_native_sighash(&tx, &previous_outputs, coins);
        for ((label, truth_digest), (_, digest)) in truth_digests.iter().zip(&digests) {
            assert_ne!(
                truth_digest, digest,
                "{label} does not commit to the PQ coins: {story}"
            );
        }
    }

    for coins in std::iter::once(&truth).chain(stories.iter().map(|(_, coins)| coins)) {
        check_native_matches_common(&tx, &previous_outputs, coins).expect("the digests agree");
    }
}

proptest! {
    // Each case parses the transaction with both implementations and hashes every
    // signature, so fewer cases than the default keep the test fast.
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn v7_matches_zcash_primitives(
        (tx, previous_outputs, previous_pq_outputs) in tx_with_previous_outputs(),
    ) {
        let _init_guard = zakura_test::init();

        let bytes = encode(&tx);
        prop_assert_eq!(tx.zcash_serialized_size(), bytes.len());
        prop_assert_eq!(&decode(&bytes).expect("an encoded v7 transaction decodes"), &tx);

        let common = common_read(&bytes).expect("zcash_primitives decodes the encoding");
        let mut common_bytes = Vec::new();
        common.write(&mut common_bytes).expect("writing to a Vec cannot fail");
        prop_assert_eq!(&common_bytes, &bytes);

        let native_rules = tx.check_v7_transaction_rules(network_upgrade(&tx));
        let common_rules = common.check_v7_transaction_rules();
        match (native_rules, common_rules) {
            (Ok(()), Ok(())) => {}
            (Err(crate::transaction::v7::RuleCheckError::Rule(a)), Err(b)) => {
                prop_assert_eq!(a, b);
            }
            (native, common) => {
                prop_assert!(
                    false,
                    "v7 rule mismatch: native={:?}, common={:?}",
                    native,
                    common
                );
            }
        }

        prop_assert_eq!(tx.hash().0, *common.txid().as_ref());
        let common_auth: [u8; 32] = common
            .auth_commitment()
            .as_bytes()
            .try_into()
            .expect("the commitment is 32 bytes");
        prop_assert_eq!(tx.auth_digest().expect("v7 has an auth digest").0, common_auth);

        check_native_matches_common(&tx, &previous_outputs, &previous_pq_outputs)?;

        // Variant 0 signs SIGHASH_ALL only.
        let hasher = sighasher(&tx, previous_outputs, &previous_pq_outputs);
        for hash_type in [
            HashType::NONE,
            HashType::SINGLE,
            HashType::ALL_ANYONECANPAY,
            HashType::NONE_ANYONECANPAY,
            HashType::SINGLE_ANYONECANPAY,
        ] {
            for index in 0..tx.inputs().len() {
                prop_assert_eq!(hasher.v7_transparent_sighash(hash_type, index), None);
            }
        }
        prop_assert_eq!(hasher.v7_transparent_sighash(HashType::ALL, tx.inputs().len()), None);
    }

    /// Spent outputs or PQ coins that do not match the inputs give no signature digests.
    #[test]
    fn v7_sighashes_need_one_spent_output_per_input(
        (tx, mut previous_outputs, mut previous_pq_outputs) in tx_with_previous_outputs(),
        extra in any::<transparent::Output>(),
        extra_pq in any::<transparent::PqOutput>(),
        pq_mismatch in any::<bool>(),
    ) {
        let _init_guard = zakura_test::init();

        if pq_mismatch {
            if previous_pq_outputs.pop().is_none() {
                previous_pq_outputs.push(extra_pq);
            }
        } else {
            previous_outputs.push(extra);
        }
        let hasher = super::super::V7SighashCache::new_with_txid(
            &tx,
            None,
            &previous_outputs,
            &previous_pq_outputs,
        )
        .expect("the transaction is v7");
        prop_assert_eq!(hasher.transparent(HashType::ALL, 0), None);
        for bundle in [
            super::ShieldedBundle::Sapling,
            super::ShieldedBundle::Orchard,
            super::ShieldedBundle::Ironwood,
        ] {
            prop_assert_eq!(hasher.shielded(bundle), None);
        }
    }
}

#[test]
fn native_v7_rules_match_librustzcash_across_non_shielded_cases() {
    use crate::{
        amount::{Amount, MAX_MONEY},
        block::Height,
        transaction::{
            v7::{RuleCheckError, V7Fields, ValueDeltas},
            Hash, LockTime,
        },
    };

    let _init_guard = zakura_test::init();

    let outpoint = |tag: u8| transparent::OutPoint {
        hash: Hash([tag; 32]),
        index: 0,
    };
    let input = |tag: u8| transparent::Input::PrevOut {
        outpoint: outpoint(tag),
        unlock_script: transparent::Script::new(&[]),
        sequence: u32::MAX,
    };
    let output = |value: u64| transparent::Output {
        value: Amount::try_from(value).expect("valid"),
        lock_script: transparent::Script::new(&[0x51]),
    };
    let base_tx = || Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        inputs: vec![input(1)],
        outputs: vec![output(90_000)],
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1_000),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas {
                transparent: 10_000i64.try_into().expect("valid"),
                fee: (-10_000i64).try_into().expect("valid"),
                ..ValueDeltas::default()
            },
            coinbase: None,
            pq_inputs: Vec::new(),
            pq_outputs: Vec::new(),
            ..V7Fields::default()
        }),
    };

    let mut cases: Vec<(&str, Transaction, NetworkUpgrade)> =
        vec![("valid", base_tx(), NetworkUpgrade::Nu8)];

    // FeePositive
    let mut tx = base_tx();
    fields_mut(&mut tx).value_deltas.fee = 1i64.try_into().unwrap();
    cases.push(("fee positive", tx, NetworkUpgrade::Nu8));

    // NsmDeltaPositive
    let mut tx = base_tx();
    fields_mut(&mut tx).value_deltas.nsm = 1i64.try_into().unwrap();
    cases.push(("nsm positive", tx, NetworkUpgrade::Nu8));

    // PqInputScriptTooLarge
    let mut tx = base_tx();
    fields_mut(&mut tx).pq_inputs.push(transparent::PqInput {
        outpoint: outpoint(2),
        sequence: u32::MAX,
        unlock_script: transparent::Script::new(&vec![
            0x51;
            zcash_script::pq::MAX_INPUT_SCRIPT_BYTES + 1
        ]),
    });
    cases.push(("pq script too large", tx, NetworkUpgrade::Nu8));

    // NullPrevout
    let mut tx = base_tx();
    if let Transaction::V7 { inputs, .. } = &mut tx {
        inputs[0] = transparent::Input::PrevOut {
            outpoint: transparent::OutPoint {
                hash: Hash([0; 32]),
                index: u32::MAX,
            },
            unlock_script: transparent::Script::new(&[]),
            sequence: u32::MAX,
        };
    }
    cases.push(("null prevout", tx, NetworkUpgrade::Nu8));

    // DuplicatePrevout (2 inputs and 3 inputs across legacy + PQ)
    let mut tx = base_tx();
    fields_mut(&mut tx).pq_inputs.push(transparent::PqInput {
        outpoint: outpoint(1),
        sequence: u32::MAX,
        unlock_script: transparent::Script::new(&[0x51]),
    });
    cases.push(("dup prevout 2", tx, NetworkUpgrade::Nu8));

    let mut tx = base_tx();
    if let Transaction::V7 { inputs, .. } = &mut tx {
        inputs.push(input(2));
    }
    fields_mut(&mut tx).pq_inputs.push(transparent::PqInput {
        outpoint: outpoint(2),
        sequence: u32::MAX,
        unlock_script: transparent::Script::new(&[0x51]),
    });
    cases.push(("dup prevout 3", tx, NetworkUpgrade::Nu8));

    // TransparentOutputTotalTooLarge
    let mut tx = base_tx();
    if let Transaction::V7 { outputs, .. } = &mut tx {
        // Safe cast: `MAX_MONEY` is positive and fits in `u64`.
        outputs.push(output(MAX_MONEY as u64));
    }
    cases.push(("output total > MAX_MONEY", tx, NetworkUpgrade::Nu8));

    // TransparentDeltaMismatch
    let mut tx = base_tx();
    fields_mut(&mut tx).value_deltas.transparent = (-90_001i64).try_into().unwrap();
    cases.push((
        "transparent delta below -output_total",
        tx,
        NetworkUpgrade::Nu8,
    ));

    // NoInputs
    let mut tx = base_tx();
    if let Transaction::V7 { inputs, .. } = &mut tx {
        inputs.clear();
    }
    fields_mut(&mut tx).value_deltas.transparent = (-90_000i64).try_into().unwrap();
    fields_mut(&mut tx).value_deltas.fee = 0i64.try_into().unwrap();
    cases.push(("no inputs", tx, NetworkUpgrade::Nu8));

    // NoOutputs
    let mut tx = base_tx();
    if let Transaction::V7 { outputs, .. } = &mut tx {
        outputs.clear();
    }
    cases.push(("no outputs", tx, NetworkUpgrade::Nu8));

    // Unbalanced
    let mut tx = base_tx();
    fields_mut(&mut tx).value_deltas.transparent = 20_000i64.try_into().unwrap();
    cases.push(("unbalanced", tx, NetworkUpgrade::Nu8));

    // Unrepresentable: expiry > 499_999_999 and wrong branch
    let mut tx = base_tx();
    if let Transaction::V7 { expiry_height, .. } = &mut tx {
        *expiry_height = Height(500_000_000);
    }
    cases.push(("expiry out of range", tx, NetworkUpgrade::Nu8));
    cases.push(("wrong branch", base_tx(), NetworkUpgrade::Nu7));

    for (label, tx, nu) in cases {
        let native = tx.check_v7_transaction_rules(nu);
        let reference = tx
            .to_librustzcash_data(nu)
            .map_err(RuleCheckError::Unrepresentable)
            .and_then(|data| {
                data.check_v7_transaction_rules()
                    .map_err(RuleCheckError::Rule)
            });
        match (native, reference) {
            (Ok(()), Ok(())) => {}
            (Err(RuleCheckError::Rule(a)), Err(RuleCheckError::Rule(b))) => {
                assert_eq!(a, b, "{label}");
            }
            (Err(RuleCheckError::Unrepresentable(_)), Err(RuleCheckError::Unrepresentable(_))) => {}
            (native, reference) => {
                panic!("{label}: native={native:?} != reference={reference:?}");
            }
        }
    }
}

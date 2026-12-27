//! Block production and verbose RPC output for [ZIP 248] v7 transactions.
//!
//! [ZIP 248]: https://zips.z.cash/zip-0248

use proptest::{
    prelude::any,
    strategy::{Strategy, ValueTree},
    test_runner::TestRunner,
};
use zakura_chain::{
    at_least_one,
    block::Height,
    ironwood::{self, tree},
    parameters::NetworkUpgrade,
    primitives::Halo2Proof,
    transaction::{
        v7::{
            CoinbaseBundle, LockboxDeposit, LockboxId, MinerPoll, MinerSignal, V7Fields,
            ValueDeltas,
        },
        LockTime,
    },
    transparent::{self, Input, OutPoint, Output, PqInput, PqLock, PqOutput, PqParameters},
};

use super::*;

#[test]
fn coinbase_is_v7_from_nu8_unless_it_pays_a_lockbox_disbursement() {
    assert_eq!(coinbase_version(BranchId::Nu7, false), TxVersion::V6);
    assert_eq!(coinbase_version(BranchId::Nu8, false), TxVersion::V7);
    assert_eq!(coinbase_version(BranchId::Nu8, true), TxVersion::V6);
}

fn amount(zatoshis: i64) -> Amount<NegativeAllowed> {
    zatoshis.try_into().expect("valid amount")
}

fn v7(
    inputs: Vec<Input>,
    outputs: Vec<Output>,
    ironwood_shielded_data: Option<ironwood::ShieldedData>,
    v7_fields: V7Fields,
) -> Arc<Transaction> {
    Arc::new(Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1_000),
        inputs,
        outputs,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: ironwood_shielded_data
            .map(Box::new)
            .map(zakura_chain::transaction::v7::PoolBundle::Standard),
        v7_fields: Box::new(v7_fields),
    })
}

fn output(zatoshis: i64) -> Output {
    Output {
        value: zatoshis.try_into().expect("valid amount"),
        lock_script: transparent::Script::new(&[0x51]),
    }
}

/// The verbose output of `tx` as a mined transaction.
fn transaction_json(tx: Arc<Transaction>) -> serde_json::Value {
    transaction_json_at(tx, &Network::Mainnet, Height(1_000))
}

fn nu9_network() -> Network {
    Network::new_regtest(
        zakura_chain::parameters::testnet::ConfiguredActivationHeights {
            nu8: Some(1),
            nu9: Some(1_000),
            ..Default::default()
        }
        .into(),
    )
}

fn transaction_json_at(
    tx: Arc<Transaction>,
    network: &Network,
    height: Height,
) -> serde_json::Value {
    let object = TransactionObject::from_transaction(
        tx.clone(),
        Some(height),
        Some(1),
        network,
        None,
        None,
        Some(true),
        tx.hash(),
    );
    serde_json::to_value(object).expect("the transaction object serializes")
}

/// A v7 transfer lists its value pool deltas, including its stated fee, and has no
/// coinbase bundle.
#[test]
fn v7_transparent_transaction_object() {
    let _init_guard = zakura_test::init();
    let tx = v7(
        vec![Input::PrevOut {
            outpoint: OutPoint {
                hash: transaction::Hash([1; 32]),
                index: 0,
            },
            unlock_script: transparent::Script::new(&[0x51]),
            sequence: u32::MAX,
        }],
        vec![output(90_000)],
        None,
        V7Fields {
            value_deltas: ValueDeltas {
                transparent: amount(10_000),
                fee: amount(-10_000),
                ..ValueDeltas::default()
            },
            coinbase: None,
            pq_inputs: Vec::new(),
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs: Vec::new(),
        },
    );

    let json = transaction_json(tx);
    assert_eq!(json["version"], 7);
    assert_eq!(json["versiongroupid"], "8787a320");
    assert!(json.get("coinbase").is_none());
    insta::assert_json_snapshot!("v7_transparent_transaction", json);
}

/// A v7 coinbase has no coinbase input: its height, issuance, and miner data appear in
/// its coinbase bundle instead, and its deltas show what it releases.
#[test]
fn v7_coinbase_transaction_object() {
    let _init_guard = zakura_test::init();
    let poll = MinerPoll::new(
        vec![
            MinerSignal {
                signal_code: 1,
                level_of_support: 2,
            },
            MinerSignal {
                signal_code: 3,
                level_of_support: 0,
            },
        ],
        [0xab; 16],
    )
    .expect("the signal codes ascend");
    let coinbase = CoinbaseBundle::new(
        Height(1_000),
        625_000_000.try_into().expect("valid"),
        vec![LockboxDeposit {
            lockbox_id: LockboxId::DEFERRED_POOL,
            value: 75_000_000.try_into().expect("valid"),
        }],
        "🌸: pool".as_bytes().to_vec(),
        Some(poll),
    )
    .expect("the coinbase fields are in range");
    let tx = v7(
        Vec::new(),
        vec![output(550_004_000)],
        None,
        V7Fields {
            value_deltas: ValueDeltas {
                transparent: amount(-550_004_000),
                coinbase: amount(549_994_000),
                fee: amount(10_000),
                ..ValueDeltas::default()
            },
            coinbase: Some(coinbase),
            pq_inputs: Vec::new(),
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs: Vec::new(),
        },
    );

    let json = transaction_json(tx);
    assert_eq!(json["vin"], serde_json::json!([]));
    assert_eq!(json["coinbase"]["blockHeight"], 1_000);
    insta::assert_json_snapshot!("v7_coinbase_transaction", json);
}

/// A v7 transaction's shielded bundles appear as in earlier versions, and their
/// balancing values also appear among its value pool deltas.
#[test]
fn v7_shielded_transaction_object() {
    let _init_guard = zakura_test::init();
    let action = any::<ironwood::Action>()
        .new_tree(&mut TestRunner::deterministic())
        .expect("the action strategy creates a value")
        .current();
    let ironwood = ironwood::ShieldedData::new(
        ironwood::Flags::ENABLE_SPENDS | ironwood::Flags::ENABLE_OUTPUTS,
        amount(15_000),
        tree::Root::default(),
        Halo2Proof(vec![1; ::orchard::Proof::expected_proof_size(1)]),
        at_least_one![ironwood::AuthorizedAction {
            action,
            spend_auth_sig: [7u8; 64].into(),
        }],
        [9u8; 64].into(),
    );
    let tx = v7(
        Vec::new(),
        Vec::new(),
        Some(ironwood),
        V7Fields {
            value_deltas: ValueDeltas {
                fee: amount(-15_000),
                ..ValueDeltas::default()
            },
            coinbase: None,
            pq_inputs: Vec::new(),
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs: Vec::new(),
        },
    );

    let mut json = transaction_json(tx);
    assert_eq!(json["ironwood"]["valueBalanceZat"], 15_000);
    // The txid and auth digest commit to these bulk bytes.
    json["hex"] = "[elided]".into();
    json["ironwood"]["proof"] = "[elided]".into();
    insta::assert_json_snapshot!("v7_shielded_transaction", json);
}

/// In the opaque payload variant of the Ironwood bundle, each action shows its opaque payload
/// as one hex string. Actions of variant 0 have no such key.
#[test]
fn v7_opaque_payload_transaction_object() {
    let _init_guard = zakura_test::init();
    let mut runner = TestRunner::deterministic();
    let mut action = || ironwood::AuthorizedAction {
        action: any::<ironwood::Action>()
            .new_tree(&mut runner)
            .expect("the action strategy creates a value")
            .current(),
        spend_auth_sig: [7u8; 64].into(),
    };
    let ironwood = ironwood::ShieldedData::new(
        ironwood::Flags::ENABLE_SPENDS | ironwood::Flags::ENABLE_OUTPUTS,
        amount(15_000),
        tree::Root::default(),
        Halo2Proof(vec![1; ::orchard::Proof::expected_proof_size(2)]),
        at_least_one![action(), action()],
        [9u8; 64].into(),
    );
    let payloads = ironwood::OpaquePayloads::from_payloads([[0xca; 1600], [0xde; 1600]])
        .expect("the payloads have one valid length");
    let ironwood = ironwood
        .with_opaque_payloads(payloads)
        .expect("there is one payload per action");
    let mut tx = v7(
        Vec::new(),
        Vec::new(),
        Some(ironwood),
        V7Fields {
            value_deltas: ValueDeltas {
                fee: amount(-15_000),
                ..ValueDeltas::default()
            },
            coinbase: None,
            pq_inputs: Vec::new(),
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs: Vec::new(),
        },
    );
    if let Transaction::V7 {
        network_upgrade, ..
    } = Arc::make_mut(&mut tx)
    {
        *network_upgrade = NetworkUpgrade::Nu9;
    }

    let network = nu9_network();
    // A rollback or a dropped side chain can leave the RPC without a current
    // height. The payloads still belong to the transaction it already fetched.
    for block_hash in [None, Some(zakura_chain::block::Hash([2; 32]))] {
        let object = TransactionObject::from_transaction(
            tx.clone(),
            None,
            None,
            &network,
            None,
            block_hash,
            Some(false),
            tx.hash(),
        );
        let json = serde_json::to_value(object).expect("the response serializes");
        if block_hash.is_some() {
            assert_eq!(json["height"], -1);
        } else {
            assert!(json.get("height").is_none());
        }
        assert_eq!(
            json["ironwood"]["actions"][0]["opaquePayload"],
            "ca".repeat(1600)
        );
        assert_eq!(
            json["ironwood"]["actions"][1]["opaquePayload"],
            "de".repeat(1600)
        );
    }
    let before_activation = transaction_json_at(tx.clone(), &network, Height(999));
    assert_eq!(
        before_activation["ironwood"]["actions"][0]["opaquePayload"],
        "ca".repeat(1600)
    );
    let mut json = transaction_json_at(tx, &network, Height(1_000));
    let actions = &json["ironwood"]["actions"];
    assert_eq!(actions[0]["opaquePayload"], "ca".repeat(1600));
    assert_eq!(actions[1]["opaquePayload"], "de".repeat(1600));
    let object: TransactionObject =
        serde_json::from_value(json.clone()).expect("the transaction object deserializes");
    let ironwood = object.ironwood().as_ref().expect("the bundle is shown");
    assert_eq!(
        ironwood.actions()[0].opaque_payload(),
        Some(&[0xca; 1600][..])
    );
    assert_eq!(
        ironwood.actions()[1].opaque_payload(),
        Some(&[0xde; 1600][..])
    );

    // The txid and auth digest commit to these bulk bytes.
    json["hex"] = "[elided]".into();
    json["ironwood"]["proof"] = "[elided]".into();
    insta::assert_json_snapshot!("v7_opaque_payload_transaction", json);
}

/// Verbose output distinguishes an absent opaque payload from a zero-filled payload.
#[test]
fn v7_ironwood_distinguishes_zero_and_absent_opaque_payloads() {
    let _init_guard = zakura_test::init();
    let action = any::<ironwood::Action>()
        .new_tree(&mut TestRunner::deterministic())
        .expect("the action strategy creates a value")
        .current();
    let ironwood = ironwood::ShieldedData::new(
        ironwood::Flags::ENABLE_OUTPUTS,
        amount(0),
        tree::Root::default(),
        Halo2Proof(vec![1; ::orchard::Proof::expected_proof_size(1)]),
        at_least_one![ironwood::AuthorizedAction {
            action,
            spend_auth_sig: [7u8; 64].into(),
        }],
        [9u8; 64].into(),
    );
    let verbose = |bundle| {
        let mut tx = v7(
            Vec::new(),
            vec![output(1)],
            Some(bundle),
            V7Fields::default(),
        );
        if let Transaction::V7 {
            network_upgrade, ..
        } = Arc::make_mut(&mut tx)
        {
            *network_upgrade = NetworkUpgrade::Nu9;
        }
        transaction_json_at(tx, &nu9_network(), Height(1_000))
    };
    let json = verbose(ironwood.clone());
    let action = json["ironwood"]["actions"][0]
        .as_object()
        .expect("the action is an object");
    assert!(!action.contains_key("opaquePayload"), "{action:?}");

    let zero =
        ironwood::OpaquePayloads::from_payloads([[0; 1600]]).expect("one zero-filled payload");
    let json = verbose(
        ironwood
            .with_opaque_payloads(zero)
            .expect("one payload per action"),
    );
    assert_eq!(
        json["ironwood"]["actions"][0]["opaquePayload"],
        "00".repeat(1600)
    );
    let object: TransactionObject = serde_json::from_value(json).expect("valid verbose output");
    let bundle = object.ironwood().as_ref().expect("Ironwood bundle");
    assert_eq!(
        bundle.actions()[0].opaque_payload(),
        Some([0; 1600].as_slice())
    );
}

fn pq_output(zatoshis: i64, commitment: u8) -> PqOutput {
    PqOutput {
        value: zatoshis.try_into().expect("valid amount"),
        lock: PqLock {
            parameters: PqParameters::Bonsai,
            commitment: [commitment; transparent::PQ_COMMITMENT_BYTES],
        },
    }
}

/// A v7 transaction lists its post-quantum (PQ) inputs in `pqvin` and its PQ outputs in
/// `pqvout`. PQ output `j` has the output index `k + j`, where `k` is the number of
/// legacy outputs, because that is its outpoint index.
#[test]
fn v7_pq_transaction_object() {
    let _init_guard = zakura_test::init();
    let tx = v7(
        vec![Input::PrevOut {
            outpoint: OutPoint {
                hash: transaction::Hash([1; 32]),
                index: 0,
            },
            unlock_script: transparent::Script::new(&[0x51]),
            sequence: u32::MAX,
        }],
        vec![output(40_000), output(30_000)],
        None,
        V7Fields {
            value_deltas: ValueDeltas {
                transparent: amount(10_000),
                fee: amount(-10_000),
                ..ValueDeltas::default()
            },
            coinbase: None,
            pq_inputs: vec![PqInput {
                outpoint: OutPoint {
                    hash: transaction::Hash([2; 32]),
                    index: 3,
                },
                sequence: 7,
                unlock_script: transparent::Script::new(&[0x05, 1, 2, 3, 4, 5]),
            }],
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs: vec![pq_output(20_000, 0xaa), pq_output(10_000, 0xbb)],
        },
    );

    let json = transaction_json(tx);
    assert_eq!(json["vin"].as_array().map(Vec::len), Some(1));
    assert_eq!(json["vout"].as_array().map(Vec::len), Some(2));
    assert_eq!(
        json["pqvin"],
        serde_json::json!([{
            "txid": transaction::Hash([2; 32]).encode_hex::<String>(),
            "vout": 3,
            "scriptSig": { "hex": "050102030405" },
            "sequence": 7,
            "sighashVariant": "individual",
        }])
    );
    assert_eq!(json["pqvout"][0]["n"], 2);
    assert_eq!(json["pqvout"][1]["n"], 3);
    assert_eq!(
        json["pqvout"][0],
        serde_json::json!({
            "value": 0.0002,
            "valueZat": 20_000,
            "n": 2,
            "parameterSet": "bonsai",
            "format": 0,
            "scheme": 1,
            "commitment": "aa".repeat(transparent::PQ_COMMITMENT_BYTES),
        })
    );
    insta::assert_json_snapshot!("v7_pq_transaction", json);
}

/// Each PQ input of a transaction whose PQ inputs share one authorization shows the
/// shared variant, the later inputs with their empty scripts.
#[test]
fn shared_pq_inputs_show_the_shared_variant() {
    let _init_guard = zakura_test::init();
    let input = |index, script: &[u8]| PqInput {
        outpoint: OutPoint {
            hash: transaction::Hash([2; 32]),
            index,
        },
        sequence: 7,
        unlock_script: transparent::Script::new(script),
    };
    let tx = v7(
        Vec::new(),
        Vec::new(),
        None,
        V7Fields {
            value_deltas: ValueDeltas {
                transparent: amount(10_000),
                fee: amount(-10_000),
                ..ValueDeltas::default()
            },
            coinbase: None,
            pq_inputs: vec![input(0, &[0x05, 1, 2, 3, 4, 5]), input(1, &[])],
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Shared,
            pq_outputs: vec![pq_output(20_000, 0xaa)],
        },
    );

    let json = transaction_json(tx);
    assert_eq!(json["pqvin"][0]["sighashVariant"], "shared");
    assert_eq!(json["pqvin"][1]["sighashVariant"], "shared");
    assert_eq!(json["pqvin"][1]["scriptSig"]["hex"], "");
}

/// A `pqvin` entry from a node that predates `sighashVariant` still parses, as an
/// individually authorized input.
#[test]
fn a_pq_input_without_a_sighash_variant_parses_as_individual() {
    let input: super::PqInput = serde_json::from_value(serde_json::json!({
        "txid": transaction::Hash([2; 32]).encode_hex::<String>(),
        "vout": 3,
        "scriptSig": { "hex": "050102030405" },
        "sequence": 7,
    }))
    .expect("the field is optional");
    assert_eq!(input.sighash_variant(), PqSighashVariant::Individual);
    assert_eq!(input.vout(), 3);
}

/// A `pqvin` entry whose `sighashVariant` names a variant this client does not know
/// parses, as an unknown variant, so a client keeps reading a later node's output.
#[test]
fn a_pq_input_with_an_unrecognised_sighash_variant_parses_as_unknown() {
    let input: super::PqInput = serde_json::from_value(serde_json::json!({
        "txid": transaction::Hash([2; 32]).encode_hex::<String>(),
        "vout": 3,
        "scriptSig": { "hex": "050102030405" },
        "sighashVariant": "a later variant",
        "sequence": 7,
    }))
    .expect("an unrecognised variant name is not an error");
    assert_eq!(input.sighash_variant(), PqSighashVariant::Unknown);
}

/// A transaction without PQ inputs or outputs has no `pqvin` or `pqvout` field, so its
/// verbose output is unchanged.
#[test]
fn transaction_without_pq_omits_pq_fields() {
    let _init_guard = zakura_test::init();
    let tx = v7(Vec::new(), vec![output(90_000)], None, V7Fields::default());

    let json = transaction_json(tx);
    assert!(json.get("pqvin").is_none());
    assert!(json.get("pqvout").is_none());
}

#[test]
fn recovery_deltas_identify_the_selected_variants() {
    use zakura_chain::serialization::ZcashDeserialize;
    for (bytes, expected) in [
        (
            include_bytes!(
                "../../../../../zakura-chain/src/transaction/v7/tests/sapling-recovery.bin"
            )
            .as_slice(),
            vec![(2, 3), (4, 3), (5, 0)],
        ),
        (
            include_bytes!(
                "../../../../../zakura-chain/src/transaction/v7/tests/orchard-recovery.bin"
            )
            .as_slice(),
            vec![(3, 3), (4, 3), (5, 0)],
        ),
        (
            include_bytes!(
                "../../../../../zakura-chain/src/transaction/v7/tests/ironwood-joinsplit-2x2.bin"
            )
            .as_slice(),
            vec![(4, 3), (5, 0)],
        ),
        (
            include_bytes!(
                "../../../../../zakura-chain/src/transaction/v7/tests/ironwood-joinsplit-5x5.bin"
            )
            .as_slice(),
            vec![(4, 3), (5, 0)],
        ),
        (
            include_bytes!("../../../../../zakura-chain/src/transaction/v7/tests/key-switch.bin")
                .as_slice(),
            vec![(3, 4), (4, 4), (5, 0)],
        ),
        (
            include_bytes!(
                "../../../../../zakura-chain/src/transaction/v7/tests/bonsai-payment.bin"
            )
            .as_slice(),
            vec![(4, 4), (5, 0)],
        ),
    ] {
        let tx = Transaction::zcash_deserialize(bytes).unwrap();
        let json = transaction_json_at(Arc::new(tx), &nu9_network(), Height(1000));
        let actual: Vec<_> = json["valuePoolDeltas"]
            .as_array()
            .unwrap()
            .iter()
            .map(|delta| {
                (
                    delta["bundleType"].as_u64().unwrap(),
                    delta["bundleVariant"].as_u64().unwrap(),
                )
            })
            .collect();
        assert_eq!(actual, expected);
    }
}

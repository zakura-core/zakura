//! The post-quantum (PQ) transparent bundle, type 7: it decodes only with the `pq`
//! feature, mirrors the transparent bundle's encoding, and its outputs join the one UTXO
//! set after the transaction's legacy outputs.

use super::{compact_size, transparent_envelope, Envelope, OUTPOINT};

/// The PQ bundle's type.
const PQ: u64 = 7;

/// The PQ effecting payload of `inputs` (outpoint, sequence) and `outputs` (value,
/// format, scheme, commitment).
fn pq_effects(inputs: &[([u8; 36], u32)], outputs: &[(u64, u8, u8, [u8; 32])]) -> Vec<u8> {
    let mut payload = compact_size(super::usize_to_u64(inputs.len()));
    for (outpoint, sequence) in inputs {
        payload.extend_from_slice(outpoint);
        payload.extend_from_slice(&sequence.to_le_bytes());
    }
    payload.extend(compact_size(super::usize_to_u64(outputs.len())));
    for (value, format, scheme, commitment) in outputs {
        payload.extend_from_slice(&value.to_le_bytes());
        payload.extend_from_slice(&[*format, *scheme]);
        payload.extend_from_slice(commitment);
    }
    payload
}

/// The PQ authorizing payload of `count` inputs, each with a three-byte script.
fn pq_auth(count: usize) -> Vec<u8> {
    let mut payload = Vec::new();
    for _ in 0..count {
        payload.extend_from_slice(&super::super::codec::SIGHASH_INFO_V0);
        payload.extend(compact_size(3));
        payload.extend_from_slice(&[0x01, 0x02, 0x03]);
    }
    payload
}

/// The previous output of the PQ input in [`pq_envelope`].
const PQ_OUTPOINT: [u8; 36] = [9; 36];

/// A transaction with one transparent input and a PQ bundle with one input and one
/// Bonsai output, and a PQ delta of `delta`.
fn pq_envelope(delta: i64) -> Envelope {
    let mut envelope = transparent_envelope(OUTPOINT);
    if delta != 0 {
        envelope.deltas.push((PQ, 0, delta));
    }
    envelope.effects.push((
        PQ,
        0,
        pq_effects(&[(PQ_OUTPOINT, 0xffff_fffd)], &[(4000, 0, 1, [5; 32])]),
    ));
    envelope.auths.push((PQ, 0, pq_auth(1)));
    envelope
}

#[cfg(not(feature = "pq"))]
#[test]
fn the_pq_bundle_does_not_decode_without_the_feature() {
    let _init_guard = zakura_test::init();

    assert!(
        super::decode(&pq_envelope(1000).encode()).is_err(),
        "type 7 is unregistered without the `pq` feature"
    );
}

#[cfg(feature = "pq")]
mod with_pq {
    use std::collections::HashMap;

    use proptest::{collection::vec, prelude::*};

    use crate::{
        amount::{Amount, NegativeAllowed},
        block,
        parameters::NetworkUpgrade,
        serialization::ZcashSerialize,
        transaction::{v7, HashType, Transaction},
        transparent,
    };

    use super::{
        super::{
            super::{registry::BundleKind, PqBundle},
            decode, encode, previous_output, transparent_envelope, OUTPOINT,
        },
        pq_auth, pq_effects, pq_envelope, PQ, PQ_OUTPOINT,
    };

    fn pq_bundle(tx: &mut Transaction) -> &mut Option<PqBundle> {
        let Transaction::V7 { v7_fields, .. } = tx else {
            panic!("the transaction is v7");
        };
        &mut v7_fields.pq
    }

    #[test]
    fn decodes_and_re_encodes_the_pq_bundle() {
        let _init_guard = zakura_test::init();

        let bytes = pq_envelope(1000).encode();
        let tx = decode(&bytes).expect("the PQ bundle decodes");
        assert_eq!(encode(&tx), bytes, "the PQ bundle re-encodes");

        let input = &tx.pq_inputs()[0];
        assert_eq!(input.sequence, 0xffff_fffd);
        assert_eq!(input.unlock_script.as_raw_bytes(), [0x01, 0x02, 0x03]);
        let output = tx.pq_outputs()[0];
        assert_eq!(u64::from(output.value), 4000);
        assert_eq!(output.lock.parameters, transparent::PqParameters::Bonsai);
        assert_eq!(output.lock.commitment, [5; 32]);

        assert_eq!(
            tx.v7_bundles(),
            [BundleKind::Transparent, BundleKind::PqTransparent]
        );
        assert!(tx
            .value_pool_deltas()
            .expect("v7")
            .contains(&(BundleKind::PqTransparent, 1000.try_into().expect("valid"))));
    }

    #[test]
    fn rejects_malformed_pq_bundles() {
        let _init_guard = zakura_test::init();

        let mut cases: Vec<(&str, super::Envelope)> = Vec::new();
        for (case, format, scheme) in [
            ("an undefined scheme", 0, 2),
            ("an undefined format", 1, 1),
            ("scheme zero", 0, 0),
        ] {
            let mut envelope = pq_envelope(0);
            *envelope.effect_mut(PQ) =
                pq_effects(&[(PQ_OUTPOINT, 0)], &[(1, format, scheme, [0; 32])]);
            cases.push((case, envelope));
        }

        let mut empty = transparent_envelope(OUTPOINT);
        empty.effects.push((PQ, 0, pq_effects(&[], &[])));
        cases.push(("an empty bundle", empty));

        let mut outputs_only_with_auth = transparent_envelope(OUTPOINT);
        outputs_only_with_auth
            .effects
            .push((PQ, 0, pq_effects(&[], &[(1, 0, 1, [0; 32])])));
        outputs_only_with_auth.auths.push((PQ, 0, pq_auth(0)));
        cases.push(("authorizing data without inputs", outputs_only_with_auth));

        let mut no_auth = pq_envelope(0);
        no_auth.auths.retain(|(t, _, _)| *t != PQ);
        cases.push(("inputs without authorizing data", no_auth));

        let mut short_auth = pq_envelope(0);
        *short_auth.auth_mut(PQ) = pq_auth(2);
        cases.push(("an extra authorizing record", short_auth));

        let mut trailing = pq_envelope(0);
        trailing.effect_mut(PQ).push(0);
        cases.push(("trailing effecting bytes", trailing));

        let mut delta_only = transparent_envelope(OUTPOINT);
        delta_only.deltas.push((PQ, 0, 10));
        cases.push(("a delta without its bundle", delta_only));

        let mut wrong_variant = pq_envelope(0);
        wrong_variant.effects.last_mut().expect("pq").1 = 1;
        wrong_variant.auths.last_mut().expect("pq").1 = 1;
        cases.push(("an unregistered variant", wrong_variant));

        for (case, envelope) in cases {
            assert!(
                decode(&envelope.encode()).is_err(),
                "zakura accepts: {case}"
            );
        }
    }

    #[test]
    fn an_empty_pq_bundle_does_not_encode() {
        let _init_guard = zakura_test::init();

        let mut tx = decode(&pq_envelope(0).encode()).expect("decodes");
        *pq_bundle(&mut tx) = Some(PqBundle::default());
        assert!(tx.zcash_serialize_to_vec().is_err());
    }

    #[test]
    fn digests_commit_to_the_pq_bundle() {
        let _init_guard = zakura_test::init();

        let tx = decode(&pq_envelope(0).encode()).expect("decodes");

        let mut other_commitment = tx.clone();
        pq_bundle(&mut other_commitment)
            .as_mut()
            .expect("pq")
            .outputs[0]
            .lock
            .commitment = [6; 32];
        assert_ne!(tx.hash(), other_commitment.hash());

        let mut other_script = tx.clone();
        pq_bundle(&mut other_script).as_mut().expect("pq").inputs[0].unlock_script =
            transparent::Script::new(&[0x04]);
        assert_eq!(
            tx.hash(),
            other_script.hash(),
            "the txid does not commit to authorizing data"
        );
        assert_ne!(tx.auth_digest(), other_script.auth_digest());

        let mut without_pq = tx.clone();
        *pq_bundle(&mut without_pq) = None;
        assert_ne!(tx.hash(), without_pq.hash());
        assert_ne!(tx.auth_digest(), without_pq.auth_digest());
    }

    #[test]
    fn pq_outputs_follow_the_legacy_outputs_in_the_utxo_set() {
        let _init_guard = zakura_test::init();

        let tx = decode(&pq_envelope(0).encode()).expect("decodes");
        let hash = tx.hash();
        let height = block::Height(10);
        let utxos = transparent::new_transaction_ordered_outputs(&tx, hash, 1, height);

        assert_eq!(utxos.len(), 2);
        let legacy = &utxos[&transparent::OutPoint { hash, index: 0 }].utxo;
        assert!(!legacy.is_pq());
        let pq = &utxos[&transparent::OutPoint { hash, index: 1 }].utxo;
        assert_eq!(pq.pq_output(), Some(tx.pq_outputs()[0]));
        assert_eq!(
            pq.output.lock_script.as_raw_bytes(),
            transparent::PQ_COIN_LEGACY_SCRIPT,
            "a PQ coin looks unspendable to legacy code"
        );
        assert_eq!(
            pq.output.address(&crate::parameters::Network::Mainnet),
            None
        );

        let spent: Vec<_> = tx.spent_outpoints().collect();
        assert_eq!(spent.len(), 2, "legacy and PQ inputs both spend coins");
        assert_eq!(spent[1], tx.pq_inputs()[0].outpoint);
    }

    #[test]
    fn the_value_balance_counts_pq_coins_in_the_transparent_pool() {
        let _init_guard = zakura_test::init();

        let tx = decode(&pq_envelope(0).encode()).expect("decodes");
        let legacy_outpoint = tx.inputs()[0].outpoint().expect("prevout");
        let pq_outpoint = tx.pq_inputs()[0].outpoint;
        let pq_coin = transparent::PqOutput {
            value: 7000.try_into().expect("valid"),
            lock: tx.pq_outputs()[0].lock,
        };
        let utxos = HashMap::from([
            (
                legacy_outpoint,
                transparent::Utxo::new(previous_output(6000, &[0x51]), block::Height(1), false),
            ),
            (
                pq_outpoint,
                transparent::Utxo::new_pq(pq_coin, block::Height(1), false),
            ),
        ]);
        let balance = tx.value_balance(&utxos).expect("in range");
        // 6000 + 7000 spent, 5000 + 4000 created.
        assert_eq!(i64::from(balance.transparent_amount()), 4000);
    }

    #[test]
    fn conversion_to_common_keeps_the_pq_bundle() {
        let _init_guard = zakura_test::init();

        let tx = decode(&pq_envelope(0).encode()).expect("decodes");
        let common = tx
            .to_librustzcash(NetworkUpgrade::Nu7_1)
            .expect("Common decodes the PQ bundle with its `pq` feature");
        assert_eq!(common.txid().as_ref(), &tx.hash().0);
        assert_eq!(
            common.pq_bundle().map(|bundle| bundle.outputs().len()),
            Some(tx.pq_outputs().len())
        );
    }

    /// The transaction of Common's PQ bundle vectors (`v7/tests/pq_vectors.rs` in
    /// `zcash_primitives`): one transparent input, two transparent outputs, and a PQ
    /// bundle with two inputs and two outputs.
    const VECTOR_TX: &str = concat!(
        "07000080f7fffffffeffffff0000000064000000030000f401000000000000050018fcffffffffff",
        "ff0700f4010000000000000200003e01010101010101010101010101010101010101010101010101",
        "010101010101010100000000ffffffff022c010000000000000152c80000000000000001530700a6",
        "02020202020202020202020202020202020202020202020202020202020202020205000000feffff",
        "ff030303030303030303030303030303030303030303030303030303030303030301000000000000",
        "00029001000000000000000111111111111111111111111111111111111111111111111111111111",
        "11111111580200000000000000012222222222222222222222222222222222222222222222222222",
        "222222222222020000040100015107000d01000502aabb01510100020151",
    );

    #[test]
    fn digests_match_the_common_pq_vectors() {
        let _init_guard = zakura_test::init();

        let tx = decode(&hex::decode(VECTOR_TX).expect("hex")).expect("decodes");
        assert_eq!(
            tx.zcash_serialize_to_vec().expect("encodes"),
            hex::decode(VECTOR_TX).expect("hex"),
            "re-encodes to the same bytes"
        );
        assert_eq!(
            hex::encode(tx.hash().0),
            "334a41c3ec74e5b3f0f020f41119e699f5380621a763c76edf58ff3fed1a0829"
        );
        assert_eq!(
            hex::encode(tx.auth_digest().expect("v7 has an auth digest").0),
            "464c867034a4b9b39ad4fd70a1b412d479b3f0998b14a9c276018f68c0a7acf7"
        );

        let previous = [previous_output(1_000, &[0x51])];
        let coin = |value: u64, commitment: u8| transparent::PqOutput {
            value: value.try_into().expect("valid"),
            lock: transparent::PqLock {
                parameters: transparent::PqParameters::Bonsai,
                commitment: [commitment; 32],
            },
        };
        let coins = [coin(700, 0x33), coin(800, 0x44)];
        for (index, expected) in [
            "f66df80c3354527ce1e37eb55fef91102a7b0b28f714ad8006c1766effb3b12a",
            "83be85a47b88f935a78d15e7e4b87c53e66d6df968f32968ee499c1dd1808f7e",
        ]
        .into_iter()
        .enumerate()
        {
            let digest = tx
                .v7_pq_input_sighash(&previous, &coins, HashType::ALL, index)
                .expect("each PQ input has a digest");
            assert_eq!(hex::encode(digest.0), expected, "PQ input {index}");
        }
    }

    #[test]
    fn pq_input_signatures_have_their_own_digest() {
        let _init_guard = zakura_test::init();

        let tx = decode(&pq_envelope(0).encode()).expect("decodes");
        let previous = [previous_output(6000, &[0x51])];
        let coin = transparent::PqOutput {
            value: 7000.try_into().expect("valid"),
            lock: tx.pq_outputs()[0].lock,
        };

        let digest = tx
            .v7_pq_input_sighash(&previous, &[coin], HashType::ALL, 0)
            .expect("the PQ input has a digest");
        assert_eq!(
            tx.v7_pq_input_sighash(&previous, &[], HashType::ALL, 0),
            None,
            "no digest without the spent PQ coin"
        );
        assert_eq!(
            tx.v7_pq_input_sighash(&previous, &[coin], HashType::NONE, 0),
            None,
            "variant 0 signs SIGHASH_ALL only"
        );
        assert_eq!(
            tx.v7_pq_input_sighash(&previous, &[coin], HashType::ALL, 1),
            None
        );

        let other_coin = transparent::PqOutput {
            value: 7001.try_into().expect("valid"),
            ..coin
        };
        assert_ne!(
            Some(digest),
            tx.v7_pq_input_sighash(&previous, &[other_coin], HashType::ALL, 0),
            "the digest commits to the spent coin's value"
        );
    }

    /// Common's independently computed mixed-payment vector (zakura-core/common#771).
    #[test]
    fn mixed_pq_payment_matches_common_wire_and_digests() {
        let wire = hex::decode(concat!(
            "07000080f7fffffffeffffff0000000064000000030000f401000000000000050018fcffffffffff",
            "ff0700f4010000000000000200003e01010101010101010101010101010101010101010101010101",
            "010101010101010100000000ffffffff022c010000000000000152c80000000000000001530700a6",
            "02020202020202020202020202020202020202020202020202020202020202020205000000feffff",
            "ff030303030303030303030303030303030303030303030303030303030303030301000000000000",
            "00029001000000000000000111111111111111111111111111111111111111111111111111111111",
            "11111111580200000000000000012222222222222222222222222222222222222222222222222222",
            "222222222222020000040100015107000d01000502aabb01510100020151",
        ))
        .unwrap();
        let tx = decode(&wire).expect("the mixed payment decodes");
        assert_eq!(encode(&tx), wire);
        assert_eq!(
            hex::encode(tx.hash().0),
            "334a41c3ec74e5b3f0f020f41119e699f5380621a763c76edf58ff3fed1a0829"
        );
        assert_eq!(
            hex::encode(tx.auth_digest().unwrap().0),
            "464c867034a4b9b39ad4fd70a1b412d479b3f0998b14a9c276018f68c0a7acf7"
        );
        let previous = [previous_output(1000, &[0x51])];
        let coins = [(700u64, 0x33), (800, 0x44)].map(|(value, byte)| transparent::PqOutput {
            value: value.try_into().unwrap(),
            lock: transparent::PqLock {
                parameters: transparent::PqParameters::Bonsai,
                commitment: [byte; 32],
            },
        });
        for (index, expected) in [
            "f66df80c3354527ce1e37eb55fef91102a7b0b28f714ad8006c1766effb3b12a",
            "83be85a47b88f935a78d15e7e4b87c53e66d6df968f32968ee499c1dd1808f7e",
        ]
        .into_iter()
        .enumerate()
        {
            let signature_digest = tx
                .v7_pq_input_sighash(&previous, &coins, HashType::ALL, index)
                .unwrap();
            assert_eq!(hex::encode(signature_digest.0), expected);
        }
    }

    fn pq_bundle_strategy() -> impl Strategy<Value = PqBundle> {
        (
            vec(any::<transparent::PqInput>(), 0..4),
            vec(any::<transparent::PqOutput>(), 0..4),
            any::<Amount<NegativeAllowed>>(),
        )
            .prop_filter("an empty bundle is omitted", |(inputs, outputs, _)| {
                !(inputs.is_empty() && outputs.is_empty())
            })
            .prop_map(|(inputs, outputs, value_balance)| PqBundle {
                inputs,
                outputs,
                value_balance,
            })
    }

    proptest! {
        #[test]
        fn pq_bundles_round_trip(bundle in pq_bundle_strategy()) {
            let _init_guard = zakura_test::init();

            let mut tx = decode(&transparent_envelope(OUTPOINT).encode()).expect("decodes");
            *pq_bundle(&mut tx) = Some(bundle);
            let bytes = encode(&tx);
            let decoded = decode(&bytes).expect("an encoded PQ bundle decodes");
            prop_assert_eq!(&decoded, &tx);
            prop_assert_eq!(decoded.hash(), tx.hash());
            prop_assert_eq!(decoded.auth_digest(), tx.auth_digest());
        }
    }
}

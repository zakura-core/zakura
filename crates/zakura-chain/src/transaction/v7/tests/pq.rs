//! Post-quantum (PQ) inputs and outputs in the transparent bundle (type 0): they follow
//! the legacy inputs and outputs in its effecting data and the legacy scripts in its
//! authorizing data, decode only with the `pq` feature, and their outputs join the one
//! UTXO set after the transaction's legacy outputs. Type 7, which carried them before,
//! does not parse in any build.

use blake2b_simd::Params;

use super::{
    compact_size, decode, encode, transparent_auth, transparent_envelope, Envelope, OUTPOINT,
};
use crate::transaction::v7::{registry::BundleKind, V7Ref};

/// The transparent bundle's type.
const TRANSPARENT: u64 = 0;

/// The PQ part of a transparent effecting payload: the PQ input count, each input's
/// outpoint and sequence, the PQ output count, and each output's value, format, scheme,
/// and commitment.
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

/// The PQ part of a transparent authorizing payload: `count` records, each a
/// `sighashInfo` and a three-byte script.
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

/// The sequence number of the PQ input in [`pq_envelope`].
const PQ_SEQUENCE: u32 = 0xffff_fffd;

/// The one Bonsai PQ output of [`pq_envelope`].
const PQ_OUTPUT: (u64, u8, u8, [u8; 32]) = (4000, 0, 1, [5; 32]);

/// [`transparent_envelope`], whose transparent bundle has one legacy input and one legacy
/// output, with `pq_effects` in place of its two zero PQ counts and `pq_auth` after its
/// legacy script.
fn with_pq(pq_effects: Vec<u8>, pq_auth: Vec<u8>) -> Envelope {
    let mut envelope = transparent_envelope(OUTPOINT);
    let effect = envelope.effect_mut(TRANSPARENT);
    assert_eq!(effect.split_off(effect.len() - 2), [0, 0]);
    effect.extend(pq_effects);
    envelope.auth_mut(TRANSPARENT).extend(pq_auth);
    envelope
}

/// A transaction with one legacy input and output, one PQ input, and one Bonsai PQ
/// output, all in the transparent bundle.
fn pq_envelope() -> Envelope {
    with_pq(
        pq_effects(&[(PQ_OUTPOINT, PQ_SEQUENCE)], &[PQ_OUTPUT]),
        pq_auth(1),
    )
}

/// A transaction whose transparent bundle has only PQ inputs and outputs.
fn pq_only_envelope(inputs: usize, outputs: usize, auth: bool) -> Envelope {
    let mut envelope = Envelope::empty();
    let mut effect = vec![0, 0];
    effect.extend(pq_effects(
        &vec![(PQ_OUTPOINT, PQ_SEQUENCE); inputs],
        &vec![PQ_OUTPUT; outputs],
    ));
    envelope.effects.push((TRANSPARENT, 0, effect));
    if auth {
        envelope.auths.push((TRANSPARENT, 0, pq_auth(inputs)));
    }
    envelope
}

/// A BLAKE2b-256 hash of `parts` with `personal`.
fn blake(personal: &[u8; 16], parts: &[&[u8]]) -> [u8; 32] {
    let mut state = Params::new().hash_length(32).personal(personal).to_state();
    for part in parts {
        state.update(part);
    }
    state.finalize().as_bytes().try_into().expect("32 bytes")
}

/// The transparent effects and authorizing digests that the contract gives for a
/// transparent bundle with [`transparent_envelope`]'s legacy input and output, then
/// `pq_effects` and `pq_auth`, computed from their bytes.
fn expected_transparent_digests(pq_effects: &[u8], pq_auth: &[u8]) -> ([u8; 32], [u8; 32]) {
    let sequence = 0xffff_fffe_u32.to_le_bytes();
    let output = [&5000u64.to_le_bytes()[..], &[2, 0x51, 0x87]].concat();
    let effects = blake(
        b"ZTxIdTranspaHash",
        &[
            &blake(b"ZTxIdPrevoutHash", &[&OUTPOINT]),
            &blake(b"ZTxIdSequencHash", &[&sequence]),
            &blake(b"ZTxIdOutputsHash", &[&output]),
            &blake(b"ZTxIdPqTrnspHash", &[pq_effects]),
        ],
    );
    let auth = blake(
        b"ZTxAuthTransHash",
        &[&transparent_auth(), &blake(b"ZTxAuthPqTrnHash", &[pq_auth])],
    );
    (effects, auth)
}

/// The transparent bundle's effects and authorizing digests, as the node computes them.
fn transparent_digests(tx: &crate::transaction::Transaction) -> ([u8; 32], [u8; 32]) {
    let v7 = V7Ref::of(tx).expect("v7");
    let find = |digests: Vec<(BundleKind, [u8; 32])>| {
        digests
            .into_iter()
            .find(|(bundle, _)| *bundle == BundleKind::Transparent)
            .expect("the transaction has a transparent bundle")
            .1
    };
    (find(v7.effects_digests()), find(v7.auth_digests()))
}

#[test]
fn a_legacy_only_transparent_bundle_ends_with_two_zero_counts() {
    let _init_guard = zakura_test::init();

    let bytes = transparent_envelope(OUTPOINT).encode();
    let tx = decode(&bytes).expect("a legacy-only transparent bundle decodes");
    assert_eq!(encode(&tx), bytes, "it re-encodes with the two zero counts");
    assert!(tx.pq_inputs().is_empty() && tx.pq_outputs().is_empty());
    assert_eq!(
        transparent_digests(&tx),
        expected_transparent_digests(&[0, 0], &[]),
        "both digests hash the empty PQ part"
    );
}

#[test]
fn the_old_pq_bundle_type_does_not_parse() {
    let _init_guard = zakura_test::init();

    let old_payload = pq_effects(&[], &[PQ_OUTPUT]);
    let mut effects_entry = transparent_envelope(OUTPOINT);
    effects_entry.effects.push((7, 0, old_payload));
    assert!(
        decode(&effects_entry.encode()).is_err(),
        "an effecting entry"
    );

    let mut delta_entry = transparent_envelope(OUTPOINT);
    delta_entry.deltas.push((7, 0, 10));
    assert!(decode(&delta_entry.encode()).is_err(), "a value pool delta");
}

#[test]
fn a_transparent_bundle_without_its_pq_counts_does_not_parse() {
    let _init_guard = zakura_test::init();

    let mut truncated = transparent_envelope(OUTPOINT);
    let effect = truncated.effect_mut(TRANSPARENT);
    effect.truncate(effect.len() - 2);
    assert!(decode(&truncated.encode()).is_err());
}

/// The legacy-only transaction of Common's PQ vectors (`v7/tests/pq_vectors.rs` in
/// `zcash_primitives`): one legacy input and two legacy outputs, so its PQ lists are two
/// zero counts. It is the same in builds with and without the `pq` feature.
#[test]
fn the_legacy_only_transaction_matches_the_common_vectors() {
    let _init_guard = zakura_test::init();

    let wire = hex::decode(concat!(
        "07000080f7fffffffeffffff0000000064000000020000f40100000000000005000cfeffffffffff",
        "ff010000400101010101010101010101010101010101010101010101010101010101010101010000",
        "0000ffffffff022c010000000000000152c800000000000000015300000100000401000151",
    ))
    .expect("hex");
    let tx = decode(&wire).expect("the legacy-only transaction decodes");
    assert_eq!(encode(&tx), wire, "re-encodes to the same bytes");
    assert_eq!(
        hex::encode(tx.hash().0),
        "9d5a138d928cf8754b9ff5c0c9747c700d0b57c49512a93427f33f8789747678"
    );
    assert_eq!(
        hex::encode(tx.auth_digest().expect("v7 has an auth digest").0),
        "70ed526f21f5e2c2cd4f8025f0f1f748b0e99facea809eb10dfc561c72978d41"
    );
}

#[cfg(not(feature = "pq"))]
#[test]
fn pq_entries_do_not_decode_without_the_feature() {
    let _init_guard = zakura_test::init();

    for (case, envelope) in [
        ("PQ inputs and outputs", pq_envelope()),
        ("a PQ output alone", pq_only_envelope(0, 1, false)),
        ("a PQ input alone", pq_only_envelope(1, 0, true)),
    ] {
        assert!(
            decode(&envelope.encode()).is_err(),
            "a build without the `pq` feature decodes {case}"
        );
    }
}

#[cfg(feature = "pq")]
mod with_pq {
    use std::collections::HashMap;

    use proptest::{collection::vec, prelude::*};

    use crate::{
        block,
        parameters::NetworkUpgrade,
        serialization::ZcashSerialize,
        transaction::{v7::V7Fields, HashType, Transaction},
        transparent,
    };

    use super::{
        super::{decode, encode, previous_output, transparent_envelope, OUTPOINT},
        blake, expected_transparent_digests, pq_auth, pq_effects, pq_envelope, pq_only_envelope,
        transparent_digests, with_pq, Envelope, PQ_OUTPOINT, PQ_OUTPUT, PQ_SEQUENCE, TRANSPARENT,
    };

    fn fields_mut(tx: &mut Transaction) -> &mut V7Fields {
        let Transaction::V7 { v7_fields, .. } = tx else {
            panic!("the transaction is v7");
        };
        v7_fields
    }

    /// The PQ coin that [`pq_envelope`]'s PQ input spends in these tests.
    fn spent_pq_coin() -> transparent::PqOutput {
        transparent::PqOutput {
            value: 7000.try_into().expect("valid"),
            lock: transparent::PqLock {
                parameters: transparent::PqParameters::Bonsai,
                commitment: [5; 32],
            },
        }
    }

    #[test]
    fn decodes_and_re_encodes_pq_inputs_and_outputs() {
        let _init_guard = zakura_test::init();

        let bytes = pq_envelope().encode();
        let tx = decode(&bytes).expect("PQ inputs and outputs decode");
        assert_eq!(encode(&tx), bytes, "they re-encode");

        let input = &tx.pq_inputs()[0];
        assert_eq!(
            input.outpoint,
            transparent::OutPoint::from_usize(crate::transaction::Hash([9; 32]), 0x0909_0909,)
        );
        assert_eq!(input.sequence, PQ_SEQUENCE);
        assert_eq!(input.unlock_script.as_raw_bytes(), [0x01, 0x02, 0x03]);
        let output = tx.pq_outputs()[0];
        assert_eq!(u64::from(output.value), 4000);
        assert_eq!(output.lock.parameters, transparent::PqParameters::Bonsai);
        assert_eq!(output.lock.commitment, [5; 32]);

        assert_eq!(
            tx.v7_bundles(),
            [super::BundleKind::Transparent],
            "PQ entries are part of the transparent bundle"
        );
    }

    #[test]
    fn decodes_pq_only_transparent_bundles() {
        let _init_guard = zakura_test::init();

        for (case, envelope) in [
            ("a PQ output alone", pq_only_envelope(0, 1, false)),
            ("a PQ input alone", pq_only_envelope(1, 0, true)),
            ("PQ inputs and outputs", pq_only_envelope(2, 2, true)),
        ] {
            let bytes = envelope.encode();
            let tx = decode(&bytes).unwrap_or_else(|error| panic!("{case}: {error}"));
            assert_eq!(encode(&tx), bytes, "{case} re-encodes");
            assert!(tx.inputs().is_empty() && tx.outputs().is_empty(), "{case}");
        }
    }

    #[test]
    fn rejects_malformed_pq_entries() {
        let _init_guard = zakura_test::init();

        let mut cases: Vec<(&str, Envelope)> = Vec::new();
        for (case, format, scheme) in [
            ("an undefined scheme", 0, 2),
            ("an undefined format", 1, 1),
            ("scheme zero", 0, 0),
        ] {
            cases.push((
                case,
                with_pq(
                    pq_effects(&[(PQ_OUTPOINT, 0)], &[(1, format, scheme, [0; 32])]),
                    pq_auth(1),
                ),
            ));
        }
        cases.push((
            "authorizing data without any input",
            pq_only_envelope(0, 1, true),
        ));
        cases.push((
            "a PQ input without authorizing data",
            pq_only_envelope(1, 0, false),
        ));
        cases.push((
            "a missing PQ authorizing record",
            with_pq(pq_effects(&[(PQ_OUTPOINT, 0)], &[]), Vec::new()),
        ));
        cases.push((
            "an extra PQ authorizing record",
            with_pq(pq_effects(&[(PQ_OUTPOINT, 0)], &[]), pq_auth(2)),
        ));

        let mut trailing = pq_envelope();
        trailing.effect_mut(TRANSPARENT).push(0);
        cases.push(("trailing effecting bytes", trailing));

        let mut too_many_outputs = vec![0, 0, 0];
        too_many_outputs.extend(super::compact_size(u64::from(u32::MAX)));
        cases.push(("an oversized PQ output count", {
            let mut envelope = Envelope::empty();
            envelope.effects.push((TRANSPARENT, 0, too_many_outputs));
            envelope
        }));

        for (case, envelope) in cases {
            assert!(
                decode(&envelope.encode()).is_err(),
                "zakura accepts: {case}"
            );
        }
    }

    #[test]
    fn the_transparent_digests_include_the_pq_sub_digests() {
        let _init_guard = zakura_test::init();

        let pq_effects_bytes = pq_effects(&[(PQ_OUTPOINT, PQ_SEQUENCE)], &[PQ_OUTPUT]);
        let tx = decode(&pq_envelope().encode()).expect("decodes");
        assert_eq!(
            transparent_digests(&tx),
            expected_transparent_digests(&pq_effects_bytes, &pq_auth(1)),
        );
    }

    #[test]
    fn digests_commit_to_pq_entries() {
        let _init_guard = zakura_test::init();

        let tx = decode(&pq_envelope().encode()).expect("decodes");

        let mut other_commitment = tx.clone();
        fields_mut(&mut other_commitment).pq_outputs[0]
            .lock
            .commitment = [6; 32];
        assert_ne!(tx.hash(), other_commitment.hash());

        let mut other_script = tx.clone();
        fields_mut(&mut other_script).pq_inputs[0].unlock_script =
            transparent::Script::new(&[0x04]);
        assert_eq!(
            tx.hash(),
            other_script.hash(),
            "the txid does not commit to authorizing data"
        );
        assert_ne!(tx.auth_digest(), other_script.auth_digest());

        let mut without_pq = tx.clone();
        fields_mut(&mut without_pq).pq_inputs.clear();
        fields_mut(&mut without_pq).pq_outputs.clear();
        assert_ne!(tx.hash(), without_pq.hash());
        assert_ne!(tx.auth_digest(), without_pq.auth_digest());
        assert_eq!(
            encode(&without_pq),
            transparent_envelope(OUTPOINT).encode(),
            "removing the PQ entries leaves the legacy-only encoding"
        );
    }

    #[test]
    fn pq_outputs_follow_the_legacy_outputs_in_the_utxo_set() {
        let _init_guard = zakura_test::init();

        let tx = decode(&pq_envelope().encode()).expect("decodes");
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

        let tx = decode(&pq_envelope().encode()).expect("decodes");
        let legacy_outpoint = tx.inputs()[0].outpoint().expect("prevout");
        let pq_outpoint = tx.pq_inputs()[0].outpoint;
        let utxos = HashMap::from([
            (
                legacy_outpoint,
                transparent::Utxo::new(previous_output(6000, &[0x51]), block::Height(1), false),
            ),
            (
                pq_outpoint,
                transparent::Utxo::new_pq(spent_pq_coin(), block::Height(1), false),
            ),
        ]);
        let balance = tx.value_balance(&utxos).expect("in range");
        // 6000 + 7000 spent, 5000 + 4000 created.
        assert_eq!(i64::from(balance.transparent_amount()), 4000);
    }

    #[test]
    fn pq_input_signatures_sign_under_the_transparent_bundle_with_a_tag() {
        let _init_guard = zakura_test::init();

        let tx = decode(&pq_envelope().encode()).expect("decodes");
        let previous = [previous_output(6000, &[0x51])];
        let coin = spent_pq_coin();
        let coin_bytes = [&7000u64.to_le_bytes()[..], &[0, 1], &coin.lock.commitment].concat();

        // The shared prefix, the transparent bundle's identifier (0, 0), the tag, the
        // digest of every spent PQ coin, then the input's context.
        let expected = blake(
            b"ZcashSigHash_v7_",
            &[
                &[0],
                &tx.hash().0,
                &blake(b"ZTxTrAmountsHash", &[&6000u64.to_le_bytes()]),
                &blake(b"ZTxTrScriptsHash", &[&[1, 0x51]]),
                &[0, 0],
                b"ZTxPqSigContext_",
                &blake(b"ZTxPqSpentOutHsh", &[&coin_bytes]),
                &PQ_OUTPOINT,
                &coin_bytes,
                &PQ_SEQUENCE.to_le_bytes(),
                &0u16.to_le_bytes(),
            ],
        );
        let digest = tx
            .v7_pq_input_sighash(&previous, &[coin], HashType::ALL, 0)
            .expect("the PQ input has a digest");
        assert_eq!(digest.0, expected);
    }

    #[test]
    fn conversion_to_common_keeps_the_pq_parts() {
        let _init_guard = zakura_test::init();

        let tx = decode(&pq_envelope().encode()).expect("decodes");
        let common = tx
            .to_librustzcash(NetworkUpgrade::Nu7_1)
            .expect("Common decodes PQ inputs and outputs with its `pq` feature");
        assert_eq!(common.txid().as_ref(), &tx.hash().0);
        let parts = common.pq_parts().expect("Common keeps the PQ entries");
        assert_eq!(parts.inputs().len(), tx.pq_inputs().len());
        assert_eq!(parts.outputs().len(), tx.pq_outputs().len());
    }

    /// The mixed transaction of Common's PQ vectors (`v7/tests/pq_vectors.rs` in
    /// `zcash_primitives`): one legacy input, two legacy outputs, two PQ inputs and two PQ
    /// outputs, all in the transparent bundle.
    const MIXED_TX: &str = concat!(
        "07000080f7fffffffeffffff0000000064000000020000e803000000000000050018fcffffffffff",
        "ff010000e40101010101010101010101010101010101010101010101010101010101010101010000",
        "0000ffffffff022c010000000000000152c800000000000000015302020202020202020202020202",
        "020202020202020202020202020202020202020205000000feffffff030303030303030303030303",
        "03030303030303030303030303030303030303030100000000000000029001000000000000000111",
        "11111111111111111111111111111111111111111111111111111111111111580200000000000000",
        "01222222222222222222222222222222222222222222222222222222222222222201000011010001",
        "5101000502aabb01510100020151",
    );

    #[test]
    fn the_mixed_transaction_matches_the_common_vectors() {
        let _init_guard = zakura_test::init();

        let wire = hex::decode(MIXED_TX).expect("hex");
        let tx = decode(&wire).expect("the mixed transaction decodes");
        assert_eq!(encode(&tx), wire, "re-encodes to the same bytes");
        assert_eq!(
            hex::encode(tx.hash().0),
            "830d75f152edd68acbe59f9577992684914acec8f03832723931bb854fb2f54d"
        );
        assert_eq!(
            hex::encode(tx.auth_digest().expect("v7 has an auth digest").0),
            "3eb754f03274c82a03811d520fc8378d6cd411fd5a7b8b5d3ff4eaafc8e52b10"
        );

        let v7 = super::V7Ref::of(&tx).expect("v7");
        let (effects, auth) = transparent_digests(&tx);
        assert_eq!(
            hex::encode(effects),
            "e82091e2bf5277e1f455e40b30b42acc9e317989df1a155f679696b262a8f0f0"
        );
        assert_eq!(
            hex::encode(auth),
            "8210924fcf12cf45eba47ea510900c4fa54f999785a212f664e0d57a66e25677"
        );
        assert_eq!(
            hex::encode(v7.pq_effects_digest()),
            "16caddad59e8b78ace65951d6ba289524c5fe924ea7617f96d7a18f888be5aaf"
        );
        assert_eq!(
            hex::encode(v7.pq_auth_digest()),
            "94fb1f8d02c45fcff643ceeb213254a9feb0d2983465849c5002e9c41bacc1ae"
        );

        let previous = [previous_output(1_000, &[0x51])];
        let coins = vector_pq_coins();
        for (index, expected) in [
            "a8f1d234eccfd54ab92c739fa5f74069d20c3ac51607120e7504e4cd2c184e25",
            "1ae8e1369f49d5af44acb19386f92ce4d902f19ed9db127c022b2e7ca5ce4a37",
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

    /// The spent PQ coins of Common's mixed and PQ-only vectors, in PQ input order.
    fn vector_pq_coins() -> [transparent::PqOutput; 2] {
        [(700u64, 0x33), (800, 0x44)].map(|(value, commitment)| transparent::PqOutput {
            value: value.try_into().expect("valid"),
            lock: transparent::PqLock {
                parameters: transparent::PqParameters::Bonsai,
                commitment: [commitment; 32],
            },
        })
    }

    /// Checks that the node decodes `hex_tx`, re-encodes it to the same bytes, and gives
    /// it Common's `txid` and authorizing commitment.
    fn check_common_vector(hex_tx: &str, txid: &str, auth_commitment: &str) -> Transaction {
        let wire = hex::decode(hex_tx).expect("hex");
        let tx = decode(&wire).expect("the vector decodes");
        assert_eq!(encode(&tx), wire, "re-encodes to the same bytes");
        assert_eq!(hex::encode(tx.hash().0), txid);
        assert_eq!(
            hex::encode(tx.auth_digest().expect("v7 has an auth digest").0),
            auth_commitment
        );
        tx
    }

    /// Common's PQ-only vector: two PQ inputs and two PQ outputs and no legacy entries, so
    /// the legacy digests are taken over empty lists.
    #[test]
    fn the_pq_only_transaction_matches_the_common_vectors() {
        let _init_guard = zakura_test::init();

        let tx = check_common_vector(
            concat!(
                "07000080f7fffffffeffffff0000000064000000020000f40100000000000005000cfeffffffffff",
                "ff010000a80000020202020202020202020202020202020202020202020202020202020202020202",
                "05000000feffffff0303030303030303030303030303030303030303030303030303030303030303",
                "01000000000000000290010000000000000001111111111111111111111111111111111111111111",
                "11111111111111111111115802000000000000000122222222222222222222222222222222222222",
                "222222222222222222222222220100000d01000502aabb01510100020151",
            ),
            "0882c03df226d09bba3a6726766fa9a9918c33fb0097454b1c7bf2773a2ecfe1",
            "98b82f3cfa99d000d9f197b7d0143c55ead49cfbd52480eaaab79d03f6210db1",
        );
        assert!(tx.inputs().is_empty() && tx.outputs().is_empty());
        let coins = vector_pq_coins();
        for (index, expected) in [
            "de4f9cb9639acb60d1e07ad950e6d8685e1d1e261612c014b83abcba1f99da67",
            "e036a21c410f80f0aac8a701ca0416725f81c95b2ee2bc52887b2b5ce6e00fd0",
        ]
        .into_iter()
        .enumerate()
        {
            let digest = tx
                .v7_pq_input_sighash(&[], &coins, HashType::ALL, index)
                .expect("each PQ input has a digest");
            assert_eq!(hex::encode(digest.0), expected, "PQ input {index}");
        }
    }

    /// Common's PQ-outputs vector: one legacy input funding two PQ outputs, with no PQ
    /// inputs, so the legacy outputs digest is taken over an empty list and the PQ
    /// authorizing digest over no records.
    #[test]
    fn the_pq_outputs_transaction_matches_the_common_vectors() {
        let _init_guard = zakura_test::init();

        let tx = check_common_vector(
            concat!(
                "07000080f7fffffffeffffff0000000064000000020000640000000000000005009cffffffffffff",
                "ff010000800101010101010101010101010101010101010101010101010101010101010101010000",
                "0000ffffffff00000290010000000000000001555555555555555555555555555555555555555555",
                "5555555555555555555555f401000000000000000166666666666666666666666666666666666666",
                "666666666666666666666666660100000401000151",
            ),
            "3084b934dc9b4b04281bf773ba1017dedd1e5e9a50cc3aa637139bdaebcd32ff",
            // The same as the legacy-only vector's: the authorizing data is the one legacy
            // record, and the PQ authorizing digest is over no records in both.
            "70ed526f21f5e2c2cd4f8025f0f1f748b0e99facea809eb10dfc561c72978d41",
        );
        assert!(tx.pq_inputs().is_empty());
        assert_eq!(tx.pq_outputs().len(), 2);
    }

    #[test]
    fn pq_input_signatures_have_their_own_digest() {
        let _init_guard = zakura_test::init();

        let tx = decode(&pq_envelope().encode()).expect("decodes");
        let previous = [previous_output(6000, &[0x51])];
        let coin = spent_pq_coin();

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
            None,
            "no digest for a PQ input the transaction does not have"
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

    proptest! {
        #[test]
        fn pq_entries_round_trip(
            legacy in any::<bool>(),
            pq_inputs in vec(any::<transparent::PqInput>(), 0..4),
            pq_outputs in vec(any::<transparent::PqOutput>(), 0..4),
        ) {
            let _init_guard = zakura_test::init();

            let base = if legacy {
                transparent_envelope(OUTPOINT)
            } else {
                Envelope::empty()
            };
            let mut tx = decode(&base.encode()).expect("decodes");
            fields_mut(&mut tx).pq_inputs = pq_inputs;
            fields_mut(&mut tx).pq_outputs = pq_outputs;
            let bytes = tx.zcash_serialize_to_vec().expect("encodes");
            let decoded = decode(&bytes).expect("an encoded transparent bundle decodes");
            prop_assert_eq!(&decoded, &tx);
            prop_assert_eq!(decoded.hash(), tx.hash());
            prop_assert_eq!(decoded.auth_digest(), tx.auth_digest());
        }
    }
}

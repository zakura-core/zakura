//! Post-quantum (PQ) inputs and outputs in the transparent bundle (type 0): they follow
//! the legacy inputs and outputs in its effecting data and the legacy scripts in its
//! authorizing data, and their outputs join the one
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
    let lock_time = effect.split_off(effect.len() - 4);
    assert_eq!(effect.split_off(effect.len() - 2), [0, 0]);
    effect.extend(pq_effects);
    effect.extend(lock_time);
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
    if inputs > 0 {
        effect.extend_from_slice(&0u32.to_le_bytes());
    }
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
        b"ZTxIdTranspaH_v7",
        &[
            &blake(b"ZTxIdPrevoutHash", &[&OUTPOINT]),
            &blake(b"ZTxIdSequencHash", &[&sequence]),
            &blake(b"ZTxIdOutputsHash", &[&output]),
            &blake(b"ZTxIdPqTrnspHash", &[pq_effects]),
            &0u32.to_le_bytes(),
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
fn a_legacy_only_transparent_bundle_encodes_two_zero_pq_counts() {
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
    effect.drain(effect.len() - 6..effect.len() - 4);
    assert!(decode(&truncated.encode()).is_err());
}

/// The legacy-only transaction of Common's PQ vectors (`v7/tests/pq_vectors.rs` in
/// `zcash_primitives`): one legacy input and two legacy outputs, so its PQ lists are two
/// zero counts.
#[test]
fn the_legacy_only_transaction_matches_the_common_vectors() {
    let _init_guard = zakura_test::init();

    let wire = hex::decode(concat!(
        "07000080f7ffffff9230e14264000000020000f40100000000000005000cfeffffffffffff010000",
        "4401010101010101010101010101010101010101010101010101010101010101010100000000ffff",
        "ffff022c010000000000000152c80000000000000001530000b6c62d000100000401000151",
    ))
    .expect("hex");
    let tx = decode(&wire).expect("the legacy-only transaction decodes");
    assert_eq!(encode(&tx), wire, "re-encodes to the same bytes");
    assert_eq!(
        hex::encode(tx.hash().0),
        "8460c2d3554b0903b809db4e5831b1a4d345ac11b36e35c321177b87843db871"
    );
    assert_eq!(
        hex::encode(tx.auth_digest().expect("v7 has an auth digest").0),
        "33c94ced49250111183486755a69939f5f54189411efe54780252bccae38d8ef"
    );
}

mod with_pq {
    use std::collections::HashMap;

    use proptest::{collection::vec, prelude::*};

    use crate::{
        block,
        parameters::NetworkUpgrade,
        serialization::{SerializationError, ZcashSerialize},
        transaction::{v7::V7Fields, HashType, Transaction},
        transparent,
    };

    use super::{
        super::{common_read, decode, encode, previous_output, transparent_envelope, OUTPOINT},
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
            lock: transparent::PqLock::new(transparent::PqParameters::Bonsai, [5; 32]),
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
        assert_eq!(
            output.lock.parameters(),
            Some(transparent::PqParameters::Bonsai)
        );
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
        // An output of any pair that ends inside its commitment is malformed.
        for (case, format, scheme) in [
            ("a Bonsai output cut inside its commitment", 0, 1),
            ("an undefined scheme cut inside its commitment", 0, 2),
            ("an undefined format cut inside its commitment", 1, 1),
        ] {
            let mut envelope = Envelope::empty();
            let mut effect = vec![0, 0];
            effect.extend(pq_effects(&[], &[(1, format, scheme, [0; 32])]));
            effect.pop();
            envelope.effects.push((TRANSPARENT, 0, effect));
            cases.push((case, envelope));
        }
        let max_money = u64::try_from(crate::amount::MAX_MONEY).expect("positive");
        for (case, value) in [
            ("a PQ value above MAX_MONEY", max_money + 1),
            ("a PQ value with the high bit set", 1 << 63),
        ] {
            cases.push((
                case,
                with_pq(
                    pq_effects(&[(PQ_OUTPOINT, 0)], &[(value, 0, 1, [0; 32])]),
                    pq_auth(1),
                ),
            ));
        }
        for (case, sighash_info) in [
            (
                "a PQ input signing with sighash variant 1",
                &[0x01, 0x01][..],
            ),
            (
                "a PQ input with two sighashInfo bytes",
                &[0x02, 0x00, 0x00][..],
            ),
        ] {
            let mut auth = sighash_info.to_vec();
            auth.extend(super::compact_size(3));
            auth.extend_from_slice(&[0x01, 0x02, 0x03]);
            cases.push((case, with_pq(pq_effects(&[(PQ_OUTPOINT, 0)], &[]), auth)));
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

        // The PQ input count is capped at 50,000, and a count above the cap is rejected
        // before any input is read.
        let count_only = |count: u64| {
            let mut effect = vec![0, 0];
            effect.extend(super::compact_size(count));
            let mut envelope = Envelope::empty();
            envelope.effects.push((TRANSPARENT, 0, effect));
            decode(&envelope.encode())
        };
        let too_many = SerializationError::Parse("too many v7 post-quantum inputs or outputs");
        assert_eq!(
            count_only(50_001).map(drop).map_err(|e| e.to_string()),
            Err(too_many.to_string())
        );
        assert_ne!(
            count_only(50_000).map(drop).map_err(|e| e.to_string()),
            Err(too_many.to_string()),
            "50,000 PQ inputs are within the cap"
        );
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
    fn created_utxo_numbers_pq_outputs_after_the_legacy_outputs() {
        let _init_guard = zakura_test::init();

        // One legacy output, so the PQ output has index 1 and index 2 is past the end.
        let tx = decode(&pq_envelope().encode()).expect("decodes");
        let height = block::Height(10);
        let created = |index| transparent::created_utxo(&tx, index, height, 1);

        assert_eq!(
            created(0),
            Some(transparent::OrderedUtxo::new(
                tx.outputs()[0].clone(),
                height,
                1
            ))
        );
        assert_eq!(
            created(1),
            Some(transparent::OrderedUtxo::new_pq(
                tx.pq_outputs()[0],
                height,
                1
            ))
        );
        assert_eq!(created(2), None);
        assert_eq!(created(u32::MAX), None);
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
            .to_librustzcash(NetworkUpgrade::Nu8)
            .expect("Common decodes PQ inputs and outputs");
        assert_eq!(common.txid().as_ref(), &tx.hash().0);
        let parts = common.pq_parts().expect("Common keeps the PQ entries");
        assert_eq!(parts.inputs().len(), tx.pq_inputs().len());
        assert_eq!(parts.outputs().len(), tx.pq_outputs().len());
    }

    /// The mixed transaction of Common's PQ vectors (`v7/tests/pq_vectors.rs` in
    /// `zcash_primitives`): one legacy input, two legacy outputs, two PQ inputs and two PQ
    /// outputs, all in the transparent bundle.
    const MIXED_TX: &str = concat!(
        "07000080f7ffffff9230e14264000000020000e803000000000000050018fcffffffffffff010000",
        "e801010101010101010101010101010101010101010101010101010101010101010100000000ffff",
        "ffff022c010000000000000152c80000000000000001530202020202020202020202020202020202",
        "0202020202020202020202020202020205000000feffffff03030303030303030303030303030303",
        "03030303030303030303030303030303010000000000000002900100000000000000011111111111",
        "11111111111111111111111111111111111111111111111111111158020000000000000001222222",
        "2222222222222222222222222222222222222222222222222222222222b6c62d0001000011010001",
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
            "4eb71881588a9d7edd4d04187956a089b233be45df237ed91bd45a24cadbbb04"
        );
        assert_eq!(
            hex::encode(tx.auth_digest().expect("v7 has an auth digest").0),
            "e16e06a5559c5f800ee83904db357cdeddcca2d5eba2bc173a551cd750438f07"
        );

        let v7 = super::V7Ref::of(&tx).expect("v7");
        let (effects, auth) = transparent_digests(&tx);
        assert_eq!(
            hex::encode(effects),
            "77763e6e1539dfe6b7fc2aec77fdae5207a84d9cbb5d98e445a822898177dcd2"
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
            "1c8701017494e9c45f1fba0ff62c92f9e93ae1ca308b2aa9c08c798d8986dae0",
            "213f5ead96eefad29e111b559f2c59b2beec093b55ff0ddfa4dacb004bc9afed",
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
            lock: transparent::PqLock::new(transparent::PqParameters::Bonsai, [commitment; 32]),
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
                "07000080f7ffffff9230e14264000000020000f40100000000000005000cfeffffffffffff010000",
                "ac000002020202020202020202020202020202020202020202020202020202020202020205000000",
                "feffffff030303030303030303030303030303030303030303030303030303030303030301000000",
                "00000000029001000000000000000111111111111111111111111111111111111111111111111111",
                "11111111111111580200000000000000012222222222222222222222222222222222222222222222",
                "222222222222222222b6c62d000100000d01000502aabb01510100020151",
            ),
            "f5682e9d5bcf7739efd0d1ecc73d29a485b98c17b631c943c3a48b649f01d78c",
            "9939e5e4801f5781d2fbb4151bf867ef97f8a87f31420e5412dc5d00976b43d2",
        );
        assert!(tx.inputs().is_empty() && tx.outputs().is_empty());
        let coins = vector_pq_coins();
        for (index, expected) in [
            "6333c61e322a355c0709fc60d1f8d2fcfd75845244989f772e605dc4c6467929",
            "93c41a6a1a3eb9d28fe57a195c502c4d8339afd3b432bc4ea8cd573b91c02f60",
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
                "07000080f7ffffff9230e14264000000020000640000000000000005009cffffffffffffff010000",
                "8401010101010101010101010101010101010101010101010101010101010101010100000000ffff",
                "ffff0000029001000000000000000155555555555555555555555555555555555555555555555555",
                "55555555555555f40100000000000000016666666666666666666666666666666666666666666666",
                "666666666666666666b6c62d000100000401000151",
            ),
            "8344f8aa3dec49b147a1f78d36f95b2edaa3bc0e3d7194056b9e0c3c68617028",
            // The same as the legacy-only vector's: the authorizing data is the one legacy
            // record, and the PQ authorizing digest is over no records in both.
            "33c94ced49250111183486755a69939f5f54189411efe54780252bccae38d8ef",
        );
        assert!(tx.pq_inputs().is_empty());
        assert_eq!(tx.pq_outputs().len(), 2);
    }

    /// Common's coinbase vector: a coinbase transaction paying one PQ output. With no
    /// input, its transparent bundle has no lock time and no authorizing data.
    #[test]
    fn the_coinbase_transaction_matches_the_common_vectors() {
        let _init_guard = zakura_test::init();

        let tx = check_common_vector(
            concat!(
                "07000080f7ffffff9230e142c1c62d00020000a0eacdf7ffffffff01006015320800000000020000",
                "2e000000016015320800000000000177777777777777777777777777777777777777777777777777",
                "77777777777777010018c1c62d00902f5009000000000100301a1e0100000000000000",
            ),
            "6265f3c82263245dc174eca06900990e712e55f31cbb06e0f9bbd83d77bc5ce8",
            "a5891b683e8e0a1d1ace1b32fda78f7e99d343d5fe9f26cb8489fbe18a0e2291",
        );
        assert!(tx.is_coinbase());
        assert!(tx.inputs().is_empty() && tx.outputs().is_empty());
        assert!(tx.pq_inputs().is_empty());
        assert_eq!(tx.pq_outputs().len(), 1);
        assert_eq!(tx.pq_outputs()[0].lock.commitment, [0x77; 32]);
    }

    /// The draft ZIP's worked example: a PQ output paying 100 ZEC to the commitment of the
    /// example key's single-key body is these 42 bytes.
    #[test]
    fn the_draft_zip_worked_example_output_decodes_as_specified() {
        let _init_guard = zakura_test::init();

        let output = hex::decode(concat!(
            "00e40b5402000000",
            "00",
            "01",
            "28e3c0184c4c19c99ba71f135629cc9be25f4ecd0dc8429265e1c6e6cb70012e",
        ))
        .expect("hex");
        assert_eq!(output.len(), transparent::PQ_OUTPUT_BYTES);

        // A transparent bundle with no legacy entries, no PQ input, and this one PQ output.
        let mut effect = vec![0, 0, 0, 1];
        effect.extend(&output);
        let mut envelope = Envelope::empty();
        envelope.effects.push((TRANSPARENT, 0, effect));
        let bytes = envelope.encode();
        let tx = decode(&bytes).expect("the worked example decodes");
        assert_eq!(encode(&tx), bytes, "re-encodes to the same bytes");

        let commitment: [u8; 32] =
            hex::decode("28e3c0184c4c19c99ba71f135629cc9be25f4ecd0dc8429265e1c6e6cb70012e")
                .expect("hex")
                .try_into()
                .expect("32 bytes");
        assert_eq!(
            tx.pq_outputs(),
            [transparent::PqOutput {
                value: (100 * crate::amount::COIN).try_into().expect("valid"),
                lock: transparent::PqLock::new(transparent::PqParameters::Bonsai, commitment),
            }]
        );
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

        assert_eq!(
            tx.v7_pq_input_sighash(&[], &[coin], HashType::ALL, 0),
            None,
            "no digest without the spent legacy output"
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

    #[test]
    fn common_and_zakura_hash_multibyte_pq_counts_identically() {
        let bytes = pq_only_envelope(253, 253, true).encode();
        let tx = decode(&bytes).expect("Zakura decodes both CompactSize counts");
        let common = common_read(&bytes).expect("Common decodes both CompactSize counts");
        assert_eq!(encode(&tx), bytes);
        assert_eq!(tx.hash().0, *common.txid().as_ref());
        assert_eq!(
            tx.auth_digest()
                .expect("v7 has an auth digest")
                .0
                .as_slice(),
            common.auth_commitment().as_bytes()
        );
    }

    /// A PQ output keeps a pair that no rules define: the transaction decodes, re-encodes
    /// to its own bytes, and has the identifier and authorizing data commitment that
    /// Common computes from those bytes. The same transaction built in memory has the same
    /// identifier. Whether the pair is valid is a consensus rule at the block height.
    #[test]
    fn a_pq_output_keeps_an_undefined_pair_and_its_txid() {
        let _init_guard = zakura_test::init();

        for (format, scheme) in [(0, 2), (0, 0), (1, 1), (0xff, 0xff)] {
            let output = (4000, format, scheme, [5; 32]);
            let bytes = with_pq(
                pq_effects(&[(PQ_OUTPOINT, PQ_SEQUENCE)], &[output]),
                pq_auth(1),
            )
            .encode();
            let tx = decode(&bytes).unwrap_or_else(|error| panic!("{format} {scheme}: {error}"));
            assert_eq!(encode(&tx), bytes, "{format} {scheme} re-encodes");

            let lock = tx.pq_outputs()[0].lock;
            assert_eq!((lock.format, lock.scheme), (format, scheme));
            assert_eq!(lock.parameters(), None, "{format} {scheme}");

            let common = common_read(&bytes).expect("Common decodes every pair");
            assert_eq!(tx.hash().0, *common.txid().as_ref(), "{format} {scheme}");
            assert_eq!(
                tx.auth_digest()
                    .expect("v7 has an auth digest")
                    .0
                    .as_slice(),
                common.auth_commitment().as_bytes(),
                "{format} {scheme}"
            );

            let mut built = decode(&pq_envelope().encode()).expect("the Bonsai envelope decodes");
            let built_lock = &mut fields_mut(&mut built).pq_outputs[0].lock;
            built_lock.format = format;
            built_lock.scheme = scheme;
            assert_eq!(built.hash(), tx.hash(), "{format} {scheme}");
        }
    }

    /// Zakura's decoder and Common's agree on every one of the 65,536 pairs in bundle
    /// variant 0: both decode it, keep both bytes, re-encode the transaction to its own
    /// bytes, and compute the same identifier and authorizing data commitment.
    #[test]
    fn zakura_and_common_decode_every_pq_pair_alike() {
        let _init_guard = zakura_test::init();

        // One transaction per format, with one PQ output for each scheme.
        for format in 0..=u8::MAX {
            let outputs: Vec<_> = (0..=u8::MAX)
                .map(|scheme| (1, format, scheme, [scheme; 32]))
                .collect();
            let mut envelope = Envelope::empty();
            let mut effect = vec![0, 0];
            effect.extend(pq_effects(&[], &outputs));
            envelope.effects.push((TRANSPARENT, 0, effect));
            let bytes = envelope.encode();

            let tx = decode(&bytes).unwrap_or_else(|error| panic!("Zakura, {format}: {error}"));
            let common =
                common_read(&bytes).unwrap_or_else(|error| panic!("Common, {format}: {error}"));
            let zakura_pairs: Vec<_> = tx
                .pq_outputs()
                .iter()
                .map(|output| (output.lock.format, output.lock.scheme))
                .collect();
            let common_pairs: Vec<_> = common
                .pq_parts()
                .expect("the transaction has PQ outputs")
                .outputs()
                .iter()
                .map(|output| (output.format(), output.scheme()))
                .collect();
            let expected: Vec<_> = (0..=u8::MAX).map(|scheme| (format, scheme)).collect();
            assert_eq!(zakura_pairs, expected, "Zakura, {format}");
            assert_eq!(common_pairs, expected, "Common, {format}");
            assert_eq!(encode(&tx), bytes, "{format}");
            assert_eq!(tx.hash().0, *common.txid().as_ref(), "{format}");
            assert_eq!(
                tx.auth_digest()
                    .expect("v7 has an auth digest")
                    .0
                    .as_slice(),
                common.auth_commitment().as_bytes(),
                "{format}"
            );
        }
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
            let common = common_read(&bytes).expect("Common decodes the PQ entries");
            prop_assert_eq!(decoded.hash().0, *common.txid().as_ref());
            let auth = decoded.auth_digest().expect("v7 has an auth digest");
            let common_auth = common.auth_commitment();
            prop_assert_eq!(auth.0.as_slice(), common_auth.as_bytes());
        }
    }
}

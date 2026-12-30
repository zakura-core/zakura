//! Post-quantum (PQ) inputs and outputs in the transparent bundle (type 0): they follow
//! the legacy inputs and outputs in its effecting data and the legacy scripts in its
//! authorizing data, and their outputs join the one
//! UTXO set after the transaction's legacy outputs. Type 7, which carried them before,
//! does not parse in any build.

use blake2b_simd::Params;

use super::{
    compact_size, decode, encode, previous_output, sighasher, transparent_auth,
    transparent_envelope, Envelope, OUTPOINT,
};
use crate::{
    transaction::{
        v7::{registry::BundleKind, V7Ref},
        HashType, Transaction,
    },
    transparent,
};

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
        b"ZTxAuthTransH_v7",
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

/// The digest that the signature of the one legacy input of a transaction in Common's PQ
/// vectors signs. That input spends 1,000 zatoshis locked to `OP_1`, and the PQ inputs
/// spend `previous_pq_outputs`.
fn vector_legacy_sighash(
    tx: &Transaction,
    previous_pq_outputs: &[transparent::PqOutput],
) -> String {
    let digest = sighasher(
        tx,
        vec![previous_output(1_000, &[0x51])],
        previous_pq_outputs,
    )
    .v7_transparent_sighash(HashType::ALL, 0)
    .expect("the legacy input has a digest");
    hex::encode(digest.0)
}

/// The legacy-only transaction of Common's PQ vectors (`v7/tests/pq_vectors.rs` in
/// `zcash_primitives`): one legacy input and two legacy outputs, so its PQ lists are two
/// zero counts.
#[test]
fn the_legacy_only_transaction_matches_the_common_vectors() {
    let _init_guard = zakura_test::init();

    let wire = hex::decode(concat!(
        "0700008020a387879230e14264000000020000f40100000000000005000cfeffffffffffff010000",
        "4401010101010101010101010101010101010101010101010101010101010101010100000000ffff",
        "ffff022c010000000000000152c80000000000000001530000b6c62d000100000401000151",
    ))
    .expect("hex");
    let tx = decode(&wire).expect("the legacy-only transaction decodes");
    assert_eq!(encode(&tx), wire, "re-encodes to the same bytes");
    assert_eq!(
        hex::encode(tx.hash().0),
        "ae82679326a1ce37612a76e988b844714605c02204bc70bdbdd645725bfb71f9"
    );
    assert_eq!(
        hex::encode(tx.auth_digest().expect("v7 has an auth digest").0),
        "df4276f821e13d2ffcf85740200d133d20689c8175f8df1c3d2afddfd9f21351"
    );
    // With no PQ inputs, S.4b is the digest of no coins.
    assert_eq!(
        vector_legacy_sighash(&tx, &[]),
        "590ddbd60ed9f110ce692360ac8aa3f85909329bcc2b2b0aa2d558cae3eb02e7"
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
    fn batched_auth_matches_individual_ids_and_preserves_order() {
        use crate::transaction::{v7::V7Ref, UnminedTx};

        let one = decode(&pq_only_envelope(1, 0, true).encode()).unwrap();
        let mixed = decode(&pq_envelope().encode()).unwrap();
        let mut group = Vec::new();
        for (i, len) in [1, 252, 253, 127, 128, 129, 7_800, 130, 256]
            .into_iter()
            .enumerate()
        {
            let mut tx = if i % 2 == 0 {
                one.clone()
            } else {
                mixed.clone()
            };
            fields_mut(&mut tx).pq_inputs[0].unlock_script =
                transparent::Script::new(&vec![0x51; len]);
            let bytes = encode(&tx);
            group.push((decode(&bytes).unwrap(), bytes.len()));
        }

        let check = |items: &[(Transaction, usize)], batched: bool| {
            assert_eq!(V7Ref::batch_auth(items).is_some(), batched);
            let actual = UnminedTx::from_parsed_group(items.to_vec());
            assert_eq!(actual.len(), items.len());
            for (got, (tx, len)) in actual.iter().zip(items) {
                let expected = UnminedTx::from_parsed(tx.clone(), *len);
                assert_eq!(*got, expected);
                assert_eq!(got.size(), expected.size());
                assert_eq!(got.conventional_fee(), expected.conventional_fee());
                assert_eq!(
                    got.decoded_memory_size_bytes(),
                    expected.decoded_memory_size_bytes()
                );
            }
        };
        for n in 0..=group.len() {
            check(&group[..n], (4..=8).contains(&n));
        }

        // One ineligible transaction sends the entire group through the ordinary constructor.
        for envelope in [
            pq_only_envelope(0, 1, false),
            pq_only_envelope(2, 2, true),
            transparent_envelope(OUTPOINT),
        ] {
            let mut items = group[..8].to_vec();
            let bytes = envelope.encode();
            items[3] = (decode(&bytes).unwrap(), bytes.len());
            check(&items, false);
        }
        let mut items = group[..8].to_vec();
        items[3].1 = 65_537;
        check(&items, false);
        for (_, size) in &mut items {
            *size = 0;
        }
        check(&items, false);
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
                "a PQ input signing with an undefined sighash variant",
                &[0x01, 0x02][..],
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

        // Each input needs 36 bytes for the outpoint and 4 for the sequence.
        // Reject counts above the block limit before reading any input.
        let max_inputs = block::MAX_BLOCK_BYTES / 40;
        let count_only = |count: u64| {
            let mut effect = vec![0, 0];
            effect.extend(super::compact_size(count));
            let mut envelope = Envelope::empty();
            envelope.effects.push((TRANSPARENT, 0, effect));
            decode(&envelope.encode())
        };
        let too_many = SerializationError::Parse("too many v7 post-quantum inputs or outputs");
        assert_eq!(
            count_only(max_inputs + 1)
                .map(drop)
                .map_err(|e| e.to_string()),
            Err(too_many.to_string())
        );
        assert_ne!(
            count_only(max_inputs).map(drop).map_err(|e| e.to_string()),
            Err(too_many.to_string()),
            "the maximum PQ input count must pass the count check"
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

        // The shared prefix with S.4b, the digest of every spent PQ coin, then the
        // transparent bundle's identifier (0, 0), the tag and the input's context.
        let expected = blake(
            b"ZcashSigHash_v7_",
            &[
                &[0],
                &tx.hash().0,
                &blake(b"ZTxTrAmountsHash", &[&6000u64.to_le_bytes()]),
                &blake(b"ZTxTrScriptsHash", &[&[1, 0x51]]),
                &blake(b"ZTxPqSpentOutHsh", &[&coin_bytes]),
                &[0, 0],
                b"ZTxPqSigContext_",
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
        "0700008020a387879230e14264000000020000e803000000000000050018fcffffffffffff010000",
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
            "bf2c40320aa50fbe578818378378c6a59cdc23f5051b77bb119f3d5b08b7227c"
        );
        assert_eq!(
            hex::encode(tx.auth_digest().expect("v7 has an auth digest").0),
            "992c2298731149d2fee3aeee28c32ea9ea6f97410e577000014ab3d6b7489ab2"
        );

        let v7 = super::V7Ref::of(&tx).expect("v7");
        let (effects, auth) = transparent_digests(&tx);
        assert_eq!(
            hex::encode(effects),
            "77763e6e1539dfe6b7fc2aec77fdae5207a84d9cbb5d98e445a822898177dcd2"
        );
        assert_eq!(
            hex::encode(auth),
            "03acb666778d612da5fdafc5751c3baee9c9b6431ea6a44b689c66cacc74d8ce"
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
        // The legacy input's digest commits to the PQ coins through S.4b.
        assert_eq!(
            super::vector_legacy_sighash(&tx, &coins),
            "57e31b0309a92cb75b6e0291d2d0d1254ba54a8b0f900fe93ef6d8df0e439442"
        );
        for (index, expected) in [
            "dfdd516ebb5ba20974386d83d6b84e5603fa23bfe210b35f7be8f6c60f8199f5",
            "ab64982c494267017f4cc453fae6f16875156e2ad0c5e9c5bc952f9dce8f5bb1",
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
                "0700008020a387879230e14264000000020000f40100000000000005000cfeffffffffffff010000",
                "ac000002020202020202020202020202020202020202020202020202020202020202020205000000",
                "feffffff030303030303030303030303030303030303030303030303030303030303030301000000",
                "00000000029001000000000000000111111111111111111111111111111111111111111111111111",
                "11111111111111580200000000000000012222222222222222222222222222222222222222222222",
                "222222222222222222b6c62d000100000d01000502aabb01510100020151",
            ),
            "d765acc70476c25586e2abb1a03674ad656112465515558bb320f6df3996093d",
            "a31f3d6baf41ab48d649e172bf76070544f4d7b37cb3a2d2f84a62dda03d7304",
        );
        assert!(tx.inputs().is_empty() && tx.outputs().is_empty());
        let coins = vector_pq_coins();
        for (index, expected) in [
            "d56f9ddbaf065520e13ed8acb6b23086349264d04d10ce2622025ed7836f111e",
            "b5ada3298a5566c6a7fca91927c3845ec9dc85b33507c8adbe80644b22224e83",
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
                "0700008020a387879230e14264000000020000640000000000000005009cffffffffffffff010000",
                "8401010101010101010101010101010101010101010101010101010101010101010100000000ffff",
                "ffff0000029001000000000000000155555555555555555555555555555555555555555555555555",
                "55555555555555f40100000000000000016666666666666666666666666666666666666666666666",
                "666666666666666666b6c62d000100000401000151",
            ),
            "4feb6f42b6ce2018e3eea83103bdd1116a5e09f443074cee1f8d21292fc1449e",
            // The same as the legacy-only vector's: the authorizing data is the one legacy
            // record, and the PQ authorizing digest is over no records in both.
            "df4276f821e13d2ffcf85740200d133d20689c8175f8df1c3d2afddfd9f21351",
        );
        assert!(tx.pq_inputs().is_empty());
        assert_eq!(tx.pq_outputs().len(), 2);
        // PQ outputs alone leave S.4b the digest of no coins.
        assert_eq!(
            super::vector_legacy_sighash(&tx, &[]),
            "31d4b2d7ccefad418a698fffc2d690b254f77300a7fbe98c9d129decbca63e9c"
        );
    }

    /// Common's coinbase vector: a coinbase transaction paying one PQ output. With no
    /// input, its transparent bundle has no lock time and no authorizing data.
    #[test]
    fn the_coinbase_transaction_matches_the_common_vectors() {
        let _init_guard = zakura_test::init();

        let tx = check_common_vector(
            concat!(
                "0700008020a387879230e142c1c62d00020000a0eacdf7ffffffff01006015320800000000020000",
                "2e000000016015320800000000000177777777777777777777777777777777777777777777777777",
                "77777777777777010018c1c62d00902f5009000000000100301a1e0100000000000000",
            ),
            "c59326e8091f823136ca0e2032f0813a5cd8a492da134835c1e646b175476602",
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
            "40ea1dc25507b3479d9b268a47f3fd5b69abab599f6291780fb799d9ea5f1303",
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
            hex::decode("40ea1dc25507b3479d9b268a47f3fd5b69abab599f6291780fb799d9ea5f1303")
                .expect("hex")
                .try_into()
                .expect("32 bytes");
        assert_eq!(
            tx.pq_outputs(),
            [transparent::PqOutput {
                value: (100 * crate::amount::COIN).try_into().expect("valid"),
                lock: transparent::PqLock {
                    parameters: transparent::PqParameters::Bonsai,
                    commitment,
                },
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

    fn arb_mixed_utxo() -> impl Strategy<Value = transparent::Utxo> {
        let legacy = (
            0i64..=100_000_000i64,
            vec(any::<u8>(), 0..=40),
            0u32..1_000_000u32,
            any::<bool>(),
        )
            .prop_map(|(val, script_bytes, h, from_cb)| {
                transparent::Utxo::new(
                    transparent::Output::new(
                        val.try_into().expect("valid non-negative amount"),
                        transparent::Script::new(&script_bytes),
                    ),
                    block::Height(h),
                    from_cb,
                )
            });

        let pq = (
            0i64..=100_000_000i64,
            any::<[u8; transparent::PQ_COMMITMENT_BYTES]>(),
            0u32..1_000_000u32,
            any::<bool>(),
        )
            .prop_map(|(val, commitment, h, from_cb)| {
                transparent::Utxo::new_pq(
                    transparent::PqOutput {
                        value: val.try_into().expect("valid non-negative amount"),
                        lock: transparent::PqLock {
                            parameters: transparent::PqParameters::Bonsai,
                            commitment,
                        },
                    },
                    block::Height(h),
                    from_cb,
                )
            });

        prop_oneof![legacy, pq]
    }

    fn arb_network_kind() -> impl Strategy<Value = crate::parameters::NetworkKind> {
        prop_oneof![
            Just(crate::parameters::NetworkKind::Mainnet),
            Just(crate::parameters::NetworkKind::Testnet),
            Just(crate::parameters::NetworkKind::Regtest),
        ]
    }

    /// Independent ZIP 248 + protocol ZIP PQ signature digest computation from raw fields,
    /// without calling Common's or Zakura's sighasher.
    fn independent_zip_pq_sighash(
        tx: &Transaction,
        prev_legacy: &[transparent::Output],
        prev_pq: &[transparent::PqOutput],
        input_index: usize,
    ) -> [u8; 32] {
        let mut amounts = Vec::new();
        let mut scripts = Vec::new();
        for o in prev_legacy {
            amounts.extend_from_slice(&i64::from(o.value).to_le_bytes());
            let spk = o.lock_script.as_raw_bytes();
            scripts.extend(super::super::compact_size(super::super::usize_to_u64(
                spk.len(),
            )));
            scripts.extend_from_slice(spk);
        }
        let encode_pq_coin = |o: &transparent::PqOutput| {
            let mut buf = Vec::with_capacity(transparent::PQ_OUTPUT_BYTES);
            buf.extend_from_slice(&i64::from(o.value).to_le_bytes());
            buf.extend_from_slice(&[o.lock.parameters.format(), o.lock.parameters.scheme()]);
            buf.extend_from_slice(&o.lock.commitment);
            buf
        };
        let mut pq_spent_bytes = Vec::new();
        for o in prev_pq {
            pq_spent_bytes.extend(encode_pq_coin(o));
        }
        let pq_in = &tx.pq_inputs()[input_index];
        let mut prevout = Vec::with_capacity(36);
        prevout.extend_from_slice(&pq_in.outpoint.hash.0);
        prevout.extend_from_slice(&pq_in.outpoint.index.to_le_bytes());
        let coin = encode_pq_coin(&prev_pq[input_index]);
        let idx = u16::try_from(input_index).expect("input index fits u16");

        blake(
            b"ZcashSigHash_v7_",
            &[
                &[0],
                &tx.hash().0,
                &blake(b"ZTxTrAmountsHash", &[&amounts]),
                &blake(b"ZTxTrScriptsHash", &[&scripts]),
                &blake(b"ZTxPqSpentOutHsh", &[&pq_spent_bytes]),
                &[0, 0],
                b"ZTxPqSigContext_",
                &prevout,
                &coin,
                &pq_in.sequence.to_le_bytes(),
                &idx.to_le_bytes(),
            ],
        )
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 64, failure_persistence: None, ..ProptestConfig::default() })]

        /// Structural and lookup-key invariants for mixed legacy and PQ UTXOs.
        ///
        /// Properties: N-T15, PP-19, PP-24.
        #[test]
        fn prop_utxo_pq_lock_invariants_and_lookup_key_roundtrip(
            utxo in arb_mixed_utxo(),
        ) {
            prop_assert_eq!(std::mem::size_of::<transparent::Utxo>(), 48);
            if let Some(pq_out) = utxo.pq_output() {
                prop_assert!(utxo.is_pq());
                prop_assert_eq!(
                    utxo.output.lock_script.as_raw_bytes(),
                    transparent::PQ_COIN_LEGACY_SCRIPT
                );
                prop_assert_eq!(pq_out.value, utxo.output.value);

                let key = pq_out.lock.lookup_key();
                prop_assert_eq!(key.len(), transparent::PQ_LOOKUP_KEY_BYTES);
                prop_assert_eq!(key[0], 0);
                prop_assert_eq!(key[1], 1);
                prop_assert_eq!(&key[2..], &pq_out.lock.commitment);
                prop_assert_eq!(transparent::PqLock::from_lookup_key(&key), Some(pq_out.lock));
            } else {
                prop_assert!(!utxo.is_pq());
                prop_assert!(utxo.pq_lock.is_none());
            }
        }

        /// Output numbering places legacy outputs at `0..n` and PQ outputs at `n..n+m`,
        /// matching both `new_transaction_ordered_outputs` and `created_utxo`.
        ///
        /// Properties: N-T15, PP-18.
        #[test]
        fn prop_utxo_outpoint_numbering_legacy_then_pq(
            n_legacy in 0usize..8,
            n_pq in 0usize..8,
            seed in any::<u8>(),
        ) {
            let legacy_outputs: Vec<transparent::Output> = (0..n_legacy)
                .map(|i| {
                    transparent::Output::new(
                        (1_000 + i as i64).try_into().unwrap(),
                        transparent::Script::new(&[0x51]),
                    )
                })
                .collect();
            let pq_outputs: Vec<transparent::PqOutput> = (0..n_pq)
                .map(|j| transparent::PqOutput {
                    value: (2_000 + j as i64).try_into().unwrap(),
                    lock: transparent::PqLock {
                        parameters: transparent::PqParameters::Bonsai,
                        commitment: [seed.wrapping_add(j as u8); transparent::PQ_COMMITMENT_BYTES],
                    },
                })
                .collect();

            let tx = Transaction::V7 {
                network_upgrade: NetworkUpgrade::Nu8,
                lock_time: crate::transaction::LockTime::unlocked(),
                expiry_height: block::Height(0),
                inputs: Vec::new(),
                outputs: legacy_outputs.clone(),
                sapling_shielded_data: None,
                orchard_shielded_data: None,
                ironwood_shielded_data: None,
                v7_fields: Box::new(V7Fields {
                    pq_outputs: pq_outputs.clone(),
                    ..V7Fields::default()
                }),
            };

            let tx_hash = tx.hash();
            let ordered =
                transparent::new_transaction_ordered_outputs(&tx, tx_hash, 1, block::Height(10));
            prop_assert_eq!(ordered.len(), n_legacy + n_pq);

            for (i, expected_legacy) in legacy_outputs.iter().enumerate() {
                let idx = u32::try_from(i).unwrap();
                let op = transparent::OutPoint { hash: tx_hash, index: idx };
                let got = &ordered[&op].utxo;
                prop_assert!(!got.is_pq());
                prop_assert_eq!(&got.output, expected_legacy);
                prop_assert_eq!(
                    transparent::created_utxo(&tx, idx, block::Height(10), 1),
                    Some(ordered[&op].clone())
                );
            }
            for (j, expected_pq) in pq_outputs.iter().enumerate() {
                let idx = u32::try_from(n_legacy + j).unwrap();
                let op = transparent::OutPoint { hash: tx_hash, index: idx };
                let got = &ordered[&op].utxo;
                prop_assert!(got.is_pq());
                prop_assert_eq!(got.pq_output(), Some(*expected_pq));
                prop_assert_eq!(
                    transparent::created_utxo(&tx, idx, block::Height(10), 1),
                    Some(ordered[&op].clone())
                );
            }
            let oob = u32::try_from(n_legacy + n_pq).unwrap();
            prop_assert_eq!(transparent::created_utxo(&tx, oob, block::Height(10), 1), None);
        }

        /// Differential Zakura vs Common v7 encoding, txid, auth digest, witness separation,
        /// and independent ZIP PQ signature digest across arbitrary transparent list shapes.
        ///
        /// Properties: N-T15, PP-29, PP-30, PP-31, PP-32, PP-33, PP-34, PP-35, PP-36.
        #[test]
        fn prop_differential_zakura_vs_common_v7_tx_and_digests(
            n_lin in 0usize..=2,
            n_lout in 0usize..=2,
            n_pqin in 0usize..=2,
            n_pqout in 0usize..=2,
            lock_time_val in 0u32..500_000u32,
            expiry_val in 0u32..500_000u32,
            commit_seed in any::<u8>(),
            pq_script in vec(any::<u8>(), 1..=64),
        ) {
            prop_assume!(n_lin + n_lout + n_pqin + n_pqout > 0);

            let inputs: Vec<transparent::Input> = (0..n_lin)
                .map(|i| transparent::Input::PrevOut {
                    outpoint: transparent::OutPoint {
                        hash: crate::transaction::Hash([0x10 + i as u8; 32]),
                        index: i as u32,
                    },
                    unlock_script: transparent::Script::new(&[0x51]),
                    sequence: 0xffff_fffe,
                })
                .collect();
            let outputs: Vec<transparent::Output> = (0..n_lout)
                .map(|i| {
                    transparent::Output::new(
                        (1_000 + i as i64).try_into().unwrap(),
                        transparent::Script::new(&[0x51]),
                    )
                })
                .collect();
            let pq_inputs: Vec<transparent::PqInput> = (0..n_pqin)
                .map(|i| transparent::PqInput {
                    outpoint: transparent::OutPoint {
                        hash: crate::transaction::Hash([0x40 + i as u8; 32]),
                        index: i as u32,
                    },
                    sequence: 0xffff_fffe - i as u32,
                    unlock_script: transparent::Script::new(&pq_script),
                })
                .collect();
            let pq_outputs: Vec<transparent::PqOutput> = (0..n_pqout)
                .map(|i| transparent::PqOutput {
                    value: (2_000 + i as i64).try_into().unwrap(),
                    lock: transparent::PqLock {
                        parameters: transparent::PqParameters::Bonsai,
                        commitment: [commit_seed.wrapping_add(i as u8); 32],
                    },
                })
                .collect();

            // ZIP 248 omits lock_time when both input lists are empty, so require unlocked.
            let lock_time = if n_lin + n_pqin > 0 {
                crate::transaction::LockTime::Height(block::Height(lock_time_val))
            } else {
                crate::transaction::LockTime::unlocked()
            };

            let tx = Transaction::V7 {
                network_upgrade: NetworkUpgrade::Nu8,
                lock_time,
                expiry_height: block::Height(expiry_val),
                inputs,
                outputs,
                sapling_shielded_data: None,
                orchard_shielded_data: None,
                ironwood_shielded_data: None,
                v7_fields: Box::new(V7Fields {
                    value_deltas: crate::transaction::v7::ValueDeltas::default(),
                    coinbase: None,
                    pq_inputs,
                    pq_sighash_variant: transparent::PqSighashVariant::Individual,
                    pq_outputs,
                }),
            };

            let zakura_bytes = tx.zcash_serialize_to_vec().expect("zakura serialize");
            let zakura_rt = decode(&zakura_bytes).expect("zakura deserialize");
            prop_assert_eq!(tx.hash(), zakura_rt.hash());
            prop_assert_eq!(tx.auth_digest(), zakura_rt.auth_digest());

            let common_tx = common_read(&zakura_bytes).expect("common decodes zakura v7 bytes");
            let mut common_bytes = Vec::new();
            common_tx.write(&mut common_bytes).expect("common serialize");
            prop_assert_eq!(&zakura_bytes, &common_bytes);
            prop_assert_eq!(tx.hash().0, *common_tx.txid().as_ref());
            let zakura_auth = tx.auth_digest().expect("v7 auth digest");
            let common_auth = common_tx.auth_commitment();
            prop_assert_eq!(zakura_auth.0.as_slice(), common_auth.as_bytes());

            if n_pqin > 0 {
                // Mutating a PQ unlock script leaves TXID unchanged and changes AuthDigest.
                let mut mutated = tx.clone();
                let first_script = &mut fields_mut(&mut mutated).pq_inputs[0].unlock_script;
                let mut s = first_script.as_raw_bytes().to_vec();
                s[0] ^= 0xff;
                *first_script = transparent::Script::new(&s);
                prop_assert_eq!(tx.hash(), mutated.hash());
                prop_assert_ne!(tx.auth_digest(), mutated.auth_digest());

                // Compare Zakura's `v7_pq_input_sighash` against the independent ZIP formula.
                let prev_legacy: Vec<transparent::Output> = (0..n_lin)
                    .map(|i| {
                        transparent::Output::new(
                            (5_000 + i as i64).try_into().unwrap(),
                            transparent::Script::new(&[0x51]),
                        )
                    })
                    .collect();
                let prev_pq: Vec<transparent::PqOutput> = (0..n_pqin)
                    .map(|i| transparent::PqOutput {
                        value: (6_000 + i as i64).try_into().unwrap(),
                        lock: transparent::PqLock {
                            parameters: transparent::PqParameters::Bonsai,
                            commitment: [0xaa_u8.wrapping_add(i as u8); 32],
                        },
                    })
                    .collect();
                let d0 = tx
                    .v7_pq_input_sighash(&prev_legacy, &prev_pq, HashType::ALL, 0)
                    .expect("input 0 sighash");
                prop_assert_eq!(
                    d0.0,
                    independent_zip_pq_sighash(&tx, &prev_legacy, &prev_pq, 0)
                );
                if n_pqin > 1 {
                    let d1 = tx
                        .v7_pq_input_sighash(&prev_legacy, &prev_pq, HashType::ALL, 1)
                        .expect("input 1 sighash");
                    prop_assert_eq!(
                        d1.0,
                        independent_zip_pq_sighash(&tx, &prev_legacy, &prev_pq, 1)
                    );
                    prop_assert_ne!(d0, d1);
                }
            }
        }

        /// Differential parity between `zakura_chain::transparent::PqAddress` and Common's
        /// `zcash_address::unified::pq_lookup` across networks, schemes, and commitments.
        ///
        /// Properties: N-T15, PP-25.
        #[test]
        fn prop_pq_address_matches_common_pq_lookup(
            net_kind in arb_network_kind(),
            scheme_byte in any::<u8>(),
            commitment in any::<[u8; 32]>(),
        ) {
            use zcash_address::unified::{pq_lookup, PqReceiver, PqScheme};
            use zcash_protocol::consensus::NetworkType;

            let net_type: NetworkType = net_kind.into();
            let receiver = PqReceiver::new(PqScheme::from_byte(scheme_byte), commitment);
            let encoded = pq_lookup::encode(net_type, receiver);

            let parsed_zakura = transparent::PqAddress::parse(&encoded, net_kind)
                .expect("zakura parses common encoding");
            let parsed_common = pq_lookup::parse(&encoded, net_type)
                .expect("common parses own encoding");

            prop_assert_eq!(parsed_zakura.network_kind(), net_kind);
            prop_assert_eq!(parsed_zakura.to_string(), encoded.as_str());
            prop_assert_eq!(parsed_common.receiver(), receiver);

            if scheme_byte == 1 {
                let lock = parsed_zakura.lock().expect("Bonsai scheme maps to PqLock");
                prop_assert_eq!(lock.parameters, transparent::PqParameters::Bonsai);
                prop_assert_eq!(lock.commitment, commitment);
                prop_assert_eq!(
                    transparent::PqAddress::new(net_kind, lock).to_string(),
                    encoded.as_str()
                );
            } else {
                prop_assert_eq!(parsed_zakura.lock(), None);
            }
        }
    }

    /// Exhaustive check over all 65,536 `(format, scheme)` pairs: only `(0, 1)` (Bonsai)
    /// is defined by `PqParameters::from_header` and `PqLock::from_lookup_key`.
    ///
    /// Properties: N-T15, PP-5, PP-24.
    #[test]
    fn exhaustive_65536_pq_format_scheme_pairs() {
        let mut defined_count = 0usize;
        for format in 0u8..=255 {
            for scheme in 0u8..=255 {
                let mut key = [0u8; transparent::PQ_LOOKUP_KEY_BYTES];
                key[0] = format;
                key[1] = scheme;
                let got_params = transparent::PqParameters::from_header(format, scheme);
                let got_lock = transparent::PqLock::from_lookup_key(&key);
                if format == 0 && scheme == 1 {
                    assert_eq!(got_params, Some(transparent::PqParameters::Bonsai));
                    assert!(got_lock.is_some());
                    defined_count += 1;
                } else {
                    assert_eq!(got_params, None);
                    assert_eq!(got_lock, None);
                }
            }
        }
        assert_eq!(defined_count, 1);
    }

    /// `Arbitrary` for `transparent::Utxo` must sample both legacy and PQ coins so existing
    /// state property tests exercise PQ UTXOs.
    ///
    /// Known gap on `origin/main` (N-I5): `Utxo::pq_lock` carries `#[proptest(value = "None")]`
    /// in `crates/zakura-chain/src/transparent/utxo.rs`, so 0 of 256 samples have `pq_lock.is_some()`.
    ///
    /// Properties: N-I5, PP-19.
    #[test]
    fn utxo_arbitrary_samples_pq_coins() {
        use proptest::{strategy::ValueTree, test_runner::TestRunner};

        let mut runner = TestRunner::deterministic();
        let strategy = any::<transparent::Utxo>();
        let pq_count = (0..256)
            .filter(|_| strategy.new_tree(&mut runner).unwrap().current().is_pq())
            .count();
        assert!(
            pq_count > 0,
            "expected Arbitrary::<Utxo> to generate PQ coins (N-I5), saw 0 of 256"
        );
    }
}

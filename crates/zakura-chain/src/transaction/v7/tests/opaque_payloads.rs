//! Historical NU9 action payloads. Their original digest values remain available for replay.
use super::{decode, opaque_payload_vectors::TEST_VECTORS, Envelope};

#[test]
fn retired_ironwood_actions_are_rejected() {
    for vector in TEST_VECTORS {
        let bytes = hex::decode(vector.tx).expect("frozen transaction");
        assert!(decode(&bytes).is_err());
        // A different identifier cannot turn a trailing array into standard actions or a JoinSplit.
        for variant in [0, 1, 3] {
            let mut envelope = Envelope::parse(&bytes);
            for (t, v, _) in &mut envelope.deltas {
                if *t == 4 {
                    *v = variant;
                }
            }
            for (t, v, _) in envelope.effects.iter_mut().chain(&mut envelope.auths) {
                if *t == 4 {
                    *v = variant;
                }
            }
            assert!(decode(&envelope.encode()).is_err());
        }
    }
}

/// A plain BLAKE2b-256 hash of `input` with `personalization`, computed without this
/// node's digest code.
fn blake2b_256(personalization: &[u8; 16], input: &[u8]) -> [u8; 32] {
    blake2b_simd::Params::new()
        .hash_length(32)
        .personal(personalization)
        .hash(input)
        .as_bytes()
        .try_into()
        .expect("the hash length is 32")
}

/// Independent commitment to the ordered leaf hashes.
fn independent_opaque_payloads_digest(payloads: &[Vec<u8>]) -> [u8; 32] {
    let mut input = Vec::new();
    for payload in payloads {
        input.extend_from_slice(&blake2b_256(b"ZTxIdIrnPaylLeaf", payload));
    }
    blake2b_256(b"ZTxIdIrnPaylList", &input)
}

/// The known answers for `ironwood_opaque_payloads_digest`, computed by an independent
/// implementation: the payloads, and the digest as hex.
fn opaque_payloads_known_answers() -> [(Vec<Vec<u8>>, &'static str); 2] {
    [
        (
            vec![vec![1; 1600]],
            "4e893098cb53cee9dc033f81ed333f3f3b896c20ab7619ca3fa8d73a582f2e0c",
        ),
        (
            vec![vec![1; 1600], vec![2; 1600]],
            "315b47e076c7f79998371cb16593d7c575182162bcf12f62756b80a4d586e677",
        ),
    ]
}

#[test]
fn historical_payload_digest_known_answers() {
    assert_eq!(
        hex::encode(blake2b_256(b"ZTxIdIrnPaylLeaf", &[0xab])),
        "3e3aeb819e5e96c1140f1490d52aa82e04bb388ec2158af3dfe540d8c5de944e"
    );
    for (payloads, expected) in opaque_payloads_known_answers() {
        assert_eq!(
            common.auth_commitment().as_bytes(),
            tx.auth_digest().expect("v7").0
        );

        let bundle = common.ironwood_bundle().expect("an Ironwood bundle");
        let common_effects =
            ::orchard::bundle::commitments::hash_v7_ironwood_effects_with_opaque_payloads(
                bundle.actions().iter(),
                tx.ironwood_flags().expect("Ironwood").bits(),
                bundle.opaque_payloads().expect("opaque payloads"),
            );
        let ironwood = tx.ironwood_shielded_data().expect("Ironwood");
        let mut h = hasher(b"ZTxIdIrnV2Effect");
        for digest in crate::transaction::zip244::hash_bundle_actions(
            ironwood,
            crate::transaction::zip244::BundleCommitmentFormat::IronwoodV6,
        ) {
            h.update(digest.as_bytes());
        }
        h.update(&[ironwood.flags.bits()]);
        h.update(&hex::decode(expected).expect("hex"));
        assert_eq!(common_effects.as_bytes(), finalize_node_hash(h));
    }
}

/// The encoding of [`transaction`] with `actions` payloads of `payload_len` bytes, split into
/// its maps, and the position of the Ironwood effecting entry.
fn opaque_payloads_envelope(actions: usize, payload_len: usize) -> (Envelope, usize) {
    let envelope = Envelope::parse(&encode(&transaction(actions, Some(payload_len))));
    let index = envelope
        .effects
        .iter()
        .position(|(t, _, _)| *t == IRONWOOD)
        .expect("Ironwood effecting data");
    (envelope, index)
}

/// Replaces the last `opaque_payload_len` bytes of the Ironwood effecting data of a
/// [`opaque_payloads_envelope`], its payloads, with `opaque_payloads`.
fn with_opaque_payloads_bytes(
    mut envelope: Envelope,
    index: usize,
    opaque_payload_len: usize,
    opaque_payloads: &[u8],
) -> Vec<u8> {
    let payload = &mut envelope.effects[index].2;
    payload.truncate(payload.len() - opaque_payload_len);
    payload.extend_from_slice(opaque_payloads);
    envelope.encode()
}

/// Sets the variant of every Ironwood entry in the maps that `maps` selects, by their
/// position: deltas, effects, auths.
fn set_variant(envelope: &mut Envelope, maps: [bool; 3], variant: u64) {
    for (t, v, _) in envelope.deltas.iter_mut().filter(|_| maps[0]) {
        if *t == IRONWOOD {
            *v = variant;
        }
    }
    for (selected, map) in [
        (maps[1], &mut envelope.effects),
        (maps[2], &mut envelope.auths),
    ] {
        for (t, v, _) in map.iter_mut().filter(|_| selected) {
            if *t == IRONWOOD {
                *v = variant;
            }
        }
    }
}

/// Asserts that decoding `bytes` fails with the parse error `expected`.
#[track_caller]
fn assert_rejected(bytes: &[u8], case: &str, expected: &str) {
    match decode(bytes) {
        Err(SerializationError::Parse(message)) => assert_eq!(message, expected, "{case}"),
        other => panic!("{case}: expected the parse error {expected:?}, got {other:?}"),
    }
}

const TRAILING: &str = "trailing bytes in a v7 bundle payload";
const MISSING: &str = "Byte vector exceeds available input";
const MIXED_VARIANTS: &str = "v7 entries for one bundle type must use the same variant";

#[test]
fn rejects_malformed_opaque_payloads() {
    let _init_guard = zakura_test::init();

    let (envelope, index) = opaque_payloads_envelope(2, 1600);
    let make = |bytes: &[u8]| with_opaque_payloads_bytes(envelope.clone(), index, 3200, bytes);
    decode(&make(&[7; 3200])).expect("correct framing");
    for n in [0, 1600, 3199] {
        assert_rejected(&make(&vec![7; n]), "short", MISSING);
    }
    for n in [3201, 4800] {
        assert_rejected(&make(&vec![7; n]), "extra", TRAILING);
    }
    let mut prefix = vec![0xfd, 0x40, 0x06];
    prefix.extend_from_slice(&[7; 3200]);
    assert_rejected(&make(&prefix), "prefixed", TRAILING);
}

/// A `(4, 2)` bundle with no actions is invalid: its effecting data is rejected whether
/// it is the action count alone or the count followed by flags, with or without payload
/// bytes. A bundle cannot hold zero actions or zero payloads, so the encoder never writes
/// either.
#[test]
fn rejects_opaque_payload_bundles_without_actions() {
    let _init_guard = zakura_test::init();
    const EMPTY: &str = "an empty v7 Orchard-protocol bundle must be omitted";

    let (envelope, index) = opaque_payloads_envelope(1, 1600);
    let flags = envelope.effects[index].2[envelope.effects[index].2.len() - 1601];
    for (effect, case) in [
        (vec![0], "the action count alone"),
        (vec![0, flags], "the action count and flags"),
        (
            [&[0, flags][..], &[0xab; 1600]].concat(),
            "the action count, flags and one payload",
        ),
    ] {
        let mut empty = envelope.clone();
        empty.effects[index].2 = effect;
        assert_rejected(&empty.encode(), case, EMPTY);
    }

    let no_actions: Vec<orchard::AuthorizedAction> = Vec::new();
    assert!(crate::serialization::AtLeastOne::try_from(no_actions).is_err());
    let no_payloads: [&[u8]; 0] = [];
    assert_eq!(
        OpaquePayloads::from_payloads(no_payloads),
        Err(OpaquePayloadError::NoPayloads)
    );
}

#[test]
fn rejects_mismatched_and_unregistered_variants() {
    let _init_guard = zakura_test::init();
    let (envelope, index) = opaque_payloads_envelope(1, 1600);
    let bytes = envelope.encode();
    let has_delta = envelope.deltas.iter().any(|(t, _, _)| *t == IRONWOOD);
    assert!(
        has_delta,
        "the vector's Ironwood bundle has a balancing value"
    );

    // Each map disagreeing with the other two.
    for (maps, case) in [
        ([true, false, false], "a variant 0 delta"),
        ([false, true, false], "variant 0 effecting data"),
        ([false, false, true], "variant 0 authorizing data"),
    ] {
        let mut mismatched = envelope.clone();
        set_variant(&mut mismatched, maps, 0);
        assert_rejected(&mismatched.encode(), case, MIXED_VARIANTS);
    }

    // Variant 0 with opaque payloads has trailing bytes, and variant 2 without them is
    // missing its fixed payloads.
    let mut base = envelope.clone();
    set_variant(&mut base, [true; 3], 0);
    assert_rejected(
        &base.encode(),
        "variant 0 followed by opaque payloads",
        TRAILING,
    );
    let mut missing = envelope.clone();
    let effect = &mut missing.effects[index].2;
    effect.truncate(effect.len() - 1600);
    assert_rejected(
        &missing.encode(),
        "variant 2 without opaque payloads",
        MISSING,
    );
    set_variant(&mut missing, [true; 3], 0);
    decode(&missing.encode()).expect("the same bundle as variant 0 decodes");

    let mut recovery = envelope.clone();
    set_variant(&mut recovery, [true; 3], 3);
    assert_rejected(
        &recovery.encode(),
        "Ironwood recovery before activation",
        "recovery requires NU9",
    );

    for variant in [1, 4] {
        let mut unregistered = envelope.clone();
        set_variant(&mut unregistered, [true; 3], variant);
        assert_rejected(
            &unregistered.encode(),
            &format!("variant {variant}"),
            "the v7 bundle is not registered",
        );
    }
    // A variant above the protocol message size is refused as a `compactSize` first.
    let mut huge = envelope.clone();
    set_variant(&mut huge, [true; 3], u64::from(u32::MAX));
    assert_rejected(
        &huge.encode(),
        "variant u32::MAX",
        "CompactSize larger than protocol message limit",
    );
    decode(&bytes).expect("the unchanged encoding decodes");
}

/// Asserts that `tx` holds opaque payloads no encoding can carry, so it has no encoding,
/// transaction ID, authorizing data commitment or signature digests.
#[track_caller]
fn assert_unencodable(tx: &Transaction, case: &str) {
    assert!(!tx.opaque_payloads_are_encodable(), "{case}");
    assert!(tx.zcash_serialize_to_vec().is_err(), "{case}: encoding");
    assert_eq!(TxIdBuilder::new(tx).txid(), None, "{case}: txid");
    assert!(
        std::panic::catch_unwind(|| tx.hash()).is_err(),
        "{case}: hash"
    );
    assert_eq!(tx.auth_digest(), None, "{case}: authorizing digest");
    if let Some(network_upgrade) = tx.network_upgrade() {
        let previous = Arc::new(vec![previous_output(0, &[]); tx.inputs().len()]);
        assert!(
            tx.sighasher(network_upgrade, previous, &[]).is_err(),
            "{case}: signature digests"
        );
    }
    if matches!(tx, Transaction::V7 { .. }) {
        let previous = previous_outputs(ironwood_vector());
        assert!(
            V7SighashCache::new(tx, &previous, &[]).is_none(),
            "{case}: native signature digests"
        );
    }
}

#[test]
fn only_the_v7_ironwood_bundle_carries_opaque_payloads() {
    let _init_guard = zakura_test::init();
    let carrying_payloads = |mut data: orchard::ShieldedData| {
        let count = data.actions.len();
        set_payloads(&mut data, sample_payloads(1600, count));
        data
    };

    let v6 = Arc::unwrap_or_clone(fake_v6_with_orchard_and_ironwood_actions(
        NetworkUpgrade::Nu6_3,
        1,
        1,
    ));
    assert!(v6.opaque_payloads_are_encodable());
    v6.zcash_serialize_to_vec()
        .expect("the v6 transaction encodes");
    for pool in ["orchard", "ironwood"] {
        let mut tx = v6.clone();
        let Transaction::V6 {
            orchard_shielded_data,
            ironwood_shielded_data,
            ..
        } = &mut tx
        else {
            unreachable!("a v6 transaction");
        };
        match pool {
            "orchard" => {
                *orchard_shielded_data = orchard_shielded_data
                    .take()
                    .map(|data| Box::new(carrying_payloads(*data)))
            }
            _ => *ironwood_shielded_data = ironwood_shielded_data.take().map(carrying_payloads),
        }
        assert_unencodable(&tx, &format!("v6 {pool}"));
    }

    // A v7 Orchard bundle cannot carry them.
    let mut tx = transaction(1, None);
    let Transaction::V7 {
        orchard_shielded_data: Some(orchard),
        ..
    } = &mut tx
    else {
        unreachable!("the vector has an Orchard bundle");
    };
    **orchard = carrying_payloads((**orchard).clone());
    assert_unencodable(&tx, "v7 Orchard");

    // A v7 Ironwood bundle needs exactly one per action.
    let tx = transaction(1, Some(1600));
    assert!(tx.opaque_payloads_are_encodable());
    let ironwood = tx.ironwood_shielded_data().expect("Ironwood").clone();
    assert_eq!(
        ironwood.with_opaque_payloads(sample_payloads(1600, 2)),
        Err(orchard::PayloadCountMismatch {
            actions: 1,
            payloads: 2
        })
    );
    assert_unencodable(&transaction_with_extra_action(), "1 payload for 2 actions");
}

/// A transaction with opaque payloads whose Ironwood bundle gained an action after its
/// opaque payloads were set, so it has two actions and one payload.
fn transaction_with_extra_action() -> Transaction {
    let mut tx = transaction(1, Some(1600));
    let ironwood = ironwood_mut(&mut tx);
    let action = ironwood.actions.first().clone();
    ironwood.actions = vec![action; 2].try_into().expect("two actions");
    ironwood.proof = Halo2Proof(vec![0; orchard::shielded_data::expected_proof_size(2)]);
    assert!(!ironwood.opaque_payloads_match_actions());
    tx
}

/// The opaque payloads count toward the memory attributed to a bundle and to its
/// transaction: the boxed payloads and their bytes.
#[test]
fn opaque_payloads_count_toward_attributed_memory() {
    use crate::memory::{inline_size_bytes, AttributedMemorySize};

    let _init_guard = zakura_test::init();
    let base = transaction(3, None);
    for with_opaque_payloads in [
        transaction(3, Some(1600)),
        decode(&encode(&transaction(3, Some(1600)))).expect("the encoding decodes"),
    ] {
        let expected = inline_size_bytes::<OpaquePayloads>() + 3 * 1600;
        let bundle_size = |tx: &Transaction| {
            tx.ironwood_shielded_data()
                .expect("Ironwood")
                .attributed_memory_size_bytes()
        };
        assert_eq!(
            bundle_size(&with_opaque_payloads) - bundle_size(&base),
            expected
        );
        assert_eq!(
            with_opaque_payloads.attributed_memory_size_bytes()
                - base.attributed_memory_size_bytes(),
            expected
        );
    }
}

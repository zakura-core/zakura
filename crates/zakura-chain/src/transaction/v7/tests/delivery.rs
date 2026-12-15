//! The delivery variant of the Ironwood bundle, `(bundleType 4, bundleVariant 2)`: its
//! encoding, digests and signature digests, as this node computes them.
//!
//! `zcash_primitives` does not know this variant yet, so these tests use only this
//! node's decoder, encoder, digests, and signature digests.

use std::sync::Arc;

use proptest::prelude::*;

use crate::{
    orchard::{self, Delivery, MAX_DELIVERY_LEN},
    parameters::NetworkUpgrade,
    primitives::Halo2Proof,
    serialization::{SerializationError, TrustedPreallocate, ZcashSerialize},
    transaction::{
        arbitrary::fake_v6_with_orchard_and_ironwood_actions,
        txid::TxIdBuilder,
        zip244::{finalize_node_hash, hash_amounts, hash_scriptpubkeys, hasher},
        Transaction,
    },
    transparent,
};

use super::{
    super::{
        digest::ironwood_delivery_digest,
        registry::{BundleKind, IronwoodVariant},
        ShieldedBundle, V7Ref, V7SighashCache,
    },
    common_read, compact_size, decode, encode, previous_output, usize_to_u64,
    vectors::{TestVector, TEST_VECTORS},
    Envelope,
};

/// The Ironwood bundle type.
const IRONWOOD: u64 = 4;

/// The delivery field lengths that the round trip covers: the ends of the range, both
/// sides of the one-byte `compactSize` limit, and ML-KEM ciphertext sizes with and
/// without a 32-byte tag.
const LENGTHS: [usize; 9] = [0, 32, 252, 253, 1088, 1120, 1568, 1600, MAX_DELIVERY_LEN];

/// The first known-answer vector with an Ironwood bundle, which is not a coinbase
/// transaction.
fn ironwood_vector() -> &'static TestVector {
    TEST_VECTORS
        .iter()
        .find(|vector| {
            let envelope = Envelope::parse(&hex::decode(vector.tx).expect("vectors are hex"));
            envelope.effects.iter().any(|(t, _, _)| *t == IRONWOOD)
                && envelope.effects.iter().all(|(t, _, _)| *t != 1)
        })
        .expect("a non-coinbase vector has an Ironwood bundle")
}

/// The outputs that the transparent inputs of `vector` spend.
fn previous_outputs(vector: &TestVector) -> Vec<transparent::Output> {
    vector
        .amounts
        .iter()
        .zip(vector.script_pubkeys)
        .map(|(value, script)| previous_output(*value, &hex::decode(script).expect("hex")))
        .collect()
}

fn ironwood_mut(tx: &mut Transaction) -> &mut orchard::ShieldedData {
    match tx {
        Transaction::V7 {
            ironwood_shielded_data: Some(ironwood),
            ..
        } => ironwood,
        _ => unreachable!("the test transaction has a v7 Ironwood bundle"),
    }
}

/// A delivery field of `len` bytes whose contents depend on `seed`.
fn delivery(len: usize, seed: usize) -> Delivery {
    let bytes = (0..len)
        .map(|i| u8::try_from((i + seed) % 256).expect("reduced modulo 256"))
        .collect();
    Delivery::new(bytes).expect("test lengths are at most MAX_DELIVERY_LEN")
}

/// The Ironwood vector transaction with one action per entry of `lengths`, each a copy
/// of its first action, and a proof of the canonical size for them. With `delivery_data`,
/// action `i` has a delivery field of `lengths[i]` bytes; without it, the bundle is
/// variant 0.
fn transaction(lengths: &[usize], delivery_data: bool) -> Transaction {
    let mut tx = decode(&hex::decode(ironwood_vector().tx).expect("hex")).expect("vectors decode");
    let ironwood = ironwood_mut(&mut tx);
    let action = ironwood.actions.first().clone();
    ironwood.actions = vec![action; lengths.len()]
        .try_into()
        .expect("the tests give at least one length");
    let proof_size = orchard::shielded_data::expected_proof_size(lengths.len());
    ironwood.proof = Halo2Proof(vec![0; proof_size]);
    if delivery_data {
        let fields = lengths
            .iter()
            .enumerate()
            .map(|(seed, len)| delivery(*len, seed))
            .collect();
        set_fields(ironwood, fields);
    }
    tx
}

/// Gives `bundle` the delivery fields `fields`, one per action.
fn set_fields(bundle: &mut orchard::ShieldedData, fields: Vec<Delivery>) {
    *bundle = bundle
        .clone()
        .with_delivery(fields.try_into().expect("a bundle has an action"))
        .expect("the tests give one field per action");
}

/// `count` empty delivery fields.
fn empty_fields(count: usize) -> Vec<Delivery> {
    vec![Delivery::default(); count]
}

/// The Ironwood entries of the three maps of `bytes`, as `(variant, payload)`; the delta
/// has no payload.
fn ironwood_entries(bytes: &[u8]) -> Vec<(&'static str, u64, Vec<u8>)> {
    let envelope = Envelope::parse(bytes);
    let deltas = envelope
        .deltas
        .iter()
        .filter(|(t, _, _)| *t == IRONWOOD)
        .map(|(_, v, _)| ("delta", *v, Vec::new()));
    let effects = envelope
        .effects
        .iter()
        .filter(|(t, _, _)| *t == IRONWOOD)
        .map(|(_, v, p)| ("effect", *v, p.clone()));
    let auths = envelope
        .auths
        .iter()
        .filter(|(t, _, _)| *t == IRONWOOD)
        .map(|(_, v, p)| ("auth", *v, p.clone()));
    deltas.chain(effects).chain(auths).collect()
}

/// The wire encoding of the delivery fields of `tx`'s Ironwood bundle.
fn delivery_encoding(tx: &Transaction) -> Vec<u8> {
    tx.ironwood_shielded_data()
        .and_then(orchard::ShieldedData::delivery)
        .expect("the bundle has delivery fields")
        .iter()
        .flat_map(|entry| {
            entry
                .zcash_serialize_to_vec()
                .expect("writing to a Vec cannot fail")
        })
        .collect()
}

#[track_caller]
fn assert_round_trips(lengths: &[usize]) {
    let tx = transaction(lengths, true);
    let bytes = encode(&tx);
    assert_eq!(
        decode(&bytes).expect("the encoding decodes"),
        tx,
        "{lengths:?}"
    );
    assert_eq!(tx.zcash_serialized_size(), bytes.len());

    // Every Ironwood entry names variant 2. The effecting data is variant 0's followed by
    // the delivery fields, and the authorizing data is variant 0's.
    let base = encode(&transaction(lengths, false));
    let base_entries = ironwood_entries(&base);
    let entries = ironwood_entries(&bytes);
    assert_eq!(entries.len(), base_entries.len());
    for ((map, variant, payload), (base_map, base_variant, base_payload)) in
        entries.iter().zip(&base_entries)
    {
        assert_eq!((map, *variant, *base_variant), (base_map, 2, 0));
        let expected = match *map {
            "effect" => [base_payload.clone(), delivery_encoding(&tx)].concat(),
            _ => base_payload.clone(),
        };
        assert_eq!(payload, &expected, "{map} of {lengths:?}");
    }
}

#[test]
fn each_delivery_length_round_trips() {
    let _init_guard = zakura_test::init();
    for len in LENGTHS {
        assert_round_trips(&[len]);
    }
}

#[test]
fn mixed_delivery_lengths_round_trip() {
    let _init_guard = zakura_test::init();
    assert_round_trips(&[0, MAX_DELIVERY_LEN, 1, 253, 1088]);
    assert_round_trips(&[0, 0, 0]);
    assert_round_trips(&LENGTHS);
}

#[test]
fn the_variant_follows_the_delivery_fields() {
    let _init_guard = zakura_test::init();
    let delivery_variant = BundleKind::Ironwood(IronwoodVariant::Delivery);
    for (delivery_data, kind) in [
        (false, BundleKind::Ironwood(IronwoodVariant::Base)),
        (true, delivery_variant),
    ] {
        let tx = transaction(&[32], delivery_data);
        assert!(tx.v7_bundles().contains(&kind), "{kind:?}");
        let deltas = tx.value_pool_deltas().expect("v7 has value pool deltas");
        let ironwood_deltas: Vec<_> = deltas
            .iter()
            .filter(|(bundle, _)| matches!(bundle, BundleKind::Ironwood(_)))
            .map(|(bundle, _)| *bundle)
            .collect();
        assert_eq!(
            ironwood_deltas,
            [kind],
            "the vector's Ironwood bundle has a delta"
        );
    }
    assert_eq!(delivery_variant.id(), (4, 2));
}

/// Hashes the Ironwood bundle's signature digests that the native cache computes.
fn ironwood_sighashes(tx: &Transaction) -> Vec<[u8; 32]> {
    let cache = V7SighashCache::new(tx, &previous_outputs(ironwood_vector()), &[])
        .expect("the transaction is v7");
    let sighashes = cache
        .shielded(ShieldedBundle::Ironwood)
        .expect("the transaction has an Ironwood bundle");
    let count = tx.ironwood_shielded_data().expect("Ironwood").actions.len();
    (0..count)
        .map(|index| {
            sighashes
                .spend_auth(index)
                .expect("each action has a digest")
        })
        .chain([sighashes.binding()])
        .collect()
}

/// The Ironwood `bundle_auth_digest` of `tx`.
fn ironwood_auth_digest(tx: &Transaction) -> [u8; 32] {
    V7Ref::of(tx)
        .expect("v7")
        .auth_digests()
        .into_iter()
        .find_map(|(bundle, digest)| matches!(bundle, BundleKind::Ironwood(_)).then_some(digest))
        .expect("the transaction has Ironwood authorizing data")
}

#[test]
fn digests_commit_to_the_variant_and_the_delivery_fields() {
    let _init_guard = zakura_test::init();
    let lengths = [32, 0, 1088];
    let base = transaction(&lengths, false);
    let with_delivery = transaction(&lengths, true);
    let mut changed = with_delivery.clone();
    let ironwood = ironwood_mut(&mut changed);
    let mut fields = ironwood.delivery().expect("delivery fields").to_vec();
    let mut bytes = fields[2].as_bytes().to_vec();
    bytes[1087] ^= 1;
    fields[2] = Delivery::new(bytes).expect("same length");
    set_fields(ironwood, fields);

    // The variant and every delivery byte change the transaction identifier.
    assert_ne!(base.hash(), with_delivery.hash());
    assert_ne!(with_delivery.hash(), changed.hash());

    // The Ironwood authorizing data, and so its digest, is the same in both variants and
    // does not depend on the delivery fields. The authorizing data commitment still
    // differs between the variants, because it names each bundle's variant.
    assert_eq!(
        ironwood_auth_digest(&base),
        ironwood_auth_digest(&with_delivery)
    );
    assert_ne!(base.auth_digest(), with_delivery.auth_digest());
    assert_eq!(with_delivery.auth_digest(), changed.auth_digest());

    // Every Ironwood signature digest changes with the variant and with each byte.
    let [base_sighashes, sighashes, changed_sighashes] =
        [&base, &with_delivery, &changed].map(ironwood_sighashes);
    for (index, digest) in sighashes.iter().enumerate() {
        assert_ne!(*digest, base_sighashes[index], "signature {index}");
        assert_ne!(*digest, changed_sighashes[index], "signature {index}");
    }
}

/// The Ironwood effects digest of the delivery variant is variant 0's computation with
/// `ironwood_delivery_digest` appended after the flags, and its signatures name
/// `(4, 2)`.
#[test]
fn delivery_digests_have_the_specified_shape() {
    let _init_guard = zakura_test::init();
    let tx = transaction(&[0, 253], true);
    let ironwood = tx.ironwood_shielded_data().expect("Ironwood");
    let v7 = V7Ref::of(&tx).expect("v7");

    let mut h = hasher(b"ZTxIdIronwd_Hash");
    for digest in crate::transaction::zip244::hash_bundle_actions(
        ironwood,
        crate::transaction::zip244::BundleCommitmentFormat::IronwoodV6,
    ) {
        h.update(digest.as_bytes());
    }
    h.update(&[ironwood.flags.bits()]);
    h.update(&ironwood_delivery_digest(
        ironwood.delivery().expect("delivery fields"),
    ));
    let effects = v7.effects_digests();
    assert!(effects.contains(&(
        BundleKind::Ironwood(IronwoodVariant::Delivery),
        finalize_node_hash(h)
    )));

    // The binding signature digest: the shared prefix, then the bundle identifier
    // `(4, 2)` as two compactSizes, with no position.
    let previous = previous_outputs(ironwood_vector());
    let mut h = hasher(b"ZcashSigHash_v7_");
    h.update(&[0]);
    h.update(&tx.hash().0);
    h.update(hash_amounts(&previous).as_bytes());
    h.update(hash_scriptpubkeys(&previous).as_bytes());
    h.update(hasher(b"ZTxPqSpentOutHsh").finalize().as_bytes());
    h.update(&[4, 2]);
    assert_eq!(
        ironwood_sighashes(&tx).last(),
        Some(&finalize_node_hash(h)),
        "the binding signature digest"
    );
}

/// `ironwood_delivery_digest` of hand-built inputs, against an independent BLAKE2b-256
/// call and a fixed answer.
#[test]
fn delivery_digest_known_answers() {
    let _init_guard = zakura_test::init();
    let independent = |wire: &[u8]| {
        blake2b_simd::Params::new()
            .hash_length(32)
            .personal(b"ZTxIdIrnDlvrHash")
            .hash(wire)
            .as_bytes()
            .to_vec()
    };
    let field = |bytes: &[u8]| Delivery::new(bytes.to_vec()).expect("short");
    for (fields, wire, expected) in [
        (
            vec![field(&[])],
            vec![0x00],
            "b71baed486acb35efd4766a0b3a13584ca320bdce9329c54b013c51351cbdccc",
        ),
        (
            vec![field(&[]), field(&[0xab]), field(&[0x00, 0x01, 0x02])],
            vec![0x00, 0x01, 0xab, 0x03, 0x00, 0x01, 0x02],
            "94f034a4814396f250f554b0cf144d44c81d86a5ce4129d442ba498ac0db4874",
        ),
    ] {
        let digest = ironwood_delivery_digest(&fields);
        assert_eq!(digest.to_vec(), independent(&wire));
        assert_eq!(hex::encode(digest), expected);
        assert_common_answers(fields, expected);
    }
}

/// Checks that `zcash_primitives` gives a NU9 transaction whose Ironwood bundle has the
/// delivery fields `fields` the specified Ironwood effects digest around the fixed
/// `ironwood_delivery_digest` answer `expected`, and the same transaction identifier
/// and authorizing data commitment as this node.
#[track_caller]
fn assert_common_answers(fields: Vec<Delivery>, expected: &str) {
    let mut tx = transaction(&vec![0; fields.len()], false);
    set_fields(ironwood_mut(&mut tx), fields);
    let Transaction::V7 {
        network_upgrade, ..
    } = &mut tx
    else {
        unreachable!("the test transaction is v7");
    };
    *network_upgrade = NetworkUpgrade::Nu9;

    let common = common_read(&encode(&tx)).expect("zcash_primitives decodes (4, 2) in NU9");
    assert_eq!(*common.txid().as_ref(), tx.hash().0);
    assert_eq!(
        common.auth_commitment().as_bytes(),
        tx.auth_digest().expect("v7").0
    );

    let bundle = common.ironwood_bundle().expect("an Ironwood bundle");
    let common_effects = ::orchard::bundle::commitments::hash_v7_ironwood_delivery_effects(
        bundle.actions().iter(),
        tx.ironwood_flags().expect("Ironwood").bits(),
        bundle.delivery().expect("delivery fields"),
    );
    let ironwood = tx.ironwood_shielded_data().expect("Ironwood");
    let mut h = hasher(b"ZTxIdIronwd_Hash");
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

/// The encoding of [`transaction`] with delivery fields of `lengths`, split into its
/// maps, and the position of the Ironwood effecting entry.
fn delivery_envelope(lengths: &[usize]) -> (Envelope, usize) {
    let envelope = Envelope::parse(&encode(&transaction(lengths, true)));
    let index = envelope
        .effects
        .iter()
        .position(|(t, _, _)| *t == IRONWOOD)
        .expect("Ironwood effecting data");
    (envelope, index)
}

/// Replaces the delivery fields of a [`delivery_envelope`] payload, which has
/// `delivery_len` bytes of them, with `fields`.
fn with_fields(
    mut envelope: Envelope,
    index: usize,
    delivery_len: usize,
    fields: &[u8],
) -> Vec<u8> {
    let payload = &mut envelope.effects[index].2;
    payload.truncate(payload.len() - delivery_len);
    payload.extend_from_slice(fields);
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

const TOO_LONG: &str = "an Ironwood delivery field is longer than MAX_DELIVERY_LEN";
const TRAILING: &str = "trailing bytes in a v7 bundle payload";
const MISSING: &str = "Vector exceeds available input";
const MIXED_VARIANTS: &str = "v7 entries for one bundle type must use the same variant";

#[test]
fn rejects_malformed_delivery_fields() {
    let _init_guard = zakura_test::init();

    // One action with an empty field: its encoding is the single byte 0.
    let (envelope, index) = delivery_envelope(&[0]);
    let fields = |fields: &[u8]| with_fields(envelope.clone(), index, 1, fields);
    decode(&fields(&[0])).expect("the unchanged encoding decodes");

    let too_long = [compact_size(2049), vec![7; 2049]].concat();
    assert_rejected(&fields(&too_long), "2049 bytes", TOO_LONG);
    // The length is checked before the bytes are read: a length far beyond the input is
    // rejected for its size, not for the missing bytes.
    assert_rejected(&fields(&compact_size(0xffff)), "a huge length", TOO_LONG);
    assert_rejected(
        &fields(&compact_size(2049)),
        "2049 bytes, without the bytes",
        TOO_LONG,
    );

    // 5 encoded in three bytes instead of one.
    assert_rejected(
        &fields(&[0xfd, 0x05, 0x00, 1, 2, 3, 4, 5]),
        "non-canonical length",
        "non-canonical CompactSize",
    );
    assert_rejected(
        &fields(&[0x20, 0, 0]),
        "truncated field",
        "Byte vector exceeds available input",
    );
    assert_rejected(&fields(&[]), "missing field", MISSING);
    assert_rejected(&fields(&[0, 0]), "an extra field", TRAILING);
    assert_rejected(&fields(&[0, 0xff]), "a trailing byte", TRAILING);

    // Two actions need two fields.
    let (two, index) = delivery_envelope(&[0, 0]);
    decode(&with_fields(two.clone(), index, 2, &[0, 0])).expect("two empty fields decode");
    assert_rejected(
        &with_fields(two, index, 2, &[0]),
        "one field for two actions",
        MISSING,
    );
}

#[test]
fn rejects_mismatched_and_unregistered_variants() {
    let _init_guard = zakura_test::init();
    let (envelope, index) = delivery_envelope(&[32]);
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

    // Variant 0 with delivery fields has trailing bytes, and variant 2 without them is
    // missing its fields.
    let mut base = envelope.clone();
    set_variant(&mut base, [true; 3], 0);
    assert_rejected(
        &base.encode(),
        "variant 0 followed by delivery fields",
        TRAILING,
    );
    let mut missing = envelope.clone();
    let effect = &mut missing.effects[index].2;
    effect.truncate(effect.len() - 33);
    assert_rejected(
        &missing.encode(),
        "variant 2 without delivery fields",
        MISSING,
    );
    set_variant(&mut missing, [true; 3], 0);
    decode(&missing.encode()).expect("the same bundle as variant 0 decodes");

    for variant in [1, 3, 4] {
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

/// Asserts that `tx` holds delivery fields no encoding can carry, so it has no encoding,
/// transaction ID, authorizing data commitment or signature digests.
#[track_caller]
fn assert_unencodable(tx: &Transaction, case: &str) {
    assert!(!tx.delivery_is_encodable(), "{case}");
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
fn only_the_v7_ironwood_bundle_carries_delivery_fields() {
    let _init_guard = zakura_test::init();
    let carrying_fields = |mut data: orchard::ShieldedData| {
        let count = data.actions.len();
        set_fields(&mut data, empty_fields(count));
        data
    };

    let v6 = Arc::unwrap_or_clone(fake_v6_with_orchard_and_ironwood_actions(
        NetworkUpgrade::Nu6_3,
        1,
        1,
    ));
    assert!(v6.delivery_is_encodable());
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
                    .map(|data| Box::new(carrying_fields(*data)))
            }
            _ => *ironwood_shielded_data = ironwood_shielded_data.take().map(carrying_fields),
        }
        assert_unencodable(&tx, &format!("v6 {pool}"));
    }

    // A v7 Orchard bundle cannot carry them.
    let mut tx = transaction(&[0], false);
    let Transaction::V7 {
        orchard_shielded_data: Some(orchard),
        ..
    } = &mut tx
    else {
        unreachable!("the vector has an Orchard bundle");
    };
    **orchard = carrying_fields((**orchard).clone());
    assert_unencodable(&tx, "v7 Orchard");

    // A v7 Ironwood bundle needs exactly one per action.
    let tx = transaction(&[0], true);
    assert!(tx.delivery_is_encodable());
    let ironwood = tx.ironwood_shielded_data().expect("Ironwood").clone();
    assert_eq!(
        ironwood.with_delivery(empty_fields(2).try_into().expect("two fields")),
        Err(orchard::DeliveryCountMismatch {
            actions: 1,
            fields: 2
        })
    );
    assert_unencodable(&transaction_with_extra_action(), "1 field for 2 actions");
}

/// A delivery-variant transaction whose Ironwood bundle gained an action after its
/// delivery fields were set, so it has two actions and one field.
fn transaction_with_extra_action() -> Transaction {
    let mut tx = transaction(&[0], true);
    let ironwood = ironwood_mut(&mut tx);
    let action = ironwood.actions.first().clone();
    ironwood.actions = vec![action; 2].try_into().expect("two actions");
    ironwood.proof = Halo2Proof(vec![0; orchard::shielded_data::expected_proof_size(2)]);
    assert!(!ironwood.delivery_matches_actions());
    tx
}

/// The delivery fields count toward the memory attributed to a bundle and to its
/// transaction: the boxed list, one slot per field, and each field's bytes.
#[test]
fn delivery_fields_count_toward_attributed_memory() {
    use crate::memory::{inline_size_bytes, AttributedMemorySize};

    let _init_guard = zakura_test::init();
    let lengths = [32, 0, 1088];
    let base = transaction(&lengths, false);
    let with_delivery = transaction(&lengths, true);
    let field_bytes: u64 = lengths.iter().map(|len| usize_to_u64(*len)).sum();
    let expected = inline_size_bytes::<crate::serialization::AtLeastOne<Delivery>>()
        + 3 * inline_size_bytes::<Delivery>()
        + field_bytes;

    let bundle_size = |tx: &Transaction| {
        tx.ironwood_shielded_data()
            .expect("Ironwood")
            .attributed_memory_size_bytes()
    };
    assert_eq!(bundle_size(&with_delivery) - bundle_size(&base), expected);
    assert_eq!(
        with_delivery.attributed_memory_size_bytes() - base.attributed_memory_size_bytes(),
        expected
    );
}

/// A delivery field's `Debug` output shows its length and first bytes only.
#[test]
fn delivery_debug_output_is_short() {
    let field = Delivery::new((0..=255).cycle().take(MAX_DELIVERY_LEN).collect()).expect("fits");
    assert_eq!(
        format!("{field:?}"),
        r#"Delivery { len: 2048, prefix: "0001020304050607" }"#
    );
    assert_eq!(
        format!("{:?}", Delivery::default()),
        r#"Delivery { len: 0, prefix: "" }"#
    );
}

#[test]
fn delivery_fields_are_bounded() {
    let _init_guard = zakura_test::init();
    assert_eq!(
        Delivery::max_allocation(),
        orchard::Action::max_allocation()
    );
    assert_eq!(
        usize_to_u64(
            Delivery::default()
                .zcash_serialize_to_vec()
                .expect("Vec")
                .len()
        ),
        Delivery::min_serialized_size()
    );
    assert!(Delivery::new(vec![0; MAX_DELIVERY_LEN]).is_ok());
    assert!(Delivery::new(vec![0; MAX_DELIVERY_LEN + 1]).is_err());
    assert!(
        serde_json::from_str::<Delivery>(&format!("{:?}", vec![0u8; MAX_DELIVERY_LEN + 1]))
            .is_err()
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// Every generated delivery-variant transaction round trips through this node's
    /// encoding, and its digests do not depend on how it was built.
    #[test]
    fn delivery_variant_round_trips(tx in Transaction::v7_ironwood_delivery_strategy()) {
        let _init_guard = zakura_test::init();
        let ironwood = tx.ironwood_shielded_data().expect("the strategy adds an Ironwood bundle");
        prop_assert_eq!(
            ironwood.delivery().map(<[Delivery]>::len),
            Some(ironwood.actions.len())
        );
        let bytes = encode(&tx);
        let decoded = decode(&bytes).expect("generated transactions decode");
        prop_assert_eq!(&decoded, &tx);
        prop_assert_eq!(decoded.hash(), tx.hash());
        prop_assert_eq!(decoded.auth_digest(), tx.auth_digest());
        prop_assert!(ironwood_entries(&bytes).iter().all(|(_, variant, _)| *variant == 2));
    }
}

/// Deserializing a bundle checks its delivery field count as
/// [`orchard::ShieldedData::with_delivery`] does, so a bundle with too many or too few
/// fields never reaches the encoder or the digests.
#[test]
fn deserialized_delivery_fields_match_the_actions() {
    let tx = transaction(&[3, 0, 7], true);
    let Transaction::V7 {
        ironwood_shielded_data: Some(bundle),
        ..
    } = &tx
    else {
        unreachable!("the test transaction has a v7 Ironwood bundle")
    };
    let json = serde_json::to_value(bundle).expect("a bundle serializes to JSON");
    let decoded: orchard::ShieldedData =
        serde_json::from_value(json.clone()).expect("a bundle with a field per action decodes");
    assert_eq!(&decoded, &**bundle);

    let mut base_tx = transaction(&[3, 0, 7], false);
    let base = ironwood_mut(&mut base_tx).clone();
    let base_json = serde_json::to_value(&base).expect("a bundle serializes to JSON");
    assert!(base_json.get("delivery").is_none());
    assert_eq!(
        serde_json::from_value::<orchard::ShieldedData>(base_json).expect("variant 0 decodes"),
        base,
    );

    for change in [-1, 1] {
        let mut json = json.clone();
        let fields = json["delivery"]
            .as_array_mut()
            .expect("the delivery fields serialize as a sequence");
        if change < 0 {
            fields.pop();
        } else {
            fields.push(fields[0].clone());
        }
        let error = serde_json::from_value::<orchard::ShieldedData>(json)
            .expect_err("a bundle with a different number of fields is refused");
        assert!(
            error
                .to_string()
                .contains("3 actions needs 3 delivery fields"),
            "{error}"
        );
    }
}

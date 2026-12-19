//! The delivery variant of the Ironwood bundle, `(bundleType 4, bundleVariant 2)`: its
//! encoding, digests and signature digests, as this node computes them.
//!
//! Its effecting data is variant 0's followed by one `compactSize` entry length,
//! `opaquePayloadLen`, and one entry of exactly that length per action. Apart from
//! [`common_agrees_with_the_delivery_digest_known_answers`], these tests use only this
//! node's decoder, encoder, digests and signature digests.

use std::sync::Arc;

use proptest::prelude::*;

use crate::{
    orchard::{self, Delivery, DeliveryError, MAX_DELIVERY_LEN},
    parameters::NetworkUpgrade,
    primitives::Halo2Proof,
    serialization::{SerializationError, ZcashSerialize},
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
        digest::{ironwood_delivery_digest, ironwood_delivery_entry_hash},
        registry::{BundleKind, IronwoodVariant},
        ShieldedBundle, V7Ref, V7SighashCache,
    },
    common_read, compact_size, decode, encode, previous_output, usize_to_u64,
    vectors::{TestVector, TEST_VECTORS},
    Envelope,
};

/// The Ironwood bundle type.
const IRONWOOD: u64 = 4;

/// The entry lengths that the round trip covers: the ends of the range, both sides of
/// the one-byte `compactSize` limit and of the first fee chunk, and ML-KEM ciphertext
/// sizes with and without a 32-byte tag.
const LENGTHS: [usize; 12] = [
    0,
    1,
    32,
    252,
    253,
    499,
    500,
    501,
    1088,
    1120,
    1568,
    MAX_DELIVERY_LEN,
];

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

/// `count` delivery entries of `len` bytes each, distinct when nonempty.
fn entries(len: usize, count: usize) -> Delivery {
    Delivery::new((0..count).map(|seed| {
        (0..len)
            .map(|i| u8::try_from((i + 7 * seed) % 256).expect("reduced modulo 256"))
            .collect::<Vec<u8>>()
    }))
    .expect("the tests use at least one entry of a valid length")
}

/// The Ironwood vector transaction with `actions` actions, each a copy of its first
/// action, and a proof of the canonical size for them. With `entry_len`, each action has
/// a delivery entry of that many bytes; without it, the bundle is variant 0.
fn transaction(actions: usize, entry_len: Option<usize>) -> Transaction {
    let mut tx = decode(&hex::decode(ironwood_vector().tx).expect("hex")).expect("vectors decode");
    let ironwood = ironwood_mut(&mut tx);
    let action = ironwood.actions.first().clone();
    ironwood.actions = vec![action; actions]
        .try_into()
        .expect("the tests use at least one action");
    let proof_size = orchard::shielded_data::expected_proof_size(actions);
    ironwood.proof = Halo2Proof(vec![0; proof_size]);
    if let Some(len) = entry_len {
        set_entries(ironwood, entries(len, actions));
    }
    tx
}

/// Gives `bundle` the delivery entries `delivery`, one per action.
fn set_entries(bundle: &mut orchard::ShieldedData, delivery: Delivery) {
    *bundle = bundle
        .clone()
        .with_delivery(delivery)
        .expect("the tests give one entry per action");
}

/// The Ironwood entries of the three maps of `bytes`, as `(map, variant, payload)`; the
/// delta has no payload.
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

/// The delivery part of the effecting data of `tx`'s Ironwood bundle, built by hand: the
/// entry length as a `compactSize`, then the entries with no length of their own.
fn delivery_encoding(tx: &Transaction) -> Vec<u8> {
    let delivery = tx
        .ironwood_shielded_data()
        .and_then(orchard::ShieldedData::delivery)
        .expect("the bundle has delivery entries");
    let mut bytes = compact_size(usize_to_u64(delivery.entry_len()));
    for entry in delivery.entries() {
        bytes.extend_from_slice(entry);
    }
    bytes
}

#[track_caller]
fn assert_round_trips(actions: usize, entry_len: usize) {
    let tx = transaction(actions, Some(entry_len));
    let bytes = encode(&tx);
    let case = format!("{actions} entries of {entry_len} bytes");
    assert_eq!(decode(&bytes).expect("the encoding decodes"), tx, "{case}");
    assert_eq!(tx.zcash_serialized_size(), bytes.len(), "{case}");

    // Every Ironwood entry names variant 2. The effecting data is variant 0's followed by
    // the entry length and the entries, and the authorizing data is variant 0's.
    let base = encode(&transaction(actions, None));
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
        assert_eq!(payload, &expected, "{map} of {case}");
    }
}

#[test]
fn each_entry_length_round_trips() {
    let _init_guard = zakura_test::init();
    for len in LENGTHS {
        assert_round_trips(1, len);
        assert_round_trips(3, len);
    }
}

#[test]
fn the_variant_follows_the_delivery_entries() {
    let _init_guard = zakura_test::init();
    let delivery_variant = BundleKind::Ironwood(IronwoodVariant::Delivery);
    for (entry_len, kind) in [
        (None, BundleKind::Ironwood(IronwoodVariant::Base)),
        (Some(0), delivery_variant),
        (Some(32), delivery_variant),
    ] {
        let tx = transaction(1, entry_len);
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
fn digests_commit_to_the_variant_and_the_delivery_entries() {
    let _init_guard = zakura_test::init();
    let base = transaction(3, None);
    let empty = transaction(3, Some(0));
    let with_delivery = transaction(3, Some(1088));
    let mut changed = with_delivery.clone();
    let ironwood = ironwood_mut(&mut changed);
    let mut changed_entries: Vec<Vec<u8>> = ironwood
        .delivery()
        .expect("delivery entries")
        .entries()
        .map(<[u8]>::to_vec)
        .collect();
    changed_entries[2][1087] ^= 1;
    set_entries(
        ironwood,
        Delivery::new(changed_entries).expect("same lengths"),
    );

    // The variant and every delivery byte change the transaction identifier.
    assert_ne!(base.hash(), empty.hash());
    assert_ne!(empty.hash(), with_delivery.hash());
    assert_ne!(base.hash(), with_delivery.hash());
    assert_ne!(with_delivery.hash(), changed.hash());

    // The Ironwood authorizing data, and so its digest, is the same in both variants and
    // does not depend on the delivery entries. The authorizing data commitment still
    // differs between the variants, because it names each bundle's variant.
    assert_eq!(
        ironwood_auth_digest(&base),
        ironwood_auth_digest(&with_delivery)
    );
    assert_ne!(base.auth_digest(), with_delivery.auth_digest());
    assert_ne!(base.auth_digest(), empty.auth_digest());
    assert_eq!(empty.auth_digest(), with_delivery.auth_digest());
    assert_eq!(with_delivery.auth_digest(), changed.auth_digest());

    // Every Ironwood signature digest changes with the variant and with each byte.
    let [base_sighashes, empty_sighashes, sighashes, changed_sighashes] =
        [&base, &empty, &with_delivery, &changed].map(ironwood_sighashes);
    for (index, digest) in sighashes.iter().enumerate() {
        assert_ne!(
            base_sighashes[index], empty_sighashes[index],
            "signature {index}"
        );
        assert_ne!(*digest, empty_sighashes[index], "signature {index}");
        assert_ne!(*digest, base_sighashes[index], "signature {index}");
        assert_ne!(*digest, changed_sighashes[index], "signature {index}");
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

/// `ironwood_opaque_payloads_digest` computed without this node's digest code: the entry length
/// as a `compactSize`, followed by the hash of each entry.
fn independent_delivery_digest(entry_len: usize, entries: &[Vec<u8>]) -> [u8; 32] {
    let mut input = compact_size(usize_to_u64(entry_len));
    for entry in entries {
        input.extend_from_slice(&blake2b_256(b"ZTxIdIrnPaylLeaf", entry));
    }
    blake2b_256(b"ZTxIdIrnPaylList", &input)
}

/// The Ironwood effects digest of the delivery variant is variant 0's computation with
/// `ironwood_opaque_payloads_digest` appended after the flags, and its signatures name
/// `(4, 2)`.
#[test]
fn delivery_digests_have_the_specified_shape() {
    let _init_guard = zakura_test::init();
    let tx = transaction(2, Some(253));
    let ironwood = tx.ironwood_shielded_data().expect("Ironwood");
    let delivery = ironwood.delivery().expect("delivery entries");
    let v7 = V7Ref::of(&tx).expect("v7");

    let entries: Vec<Vec<u8>> = delivery.entries().map(<[u8]>::to_vec).collect();
    assert_eq!(
        ironwood_delivery_digest(delivery),
        independent_delivery_digest(253, &entries)
    );

    let mut h = hasher(b"ZTxIdIrnV2Effect");
    for digest in crate::transaction::zip244::hash_bundle_actions(
        ironwood,
        crate::transaction::zip244::BundleCommitmentFormat::IronwoodV6,
    ) {
        h.update(digest.as_bytes());
    }
    h.update(&[ironwood.flags.bits()]);
    h.update(&independent_delivery_digest(253, &entries));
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

/// The known answers for `ironwood_opaque_payloads_digest`, computed by an independent
/// implementation: the entries, and the digest as hex.
fn delivery_known_answers() -> [(Vec<Vec<u8>>, &'static str); 5] {
    [
        (
            vec![vec![]],
            "3332c73ec9a9a670f3790d5d0339362df480cdebc1edae64c3c7e769131f1866",
        ),
        (
            vec![vec![], vec![]],
            "81fce9976a3f733d0afe234659e924feb918443ef2f3147566144dfe7a95fd98",
        ),
        (
            vec![vec![0xab]],
            "6e62d9b371e04dc4a195df6ada5712ed3264459e39dea9b0522f6b1fd57bd9ae",
        ),
        (
            vec![vec![0x00, 0x01, 0x02], vec![0x03, 0x04, 0x05]],
            "ef007728c251d63cf3e1592afaecf6f652879d9cec4df154a06c208fbd1cb90c",
        ),
        (
            vec![vec![0x01; 1088], vec![0x02; 1088]],
            "452a7c7621d1e8e19a164875e51b07cd5105b9d586dd402e8b4e785884a22bb5",
        ),
    ]
}

/// `ironwood_opaque_payloads_digest` and the entry hash give the known answers, which a plain
/// BLAKE2b-256 computation of the specification also gives.
#[test]
fn delivery_digest_known_answers() {
    let _init_guard = zakura_test::init();
    assert_eq!(
        hex::encode(ironwood_delivery_entry_hash(&[0xab])),
        "3e3aeb819e5e96c1140f1490d52aa82e04bb388ec2158af3dfe540d8c5de944e"
    );
    for (entries, expected) in delivery_known_answers() {
        let delivery = Delivery::new(&entries).expect("the known answers are valid");
        let digest = ironwood_delivery_digest(&delivery);
        assert_eq!(
            digest,
            independent_delivery_digest(delivery.entry_len(), &entries)
        );
        assert_eq!(hex::encode(digest), expected);
    }
}

/// `zcash_primitives` gives a NU9 transaction whose Ironwood bundle has the entries of
/// each known answer the specified Ironwood effects digest around that answer, and the
/// same transaction identifier and authorizing data commitment as this node.
#[test]
fn common_agrees_with_the_delivery_digest_known_answers() {
    let _init_guard = zakura_test::init();
    for (entries, expected) in delivery_known_answers() {
        let mut tx = transaction(entries.len(), None);
        set_entries(
            ironwood_mut(&mut tx),
            Delivery::new(&entries).expect("the known answers are valid"),
        );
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
            bundle.delivery().expect("delivery entries"),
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

/// The encoding of [`transaction`] with `actions` entries of `entry_len` bytes, split into
/// its maps, and the position of the Ironwood effecting entry.
fn delivery_envelope(actions: usize, entry_len: usize) -> (Envelope, usize) {
    let envelope = Envelope::parse(&encode(&transaction(actions, Some(entry_len))));
    let index = envelope
        .effects
        .iter()
        .position(|(t, _, _)| *t == IRONWOOD)
        .expect("Ironwood effecting data");
    (envelope, index)
}

/// Replaces the last `delivery_len` bytes of the Ironwood effecting data of a
/// [`delivery_envelope`], its entry length and entries, with `delivery`.
fn with_delivery_bytes(
    mut envelope: Envelope,
    index: usize,
    delivery_len: usize,
    delivery: &[u8],
) -> Vec<u8> {
    let payload = &mut envelope.effects[index].2;
    payload.truncate(payload.len() - delivery_len);
    payload.extend_from_slice(delivery);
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

/// Asserts that decoding `bytes` fails because a bundle payload ends before the entry
/// length.
#[track_caller]
fn assert_ends_early(bytes: &[u8], case: &str) {
    match decode(bytes) {
        Err(SerializationError::Io(error)) => {
            assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof, "{case}")
        }
        other => panic!("{case}: expected the payload to end early, got {other:?}"),
    }
}

const TOO_LONG: &str = "an Ironwood bundle's delivery entry length is above MAX_DELIVERY_LEN";
const NON_CANONICAL: &str = "non-canonical CompactSize";
const TRAILING: &str = "trailing bytes in a v7 bundle payload";
const MISSING: &str = "Byte vector exceeds available input";
const MIXED_VARIANTS: &str = "v7 entries for one bundle type must use the same variant";

#[test]
fn rejects_malformed_delivery_entries() {
    let _init_guard = zakura_test::init();

    // Two actions with 3-byte entries: the length byte 3 and six entry bytes.
    let (envelope, index) = delivery_envelope(2, 3);
    let delivery = |bytes: &[u8]| with_delivery_bytes(envelope.clone(), index, 7, bytes);
    let valid = [3, 1, 2, 3, 4, 5, 6];
    decode(&delivery(&valid)).expect("two 3-byte entries decode");

    decode(&delivery(&[0])).expect("one empty entry per action");
    assert_rejected(
        &delivery(&[0xfd, 0, 0]),
        "a non-canonical zero",
        NON_CANONICAL,
    );
    assert_rejected(
        &delivery(&[0, 1, 2, 3, 4, 5, 6]),
        "a zero length followed by bytes",
        TRAILING,
    );

    // A length above the maximum is rejected before the entries are read: with the
    // entries, without them, and far beyond the input.
    let too_long = [compact_size(2049), vec![7; 2 * 2049]].concat();
    assert_rejected(&delivery(&too_long), "2049 bytes", TOO_LONG);
    assert_rejected(
        &delivery(&compact_size(2049)),
        "2049 bytes, without the entries",
        TOO_LONG,
    );
    assert_rejected(&delivery(&compact_size(0xffff)), "a huge length", TOO_LONG);

    // The length 3 encoded in each wider `compactSize` form.
    for (prefix, width) in [
        (vec![0xfd, 3, 0], "three bytes"),
        (vec![0xfe, 3, 0, 0, 0], "five bytes"),
        (vec![0xff, 3, 0, 0, 0, 0, 0, 0, 0], "nine bytes"),
    ] {
        assert_rejected(
            &delivery(&[prefix.as_slice(), &valid[1..]].concat()),
            &format!("the length in {width}"),
            NON_CANONICAL,
        );
    }

    assert_rejected(&delivery(&valid[..6]), "a truncated last entry", MISSING);
    assert_rejected(&delivery(&valid[..4]), "one entry missing", MISSING);
    assert_rejected(&delivery(&[3]), "no entries", MISSING);
    assert_ends_early(&delivery(&[]), "no entry length");
    assert_rejected(
        &delivery(&[valid.as_slice(), &[7, 8, 9]].concat()),
        "one extra entry",
        TRAILING,
    );
    assert_rejected(
        &delivery(&[valid.as_slice(), &[0xff]].concat()),
        "a trailing byte",
        TRAILING,
    );

    // The longest entries decode, and their length takes three bytes.
    let longest = [compact_size(2048), vec![7; 2 * 2048]].concat();
    decode(&delivery(&longest)).expect("two 2048-byte entries decode");
}

/// A `(4, 2)` bundle with no actions is invalid: its effecting data is rejected whether
/// it is the action count alone or the count followed by flags and an entry length. A
/// bundle cannot hold zero actions or zero entries, so the encoder never writes either.
#[test]
fn rejects_delivery_bundles_without_actions() {
    let _init_guard = zakura_test::init();
    const EMPTY: &str = "an empty v7 Orchard-protocol bundle must be omitted";

    let (envelope, index) = delivery_envelope(1, 32);
    let flags = envelope.effects[index].2[envelope.effects[index].2.len() - 34];
    for (effect, case) in [
        (vec![0], "the action count alone"),
        (
            vec![0, flags, 1],
            "the action count, flags and an entry length",
        ),
        (
            vec![0, flags, 1, 0xab],
            "the action count, flags, an entry length and an entry",
        ),
    ] {
        let mut empty = envelope.clone();
        empty.effects[index].2 = effect;
        assert_rejected(&empty.encode(), case, EMPTY);
    }

    let no_actions: Vec<orchard::AuthorizedAction> = Vec::new();
    assert!(crate::serialization::AtLeastOne::try_from(no_actions).is_err());
    let no_entries: [&[u8]; 0] = [];
    assert_eq!(Delivery::new(no_entries), Err(DeliveryError::NoEntries));
}

#[test]
fn rejects_mismatched_and_unregistered_variants() {
    let _init_guard = zakura_test::init();
    let (envelope, index) = delivery_envelope(1, 32);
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

    // Variant 0 with delivery entries has trailing bytes, and variant 2 without them is
    // missing its entry length.
    let mut base = envelope.clone();
    set_variant(&mut base, [true; 3], 0);
    assert_rejected(
        &base.encode(),
        "variant 0 followed by delivery entries",
        TRAILING,
    );
    let mut missing = envelope.clone();
    let effect = &mut missing.effects[index].2;
    effect.truncate(effect.len() - 33);
    assert_ends_early(&missing.encode(), "variant 2 without delivery entries");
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

/// Asserts that `tx` holds delivery entries no encoding can carry, so it has no encoding,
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
fn only_the_v7_ironwood_bundle_carries_delivery_entries() {
    let _init_guard = zakura_test::init();
    let carrying_entries = |mut data: orchard::ShieldedData| {
        let count = data.actions.len();
        set_entries(&mut data, entries(1, count));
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
                    .map(|data| Box::new(carrying_entries(*data)))
            }
            _ => *ironwood_shielded_data = ironwood_shielded_data.take().map(carrying_entries),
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
    **orchard = carrying_entries((**orchard).clone());
    assert_unencodable(&tx, "v7 Orchard");

    // A v7 Ironwood bundle needs exactly one per action.
    let tx = transaction(1, Some(1));
    assert!(tx.delivery_is_encodable());
    let ironwood = tx.ironwood_shielded_data().expect("Ironwood").clone();
    assert_eq!(
        ironwood.with_delivery(entries(1, 2)),
        Err(orchard::DeliveryCountMismatch {
            actions: 1,
            entries: 2
        })
    );
    assert_unencodable(&transaction_with_extra_action(), "1 entry for 2 actions");
}

/// A delivery-variant transaction whose Ironwood bundle gained an action after its
/// delivery entries were set, so it has two actions and one entry.
fn transaction_with_extra_action() -> Transaction {
    let mut tx = transaction(1, Some(1));
    let ironwood = ironwood_mut(&mut tx);
    let action = ironwood.actions.first().clone();
    ironwood.actions = vec![action; 2].try_into().expect("two actions");
    ironwood.proof = Halo2Proof(vec![0; orchard::shielded_data::expected_proof_size(2)]);
    assert!(!ironwood.delivery_matches_actions());
    tx
}

/// The delivery entries count toward the memory attributed to a bundle and to its
/// transaction: the boxed entries and their bytes.
#[test]
fn delivery_entries_count_toward_attributed_memory() {
    use crate::memory::{inline_size_bytes, AttributedMemorySize};

    let _init_guard = zakura_test::init();
    let base = transaction(3, None);
    for with_delivery in [
        transaction(3, Some(1088)),
        decode(&encode(&transaction(3, Some(1088)))).expect("the encoding decodes"),
    ] {
        let expected = inline_size_bytes::<Delivery>() + 3 * 1088;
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
}

/// The `Debug` output of delivery entries shows their length, their count and the first
/// bytes only.
#[test]
fn delivery_debug_output_is_short() {
    let entry: Vec<u8> = (0..=255).cycle().take(MAX_DELIVERY_LEN).collect();
    let delivery = Delivery::new([&entry, &entry, &entry]).expect("fits");
    assert_eq!(
        format!("{delivery:?}"),
        r#"Delivery { entry_len: 2048, entries: 3, prefix: "0001020304050607" }"#
    );
    assert_eq!(
        format!("{:?}", Delivery::new([[0xab]]).expect("one byte")),
        r#"Delivery { entry_len: 1, entries: 1, prefix: "ab" }"#
    );
}

/// The checked constructor and deserialization refuse no entries, entries
/// above the maximum and entries of different lengths.
#[test]
fn delivery_entries_are_checked() {
    let _init_guard = zakura_test::init();
    let delivery = entries(MAX_DELIVERY_LEN, 2);
    assert_eq!(
        (delivery.entry_len(), delivery.entry_count()),
        (MAX_DELIVERY_LEN, 2)
    );
    assert_eq!(delivery.entries().len(), 2);

    let empty = entries(0, 3);
    assert_eq!(empty.entries().len(), 3);
    let json = serde_json::to_string(&empty).expect("empty entries serialize");
    assert_eq!(json, "[[],[],[]]");
    assert_eq!(
        serde_json::from_str::<Delivery>(&json).expect("empty entries deserialize"),
        empty
    );

    let none: [Vec<u8>; 0] = [];
    for (entries, expected) in [
        (none.to_vec(), DeliveryError::NoEntries),
        (
            vec![vec![], vec![1]],
            DeliveryError::UnequalLengths {
                expected: 0,
                index: 1,
                len: 1,
            },
        ),
        (
            vec![vec![0; MAX_DELIVERY_LEN + 1]],
            DeliveryError::TooLong {
                len: MAX_DELIVERY_LEN + 1,
            },
        ),
        (
            vec![vec![0; 3], vec![0; 3], vec![0; 4]],
            DeliveryError::UnequalLengths {
                expected: 3,
                index: 2,
                len: 4,
            },
        ),
        (
            vec![vec![0; 3], vec![]],
            DeliveryError::UnequalLengths {
                expected: 3,
                index: 1,
                len: 0,
            },
        ),
    ] {
        assert_eq!(Delivery::new(&entries), Err(expected), "{entries:?}");
        let json = serde_json::to_string(&entries).expect("a list of byte lists");
        assert!(
            serde_json::from_str::<Delivery>(&json).is_err(),
            "{entries:?}"
        );
    }
    let json = serde_json::to_string(&delivery).expect("entries serialize");
    assert_eq!(
        serde_json::from_str::<Delivery>(&json).expect("valid entries deserialize"),
        delivery
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// Every generated delivery-variant transaction round trips through this node's
    /// encoding, its digests do not depend on how it was built, and zcash_primitives
    /// reads the same bytes with the same transaction ID and authorizing data digest.
    #[test]
    fn delivery_variant_round_trips(tx in Transaction::v7_ironwood_delivery_strategy()) {
        let _init_guard = zakura_test::init();
        let ironwood = tx.ironwood_shielded_data().expect("the strategy adds an Ironwood bundle");
        let delivery = ironwood.delivery().expect("the strategy adds delivery entries");
        prop_assert_eq!(delivery.entry_count(), ironwood.actions.len());
        prop_assert!(delivery.entries().all(|entry| entry.len() == delivery.entry_len()));
        let bytes = encode(&tx);
        let decoded = decode(&bytes).expect("generated transactions decode");
        prop_assert_eq!(&decoded, &tx);
        prop_assert_eq!(decoded.hash(), tx.hash());
        prop_assert_eq!(decoded.auth_digest(), tx.auth_digest());
        prop_assert!(ironwood_entries(&bytes).iter().all(|(_, variant, _)| *variant == 2));

        let common = common_read(&bytes).expect("zcash_primitives decodes the encoding");
        prop_assert_eq!(*common.txid().as_ref(), tx.hash().0);
        let common_auth = <[u8; 32]>::try_from(common.auth_commitment().as_bytes())
            .expect("the commitment is 32 bytes");
        prop_assert_eq!(common_auth, tx.auth_digest().expect("v7 has an auth digest").0);
    }
}

/// Deserializing a bundle checks its delivery entry count as
/// [`orchard::ShieldedData::with_delivery`] does, so a bundle with too many or too few
/// entries never reaches the encoder or the digests.
#[test]
fn deserialized_delivery_entries_match_the_actions() {
    let tx = transaction(3, Some(7));
    let Transaction::V7 {
        ironwood_shielded_data: Some(bundle),
        ..
    } = &tx
    else {
        unreachable!("the test transaction has a v7 Ironwood bundle")
    };
    let json = serde_json::to_value(bundle).expect("a bundle serializes to JSON");
    let decoded: orchard::ShieldedData =
        serde_json::from_value(json.clone()).expect("a bundle with an entry per action decodes");
    assert_eq!(&decoded, &**bundle);

    let mut base_tx = transaction(3, None);
    let base = ironwood_mut(&mut base_tx).clone();
    let base_json = serde_json::to_value(&base).expect("a bundle serializes to JSON");
    assert!(base_json.get("delivery").is_none());
    assert_eq!(
        serde_json::from_value::<orchard::ShieldedData>(base_json).expect("variant 0 decodes"),
        base,
    );

    for change in [-1, 1] {
        let mut json = json.clone();
        let entries = json["delivery"]
            .as_array_mut()
            .expect("the delivery entries serialize as a sequence");
        if change < 0 {
            entries.pop();
        } else {
            entries.push(entries[0].clone());
        }
        let error = serde_json::from_value::<orchard::ShieldedData>(json)
            .expect_err("a bundle with a different number of entries is refused");
        assert!(
            error
                .to_string()
                .contains("3 actions needs 3 delivery entries"),
            "{error}"
        );
    }

    // An entry of another length is refused too.
    let mut json = json.clone();
    json["delivery"][1]
        .as_array_mut()
        .expect("an entry serializes as a sequence of bytes")
        .pop();
    let error = serde_json::from_value::<orchard::ShieldedData>(json)
        .expect_err("entries of different lengths are refused");
    assert!(error.to_string().contains("entry 1 has 6"), "{error}");
}

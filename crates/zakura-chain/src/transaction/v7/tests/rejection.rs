//! Encodings that the v7 decoder rejects, each of which `zcash_primitives` also rejects.

use crate::{serialization::ZcashSerialize, transaction::Transaction};

use super::{
    common_read, compact_size, decode, drop_input, encode,
    opaque_payload_vectors::TEST_VECTORS as OPAQUE_PAYLOAD_VECTORS, transparent_auth,
    transparent_envelope, vectors::TEST_VECTORS, Envelope, OUTPOINT,
};

#[track_caller]
fn assert_rejected(bytes: &[u8], case: &str) {
    assert!(decode(bytes).is_err(), "zakura accepts: {case}");
    assert!(
        common_read(bytes).is_err(),
        "zcash_primitives accepts: {case}"
    );
}

#[track_caller]
fn assert_accepted(bytes: &[u8], case: &str) -> Transaction {
    let tx = decode(bytes).unwrap_or_else(|error| panic!("zakura rejects {case}: {error}"));
    assert_eq!(encode(&tx), bytes, "{case} re-encodes");
    common_read(bytes).unwrap_or_else(|error| panic!("zcash_primitives rejects {case}: {error}"));
    tx
}

/// The vector with the transparent, Sapling, Orchard, and Ironwood bundles.
fn full_vector() -> Envelope {
    let full = TEST_VECTORS
        .iter()
        .map(|vector| Envelope::parse(&hex::decode(vector.tx).expect("vectors are hex")))
        .find(|envelope| {
            [0, 2, 3, 4]
                .iter()
                .all(|bundle_type| envelope.effects.iter().any(|(t, _, _)| t == bundle_type))
        })
        .expect("a vector has the transparent and every shielded bundle");
    assert_accepted(&full.encode(), "the full vector");
    full
}

#[test]
fn rejects_header_fields() {
    let _init_guard = zakura_test::init();

    let base = transparent_envelope(OUTPOINT);
    assert_accepted(&base.encode(), "the base transaction");

    let mut not_overwintered = base.clone();
    not_overwintered.header[3] &= 0x7f;
    assert_rejected(
        &not_overwintered.encode(),
        "a v7 header without fOverwintered",
    );

    let mut group = base.clone();
    group.header[4] ^= 1;
    assert_rejected(&group.encode(), "a wrong version group ID");

    let mut branch = base.clone();
    let nu6_3 = u32::from(zcash_protocol::consensus::BranchId::Nu6_3);
    branch.header[8..12].copy_from_slice(&nu6_3.to_le_bytes());
    assert_rejected(&branch.encode(), "a pre-NU8 consensus branch ID");
}

#[test]
fn rejects_parsing_rule_violations() {
    let _init_guard = zakura_test::init();

    let base = transparent_envelope(OUTPOINT);

    let mut zero = base.clone();
    zero.deltas.push((0, 0, 0));
    assert_rejected(&zero.encode(), "a zero value pool delta");

    let mut unordered = base.clone();
    unordered.deltas = vec![(5, 0, 10), (0, 0, -10)];
    assert_rejected(&unordered.encode(), "deltas out of type order");

    let mut duplicate = base.clone();
    duplicate.deltas = vec![(0, 0, 10), (0, 0, -10)];
    assert_rejected(&duplicate.encode(), "two deltas of one type");

    let mut unordered_effects = base.clone();
    unordered_effects.deltas = vec![(1, 0, 10)];
    unordered_effects
        .effects
        .insert(0, (1, 0, coinbase_payload(1, 10, &[], &[], &[], None)));
    assert_rejected(&unordered_effects.encode(), "effects out of type order");

    let mut variants = base.clone();
    variants.deltas.push((0, 1, 10));
    assert_rejected(&variants.encode(), "two variants of one type");

    let mut orphan_auth = base.clone();
    orphan_auth.effects.clear();
    assert_rejected(
        &orphan_auth.encode(),
        "authorizing data without effecting data",
    );
}

#[test]
fn rejects_unregistered_and_misplaced_bundles() {
    let _init_guard = zakura_test::init();

    let base = transparent_envelope(OUTPOINT);

    for (case, edit) in [
        ("an unregistered type", (8, 0)),
        ("an unregistered variant", (5, 1)),
    ] {
        let mut envelope = base.clone();
        envelope.deltas.push((edit.0, edit.1, 10));
        assert_rejected(&envelope.encode(), case);
    }

    let mut coinbase_auth = base.clone();
    coinbase_auth
        .effects
        .push((1, 0, coinbase_payload(1, 10, &[], &[], &[], None)));
    coinbase_auth.auths.push((1, 0, Vec::new()));
    assert_rejected(&coinbase_auth.encode(), "coinbase authorizing data");

    for bundle_type in [5, 6] {
        let mut envelope = base.clone();
        envelope.effects.push((bundle_type, 0, Vec::new()));
        assert_rejected(&envelope.encode(), "fee or NSM effecting data");
    }

    let mut large = base.encode();
    // Replace the first effect's one-byte type with a type above MAX_COMPACT_SIZE.
    let effects_start = 16 + 1;
    assert_eq!(large[effects_start..effects_start + 2], [1, 0]);
    large.splice(
        effects_start + 1..effects_start + 2,
        compact_size(0x0200_0001),
    );
    assert_rejected(&large, "a type above MAX_COMPACT_SIZE");

    let mut non_canonical = base.encode();
    non_canonical.splice(effects_start + 1..effects_start + 2, [0xfd, 0x00, 0x00]);
    assert_rejected(&non_canonical, "a non-canonical compactSize type");
}

#[test]
fn rejects_shielded_deltas_without_bundles() {
    let _init_guard = zakura_test::init();

    for bundle_type in [2, 3, 4] {
        let mut envelope = transparent_envelope(OUTPOINT);
        envelope.deltas.push((bundle_type, 0, 10));
        assert_rejected(&envelope.encode(), "a shielded delta without its bundle");
    }

    // The NSM bundle has only a delta, so it decodes without a bundle. Its sign is a
    // consensus rule, not a parsing rule, so a positive delta decodes too.
    let mut nsm = transparent_envelope(OUTPOINT);
    nsm.deltas.push((6, 0, 10));
    let bytes = nsm.encode();
    let tx = decode(&bytes).expect("zakura decodes an NSM delta");
    assert_eq!(encode(&tx), bytes, "an NSM delta re-encodes");
    let fields = tx.v7_fields().expect("the transaction is v7");
    assert_eq!(i64::from(fields.value_deltas.nsm), 10);
    common_read(&bytes).expect("zcash_primitives decodes an NSM delta");

    let mut out_of_range = transparent_envelope(OUTPOINT);
    out_of_range.deltas.push((5, 0, i64::MAX));
    assert_rejected(&out_of_range.encode(), "a delta above MAX_MONEY");
}

#[test]
fn rejects_non_canonical_transparent_bundles() {
    let _init_guard = zakura_test::init();

    let mut empty = super::Envelope::empty();
    empty.effects.push((0, 0, vec![0, 0, 0, 0]));
    assert_rejected(&empty.encode(), "an empty transparent bundle");

    let mut missing_auth = transparent_envelope(OUTPOINT);
    missing_auth.auths.clear();
    assert_rejected(&missing_auth.encode(), "inputs without authorizing data");

    let mut outputs_only = transparent_envelope(OUTPOINT);
    drop_input(outputs_only.effect_mut(0));
    let outputs_only_with_auth = outputs_only.clone();
    outputs_only.auths.clear();
    let mut lock_time_without_inputs = outputs_only.clone();
    lock_time_without_inputs
        .effect_mut(0)
        .extend_from_slice(&0u32.to_le_bytes());
    assert_accepted(&outputs_only.encode(), "outputs without inputs");
    assert_rejected(
        &outputs_only_with_auth.encode(),
        "authorizing data without inputs",
    );
    assert_rejected(
        &lock_time_without_inputs.encode(),
        "a lock time without inputs",
    );

    let mut trailing = transparent_envelope(OUTPOINT);
    trailing.effect_mut(0).push(0);
    assert_rejected(&trailing.encode(), "trailing effecting bytes");

    let mut trailing_auth = transparent_envelope(OUTPOINT);
    trailing_auth.auth_mut(0).push(0);
    assert_rejected(&trailing_auth.encode(), "trailing authorizing bytes");

    let mut short = transparent_envelope(OUTPOINT);
    short.auth_mut(0).pop();
    assert_rejected(&short.encode(), "a truncated payload");
}

#[test]
fn rejects_sighash_info_other_than_variant_0() {
    let _init_guard = zakura_test::init();

    for (case, info) in [
        ("sighash variant 1", vec![0x01, 0x01]),
        ("sighash data", vec![0x02, 0x00, 0x00]),
        ("an empty sighashInfo", vec![0x00]),
    ] {
        let mut envelope = transparent_envelope(OUTPOINT);
        let auth = envelope.auth_mut(0);
        auth.splice(..2, info);
        assert_rejected(&envelope.encode(), case);
    }
    assert_eq!(
        transparent_auth()[..2],
        super::super::codec::SIGHASH_INFO_V0
    );

    // A shielded signature's sighashInfo: the binding signature ends every shielded
    // authorizing payload.
    for bundle_type in [2, 3, 4] {
        let mut envelope = full_vector();
        let auth = envelope.auth_mut(bundle_type);
        let info = auth.len() - 65;
        auth[info] = 0x01;
        assert_rejected(&envelope.encode(), "a binding signature with variant 1");
    }
}

#[test]
fn rejects_missing_shielded_authorizing_data() {
    let _init_guard = zakura_test::init();

    for bundle_type in [2, 3, 4] {
        let mut envelope = full_vector();
        envelope.auths.retain(|(t, _, _)| *t != bundle_type);
        assert_rejected(
            &envelope.encode(),
            "a shielded bundle without authorization",
        );
    }
}

#[test]
fn checks_orchard_flags_per_pool() {
    let _init_guard = zakura_test::init();

    const ENABLE_CROSS_ADDRESS: u8 = 0b0000_0100;
    const RESERVED: u8 = 0b1000_0000;

    let mut orchard = full_vector();
    *orchard.effect_mut(3).last_mut().expect("flags") |= ENABLE_CROSS_ADDRESS;
    assert_rejected(
        &orchard.encode(),
        "an Orchard bundle with enableCrossAddress",
    );

    let mut ironwood = full_vector();
    *ironwood.effect_mut(4).last_mut().expect("flags") |= ENABLE_CROSS_ADDRESS;
    assert_accepted(
        &ironwood.encode(),
        "an Ironwood bundle with enableCrossAddress",
    );

    for bundle_type in [3, 4] {
        let mut envelope = full_vector();
        *envelope.effect_mut(bundle_type).last_mut().expect("flags") |= RESERVED;
        assert_rejected(&envelope.encode(), "a reserved flag bit");
    }
}

#[test]
fn rejects_non_canonical_proof_sizes() {
    let _init_guard = zakura_test::init();

    for bundle_type in [3, 4] {
        let mut envelope = full_vector();
        let auth = envelope.auth_mut(bundle_type);
        // The proof follows the 32-byte anchor and its compactSize length.
        let (len, prefix) = match auth[32] {
            0xfd => (usize::from(u16::from_le_bytes([auth[33], auth[34]])), 3),
            n => (usize::from(n), 1),
        };
        let mut longer = auth[..32].to_vec();
        longer.extend(compact_size(super::usize_to_u64(len + 1)));
        longer.extend_from_slice(&auth[32 + prefix..32 + prefix + len]);
        longer.push(0);
        longer.extend_from_slice(&auth[32 + prefix + len..]);
        *auth = longer;
        assert_rejected(&envelope.encode(), "a proof one byte too long");
    }
}

/// Encodes the effecting data of a coinbase bundle.
pub(super) fn coinbase_payload(
    height: u32,
    block_subsidy: u64,
    lockbox_deposits: &[(u64, u64)],
    coinbase_data: &[u8],
    signals: &[(u8, u8)],
    poll_digest: Option<[u8; 16]>,
) -> Vec<u8> {
    let mut payload = height.to_le_bytes().to_vec();
    payload.extend_from_slice(&block_subsidy.to_le_bytes());
    payload.extend(compact_size(super::usize_to_u64(lockbox_deposits.len())));
    for (lockbox_id, value) in lockbox_deposits {
        payload.extend(compact_size(*lockbox_id));
        payload.extend_from_slice(&value.to_le_bytes());
    }
    payload.extend(compact_size(super::usize_to_u64(coinbase_data.len())));
    payload.extend_from_slice(coinbase_data);
    payload.extend(compact_size(super::usize_to_u64(signals.len())));
    for (code, level) in signals {
        payload.extend_from_slice(&[*code, *level]);
    }
    if let Some(poll_digest) = poll_digest {
        payload.extend_from_slice(&poll_digest);
    }
    payload
}

#[test]
fn checks_coinbase_fields() {
    let _init_guard = zakura_test::init();

    let envelope = |payload: Vec<u8>| {
        let mut envelope = Envelope::empty();
        envelope.effects.push((1, 0, payload));
        envelope.encode()
    };

    for (case, payload) in [
        (
            "the lowest height",
            coinbase_payload(1, 10, &[(0, 10)], &[], &[], None),
        ),
        (
            "the highest height",
            coinbase_payload(crate::block::Height::MAX.0, 10, &[], &[], &[], None),
        ),
        (
            "94 bytes of coinbaseData",
            coinbase_payload(1, 10, &[], &[7; 94], &[], None),
        ),
        (
            "a miner poll",
            coinbase_payload(1, 10, &[], &[], &[(1, 0), (2, 9)], Some([3; 16])),
        ),
        (
            "deposits into two lockboxes that total the subsidy",
            coinbase_payload(1, 10, &[(0, 4), (1, 6)], &[], &[], None),
        ),
        (
            // ZIP 248 parsers read every entry the same way, whatever its identifier.
            "an unassigned lockbox identifier",
            coinbase_payload(1, 10, &[(7, 1)], &[], &[], None),
        ),
        (
            "a lockbox identifier of MAX_COMPACT_SIZE",
            coinbase_payload(1, 10, &[(0x0200_0000, 1)], &[], &[], None),
        ),
    ] {
        let tx = assert_accepted(&envelope(payload), case);
        assert!(tx.is_coinbase(), "{case}");
    }

    for (case, payload) in [
        ("height 0", coinbase_payload(0, 10, &[], &[], &[], None)),
        (
            "a lockbox deposit above the subsidy",
            coinbase_payload(1, 10, &[(0, 11)], &[], &[], None),
        ),
        (
            "lockbox deposits that total more than the subsidy",
            coinbase_payload(1, 10, &[(0, 6), (1, 5)], &[], &[], None),
        ),
        (
            "descending lockbox identifiers",
            coinbase_payload(1, 10, &[(1, 1), (0, 1)], &[], &[], None),
        ),
        (
            "a repeated lockbox identifier",
            coinbase_payload(1, 10, &[(0, 1), (0, 1)], &[], &[], None),
        ),
        (
            "a zero lockbox deposit",
            coinbase_payload(1, 10, &[(0, 0)], &[], &[], None),
        ),
        (
            "a lockbox identifier above MAX_COMPACT_SIZE",
            coinbase_payload(1, 10, &[(0x0200_0001, 1)], &[], &[], None),
        ),
        (
            "95 bytes of coinbaseData",
            coinbase_payload(1, 10, &[], &[7; 95], &[], None),
        ),
        (
            "descending signal codes",
            coinbase_payload(1, 10, &[], &[], &[(2, 0), (1, 0)], Some([3; 16])),
        ),
        (
            "a repeated signal code",
            coinbase_payload(1, 10, &[], &[], &[(1, 0), (1, 0)], Some([3; 16])),
        ),
        (
            "signals without a poll digest",
            coinbase_payload(1, 10, &[], &[], &[(1, 0)], None),
        ),
        (
            "a poll digest without signals",
            coinbase_payload(1, 10, &[], &[], &[], Some([3; 16])),
        ),
        (
            "a subsidy above MAX_MONEY",
            coinbase_payload(1, u64::MAX, &[], &[], &[], None),
        ),
    ] {
        assert_rejected(&envelope(payload), case);
    }
}

/// The decoder rejects a coinbase transaction's Sapling spends before reading them, as it
/// does for v5 and v6 (GHSA-rgwx-8r98-p34c). `zcash_primitives` rejects such a
/// transaction too, as a bundle-local rule.
#[test]
fn rejects_coinbase_sapling_spends_early() {
    let _init_guard = zakura_test::init();

    // The full vector's Sapling spends, in a coinbase transaction without the other
    // spending bundles.
    let mut envelope = full_vector()
        .without_bundle(0)
        .without_bundle(3)
        .without_bundle(4);
    envelope.deltas.retain(|(t, _, _)| *t != 5);
    envelope
        .effects
        .insert(0, (1, 0, coinbase_payload(1, 10, &[], &[], &[], None)));
    let bytes = envelope.encode();
    assert!(super::is_coinbase_sapling_spends(&decode(&bytes)));
    let error = common_read(&bytes).expect_err("zcash_primitives rejects the spends");
    assert!(super::is_bundle_rule_error(&error), "{error}");

    // A spend count that the payload cannot hold gets the coinbase error, so the check
    // runs before the count is used to read or allocate spends.
    let mut envelope = Envelope::empty();
    envelope
        .effects
        .push((1, 0, coinbase_payload(1, 10, &[], &[], &[], None)));
    envelope.effects.push((2, 0, compact_size(0xffff)));
    envelope.auths.push((2, 0, Vec::new()));
    assert!(super::is_coinbase_sapling_spends(&decode(
        &envelope.encode()
    )));
}

/// The first Ironwood opaque payload variant vector, with its opaque payloads replaced by
/// one-byte entries, and its number of Ironwood actions.
fn opaque_payload_vector() -> (Envelope, usize) {
    let mut envelope = Envelope::parse(&hex::decode(OPAQUE_PAYLOAD_VECTORS[0].tx).expect("hex"));
    let ironwood = decode(&envelope.encode())
        .expect("the vector decodes")
        .ironwood_shielded_data()
        .expect("the vector has an Ironwood bundle")
        .clone();
    let opaque_payload_len = ironwood
        .opaque_payloads()
        .expect("the vector has opaque payloads")
        .zcash_serialized_size();
    let actions = ironwood.actions.len();
    let effect = envelope.effect_mut(4);
    effect.truncate(effect.len() - opaque_payload_len);
    effect.extend(one_byte_entries(actions));
    (envelope, actions)
}

/// The opaque payloads of `actions` one-byte entries.
fn one_byte_entries(actions: usize) -> Vec<u8> {
    [vec![1], vec![0; actions]].concat()
}

/// The opaque payloads vector with its opaque payloads replaced by `opaque_payloads`.
fn with_opaque_payloads(base: &Envelope, actions: usize, opaque_payloads: &[u8]) -> Vec<u8> {
    let mut envelope = base.clone();
    let effect = envelope.effect_mut(4);
    effect.truncate(effect.len() - one_byte_entries(actions).len());
    effect.extend_from_slice(opaque_payloads);
    envelope.encode()
}

/// The opaque payloads of `actions` entries of `len` bytes, each byte 7.
fn entries_of(len: u64, actions: usize) -> Vec<u8> {
    let bytes = usize::try_from(len).expect("test lengths fit in a usize") * actions;
    [compact_size(len), vec![7; bytes]].concat()
}

#[test]
fn rejects_malformed_opaque_payloads() {
    let _init_guard = zakura_test::init();

    let (base, actions) = opaque_payload_vector();
    assert!(actions >= 2, "the vector has several Ironwood actions");
    assert_accepted(&base.encode(), "one-byte entries");
    for (len, case) in [
        (0, "empty entries"),
        (0xfc, "the longest one-byte length"),
        (0xfd, "the shortest three-byte length"),
        (2048, "2048-byte entries"),
    ] {
        assert_accepted(
            &with_opaque_payloads(&base, actions, &entries_of(len, actions)),
            case,
        );
    }

    let entries = one_byte_entries(actions);
    let mut cases = vec![
        (
            [vec![0], vec![0; actions]].concat(),
            "bytes after empty entries",
        ),
        (vec![0xfd, 0, 0], "a non-canonical zero length"),
        (entries_of(2049, actions), "2049-byte entries"),
        (compact_size(0xffff), "a length beyond the input"),
        (entries[..entries.len() - 1].to_vec(), "one entry missing"),
        ([entries.as_slice(), &[0]].concat(), "an extra entry"),
        (vec![1], "no entries"),
        (Vec::new(), "no entry length"),
    ];
    // The length 1 in each wider `compactSize` form.
    for prefix in [
        vec![0xfd, 1, 0],
        vec![0xfe, 1, 0, 0, 0],
        vec![0xff, 1, 0, 0, 0, 0, 0, 0, 0],
    ] {
        cases.push((
            [prefix, vec![0; actions]].concat(),
            "a non-canonical length",
        ));
    }
    // Two-byte entries whose last entry has one byte.
    let two_byte = entries_of(2, actions);
    cases.push((
        two_byte[..two_byte.len() - 1].to_vec(),
        "a truncated last entry",
    ));
    for (opaque_payloads, case) in cases {
        assert_rejected(
            &with_opaque_payloads(&base, actions, &opaque_payloads),
            case,
        );
    }
}

#[test]
fn rejects_mismatched_and_unregistered_ironwood_variants() {
    let _init_guard = zakura_test::init();

    let (base, _) = opaque_payload_vector();
    let set_variant = |envelope: &mut Envelope, maps: [bool; 3], variant: u64| {
        for (t, v, _) in envelope.deltas.iter_mut().filter(|_| maps[0]) {
            if *t == 4 {
                *v = variant;
            }
        }
        for (t, v, _) in envelope.effects.iter_mut().filter(|_| maps[1]) {
            if *t == 4 {
                *v = variant;
            }
        }
        for (t, v, _) in envelope.auths.iter_mut().filter(|_| maps[2]) {
            if *t == 4 {
                *v = variant;
            }
        }
    };
    for maps in [
        [true, false, false],
        [false, true, false],
        [false, false, true],
    ] {
        let mut mismatched = base.clone();
        set_variant(&mut mismatched, maps, 0);
        assert_rejected(&mismatched.encode(), &format!("variant 0 in maps {maps:?}"));
    }
    let mut base_variant = base.clone();
    set_variant(&mut base_variant, [true; 3], 0);
    assert_rejected(
        &base_variant.encode(),
        "variant 0 followed by opaque payloads",
    );
    for variant in [1, 3] {
        let mut unregistered = base.clone();
        set_variant(&mut unregistered, [true; 3], variant);
        assert_rejected(&unregistered.encode(), &format!("variant {variant}"));
    }
}

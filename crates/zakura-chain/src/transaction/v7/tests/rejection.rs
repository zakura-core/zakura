//! Malformed encodings rejected by the v7 decoder.

use crate::{serialization::ZcashSerialize, transaction::Transaction};
use orchard::bundle::opaque_payloads::OPAQUE_PAYLOAD_LEN;

use super::{
    common_read, compact_size, decode, drop_input, encode, transparent_auth, transparent_envelope,
    vectors::TEST_VECTORS, Envelope, OUTPOINT,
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

/// Both decoders reject an unregistered shielded variant even when all maps agree.
#[test]
fn rejects_unregistered_shielded_variants_in_all_maps() {
    let _init_guard = zakura_test::init();

    for bundle_type in [2, 3, 4] {
        for variant in [1, u64::MAX] {
            let mut envelope = full_vector();
            for (kind, bundle_variant, _) in &mut envelope.deltas {
                if *kind == bundle_type {
                    *bundle_variant = variant;
                }
            }
            for (kind, bundle_variant, _) in envelope.effects.iter_mut().chain(&mut envelope.auths)
            {
                if *kind == bundle_type {
                    *bundle_variant = variant;
                }
            }
            assert_rejected(&envelope.encode(), "an unregistered shielded variant");
        }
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

#[test]
fn rejects_inconsistent_ironwood_variants_across_maps() {
    let base = full_vector();
    for map in 0..3 {
        let mut malformed = base.clone();
        let variant = match map {
            0 => &mut malformed.deltas.iter_mut().find(|e| e.0 == 4).unwrap().1,
            1 => &mut malformed.effects.iter_mut().find(|e| e.0 == 4).unwrap().1,
            _ => &mut malformed.auths.iter_mut().find(|e| e.0 == 4).unwrap().1,
        };
        *variant = 2;
        assert_rejected(&malformed.encode(), "inconsistent Ironwood variants");
    }
}

#[test]
fn standard_ironwood_serde_rejects_trailing_payloads() {
    let tx = decode(&full_vector().encode()).unwrap();
    let bundle = tx.ironwood_shielded_data().unwrap();
    let mut json = serde_json::to_value(bundle).unwrap();
    assert_eq!(
        &serde_json::from_value::<crate::ironwood::ShieldedData>(json.clone()).unwrap(),
        bundle
    );
    json["opaque_payloads"] =
        serde_json::json!(vec![vec![0; OPAQUE_PAYLOAD_LEN]; bundle.actions.len()]);
    assert!(serde_json::from_value::<crate::ironwood::ShieldedData>(json).is_err());
}

#[test]
fn joinsplit_requires_and_commits_to_the_trailing_payloads() {
    for (bytes, count) in [
        (include_bytes!("payment-2x2.bin").as_slice(), 2),
        (include_bytes!("payment-5x5.bin").as_slice(), 5),
        (include_bytes!("orchard-switch.bin").as_slice(), 4),
    ] {
        let original = decode(bytes).unwrap();
        let mut envelope = Envelope::parse(bytes);
        let effects = envelope.effect_mut(4);
        let start = effects.len() - count * OPAQUE_PAYLOAD_LEN;
        let payloads = &mut effects[start..];
        payloads.rotate_left(OPAQUE_PAYLOAD_LEN);
        let reordered = decode(&envelope.encode()).unwrap();
        assert_ne!(reordered.hash(), original.hash());
        assert_eq!(reordered.auth_digest(), original.auth_digest());

        let mut envelope = Envelope::parse(bytes);
        // The final payload follows all pair records. Changing its last
        // byte changes the transaction ID without changing the proof bytes.
        *envelope.effect_mut(4).last_mut().unwrap() ^= 1;
        let changed = decode(&envelope.encode()).unwrap();
        assert_ne!(changed.hash(), original.hash());
        assert_eq!(changed.auth_digest(), original.auth_digest());

        envelope.effect_mut(4).pop();
        assert!(decode(&envelope.encode()).is_err());
    }
}

#[test]
fn pq_shielded_requires_a_single_variant_and_a_proof_for_each_pool() {
    let withdrawal = Envelope::parse(include_bytes!("orchard-switch.bin"));
    assert!(decode(&withdrawal.encode()).is_ok());
    for index in 0..2 {
        let mut mixed = withdrawal.clone();
        mixed.deltas[index].1 = 0;
        assert!(decode(&mixed.encode()).is_err());
        let mut mixed = withdrawal.clone();
        mixed.auths[index].1 = 0;
        assert!(decode(&mixed.encode()).is_err());
        for map in [0, 1, 2] {
            let mut duplicate = withdrawal.clone();
            let pool = duplicate.effects[index].0;
            match map {
                0 => duplicate.deltas.insert(index, (pool, 0, 1)),
                1 => duplicate.effects.insert(index, (pool, 0, vec![1])),
                _ => duplicate.auths.insert(index, (pool, 0, vec![1])),
            }
            assert!(decode(&duplicate.encode()).is_err());
        }
        let mut missing = withdrawal.clone();
        missing.auths.remove(index);
        assert!(decode(&missing.encode()).is_err());
    }
    assert!(decode(&withdrawal.without_bundle(4).encode()).is_err());
}

#[test]
fn pq_shielded_rechecks_in_memory_fields_before_signing_or_writing() {
    use crate::{
        block::Height,
        parameters::NetworkUpgrade::Nu9,
        transaction::{
            txid::TxIdBuilder,
            v7::{PqShieldedError, V7Ref},
            Hash, LockTime,
        },
        transparent::{OutPoint, PqSighashVariant, Script},
    };
    let sapling = decode(include_bytes!("sapling-one.bin")).unwrap();
    let orchard = decode(include_bytes!("orchard-switch.bin")).unwrap();
    let ordinary = TEST_VECTORS
        .iter()
        .map(|v| decode(&hex::decode(v.tx).unwrap()).unwrap())
        .find(|tx| tx.has_standard_orchard_bundle())
        .unwrap();
    let reject = |tx: &Transaction, reason: PqShieldedError| {
        assert!(tx.contains_pq_shielded_bundles());
        assert_eq!(tx.checked_pq_shielded().unwrap_err(), reason);
        let view = V7Ref::of(tx).unwrap();
        assert_eq!(view.digests().unwrap_err(), reason);
        assert_eq!(view.authorizing_digest().unwrap_err(), reason);
        assert!(tx.check_v7_transaction_rules(Nu9).is_err());
        assert!(tx.zcash_serialize_to_vec().is_err());
        assert_eq!(TxIdBuilder::new(tx).txid(), None);
    };
    for (extra, reason) in [
        (orchard.clone(), PqShieldedError::WithdrawalMismatch),
        (ordinary, PqShieldedError::IncompatibleFields),
    ] {
        let mut mixed = sapling.clone();
        let Transaction::V7 {
            orchard_shielded_data: source,
            ..
        } = extra
        else {
            unreachable!()
        };
        let Transaction::V7 {
            orchard_shielded_data,
            ..
        } = &mut mixed
        else {
            unreachable!()
        };
        *orchard_shielded_data = source;
        reject(&mixed, reason);
    }
    let mut missing_source = orchard.clone();
    let Transaction::V7 {
        orchard_shielded_data,
        ..
    } = &mut missing_source
    else {
        unreachable!()
    };
    *orchard_shielded_data = None;
    reject(&missing_source, PqShieldedError::WithdrawalMismatch);
    let mut lone = orchard;
    let Transaction::V7 {
        ironwood_shielded_data,
        ..
    } = &mut lone
    else {
        unreachable!()
    };
    *ironwood_shielded_data = None;
    reject(&lone, PqShieldedError::MissingJoinSplit);
    let mut edited = sapling.clone();
    let Transaction::V7 { expiry_height, .. } = &mut edited else {
        unreachable!()
    };
    expiry_height.0 += 1;
    reject(&edited, PqShieldedError::SignedFieldsMismatch);
    let mut edited = sapling.clone();
    let Transaction::V7 { v7_fields, .. } = &mut edited else {
        unreachable!()
    };
    v7_fields.value_deltas.fee = Default::default();
    reject(&edited, PqShieldedError::SignedFieldsMismatch);
    let mut mixed = sapling;
    let Transaction::V7 { outputs, .. } = &mut mixed else {
        unreachable!()
    };
    outputs.push(super::previous_output(1, &[0x51]));
    reject(&mixed, PqShieldedError::SignedFieldsMismatch);

    // A payment signs every field of the coins it spends and creates.
    let payment = decode(&super::pq_shielded::with_coins(
        include_bytes!("payment-2x2.bin"),
        1_000,
    ))
    .unwrap();
    assert!(payment.checked_pq_shielded().is_ok());
    for edit in 0..8 {
        let mut edited = payment.clone();
        let Transaction::V7 {
            lock_time,
            inputs,
            outputs,
            v7_fields,
            ..
        } = &mut edited
        else {
            unreachable!()
        };
        match edit {
            0 => *lock_time = LockTime::Height(Height(5)),
            1 => inputs.clear(),
            2 => inputs[0].set_outpoint(OutPoint::from_usize(Hash([1; 32]), 0)),
            3 => outputs[0].lock_script = Script::new(&[0x52]),
            4 => v7_fields.pq_inputs[0].sequence ^= 1,
            5 => v7_fields.pq_inputs[0].unlock_script = Script::new(&[0x52]),
            6 => v7_fields.pq_sighash_variant = PqSighashVariant::Shared,
            _ => v7_fields.pq_outputs[0].lock.commitment[0] ^= 1,
        }
        reject(&edited, PqShieldedError::SignedFieldsMismatch);
    }
}

#[test]
fn pq_shielded_entries_do_not_admit_pairs_outside_the_registry() {
    use crate::serialization::SerializationError::Parse;
    const UNREGISTERED: &str = "the v7 bundle is not registered";
    const WRONG_MAP: &str = "the v7 bundle registry does not permit this map entry";
    let payment = Envelope::parse(include_bytes!("payment-2x2.bin"));
    assert!(decode(&payment.encode()).is_ok());

    // A Sapling delta must not let the retired Ironwood variant through.
    let unregistered = |types: &[u64]| -> Vec<(u64, u64, Vec<u8>)> {
        types.iter().map(|&kind| (kind, 4, vec![0; 10])).collect()
    };
    let mut cases = Vec::new();
    for types in [&[4][..], &[3, 4]] {
        let mut envelope = payment.clone();
        envelope.deltas = vec![(2, 1, 5)];
        envelope.effects = unregistered(types);
        envelope.auths = unregistered(types);
        cases.push((envelope, UNREGISTERED));
    }
    let mut unknown_delta = payment.clone();
    unknown_delta.deltas.push((7, 0, 1));
    cases.push((unknown_delta, UNREGISTERED));
    // The fee bundle has a value pool delta and no effecting data.
    let mut fee_effects = payment;
    fee_effects.effects.push((5, 0, Vec::new()));
    cases.push((fee_effects, WRONG_MAP));

    for (envelope, expected) in cases {
        match decode(&envelope.encode()) {
            Err(Parse(message)) => assert_eq!(message, expected),
            other => panic!("expected a registry rejection, got {other:?}"),
        }
    }
}

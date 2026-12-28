//! Signed NU9 payments and closed-pool withdrawals.
use super::{decode, Transaction, ZcashSerialize};
use crate::{
    block::Height,
    parameters::NetworkUpgrade,
    recovery_tree::{Ironwood, RecoveryPool},
    serialization::SerializationError::Parse,
    transaction::{v7::RecoverySource, zip317},
};
use halo2::pasta::group::ff::PrimeField;
use zcash_primitives::transaction::v7::{
    ironwood_joinsplit::{
        closed::{self, Transfer},
        Transaction as Payment,
    },
    BundleType, Envelope,
};

const TWO: &[u8] = include_bytes!("ironwood-joinsplit-2x2.bin");
const FIVE: &[u8] = include_bytes!("ironwood-joinsplit-5x5.bin");
const SAPLING: &[u8] = include_bytes!("sapling-recovery.bin");
const ORCHARD: &[u8] = include_bytes!("orchard-recovery.bin");
// The wallet side of `zakurad/tests/recovery_proof.rs` made these two.
const KEY_SWITCH: &[u8] = include_bytes!("key-switch.bin");
const BONSAI: &[u8] = include_bytes!("bonsai-payment.bin");
const ALL: [&[u8]; 6] = [TWO, FIVE, SAPLING, ORCHARD, KEY_SWITCH, BONSAI];

#[test]
fn a_recovery_envelope_cannot_be_retagged_as_nu8() {
    let mut bytes = TWO.to_vec();
    let mut tx = decode(bytes.as_slice()).unwrap();
    assert!(tx.update_network_upgrade(NetworkUpgrade::Nu8).is_err());
    assert_eq!(tx.network_upgrade(), Some(NetworkUpgrade::Nu9));
    let nu8 = u32::from(NetworkUpgrade::Nu8.branch_id().unwrap());
    bytes[8..12].copy_from_slice(&nu8.to_le_bytes());
    assert!(matches!(
        decode(bytes.as_slice()),
        Err(Parse("recovery requires NU9"))
    ));
}

#[test]
fn signed_payments_round_trip_with_their_expiry_and_balances() {
    for bytes in ALL {
        let tx = decode(bytes).unwrap();
        assert!(matches!(tx, Transaction::V7 { .. }));
        assert!(tx.v7_fields().is_some());
        assert_eq!(tx.version(), 7);
        assert_eq!(tx.network_upgrade(), Some(NetworkUpgrade::Nu9));
        assert_eq!(tx.txid_and_auth_digest(), (tx.hash(), tx.auth_digest()));
        assert_eq!(tx.zcash_serialize_to_vec().unwrap(), bytes);
        let envelope = Envelope::read(bytes).unwrap();
        assert_eq!(
            tx.expiry_height(),
            Some(Height(envelope.header().expiry_height))
        );
        for (pool, actual) in [
            (
                BundleType::SAPLING,
                tx.sapling_value_balance().sapling_amount(),
            ),
            (
                BundleType::ORCHARD,
                tx.orchard_value_balance().orchard_amount(),
            ),
            (
                BundleType::IRONWOOD,
                tx.ironwood_value_balance().ironwood_amount(),
            ),
        ] {
            assert_eq!(actual.zatoshis(), envelope.value_pool_delta(pool));
        }
    }
}

#[test]
fn withdrawals_pay_for_both_proofs() {
    for (bytes, actions, fee) in [
        (TWO, 160, 64_000u64),
        (FIVE, 200, 80_000),
        (SAPLING, 320, 128_000),
        (ORCHARD, 320, 128_000),
        (KEY_SWITCH, 650, 260_000),
        (BONSAI, 160, 64_000),
    ] {
        let tx = decode(bytes).unwrap();
        assert_eq!(i64::from(tx.v7_fee_delta().unwrap()), -(fee as i64));
        assert_eq!(zip317::conventional_actions(&tx), actions);
        assert_eq!(u64::from(zip317::conventional_fee(&tx)), fee);
    }
}

#[test]
fn spend_identifiers_and_tree_leaves_follow_the_signed_pairs() {
    for (bytes, pool) in [
        (TWO, None),
        (FIVE, None),
        (SAPLING, Some(closed::SAPLING)),
        (ORCHARD, Some(closed::ORCHARD)),
    ] {
        let tx = decode(bytes).unwrap();
        let recovery = tx.checked_recovery().unwrap().unwrap();
        assert_eq!(recovery.digests(), (tx.hash(), tx.auth_digest().unwrap()));
        let envelope = Envelope::read(bytes).unwrap();
        let pairs = if let Some(pool) = pool {
            let transfer = Transfer::parse(envelope).unwrap();
            assert_eq!(tx.hash().0, *transfer.txid().as_ref());
            assert_eq!(tx.auth_digest().unwrap().0, transfer.auth_digest());
            let source = transfer.source();
            match recovery.source().unwrap() {
                RecoverySource::Sapling { anchor, nullifiers } => {
                    assert_eq!(pool, closed::SAPLING);
                    assert_eq!(anchor, source.root);
                    assert!((nullifiers.iter().copied())
                        .map(<[u8; 32]>::from)
                        .eq(source.nullifiers));
                    assert!(tx.orchard_nullifiers().next().is_none());
                }
                RecoverySource::Orchard { anchor, nullifiers } => {
                    assert_eq!(pool, closed::ORCHARD);
                    assert_eq!(anchor, source.root);
                    assert!((nullifiers.iter().copied())
                        .map(<[u8; 32]>::from)
                        .eq(source.nullifiers));
                    assert!(tx.sapling_nullifiers().next().is_none());
                }
            }
            transfer.pairs().collect::<Vec<_>>()
        } else {
            assert!(recovery.source().is_none());
            let payment = Payment::parse(envelope).unwrap();
            assert_eq!(tx.hash().0, *payment.txid().as_ref());
            assert_eq!(tx.auth_digest().unwrap().0, payment.auth_digest());
            payment.pairs().collect()
        };
        assert!(Ironwood::leaves(&tx).eq(pairs
            .iter()
            .map(|p| Ironwood::leaf_bytes(&p.cmx, &p.nullifier))));
        assert!(tx
            .ironwood_note_commitments()
            .map(|cm| cm.to_repr())
            .eq(pairs.iter().map(|p| p.cmx)));
        assert!(tx
            .ironwood_nullifiers()
            .copied()
            .map(<[u8; 32]>::from)
            .eq(pairs.iter().map(|p| p.nullifier)));
    }
}

#[test]
fn a_key_switch_pairs_each_output_with_the_input_at_its_position() {
    // The key switch has two JoinSplits with 10 inputs and 2 outputs, and an Orchard spend.
    for (bytes, orchard, ironwood, outputs_from) in [
        (KEY_SWITCH, 10, 20, vec![0, 1, 10, 11]),
        (BONSAI, 0, 2, vec![0, 1]),
    ] {
        let tx = decode(bytes).unwrap();
        assert_eq!(tx.orchard_nullifiers().count(), orchard);
        let recovery = tx.checked_recovery().unwrap().unwrap();
        assert_eq!(recovery.source().is_some(), orchard > 0);
        let nullifiers: Vec<_> = tx.ironwood_nullifiers().copied().collect();
        assert_eq!(nullifiers.len(), ironwood);
        let commitments: Vec<_> = tx.ironwood_note_commitments().collect();
        assert_eq!(commitments.len(), outputs_from.len());
        assert!(Ironwood::leaves(&tx).eq(commitments
            .iter()
            .zip(outputs_from)
            .map(|(cm, from)| Ironwood::leaf_bytes(&cm.to_repr(), &nullifiers[from].into()))));
    }
}

#[test]
fn a_key_switch_rechecks_the_fields_that_repeat_its_signed_data() {
    use crate::transaction::v7::RecoveryError::{SignedFieldsMismatch, WithdrawalMismatch};
    for (edit, reason) in [
        ("source", WithdrawalMismatch),
        ("expiry", SignedFieldsMismatch),
        ("fee", SignedFieldsMismatch),
    ] {
        let mut tx = decode(KEY_SWITCH).unwrap();
        let Transaction::V7 {
            orchard_shielded_data,
            expiry_height,
            v7_fields,
            ..
        } = &mut tx
        else {
            unreachable!()
        };
        match edit {
            "source" => *orchard_shielded_data = None,
            "expiry" => expiry_height.0 += 1,
            _ => v7_fields.value_deltas.fee = Default::default(),
        }
        assert_eq!(tx.checked_recovery().err(), Some(reason), "{edit}");
    }
}

#[test]
fn generated_transactions_keep_ordinary_data_untagged_and_recovery_data_intact() {
    use crate::transaction::{arbitrary::edit_standard, v7::PoolBundle};
    let mut slot: Option<PoolBundle<u8, u8>> = Some(PoolBundle::new_standard(7));
    assert_eq!(serde_json::to_value(&slot).unwrap(), 7);
    edit_standard(&mut slot, |data| *data = None);
    assert!(slot.is_none());
    edit_standard(&mut slot, |_| panic!("no data to edit"));

    let mut tx = decode(SAPLING).unwrap();
    let Transaction::V7 {
        ironwood_shielded_data,
        ..
    } = &mut tx
    else {
        unreachable!()
    };
    edit_standard(ironwood_shielded_data, |_| {
        panic!("a signed bundle must not be edited")
    });
    assert_eq!(tx.zcash_serialize_to_vec().unwrap(), SAPLING);
}

#[test]
fn recovery_diagnostics_omit_the_signed_buffers_and_pair_index() {
    let Transaction::V7 {
        sapling_shielded_data,
        ironwood_shielded_data,
        ..
    } = decode(SAPLING).unwrap()
    else {
        unreachable!()
    };
    let source = serde_json::to_value(sapling_shielded_data).unwrap();
    assert_eq!(source["nullifiers"].as_array().unwrap().len(), 2);
    assert!(source.get("anchor").is_some() && source.get("balance").is_some());
    let payment = serde_json::to_value(ironwood_shielded_data).unwrap();
    assert!(payment.get("anchor").is_some() && payment.get("balance").is_some());
    assert!(payment.get("signed").is_none() && payment.get("pairs").is_none());
}

#[test]
fn each_clone_accounts_for_the_shared_payment_and_its_index() {
    for bytes in ALL {
        let tx = decode(bytes).unwrap();
        let charged = tx.retained_memory_size_bytes();
        assert_eq!(tx.clone().retained_memory_size_bytes(), charged);
        assert!(charged >= bytes.len() as u64);
        assert!(charged <= Transaction::max_retained_memory_size_bytes(bytes.len() as u64));
    }
}

#[test]
fn closing_standard_transfers_and_freezing_a_pool_use_different_checks() {
    use crate::shielded_pool::ShieldedPool::{Ironwood, Orchard, Sapling};
    for (bytes, source) in [(SAPLING, Sapling), (ORCHARD, Orchard)] {
        let tx = decode(bytes).unwrap();
        assert!(tx.contains_recovery_bundles());
        assert!(tx.uses_shielded_pool(source));
        assert!(tx.uses_shielded_pool(Ironwood));
        assert!(!tx.has_standard_sapling_bundle());
        assert!(!tx.has_standard_orchard_bundle());
        assert!(!tx.has_standard_ironwood_bundle());
    }
}

#[test]
fn changing_the_recovery_branch_invalidates_the_signed_view() {
    use crate::transaction::v7::RecoveryError;
    let mut tx = decode(TWO).unwrap();
    let Transaction::V7 {
        network_upgrade, ..
    } = &mut tx
    else {
        unreachable!()
    };
    *network_upgrade = NetworkUpgrade::Nu8;
    assert_eq!(
        tx.checked_recovery().err(),
        Some(RecoveryError::WrongNetworkUpgrade)
    );
    assert!(tx.zcash_serialize_to_vec().is_err());
}

#[test]
fn nu8_rejects_recovery_before_reading_the_proof_map() {
    for bytes in ALL {
        let mut envelope = super::Envelope::parse(bytes);
        envelope.header = super::Envelope::empty().header;
        envelope.auths.clear();
        let mut prefix = envelope.encode();
        // Stop before even the authorization count. Reading it would fail with EOF.
        assert_eq!(prefix.pop(), Some(0));
        assert!(matches!(
            decode(&prefix),
            Err(Parse("recovery requires NU9"))
        ));
    }
}

#[test]
fn nu9_rejects_oversized_and_truncated_recovery_proofs() {
    use crate::block::MAX_BLOCK_BYTES;

    for bytes in ALL {
        let mut truncated = &bytes[..bytes.len() - 1];
        assert!(matches!(
            Transaction::zcash_deserialize_bounded(&mut truncated),
            Err(Parse("Byte vector exceeds available input"))
        ));
    }

    // A short network message cannot back the claimed proof size.
    let mut envelope = super::Envelope::parse(FIVE);
    envelope.auths.clear();
    let mut bytes = envelope.encode();
    assert_eq!(bytes.pop(), Some(0));
    bytes.extend([1, 4, 1]); // One Ironwood JoinSplit authorization.
    bytes.extend(super::compact_size(MAX_BLOCK_BYTES));
    assert!(matches!(
        Transaction::zcash_deserialize_bounded(&mut bytes.as_slice()),
        Err(Parse("Byte vector exceeds available input"))
    ));
}

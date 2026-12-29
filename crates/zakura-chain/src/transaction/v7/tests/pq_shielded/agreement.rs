//! Signed examples from Common's NU9 PQ shielded tests. The signing digest includes
//! the bundle identifier even when the transaction has no transparent inputs.
use super::super::blake;
#[cfg(feature = "pq-shielded-verification")]
use super::super::Envelope as WireEnvelope;
use super::{decode, Transaction};
use super::{ALL, FIVE, MIXED, ORCHARD, SAPLING, SAPLING_TWO, SWITCH, TWO};
#[cfg(feature = "pq-shielded-verification")]
use orchard::bundle::opaque_payloads::OPAQUE_PAYLOAD_LEN;

use crate::{
    recovery_tree::{Ironwood, RecoveryPool},
    transaction::v7::PqShieldedOperation,
};
use halo2::pasta::group::ff::PrimeField;
use zcash_primitives::transaction::{
    v7::{pq_shielded::Operation, Envelope as CommonEnvelope},
    Transaction as CommonTransaction,
};

fn common(bytes: &[u8]) -> CommonTransaction {
    let envelope = CommonEnvelope::read(bytes).unwrap();
    CommonTransaction::from_v7_envelope_with_pq_shielded(envelope).unwrap()
}

#[test]
fn signed_and_indexed_operations_agree_even_without_orchard_spends() {
    for bytes in ALL {
        let signed = common(bytes);
        let tx = decode(bytes).unwrap();
        let indexed = tx.checked_pq_shielded().unwrap().unwrap();
        match (signed.pq_shielded().unwrap(), indexed.operation()) {
            (Operation::SaplingWithdrawal { .. }, PqShieldedOperation::SaplingWithdrawal(_))
            | (Operation::Payment { .. }, PqShieldedOperation::Payment(_)) => (),
            (
                Operation::KeySwitch { orchard, .. },
                PqShieldedOperation::KeySwitch {
                    orchard: source, ..
                },
            ) => {
                assert_eq!(orchard.is_some(), source.is_some());
            }
            _ => panic!("the node changed the signed operation"),
        }
    }
}

#[test]
fn spends_and_tree_leaves_follow_each_joinsplit_in_wire_order() {
    for bytes in [TWO, FIVE, MIXED, SWITCH, ORCHARD] {
        let tx = decode(bytes).unwrap();
        let signed = common(bytes);
        let bundle = signed.ironwood_joinsplits().unwrap();
        let nullifiers = bundle.joinsplits().iter().flat_map(|js| &js.nullifiers);
        assert!(tx
            .ironwood_nullifiers()
            .copied()
            .map(<[u8; 32]>::from)
            .eq(nullifiers.map(|nf| nf.to_bytes())));
        let outputs = bundle.joinsplits().iter().flat_map(|js| &js.outputs);
        assert!(tx
            .ironwood_note_commitments()
            .map(|cm| cm.to_repr())
            .eq(outputs.map(|out| out.cmx().to_bytes())));
        assert_eq!(
            bundle.payloads().len(),
            tx.ironwood_note_commitments().count()
        );
        assert!(bundle
            .payloads()
            .iter()
            .all(|p| p.as_bytes().len() == 1_952));
        let leaves = bundle
            .joinsplits()
            .iter()
            .flat_map(|js| js.outputs.iter().zip(&js.nullifiers))
            .map(|(output, nf)| Ironwood::leaf_bytes(&output.cmx().to_bytes(), &nf.to_bytes()));
        assert!(Ironwood::leaves(&tx).eq(leaves));

        let checked = tx.checked_pq_shielded().unwrap().unwrap();
        let ironwood = match checked.operation() {
            PqShieldedOperation::KeySwitch { ironwood, orchard } => {
                let source = signed.orchard_key_switch();
                assert_eq!(orchard.map(|o| o.anchor()), source.map(|o| o.anchor()));
                let spends = source
                    .into_iter()
                    .flat_map(|o| o.spends())
                    .flat_map(|s| &s.nullifiers);
                assert!(tx
                    .orchard_nullifiers()
                    .copied()
                    .map(<[u8; 32]>::from)
                    .eq(spends.map(|nf| nf.to_bytes())));
                ironwood
            }
            PqShieldedOperation::Payment(ironwood) => {
                assert!(bundle.commitment().is_none());
                ironwood
            }
            _ => panic!("expected Ironwood JoinSplits"),
        };
        assert_eq!(ironwood.anchor(), bundle.anchor());
    }
}

#[test]
fn two_key_switch_joinsplits_restart_the_output_index() {
    let tx = decode(ORCHARD).unwrap();
    let nullifiers: Vec<_> = tx
        .ironwood_nullifiers()
        .copied()
        .map(<[u8; 32]>::from)
        .collect();
    assert_eq!(nullifiers.len(), 20);
    let commitments = tx.ironwood_note_commitments();
    let expected = commitments
        .zip([0, 1, 10, 11])
        .map(|(cm, index)| Ironwood::leaf_bytes(&cm.to_repr(), &nullifiers[index]));
    assert_eq!(Ironwood::leaves(&tx).count(), 4);
    assert!(Ironwood::leaves(&tx).eq(expected));
}

#[test]
fn sapling_keeps_the_filler_and_binds_the_destination() {
    for bytes in [SAPLING, SAPLING_TWO] {
        let tx = decode(bytes).unwrap();
        let signed = common(bytes);
        let statement = signed.sapling_withdrawal().unwrap().statement();
        assert!(tx
            .sapling_nullifiers()
            .copied()
            .map(<[u8; 32]>::from)
            .eq(statement.nullifiers));
        let PqShieldedOperation::SaplingWithdrawal(w) =
            tx.checked_pq_shielded().unwrap().unwrap().operation()
        else {
            panic!("expected a Sapling withdrawal")
        };
        assert_eq!(w.anchor(), statement.root);
        let original = &signed.pq_parts().unwrap().outputs()[0];
        let output = &tx.v7_fields().unwrap().pq_outputs[0];
        assert_eq!(output.lock.commitment, *original.commitment());
        assert_eq!(u64::from(output.value), u64::from(original.value()));

        let mut edited = tx.clone();
        let Transaction::V7 { v7_fields, .. } = &mut edited else {
            unreachable!()
        };
        v7_fields.pq_outputs[0].lock.commitment[0] ^= 1;
        assert!(edited.checked_pq_shielded().is_err());
        let Transaction::V7 { v7_fields, .. } = &mut edited else {
            unreachable!()
        };
        v7_fields.pq_outputs.clear();
        assert!(edited.checked_pq_shielded().is_err());
    }
}

#[test]
fn a_bounded_reader_leaves_the_next_transaction_for_its_caller() {
    for bytes in ALL {
        let stream = [bytes, TWO].concat();
        let mut remaining = stream.as_slice();
        let first = Transaction::zcash_deserialize_bounded(&mut remaining).unwrap();
        assert_eq!(first, decode(bytes).unwrap());
        assert_eq!(remaining, TWO);
        Transaction::zcash_deserialize_bounded(&mut remaining).unwrap();
        assert!(remaining.is_empty());
        let mut wrong_branch = bytes.to_vec();
        wrong_branch[8] ^= 1;
        assert!(decode(&wrong_branch).is_err());
    }
}

#[test]
fn retired_spending_key_transactions_and_the_old_identifiers_are_rejected() {
    for bytes in [
        include_bytes!("../ironwood-joinsplit-2x2.bin").as_slice(),
        include_bytes!("../ironwood-joinsplit-5x5.bin").as_slice(),
        include_bytes!("../orchard-recovery.bin").as_slice(),
        include_bytes!("../sapling-recovery.bin").as_slice(),
        include_bytes!("../retired-bonsai-payment.bin").as_slice(),
        // Signed when an Orchard key switch was bundle (3, 4).
        include_bytes!("../retired-orchard-switch.bin").as_slice(),
    ] {
        assert!(decode(bytes).is_err());
        assert!(CommonTransaction::from_v7_envelope_with_pq_shielded(
            CommonEnvelope::read(bytes).unwrap()
        )
        .is_err());
    }
}

/// A payment signed when Ironwood payloads had a bundle variant of their own, `(4, 2)`.
#[test]
fn a_payment_with_the_retired_ironwood_payload_variant_is_rejected() {
    let bytes = hex::decode(include_str!("../signed_ironwood.hex").trim()).unwrap();
    assert!(decode(&bytes).is_err());
}

/// Check the old wire bytes directly, before attempting proof verification.
#[test]
fn previous_payload_width_is_rejected_by_both_readers() {
    for bytes in [
        include_bytes!("../retired-1600-payment-2x2.bin").as_slice(),
        include_bytes!("../retired-1600-payment-5x5.bin").as_slice(),
        include_bytes!("../retired-1600-mixed-payment.bin").as_slice(),
        include_bytes!("../retired-1600-ironwood-switch.bin").as_slice(),
        include_bytes!("../retired-1600-orchard-switch.bin").as_slice(),
    ] {
        assert!(decode(bytes).is_err());
        let envelope = CommonEnvelope::read(bytes).unwrap();
        assert!(CommonTransaction::from_v7_envelope_with_pq_shielded(envelope).is_err());
    }
}

/// Restore current framing in test data only. This lets the verifier see the
/// original proofs even though the old payload width fails during decoding.
#[cfg(feature = "pq-shielded-verification")]
#[test]
fn widening_retired_payloads_cannot_reuse_their_proofs() {
    const OLD_WIDTH: usize = 1_600;
    for (bytes, outputs) in [
        (
            include_bytes!("../retired-bonsai-payment.bin").as_slice(),
            2,
        ),
        (include_bytes!("../retired-payment-2x2.bin").as_slice(), 2),
        (include_bytes!("../retired-payment-5x5.bin").as_slice(), 5),
        (include_bytes!("../retired-mixed-payment.bin").as_slice(), 7),
        (
            include_bytes!("../retired-salted-payment-2x2.bin").as_slice(),
            2,
        ),
        (
            include_bytes!("../retired-salted-payment-5x5.bin").as_slice(),
            5,
        ),
        (
            include_bytes!("../retired-salted-mixed-payment.bin").as_slice(),
            7,
        ),
        (
            include_bytes!("../retired-salted-ironwood-switch.bin").as_slice(),
            2,
        ),
        (
            include_bytes!("../retired-salted-orchard-switch.bin").as_slice(),
            4,
        ),
        (
            include_bytes!("../retired-1600-payment-2x2.bin").as_slice(),
            2,
        ),
        (
            include_bytes!("../retired-1600-ironwood-switch.bin").as_slice(),
            2,
        ),
    ] {
        assert!(decode(bytes).is_err());
        let mut envelope = WireEnvelope::parse(bytes);
        // The earliest Bonsai payment also used a different bundle identifier.
        for (pool, variant, _) in &mut envelope.deltas {
            if *pool == 4 {
                *variant = 1;
            }
        }
        for (pool, variant, _) in envelope.effects.iter_mut().chain(&mut envelope.auths) {
            if *pool == 4 {
                *variant = 1;
            }
        }
        let effects = envelope.effect_mut(4);
        let old = effects.split_off(effects.len() - outputs * OLD_WIDTH);
        for payload in old.as_chunks::<OLD_WIDTH>().0 {
            effects.extend_from_slice(payload);
            effects.resize(effects.len() + OPAQUE_PAYLOAD_LEN - OLD_WIDTH, 0);
        }
        let tx = decode(&envelope.encode()).unwrap();
        let checked = tx.checked_pq_shielded().unwrap().unwrap();
        assert!(!checked.verify(None).unwrap());
    }
}

/// The three digests captured from Common's prover, cross-checked by hashing
/// the maps and their component fields independently in wire order.
#[test]
fn pq_shielded_digest_known_answers() {
    for (bytes, id, auth, signing, fee) in [
        (
            TWO,
            "f051045413a64cb8981edeaa199bd1b9544720fd11ebd240e2ab1f8a0f7e793b",
            "b91f2a88edb9a5b3dfe6a52f0ea059b9bfda65236f614ab05d6b418c1ab01d8a",
            "9d5aee8e896711ab2f2312458ea290616bf00186498e9b9e7a0ab2b3f5cd2353",
            64000,
        ),
        (
            FIVE,
            "e1d153007e09169a67dc6761707ea3d54305ddb47a7a2209b9182b06ffbfaa4a",
            "02354ea0dcadb5a4b63f5abd7a25076c5ebfe9b6a56f4be495b79126bbbe267d",
            "3dbed41f5669bd6e624da03d07feb91c52d000247ae6ce6f555415753bc35c32",
            80000,
        ),
        (
            MIXED,
            "c3929f608522f68a08aabf8a664b4171537b988e77da8f1b4c8dcc86708b5689",
            "56b7abbe9bfe84b1cf3910c1c0a767bbe2f240b39ee0a02c7d32553c1a3d4141",
            "3ceb8eedb8b9d488a7c534334de96b14ac6439e95b912be1bcadfb55c54cd95b",
            144000,
        ),
        (
            SWITCH,
            "7f481b0bdad2b3deb43d6d96bc757df4c6856006c4383d352d0e36790c86d971",
            "59c8c3eed1f6f0a915bd612ba2ca9f790caaa66167c61181a8b4ef00efd51497",
            "91687b1b89410aef217c1f2564f3cde46d98f1c21e26bd7d82cb24c47ebbbce0",
            800,
        ),
        (
            ORCHARD,
            "8ecdb4be5b16a3e1ade5d023fd6ac0e1fe2b3c53c6048cc74797ae8582b353a6",
            "babe4294d54ef444a43a55a32b20c7dd99ef4368636c35cec91fa0fbb1d7287c",
            "b0072fac1a3973f601c40b36e8f11039c8d1125c19b344e8eedccfdfe447feaa",
            800,
        ),
        (
            SAPLING,
            "8c200b8e9dc0d59c8ee76319a128afef79450de873c03b11d21db155670d351d",
            "701c9dae6ce264b0e2da56880ac21dcb97ef34809b08113ae0165799eb9e9431",
            "17bbe64ba84599bb3a17e8fa228626df8402137814179b966cd2ef96d517512f",
            10000,
        ),
        (
            SAPLING_TWO,
            "b2478877d360bed05d4e27715a1775cde81ae18593b697acb3fa3645085f70de",
            "7511fc6a2709c4f21745e6b31a5e20e48acd59a20ebae3d564d55451cbbd9f40",
            "f7d36a3c24ea85d5276cabe987f9d37f088741c1da15227131e75d1feda62d93",
            10000,
        ),
    ] {
        let tx = decode(bytes).unwrap();
        let checked = tx.checked_pq_shielded().unwrap().unwrap();
        let (txid, authorization) = checked.digests();
        assert_eq!(hex::encode(txid.0), id);
        assert_eq!(hex::encode(authorization.0), auth);
        assert_eq!(tx.v7_fee_delta().unwrap().zatoshis(), -i64::from(fee));
        let bundle = match checked.operation() {
            PqShieldedOperation::SaplingWithdrawal(_) => [2, 1],
            _ => [4, 1],
        };
        // Variant zero with no transparent inputs or additional context.
        let digest = blake(
            b"ZcashSigHash_v7_",
            &[
                &[0],
                &txid.0,
                &blake(b"ZTxTrAmountsHash", &[]),
                &blake(b"ZTxTrScriptsHash", &[]),
                &blake(b"ZTxPqSpentOutHsh", &[]),
                &bundle,
            ],
        );
        assert_eq!(hex::encode(digest), signing);
    }
}

/// Sapling withdrawals have no JoinSplit payloads and retain their original framing.
#[test]
fn retired_salted_sapling_transactions_keep_their_identifiers() {
    for (bytes, id, auth) in [
        (
            include_bytes!("../retired-salted-sapling-one.bin").as_slice(),
            "8c200b8e9dc0d59c8ee76319a128afef79450de873c03b11d21db155670d351d",
            "340fc19b27d697649ca518275f5c51126164ea2f78e27eb97882c633d66119da",
        ),
        (
            include_bytes!("../retired-salted-sapling-two.bin").as_slice(),
            "b2478877d360bed05d4e27715a1775cde81ae18593b697acb3fa3645085f70de",
            "2d34bc4fe8ac204ed2c8295d4a6944d8496790dad01b178258f84a9291e9683b",
        ),
    ] {
        let tx = decode(bytes).unwrap();
        let (txid, authorization) = tx.checked_pq_shielded().unwrap().unwrap().digests();
        assert_eq!(hex::encode(txid.0), id);
        assert_eq!(hex::encode(authorization.0), auth);
    }
}

/// Both salted and pre-compact Hinoki proofs must fail even with the right root.
#[cfg(feature = "pq-shielded-verification")]
#[test]
fn retired_sapling_proofs_fail_with_the_correct_root() {
    let root = sapling_root();
    for bytes in [
        include_bytes!("../retired-salted-sapling-one.bin").as_slice(),
        include_bytes!("../retired-salted-sapling-two.bin").as_slice(),
        include_bytes!("../retired-salted-sapling-paid.bin").as_slice(),
        include_bytes!("../retired-pre-compact-sapling-one.bin").as_slice(),
        include_bytes!("../retired-pre-compact-sapling-two.bin").as_slice(),
        include_bytes!("../retired-pre-compact-sapling-paid.bin").as_slice(),
    ] {
        let tx = decode(bytes).unwrap();
        let payment = tx.checked_pq_shielded().unwrap().unwrap();
        let pin = matches!(
            payment.operation(),
            PqShieldedOperation::SaplingWithdrawal(_)
        )
        .then_some(root);
        assert!(!payment.verify(pin).unwrap());
    }
}

#[cfg(feature = "pq-shielded-verification")]
fn sapling_root() -> [u8; 32] {
    hex::decode("97f5175ad26a24e0a847be53efd2abe3feff78db2fa74950ed296dfd384b281b")
        .unwrap()
        .try_into()
        .unwrap()
}

#[cfg(feature = "pq-shielded-verification")]
#[test]
fn verify_each_proof_against_the_original_effects() {
    let root = sapling_root();
    for bytes in ALL {
        let tx = decode(bytes).unwrap();
        let checked = tx.checked_pq_shielded().unwrap().unwrap();
        let expected_root = match checked.operation() {
            PqShieldedOperation::SaplingWithdrawal(_) => {
                assert!(!checked.verify(None).unwrap());
                assert!(!checked.verify(Some([0; 32])).unwrap());
                Some(root)
            }
            _ => None,
        };
        assert!(checked.verify(expected_root).unwrap());
        let original = WireEnvelope::parse(bytes);
        for index in 0..original.auths.len() {
            let mut damaged = original.clone();
            *damaged.auths[index].2.last_mut().unwrap() ^= 1;
            let changed = decode(&damaged.encode()).unwrap();
            assert_eq!(tx.hash(), changed.hash());
            assert_ne!(tx.auth_digest(), changed.auth_digest());
            assert!(!changed
                .checked_pq_shielded()
                .unwrap()
                .unwrap()
                .verify(expected_root)
                .unwrap());
        }
    }
}

#[test]
fn pq_shielded_keys_are_needed_only_on_networks_configured_for_both_upgrades() {
    use crate::{
        block::Height,
        parameters::{
            testnet::{ConfiguredActivationHeights, Parameters, RegtestParameters},
            Network,
        },
    };
    assert!(!Network::Mainnet.recovery_can_activate());
    assert!(!Network::new_default_testnet().recovery_can_activate());
    for nu9 in [None, Some(1)] {
        let params = Parameters::new_regtest(RegtestParameters {
            activation_heights: ConfiguredActivationHeights {
                nu9,
                ..Default::default()
            },
            ..Default::default()
        })
        .unwrap();
        assert!(!Network::new_configured_testnet(params.clone()).recovery_can_activate());
        let params = params.with_recovery_activation_height(Height(10)).unwrap();
        let network = Network::new_configured_testnet(params);
        assert_eq!(network.recovery_can_activate(), nu9.is_some());
        assert!(!network.recovery_active(Height(9)));
        assert_eq!(network.recovery_active(Height(10)), nu9.is_some());
    }
}

#[test]
fn altered_source_data_cannot_reuse_the_signed_transaction() {
    use crate::transaction::v7::PoolBundle;
    let mut tx = decode(ORCHARD).unwrap();
    let Transaction::V7 {
        orchard_shielded_data: Some(PoolBundle::PqShielded(source)),
        ..
    } = &mut tx
    else {
        unreachable!()
    };
    source.nullifiers.swap(0, 1);
    assert!(tx.checked_pq_shielded().is_err());
    let mut tx = decode(SAPLING).unwrap();
    let Transaction::V7 {
        sapling_shielded_data: Some(PoolBundle::PqShielded(source)),
        ..
    } = &mut tx
    else {
        unreachable!()
    };
    source.balance = Default::default();
    assert!(tx.checked_pq_shielded().is_err());
}

/// Whether the node refuses `bytes` once `edit` has changed its decoded fields.
fn refused_after(bytes: &[u8], edit: impl FnOnce(&mut Transaction)) -> bool {
    let mut tx = decode(bytes).unwrap();
    edit(&mut tx);
    tx.checked_pq_shielded().is_err()
}

/// The Orchard spends, the Sapling withdrawal and the destination sit beside the
/// signed transaction and can each be replaced. Every one of them has to be the
/// one that transaction signed.
#[test]
fn pool_data_moved_between_signed_transactions_is_refused() {
    let Transaction::V7 {
        orchard_shielded_data: orchard_spends,
        ..
    } = decode(ORCHARD).unwrap()
    else {
        unreachable!()
    };
    assert!(orchard_spends.is_some());
    // Orchard spends beside a payment, and beside a switch signed without them.
    for bytes in [TWO, FIVE, MIXED, SWITCH] {
        assert!(refused_after(bytes, |tx| {
            let Transaction::V7 {
                orchard_shielded_data,
                ..
            } = tx
            else {
                unreachable!()
            };
            *orchard_shielded_data = orchard_spends.clone();
        }));
    }
    // Orchard spends removed from the switch that signed them.
    assert!(refused_after(ORCHARD, |tx| {
        let Transaction::V7 {
            orchard_shielded_data,
            ..
        } = tx
        else {
            unreachable!()
        };
        *orchard_shielded_data = None;
    }));
    // The same Orchard spends beside the JoinSplits of another switch.
    let Transaction::V7 {
        ironwood_shielded_data: other_switch,
        ..
    } = decode(SWITCH).unwrap()
    else {
        unreachable!()
    };
    assert!(refused_after(ORCHARD, |tx| {
        let Transaction::V7 {
            ironwood_shielded_data,
            ..
        } = tx
        else {
            unreachable!()
        };
        *ironwood_shielded_data = other_switch;
    }));

    let Transaction::V7 {
        sapling_shielded_data: withdrawal,
        v7_fields: withdrawal_fields,
        ..
    } = decode(SAPLING).unwrap()
    else {
        unreachable!()
    };
    // A withdrawal beside a payment.
    assert!(refused_after(TWO, |tx| {
        let Transaction::V7 {
            sapling_shielded_data,
            ..
        } = tx
        else {
            unreachable!()
        };
        *sapling_shielded_data = withdrawal;
    }));
    // A withdrawal's destination on a payment, then removed and redirected.
    assert!(refused_after(TWO, |tx| {
        let Transaction::V7 { v7_fields, .. } = tx else {
            unreachable!()
        };
        v7_fields.pq_outputs = withdrawal_fields.pq_outputs;
    }));
    assert!(refused_after(SAPLING, |tx| {
        let Transaction::V7 { v7_fields, .. } = tx else {
            unreachable!()
        };
        v7_fields.pq_outputs.clear();
    }));
    assert!(refused_after(SAPLING, |tx| {
        let Transaction::V7 { v7_fields, .. } = tx else {
            unreachable!()
        };
        v7_fields.pq_outputs[0].lock.commitment[0] ^= 1;
    }));
}

#[cfg(feature = "pq-shielded-verification")]
#[test]
fn changing_the_signed_expiry_or_an_encrypted_output_invalidates_the_proof() {
    let mut expiry = WireEnvelope::parse(TWO);
    let mut ciphertext = expiry.clone();
    expiry.header[12] ^= 1;
    *ciphertext.effect_mut(4).last_mut().unwrap() ^= 1;
    for edited in [expiry, ciphertext] {
        let tx = decode(&edited.encode()).unwrap();
        let checked = tx.checked_pq_shielded().unwrap().unwrap();
        assert!(!checked.verify(None).unwrap());
    }
}

/// One changed bit in the effects of a withdrawal, a key switch or a payment never leaves a
/// transaction the node accepts: decoding refuses it, or its proof no longer verifies. The first
/// byte of a bundle is a count or a tag, so the middle and the last byte are changed as well,
/// and in every bundle at least one of the three edits gets as far as the proof.
#[cfg(feature = "pq-shielded-verification")]
#[test]
fn changing_one_bit_of_any_effect_bundle_never_leaves_a_valid_proof() {
    let root = sapling_root();
    for bytes in ALL {
        let original = WireEnvelope::parse(bytes);
        for (index, (pool, variant, payload)) in original.effects.iter().enumerate() {
            let mut reached_the_proof = false;
            for position in [0, payload.len() / 2, payload.len() - 1] {
                let mut edited = original.clone();
                edited.effects[index].2[position] ^= 1;
                let Ok(tx) = decode(&edited.encode()) else {
                    continue;
                };
                let checked = match tx.checked_pq_shielded() {
                    Ok(Some(checked)) => checked,
                    Ok(None) => panic!("bundle ({pool}, {variant}) became an ordinary one"),
                    Err(_) => continue,
                };
                let frozen_root = matches!(
                    checked.operation(),
                    PqShieldedOperation::SaplingWithdrawal(_)
                )
                .then_some(root);
                assert!(
                    !checked.verify(frozen_root).unwrap(),
                    "bundle ({pool}, {variant}) still verifies with byte {position} changed"
                );
                reached_the_proof = true;
            }
            assert!(
                reached_the_proof,
                "no edit of bundle ({pool}, {variant}) was checked against its proof"
            );
        }
    }
}

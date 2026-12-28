//! Signed examples from Common's NU9 recovery tests. The signing digest includes
//! the bundle identifier even when the transaction has no transparent inputs.
use super::super::blake;
#[cfg(feature = "ironwood-joinsplit")]
use super::super::Envelope as WireEnvelope;
use super::{decode, Transaction};
use super::{ALL, FIVE, MIXED, ORCHARD, SAPLING, SAPLING_TWO, SWITCH, TWO};

use crate::{
    recovery_tree::{Ironwood, RecoveryPool},
    transaction::v7::RecoveryKind,
};
use halo2::pasta::group::ff::PrimeField;
use zcash_primitives::transaction::{
    v7::{recovery::Recovery as CommonRecovery, Envelope as CommonEnvelope},
    Transaction as CommonTransaction,
};

fn common(bytes: &[u8]) -> CommonTransaction {
    let envelope = CommonEnvelope::read(bytes).unwrap();
    CommonTransaction::from_v7_envelope_with_recovery(envelope).unwrap()
}

#[test]
fn signed_and_indexed_operations_agree_even_without_orchard_spends() {
    for bytes in ALL {
        let signed = common(bytes);
        let tx = decode(bytes).unwrap();
        let indexed = tx.checked_recovery().unwrap().unwrap();
        match (signed.recovery().unwrap(), indexed.kind()) {
            (CommonRecovery::SaplingWithdrawal { .. }, RecoveryKind::SaplingWithdrawal(_))
            | (CommonRecovery::BonsaiPayment { .. }, RecoveryKind::BonsaiPayment(_)) => (),
            (
                CommonRecovery::KeySwitch { orchard, .. },
                RecoveryKind::KeySwitch {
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
        assert!(bundle.payloads().iter().all(|p| p.as_bytes().len() == 1600));
        let leaves = bundle
            .joinsplits()
            .iter()
            .flat_map(|js| js.outputs.iter().zip(&js.nullifiers))
            .map(|(output, nf)| Ironwood::leaf_bytes(&output.cmx().to_bytes(), &nf.to_bytes()));
        assert!(Ironwood::leaves(&tx).eq(leaves));

        let recovery = tx.checked_recovery().unwrap().unwrap();
        let ironwood = match recovery.kind() {
            RecoveryKind::KeySwitch { ironwood, orchard } => {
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
            RecoveryKind::BonsaiPayment(ironwood) => {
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
        let RecoveryKind::SaplingWithdrawal(w) = tx.checked_recovery().unwrap().unwrap().kind()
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
        assert!(edited.checked_recovery().is_err());
        let Transaction::V7 { v7_fields, .. } = &mut edited else {
            unreachable!()
        };
        v7_fields.pq_outputs.clear();
        assert!(edited.checked_recovery().is_err());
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
        assert!(CommonTransaction::from_v7_envelope_with_recovery(
            CommonEnvelope::read(bytes).unwrap()
        )
        .is_err());
    }
}

#[cfg(feature = "ironwood-joinsplit")]
#[test]
fn changing_the_bonsai_identifier_requires_new_proofs() {
    let mut envelope = WireEnvelope::parse(include_bytes!("../retired-bonsai-payment.bin"));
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
    let tx = decode(&envelope.encode()).unwrap();
    assert!(!tx
        .checked_recovery()
        .unwrap()
        .unwrap()
        .verify(None)
        .unwrap());
}

/// Payments proved before Common replaced the Bonsai payment keys still parse,
/// because the wire format did not change, but their proofs no longer verify.
#[cfg(feature = "ironwood-joinsplit")]
#[test]
fn payments_proved_for_the_replaced_bonsai_keys_no_longer_verify() {
    for bytes in [
        include_bytes!("../retired-payment-2x2.bin").as_slice(),
        include_bytes!("../retired-payment-5x5.bin").as_slice(),
        include_bytes!("../retired-mixed-payment.bin").as_slice(),
    ] {
        let tx = decode(bytes).unwrap();
        let recovery = tx.checked_recovery().unwrap().unwrap();
        assert!(matches!(recovery.kind(), RecoveryKind::BonsaiPayment(_)));
        assert!(!recovery.verify(None).unwrap());
    }
}

/// The three digests captured from Common's prover, cross-checked by hashing
/// the maps and their component fields independently in wire order.
#[test]
fn recovery_digest_known_answers() {
    for (bytes, id, auth, signing, fee) in [
        (
            TWO,
            "6c6857e8f836cd4ab5a92db2c522013526a5cc9a3fd6aef47b33161e27f8ba3b",
            "069622329738c6838cbbaea6a1944b10dd86677d4533d060a3298ce94f21502b",
            "910cca50be5ac5097c1dba528131b84645a50ed473dd5de038d5879ca316008a",
            64000,
        ),
        (
            FIVE,
            "ca0e095d5000ed22e066546d15c67519a8e48b1c25737de096923cf9834f357c",
            "6197b0856bd55c0249707e5d02d9eee3f7445d05baa6ce7a10ed6253970e36fb",
            "faebe81b367c59099194a133da66299a4066bdab06df8f493e2f329b15795cd4",
            80000,
        ),
        (
            MIXED,
            "8b6314e9de2cffabf61b680e2eebd2e540f4aac8733fee18f87f8f91b1caf31d",
            "1a3d05d9d44bbf58b01c6fcd71ba6f015e65f0d0739f7d9c485db6ff69d000cd",
            "29def48aac6fc74203e80df4e305aa006c5f5219c57786a3bb3e1b6c3900d9ae",
            144000,
        ),
        (
            SWITCH,
            "e4969f90613f0f5adcca410ebb7397190ea67639977431f85cf67dd56580c2f4",
            "7551f31229dffd6f3a04b7add34bd974d534b26b8ac6aeb79c088599b703f270",
            "74c61c7a461f451f4afae546ace8b289db05e9182734bf4e37278b1b63225609",
            800,
        ),
        (
            ORCHARD,
            "614ded2c420ab1ed99a93cecfb040f951bf0361c1a2a8b2f5bb1b590c76d8dd0",
            "ada968744440bcab2f4815140ea2f475a8689f904c3cec0cdd0c54a4bb41c9b3",
            "aacc170fa6e1f62edf463c3193a49d8f78cd1f4205017c0159b0ddd58f9bdc84",
            800,
        ),
        (
            SAPLING,
            "8c200b8e9dc0d59c8ee76319a128afef79450de873c03b11d21db155670d351d",
            "340fc19b27d697649ca518275f5c51126164ea2f78e27eb97882c633d66119da",
            "17bbe64ba84599bb3a17e8fa228626df8402137814179b966cd2ef96d517512f",
            10000,
        ),
        (
            SAPLING_TWO,
            "b2478877d360bed05d4e27715a1775cde81ae18593b697acb3fa3645085f70de",
            "2d34bc4fe8ac204ed2c8295d4a6944d8496790dad01b178258f84a9291e9683b",
            "f7d36a3c24ea85d5276cabe987f9d37f088741c1da15227131e75d1feda62d93",
            10000,
        ),
    ] {
        let tx = decode(bytes).unwrap();
        let checked = tx.checked_recovery().unwrap().unwrap();
        let (txid, authorization) = checked.digests();
        assert_eq!(hex::encode(txid.0), id);
        assert_eq!(hex::encode(authorization.0), auth);
        assert_eq!(tx.v7_fee_delta().unwrap().zatoshis(), -i64::from(fee));
        let bundle = match checked.kind() {
            RecoveryKind::SaplingWithdrawal(_) => [2, 1],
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

#[cfg(feature = "ironwood-joinsplit")]
#[test]
fn verify_each_proof_against_the_original_effects() {
    // Both Sapling examples use the same tree from Common's wallet tests.
    let root: [u8; 32] =
        hex::decode("97f5175ad26a24e0a847be53efd2abe3feff78db2fa74950ed296dfd384b281b")
            .unwrap()
            .try_into()
            .unwrap();
    for bytes in ALL {
        let tx = decode(bytes).unwrap();
        let recovery = tx.checked_recovery().unwrap().unwrap();
        let expected_root = match recovery.kind() {
            RecoveryKind::SaplingWithdrawal(_) => {
                assert!(!recovery.verify(None).unwrap());
                assert!(!recovery.verify(Some([0; 32])).unwrap());
                Some(root)
            }
            _ => None,
        };
        assert!(recovery.verify(expected_root).unwrap());
        let original = WireEnvelope::parse(bytes);
        for index in 0..original.auths.len() {
            let mut damaged = original.clone();
            *damaged.auths[index].2.last_mut().unwrap() ^= 1;
            let changed = decode(&damaged.encode()).unwrap();
            assert_eq!(tx.hash(), changed.hash());
            assert_ne!(tx.auth_digest(), changed.auth_digest());
            assert!(!changed
                .checked_recovery()
                .unwrap()
                .unwrap()
                .verify(expected_root)
                .unwrap());
        }
    }
}

#[test]
fn recovery_keys_are_needed_only_on_networks_configured_for_both_upgrades() {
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
        orchard_shielded_data: Some(PoolBundle::Recovery(source)),
        ..
    } = &mut tx
    else {
        unreachable!()
    };
    source.nullifiers.swap(0, 1);
    assert!(tx.checked_recovery().is_err());
    let mut tx = decode(SAPLING).unwrap();
    let Transaction::V7 {
        sapling_shielded_data: Some(PoolBundle::Recovery(source)),
        ..
    } = &mut tx
    else {
        unreachable!()
    };
    source.balance = Default::default();
    assert!(tx.checked_recovery().is_err());
}

#[cfg(feature = "ironwood-joinsplit")]
#[test]
fn changing_the_signed_expiry_or_an_encrypted_output_invalidates_the_proof() {
    let mut expiry = WireEnvelope::parse(TWO);
    let mut ciphertext = expiry.clone();
    expiry.header[12] ^= 1;
    *ciphertext.effect_mut(4).last_mut().unwrap() ^= 1;
    for edited in [expiry, ciphertext] {
        let tx = decode(&edited.encode()).unwrap();
        let recovery = tx.checked_recovery().unwrap().unwrap();
        assert!(!recovery.verify(None).unwrap());
    }
}

//! Signed NU9 payments and closed-pool withdrawals.
mod agreement;

use super::{decode, Transaction, ZcashSerialize};
use crate::{
    amount::Amount,
    block::Height,
    parameters::NetworkUpgrade,
    serialization::SerializationError::Parse,
    transaction::{arbitrary::with_coins_of, v7::PqShieldedOperation, zip317},
    transparent,
};
use zcash_primitives::transaction::v7::{BundleType, Envelope};

/// Spends a note of a one-time address beside an ordinary one.
const TWO: &[u8] = include_bytes!("payment-2x2.bin");
const FIVE: &[u8] = include_bytes!("payment-5x5.bin");
const SAPLING: &[u8] = include_bytes!("sapling-one.bin");
const ORCHARD: &[u8] = include_bytes!("orchard-switch.bin");
/// Moves a note of a one-time address.
const SWITCH: &[u8] = include_bytes!("ironwood-switch.bin");
/// The JoinSplits of [`TWO`] and [`FIVE`] in one transaction.
const MIXED: &[u8] = include_bytes!("mixed-payment.bin");
const SAPLING_TWO: &[u8] = include_bytes!("sapling-two.bin");
const ALL: [&[u8]; 7] = [TWO, FIVE, SAPLING, SAPLING_TWO, ORCHARD, SWITCH, MIXED];

/// `bytes` with the coins of [`super::pq::pq_envelope`], see [`with_coins_of`].
pub(super) fn with_coins(bytes: &[u8], value: i64) -> Vec<u8> {
    let coins = decode(&super::pq::pq_envelope().encode()).unwrap();
    with_coins_of(bytes, &coins, value)
}

#[test]
fn a_payment_can_spend_and_create_legacy_and_pq_coins() {
    let coins = decode(&super::pq::pq_envelope().encode()).unwrap();
    for payment in [TWO, FIVE, MIXED] {
        let plain = decode(payment).unwrap();
        for value in [1_000, -1_000] {
            let bytes = with_coins(payment, value);
            let tx = decode(&bytes).unwrap();
            assert_eq!(tx.zcash_serialize_to_vec().unwrap(), bytes);
            assert_eq!(tx.txid_and_auth_digest(), (tx.hash(), tx.auth_digest()));
            assert_eq!(tx.raw_lock_time(), coins.raw_lock_time());
            assert_eq!(tx.inputs(), coins.inputs());
            assert_eq!(tx.outputs(), coins.outputs());
            assert_eq!(tx.pq_inputs(), coins.pq_inputs());
            assert_eq!(tx.pq_outputs(), coins.pq_outputs());

            // The coins pay the added fee, so the notes pay what they did before.
            assert_eq!(tx.ironwood_value_balance(), plain.ironwood_value_balance());
            let fee = |tx: &Transaction| -tx.v7_fee_delta().unwrap().zatoshis();
            assert_eq!(fee(&tx), fee(&plain) + value);
            assert_eq!(
                zip317::conventional_actions(&tx),
                zip317::conventional_actions(&plain) + zip317::conventional_actions(&coins),
            );

            let retained = tx.retained_memory_size_bytes();
            assert!(retained <= Transaction::max_retained_memory_size_bytes(bytes.len() as u64));
            let checked = tx.checked_pq_shielded().unwrap().unwrap();
            assert!(matches!(
                checked.operation(),
                PqShieldedOperation::Payment(_)
            ));
        }
    }
}

#[test]
fn changing_either_unlocking_script_invalidates_the_signed_view() {
    let bytes = with_coins(TWO, 1_000);
    for legacy in [true, false] {
        let mut tx = decode(&bytes).unwrap();
        let Transaction::V7 {
            inputs, v7_fields, ..
        } = &mut tx
        else {
            unreachable!()
        };
        let transparent::Input::PrevOut { unlock_script, .. } = &mut inputs[0] else {
            unreachable!()
        };
        let script = if legacy {
            unlock_script
        } else {
            &mut v7_fields.pq_inputs[0].unlock_script
        };
        let mut changed = script.as_raw_bytes().to_vec();
        changed.push(0);
        *script = transparent::Script::new(&changed);
        assert!(tx.checked_pq_shielded().is_err());
    }
}

#[cfg(feature = "pq-shielded-verification")]
#[test]
fn a_prepared_payment_cannot_verify_another_signed_transaction() {
    let first = decode(TWO).unwrap();
    let second = decode(TWO).unwrap();
    let payment = first
        .checked_pq_shielded()
        .unwrap()
        .unwrap()
        .prepare_payment(&[], &[])
        .unwrap();
    let checked = second.checked_pq_shielded().unwrap().unwrap();
    assert!(!checked.verify_prepared_payment(&payment).unwrap());
}

/// A 9-byte output retains the most per byte, and a payment keeps each one twice.
#[test]
fn only_nu9_transactions_fund_a_second_transparent_bundle() {
    let mut coins = decode(&super::pq::pq_envelope().encode()).unwrap();
    let ordinary = coins.zcash_serialize_to_vec().unwrap();
    assert!(!Transaction::may_be_pq_shielded(&ordinary));
    assert!(!Transaction::may_be_pq_shielded(&TWO[..11]));
    assert!(ALL.into_iter().all(Transaction::may_be_pq_shielded));

    let output = transparent::Output::new(Amount::zero(), transparent::Script::new(&[]));
    *coins.outputs_mut() = vec![output; 40_000];
    let bytes = with_coins_of(TWO, &coins, 1_000);
    let size = bytes.len() as u64;
    let retained = decode(&bytes).unwrap().retained_memory_size_bytes();
    assert!(retained > Transaction::max_retained_memory_size_bytes(size));
    assert!(retained <= Transaction::max_pq_shielded_retained_memory_size_bytes(size));
}

/// The coins of a v7 transaction with `counts` legacy inputs, legacy outputs, PQ inputs and
/// PQ outputs, where every script is `script`.
fn coins([inputs, outputs, pq_inputs, pq_outputs]: [usize; 4], script: &[u8]) -> Transaction {
    use crate::transaction::{self, v7::V7Fields, LockTime};
    use transparent::{OutPoint, PqInput, PqLock, PqOutput, PqParameters, Script};

    let outpoint = |index| OutPoint::from_usize(transaction::Hash([7; 32]), index);
    Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs: (0..inputs)
            .map(|index| transparent::Input::PrevOut {
                outpoint: outpoint(index),
                unlock_script: Script::new(script),
                sequence: 0,
            })
            .collect(),
        outputs: vec![transparent::Output::new(Amount::zero(), Script::new(script)); outputs],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            pq_inputs: (0..pq_inputs)
                .map(|index| PqInput {
                    outpoint: outpoint(inputs + index),
                    sequence: 0,
                    unlock_script: Script::new(script),
                })
                .collect(),
            pq_outputs: vec![
                PqOutput {
                    value: Amount::zero(),
                    lock: PqLock {
                        parameters: PqParameters::Bonsai,
                        commitment: [9; 32],
                    },
                };
                pq_outputs
            ],
            ..V7Fields::default()
        }),
    }
}

/// A payment keeps its coins twice: in this crate's fields and in Common's signed
/// transaction. The memory it reports covers what both copies hold, and stays within what
/// a caller funds before decoding. Exercise short scripts and the first byte past
/// the stream reader's chunk size.
#[test]
fn a_payment_reports_the_memory_that_both_copies_of_its_coins_hold() {
    let long_script = [0x51; 4_097];
    for (counts, script) in [
        ([0, 131_073, 0, 0], &[][..]),
        ([0, 150_000, 0, 0], &[0x51][..]),
        ([0, 0, 0, 40_000], &[][..]),
        ([20_000, 0, 20_000, 0], &[][..]),
        ([150, 150, 150, 0], &long_script[..]),
    ] {
        let bytes = with_coins_of(TWO, &coins(counts, script), 1_000);
        let shape = format!("{counts:?} coins with {}-byte scripts", script.len());
        check_retained_memory(&bytes, &shape);
    }
}

#[test]
fn decoded_transactions_account_for_the_signed_proofs() {
    check_retained_memory(SAPLING, "single-note Sapling withdrawal");
    check_retained_memory(SAPLING_TWO, "two-note Sapling withdrawal");
    check_retained_memory(TWO, "2x2 payment");
    check_retained_memory(FIVE, "5x5 payment");
    check_retained_memory(MIXED, "mixed payment");
    check_retained_memory(SWITCH, "Ironwood key switch");
    check_retained_memory(ORCHARD, "Orchard key switch");
}

#[test]
fn bounded_decode_covers_proof_buffers_before_verification() {
    for len in [1, 4_096, 4_097, 65_537] {
        let mut envelope = super::Envelope::parse(TWO);
        let auth = &mut envelope.auths[0].2;
        auth.truncate(32); // Keep the anchor and replace the single proof.
        auth.extend(super::compact_size(len));
        auth.resize(auth.len() + len as usize, 1);
        check_retained_memory(&envelope.encode(), &format!("{len}-byte proof"));
    }
}

fn check_retained_memory(bytes: &[u8], shape: &str) {
    let (tx, allocations) = zakura_test::allocations::measure(|| decode(bytes).unwrap());
    check_charge(bytes, shape, tx, allocations.retained_bytes);

    // Relay knows the message length and allocates exact-size envelope buffers.
    let (tx, allocations) = zakura_test::allocations::measure(|| {
        let mut remaining = bytes;
        let tx = Transaction::zcash_deserialize_bounded(&mut remaining).unwrap();
        assert!(remaining.is_empty());
        tx
    });
    check_charge(bytes, shape, tx, allocations.retained_bytes);
}

fn check_charge(bytes: &[u8], shape: &str, tx: Transaction, retained: usize) {
    let held = (retained + std::mem::size_of::<Transaction>()) as u64;
    let reported = tx.retained_memory_size_bytes();
    let bound = Transaction::max_pq_shielded_retained_memory_size_bytes(bytes.len() as u64);
    assert_eq!(
        reported, held,
        "{shape}: reported and retained bytes differ"
    );
    assert!(
        reported <= bound,
        "{shape}: reports {reported}, bound {bound}"
    );
}

#[test]
fn a_payment_cannot_include_a_key_switch_joinsplit() {
    let mut payment = super::Envelope::parse(MIXED);
    let mut switch = super::Envelope::parse(SWITCH);
    assert!(decode(&payment.encode()).is_ok());
    let effects = payment.effect_mut(4);
    let switch = switch.effect_mut(4);
    // Both bundles start with the JoinSplit count and the first input and output counts.
    // Replace just the 2×2 input list with ten switch nullifiers. The 5×5, payment tag,
    // balances, output payloads and proof count stay intact.
    assert_eq!(effects[..3], [2, 2, 2]);
    assert_eq!(switch[..3], [1, 10, 2]);
    effects.splice(1..3 + 2 * 32, switch[1..3 + 10 * 32].iter().copied());
    assert!(decode(&payment.encode()).is_err());
}

#[test]
fn key_switches_reject_even_a_balanced_transparent_bundle() {
    for counts in [[1, 1, 0, 0], [0, 0, 1, 1], [1, 1, 1, 1]] {
        let bundle = coins(counts, &[0x51]);
        // The same bundle is valid in a payment, with no change to the pool balances.
        assert!(decode(&with_coins_of(MIXED, &bundle, 0)).is_ok());
        for switch in [SWITCH, ORCHARD] {
            assert!(
                decode(&with_coins_of(switch, &bundle, 0)).is_err(),
                "{counts:?}"
            );
        }
    }
}

#[test]
fn only_a_payment_can_carry_coins() {
    for bytes in [SWITCH, ORCHARD, SAPLING, SAPLING_TWO] {
        assert!(decode(&with_coins(bytes, 1_000)).is_err());
    }
}

#[test]
fn a_pq_shielded_envelope_cannot_be_retagged_as_nu8() {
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
fn pq_shielded_fees_follow_the_proofs_a_transaction_carries() {
    for (bytes, actions) in [
        // A withdrawal has one PQ output and no JoinSplit, yet costs a full proof to check.
        (SAPLING, 140),
        (SAPLING_TWO, 140),
        (TWO, 160),
        (FIVE, 200),
        (MIXED, 360),
        (SWITCH, 300),
        (ORCHARD, 650),
    ] {
        let tx = decode(bytes).unwrap();
        let signed = zcash_primitives::transaction::Transaction::from_v7_envelope_with_pq_shielded(
            Envelope::read(bytes).unwrap(),
        )
        .unwrap();
        let quote = signed.pq_shielded().unwrap().fee_inputs().unwrap();
        assert_eq!(quote.logical_actions(), Some(actions));
        assert_eq!(
            quote.minimum_fee().map(u64::from),
            Some(u64::from(zip317::conventional_fee(&tx)))
        );
        assert_eq!(zip317::conventional_actions(&tx), actions);
        assert_eq!(
            u64::from(zip317::conventional_fee(&tx)),
            u64::from(actions) * 400
        );
    }
}

/// The ordinary price is two actions for a transaction this small, far less
/// than a PQ shielded proof costs to check.
#[test]
fn pq_shielded_data_without_its_signed_payment_gets_the_highest_relay_price() {
    let mut tx = decode(ORCHARD).unwrap();
    let Transaction::V7 {
        ironwood_shielded_data,
        ..
    } = &mut tx
    else {
        unreachable!()
    };
    // The Orchard spends stay, without the key switch that signed them.
    *ironwood_shielded_data = None;
    assert!(tx.checked_pq_shielded().is_err());
    assert_eq!(zip317::conventional_actions(&tx), u32::MAX);
    assert_eq!(
        u64::from(zip317::conventional_fee(&tx)),
        u64::from(u32::MAX) * 400
    );

    // With no PQ shielded data left, it is an ordinary transaction again.
    let Transaction::V7 {
        orchard_shielded_data,
        ..
    } = &mut tx
    else {
        unreachable!()
    };
    *orchard_shielded_data = None;
    assert_eq!(tx.checked_pq_shielded().map(|r| r.is_none()), Ok(true));
    assert_eq!(zip317::conventional_actions(&tx), 2);
}

/// Each JoinSplit, Orchard proof and withdrawal costs the larger of its input and output counts
/// in the global shielded budget, and nothing in the per-pool limits. This is a consensus rule.
#[test]
fn pq_shielded_operations_cost_the_larger_of_their_inputs_and_outputs() {
    use crate::transaction::ShieldedActionCounts;

    for (bytes, units) in [
        (TWO, 2),
        (FIVE, 5),
        // One JoinSplit of each size.
        (MIXED, 2 + 5),
        (SAPLING, 2),
        (SAPLING_TWO, 2),
        // Ten inputs and two outputs.
        (SWITCH, 10),
        // The same JoinSplit and two Orchard proofs with ten inputs each.
        (ORCHARD, 10 + 2 * 10),
    ] {
        let counts = decode(bytes).unwrap().shielded_action_counts();
        assert_eq!(
            counts,
            ShieldedActionCounts {
                pq_shielded_units: units,
                ..Default::default()
            }
        );
        assert_eq!(counts.cost(), units);
        assert_eq!(counts.saturating_add(counts).cost(), 2 * units);
    }
}

/// ZIP 221 counts transactions with the ordinary Sapling, Orchard and Ironwood fields. A
/// withdrawal, a key switch and a payment have none of them, so they add nothing to the
/// transaction counts a header commits to, although they spend and create notes. This is a
/// consensus rule, so this fails as soon as they start to count.
#[test]
fn pq_shielded_operations_add_nothing_to_history_counts() {
    use crate::{
        block::{Block, Header},
        serialization::ZcashDeserializeInto,
    };
    use std::sync::Arc;

    let transactions: Vec<_> = ALL
        .iter()
        .map(|bytes| Arc::new(decode(bytes).unwrap()))
        .collect();
    for tx in &transactions {
        assert!(tx.has_shielded_inputs());
    }

    let header: Header = zakura_test::vectors::DUMMY_HEADER
        .zcash_deserialize_into()
        .unwrap();
    let block = Block {
        header: Arc::new(header),
        transactions,
    };
    // The block spends notes of all three pools and adds Ironwood notes.
    assert!(block.sapling_nullifiers().next().is_some());
    assert!(block.orchard_nullifiers().next().is_some());
    assert!(block.ironwood_nullifiers().next().is_some());
    assert!(block.ironwood_note_commitments().next().is_some());
    assert_eq!(block.sapling_transactions_count(), 0);
    assert_eq!(block.orchard_transactions_count(), 0);
    assert_eq!(block.ironwood_transactions_count(), 0);
}

#[test]
fn sapling_pays_a_single_pq_output_without_ironwood() {
    for bytes in [SAPLING, SAPLING_TWO] {
        let tx = decode(bytes).unwrap();
        let checked = tx.checked_pq_shielded().unwrap().unwrap();
        assert!(matches!(
            checked.operation(),
            PqShieldedOperation::SaplingWithdrawal(_)
        ));
        assert_eq!(tx.sapling_nullifiers().count(), 2);
        assert!(tx.has_shielded_inputs());
        assert!(!tx.has_shielded_outputs());
        assert_eq!(tx.v7_fields().unwrap().pq_outputs.len(), 1);
        assert_eq!(tx.ironwood_nullifiers().count(), 0);
        assert_eq!(tx.ironwood_note_commitments().count(), 0);
    }
}

#[test]
fn a_key_switch_can_be_funded_by_ironwood_alone() {
    for (bytes, has_orchard) in [(SWITCH, false), (ORCHARD, true)] {
        let tx = decode(bytes).unwrap();
        let checked = tx.checked_pq_shielded().unwrap().unwrap();
        let PqShieldedOperation::KeySwitch { orchard, .. } = checked.operation() else {
            panic!("expected key switch")
        };
        assert_eq!(orchard.is_some(), has_orchard);
        assert_eq!(
            tx.orchard_nullifiers().count(),
            if has_orchard { 10 } else { 0 }
        );
    }
}

#[test]
fn generated_transactions_keep_ordinary_data_untagged_and_pq_shielded_data_intact() {
    use crate::transaction::{arbitrary::edit_standard, v7::PoolBundle};
    let mut slot: Option<PoolBundle<u8, u8>> = Some(PoolBundle::new_standard(7));
    assert_eq!(serde_json::to_value(&slot).unwrap(), 7);
    edit_standard(&mut slot, |data| *data = None);
    assert!(slot.is_none());
    edit_standard(&mut slot, |_| panic!("no data to edit"));

    let mut tx = decode(TWO).unwrap();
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
    assert_eq!(tx.zcash_serialize_to_vec().unwrap(), TWO);
}

#[test]
fn pq_shielded_diagnostics_omit_the_signed_buffers_and_pair_index() {
    let Transaction::V7 {
        sapling_shielded_data,
        ..
    } = decode(SAPLING).unwrap()
    else {
        unreachable!()
    };
    let source = serde_json::to_value(sapling_shielded_data).unwrap();
    assert_eq!(source["nullifiers"].as_array().unwrap().len(), 2);
    assert!(source.get("anchor").is_some() && source.get("balance").is_some());
    let Transaction::V7 {
        ironwood_shielded_data,
        ..
    } = decode(TWO).unwrap()
    else {
        unreachable!()
    };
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
        assert!(tx.contains_pq_shielded_bundles());
        assert!(tx.uses_shielded_pool(source));
        assert_eq!(tx.uses_shielded_pool(Ironwood), source == Orchard);
        assert!(!tx.has_standard_sapling_bundle());
        assert!(!tx.has_standard_orchard_bundle());
        assert!(!tx.has_standard_ironwood_bundle());
    }
}

#[test]
fn changing_the_pq_shielded_branch_invalidates_the_signed_view() {
    use crate::transaction::v7::PqShieldedError;
    let mut tx = decode(TWO).unwrap();
    let Transaction::V7 {
        network_upgrade, ..
    } = &mut tx
    else {
        unreachable!()
    };
    *network_upgrade = NetworkUpgrade::Nu8;
    assert_eq!(
        tx.checked_pq_shielded().err(),
        Some(PqShieldedError::WrongNetworkUpgrade)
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

#[test]
fn the_memory_bound_also_covers_a_short_invalid_sapling_proof() {
    let mut envelope = super::Envelope::parse(SAPLING);
    envelope.auths[0].2.truncate(1);
    let bytes = envelope.encode();
    check_retained_memory(&bytes, "one-byte Sapling proof");
    let tx = decode(&bytes).unwrap();
    let retained = tx.retained_memory_size_bytes();
    let bound = Transaction::max_retained_memory_size_bytes(bytes.len() as u64);
    assert!(retained <= bound, "retained {retained}, bound {bound}");
}

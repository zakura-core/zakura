//! Fixed test vectors for transactions.

use arbitrary::v5_transactions;
use chrono::DateTime;
use eyre::{Result, WrapErr};
use rand_10::{rng as thread_rng, seq::IteratorRandom};
use std::io::ErrorKind;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::LazyLock;

use crate::{
    block::{Block, Height, MAX_BLOCK_BYTES},
    memory::AttributedMemorySize,
    parameters::Network,
    primitives::zcash_primitives::PrecomputedTxData,
    serialization::{SerializationError, ZcashDeserialize, ZcashDeserializeInto, ZcashSerialize},
    transaction::{sighash::SigHasher, txid::TxIdBuilder},
    transparent::Script,
};

use zakura_test::{
    vectors::{ZIP143_1, ZIP143_2, ZIP243_1, ZIP243_2, ZIP243_3},
    zip0143, zip0243, zip0244,
};

use super::super::*;
use super::ironwood_v6_tx_hash;
pub static EMPTY_V5_TX: LazyLock<Transaction> = LazyLock::new(|| Transaction::V5 {
    network_upgrade: NetworkUpgrade::Nu5,
    lock_time: LockTime::min_lock_time_timestamp(),
    expiry_height: block::Height(0),
    inputs: Vec::new(),
    outputs: Vec::new(),
    sapling_shielded_data: None,
    orchard_shielded_data: None,
});

#[test]
fn attributed_memory_size_counts_orchard_proof_capacity() {
    let template = Network::iter()
        .flat_map(|network| v5_transactions(network.block_iter()))
        .find(|transaction| transaction.orchard_shielded_data().is_some())
        .expect("test vectors include an Orchard transaction");
    let mut compact = template.clone();
    let mut reserved = template;

    let proof_capacity = |transaction: &Transaction| {
        transaction
            .orchard_shielded_data()
            .expect("selected transaction has Orchard data")
            .proof
            .0
            .capacity()
    };
    compact
        .orchard_shielded_data_mut()
        .expect("selected transaction has Orchard data")
        .proof
        .0
        .shrink_to_fit();
    let reserved_proof = &mut reserved
        .orchard_shielded_data_mut()
        .expect("selected transaction has Orchard data")
        .proof
        .0;
    reserved_proof.shrink_to_fit();
    reserved_proof.reserve(1024);

    assert_eq!(compact, reserved);
    assert!(proof_capacity(&reserved) > proof_capacity(&compact));
    assert_eq!(
        reserved
            .attributed_memory_size_bytes()
            .saturating_sub(compact.attributed_memory_size_bytes()),
        u64::try_from(proof_capacity(&reserved) - proof_capacity(&compact)).unwrap()
    );
}

#[test]
fn transaction_inline_size_excludes_sprout_sapling_and_orchard_bundles() {
    // Allow the inline Ironwood bundle, but keep the other pools from
    // enlarging every transparent or Ironwood-only transaction.
    assert!(
        std::mem::size_of::<Transaction>() <= 256,
        "size_of::<Transaction>() is {} bytes",
        std::mem::size_of::<Transaction>()
    );
}

#[test]
fn attributed_memory_size_counts_boxed_sprout_sapling_and_orchard_bundles() {
    fn bundle_bytes<T: AttributedMemorySize>(bundle: &T) -> u64 {
        u64::try_from(std::mem::size_of::<T>()).unwrap() + bundle.attributed_memory_size_bytes()
    }

    let mut seen = [false; 5];
    for (_, transaction) in
        Network::iter().flat_map(|network| arbitrary::test_transactions(&network))
    {
        let mut without_bundles = transaction.as_ref().clone();
        // Cloning can shrink vector capacities, so compare the same clone
        // before and after removing its bundles.
        let original_bytes = without_bundles.attributed_memory_size_bytes();
        let removed_bytes = match &mut without_bundles {
            Transaction::V2 { joinsplit_data, .. } | Transaction::V3 { joinsplit_data, .. } => {
                seen[0] |= joinsplit_data.is_some();
                joinsplit_data.take().as_deref().map_or(0, bundle_bytes)
            }
            Transaction::V4 {
                joinsplit_data,
                sapling_shielded_data,
                ..
            } => {
                seen[1] |= joinsplit_data.is_some();
                seen[2] |= sapling_shielded_data.is_some();
                joinsplit_data.take().as_deref().map_or(0, bundle_bytes)
                    + sapling_shielded_data
                        .take()
                        .as_deref()
                        .map_or(0, bundle_bytes)
            }
            Transaction::V5 {
                sapling_shielded_data,
                orchard_shielded_data,
                ..
            }
            | Transaction::V6 {
                sapling_shielded_data,
                orchard_shielded_data,
                ..
            } => {
                seen[3] |= sapling_shielded_data.is_some();
                seen[4] |= orchard_shielded_data.is_some();
                sapling_shielded_data
                    .take()
                    .as_deref()
                    .map_or(0, bundle_bytes)
                    + orchard_shielded_data
                        .take()
                        .as_deref()
                        .map_or(0, bundle_bytes)
            }
            _ => continue,
        };

        assert_eq!(
            original_bytes - without_bundles.attributed_memory_size_bytes(),
            removed_bytes,
        );
        if seen.into_iter().all(|present| present) {
            break;
        }
    }
    assert_eq!(
        seen, [true; 5],
        "vectors cover both Sprout proofs, both Sapling anchors, and Orchard"
    );
}

/// No list element of a decoded transaction retains more bytes per byte of its
/// minimum encoding than `MAX_RETAINED_BYTES_PER_ENCODED_BYTE`, so the per-byte
/// rate of `Transaction::max_retained_memory_size_bytes` holds for every part.
#[test]
fn no_transaction_element_retains_more_per_encoded_byte_than_the_bound() {
    use crate::{
        primitives::{Bctv14Proof, Groth16Proof},
        serialization::TrustedPreallocate,
    };

    /// The decoder sizes these lists from their counts.
    const EXACT: u64 = 1;
    /// The decoder grows these lists as it reads them, so their capacity can
    /// reach twice their length. A list of one to three elements gets four
    /// slots, which the fixed fields around it pay for.
    const GROWN: u64 = 2;

    /// Checks that `capacity` slots of `T` per element fit the rate for
    /// `min_encoded` bytes.
    fn retains_within_the_rate<T>(name: &str, min_encoded: u64, capacity: u64) {
        let inline = u64::try_from(std::mem::size_of::<T>()).expect("a size fits in u64");
        let retained = capacity * inline;
        assert!(
            retained <= MAX_RETAINED_BYTES_PER_ENCODED_BYTE * min_encoded,
            "{name} keeps {retained} bytes for {min_encoded} encoded bytes",
        );
    }

    let proof = <Groth16Proof as TrustedPreallocate>::min_serialized_size();
    let spend_sig =
        <redjubjub::Signature<redjubjub::SpendAuth> as TrustedPreallocate>::min_serialized_size();
    retains_within_the_rate::<transparent::Input>(
        "a transparent input",
        <transparent::Input as TrustedPreallocate>::min_serialized_size(),
        EXACT,
    );
    retains_within_the_rate::<transparent::Output>(
        "a transparent output",
        <transparent::Output as TrustedPreallocate>::min_serialized_size(),
        EXACT,
    );
    // A PQ input encodes its outpoint and sequence, and its script's length in
    // the authorizing data, as a legacy input does.
    retains_within_the_rate::<transparent::PqInput>(
        "a PQ input",
        serialize::MIN_TRANSPARENT_INPUT_SIZE,
        EXACT,
    );
    retains_within_the_rate::<transparent::PqOutput>(
        "a PQ output",
        transparent::PqOutput::SERIALIZED_SIZE.into(),
        GROWN,
    );
    retains_within_the_rate::<sapling::Spend<sapling::PerSpendAnchor>>(
        "a v4 Sapling spend",
        <sapling::Spend<sapling::PerSpendAnchor> as TrustedPreallocate>::min_serialized_size(),
        EXACT,
    );
    retains_within_the_rate::<sapling::Spend<sapling::SharedAnchor>>(
        "a v5 Sapling spend",
        <sapling::SpendPrefixInTransactionV5 as TrustedPreallocate>::min_serialized_size()
            + proof
            + spend_sig,
        EXACT,
    );
    retains_within_the_rate::<sapling::Output>(
        "a v4 Sapling output",
        <sapling::OutputInTransactionV4 as TrustedPreallocate>::min_serialized_size(),
        EXACT,
    );
    retains_within_the_rate::<sapling::Output>(
        "a v5 Sapling output",
        <sapling::OutputPrefixInTransactionV5 as TrustedPreallocate>::min_serialized_size() + proof,
        EXACT,
    );
    retains_within_the_rate::<orchard::AuthorizedAction>(
        "an Orchard or Ironwood action",
        orchard::shielded_data::AUTHORIZED_ACTION_SIZE,
        EXACT,
    );
    retains_within_the_rate::<sprout::JoinSplit<Bctv14Proof>>(
        "a BCTV14 JoinSplit",
        <sprout::JoinSplit<Bctv14Proof> as TrustedPreallocate>::min_serialized_size(),
        EXACT,
    );
    retains_within_the_rate::<sprout::JoinSplit<Groth16Proof>>(
        "a Groth16 JoinSplit",
        <sprout::JoinSplit<Groth16Proof> as TrustedPreallocate>::min_serialized_size(),
        EXACT,
    );
    // A lockbox deposit encodes a compact-size lockbox id, at least 1 byte,
    // and an 8-byte value.
    retains_within_the_rate::<v7::LockboxDeposit>("a lockbox deposit", 1 + 8, GROWN);
    retains_within_the_rate::<v7::MinerSignal>("a miner signal", 2, EXACT);
}

/// A decoded transaction retains no more than
/// `Transaction::max_retained_memory_size_bytes` of its encoded size: every
/// vector transaction, and the encodings that retain the most per byte.
#[test]
fn decoded_transactions_stay_within_their_retained_memory_bound() {
    /// Decodes `transaction`'s encoding as a peer's body is decoded, checks the
    /// bound, and returns what it retains and the bound.
    fn retained_and_bound(transaction: &Transaction) -> (u64, u64) {
        let bytes = transaction
            .zcash_serialize_to_vec()
            .expect("vec serialization is infallible");
        let decoded = Transaction::zcash_deserialize_bounded(&mut bytes.as_slice())
            .expect("the encoding decodes");
        let retained = decoded.retained_memory_size_bytes();
        let bound = Transaction::max_retained_memory_size_bytes(
            u64::try_from(bytes.len()).expect("a length fits in u64"),
        );
        assert!(
            retained <= bound,
            "a {}-byte v{} transaction retains {retained} bytes, above its bound of {bound}",
            bytes.len(),
            decoded.version(),
        );
        (retained, bound)
    }

    for (_, transaction) in
        Network::iter().flat_map(|network| arbitrary::test_transactions(&network))
    {
        retained_and_bound(&transaction);
    }

    let outputs = |count| {
        vec![
            transparent::Output {
                value: Amount::try_from(1).expect("1 is a valid amount"),
                lock_script: Script::new(&[]),
            };
            count
        ]
    };
    let inputs = |count: u32| -> Vec<transparent::Input> {
        (0..count)
            .map(|index| transparent::Input::PrevOut {
                outpoint: transparent::OutPoint {
                    hash: Hash([1; 32]),
                    index,
                },
                unlock_script: Script::new(&[]),
                sequence: 0,
            })
            .collect()
    };
    let v5 = |outputs| Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        lock_time: LockTime::unlocked(),
        expiry_height: block::Height(0),
        inputs: Vec::new(),
        outputs,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };
    let v7 = |outputs| Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: block::Height(0),
        inputs: Vec::new(),
        outputs,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::default(),
    };
    // The smallest encodings, where the fixed part dominates.
    retained_and_bound(&Transaction::V1 {
        inputs: Vec::new(),
        outputs: Vec::new(),
        lock_time: LockTime::unlocked(),
    });
    retained_and_bound(&v5(Vec::new()));
    retained_and_bound(&v7(Vec::new()));
    // Empty-script inputs and outputs retain the most per encoded byte. The
    // counts straddle the decoder's first growth of a list.
    for count in [1, 1_025, 40_000] {
        retained_and_bound(&Transaction::V4 {
            inputs: inputs(count),
            outputs: Vec::new(),
            lock_time: LockTime::unlocked(),
            expiry_height: block::Height(0),
            joinsplit_data: None,
            sapling_shielded_data: None,
        });
        retained_and_bound(&v5(outputs(usize::try_from(count).expect("fits usize"))));
        retained_and_bound(&v7(outputs(usize::try_from(count).expect("fits usize"))));
    }
    // A body of empty-script outputs comes close to the bound, so the bound
    // asks for little more than the worst body holds.
    let (retained, bound) = retained_and_bound(&v5(outputs(200_000)));
    assert!(
        retained * 10 >= bound * 8,
        "{retained} retained bytes are far below the bound of {bound}",
    );
}

/// Build a mock output list for pre-V5 transactions, with (index+1)
/// copies of `output`, which is used to computed the sighash.
///
/// Pre-V5, the entire output list is not used; only the output for the
/// given index is read. Therefore, we just need a list where `array[index]`
/// is the given `output`.
fn mock_pre_v5_output_list(output: transparent::Output, index: usize) -> Vec<transparent::Output> {
    std::iter::repeat_n(output, index + 1).collect()
}

fn deserialize_canonical_zip244_test_vector(
    bytes: &[u8],
) -> Result<Option<Transaction>, SerializationError> {
    match bytes.zcash_deserialize_into::<Transaction>() {
        Ok(transaction) => Ok(Some(transaction)),
        Err(SerializationError::NonCanonicalShieldedProofSize) => Ok(None),
        Err(error) => Err(error),
    }
}

#[test]
fn zip244_noncanonical_orchard_proof_sizes_are_rejected() -> Result<()> {
    let _init_guard = zakura_test::init();
    let mut canonical_count = 0;
    let mut rejected_count = 0;

    for test in zip0244::TEST_VECTORS.iter() {
        if deserialize_canonical_zip244_test_vector(&test.tx)?.is_some() {
            canonical_count += 1;
        } else {
            rejected_count += 1;
        }
    }

    assert!(
        canonical_count > 0,
        "ZIP-244 vectors include canonical transactions"
    );
    assert!(
        rejected_count > 0,
        "ZIP-244 vectors include noncanonical Orchard proof sizes"
    );

    Ok(())
}

#[test]
fn transactionhash_struct_from_str_roundtrip() {
    let _init_guard = zakura_test::init();

    let hash: Hash = "3166411bd5343e0b284a108f39a929fbbb62619784f8c6dafe520703b5b446bf"
        .parse()
        .unwrap();

    assert_eq!(
        format!("{hash:?}"),
        r#"transaction::Hash("3166411bd5343e0b284a108f39a929fbbb62619784f8c6dafe520703b5b446bf")"#
    );
    assert_eq!(
        hash.to_string(),
        "3166411bd5343e0b284a108f39a929fbbb62619784f8c6dafe520703b5b446bf"
    );
}

#[test]
fn auth_digest_struct_from_str_roundtrip() {
    let _init_guard = zakura_test::init();

    let digest: AuthDigest = "3166411bd5343e0b284a108f39a929fbbb62619784f8c6dafe520703b5b446bf"
        .parse()
        .unwrap();

    assert_eq!(
        format!("{digest:?}"),
        r#"AuthDigest("3166411bd5343e0b284a108f39a929fbbb62619784f8c6dafe520703b5b446bf")"#
    );
    assert_eq!(
        digest.to_string(),
        "3166411bd5343e0b284a108f39a929fbbb62619784f8c6dafe520703b5b446bf"
    );
}

#[test]
fn wtx_id_struct_from_str_roundtrip() {
    let _init_guard = zakura_test::init();

    let wtx_id: WtxId = "3166411bd5343e0b284a108f39a929fbbb62619784f8c6dafe520703b5b446bf0000000000000000000000000000000000000000000000000000000000000001"
        .parse()
        .unwrap();

    assert_eq!(
        format!("{wtx_id:?}"),
        r#"WtxId { id: transaction::Hash("3166411bd5343e0b284a108f39a929fbbb62619784f8c6dafe520703b5b446bf"), auth_digest: AuthDigest("0000000000000000000000000000000000000000000000000000000000000001") }"#
    );
    assert_eq!(
        wtx_id.to_string(),
        "3166411bd5343e0b284a108f39a929fbbb62619784f8c6dafe520703b5b446bf0000000000000000000000000000000000000000000000000000000000000001"
    );
}

#[test]
fn librustzcash_tx_deserialize_and_round_trip() {
    let _init_guard = zakura_test::init();

    let tx = Transaction::zcash_deserialize(&zakura_test::vectors::GENERIC_TESTNET_TX[..])
        .expect("transaction test vector from librustzcash should deserialize");

    let mut data2 = Vec::new();
    tx.zcash_serialize(&mut data2).expect("tx should serialize");

    assert_eq!(&zakura_test::vectors::GENERIC_TESTNET_TX[..], &data2[..]);
}

#[test]
fn librustzcash_tx_hash() {
    let _init_guard = zakura_test::init();

    let tx = Transaction::zcash_deserialize(&zakura_test::vectors::GENERIC_TESTNET_TX[..])
        .expect("transaction test vector from librustzcash should deserialize");

    // TxID taken from comment in zakura_test::vectors
    let hash = tx.hash();
    let expected = "64f0bd7fe30ce23753358fe3a2dc835b8fba9c0274c4e2c54a6f73114cb55639"
        .parse::<Hash>()
        .expect("hash should parse correctly");

    assert_eq!(hash, expected);
}

#[test]
fn v5_orchard_cross_address_flag_fails_serialization() {
    let _init_guard = zakura_test::init();

    let mut tx = Network::iter()
        .flat_map(|network| v5_transactions(network.block_iter()))
        .find(|transaction| transaction.orchard_shielded_data().is_some())
        .expect("test vectors include an Orchard transaction");

    let Transaction::V5 {
        orchard_shielded_data: Some(orchard_shielded_data),
        ..
    } = &mut tx
    else {
        unreachable!("test transaction is V5 with Orchard shielded data");
    };

    orchard_shielded_data
        .flags
        .insert(crate::orchard::Flags::ENABLE_CROSS_ADDRESS);

    let error = tx
        .zcash_serialize_to_vec()
        .expect_err("V5 Orchard flags must reject reserved cross-address bit");

    assert_eq!(error.kind(), ErrorKind::InvalidData);
}

#[test]
fn v5_orchard_cross_address_flag_fails_deserialization() {
    let _init_guard = zakura_test::init();

    let mut tx = Network::iter()
        .flat_map(|network| v5_transactions(network.block_iter()))
        .find(|transaction| transaction.orchard_shielded_data().is_some())
        .expect("test vectors include an Orchard transaction");

    let original_bytes = tx
        .zcash_serialize_to_vec()
        .expect("valid V5 transaction should serialize");

    let Transaction::V5 {
        orchard_shielded_data: Some(orchard_shielded_data),
        ..
    } = &mut tx
    else {
        unreachable!("test transaction is V5 with Orchard shielded data");
    };

    orchard_shielded_data
        .flags
        .toggle(crate::orchard::Flags::ENABLE_SPENDS);

    let toggled_bytes = tx
        .zcash_serialize_to_vec()
        .expect("V5 Orchard spend flag should serialize");
    let differing_indices: Vec<_> = original_bytes
        .iter()
        .zip(&toggled_bytes)
        .enumerate()
        .filter_map(|(index, (original, toggled))| (original != toggled).then_some(index))
        .collect();
    let [flags_index] = differing_indices.as_slice() else {
        panic!("toggling the Orchard spend flag should change exactly one byte");
    };

    let mut malformed_bytes = original_bytes;
    malformed_bytes[*flags_index] = crate::orchard::Flags::ENABLE_CROSS_ADDRESS.bits();

    let error = Transaction::zcash_deserialize(&malformed_bytes[..])
        .expect_err("V5 Orchard flags must reject reserved cross-address bit");

    assert!(matches!(
        error,
        SerializationError::Parse("invalid reserved orchard flags")
    ));
}

/// V6 Orchard keeps the cross-address bit reserved on the wire, even though
/// V6 Ironwood uses the same internal `Flags` type and permits that bit.
#[test]
fn v6_orchard_cross_address_flag_fails_serialization_and_deserialization() {
    let _init_guard = zakura_test::init();

    let mut shielded_data = Network::iter()
        .flat_map(|network| v5_transactions(network.block_iter()))
        .find_map(|transaction| transaction.orchard_shielded_data().cloned())
        .expect("test vectors include an Orchard transaction");

    let make_tx = |shielded_data: crate::orchard::ShieldedData| Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: Some(Box::new(shielded_data)),
        ironwood_shielded_data: None,
    };

    let valid_bytes = make_tx(shielded_data.clone())
        .zcash_serialize_to_vec()
        .expect("V6 Orchard flags without cross-address must serialize");

    let mut toggled = shielded_data.clone();
    toggled.flags.toggle(crate::orchard::Flags::ENABLE_SPENDS);
    let toggled_bytes = make_tx(toggled)
        .zcash_serialize_to_vec()
        .expect("V6 Orchard spend flag should serialize");
    let differing_indices: Vec<_> = valid_bytes
        .iter()
        .zip(&toggled_bytes)
        .enumerate()
        .filter_map(|(index, (original, toggled))| (original != toggled).then_some(index))
        .collect();
    let [flags_index] = differing_indices.as_slice() else {
        panic!("toggling the V6 Orchard spend flag should change exactly one byte");
    };

    shielded_data
        .flags
        .insert(crate::orchard::Flags::ENABLE_CROSS_ADDRESS);
    let error = make_tx(shielded_data)
        .zcash_serialize_to_vec()
        .expect_err("V6 Orchard flags must reject reserved cross-address bit");
    assert_eq!(error.kind(), ErrorKind::InvalidData);

    let mut malformed_bytes = valid_bytes;
    malformed_bytes[*flags_index] |= crate::orchard::Flags::ENABLE_CROSS_ADDRESS.bits();
    let error = Transaction::zcash_deserialize(&malformed_bytes[..])
        .expect_err("V6 Orchard flags must reject reserved cross-address bit");
    assert!(matches!(
        error,
        SerializationError::Parse("invalid reserved orchard flags")
    ));
}

/// V6 Ironwood must round-trip `ENABLE_CROSS_ADDRESS`, while still rejecting
/// undefined flag bits 3..7.
#[test]
fn v6_ironwood_cross_address_flag_round_trips_and_rejects_reserved_bits() {
    let _init_guard = zakura_test::init();

    let mut shielded_data = Network::iter()
        .flat_map(|network| v5_transactions(network.block_iter()))
        .find_map(|transaction| transaction.orchard_shielded_data().cloned())
        .expect("test vectors include an Orchard transaction");
    shielded_data
        .flags
        .insert(crate::orchard::Flags::ENABLE_CROSS_ADDRESS);

    let make_tx = |shielded_data: crate::ironwood::ShieldedData| Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: Some(shielded_data),
    };

    let tx = make_tx(shielded_data.clone());
    let cross_address_bytes = tx
        .zcash_serialize_to_vec()
        .expect("V6 Ironwood must allow the cross-address bit on the wire");
    let parsed = Transaction::zcash_deserialize(&cross_address_bytes[..])
        .expect("V6 Ironwood cross-address flag must deserialize");
    assert!(parsed
        .ironwood_shielded_data()
        .expect("test transaction has Ironwood data")
        .flags
        .contains(crate::orchard::Flags::ENABLE_CROSS_ADDRESS));

    shielded_data
        .flags
        .remove(crate::orchard::Flags::ENABLE_CROSS_ADDRESS);
    let without_cross_address_bytes = make_tx(shielded_data)
        .zcash_serialize_to_vec()
        .expect("V6 Ironwood flags without cross-address must serialize");
    let differing_indices: Vec<_> = cross_address_bytes
        .iter()
        .zip(&without_cross_address_bytes)
        .enumerate()
        .filter_map(|(index, (with, without))| (with != without).then_some(index))
        .collect();
    let [flags_index] = differing_indices.as_slice() else {
        panic!("toggling the V6 Ironwood cross-address flag should change exactly one byte");
    };

    let mut reserved_bit_bytes = cross_address_bytes;
    reserved_bit_bytes[*flags_index] |= 0b0000_1000;
    let error = Transaction::zcash_deserialize(&reserved_bit_bytes[..])
        .expect_err("V6 Ironwood flags must reject reserved bits 3..7");
    assert!(matches!(
        error,
        SerializationError::Parse("invalid reserved orchard flags")
    ));
}

#[test]
fn doesnt_deserialize_transaction_with_invalid_value_balance() {
    let _init_guard = zakura_test::init();

    let dummy_transaction = Transaction::V4 {
        inputs: vec![],
        outputs: vec![],
        lock_time: LockTime::Height(Height(1)),
        expiry_height: Height(10),
        joinsplit_data: None,
        sapling_shielded_data: None,
    };

    let mut input_bytes = Vec::new();
    dummy_transaction
        .zcash_serialize(&mut input_bytes)
        .expect("dummy transaction should serialize");
    // Set value balance to non-zero
    // There are 4 * 4 byte fields and 2 * 1 byte compact sizes = 18 bytes before the 8 byte amount
    // (Zcash is little-endian unless otherwise specified:
    // https://zips.z.cash/protocol/nu5.pdf#endian)
    input_bytes[18] = 1;

    let result = Transaction::zcash_deserialize(&input_bytes[..]);

    assert!(matches!(
        result,
        Err(SerializationError::BadTransactionBalance)
    ));
}

#[test]
fn zip143_deserialize_and_round_trip() {
    let _init_guard = zakura_test::init();

    let tx1 = Transaction::zcash_deserialize(&zakura_test::vectors::ZIP143_1[..])
        .expect("transaction test vector from ZIP143 should deserialize");

    let mut data1 = Vec::new();
    tx1.zcash_serialize(&mut data1)
        .expect("tx should serialize");

    assert_eq!(&zakura_test::vectors::ZIP143_1[..], &data1[..]);

    let tx2 = Transaction::zcash_deserialize(&zakura_test::vectors::ZIP143_2[..])
        .expect("transaction test vector from ZIP143 should deserialize");

    let mut data2 = Vec::new();
    tx2.zcash_serialize(&mut data2)
        .expect("tx should serialize");

    assert_eq!(&zakura_test::vectors::ZIP143_2[..], &data2[..]);
}

#[test]
fn zip243_deserialize_and_round_trip() {
    let _init_guard = zakura_test::init();

    let tx1 = Transaction::zcash_deserialize(&zakura_test::vectors::ZIP243_1[..])
        .expect("transaction test vector from ZIP243 should deserialize");

    let mut data1 = Vec::new();
    tx1.zcash_serialize(&mut data1)
        .expect("tx should serialize");

    assert_eq!(&zakura_test::vectors::ZIP243_1[..], &data1[..]);

    let tx2 = Transaction::zcash_deserialize(&zakura_test::vectors::ZIP243_2[..])
        .expect("transaction test vector from ZIP243 should deserialize");

    let mut data2 = Vec::new();
    tx2.zcash_serialize(&mut data2)
        .expect("tx should serialize");

    assert_eq!(&zakura_test::vectors::ZIP243_2[..], &data2[..]);

    let tx3 = Transaction::zcash_deserialize(&zakura_test::vectors::ZIP243_3[..])
        .expect("transaction test vector from ZIP243 should deserialize");

    let mut data3 = Vec::new();
    tx3.zcash_serialize(&mut data3)
        .expect("tx should serialize");

    assert_eq!(&zakura_test::vectors::ZIP243_3[..], &data3[..]);
}

#[test]
fn deserialize_large_transaction() {
    let _init_guard = zakura_test::init();

    // Create a dummy input and output.
    let input =
        transparent::Input::zcash_deserialize(&zakura_test::vectors::DUMMY_INPUT1[..]).unwrap();
    let output =
        transparent::Output::zcash_deserialize(&zakura_test::vectors::DUMMY_OUTPUT1[..]).unwrap();

    // Serialize the input so that we can determine its serialized size.
    let mut input_data = Vec::new();
    input
        .zcash_serialize(&mut input_data)
        .expect("input should serialize");

    // Calculate the number of inputs that fit into the transaction size limit.
    let tx_inputs_num = MAX_BLOCK_BYTES as usize / input_data.len();

    // Set the precalculated amount of inputs and a single output.
    let inputs = std::iter::repeat_n(input, tx_inputs_num).collect::<Vec<_>>();

    // Create an oversized transaction. Adding the output and lock time causes
    // the transaction to overflow the threshold.
    let oversized_tx = Transaction::V1 {
        inputs,
        outputs: vec![output],
        lock_time: LockTime::Time(DateTime::from_timestamp(61, 0).unwrap()),
    };

    // Serialize the transaction.
    let mut tx_data = Vec::new();
    oversized_tx
        .zcash_serialize(&mut tx_data)
        .expect("transaction should serialize");

    // Check that the transaction is oversized.
    assert!(tx_data.len() > MAX_BLOCK_BYTES as usize);

    // Untrusted decoding rejects it before parsing, because it is too big.
    let mut input = &tx_data[..];
    assert!(matches!(
        Transaction::zcash_deserialize_bounded(&mut input),
        Err(SerializationError::Parse(
            "transaction is larger than MAX_BLOCK_BYTES"
        ))
    ));
    assert_eq!(input.len(), tx_data.len(), "nothing should be parsed");

    // The parser itself does not enforce the size limit.
    Transaction::zcash_deserialize(&tx_data[..])
        .expect("the parser should not enforce the size limit");
}

// Transaction V5 test vectors

/// An empty transaction v5, with no Orchard, Sapling, or Transparent data
///
/// empty transaction are invalid, but Zebra only checks this rule in
/// zakura_consensus::transaction::Verifier
#[test]
fn empty_v5_round_trip() {
    let _init_guard = zakura_test::init();

    let tx: &Transaction = &EMPTY_V5_TX;

    let data = tx.zcash_serialize_to_vec().expect("tx should serialize");
    let tx2: &Transaction = &data
        .zcash_deserialize_into()
        .expect("tx should deserialize");

    assert_eq!(tx, tx2);

    let data2 = tx2
        .zcash_serialize_to_vec()
        .expect("vec serialization is infallible");

    assert_eq!(data, data2, "data must be equal if structs are equal");
}

/// An empty transaction v4, with no Sapling, Sprout, or Transparent data
///
/// empty transaction are invalid, but Zebra only checks this rule in
/// zakura_consensus::transaction::Verifier
#[test]
fn empty_v4_round_trip() {
    let _init_guard = zakura_test::init();

    let tx = Transaction::V4 {
        inputs: Vec::new(),
        outputs: Vec::new(),
        lock_time: LockTime::min_lock_time_timestamp(),
        expiry_height: block::Height(0),
        joinsplit_data: None,
        sapling_shielded_data: None,
    };

    let data = tx.zcash_serialize_to_vec().expect("tx should serialize");
    let tx2 = data
        .zcash_deserialize_into()
        .expect("tx should deserialize");

    assert_eq!(tx, tx2);

    let data2 = tx2
        .zcash_serialize_to_vec()
        .expect("vec serialization is infallible");

    assert_eq!(data, data2, "data must be equal if structs are equal");
}

/// Check if an empty V5 transaction can be deserialized by librustzcash too.
#[test]
fn empty_v5_librustzcash_round_trip() {
    let _init_guard = zakura_test::init();

    let tx: &Transaction = &EMPTY_V5_TX;
    let nu = tx.network_upgrade().expect("network upgrade");

    tx.to_librustzcash(nu).expect(
        "librustzcash deserialization might work for empty Zakura serialized transactions. \
        Hint: if empty transactions fail, but other transactions work, delete this test",
    );
}

#[test]
fn invalid_orchard_nullifier() {
    let _init_guard = zakura_test::init();

    use std::convert::TryFrom;

    // generated by proptest using something as:
    // ```rust
    // ...
    // array::uniform32(any::<u8>()).prop_map(|x| Self::try_from(x).unwrap()).boxed()
    // ...
    // ```
    let invalid_nullifier_bytes = [
        62, 157, 27, 63, 100, 228, 1, 82, 140, 16, 238, 78, 68, 19, 221, 184, 189, 207, 230, 95,
        194, 216, 165, 24, 110, 221, 139, 195, 106, 98, 192, 71,
    ];

    assert_eq!(
        orchard::Nullifier::try_from(invalid_nullifier_bytes)
            .err()
            .unwrap()
            .to_string(),
        SerializationError::Parse("Invalid pallas::Base value for orchard Nullifier").to_string()
    );
}

/// Do a round-trip test via librustzcash on fake v5 transactions created from v4 transactions
/// in the block test vectors.
/// Makes sure that zebra-serialized transactions can be deserialized by librustzcash.
#[test]
fn fake_v5_librustzcash_round_trip() {
    let _init_guard = zakura_test::init();
    for network in Network::iter() {
        fake_v5_librustzcash_round_trip_for_network(network);
    }
}

fn fake_v5_librustzcash_round_trip_for_network(network: Network) {
    let block_iter = network.block_iter();

    let overwinter_activation_height = NetworkUpgrade::Overwinter
        .activation_height(&network)
        .expect("a valid height")
        .0;

    let nu5_activation_height = NetworkUpgrade::Nu5
        .activation_height(&network)
        .unwrap_or(Height::MAX_EXPIRY_HEIGHT)
        .0;

    // skip blocks that are before overwinter as they will not have a valid consensus branch id
    // skip blocks equal or greater Nu5 activation as they are already v5 transactions
    let blocks_after_overwinter_and_before_nu5 = block_iter
        .skip_while(|(height, _)| **height < overwinter_activation_height)
        .take_while(|(height, _)| **height < nu5_activation_height);

    for (height, original_bytes) in blocks_after_overwinter_and_before_nu5 {
        let original_block = original_bytes
            .zcash_deserialize_into::<Block>()
            .expect("block is structurally valid");

        let mut fake_block = original_block.clone();
        fake_block.transactions = fake_block
            .transactions
            .iter()
            .map(AsRef::as_ref)
            .map(|t| arbitrary::transaction_to_fake_v5(t, &network, Height(*height)))
            .map(Into::into)
            .collect();

        // test each transaction
        for (original_tx, fake_tx) in original_block
            .transactions
            .iter()
            .zip(fake_block.transactions.iter())
        {
            assert_ne!(
                &original_tx, &fake_tx,
                "v1-v4 transactions must change when converted to fake v5"
            );

            let fake_bytes = fake_tx
                .zcash_serialize_to_vec()
                .expect("vec serialization is infallible");

            assert_ne!(
                &original_bytes[..],
                fake_bytes,
                "v1-v4 transaction data must change when converted to fake v5"
            );

            let nu = fake_tx.network_upgrade().expect("network upgrade");

            fake_tx.to_librustzcash(nu).expect(
                "librustzcash deserialization must work for Zakura serialized transactions",
            );
        }
    }
}

#[test]
fn zip244_round_trip() -> Result<()> {
    let _init_guard = zakura_test::init();

    for test in zip0244::TEST_VECTORS.iter() {
        let Some(tx) = deserialize_canonical_zip244_test_vector(&test.tx)? else {
            continue;
        };
        let reencoded = tx.zcash_serialize_to_vec()?;

        assert_eq!(test.tx, reencoded);

        let nu = tx.network_upgrade().expect("network upgrade");

        tx.to_librustzcash(nu)
            .expect("librustzcash deserialization must work for Zakura serialized transactions");
    }

    Ok(())
}

#[test]
fn zip244_txid() -> Result<()> {
    let _init_guard = zakura_test::init();

    for test in zip0244::TEST_VECTORS.iter() {
        let Some(tx) = deserialize_canonical_zip244_test_vector(&test.tx)? else {
            continue;
        };
        let txid = TxIdBuilder::new(&tx).txid().expect("txid");

        assert_eq!(txid.0, test.txid);
    }

    Ok(())
}

#[test]
fn zip244_auth_digest() -> Result<()> {
    let _init_guard = zakura_test::init();

    for test in zip0244::TEST_VECTORS.iter() {
        let Some(transaction) = deserialize_canonical_zip244_test_vector(&test.tx)? else {
            continue;
        };
        let auth_digest = transaction.auth_digest();
        assert_eq!(
            auth_digest
                .expect("must have auth_digest since it must be a V5 transaction")
                .0,
            test.auth_digest
        );
    }

    Ok(())
}

/// Known-answer sanity check for the native ZIP-244 digest path
/// (`transaction::zip244`): for V5, the digests it computes directly from
/// Zebra's parsed transaction must equal the txid and authorizing-data digest
/// published in the official ZIP-244 test vectors.
///
/// The `native_zip244_matches_librustzcash` property test proves the native
/// path agrees with the `librustzcash` conversion it replaces; this test pins
/// both implementations to the independently-published expected outputs, so a
/// shared bug in the two V5 computations could not pass silently.
#[test]
fn native_zip244_matches_test_vectors() -> Result<()> {
    let _init_guard = zakura_test::init();

    for test in zip0244::TEST_VECTORS.iter() {
        let Some(transaction) = deserialize_canonical_zip244_test_vector(&test.tx)? else {
            continue;
        };
        assert_native_zip244_matches_test_vector(
            &transaction,
            test.txid,
            test.auth_digest,
            "ZIP-244 V5",
        );
    }

    for test in ironwood_v6_tx_hash::TEST_VECTORS.iter() {
        let mut tx_bytes = test.tx.to_vec();
        // These vectors were generated before the V6 version group ID and
        // NU6.3 branch ID were finalized.
        tx_bytes[4..8].copy_from_slice(&crate::parameters::TX_V6_VERSION_GROUP_ID.to_le_bytes());
        tx_bytes[8..12].copy_from_slice(
            &u32::from(
                NetworkUpgrade::Nu6_3
                    .branch_id()
                    .expect("NU6.3 has a consensus branch ID"),
            )
            .to_le_bytes(),
        );

        assert_native_zip244_matches_librustzcash_for_test_vector(&tx_bytes, test.scenario)?;
    }

    Ok(())
}

/// V5 remains valid under the NU6.3 branch ID, even though NU6.3 also
/// introduces V6 and changes Orchard bundle semantics. Keep the native
/// ZIP-244 path pinned to the librustzcash oracle at that mixed boundary.
#[test]
fn native_zip244_matches_librustzcash_for_v5_nu6_3_orchard() {
    let _init_guard = zakura_test::init();

    let mut tx = Network::iter()
        .flat_map(|network| v5_transactions(network.block_iter()))
        .find(|transaction| transaction.orchard_shielded_data().is_some())
        .expect("test vectors include a V5 Orchard transaction");

    tx.update_network_upgrade(NetworkUpgrade::Nu6_3)
        .expect("V5 transactions can carry the NU6.3 branch ID");

    let (native_txid, native_auth_digest) = crate::transaction::zip244::txid_and_auth_digest(&tx)
        .expect("V5 transactions have native ZIP-244 digests");
    let (librustzcash_txid, librustzcash_auth_digest) =
        crate::primitives::zcash_primitives::txid_and_auth_digest_via_librustzcash(&tx);

    assert_eq!(
        native_txid, librustzcash_txid,
        "native V5 NU6.3 txid must match librustzcash"
    );
    assert_eq!(
        native_auth_digest, librustzcash_auth_digest,
        "native V5 NU6.3 auth digest must match librustzcash"
    );
}

fn assert_native_zip244_matches_test_vector(
    tx: &Transaction,
    expected_txid: [u8; 32],
    expected_auth_digest: [u8; 32],
    vector_name: &str,
) {
    let (txid, auth_digest) = crate::transaction::zip244::txid_and_auth_digest(tx)
        .expect("test vectors are v5/v6 transactions with native ZIP-244 digests");

    assert_eq!(
        txid.0, expected_txid,
        "native txid must match the {vector_name} test vector"
    );
    assert_eq!(
        auth_digest.0, expected_auth_digest,
        "native auth digest must match the {vector_name} test vector"
    );

    // The separate native entry points must agree with the combined one.
    assert_eq!(crate::transaction::zip244::txid(tx).expect("v5/v6"), txid);
    assert_eq!(
        crate::transaction::zip244::auth_digest(tx).expect("v5/v6"),
        auth_digest
    );
}

fn assert_native_zip244_matches_librustzcash_for_test_vector(
    tx_bytes: &[u8],
    vector_name: &str,
) -> Result<()> {
    let tx = tx_bytes
        .zcash_deserialize_into::<Transaction>()
        .wrap_err_with(|| format!("failed to deserialize {vector_name}"))?;

    let (native_txid, native_auth_digest) = crate::transaction::zip244::txid_and_auth_digest(&tx)
        .expect("test vectors are v6 transactions with native ZIP-244 digests");
    let (librustzcash_txid, librustzcash_auth_digest) =
        crate::primitives::zcash_primitives::txid_and_auth_digest_via_librustzcash(&tx);

    assert_eq!(
        native_txid, librustzcash_txid,
        "native txid must match librustzcash for the {vector_name} test vector"
    );
    assert_eq!(
        native_auth_digest, librustzcash_auth_digest,
        "native auth digest must match librustzcash for the {vector_name} test vector"
    );

    // The separate native entry points must agree with the combined one.
    assert_eq!(
        crate::transaction::zip244::txid(&tx).expect("v6"),
        native_txid
    );
    assert_eq!(
        crate::transaction::zip244::auth_digest(&tx).expect("v6"),
        native_auth_digest
    );

    Ok(())
}

#[test]
fn test_vec143_1() -> Result<()> {
    let _init_guard = zakura_test::init();

    let transaction = ZIP143_1.zcash_deserialize_into::<Transaction>()?;

    let hasher = SigHasher::new(
        &transaction,
        NetworkUpgrade::Overwinter,
        Arc::new(Vec::new()),
        &[],
    )
    .expect("network upgrade is valid for tx");

    let hash = hasher.sighash(HashType::ALL, None);
    let expected = "a1f1a4e5cd9bd522322d661edd2af1bf2a7019cfab94ece18f4ba935b0a19073";
    let result = hex::encode(hash);
    let span = tracing::span!(
        tracing::Level::ERROR,
        "compare_final",
        expected.len = expected.len(),
        buf.len = result.len()
    );
    let _guard = span.enter();
    assert_eq!(expected, result);

    Ok(())
}

#[test]
fn test_vec143_2() -> Result<()> {
    let _init_guard = zakura_test::init();

    let transaction = ZIP143_2.zcash_deserialize_into::<Transaction>()?;

    let value = hex::decode("2f6e04963b4c0100")?.zcash_deserialize_into::<Amount<_>>()?;
    let lock_script = Script::new(&hex::decode("53")?);
    let input_ind = 1;
    let output = transparent::Output {
        value,
        lock_script: lock_script.clone(),
    };
    let all_previous_outputs = mock_pre_v5_output_list(output, input_ind);

    let hasher = SigHasher::new(
        &transaction,
        NetworkUpgrade::Overwinter,
        Arc::new(all_previous_outputs),
        &[],
    )
    .expect("network upgrade is valid for tx");

    let hash = hasher.sighash(
        HashType::SINGLE,
        Some((input_ind, lock_script.as_raw_bytes().to_vec())),
    );
    let expected = "23652e76cb13b85a0e3363bb5fca061fa791c40c533eccee899364e6e60bb4f7";
    let result: &[u8] = hash.as_ref();
    let result = hex::encode(result);
    let span = tracing::span!(
        tracing::Level::ERROR,
        "compare_final",
        expected.len = expected.len(),
        buf.len = result.len()
    );
    let _guard = span.enter();
    assert_eq!(expected, result);

    Ok(())
}

#[test]
fn test_vec243_1() -> Result<()> {
    let _init_guard = zakura_test::init();

    let transaction = ZIP243_1.zcash_deserialize_into::<Transaction>()?;

    let hasher = SigHasher::new(
        &transaction,
        NetworkUpgrade::Sapling,
        Arc::new(Vec::new()),
        &[],
    )
    .expect("network upgrade is valid for tx");

    let hash = hasher.sighash(HashType::ALL, None);
    let expected = "63d18534de5f2d1c9e169b73f9c783718adbef5c8a7d55b5e7a37affa1dd3ff3";
    let result = hex::encode(hash);
    let span = tracing::span!(
        tracing::Level::ERROR,
        "compare_final",
        expected.len = expected.len(),
        buf.len = result.len()
    );
    let _guard = span.enter();
    assert_eq!(expected, result);

    let precomputed_tx_data =
        PrecomputedTxData::new(&transaction, NetworkUpgrade::Sapling, Arc::new(Vec::new()))
            .expect("network upgrade is valid for tx");
    let alt_sighash =
        crate::primitives::zcash_primitives::sighash(&precomputed_tx_data, HashType::ALL, None);
    let result = hex::encode(alt_sighash);
    assert_eq!(expected, result);

    Ok(())
}

#[test]
fn test_vec243_2() -> Result<()> {
    let _init_guard = zakura_test::init();

    let transaction = ZIP243_2.zcash_deserialize_into::<Transaction>()?;

    let value = hex::decode("adedf02996510200")?.zcash_deserialize_into::<Amount<_>>()?;
    let lock_script = Script::new(&[]);
    let input_ind = 1;
    let output = transparent::Output {
        value,
        lock_script: lock_script.clone(),
    };
    let all_previous_outputs = mock_pre_v5_output_list(output, input_ind);

    let hasher = SigHasher::new(
        &transaction,
        NetworkUpgrade::Sapling,
        Arc::new(all_previous_outputs),
        &[],
    )
    .expect("network upgrade is valid for tx");

    let hash = hasher.sighash(
        HashType::NONE,
        Some((input_ind, lock_script.as_raw_bytes().to_vec())),
    );
    let expected = "bbe6d84f57c56b29b914c694baaccb891297e961de3eb46c68e3c89c47b1a1db";
    let result = hex::encode(hash);
    let span = tracing::span!(
        tracing::Level::ERROR,
        "compare_final",
        expected.len = expected.len(),
        buf.len = result.len()
    );
    let _guard = span.enter();
    assert_eq!(expected, result);

    let lock_script = Script::new(&[]);
    let prevout = transparent::Output {
        value,
        lock_script: lock_script.clone(),
    };
    let index = input_ind;
    let all_previous_outputs = mock_pre_v5_output_list(prevout, input_ind);

    let precomputed_tx_data = PrecomputedTxData::new(
        &transaction,
        NetworkUpgrade::Sapling,
        Arc::new(all_previous_outputs),
    )
    .expect("network upgrade is valid for tx");
    let alt_sighash = crate::primitives::zcash_primitives::sighash(
        &precomputed_tx_data,
        HashType::NONE,
        Some((index, lock_script.as_raw_bytes().to_vec())),
    );
    let result = hex::encode(alt_sighash);
    assert_eq!(expected, result);

    Ok(())
}

#[test]
fn test_vec243_3() -> Result<()> {
    let _init_guard = zakura_test::init();

    let transaction = ZIP243_3.zcash_deserialize_into::<Transaction>()?;

    let value = hex::decode("80f0fa0200000000")?.zcash_deserialize_into::<Amount<_>>()?;
    let lock_script = Script::new(&hex::decode(
        "76a914507173527b4c3318a2aecd793bf1cfed705950cf88ac",
    )?);
    let input_ind = 0;
    let all_previous_outputs = vec![transparent::Output {
        value,
        lock_script: lock_script.clone(),
    }];

    let hasher = SigHasher::new(
        &transaction,
        NetworkUpgrade::Sapling,
        Arc::new(all_previous_outputs),
        &[],
    )
    .expect("network upgrade is valid for tx");

    let hash = hasher.sighash(
        HashType::ALL,
        Some((input_ind, lock_script.as_raw_bytes().to_vec())),
    );
    let expected = "f3148f80dfab5e573d5edfe7a850f5fd39234f80b5429d3a57edcc11e34c585b";
    let result = hex::encode(hash);
    let span = tracing::span!(
        tracing::Level::ERROR,
        "compare_final",
        expected.len = expected.len(),
        buf.len = result.len()
    );
    let _guard = span.enter();
    assert_eq!(expected, result);

    let lock_script = Script::new(&hex::decode(
        "76a914507173527b4c3318a2aecd793bf1cfed705950cf88ac",
    )?);
    let prevout = transparent::Output {
        value,
        lock_script: lock_script.clone(),
    };
    let index = input_ind;

    let all_previous_outputs = vec![prevout];
    let precomputed_tx_data = PrecomputedTxData::new(
        &transaction,
        NetworkUpgrade::Sapling,
        Arc::new(all_previous_outputs),
    )
    .expect("network upgrade is valid for tx");
    let alt_sighash = crate::primitives::zcash_primitives::sighash(
        &precomputed_tx_data,
        HashType::ALL,
        Some((index, lock_script.as_raw_bytes().to_vec())),
    );
    let result = hex::encode(alt_sighash);
    assert_eq!(expected, result);

    Ok(())
}

/// Pre-V5 hash types use masked bits for selection but commit to the complete
/// raw byte in the signature hash.
#[test]
fn v4_raw_sighashes_match_librustzcash() -> Result<()> {
    let _init_guard = zakura_test::init();
    let transaction = ZIP243_3.zcash_deserialize_into::<Transaction>()?;
    let value = hex::decode("80f0fa0200000000")?.zcash_deserialize_into::<Amount<_>>()?;
    let lock_script = Script::new(&hex::decode(
        "76a914507173527b4c3318a2aecd793bf1cfed705950cf88ac",
    )?);
    let previous_outputs = Arc::new(vec![transparent::Output {
        value,
        lock_script: lock_script.clone(),
    }]);

    let native = SigHasher::new(
        &transaction,
        NetworkUpgrade::Sapling,
        previous_outputs.clone(),
        &[],
    )?;
    let librustzcash =
        PrecomputedTxData::new(&transaction, NetworkUpgrade::Sapling, previous_outputs)?;
    let input = Some((0, lock_script.as_raw_bytes().to_vec()));

    for raw_hash_type in u8::MIN..=u8::MAX {
        assert_eq!(
            native.sighash_v4_raw(raw_hash_type, input.clone()),
            crate::primitives::zcash_primitives::sighash_v4_raw(
                &librustzcash,
                raw_hash_type,
                input.clone(),
            ),
            "raw hash type {raw_hash_type:#04x} must match librustzcash",
        );
    }

    Ok(())
}

#[test]
fn v4_raw_sighash_single_without_output_matches_zip243() -> Result<()> {
    let _init_guard = zakura_test::init();
    let test = zip0243::TEST_VECTORS
        .last()
        .expect("ZIP-243 vectors include SIGHASH_SINGLE without an output");
    let transaction = test.tx.zcash_deserialize_into::<Transaction>()?;
    let input_index = usize::try_from(
        test.transparent_input
            .expect("selected vector has a transparent input"),
    )
    .expect("u32 fits in usize");

    assert_eq!(test.hash_type, HashType::SINGLE.bits());
    assert!(transaction.outputs().get(input_index).is_none());

    let previous_output = transparent::Output {
        value: test.amount.try_into()?,
        lock_script: Script::new(&test.script_code),
    };
    let native = SigHasher::new(
        &transaction,
        NetworkUpgrade::try_from(test.consensus_branch_id).expect("network upgrade"),
        Arc::new(mock_pre_v5_output_list(previous_output, input_index)),
        &[],
    )?;
    let raw_hash_type = u8::try_from(test.hash_type).expect("ZIP-243 hash type fits in one byte");
    let input = Some((input_index, test.script_code.clone()));

    assert_eq!(
        native.sighash_v4_raw(raw_hash_type, input),
        SigHash(test.sighash),
    );

    Ok(())
}

#[test]
fn zip143_sighash() -> Result<()> {
    let _init_guard = zakura_test::init();

    for (i, test) in zip0143::TEST_VECTORS.iter().enumerate() {
        let transaction = test.tx.zcash_deserialize_into::<Transaction>()?;
        let (input_index, output) = match test.transparent_input {
            Some(transparent_input) => (
                Some(transparent_input as usize),
                Some(transparent::Output {
                    value: test.amount.try_into()?,
                    lock_script: transparent::Script::new(test.script_code.as_ref()),
                }),
            ),
            None => (None, None),
        };
        let all_previous_outputs: Vec<_> = match output.clone() {
            Some(output) => mock_pre_v5_output_list(output, input_index.unwrap()),
            None => vec![],
        };
        let result = hex::encode(
            transaction
                .sighash(
                    NetworkUpgrade::try_from(test.consensus_branch_id).expect("network upgrade"),
                    HashType::from_bits(test.hash_type).expect("must be a valid HashType"),
                    Arc::new(all_previous_outputs),
                    input_index.map(|input_index| {
                        (
                            input_index,
                            output.unwrap().lock_script.as_raw_bytes().to_vec(),
                        )
                    }),
                )
                .expect("network upgrade is valid for tx"),
        );
        let expected = hex::encode(test.sighash);
        assert_eq!(expected, result, "test #{i}: sighash does not match");
    }

    Ok(())
}

#[test]
fn zip243_sighash() -> Result<()> {
    let _init_guard = zakura_test::init();

    for (i, test) in zip0243::TEST_VECTORS.iter().enumerate() {
        let transaction = test.tx.zcash_deserialize_into::<Transaction>()?;
        let (input_index, output) = match test.transparent_input {
            Some(transparent_input) => (
                Some(transparent_input as usize),
                Some(transparent::Output {
                    value: test.amount.try_into()?,
                    lock_script: transparent::Script::new(test.script_code.as_ref()),
                }),
            ),
            None => (None, None),
        };
        let all_previous_outputs: Vec<_> = match output.clone() {
            Some(output) => mock_pre_v5_output_list(output, input_index.unwrap()),
            None => vec![],
        };
        let result = hex::encode(
            transaction
                .sighash(
                    NetworkUpgrade::try_from(test.consensus_branch_id).expect("network upgrade"),
                    HashType::from_bits(test.hash_type).expect("must be a valid HashType"),
                    Arc::new(all_previous_outputs),
                    input_index.map(|input_index| {
                        (
                            input_index,
                            output.unwrap().lock_script.as_raw_bytes().to_vec(),
                        )
                    }),
                )
                .expect("network upgrade is valid for tx"),
        );
        let expected = hex::encode(test.sighash);
        assert_eq!(expected, result, "test #{i}: sighash does not match");
    }

    Ok(())
}

#[test]
fn zip244_sighash() -> Result<()> {
    let _init_guard = zakura_test::init();

    for (i, test) in zip0244::TEST_VECTORS.iter().enumerate() {
        let Some(transaction) = deserialize_canonical_zip244_test_vector(&test.tx)? else {
            continue;
        };

        let all_previous_outputs: Arc<Vec<_>> = Arc::new(
            test.amounts
                .iter()
                .zip(test.script_pubkeys.iter())
                .map(|(amount, script_pubkey)| transparent::Output {
                    value: (*amount).try_into().unwrap(),
                    lock_script: transparent::Script::new(script_pubkey.as_ref()),
                })
                .collect(),
        );
        let sighasher = transaction
            .sighasher(NetworkUpgrade::Nu5, all_previous_outputs, &[])
            .expect("network upgrade is valid for tx");

        let result = hex::encode(sighasher.sighash(HashType::ALL, None));
        let expected = hex::encode(test.sighash_shielded);
        assert_eq!(expected, result, "test #{i}: sighash does not match");

        for (hash_type, expected) in [
            (HashType::ALL, test.sighash_all),
            (HashType::NONE, test.sighash_none),
            (HashType::SINGLE, test.sighash_single),
            (HashType::ALL_ANYONECANPAY, test.sighash_all_anyone),
            (HashType::NONE_ANYONECANPAY, test.sighash_none_anyone),
            (HashType::SINGLE_ANYONECANPAY, test.sighash_single_anyone),
        ] {
            let Some(input_index) = test.transparent_input else {
                assert!(
                    expected.is_none(),
                    "test #{i}: transparent sighash without input"
                );
                continue;
            };
            let input_index = usize::try_from(input_index).expect("u32 input index fits in usize");
            let input = Some((input_index, test.script_pubkeys[input_index].clone()));
            let Some(expected) = expected else {
                assert!(
                    hash_type == HashType::SINGLE || hash_type == HashType::SINGLE_ANYONECANPAY,
                    "test #{i}: only SIGHASH_SINGLE can require a corresponding output",
                );
                assert!(
                    input_index >= transaction.outputs().len(),
                    "test #{i}: missing SIGHASH_SINGLE digest requires a missing output",
                );
                assert!(
                    catch_unwind(AssertUnwindSafe(|| sighasher.sighash(hash_type, input))).is_err(),
                    "test #{i}: SIGHASH_SINGLE without a corresponding output must fail",
                );
                continue;
            };
            let result = hex::encode(sighasher.sighash(hash_type, input));
            assert_eq!(
                hex::encode(expected),
                result,
                "test #{i}: {hash_type:?} sighash does not match"
            );
        }
    }

    Ok(())
}

#[test]
#[should_panic(expected = "raw signature hash types are only supported for pre-V5 transactions")]
fn zip244_rejects_the_raw_pre_v5_sighash_path() {
    let sighasher = EMPTY_V5_TX
        .sighasher(NetworkUpgrade::Nu5, Arc::new(Vec::new()), &[])
        .expect("NU5 is valid for a V5 transaction");

    let _ = sighasher.sighash_v4_raw(0x41, None);
}

fn v6_transparent_sighash_test_data() -> Result<(Transaction, Arc<Vec<transparent::Output>>, usize)>
{
    let test = ironwood_v6_tx_hash::TEST_VECTORS
        .iter()
        .find(|test| test.scenario == "transparent_sighashes")
        .expect("V6 vectors include transparent sighashes");
    let mut tx_bytes = test.tx.to_vec();
    tx_bytes[4..8].copy_from_slice(&crate::parameters::TX_V6_VERSION_GROUP_ID.to_le_bytes());
    tx_bytes[8..12].copy_from_slice(
        &u32::from(
            NetworkUpgrade::Nu6_3
                .branch_id()
                .expect("NU6.3 has a consensus branch ID"),
        )
        .to_le_bytes(),
    );

    let transaction = tx_bytes.zcash_deserialize_into::<Transaction>()?;
    let previous_outputs: Arc<Vec<transparent::Output>> = Arc::new(
        test.amounts
            .iter()
            .zip(test.script_pubkeys.iter())
            .map(|(amount, script_pubkey)| transparent::Output {
                value: (*amount).try_into().expect("vector amount is valid"),
                lock_script: Script::new(script_pubkey),
            })
            .collect(),
    );
    let input_index = usize::try_from(
        test.transparent_input
            .expect("transparent vector has an input index"),
    )
    .expect("u32 fits in usize");

    Ok((transaction, previous_outputs, input_index))
}

#[test]
fn v6_zip244_sighash_matches_librustzcash() -> Result<()> {
    let _init_guard = zakura_test::init();

    let (transaction, previous_outputs, input_index) = v6_transparent_sighash_test_data()?;
    let native = SigHasher::new(
        &transaction,
        NetworkUpgrade::Nu6_3,
        previous_outputs.clone(),
        &[],
    )?;
    let librustzcash =
        PrecomputedTxData::new(&transaction, NetworkUpgrade::Nu6_3, previous_outputs)?;

    assert_eq!(
        native.sighash(HashType::ALL, None),
        crate::primitives::zcash_primitives::sighash(&librustzcash, HashType::ALL, None),
    );

    for hash_type in [
        HashType::ALL,
        HashType::NONE,
        HashType::SINGLE,
        HashType::ALL_ANYONECANPAY,
        HashType::NONE_ANYONECANPAY,
        HashType::SINGLE_ANYONECANPAY,
    ] {
        let input = Some((input_index, Vec::new()));
        assert_eq!(
            native.sighash(hash_type, input.clone()),
            crate::primitives::zcash_primitives::sighash(&librustzcash, hash_type, input),
            "V6 {hash_type:?} sighash must match librustzcash",
        );
    }

    Ok(())
}

#[test]
fn script_code_commitment_is_version_specific() -> Result<()> {
    let _init_guard = zakura_test::init();

    fn assert_script_code_behavior(
        transaction: &Transaction,
        network_upgrade: NetworkUpgrade,
        previous_outputs: Arc<Vec<transparent::Output>>,
        input_index: usize,
        script_code_is_committed: bool,
    ) -> Result<()> {
        let native = SigHasher::new(transaction, network_upgrade, previous_outputs.clone(), &[])?;
        let librustzcash = PrecomputedTxData::new(transaction, network_upgrade, previous_outputs)?;
        let [(native_a, librustzcash_a), (native_b, librustzcash_b)] = [vec![0x51], vec![0x52]]
            .map(|script_code| {
                let input = Some((input_index, script_code));
                (
                    native.sighash(HashType::ALL, input.clone()),
                    crate::primitives::zcash_primitives::sighash(
                        &librustzcash,
                        HashType::ALL,
                        input,
                    ),
                )
            });

        assert_eq!(native_a, librustzcash_a);
        assert_eq!(native_b, librustzcash_b);
        assert_eq!(
            native_a != native_b,
            script_code_is_committed,
            "{network_upgrade:?} script code commitment differs from expectation",
        );

        Ok(())
    }

    let v4_transaction = ZIP243_3.zcash_deserialize_into::<Transaction>()?;
    let v4_value = hex::decode("80f0fa0200000000")?.zcash_deserialize_into::<Amount<_>>()?;
    let v4_previous_outputs = Arc::new(vec![transparent::Output {
        value: v4_value,
        lock_script: Script::new(&hex::decode(
            "76a914507173527b4c3318a2aecd793bf1cfed705950cf88ac",
        )?),
    }]);
    assert_script_code_behavior(
        &v4_transaction,
        NetworkUpgrade::Sapling,
        v4_previous_outputs,
        0,
        true,
    )?;

    let mut canonical_v5_test = None;
    for test in zip0244::TEST_VECTORS
        .iter()
        .filter(|test| test.transparent_input.is_some())
    {
        let Some(transaction) = deserialize_canonical_zip244_test_vector(&test.tx)? else {
            continue;
        };
        canonical_v5_test = Some((test, transaction));
        break;
    }
    let (v5_test, v5_transaction) = canonical_v5_test
        .expect("ZIP-244 vectors include a canonical transaction with a transparent sighash");
    let v5_previous_outputs = Arc::new(
        v5_test
            .amounts
            .iter()
            .zip(v5_test.script_pubkeys.iter())
            .map(|(amount, script_pubkey)| transparent::Output {
                value: (*amount).try_into().expect("vector amount is valid"),
                lock_script: Script::new(script_pubkey),
            })
            .collect(),
    );
    let v5_input_index = usize::try_from(
        v5_test
            .transparent_input
            .expect("selected vector has a transparent input"),
    )
    .expect("u32 fits in usize");
    assert_script_code_behavior(
        &v5_transaction,
        NetworkUpgrade::Nu5,
        v5_previous_outputs,
        v5_input_index,
        false,
    )?;

    let (v6_transaction, v6_previous_outputs, v6_input_index) = v6_transparent_sighash_test_data()?;
    assert_script_code_behavior(
        &v6_transaction,
        NetworkUpgrade::Nu6_3,
        v6_previous_outputs,
        v6_input_index,
        false,
    )?;

    Ok(())
}

/// Real Orchard proofs from mined transactions must have the canonical size, and padding
/// a proof with trailing bytes must make it non-canonical (GHSA-jfw5-j458-pfv6). This
/// also cross-checks `expected_proof_size` against real proofs produced by the chain.
#[test]
fn orchard_proof_size_is_canonical() {
    let mut checked = 0;

    for net in Network::iter() {
        for tx in v5_transactions(net.block_iter()) {
            let Some(shielded_data) = tx.orchard_shielded_data() else {
                continue;
            };

            // A real, mined Orchard proof has the canonical length for its actions.
            assert!(
                shielded_data.proof_size_is_canonical(),
                "a real Orchard proof should be canonically sized"
            );

            // Padding the proof with trailing data must break canonicity.
            let mut padded = shielded_data.clone();
            padded.proof.0.push(0);
            assert!(
                !padded.proof_size_is_canonical(),
                "a padded Orchard proof must not be considered canonical"
            );

            checked += 1;
        }
    }

    assert!(
        checked > 0,
        "expected at least one Orchard transaction in the test vectors"
    );
}

#[test]
fn consensus_branch_id() {
    for net in Network::iter() {
        for tx in v5_transactions(net.block_iter()).filter(|tx| {
            !tx.has_transparent_inputs() && tx.has_shielded_data() && tx.network_upgrade().is_some()
        }) {
            let tx_nu = tx
                .network_upgrade()
                .expect("this test shouldn't use txs without a network upgrade");

            let any_other_nu = NetworkUpgrade::iter()
                .filter(|&nu| nu != tx_nu)
                .choose(&mut thread_rng())
                .expect("there must be a network upgrade other than the tx one");

            // All computations should succeed under the tx nu.

            tx.to_librustzcash(tx_nu)
                .expect("tx is convertible under tx nu");
            PrecomputedTxData::new(&tx, tx_nu, Arc::new(Vec::new()))
                .expect("network upgrade is valid for tx");
            sighash::SigHasher::new(&tx, tx_nu, Arc::new(Vec::new()), &[])
                .expect("network upgrade is valid for tx");
            tx.sighash(tx_nu, HashType::ALL, Arc::new(Vec::new()), None)
                .expect("network upgrade is valid for tx");

            // All computations should fail under an nu other than the tx one.

            tx.to_librustzcash(any_other_nu)
                .expect_err("tx is not convertible under nu other than the tx one");

            let err = PrecomputedTxData::new(&tx, any_other_nu, Arc::new(Vec::new())).unwrap_err();
            assert!(
                matches!(err, crate::Error::InvalidConsensusBranchId),
                "precomputing tx sighash data errors under nu other than the tx one"
            );

            let err =
                sighash::SigHasher::new(&tx, any_other_nu, Arc::new(Vec::new()), &[]).unwrap_err();
            assert!(
                matches!(err, crate::Error::InvalidConsensusBranchId),
                "creating the sighasher errors under nu other than the tx one"
            );

            let err = tx
                .sighash(any_other_nu, HashType::ALL, Arc::new(Vec::new()), None)
                .unwrap_err();
            assert!(
                matches!(err, crate::Error::InvalidConsensusBranchId),
                "the sighash computation errors under nu other than the tx one"
            );
        }
    }
}

#[test]
fn binding_signatures() {
    let _init_guard = zakura_test::init();

    for net in Network::iter() {
        let sapling_activation_height = NetworkUpgrade::Sapling
            .activation_height(&net)
            .expect("a valid height")
            .0;

        let mut at_least_one_v4_checked = false;
        let mut at_least_one_v5_checked = false;

        for (height, block) in net
            .block_iter()
            .skip_while(|(height, _)| **height < sapling_activation_height)
        {
            let nu = NetworkUpgrade::current(&net, Height(*height));

            for tx in block
                .zcash_deserialize_into::<Block>()
                .expect("a valid block")
                .transactions
            {
                match &*tx {
                    Transaction::V1 { .. } | Transaction::V2 { .. } | Transaction::V3 { .. } => (),
                    Transaction::V4 {
                        sapling_shielded_data,
                        ..
                    } => {
                        if let Some(sapling_shielded_data) = sapling_shielded_data {
                            let sighash = tx
                                .sighash(nu, HashType::ALL, Arc::new(Vec::new()), None)
                                .expect("network upgrade is valid for tx");

                            let bvk = redjubjub::VerificationKey::try_from(
                                sapling_shielded_data
                                    .binding_verification_key()
                                    .expect("test transaction has valid value commitments"),
                            )
                            .expect("a valid redjubjub::VerificationKey");

                            bvk.verify(sighash.as_ref(), &sapling_shielded_data.binding_sig)
                                .expect("must pass verification");

                            at_least_one_v4_checked = true;
                        }
                    }
                    Transaction::V5 {
                        sapling_shielded_data,
                        ..
                    } => {
                        if let Some(sapling_shielded_data) = sapling_shielded_data {
                            // V5 txs have the outputs spent by their transparent inputs hashed into
                            // their SIGHASH, so we need to exclude txs with transparent inputs.
                            //
                            // References:
                            //
                            // <https://zips.z.cash/zip-0244#s-2c-amounts-sig-digest>
                            // <https://zips.z.cash/zip-0244#s-2d-scriptpubkeys-sig-digest>
                            if tx.has_transparent_inputs() {
                                continue;
                            }

                            let sighash = tx
                                .sighash(nu, HashType::ALL, Arc::new(Vec::new()), None)
                                .expect("network upgrade is valid for tx");

                            let bvk = redjubjub::VerificationKey::try_from(
                                sapling_shielded_data
                                    .binding_verification_key()
                                    .expect("test transaction has valid value commitments"),
                            )
                            .expect("a valid redjubjub::VerificationKey");

                            bvk.verify(sighash.as_ref(), &sapling_shielded_data.binding_sig)
                                .expect("verification passes");

                            at_least_one_v5_checked = true;
                        }
                    }
                    Transaction::V6 {
                        sapling_shielded_data,
                        ..
                    } => {
                        if let Some(sapling_shielded_data) = sapling_shielded_data {
                            // V6 txs have the outputs spent by their transparent inputs hashed into
                            // their SIGHASH, so we need to exclude txs with transparent inputs.
                            //
                            // References:
                            //
                            // <https://zips.z.cash/zip-0244#s-2c-amounts-sig-digest>
                            // <https://zips.z.cash/zip-0244#s-2d-scriptpubkeys-sig-digest>
                            if tx.has_transparent_inputs() {
                                continue;
                            }

                            let sighash = tx
                                .sighash(nu, HashType::ALL, Arc::new(Vec::new()), None)
                                .expect("network upgrade is valid for tx");

                            let bvk = redjubjub::VerificationKey::try_from(
                                sapling_shielded_data
                                    .binding_verification_key()
                                    .expect("test transaction has valid value commitments"),
                            )
                            .expect("a valid redjubjub::VerificationKey");

                            bvk.verify(sighash.as_ref(), &sapling_shielded_data.binding_sig)
                                .expect("verification passes");
                        }
                    }
                    Transaction::V7 { .. } => unreachable!("the test vectors have no v7 blocks"),
                }
            }
        }

        assert!(at_least_one_v4_checked);
        assert!(at_least_one_v5_checked);
    }
}

#[test]
fn test_coinbase_script() -> Result<()> {
    let _init_guard = zakura_test::init();

    let tx = hex::decode("0400008085202f89010000000000000000000000000000000000000000000000000000000000000000ffffffff0503b0e72100ffffffff04e8bbe60e000000001976a914ba92ff06081d5ff6542af8d3b2d209d29ba6337c88ac40787d010000000017a914931fec54c1fea86e574462cc32013f5400b891298738c94d010000000017a914c7a4285ed7aed78d8c0e28d7f1839ccb4046ab0c87286bee000000000017a914d45cb1adffb5215a42720532a076f02c7c778c908700000000b0e721000000000000000000000000").unwrap();

    let transaction = tx.zcash_deserialize_into::<Transaction>()?;

    let recoded_tx = transaction.zcash_serialize_to_vec().unwrap();
    assert_eq!(tx, recoded_tx);

    let data = transaction.inputs()[0].coinbase_script().unwrap();
    let expected = hex::decode("03b0e72100").unwrap();
    assert_eq!(data, expected);

    Ok(())
}

/// The V6 version group ID must match librustzcash's finalized constant, both
/// as a constant and in the serialized header bytes (fOverwintered | version,
/// then the group ID, little-endian), and the former `0xffff_ffff`
/// placeholder value must no longer deserialize.
#[test]
fn v6_version_group_id_matches_librustzcash_and_wire_format() {
    use crate::parameters::TX_V6_VERSION_GROUP_ID;

    let _init_guard = zakura_test::init();

    assert_eq!(
        TX_V6_VERSION_GROUP_ID,
        zcash_protocol::constants::V6_VERSION_GROUP_ID,
    );
    assert_eq!(
        TX_V6_VERSION_GROUP_ID,
        zcash_primitives::transaction::TxVersion::V6.version_group_id(),
    );

    let tx = Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
    };
    let tx_bytes = tx
        .zcash_serialize_to_vec()
        .expect("an empty NU6.3 V6 transaction has a valid wire encoding");

    assert_eq!(&tx_bytes[0..4], &[0x06, 0x00, 0x00, 0x80]);
    assert_eq!(&tx_bytes[4..8], &[0x98, 0xb6, 0x84, 0xd8]);
    assert_eq!(tx.version_group_id(), Some(TX_V6_VERSION_GROUP_ID));
    tx.to_librustzcash(NetworkUpgrade::Nu6_3)
        .expect("librustzcash must accept Zakura's finalized V6 header");

    let mut placeholder_bytes = tx_bytes;
    placeholder_bytes[4..8].copy_from_slice(&0xffff_ffffu32.to_le_bytes());
    let error = Transaction::zcash_deserialize(&placeholder_bytes[..])
        .expect_err("the former placeholder V6 version group ID must be rejected");
    assert!(matches!(
        error,
        SerializationError::Parse("expected TX_V6_VERSION_GROUP_ID")
    ));
}

#[test]
fn v6_transactions_accept_nu6_3_and_later_branch_ids() {
    use crate::parameters::TX_V6_VERSION_GROUP_ID;

    let _init_guard = zakura_test::init();

    let empty_v6_transaction_bytes = |branch_id| {
        let mut tx_bytes = Vec::new();
        tx_bytes.extend_from_slice(&((1u32 << 31) | 6).to_le_bytes());
        tx_bytes.extend_from_slice(&TX_V6_VERSION_GROUP_ID.to_le_bytes());
        tx_bytes.extend_from_slice(&u32::from(branch_id).to_le_bytes());
        tx_bytes.extend_from_slice(&0u32.to_le_bytes());
        tx_bytes.extend_from_slice(&0u32.to_le_bytes());
        tx_bytes.extend_from_slice(&[0, 0, 0, 0, 0, 0]);
        tx_bytes
    };

    let empty_v6_transaction = |network_upgrade| Transaction::V6 {
        network_upgrade,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
    };

    for network_upgrade in NetworkUpgrade::iter() {
        let Some(branch_id) = network_upgrade.branch_id() else {
            continue;
        };

        let tx_bytes = empty_v6_transaction_bytes(branch_id);

        if network_upgrade < NetworkUpgrade::Nu6_3 {
            let error = Transaction::zcash_deserialize(&tx_bytes[..])
                .expect_err("V6 transactions must use a NU6.3 or later branch ID");

            assert!(
                matches!(error, SerializationError::Parse(message) if message.contains("NU6.3")),
                "unexpected V6 branch ID parse error for {network_upgrade:?}: {error:?}"
            );

            let error = empty_v6_transaction(network_upgrade)
                .zcash_serialize_to_vec()
                .expect_err("unsupported V6 transaction branch IDs must not serialize");
            assert_eq!(error.kind(), ErrorKind::InvalidData);
            assert!(
                error.to_string().contains("NU6.3"),
                "unexpected V6 branch ID serialization error for {network_upgrade:?}: {error:?}"
            );
        } else {
            let tx = Transaction::zcash_deserialize(&tx_bytes[..])
                .expect("V6 transaction with a NU6.3 or later branch ID must deserialize");

            assert_eq!(tx.version(), 6);
            assert_eq!(tx.network_upgrade(), Some(network_upgrade));
            assert_eq!(tx.zcash_serialize_to_vec().unwrap(), tx_bytes);
        }
    }
}

/// The V6 sighash precomputation path must preserve the separate Orchard and
/// Ironwood bundle slots after the librustzcash round-trip.
///
/// Both fields use the same upstream `orchard::Bundle` concrete type and the
/// same authorization mapper, so a swapped getter or accidental alias would
/// otherwise send one pool's proof to the other pool's verifier.
#[test]
fn v6_sighasher_preserves_distinct_orchard_and_ironwood_bundle_slots() {
    use crate::{ironwood, orchard};

    let _init_guard = zakura_test::init();

    let mut orchard_data = Network::iter()
        .flat_map(|network| v5_transactions(network.block_iter()))
        .find_map(|transaction| transaction.orchard_shielded_data().cloned())
        .expect("test vectors include an Orchard transaction");
    let mut ironwood_data = orchard_data.clone();

    let orchard_nullifier = [0u8; 32];
    let mut ironwood_nullifier = [0u8; 32];
    ironwood_nullifier[0] = 1;

    let mut orchard_actions = orchard_data.actions.as_slice().to_vec();
    orchard_actions[0].action.nullifier =
        orchard::Nullifier::try_from(orchard_nullifier).expect("zero is a valid nullifier");
    orchard_data.actions = orchard_actions
        .try_into()
        .expect("the test bundle has at least one action");

    let mut ironwood_actions = ironwood_data.actions.as_slice().to_vec();
    ironwood_actions[0].action.nullifier =
        ironwood::Nullifier::try_from(ironwood_nullifier).expect("one is a valid nullifier");
    ironwood_data.actions = ironwood_actions
        .try_into()
        .expect("the test bundle has at least one action");

    let tx = Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: Some(Box::new(orchard_data)),
        ironwood_shielded_data: Some(ironwood_data),
    };

    let sighasher = tx
        .sighasher(NetworkUpgrade::Nu6_3, Arc::new(Vec::new()), &[])
        .expect("the mixed-pool V6 transaction converts to librustzcash");
    let orchard_bundle = sighasher
        .orchard_bundle()
        .expect("the V6 transaction keeps its Orchard bundle");
    let ironwood_bundle = sighasher
        .ironwood_bundle()
        .expect("the V6 transaction keeps its Ironwood bundle");

    let parsed_orchard_nullifier = (*orchard_bundle
        .actions()
        .iter()
        .next()
        .expect("the Orchard bundle has at least one action")
        .nullifier())
    .to_bytes();
    let parsed_ironwood_nullifier = (*ironwood_bundle
        .actions()
        .iter()
        .next()
        .expect("the Ironwood bundle has at least one action")
        .nullifier())
    .to_bytes();

    assert_eq!(parsed_orchard_nullifier, orchard_nullifier);
    assert_eq!(parsed_ironwood_nullifier, ironwood_nullifier);
    assert_ne!(parsed_orchard_nullifier, parsed_ironwood_nullifier);
}

#[test]
fn v6_txid_commits_to_ironwood_digest() {
    use proptest::{
        prelude::any,
        strategy::{Strategy, ValueTree},
        test_runner::TestRunner,
    };

    use crate::{
        at_least_one,
        ironwood::{self, tree},
        orchard::Flags,
        primitives::Halo2Proof,
    };

    let _init_guard = zakura_test::init();

    let tx_without_ironwood = Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
    };

    let mut runner = TestRunner::default();
    let action = any::<ironwood::Action>()
        .new_tree(&mut runner)
        .expect("test action strategy creates a value")
        .current();

    let ironwood_shielded_data = ironwood::ShieldedData {
        flags: Flags::ENABLE_SPENDS | Flags::ENABLE_OUTPUTS,
        value_balance: crate::amount::Amount::try_from(0).expect("zero is a valid amount"),
        shared_anchor: tree::Root::default(),
        proof: Halo2Proof(vec![0; ::orchard::Proof::expected_proof_size(1)]),
        actions: at_least_one![ironwood::AuthorizedAction {
            action,
            spend_auth_sig: [0u8; 64].into(),
        }],
        binding_sig: [0u8; 64].into(),
    };

    let mut tx_with_ironwood = tx_without_ironwood.clone();
    let Transaction::V6 {
        ironwood_shielded_data: tx_ironwood_shielded_data,
        ..
    } = &mut tx_with_ironwood
    else {
        unreachable!("test transaction is V6");
    };
    *tx_ironwood_shielded_data = Some(ironwood_shielded_data);

    assert_ne!(
        tx_with_ironwood.hash(),
        tx_without_ironwood.hash(),
        "V6 txid must commit to Ironwood shielded data"
    );
}

#[test]
fn v6_ironwood_anchor_changes_auth_digest_not_txid() {
    use proptest::{
        prelude::any,
        strategy::{Strategy, ValueTree},
        test_runner::TestRunner,
    };

    use crate::{
        at_least_one,
        ironwood::{self, tree},
        orchard::Flags,
        primitives::Halo2Proof,
    };

    fn test_anchor(byte: u8) -> tree::Root {
        let mut bytes = [0u8; 32];
        bytes[0] = byte;
        tree::Root::try_from(bytes).expect("test anchor must be canonical")
    }

    let _init_guard = zakura_test::init();

    let mut runner = TestRunner::default();
    let action = any::<ironwood::Action>()
        .new_tree(&mut runner)
        .expect("test action strategy creates a value")
        .current();

    let ironwood_shielded_data = ironwood::ShieldedData {
        flags: Flags::ENABLE_SPENDS | Flags::ENABLE_OUTPUTS,
        value_balance: crate::amount::Amount::try_from(0).expect("zero is a valid amount"),
        shared_anchor: test_anchor(1),
        proof: Halo2Proof(vec![0; ::orchard::Proof::expected_proof_size(1)]),
        actions: at_least_one![ironwood::AuthorizedAction {
            action,
            spend_auth_sig: [0u8; 64].into(),
        }],
        binding_sig: [0u8; 64].into(),
    };

    let tx_a = Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: Some(ironwood_shielded_data.clone()),
    };

    let mut tx_b = tx_a.clone();
    let Transaction::V6 {
        ironwood_shielded_data: Some(ironwood_shielded_data),
        ..
    } = &mut tx_b
    else {
        unreachable!("test transaction is V6 with Ironwood shielded data");
    };
    ironwood_shielded_data.shared_anchor = test_anchor(2);

    assert_eq!(
        tx_a.hash(),
        tx_b.hash(),
        "V6 txid must not commit to the Ironwood anchor"
    );
    assert_ne!(
        tx_a.auth_digest(),
        tx_b.auth_digest(),
        "V6 auth digest must commit to the Ironwood anchor"
    );
}

#[test]
fn standalone_orchard_proof_size_is_enforced_during_deserialization() {
    let _init_guard = zakura_test::init();

    let orchard_shielded_data = Network::iter()
        .flat_map(|network| v5_transactions(network.block_iter()))
        .find_map(|transaction| transaction.orchard_shielded_data().cloned())
        .expect("test vectors include an Orchard transaction");

    let canonical_bytes = Some(orchard_shielded_data.clone())
        .zcash_serialize_to_vec()
        .expect("serialize");
    Option::<orchard::ShieldedData>::zcash_deserialize(&canonical_bytes[..])
        .expect("standalone Orchard data with a canonical proof round-trips");

    let mut short = orchard_shielded_data.clone();
    short
        .proof
        .0
        .pop()
        .expect("real Orchard proof is not empty");
    let mut padded = orchard_shielded_data;
    padded.proof.0.push(0);

    for noncanonical in [short, padded] {
        let bytes = Some(noncanonical)
            .zcash_serialize_to_vec()
            .expect("serialize");
        let error = Option::<orchard::ShieldedData>::zcash_deserialize(&bytes[..])
            .expect_err("standalone Orchard proof size must be canonical");
        assert_noncanonical_shielded_protocol_proof_size(error);
    }
}

#[test]
fn v5_orchard_proof_size_is_always_enforced_during_deserialization() {
    let _init_guard = zakura_test::init();

    let orchard_shielded_data = Network::iter()
        .flat_map(|network| v5_transactions(network.block_iter()))
        .find_map(|transaction| transaction.orchard_shielded_data().cloned())
        .expect("test vectors include an Orchard transaction");

    let make_tx = |network_upgrade, orchard_shielded_data| Transaction::V5 {
        network_upgrade,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: Some(Box::new(orchard_shielded_data)),
    };

    let network_upgrades = [
        NetworkUpgrade::Nu5,
        NetworkUpgrade::Nu6,
        NetworkUpgrade::Nu6_1,
        NetworkUpgrade::Nu6_2,
        NetworkUpgrade::Nu6_3,
    ];
    for network_upgrade in network_upgrades {
        let canonical_tx = make_tx(network_upgrade, orchard_shielded_data.clone());
        canonical_tx
            .to_librustzcash(network_upgrade)
            .expect("librustzcash accepts a canonical V5 Orchard proof");
        let canonical_bytes = canonical_tx.zcash_serialize_to_vec().expect("serialize");
        Transaction::zcash_deserialize(&canonical_bytes[..])
            .expect("V5 transaction with a canonical Orchard proof round-trips");
    }

    let mut short = orchard_shielded_data.clone();
    short
        .proof
        .0
        .pop()
        .expect("real Orchard proof is not empty");
    let mut padded = orchard_shielded_data.clone();
    padded.proof.0.push(0);

    for noncanonical in [short, padded] {
        for network_upgrade in network_upgrades {
            let tx = make_tx(network_upgrade, noncanonical.clone());
            let librustzcash_result = tx.to_librustzcash(network_upgrade);
            if network_upgrade < NetworkUpgrade::Nu6_2 {
                librustzcash_result
                    .expect("librustzcash keeps pre-NU6.2 V5 proof sizes unenforced");
            } else {
                librustzcash_result.expect_err("librustzcash enforces V5 proof sizes from NU6.2");
            }

            let bytes = tx.zcash_serialize_to_vec().expect("serialize");
            let error = Transaction::zcash_deserialize(&bytes[..])
                .expect_err("V5 Orchard proof size is always enforced during parsing");
            assert_noncanonical_shielded_protocol_proof_size(error);
        }
    }
}

#[test]
fn v6_noncanonical_orchard_proof_is_rejected_during_deserialization() {
    let _init_guard = zakura_test::init();

    let orchard_shielded_data = Network::iter()
        .flat_map(|network| v5_transactions(network.block_iter()))
        .find_map(|transaction| transaction.orchard_shielded_data().cloned())
        .expect("test vectors include an Orchard transaction");

    let make_tx = |orchard_shielded_data| Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: Some(Box::new(orchard_shielded_data)),
        ironwood_shielded_data: None,
    };

    let canonical_bytes = make_tx(orchard_shielded_data.clone())
        .zcash_serialize_to_vec()
        .expect("serialize");
    let canonical_tx = Transaction::zcash_deserialize(&canonical_bytes[..])
        .expect("V6 transaction with a canonical Orchard proof round-trips");
    canonical_tx
        .to_librustzcash(NetworkUpgrade::Nu6_3)
        .expect("librustzcash accepts a canonical V6 Orchard proof");

    let mut short = orchard_shielded_data.clone();
    short
        .proof
        .0
        .pop()
        .expect("real Orchard proof is not empty");
    let mut padded = orchard_shielded_data;
    padded.proof.0.push(0);

    for noncanonical in [short, padded] {
        let tx = make_tx(noncanonical);
        tx.to_librustzcash(NetworkUpgrade::Nu6_3)
            .expect_err("librustzcash enforces V6 Orchard proof sizes");
        let bytes = tx.zcash_serialize_to_vec().expect("serialize");
        let error = Transaction::zcash_deserialize(&bytes[..])
            .expect_err("V6 Orchard proof size must be canonical");
        assert_noncanonical_shielded_protocol_proof_size(error);
    }
}

#[test]
fn v6_noncanonical_ironwood_proof_is_rejected_during_deserialization() {
    let _init_guard = zakura_test::init();

    // Ironwood shielded data has the same shape as Orchard, so a real Orchard
    // bundle is a valid Ironwood bundle for encoding purposes.
    let ironwood_shielded_data = Network::iter()
        .flat_map(|network| v5_transactions(network.block_iter()))
        .find_map(|transaction| transaction.orchard_shielded_data().cloned())
        .expect("test vectors include an Orchard-shaped bundle");

    let make_tx = |ironwood_shielded_data| Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: Some(ironwood_shielded_data),
    };

    let canonical_bytes = make_tx(ironwood_shielded_data.clone())
        .zcash_serialize_to_vec()
        .expect("serialize");
    let canonical_tx = Transaction::zcash_deserialize(&canonical_bytes[..])
        .expect("V6 transaction with a canonical Ironwood proof round-trips");
    canonical_tx
        .to_librustzcash(NetworkUpgrade::Nu6_3)
        .expect("librustzcash accepts a canonical V6 Ironwood proof");

    let mut short = ironwood_shielded_data.clone();
    short
        .proof
        .0
        .pop()
        .expect("real Ironwood-shaped proof is not empty");
    let mut padded = ironwood_shielded_data;
    padded.proof.0.push(0);

    for noncanonical in [short, padded] {
        let tx = make_tx(noncanonical);
        tx.to_librustzcash(NetworkUpgrade::Nu6_3)
            .expect_err("librustzcash enforces V6 Ironwood proof sizes");
        let bytes = tx.zcash_serialize_to_vec().expect("serialize");
        let error = Transaction::zcash_deserialize(&bytes[..])
            .expect_err("V6 Ironwood proof size must be canonical");
        assert_noncanonical_shielded_protocol_proof_size(error);
    }
}

fn assert_noncanonical_shielded_protocol_proof_size(error: SerializationError) {
    assert!(matches!(
        error,
        SerializationError::NonCanonicalShieldedProofSize
    ));
}

/// Regression test for the Orchard `rk` identity-point DoS vulnerability.
///
/// A transaction whose Orchard action has `rk = [0u8; 32]` (the Pallas
/// identity point) **deserializes successfully** unless Zebra validates it
/// using the corresponding librustzcash transaction parser before returning.
///
/// When the same transaction is subsequently fed to the Orchard Halo2 batch
/// verifier via [`orchard::bundle::BatchValidator::add_bundle`], the call
/// chain reaches `orchard::circuit::to_halo2_instance()`, which calls
/// `.coordinates().unwrap()` on the identity point.  `coordinates()` returns
/// `None` for the identity, so the `unwrap` **panics**, crashing the node.
///
/// ## Root cause
///
/// `zakura-chain/src/orchard/action.rs:83` reads `rk` as raw bytes with no
/// identity-point check: `reader.read_32_bytes()?.into()`.  The upstream
/// `orchard` crate defers validation to signature verification, but
/// `to_halo2_instance()` unwraps the coordinate extraction unconditionally.
///
/// An analogous identity check already exists for `ephemeral_key`
/// (`zakura-chain/src/orchard/keys.rs:225-238`), demonstrating the correct
/// pattern.
#[test]
fn orchard_rk_identity_point_rejected_during_deserialization() {
    use group::CurveAffine;
    use reddsa::Signature;

    use crate::{
        at_least_one,
        block::Height,
        orchard::{
            keys::EphemeralPublicKey, tree, Action, AuthorizedAction, EncryptedNote, Flags,
            Nullifier, ShieldedData, ValueCommitment, WrappedNoteKey,
        },
        primitives::Halo2Proof,
        serialization::ZcashSerialize,
    };
    use halo2::pasta::pallas;

    let _init_guard = zakura_test::init();

    // Construct an Orchard action with rk = [0u8; 32] (identity point).
    // Other fields use the Pallas generator or the identity as appropriate.
    let action = Action {
        // cv can be any valid Pallas point; identity is accepted here.
        cv: ValueCommitment(pallas::Affine::identity()),
        nullifier: Nullifier(pallas::Base::zero()),
        // rk = identity point — this is the vulnerability trigger.
        rk: [0u8; 32].into(),
        // cm_x is the x-coordinate of the note commitment.
        cm_x: pallas::Base::zero(),
        // ephemeral_key must be non-identity; use the generator.
        ephemeral_key: EphemeralPublicKey(pallas::Affine::generator()),
        enc_ciphertext: EncryptedNote([0u8; 580]),
        out_ciphertext: WrappedNoteKey([0u8; 80]),
    };

    let shielded_data = ShieldedData {
        flags: Flags::ENABLE_SPENDS | Flags::ENABLE_OUTPUTS,
        value_balance: crate::amount::Amount::try_from(0).expect("zero is a valid amount"),
        shared_anchor: tree::Root::default(),
        // Keep the proof canonical so only the identity `rk` causes rejection.
        proof: Halo2Proof(vec![
            0;
            crate::orchard::shielded_data::expected_proof_size(1)
        ]),
        actions: at_least_one![AuthorizedAction {
            action,
            spend_auth_sig: Signature::from([0u8; 64]),
        }],
        binding_sig: Signature::from([0u8; 64]),
    };

    let v5_tx = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs: vec![],
        outputs: vec![],
        sapling_shielded_data: None,
        orchard_shielded_data: Some(Box::new(shielded_data)),
    };

    let v5_tx_bytes = v5_tx
        .zcash_serialize_to_vec()
        .expect("crafted V5 transaction must serialize without error");

    Transaction::zcash_deserialize(&v5_tx_bytes[..]).expect_err("V5 rk = identity should fail");

    {
        let Transaction::V5 {
            orchard_shielded_data,
            ..
        } = v5_tx
        else {
            unreachable!("test transaction is V5");
        };

        let v6_tx = Transaction::V6 {
            network_upgrade: NetworkUpgrade::Nu6_3,
            lock_time: LockTime::unlocked(),
            expiry_height: Height(0),
            inputs: vec![],
            outputs: vec![],
            sapling_shielded_data: None,
            orchard_shielded_data,
            ironwood_shielded_data: None,
        };

        let v6_tx_bytes = v6_tx
            .zcash_serialize_to_vec()
            .expect("crafted V6 transaction must serialize without error");

        Transaction::zcash_deserialize(&v6_tx_bytes[..]).expect_err("V6 rk = identity should fail");
    }
}

/// Lazy Sapling `cv` / `ephemeral_key` deserialization stays consensus-safe:
/// the not-small-order check is deferred to semantic verification, and neither
/// Zakura's parser nor librustzcash's rejects a small-order point at read.
///
/// - Zakura's semantic verifier and mempool reject both in
///   `Transaction::sapling_point_encodings_are_valid`, before any proof work.
/// - librustzcash keeps `cv` as bytes when it parses, so `to_librustzcash`
///   accepts a small-order `cv`. Its Sapling verifier rejects it when it
///   recovers the point with `ValueCommitment::try_point`.
/// - librustzcash rejects a small-order `epk` at verify: `check_output` checks
///   `epk.is_small_order()`.
///
/// The library verifier's rejection of a converted bundle with an invalid `cv`
/// is pinned end to end by zakura-consensus's
/// `library_verifier_rejects_invalid_value_commitments_that_now_convert`.
#[test]
fn sapling_small_order_cv_epk_deferred_to_semantic_checks() {
    use group::Group;

    use crate::{
        amount::Amount,
        at_least_one,
        block::Height,
        parameters::NetworkUpgrade,
        primitives::{
            redjubjub::{Binding, Signature},
            Groth16Proof,
        },
        sapling::{
            self,
            keys::EphemeralPublicKey,
            shielded_data::{ShieldedData, TransferData},
            EncryptedNote, Output, ValueCommitment, WrappedNoteKey,
        },
        serialization::{ZcashDeserializeInto, ZcashSerialize},
        transaction::{LockTime, Transaction},
    };

    let _init_guard = zakura_test::init();

    // The Jubjub identity point is a valid encoding but small order, so the
    // not-small-order check must reject it.
    let small_order_bytes = jubjub::AffinePoint::from(jubjub::ExtendedPoint::identity()).to_bytes();

    // The exact library functions the verifiers use must detect it.
    assert!(
        bool::from(
            sapling_crypto::value::ValueCommitment::from_bytes_unvalidated(small_order_bytes)
                .try_point()
                .is_none()
        ),
        "try_point (used by the librustzcash Sapling verifier) must reject the small-order cv",
    );
    assert!(
        bool::from(
            jubjub::AffinePoint::from_bytes(small_order_bytes)
                .unwrap()
                .is_small_order()
        ),
        "is_small_order (used by the Sapling verifier check_output) must flag the small-order epk",
    );

    // A valid, non-small-order point (the Jubjub generator), used to isolate the
    // `epk` case from the `cv` case below.
    let valid_cv_bytes = jubjub::AffinePoint::from(jubjub::ExtendedPoint::generator()).to_bytes();
    assert!(
        bool::from(
            sapling_crypto::value::ValueCommitment::from_bytes_not_small_order(&valid_cv_bytes)
                .is_some()
        ),
        "the Jubjub generator is a valid non-small-order cv",
    );

    // Build a minimal V5 transaction with one Sapling output using the given cv
    // and ephemeral_key bytes, round-trip it through the lazy deserializer, and
    // return it with the result of `to_librustzcash`.
    let build_and_convert = |cv_bytes: [u8; 32], epk_bytes: [u8; 32]| {
        let output = Output {
            cv: ValueCommitment(cv_bytes),
            cm_u: sapling_crypto::note::ExtractedNoteCommitment::from_bytes(&[0u8; 32]).unwrap(),
            ephemeral_key: EphemeralPublicKey(epk_bytes),
            enc_ciphertext: EncryptedNote([0u8; 580]),
            out_ciphertext: WrappedNoteKey([0u8; 80]),
            zkproof: Groth16Proof([0u8; 192]),
        };

        let shielded_data: ShieldedData<sapling::SharedAnchor> = ShieldedData {
            value_balance: Amount::try_from(0).expect("zero is a valid amount"),
            transfers: TransferData::JustOutputs {
                outputs: at_least_one![output],
            },
            binding_sig: Signature::<Binding>::from([0u8; 64]),
        };

        let tx = Transaction::V5 {
            network_upgrade: NetworkUpgrade::Nu5,
            lock_time: LockTime::unlocked(),
            expiry_height: Height(0),
            inputs: vec![],
            outputs: vec![],
            sapling_shielded_data: Some(Box::new(shielded_data)),
            orchard_shielded_data: None,
        };

        let bytes = tx
            .zcash_serialize_to_vec()
            .expect("crafted transaction must serialize");

        // Deferral: deserialization now accepts a small-order cv/epk.
        let tx: Transaction = bytes
            .zcash_deserialize_into()
            .expect("lazy deserialization accepts a small-order cv/epk; validation is deferred");

        let converted = tx.to_librustzcash(NetworkUpgrade::Nu5);
        (tx, converted)
    };

    // cv is enforced at *verify*, not read: Zakura's semantic check rejects it,
    // `to_librustzcash` keeps the bytes, and the library verifier's `try_point`
    // rejects the converted commitment.
    let (tx, converted) = build_and_convert(small_order_bytes, valid_cv_bytes);
    assert!(
        !tx.sapling_point_encodings_are_valid(),
        "the semantic point check must reject a small-order Sapling cv",
    );
    let converted = converted
        .expect("to_librustzcash keeps a small-order cv as bytes; it is checked at verify");
    let output = &converted
        .sapling_bundle()
        .expect("the converted transaction keeps its Sapling bundle")
        .shielded_outputs()[0];
    assert_eq!(output.cv().to_bytes(), small_order_bytes);
    assert!(
        bool::from(output.cv().try_point().is_none()),
        "the library verifier must reject the converted small-order cv",
    );

    // epk is enforced at *verify*, not read: a small-order epk (with a valid cv)
    // passes `to_librustzcash`, then the verifier's `check_output` rejects it via
    // `epk.is_small_order()` (asserted above).
    //
    // A full end-to-end verifier test is omitted because mutating epk also breaks
    // the SigHash and binding signature, and the output proof can't be forged, so
    // the rejection would be confounded. The `is_small_order` assertion above
    // covers the exact librustzcash code path that rejects it.
    let (tx, converted) = build_and_convert(valid_cv_bytes, small_order_bytes);
    assert!(
        !tx.sapling_point_encodings_are_valid(),
        "the semantic point check must reject a small-order epk",
    );
    assert!(
        converted.is_ok(),
        "to_librustzcash must accept a small-order epk (it is enforced at verify, not read)",
    );
}

/// Edge cases for lazy Sapling `cv` / `ephemeral_key` deserialization. Beyond the
/// small-order case, this checks that:
/// - an off-curve `cv` also fails the semantic point check and, after
///   `to_librustzcash` keeps its bytes, the library verifier's `try_point`, so
///   both layers cover every invalid encoding, not just small-order points;
/// - the lazy types round-trip byte-for-byte through serialize/deserialize — the
///   txid and merkle root hash these bytes, so any change would break consensus;
/// - `cv.commitment()` decompresses a valid encoding back to the same point;
/// - Sapling `rk` was not made lazy, so a small-order `rk` is still rejected at
///   deserialization.
#[test]
fn sapling_lazy_cv_epk_edge_cases() {
    use group::Group;

    use crate::{
        amount::Amount,
        at_least_one,
        block::Height,
        parameters::NetworkUpgrade,
        primitives::{
            redjubjub::{Binding, Signature},
            Groth16Proof,
        },
        sapling::{
            self,
            keys::{EphemeralPublicKey, ValidatingKey},
            shielded_data::{ShieldedData, TransferData},
            EncryptedNote, Output, ValueCommitment, WrappedNoteKey,
        },
        serialization::{ZcashDeserializeInto, ZcashSerialize},
        transaction::{LockTime, Transaction},
    };

    let _init_guard = zakura_test::init();

    // A non-canonical / off-curve 32-byte value: not a valid Jubjub point.
    let off_curve = [0xffu8; 32];
    assert!(
        bool::from(jubjub::AffinePoint::from_bytes(off_curve).is_none()),
        "0xff..ff must not be a valid Jubjub point encoding",
    );
    let valid_cv = jubjub::AffinePoint::from(jubjub::ExtendedPoint::generator()).to_bytes();
    let small_order = jubjub::AffinePoint::from(jubjub::ExtendedPoint::identity()).to_bytes();

    let make_v5 = |cv: [u8; 32], epk: [u8; 32]| -> Transaction {
        let output = Output {
            cv: ValueCommitment(cv),
            cm_u: sapling_crypto::note::ExtractedNoteCommitment::from_bytes(&[0u8; 32]).unwrap(),
            ephemeral_key: EphemeralPublicKey(epk),
            enc_ciphertext: EncryptedNote([0u8; 580]),
            out_ciphertext: WrappedNoteKey([0u8; 80]),
            zkproof: Groth16Proof([0u8; 192]),
        };
        Transaction::V5 {
            network_upgrade: NetworkUpgrade::Nu5,
            lock_time: LockTime::unlocked(),
            expiry_height: Height(0),
            inputs: vec![],
            outputs: vec![],
            sapling_shielded_data: Some(Box::new(ShieldedData::<sapling::SharedAnchor> {
                value_balance: Amount::try_from(0).expect("zero is a valid amount"),
                transfers: TransferData::JustOutputs {
                    outputs: at_least_one![output],
                },
                binding_sig: Signature::<Binding>::from([0u8; 64]),
            })),
            orchard_shielded_data: None,
        }
    };

    // An off-curve cv fails the semantic point check, and the library verifier
    // rejects it after conversion, covering invalid encodings beyond small-order
    // points.
    let tx_off_curve_cv: Transaction = make_v5(off_curve, valid_cv)
        .zcash_serialize_to_vec()
        .expect("serializes")
        .zcash_deserialize_into()
        .expect("lazy deserialization accepts an off-curve cv");
    assert!(
        !tx_off_curve_cv.sapling_point_encodings_are_valid(),
        "the semantic point check must reject an off-curve cv",
    );
    let converted = tx_off_curve_cv
        .to_librustzcash(NetworkUpgrade::Nu5)
        .expect("to_librustzcash keeps an off-curve cv as bytes; it is checked at verify");
    assert!(
        bool::from(
            converted
                .sapling_bundle()
                .expect("the converted transaction keeps its Sapling bundle")
                .shielded_outputs()[0]
                .cv()
                .try_point()
                .is_none()
        ),
        "the library verifier must reject the converted off-curve cv",
    );

    // Byte-identity: even non-canonical cv/epk bytes survive a
    // serialize -> deserialize -> serialize round-trip unchanged, so the txid and
    // merkle root are unaffected by the lazy representation.
    let bytes_in = make_v5(off_curve, off_curve)
        .zcash_serialize_to_vec()
        .expect("serializes");
    let tx_round: Transaction = bytes_in
        .clone()
        .zcash_deserialize_into()
        .expect("round-trips");
    let bytes_out = tx_round.zcash_serialize_to_vec().expect("re-serializes");
    assert_eq!(
        bytes_in, bytes_out,
        "lazy cv/epk must round-trip byte-for-byte",
    );
    match &tx_round {
        Transaction::V5 {
            sapling_shielded_data: Some(sd),
            ..
        } => {
            let out = sd.outputs().next().expect("one output");
            assert_eq!(out.cv.0, off_curve, "cv bytes preserved exactly");
            assert_eq!(
                out.ephemeral_key.0, off_curve,
                "epk bytes preserved exactly"
            );
        }
        _ => panic!("expected a V5 transaction with Sapling data"),
    }

    // `commitment()` decompresses a valid encoding to the same point.
    assert_eq!(
        ValueCommitment(valid_cv)
            .commitment()
            .expect("the generator is a valid value commitment")
            .to_bytes(),
        valid_cv,
        "commitment() must round-trip a valid value commitment",
    );

    // `rk` was not made lazy: a small-order rk is still rejected at deserialization
    // via `ValidatingKey::try_from`.
    assert!(
        ValidatingKey::try_from(small_order).is_err(),
        "Sapling rk must still reject a small-order point at deserialization",
    );
}

/// Native ZIP-244 hashing must stay byte-oriented for lazy Sapling points.
///
/// Checkpoint hashing and pre-verification mempool IDs are computed before
/// semantic point validation. An off-curve Sapling commitment must therefore
/// still produce a deterministic V5/V6 `UnminedTx` ID, while the semantic point
/// check remains fail-closed. librustzcash keeps the bytes too, so its
/// conversion succeeds and its txid matches the native one.
#[test]
fn native_zip244_hashes_invalid_lazy_sapling_points_before_semantic_rejection() {
    use group::Group;

    use crate::{
        amount::Amount,
        at_least_one,
        block::Height,
        parameters::NetworkUpgrade,
        primitives::{
            redjubjub::{Binding, Signature},
            Groth16Proof,
        },
        sapling::{
            self,
            keys::EphemeralPublicKey,
            shielded_data::{ShieldedData, TransferData},
            EncryptedNote, Output, ValueCommitment, WrappedNoteKey,
        },
        serialization::{ZcashDeserializeInto, ZcashSerialize},
        transaction::{LockTime, Transaction, UnminedTx},
    };

    let _init_guard = zakura_test::init();

    let off_curve = [0xffu8; 32];
    let other_off_curve = [0xfeu8; 32];
    assert!(
        bool::from(jubjub::AffinePoint::from_bytes(off_curve).is_none()),
        "0xff..ff must not be a valid Jubjub point encoding",
    );
    assert!(
        bool::from(jubjub::AffinePoint::from_bytes(other_off_curve).is_none()),
        "0xfe..fe must not be a valid Jubjub point encoding",
    );
    let valid_epk = jubjub::AffinePoint::from(jubjub::ExtendedPoint::generator()).to_bytes();

    let shielded_data = |cv: [u8; 32]| ShieldedData::<sapling::SharedAnchor> {
        value_balance: Amount::try_from(0).expect("zero is a valid amount"),
        transfers: TransferData::JustOutputs {
            outputs: at_least_one![Output {
                cv: ValueCommitment(cv),
                cm_u: sapling_crypto::note::ExtractedNoteCommitment::from_bytes(&[0u8; 32])
                    .expect("zero bytes encode a valid extracted note commitment"),
                ephemeral_key: EphemeralPublicKey(valid_epk),
                enc_ciphertext: EncryptedNote([0u8; 580]),
                out_ciphertext: WrappedNoteKey([0u8; 80]),
                zkproof: Groth16Proof([0u8; 192]),
            }],
        },
        binding_sig: Signature::<Binding>::from([0u8; 64]),
    };

    let make_transactions = |cv: [u8; 32]| {
        [
            Transaction::V5 {
                network_upgrade: NetworkUpgrade::Nu5,
                lock_time: LockTime::unlocked(),
                expiry_height: Height(0),
                inputs: vec![],
                outputs: vec![],
                sapling_shielded_data: Some(Box::new(shielded_data(cv))),
                orchard_shielded_data: None,
            },
            Transaction::V6 {
                network_upgrade: NetworkUpgrade::Nu6_3,
                lock_time: LockTime::unlocked(),
                expiry_height: Height(0),
                inputs: vec![],
                outputs: vec![],
                sapling_shielded_data: Some(Box::new(shielded_data(cv))),
                orchard_shielded_data: None,
                ironwood_shielded_data: None,
            },
        ]
    };

    for (tx, changed_tx) in make_transactions(off_curve)
        .into_iter()
        .zip(make_transactions(other_off_curve))
    {
        let network_upgrade = tx
            .network_upgrade()
            .expect("V5/V6 transactions carry a network upgrade");
        let parsed: Transaction = tx
            .zcash_serialize_to_vec()
            .expect("crafted transaction must serialize")
            .zcash_deserialize_into()
            .expect("lazy Sapling point bytes must deserialize");
        let changed_parsed: Transaction = changed_tx
            .zcash_serialize_to_vec()
            .expect("crafted transaction must serialize")
            .zcash_deserialize_into()
            .expect("lazy Sapling point bytes must deserialize");

        assert!(
            !parsed.sapling_point_encodings_are_valid(),
            "off-curve Sapling cv must fail deferred semantic validation",
        );
        let converted = parsed
            .to_librustzcash(network_upgrade)
            .expect("librustzcash keeps an off-curve Sapling cv as bytes; it is checked at verify");

        let unmined = UnminedTx::from(parsed.clone());
        let (txid, auth_digest) = parsed.txid_and_auth_digest();
        assert_eq!(unmined.id().mined_id(), txid);
        assert_eq!(unmined.id().auth_digest(), auth_digest);
        assert_eq!(
            txid,
            crate::transaction::Hash(*converted.txid().as_ref()),
            "librustzcash must hash the same raw Sapling cv bytes as the native txid",
        );
        assert_ne!(
            txid,
            changed_parsed.hash(),
            "native txid must commit to the raw lazy Sapling cv bytes",
        );
    }
}

/// The local Sapling binding-key helper stays fail-closed when it sees a lazy
/// value commitment that has not passed semantic validation yet.
///
/// The verifier currently obtains the binding key from librustzcash instead of
/// this helper, so this is not an acceptance path today. Keep the public helper
/// fallible anyway: both spend and output commitments can now hold raw bytes
/// until `Transaction::sapling_point_encodings_are_valid` runs.
#[test]
fn sapling_binding_verification_key_rejects_invalid_lazy_commitments() {
    use group::Group;

    use crate::{
        amount::Amount,
        at_least_one,
        primitives::{
            redjubjub::{Binding, Signature, SpendAuth},
            Groth16Proof,
        },
        sapling::{
            self,
            keys::{EphemeralPublicKey, ValidatingKey},
            shielded_data::{ShieldedData, TransferData},
            EncryptedNote, Output, Spend, ValueCommitment, WrappedNoteKey,
        },
    };

    let _init_guard = zakura_test::init();

    let valid = jubjub::AffinePoint::from(jubjub::ExtendedPoint::generator()).to_bytes();
    let invalid = [0xffu8; 32];
    let rk = ValidatingKey::try_from(valid).expect("the Jubjub generator is a valid Sapling rk");

    let output_bundle = |cv: [u8; 32]| ShieldedData::<sapling::SharedAnchor> {
        value_balance: Amount::try_from(0).expect("zero is a valid amount"),
        transfers: TransferData::JustOutputs {
            outputs: at_least_one![Output {
                cv: ValueCommitment(cv),
                cm_u: sapling_crypto::note::ExtractedNoteCommitment::from_bytes(&[0u8; 32])
                    .expect("zero bytes encode a valid extracted note commitment"),
                ephemeral_key: EphemeralPublicKey(valid),
                enc_ciphertext: EncryptedNote([0u8; 580]),
                out_ciphertext: WrappedNoteKey([0u8; 80]),
                zkproof: Groth16Proof([0u8; 192]),
            }],
        },
        binding_sig: Signature::<Binding>::from([0u8; 64]),
    };

    let spend_bundle = |cv: [u8; 32]| ShieldedData::<sapling::PerSpendAnchor> {
        value_balance: Amount::try_from(0).expect("zero is a valid amount"),
        transfers: TransferData::SpendsAndMaybeOutputs {
            shared_anchor: sapling::FieldNotPresent,
            spends: at_least_one![Spend {
                cv: ValueCommitment(cv),
                per_spend_anchor: sapling::tree::Root::default(),
                nullifier: sapling::Nullifier::from([0u8; 32]),
                rk: rk.clone(),
                zkproof: Groth16Proof([0u8; 192]),
                spend_auth_sig: Signature::<SpendAuth>::from([0u8; 64]),
            }],
            maybe_outputs: vec![],
        },
        binding_sig: Signature::<Binding>::from([0u8; 64]),
    };

    assert!(
        output_bundle(valid).binding_verification_key().is_some(),
        "a valid output commitment must still produce a binding key",
    );
    assert!(
        spend_bundle(valid).binding_verification_key().is_some(),
        "a valid spend commitment must still produce a binding key",
    );
    assert!(
        output_bundle(invalid).binding_verification_key().is_none(),
        "an invalid lazy output commitment must fail closed",
    );
    assert!(
        spend_bundle(invalid).binding_verification_key().is_none(),
        "an invalid lazy spend commitment must fail closed",
    );
}

/// The semantic verifier's Sapling cv/epk not-small-order check rejects bad
/// points.
///
/// `Transaction::sapling_point_encodings_are_valid` is the deferred check,
/// relocated from deserialization to the semantic path (the verifier calls it,
/// returning `TransactionError::SmallOrder` on failure). Unlike proof/binding-sig
/// verification it is isolated, so we can exercise it directly: it rejects a
/// small-order or off-curve `cv` and `epk`, and accepts valid points.
#[test]
fn sapling_point_encodings_check_rejects_bad_points() {
    use group::Group;

    use crate::{
        amount::Amount,
        at_least_one,
        block::Height,
        parameters::NetworkUpgrade,
        primitives::{
            redjubjub::{Binding, Signature},
            Groth16Proof,
        },
        sapling::{
            self,
            keys::EphemeralPublicKey,
            shielded_data::{ShieldedData, TransferData},
            EncryptedNote, Output, ValueCommitment, WrappedNoteKey,
        },
        transaction::{LockTime, Transaction},
    };

    let _init_guard = zakura_test::init();

    let valid = jubjub::AffinePoint::from(jubjub::ExtendedPoint::generator()).to_bytes();
    let small_order = jubjub::AffinePoint::from(jubjub::ExtendedPoint::identity()).to_bytes();
    let off_curve = [0xffu8; 32];

    let make_shielded_data = |cv: [u8; 32], epk: [u8; 32]| {
        let output = Output {
            cv: ValueCommitment(cv),
            cm_u: sapling_crypto::note::ExtractedNoteCommitment::from_bytes(&[0u8; 32]).unwrap(),
            ephemeral_key: EphemeralPublicKey(epk),
            enc_ciphertext: EncryptedNote([0u8; 580]),
            out_ciphertext: WrappedNoteKey([0u8; 80]),
            zkproof: Groth16Proof([0u8; 192]),
        };

        ShieldedData::<sapling::SharedAnchor> {
            value_balance: Amount::try_from(0).expect("zero is a valid amount"),
            transfers: TransferData::JustOutputs {
                outputs: at_least_one![output],
            },
            binding_sig: Signature::<Binding>::from([0u8; 64]),
        }
    };

    let make_v5 = |cv: [u8; 32], epk: [u8; 32]| -> Transaction {
        Transaction::V5 {
            network_upgrade: NetworkUpgrade::Nu5,
            lock_time: LockTime::unlocked(),
            expiry_height: Height(0),
            inputs: vec![],
            outputs: vec![],
            sapling_shielded_data: Some(Box::new(make_shielded_data(cv, epk))),
            orchard_shielded_data: None,
        }
    };

    let check_transaction =
        |version_name: &str, make_transaction: &dyn Fn([u8; 32], [u8; 32]) -> Transaction| {
            // Valid points pass (a dummy proof/binding sig does not affect this check).
            assert!(
                make_transaction(valid, valid).sapling_point_encodings_are_valid(),
                "{version_name} valid cv/epk must pass the encoding check",
            );

            // A small-order cv is rejected.
            assert!(
                !make_transaction(small_order, valid).sapling_point_encodings_are_valid(),
                "{version_name} small-order cv must be rejected",
            );

            // A small-order epk is rejected, independently of proof verification.
            assert!(
                !make_transaction(valid, small_order).sapling_point_encodings_are_valid(),
                "{version_name} small-order epk must be rejected",
            );

            // Off-curve / non-canonical encodings are rejected for both fields.
            assert!(
                !make_transaction(off_curve, valid).sapling_point_encodings_are_valid(),
                "{version_name} off-curve cv must be rejected",
            );
            assert!(
                !make_transaction(valid, off_curve).sapling_point_encodings_are_valid(),
                "{version_name} off-curve epk must be rejected",
            );
        };

    check_transaction("V5", &make_v5);

    let make_v6 = |cv: [u8; 32], epk: [u8; 32]| -> Transaction {
        Transaction::V6 {
            network_upgrade: NetworkUpgrade::Nu6_3,
            lock_time: LockTime::unlocked(),
            expiry_height: Height(0),
            inputs: vec![],
            outputs: vec![],
            sapling_shielded_data: Some(Box::new(make_shielded_data(cv, epk))),
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
        }
    };

    check_transaction("V6", &make_v6);
}

/// The deferred Sapling point check also covers V4 spend commitments.
///
/// The lazy representation applies to spend `cv` as well as output `cv`/`epk`.
/// V4 takes a distinct `PerSpendAnchor` branch, so keep a focused regression on
/// that route rather than relying only on output-only V5/V6 coverage.
#[test]
fn sapling_point_encodings_check_rejects_bad_v4_spend_cv() {
    use group::Group;

    use crate::{
        amount::Amount,
        at_least_one,
        block::Height,
        primitives::{
            redjubjub::{Binding, Signature, SpendAuth},
            Groth16Proof,
        },
        sapling::{
            self,
            keys::ValidatingKey,
            shielded_data::{ShieldedData, TransferData},
            Spend, ValueCommitment,
        },
        transaction::{LockTime, Transaction},
    };

    let _init_guard = zakura_test::init();

    let valid = jubjub::AffinePoint::from(jubjub::ExtendedPoint::generator()).to_bytes();
    let off_curve = [0xffu8; 32];
    let rk = ValidatingKey::try_from(valid).expect("the Jubjub generator is a valid Sapling rk");

    let make_v4 = |cv: [u8; 32]| -> Transaction {
        let spend = Spend::<sapling::PerSpendAnchor> {
            cv: ValueCommitment(cv),
            per_spend_anchor: sapling::tree::Root::default(),
            nullifier: sapling::Nullifier::from([0u8; 32]),
            rk: rk.clone(),
            zkproof: Groth16Proof([0u8; 192]),
            spend_auth_sig: Signature::<SpendAuth>::from([0u8; 64]),
        };

        Transaction::V4 {
            lock_time: LockTime::unlocked(),
            expiry_height: Height(0),
            inputs: vec![],
            outputs: vec![],
            joinsplit_data: None,
            sapling_shielded_data: Some(Box::new(ShieldedData::<sapling::PerSpendAnchor> {
                value_balance: Amount::try_from(0).expect("zero is a valid amount"),
                transfers: TransferData::SpendsAndMaybeOutputs {
                    shared_anchor: sapling::FieldNotPresent,
                    spends: at_least_one![spend],
                    maybe_outputs: vec![],
                },
                binding_sig: Signature::<Binding>::from([0u8; 64]),
            })),
        }
    };

    assert!(
        make_v4(valid).sapling_point_encodings_are_valid(),
        "a V4 spend with a valid cv must pass the deferred point check",
    );
    assert!(
        !make_v4(off_curve).sapling_point_encodings_are_valid(),
        "a V4 spend with an off-curve cv must fail the deferred point check",
    );
}

/// The relocated Sapling `cv` / `epk` not-small-order checks accept exactly the
/// same encodings as the librustzcash functions they mirror.
///
/// If `ValueCommitment::is_valid_not_small_order` or
/// `EphemeralPublicKey::is_valid_not_small_order` ever diverged from librustzcash,
/// Zebra would accept or reject transactions the rest of the network doesn't — a
/// chain split. This pins each Zebra predicate against the library predicate over
/// a corpus covering both verdicts:
///
/// - `cv`: the Sapling verifier accepts a `cv` iff `ValueCommitment::try_point`
///   returns a point. (librustzcash's parser keeps `cv` as bytes, so this is
///   now enforced at verify rather than at read.)
/// - `epk`: sapling-crypto decodes `epk` as an `ExtendedPoint` and `check_output`
///   rejects it when `epk.is_small_order()`. Zebra decodes as an `AffinePoint`, so
///   this also guards that the two decoders agree.
#[test]
fn sapling_point_checks_match_librustzcash_predicates() {
    use group::{Group, GroupEncoding};

    use crate::sapling::{keys::EphemeralPublicKey, ValueCommitment};

    let _init_guard = zakura_test::init();

    // The exact predicate the librustzcash Sapling verifier applies to a `cv`.
    let librustzcash_cv_valid = |bytes: [u8; 32]| -> bool {
        bool::from(
            sapling_crypto::value::ValueCommitment::from_bytes_unvalidated(bytes)
                .try_point()
                .is_some(),
        )
    };

    // The exact predicate librustzcash applies to an `epk`: decode as an
    // `ExtendedPoint` (as sapling-crypto's batch verifier does), then reject a
    // small-order point (as `check_output` does).
    let librustzcash_epk_valid = |bytes: [u8; 32]| -> bool {
        match jubjub::ExtendedPoint::from_bytes(&bytes).into_option() {
            Some(point) => !bool::from(point.is_small_order()),
            None => false,
        }
    };

    // A spread of encodings: the three consensus-relevant classes (valid
    // non-small-order, valid small-order, off-curve/non-canonical), a byte-pattern
    // sweep mixing decodable and undecodable encodings, and many prime-order
    // points `[k]·G` to exercise the accepting branch.
    let mut inputs: Vec<[u8; 32]> = vec![
        jubjub::AffinePoint::from(jubjub::ExtendedPoint::generator()).to_bytes(),
        jubjub::AffinePoint::from(jubjub::ExtendedPoint::identity()).to_bytes(),
        [0xffu8; 32],
        [0x00u8; 32],
    ];
    for b in 0u8..=255 {
        inputs.push([b; 32]);
    }
    let mut acc = jubjub::ExtendedPoint::generator();
    for _ in 0..64 {
        inputs.push(jubjub::AffinePoint::from(acc).to_bytes());
        acc += jubjub::ExtendedPoint::generator();
    }

    // Guard against a vacuous comparison: the corpus must contain both accepted
    // and rejected encodings, otherwise an all-accept or all-reject bug could
    // pass the equivalence assertion below.
    assert!(
        inputs.iter().any(|&b| librustzcash_cv_valid(b))
            && inputs.iter().any(|&b| !librustzcash_cv_valid(b)),
        "cv corpus must contain both accepted and rejected encodings",
    );
    assert!(
        inputs.iter().any(|&b| librustzcash_epk_valid(b))
            && inputs.iter().any(|&b| !librustzcash_epk_valid(b)),
        "epk corpus must contain both accepted and rejected encodings",
    );

    for bytes in inputs {
        assert_eq!(
            ValueCommitment(bytes).is_valid_not_small_order(),
            librustzcash_cv_valid(bytes),
            "ValueCommitment::is_valid_not_small_order must match the librustzcash \
             Sapling verifier's try_point for {bytes:02x?}",
        );
        assert_eq!(
            EphemeralPublicKey(bytes).is_valid_not_small_order(),
            librustzcash_epk_valid(bytes),
            "EphemeralPublicKey::is_valid_not_small_order must match librustzcash \
             check_output for {bytes:02x?}",
        );
    }
}

/// Reproduction for GHSA-rgwx-8r98-p34c:
/// Coinbase Sapling spend vectors allocate before zero-spend consensus rule.
///
/// A V5 coinbase transaction with Sapling spends can be serialized and
/// deserialized — the parser allocates Sapling spend vectors (bounded by
/// `TrustedPreallocate::max_allocation()`) before any coinbase-specific
/// check. The consensus rule rejecting coinbase Sapling spends only runs
/// later in `zakura-consensus`, not during deserialization.
#[test]
fn coinbase_v5_with_sapling_spends_deserializes_successfully() {
    let _init_guard = zakura_test::init();

    let network = Network::Mainnet;

    // Find a real V4 transaction with Sapling spends from the test block vectors.
    let tx_with_spends = arbitrary::test_transactions(&network)
        .find(|(_, tx)| tx.sapling_spends_per_anchor().count() > 0);

    let Some((height, original_tx)) = tx_with_spends else {
        panic!("test block vectors must contain at least one transaction with Sapling spends");
    };

    let original_spend_count = original_tx.sapling_spends_per_anchor().count();
    assert!(
        original_spend_count > 0,
        "source transaction must have Sapling spends"
    );

    // Convert the V4 transaction to a fake V5 — this preserves valid Sapling data.
    let fake_v5 = arbitrary::transaction_to_fake_v5(&original_tx, &network, height);

    // Replace transparent inputs with a single coinbase input.
    let Transaction::V5 {
        lock_time,
        expiry_height,
        outputs,
        sapling_shielded_data,
        orchard_shielded_data,
        ..
    } = fake_v5
    else {
        panic!("transaction_to_fake_v5 must return V5");
    };

    // Confirm the fake V5 still has Sapling spends.
    let sapling_shielded_data =
        sapling_shielded_data.expect("converted V5 must retain Sapling shielded data with spends");

    let coinbase_tx = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        lock_time,
        expiry_height,
        inputs: vec![transparent::Input::Coinbase {
            height,
            data: vec![0x00; 4],
            sequence: 0xFFFF_FFFF,
        }],
        outputs: if outputs.is_empty() {
            vec![transparent::Output {
                value: crate::amount::Amount::zero(),
                lock_script: Script::new(&[0u8; 20]),
            }]
        } else {
            outputs
        },
        sapling_shielded_data: Some(sapling_shielded_data),
        orchard_shielded_data,
    };

    // The constructed transaction must look like a coinbase with Sapling spends.
    assert!(coinbase_tx.is_coinbase(), "transaction must be coinbase");
    assert!(
        coinbase_tx.sapling_spends_per_anchor().count() > 0,
        "coinbase transaction has Sapling spends"
    );

    // Serialize it.
    let serialized = coinbase_tx
        .zcash_serialize_to_vec()
        .expect("coinbase V5 with Sapling spends must serialize");

    // Deserialize it — the parser must now reject coinbase transactions with
    // Sapling spends before allocating spend vectors (GHSA-rgwx-8r98-p34c fix).
    let err = serialized
        .zcash_deserialize_into::<Transaction>()
        .expect_err("coinbase with Sapling spends must be rejected during deserialization");

    assert!(
        err.to_string()
            .contains("coinbase transaction must not have Sapling spends"),
        "unexpected error: {err}"
    );
}

/// Orchard and Ironwood actions are counted per pool, and the shielded cost
/// counts each action in either pool once.
#[test]
fn shielded_action_counts_separate_orchard_and_ironwood_actions() {
    let _init_guard = zakura_test::init();

    for (orchard_actions, ironwood_actions) in [(0, 3), (2, 0), (2, 3)] {
        let counts = arbitrary::fake_v6_with_orchard_and_ironwood_actions(
            NetworkUpgrade::Nu6_3,
            orchard_actions,
            ironwood_actions,
        )
        .shielded_action_counts();
        let count = |n: usize| u32::try_from(n).expect("a small action count fits in u32");

        assert_eq!(
            counts,
            ShieldedActionCounts {
                orchard_actions: count(orchard_actions),
                ironwood_actions: count(ironwood_actions),
                sapling_ios: 0,
                sprout_joinsplits: 0,
            }
        );
        assert_eq!(counts.cost(), count(orchard_actions + ironwood_actions));
    }
}

/// A transaction uses a shielded pool when it has a spend, an output or an action in it,
/// coinbase transactions included. JoinSplits are in none of these pools.
#[test]
fn uses_shielded_pool_counts_spends_outputs_and_actions() {
    use crate::shielded_pool::ShieldedPool::{self, *};

    let _init_guard = zakura_test::init();

    let pools_used_by = |tx: &Transaction| -> Vec<ShieldedPool> {
        ShieldedPool::ALL
            .into_iter()
            .filter(|pool| tx.uses_shielded_pool(*pool))
            .collect()
    };
    let find = |version, kind: &dyn Fn(&Transaction) -> bool| {
        arbitrary::transactions_from_blocks(Network::Mainnet.block_iter())
            .map(|(_, tx)| tx)
            .find(|tx| tx.version() == version && kind(tx))
            .expect("the Mainnet block test vectors have a transaction of each kind")
    };
    let has_spends = |tx: &Transaction| tx.sapling_spends_per_anchor().next().is_some();
    let has_outputs = |tx: &Transaction| tx.sapling_outputs().next().is_some();

    let cases = [
        (
            "a V4 transaction with only Sapling spends",
            find(4, &|tx| {
                has_spends(tx) && !has_outputs(tx) && tx.joinsplit_count() == 0
            }),
            vec![Sapling],
        ),
        (
            "a V4 transaction with only Sapling outputs",
            find(4, &|tx| {
                !has_spends(tx) && has_outputs(tx) && tx.joinsplit_count() == 0
            }),
            vec![Sapling],
        ),
        (
            "a V4 transaction with only JoinSplits",
            find(4, &|tx| {
                tx.joinsplit_count() > 0 && !tx.has_sapling_shielded_data()
            }),
            vec![],
        ),
        (
            "a transparent V4 coinbase transaction",
            find(4, &|tx| tx.is_coinbase() && !tx.has_shielded_data()),
            vec![],
        ),
        (
            "a V5 transaction with only Orchard actions",
            find(5, &|tx| {
                tx.has_orchard_shielded_data() && !tx.has_sapling_shielded_data()
            }),
            vec![Orchard],
        ),
        (
            "a V5 transaction with Sapling and Orchard components",
            find(5, &|tx| {
                tx.has_orchard_shielded_data() && tx.has_sapling_shielded_data()
            }),
            vec![Sapling, Orchard],
        ),
    ];
    for (name, tx, expected) in cases {
        assert_eq!(pools_used_by(&tx), expected, "{name}");
    }

    let shielded_data = Network::iter()
        .flat_map(|network| v5_transactions(network.block_iter()))
        .find_map(|transaction| transaction.orchard_shielded_data().cloned())
        .expect("test vectors include an Orchard transaction");
    let v6 = |orchard, ironwood| Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: orchard,
        ironwood_shielded_data: ironwood,
    };
    assert_eq!(
        pools_used_by(&v6(None, Some(shielded_data.clone()))),
        [Ironwood]
    );
    assert_eq!(
        pools_used_by(&v6(
            Some(Box::new(shielded_data.clone())),
            Some(shielded_data)
        )),
        [Orchard, Ironwood]
    );
    assert_eq!(pools_used_by(&EMPTY_V5_TX), []);
}

//! Randomised tests for the finalized disk format.

use proptest::{prelude::*, test_runner::TestCaseResult};

use zakura_chain::{
    amount::{Amount, NegativeAllowed, NonNegative},
    block::{self, Height},
    block_info::BlockInfo,
    ironwood, orchard, sapling, sprout,
    subtree::{NoteCommitmentSubtreeData, NoteCommitmentSubtreeIndex},
    transaction::{self, Transaction},
    transparent,
    value_balance::ValueBalance,
};

use crate::service::finalized_state::{
    arbitrary::assert_value_properties,
    disk_format::{
        block::MAX_ON_DISK_HEIGHT,
        transparent::{
            AddressBalanceLocation, AddressLocation, AddressTransaction, AddressUnspentOutput,
            OutputLocation, StoredCoin, StoredCoinError,
        },
        FromDisk, IntoDisk, TransactionLocation,
    },
};

fn assert_serialized_equality<T>(val1: T, val2: T) -> TestCaseResult
where
    T: IntoDisk + PartialEq + std::fmt::Debug,
    T::Bytes: PartialEq + std::fmt::Debug,
{
    if val1 == val2 {
        prop_assert_eq!(
            val1.as_bytes(),
            val2.as_bytes(),
            "struct values were equal, but serialized bytes were not.\n\
             Values:\n\
             {:?}\n\
             {:?}",
            val1,
            val2,
        );
    } else {
        prop_assert_ne!(
            val1.as_bytes(),
            val2.as_bytes(),
            "struct values were not equal, but serialized bytes were equal.\n\
             Values:\n\
             {:?}\n\
             {:?}",
            val1,
            val2,
        );
    }

    Ok(())
}

// Common

/// This test has a fixed value, so testing it once is sufficient.
#[test]
fn roundtrip_unit_type() {
    let _init_guard = zakura_test::init();

    // The unit type `()` is serialized to the empty (zero-length) array `[]`.
    #[allow(clippy::let_unit_value)]
    let value = ();
    assert_value_properties(value);
}

// Block
// TODO: split these tests into the disk_format sub-modules

#[test]
fn roundtrip_block_height() {
    let _init_guard = zakura_test::init();

    proptest!(
        |(mut val in any::<Height>())| {
            // Limit the random height to the valid on-disk range.
            // Blocks outside this range are rejected before they reach the state.
            // (It would take decades to generate a valid chain this high.)
            val.0 %= MAX_ON_DISK_HEIGHT.0 + 1;
            assert_value_properties(val)
        }
    );
}

#[test]
fn roundtrip_block_hash() {
    let _init_guard = zakura_test::init();

    proptest!(|(val in any::<block::Hash>())| assert_value_properties(val));
}

#[test]
fn roundtrip_block_header() {
    let _init_guard = zakura_test::init();

    proptest!(|(val in any::<block::Header>())| assert_value_properties(val));
}

// Transaction

#[test]
fn roundtrip_transaction_location() {
    let _init_guard = zakura_test::init();

    proptest!(
        |(mut val in any::<TransactionLocation>())| {
            val.height.0 %= MAX_ON_DISK_HEIGHT.0 + 1;
            assert_value_properties(val)
        }
    );
}

#[test]
fn roundtrip_transaction_hash() {
    let _init_guard = zakura_test::init();

    proptest!(|(val in any::<transaction::Hash>())| assert_value_properties(val));
}

#[test]
fn roundtrip_transaction() {
    let _init_guard = zakura_test::init();

    proptest!(|(val in any::<Transaction>())| {
        // Coinbase transactions with Sapling spends are rejected during deserialization
        // (GHSA-rgwx-8r98-p34c), so they cannot round-trip through `IntoDisk`/`FromDisk`.
        // The arbitrary `Transaction` strategy still produces them so the
        // `transaction_roundtrip` proptest in `zakura-chain` can exercise the rejection path.
        prop_assume!(!(val.is_coinbase() && val.sapling_spends_per_anchor().count() > 0));
        assert_value_properties(val)
    });
}

// Transparent

#[test]
fn serialized_transparent_address_equal() {
    let _init_guard = zakura_test::init();

    proptest!(|(val1 in any::<transparent::Address>(), val2 in any::<transparent::Address>())| {
        assert_serialized_equality(val1, val2)?;
    }
    );
}

#[test]
fn roundtrip_transparent_address() {
    let _init_guard = zakura_test::init();

    proptest!(|(val in any::<transparent::Address>())| assert_value_properties(val));
}

#[test]
fn roundtrip_pq_lookup_key() {
    let _init_guard = zakura_test::init();

    proptest!(|(val in any::<transparent::PqLock>())| assert_value_properties(val));
}

#[test]
fn roundtrip_output_location() {
    let _init_guard = zakura_test::init();

    proptest!(
        |(mut val in any::<OutputLocation>())| {
            val.height_mut().0 %= MAX_ON_DISK_HEIGHT.0 + 1;
            assert_value_properties(val)
        }
    );
}

#[test]
fn roundtrip_address_location() {
    let _init_guard = zakura_test::init();

    proptest!(
        |(mut val in any::<AddressLocation>())| {
            val.height_mut().0 %= MAX_ON_DISK_HEIGHT.0 + 1;
            assert_value_properties(val)
        }
    );
}

#[test]
fn roundtrip_address_balance_location() {
    let _init_guard = zakura_test::init();

    proptest!(
        |(mut val in any::<AddressBalanceLocation>())| {
            val.height_mut().0 %= MAX_ON_DISK_HEIGHT.0 + 1;
            assert_value_properties(val)
        }
    );
}

#[test]
fn roundtrip_transparent_output() {
    let _init_guard = zakura_test::init();

    proptest!(|(val in any::<transparent::Output>())| assert_value_properties(val));
}

#[test]
fn roundtrip_stored_coin() {
    let _init_guard = zakura_test::init();

    // A legacy coin keeps the encoding of a plain output, so existing entries still read.
    proptest!(|(output in any::<transparent::Output>())| {
        let coin = StoredCoin { output: output.clone(), pq_lock: None };
        prop_assert_eq!(coin.as_bytes(), output.as_bytes());
        assert_value_properties(coin);
    });

    // A PQ coin reads back with its lock and its legacy placeholder.
    proptest!(|(output in any::<transparent::PqOutput>())| {
        // The first transaction of a block is its coinbase.
        let utxo = transparent::Utxo::new_pq(output, Height(1), true);
        let read = StoredCoin::from_bytes(utxo.as_bytes());
        let location = OutputLocation::from_usize(Height(1), 0, 0);
        prop_assert_eq!(read.into_ordered_utxo(location).utxo, utxo);
    });
}

/// A stored PQ coin and a PQ lookup key read back with each of the 65,536 format and
/// scheme pairs, as stored. The database never checks a pair: the transaction verifier
/// checks it at the height of the block that spends the coin.
#[test]
fn stored_pq_coins_read_back_every_pair() {
    let _init_guard = zakura_test::init();

    for format in 0..=u8::MAX {
        for scheme in 0..=u8::MAX {
            let lock = transparent::PqLock {
                format,
                scheme,
                commitment: [scheme; transparent::PQ_COMMITMENT_BYTES],
            };
            let output = transparent::PqOutput {
                value: Amount::try_from(1_000).expect("valid"),
                lock,
            };
            let bytes = transparent::Utxo::new_pq(output, Height(1), false).as_bytes();
            let coin = StoredCoin::try_from_bytes(&bytes)
                .unwrap_or_else(|error| panic!("{format} {scheme}: {error}"));
            assert_eq!(coin.pq_lock, Some(lock), "{format} {scheme}");
            assert_eq!(StoredCoin::from_bytes(&bytes), coin, "{format} {scheme}");
            assert_eq!(
                transparent::PqLock::from_bytes(lock.as_bytes()),
                lock,
                "{format} {scheme}"
            );
        }
    }
}

/// A corrupt `utxo_by_out_loc` value is a typed error. Only its length or value can be
/// corrupt; no pair is.
#[test]
fn corrupt_stored_coins_are_typed_errors() {
    let _init_guard = zakura_test::init();

    let pq_coin = |value: u64, rest: &[u8]| {
        let mut bytes = (value | (1 << 63)).to_le_bytes().to_vec();
        bytes.extend_from_slice(rest);
        bytes
    };
    let well_framed = [[0, 2].as_slice(), &[7; 32]].concat();
    let max_money = u64::try_from(zakura_chain::amount::MAX_MONEY).expect("positive");

    assert!(matches!(
        StoredCoin::try_from_bytes(&[1; 7]),
        Err(StoredCoinError::Truncated(7))
    ));
    assert!(matches!(
        StoredCoin::try_from_bytes(&[1, 0, 0, 0, 0, 0, 0, 0, 0xfd]),
        Err(StoredCoinError::Legacy(_))
    ));
    for (rest, length) in [
        (&well_framed[..1], 9),
        (&well_framed[..33], 41),
        (&[well_framed.as_slice(), &[0]].concat()[..], 43),
    ] {
        assert!(
            matches!(
                StoredCoin::try_from_bytes(&pq_coin(1, rest)),
                Err(StoredCoinError::PqLength(found)) if found == length
            ),
            "{length}"
        );
    }
    assert!(matches!(
        StoredCoin::try_from_bytes(&pq_coin(max_money + 1, &well_framed)),
        Err(StoredCoinError::PqValue(value)) if value == max_money + 1
    ));
    assert!(StoredCoin::try_from_bytes(&pq_coin(max_money, &well_framed)).is_ok());
}

#[test]
fn roundtrip_address_unspent_output() {
    let _init_guard = zakura_test::init();

    proptest!(
        |(mut val in any::<AddressUnspentOutput>())| {
            val.address_location_mut().height_mut().0 %= MAX_ON_DISK_HEIGHT.0 + 1;
            val.unspent_output_location_mut().height_mut().0 %= MAX_ON_DISK_HEIGHT.0 + 1;

            assert_value_properties(val)
        }
    );
}

#[test]
fn roundtrip_address_transaction() {
    let _init_guard = zakura_test::init();

    proptest!(
        |(mut val in any::<AddressTransaction>())| {
            val.address_location_mut().height_mut().0 %= MAX_ON_DISK_HEIGHT.0 + 1;
            val.transaction_location_mut().height.0 %= MAX_ON_DISK_HEIGHT.0 + 1;

            assert_value_properties(val)
        }
    );
}

#[test]
fn roundtrip_amount() {
    let _init_guard = zakura_test::init();

    proptest!(|(val in any::<Amount::<NonNegative>>())| assert_value_properties(val));
}

#[test]
fn roundtrip_note_commitment_subtree_index() {
    let _init_guard = zakura_test::init();

    proptest!(|(val in any::<NoteCommitmentSubtreeIndex>())| {
        assert_value_properties(val)
    });
}

// Sprout

#[test]
fn serialized_sprout_nullifier_equal() {
    let _init_guard = zakura_test::init();

    proptest!(|(val1 in any::<sprout::Nullifier>(), val2 in any::<sprout::Nullifier>())| {
        assert_serialized_equality(val1, val2)?;
    }
    );
}

#[test]
fn serialized_sprout_tree_root_equal() {
    let _init_guard = zakura_test::init();

    proptest!(|(val1 in any::<sprout::tree::Root>(), val2 in any::<sprout::tree::Root>())| {
        assert_serialized_equality(val1, val2)?;
    }
    );
}

#[test]
fn roundtrip_sprout_tree_root() {
    let _init_guard = zakura_test::init();

    proptest!(|(val in any::<sprout::tree::Root>())| assert_value_properties(val));
}

// TODO: test note commitment tree round-trip, after implementing proptest::Arbitrary

// Sapling

#[test]
fn serialized_sapling_nullifier_equal() {
    let _init_guard = zakura_test::init();

    proptest!(|(val1 in any::<sapling::Nullifier>(), val2 in any::<sapling::Nullifier>())| {
        assert_serialized_equality(val1, val2)?;
    }
    );
}

#[test]
fn serialized_sapling_tree_root_equal() {
    let _init_guard = zakura_test::init();

    proptest!(|(val1 in any::<sapling::tree::Root>(), val2 in any::<sapling::tree::Root>())| {
        assert_serialized_equality(val1, val2)?;
    }
    );
}

#[test]
fn roundtrip_sapling_tree_root() {
    let _init_guard = zakura_test::init();

    proptest!(|(val in any::<sapling::tree::Root>())| assert_value_properties(val));
}

#[test]
fn roundtrip_sapling_subtree_data() {
    let _init_guard = zakura_test::init();

    proptest!(|(mut val in any::<NoteCommitmentSubtreeData<sapling::tree::legacy::Node>>())| {
        val.end_height.0 %= MAX_ON_DISK_HEIGHT.0 + 1;
        assert_value_properties(val.root.0)
    });
}

// TODO: test note commitment tree round-trip, after implementing proptest::Arbitrary

// Orchard

#[test]
fn serialized_orchard_nullifier_equal() {
    let _init_guard = zakura_test::init();

    proptest!(|(val1 in any::<orchard::Nullifier>(), val2 in any::<orchard::Nullifier>())| {
        assert_serialized_equality(val1, val2)?;
    }
    );
}

#[test]
fn serialized_orchard_tree_root_equal() {
    let _init_guard = zakura_test::init();

    proptest!(|(val1 in any::<orchard::tree::Root>(), val2 in any::<orchard::tree::Root>())| {
        assert_serialized_equality(val1, val2)?;
    }
    );
}

#[test]
fn roundtrip_orchard_tree_root() {
    let _init_guard = zakura_test::init();

    proptest!(|(val in any::<orchard::tree::Root>())| assert_value_properties(val));
}

#[test]
fn roundtrip_orchard_subtree_data() {
    let _init_guard = zakura_test::init();

    proptest!(|(mut val in any::<NoteCommitmentSubtreeData<orchard::tree::Node>>())| {
        val.end_height.0 %= MAX_ON_DISK_HEIGHT.0 + 1;
        assert_value_properties(val)
    });
}

// TODO: test note commitment tree round-trip, after implementing proptest::Arbitrary

// Ironwood

#[test]
fn serialized_ironwood_nullifier_equal() {
    let _init_guard = zakura_test::init();

    proptest!(|(val1 in any::<ironwood::Nullifier>(), val2 in any::<ironwood::Nullifier>())| {
        assert_serialized_equality(val1, val2)?;
    }
    );
}

#[test]
fn serialized_ironwood_tree_root_equal() {
    let _init_guard = zakura_test::init();

    proptest!(|(val1 in any::<ironwood::tree::Root>(), val2 in any::<ironwood::tree::Root>())| {
        assert_serialized_equality(val1, val2)?;
    }
    );
}

#[test]
fn roundtrip_ironwood_tree_root() {
    let _init_guard = zakura_test::init();

    proptest!(|(val in any::<ironwood::tree::Root>())| assert_value_properties(val));
}

#[test]
fn roundtrip_ironwood_subtree_data() {
    let _init_guard = zakura_test::init();

    proptest!(|(mut val in any::<NoteCommitmentSubtreeData<ironwood::tree::Node>>())| {
        val.end_height.0 %= MAX_ON_DISK_HEIGHT.0 + 1;
        assert_value_properties(val)
    });
}

// TODO: test note commitment tree round-trip, after implementing proptest::Arbitrary

// Chain

// TODO: test NonEmptyHistoryTree round-trip, after implementing proptest::Arbitrary

#[test]
fn roundtrip_value_balance() {
    let _init_guard = zakura_test::init();

    proptest!(|(val in any::<ValueBalance::<NonNegative>>())| assert_value_properties(val));
}

#[test]
fn roundtrip_block_info_with_ironwood_value_pool() {
    let _init_guard = zakura_test::init();

    let ironwood_amount = Amount::<NonNegative>::try_from(7).expect("7 zatoshi is a valid amount");
    let block_info = BlockInfo::new(ValueBalance::from_ironwood_amount(ironwood_amount), 123);

    assert_eq!(block_info.as_bytes().len(), 60);
    assert_value_properties(block_info);
}

/// A `BlockInfo` written before the NSM value balance leg still decodes, with a zero
/// balance. The `nsm_value_balance_pool` database upgrade replaces that placeholder.
#[test]
fn block_info_decodes_pre_nsm_value_balance_value_pools() {
    let _init_guard = zakura_test::init();

    let ironwood_amount = Amount::<NonNegative>::try_from(7).expect("7 zatoshi is a valid amount");
    let value_pools = ValueBalance::from_ironwood_amount(ironwood_amount);

    let mut pre_upgrade_bytes = value_pools.as_bytes()[..48].to_vec();
    pre_upgrade_bytes.extend_from_slice(&123_u32.to_le_bytes());

    let block_info = BlockInfo::from_bytes(pre_upgrade_bytes);

    assert_eq!(block_info.value_pools().ironwood_amount(), ironwood_amount);
    assert_eq!(
        block_info.value_pools().nsm_value_balance_amount(),
        Amount::<NegativeAllowed>::zero(),
    );
    assert_eq!(block_info.size(), 123);
}

#[test]
fn block_info_decodes_legacy_value_pools() {
    let _init_guard = zakura_test::init();

    let orchard_amount = Amount::<NonNegative>::try_from(5).expect("5 zatoshi is a valid amount");
    let deferred_amount =
        Amount::<NonNegative>::try_from(11).expect("11 zatoshi is a valid amount");

    let mut legacy_value_pools = ValueBalance::from_orchard_amount(orchard_amount);
    legacy_value_pools.set_deferred_amount(deferred_amount);

    let mut legacy_bytes = legacy_value_pools.as_bytes()[..40].to_vec();
    legacy_bytes.extend_from_slice(&123_u32.to_le_bytes());

    let block_info = BlockInfo::from_bytes(legacy_bytes);

    assert_eq!(block_info.value_pools().orchard_amount(), orchard_amount);
    assert_eq!(block_info.value_pools().deferred_amount(), deferred_amount);
    assert_eq!(
        block_info.value_pools().ironwood_amount(),
        Amount::<NonNegative>::zero()
    );
    assert_eq!(block_info.size(), 123);
}

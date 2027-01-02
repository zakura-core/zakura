use std::{
    collections::HashMap,
    io::{Cursor, Write},
    sync::Arc,
};

use chrono::{DateTime, Duration, LocalResult, TimeZone, Utc};
use halo2::pasta::pallas;

use crate::{
    amount::{Amount, NonNegative, MAX_MONEY},
    block::{
        serialize::MAX_BLOCK_BYTES, Block, BlockTimeError, Commitment::*, Hash, Header, Height,
    },
    ironwood, orchard,
    parameters::{Network, NetworkUpgrade::*},
    sapling,
    serialization::{
        sha256d, SerializationError, ZcashDeserialize, ZcashDeserializeInto, ZcashSerialize,
    },
    transaction::{
        arbitrary::{fake_v6_with_orchard_and_ironwood_actions, v5_transactions},
        LockTime, Transaction,
    },
    transparent,
    work::equihash::Solution,
};

use super::generate; // TODO: this should be rewritten as strategies

#[test]
fn indexed_transaction_borrows_the_original_and_checks_bounds() {
    let mut block: Block = zakura_test::vectors::BLOCK_MAINNET_434873_BYTES
        .zcash_deserialize_into()
        .expect("the historical block vector deserializes");
    assert!(block.transactions.len() > 1);
    for (index, expected) in block.transactions.iter().enumerate() {
        let owners = Arc::strong_count(expected);
        let actual = block.transaction_at(index).expect("the index is in bounds");
        assert!(std::ptr::eq(actual, expected.as_ref()));
        assert_eq!(Arc::strong_count(expected), owners);
    }
    assert!(block.transaction_at(block.transactions.len()).is_none());
    assert!(block.transaction_at(usize::MAX).is_none());
    block.transactions.clear();
    assert!(block.transaction_at(0).is_none());
}

#[test]
fn blockheaderhash_debug() {
    let _init_guard = zakura_test::init();

    let preimage = b"foo bar baz";
    let mut sha_writer = sha256d::Writer::default();
    let _ = sha_writer.write_all(preimage);

    let hash = Hash(sha_writer.finish());

    assert_eq!(
        format!("{hash:?}"),
        "block::Hash(\"3166411bd5343e0b284a108f39a929fbbb62619784f8c6dafe520703b5b446bf\")"
    );
}

#[test]
fn blockheaderhash_from_blockheader() {
    let _init_guard = zakura_test::init();

    let (blockheader, _blockheader_bytes) = generate::block_header();

    let hash = Hash::from(&blockheader);

    assert_eq!(
        format!("{hash:?}"),
        "block::Hash(\"d1d6974bbe1d4d127c889119b2fc05724c67588dc72708839727586b8c2bc939\")"
    );

    let mut bytes = Cursor::new(Vec::new());

    blockheader
        .zcash_serialize(&mut bytes)
        .expect("these bytes to serialize from a blockheader without issue");

    bytes.set_position(0);
    let other_header = bytes
        .zcash_deserialize_into()
        .expect("these bytes to deserialize into a blockheader without issue");

    assert_eq!(blockheader, other_header);
}

/// Regression test for https://github.com/ZcashFoundation/zebra/issues/10585.
///
/// `Block::chain_value_pool_change()` previously aggregated transaction value
/// balances with `flat_map(|tx| tx.value_balance(utxos))`. Because
/// `Result<T, E>` implements `IntoIterator`, `Err(_)` yielded zero items and
/// silently dropped the failing transaction from the block sum. The block
/// helper now uses `try_fold` so transaction-level value-balance errors
/// propagate.
#[test]
fn chain_value_pool_change_propagates_transaction_value_balance_errors() {
    let _init_guard = zakura_test::init();

    let max_money: Amount<NonNegative> = MAX_MONEY.try_into().expect("MAX_MONEY is a valid amount");
    // Two `MAX_MONEY` transparent outputs make the transaction-level output
    // sum exceed `MAX_MONEY`, so `value_balance` returns `Err`.
    let coinbase = Transaction::V1 {
        inputs: vec![transparent::Input::Coinbase {
            height: Height(1),
            data: vec![],
            sequence: 0xFFFF_FFFF,
        }],
        outputs: vec![
            transparent::Output::new(max_money, transparent::Script::new(&[])),
            transparent::Output::new(max_money, transparent::Script::new(&[])),
        ],
        lock_time: LockTime::unlocked(),
    };
    let utxos = HashMap::new();

    assert!(
        coinbase.value_balance(&utxos).is_err(),
        "transaction-level value balance should reject an output sum above MAX_MONEY"
    );

    let header: Header = zakura_test::vectors::DUMMY_HEADER
        .zcash_deserialize_into()
        .expect("dummy header should deserialize");
    let block = Block {
        header: Arc::new(header),
        transactions: vec![Arc::new(coinbase)],
    };

    assert!(
        block
            .chain_value_pool_change(&Network::Mainnet, &utxos, None)
            .is_err(),
        "block-level aggregation should propagate transaction value-balance errors"
    );
}

#[test]
fn ordered_utxo_value_balances_match_plain_utxo_value_balances() {
    let _init_guard = zakura_test::init();

    let outpoint = transparent::OutPoint {
        hash: crate::transaction::Hash([1; 32]),
        index: 0,
    };
    let input_value = 5.try_into().expect("five zatoshi is a valid amount");
    let output_value = 3.try_into().expect("three zatoshi is a valid amount");
    let spent_utxo = transparent::Utxo::new(
        transparent::Output::new(input_value, transparent::Script::new(&[])),
        Height(1),
        false,
    );
    let transaction = Arc::new(Transaction::V1 {
        inputs: vec![transparent::Input::PrevOut {
            outpoint,
            unlock_script: transparent::Script::new(&[]),
            sequence: u32::MAX,
        }],
        outputs: vec![transparent::Output::new(
            output_value,
            transparent::Script::new(&[]),
        )],
        lock_time: LockTime::unlocked(),
    });
    let plain_utxos = HashMap::from([(outpoint, spent_utxo.clone())]);
    let unrelated_outpoint = transparent::OutPoint {
        hash: crate::transaction::Hash([2; 32]),
        index: 1,
    };
    let ordered_utxos = HashMap::from([
        (
            outpoint,
            transparent::OrderedUtxo::from_utxo(spent_utxo.clone(), 0),
        ),
        (
            unrelated_outpoint,
            transparent::OrderedUtxo::from_utxo(spent_utxo, 1),
        ),
    ]);

    assert_eq!(
        transaction.value_balance(&plain_utxos),
        transaction.value_balance_from_ordered_utxos(&ordered_utxos),
    );

    let header = zakura_test::vectors::DUMMY_HEADER
        .zcash_deserialize_into()
        .expect("dummy header should deserialize");
    let block = Block {
        header: Arc::new(header),
        transactions: vec![transaction],
    };
    assert_eq!(
        block.chain_value_pool_change(&Network::Mainnet, &plain_utxos, None),
        block.chain_value_pool_change_from_ordered_utxos(&Network::Mainnet, &ordered_utxos, None),
    );
}

/// The block-level Orchard and Ironwood accessors must read from their own
/// pool's shielded data and preserve transaction order.
///
/// Each transaction carries *different* Orchard and Ironwood bundles (and the
/// second transaction swaps them), so an accessor that read from the wrong
/// pool, or reordered transactions, would produce a different sequence.
#[test]
fn ironwood_block_accessors_preserve_pool_and_wire_order() {
    let _init_guard = zakura_test::init();

    let mut orchard_data = Network::iter()
        .flat_map(|network| v5_transactions(network.block_iter()))
        .find_map(|transaction| transaction.orchard_shielded_data().cloned())
        .expect("test vectors include an Orchard transaction");
    // Ironwood reuses the Orchard bundle encoding, so an Orchard test bundle
    // can be cloned into the Ironwood slot of a V6 transaction.
    let mut ironwood_data = orchard_data.clone();

    let mut orchard_actions = orchard_data.actions.as_slice().to_vec();
    orchard_actions[0].action.nullifier =
        orchard::Nullifier::try_from([0; 32]).expect("zero is a valid Pallas base field");
    orchard_actions[0].action.cm_x = pallas::Base::from(0);
    orchard_data.actions = orchard_actions
        .try_into()
        .expect("the test bundle has at least one action");

    let mut one = [0; 32];
    one[0] = 1;
    let mut ironwood_actions = ironwood_data.actions.as_slice().to_vec();
    ironwood_actions[0].action.nullifier =
        ironwood::Nullifier::try_from(one).expect("one is a valid Pallas base field");
    ironwood_actions[0].action.cm_x = pallas::Base::from(1);
    ironwood_data.actions = ironwood_actions
        .try_into()
        .expect("the test bundle has at least one action");

    let make_transaction =
        |orchard_shielded_data: orchard::ShieldedData,
         ironwood_shielded_data: ironwood::ShieldedData| {
            Arc::new(Transaction::V6 {
                network_upgrade: Nu6_3,
                lock_time: LockTime::unlocked(),
                expiry_height: Height(1),
                inputs: Vec::new(),
                outputs: Vec::new(),
                sapling_shielded_data: None,
                orchard_shielded_data: Some(Box::new(orchard_shielded_data)),
                ironwood_shielded_data: Some(ironwood_shielded_data),
            })
        };

    let header: Header = zakura_test::vectors::DUMMY_HEADER
        .zcash_deserialize_into()
        .expect("dummy header should deserialize");
    let block = Block {
        header: Arc::new(header),
        transactions: vec![
            make_transaction(orchard_data.clone(), ironwood_data.clone()),
            make_transaction(ironwood_data, orchard_data),
        ],
    };

    let expected_orchard_nullifiers: Vec<_> = block
        .transactions
        .iter()
        .flat_map(|transaction| transaction.orchard_nullifiers().copied())
        .collect();
    let expected_ironwood_nullifiers: Vec<_> = block
        .transactions
        .iter()
        .flat_map(|transaction| transaction.ironwood_nullifiers().copied())
        .collect();
    assert_ne!(expected_orchard_nullifiers, expected_ironwood_nullifiers);
    assert_eq!(
        block.orchard_nullifiers().copied().collect::<Vec<_>>(),
        expected_orchard_nullifiers
    );
    assert_eq!(
        block.ironwood_nullifiers().copied().collect::<Vec<_>>(),
        expected_ironwood_nullifiers
    );

    let expected_orchard_commitments: Vec<_> = block
        .transactions
        .iter()
        .flat_map(|transaction| transaction.orchard_note_commitments().copied())
        .collect();
    let expected_ironwood_commitments: Vec<_> = block
        .transactions
        .iter()
        .flat_map(|transaction| transaction.ironwood_note_commitments().copied())
        .collect();
    assert_ne!(expected_orchard_commitments, expected_ironwood_commitments);
    assert_eq!(
        block
            .orchard_note_commitments()
            .copied()
            .collect::<Vec<_>>(),
        expected_orchard_commitments
    );
    assert_eq!(
        block
            .ironwood_note_commitments()
            .copied()
            .collect::<Vec<_>>(),
        expected_ironwood_commitments
    );
}

/// The ZIP-221 history-leaf transaction counts must count transactions with a
/// bundle in the matching pool: Orchard-only transactions must not count as
/// Ironwood ones, and a multi-action Ironwood bundle counts as one transaction.
#[test]
fn ironwood_transaction_count_is_pool_specific_and_counts_bundles() {
    let _init_guard = zakura_test::init();

    let orchard_data = Network::iter()
        .flat_map(|network| v5_transactions(network.block_iter()))
        .find_map(|transaction| transaction.orchard_shielded_data().cloned())
        .expect("test vectors include an Orchard transaction");
    let mut ironwood_data = orchard_data.clone();
    let mut ironwood_actions = ironwood_data.actions.as_slice().to_vec();
    ironwood_actions.push(ironwood_actions[0].clone());
    ironwood_data.actions = ironwood_actions
        .try_into()
        .expect("duplicating an action keeps the bundle non-empty");
    let ironwood_action_count = ironwood_data.actions.len();

    let make_transaction =
        |orchard_shielded_data: Option<orchard::ShieldedData>,
         ironwood_shielded_data: Option<ironwood::ShieldedData>| {
            Arc::new(Transaction::V6 {
                network_upgrade: Nu6_3,
                lock_time: LockTime::unlocked(),
                expiry_height: Height(1),
                inputs: Vec::new(),
                outputs: Vec::new(),
                sapling_shielded_data: None,
                orchard_shielded_data: orchard_shielded_data.map(Box::new),
                ironwood_shielded_data,
            })
        };

    let header: Header = zakura_test::vectors::DUMMY_HEADER
        .zcash_deserialize_into()
        .expect("dummy header should deserialize");
    let block = Block {
        header: Arc::new(header),
        transactions: vec![
            make_transaction(Some(orchard_data.clone()), None),
            make_transaction(Some(orchard_data), None),
            make_transaction(None, Some(ironwood_data)),
        ],
    };

    assert_eq!(block.orchard_transactions_count(), 2);
    assert_eq!(block.ironwood_transactions_count(), 1);
    assert!(ironwood_action_count > 1);
    assert_eq!(
        block
            .transactions
            .iter()
            .flat_map(|transaction| transaction.ironwood_actions())
            .count(),
        ironwood_action_count,
        "the history field counts a multi-action bundle as one transaction"
    );
}

/// NU6.3 introduces the V3 history leaf but must not change how the block
/// header's `hashBlockCommitments` field is interpreted: at and after NU5 it
/// is the `ChainHistoryBlockTxAuthCommitment` digest, with no structural
/// restriction on its bytes.
#[test]
fn nu6_3_uses_post_nu5_block_commitment_format() {
    let _init_guard = zakura_test::init();

    let regtest = Network::new_regtest(
        crate::parameters::testnet::ConfiguredActivationHeights {
            nu6_3: Some(1),
            ..Default::default()
        }
        .into(),
    );
    let commitment_bytes = [0x5a; 32];

    for network in [Network::Mainnet, Network::new_default_testnet(), regtest] {
        let activation_height = Nu6_3
            .activation_height(&network)
            .expect("NU6.3 is configured on this test network");
        let commitment =
            super::super::Commitment::from_bytes(commitment_bytes, &network, activation_height)
                .expect("post-NU5 commitment bytes have no structural restriction");

        let ChainHistoryBlockTxAuthCommitment(commitment) = commitment else {
            panic!("NU6.3 must retain the post-NU5 block commitment format");
        };
        assert_eq!(<[u8; 32]>::from(commitment), commitment_bytes);
    }
}

#[test]
fn attributed_memory_size_counts_capacity_and_nested_transparent_allocations() {
    fn allocation_bytes<T>(capacity: usize) -> u64 {
        u64::try_from(capacity).unwrap() * u64::try_from(std::mem::size_of::<T>()).unwrap()
    }

    fn block_with_capacities(
        transaction_capacity: usize,
        input_capacity: usize,
        coinbase_data_capacity: usize,
        output_capacity: usize,
    ) -> (Block, u64) {
        let coinbase_data = Vec::with_capacity(coinbase_data_capacity);
        let coinbase_data_bytes = allocation_bytes::<u8>(coinbase_data.capacity());

        let mut inputs = Vec::with_capacity(input_capacity);
        inputs.push(transparent::Input::Coinbase {
            height: Height(1),
            data: coinbase_data,
            sequence: u32::MAX,
        });
        let input_bytes = allocation_bytes::<transparent::Input>(inputs.capacity());

        let mut outputs = Vec::with_capacity(output_capacity);
        outputs.push(transparent::Output::new(
            Amount::zero(),
            transparent::Script::new(&[]),
        ));
        let output_bytes = allocation_bytes::<transparent::Output>(outputs.capacity());

        let transaction = Transaction::V1 {
            inputs,
            outputs,
            lock_time: LockTime::unlocked(),
        };
        let mut transactions = Vec::with_capacity(transaction_capacity);
        transactions.push(Arc::new(transaction));
        let transaction_pointer_bytes =
            allocation_bytes::<Arc<Transaction>>(transactions.capacity());

        let header: Header = zakura_test::vectors::DUMMY_HEADER
            .zcash_deserialize_into()
            .expect("dummy header should deserialize");
        let block = Block {
            header: Arc::new(header),
            transactions,
        };
        let expected = allocation_bytes::<Block>(1)
            + allocation_bytes::<Header>(1)
            + transaction_pointer_bytes
            + allocation_bytes::<Transaction>(1)
            + input_bytes
            + coinbase_data_bytes
            + output_bytes;

        (block, expected)
    }

    let (compact, compact_expected) = block_with_capacities(1, 1, 0, 1);
    let (reserved, reserved_expected) = block_with_capacities(4, 3, 17, 5);

    assert_eq!(compact, reserved);
    assert_eq!(compact.attributed_memory_size_bytes(), compact_expected);
    assert_eq!(reserved.attributed_memory_size_bytes(), reserved_expected);
    assert!(reserved.attributed_memory_size_bytes() > compact.attributed_memory_size_bytes());
}

#[test]
fn blockheader_serialization() {
    let _init_guard = zakura_test::init();

    // Includes the 32-byte nonce and 3-byte equihash length field.
    const BLOCK_HEADER_LENGTH: usize = crate::work::equihash::Solution::INPUT_LENGTH
        + 32
        + 3
        + crate::work::equihash::SOLUTION_SIZE;

    for block in zakura_test::vectors::BLOCKS.iter() {
        // successful deserialization

        let header_bytes = &block[..BLOCK_HEADER_LENGTH];

        let mut header = header_bytes
            .zcash_deserialize_into::<Header>()
            .expect("blockheader test vector should deserialize");

        // successful serialization

        let _serialized_header = header
            .zcash_serialize_to_vec()
            .expect("blockheader test vector should serialize");

        // deserialiation errors

        let header_bytes = [&[255; 4], &header_bytes[4..]].concat();

        let deserialization_err = header_bytes
            .zcash_deserialize_into::<Header>()
            .expect_err("blockheader test vector should fail to deserialize");

        let SerializationError::Parse(err_msg) = deserialization_err else {
            panic!("SerializationError variant should be Parse")
        };

        assert_eq!(err_msg, "high bit was set in version field");

        let header_bytes = [&[0; 4], &header_bytes[4..]].concat();

        let deserialization_err = header_bytes
            .zcash_deserialize_into::<Header>()
            .expect_err("blockheader test vector should fail to deserialize");

        let SerializationError::Parse(err_msg) = deserialization_err else {
            panic!("SerializationError variant should be Parse")
        };

        assert_eq!(err_msg, "version must be at least 4");

        // serialiation errors

        header.version = u32::MAX;

        let serialization_err = header
            .zcash_serialize_to_vec()
            .expect_err("blockheader test vector with modified version should fail to serialize");

        assert_eq!(
            serialization_err.kind(),
            std::io::ErrorKind::Other,
            "error kind should be Other"
        );

        let err_msg = serialization_err
            .into_inner()
            .expect("there should be an inner error");

        assert_eq!(err_msg.to_string(), "high bit was set in version field");
    }
}

#[test]
fn round_trip_blocks() {
    let _init_guard = zakura_test::init();

    // this one has a bad version field, but it is still valid
    zakura_test::vectors::BLOCK_MAINNET_434873_BYTES
        .zcash_deserialize_into::<Block>()
        .expect("bad version block test vector should deserialize");

    // now do a round-trip test on all the block test vectors
    for block_bytes in zakura_test::vectors::BLOCKS.iter() {
        let block = block_bytes
            .zcash_deserialize_into::<Block>()
            .expect("block is structurally valid");

        let round_trip_bytes = block
            .zcash_serialize_to_vec()
            .expect("vec serialization is infallible");

        assert_eq!(&round_trip_bytes[..], *block_bytes);
    }
}

#[test]
fn coinbase_parsing_rejects_above_0x80() {
    let _init_guard = zakura_test::init();

    zakura_test::vectors::BAD_BLOCK_MAINNET_202_BYTES
        .zcash_deserialize_into::<Block>()
        .expect_err("parsing fails");
}

/// Checks that the block commitment field parses without errors.
/// Header sizes are computed from the Equihash solution without encoding the
/// header, so they must match the encoded length on every network.
#[test]
fn header_serialized_size_matches_encoding() {
    let _init_guard = zakura_test::init();

    let mut headers: Vec<Header> = Network::iter()
        .flat_map(|net| {
            net.block_iter()
                .map(|(_, bytes)| {
                    *bytes
                        .zcash_deserialize_into::<Block>()
                        .expect("block test vectors are structurally valid")
                        .header
                })
                .collect::<Vec<_>>()
        })
        .collect();
    let regtest_header = *crate::block::genesis::regtest_genesis_block().header;
    assert!(matches!(regtest_header.solution, Solution::Regtest(_)));
    assert!(headers
        .iter()
        .all(|header| matches!(header.solution, Solution::Common(_))));
    headers.push(regtest_header);

    for header in headers {
        let encoded = header
            .zcash_serialize_to_vec()
            .expect("vec serialization is infallible");
        assert_eq!(header.zcash_serialized_size(), encoded.len());
        assert!(encoded.len() <= crate::block::header::MAX_SERIALIZED_HEADER_BYTES);
        if matches!(header.solution, Solution::Common(_)) {
            assert_eq!(
                encoded.len(),
                crate::block::header::MAX_SERIALIZED_HEADER_BYTES
            );
        }
        assert_eq!(
            header.solution.zcash_serialized_size(),
            encoded.len() - crate::block::header::HEADER_BYTES_BEFORE_SOLUTION,
        );
    }
}

/// For sapling and blossom blocks, also check the final sapling root value.
///
/// TODO: add chain history test vectors?
#[test]
fn block_commitment() {
    let _init_guard = zakura_test::init();

    for net in Network::iter() {
        let sapling_anchors = net.sapling_anchors();

        for (height, block) in net.block_iter() {
            if let FinalSaplingRoot(anchor) = block
                .zcash_deserialize_into::<Block>()
                .expect("block is structurally valid")
                .commitment(&net)
                .expect("unexpected structurally invalid block commitment at {net} {height}")
            {
                let expected_anchor = *sapling_anchors
                    .get(height)
                    .expect("unexpected missing final sapling root test vector");
                assert_eq!(
                    anchor,
                    sapling::tree::Root::try_from(*expected_anchor).unwrap(),
                    "unexpected invalid final sapling root commitment at {net} {height}"
                );
            }
        }
    }
}

#[test]
fn block_limits_multi_tx() {
    let _init_guard = zakura_test::init();

    // Test multiple small transactions to fill a block max size

    // Create a block just below the limit
    let mut block = generate::large_multi_transaction_block();

    // Serialize the block
    let mut data = Vec::new();
    block
        .zcash_serialize(&mut data)
        .expect("block should serialize as we are not limiting generation yet");

    assert!(data.len() <= MAX_BLOCK_BYTES as usize);

    // Deserialize by now is ok as we are lower than the limit
    let block2 = Block::zcash_deserialize_bounded(&mut &data[..])
        .expect("block should deserialize as we are just below limit");
    assert_eq!(block, block2);

    // Add 1 more transaction to the block, limit will be reached
    block = generate::oversized_multi_transaction_block();

    // Serialize will still be fine
    let mut data = Vec::new();
    block
        .zcash_serialize(&mut data)
        .expect("block should serialize as we are not limiting generation yet");

    assert!(data.len() > MAX_BLOCK_BYTES as usize);

    // Untrusted decoding rejects it before parsing
    let mut input = &data[..];
    assert!(matches!(
        Block::zcash_deserialize_bounded(&mut input),
        Err(SerializationError::Parse(
            "block is larger than MAX_BLOCK_BYTES"
        ))
    ));
    assert_eq!(input.len(), data.len(), "nothing should be parsed");

    // The parser itself does not enforce the size limit
    assert_eq!(Block::zcash_deserialize(&data[..]).unwrap(), block);
}

#[test]
fn block_limits_single_tx() {
    let _init_guard = zakura_test::init();

    // Test block limit with a big single transaction

    // Create a block just below the limit
    let mut block = generate::large_single_transaction_block_many_inputs();

    // Serialize the block
    let mut data = Vec::new();
    block
        .zcash_serialize(&mut data)
        .expect("block should serialize as we are not limiting generation yet");

    assert!(data.len() <= MAX_BLOCK_BYTES as usize);

    // Deserialize by now is ok as we are lower than the limit
    Block::zcash_deserialize_bounded(&mut &data[..])
        .expect("block should deserialize as we are just below limit");

    // Add 1 more input to the transaction, limit will be reached
    block = generate::oversized_single_transaction_block_many_inputs();

    let mut data = Vec::new();
    block
        .zcash_serialize(&mut data)
        .expect("block should serialize as we are not limiting generation yet");

    assert!(data.len() > MAX_BLOCK_BYTES as usize);

    // Will fail as block overall size is above limit
    assert!(matches!(
        Block::zcash_deserialize_bounded(&mut &data[..]),
        Err(SerializationError::Parse(
            "block is larger than MAX_BLOCK_BYTES"
        ))
    ));
}

/// Test wrapper for `BlockHeader.time_is_valid_at`.
///
/// Generates a block header, sets its `time` to `block_header_time`, then
/// calls `time_is_valid_at`.
fn node_time_check(
    block_header_time: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<(), BlockTimeError> {
    let (mut header, _header_bytes) = generate::block_header();
    header.time = block_header_time;
    // pass a zero height and hash - they are only used in the returned error
    header.time_is_valid_at(now, &Height(0), &Hash([0; 32]))
}

#[test]
fn time_check_now() {
    let _init_guard = zakura_test::init();

    // These checks are deterministic, because all the times are offset
    // from the current time.
    let now = Utc::now();
    let three_hours_in_the_past = now - Duration::hours(3);
    let two_hours_in_the_future = now + Duration::hours(2);
    let two_hours_and_one_second_in_the_future = now + Duration::hours(2) + Duration::seconds(1);

    node_time_check(now, now).expect("the current time should be valid as a block header time");
    node_time_check(three_hours_in_the_past, now)
        .expect("a past time should be valid as a block header time");
    node_time_check(two_hours_in_the_future, now)
        .expect("2 hours in the future should be valid as a block header time");
    node_time_check(two_hours_and_one_second_in_the_future, now)
        .expect_err("2 hours and 1 second in the future should be invalid as a block header time");

    // Now invert the tests
    // 3 hours in the future should fail
    node_time_check(now, three_hours_in_the_past)
        .expect_err("3 hours in the future should be invalid as a block header time");
    // The past should succeed
    node_time_check(now, two_hours_in_the_future)
        .expect("2 hours in the past should be valid as a block header time");
    node_time_check(now, two_hours_and_one_second_in_the_future)
        .expect("2 hours and 1 second in the past should be valid as a block header time");
}

/// Valid unix epoch timestamps for blocks, in seconds
static BLOCK_HEADER_VALID_TIMESTAMPS: &[i64] = &[
    // These times are currently invalid DateTimes, but they could
    // become valid in future chrono versions
    i64::MIN,
    i64::MIN + 1,
    // These times are valid DateTimes
    (i32::MIN as i64) - 1,
    (i32::MIN as i64),
    (i32::MIN as i64) + 1,
    -1,
    0,
    1,
    LockTime::MIN_TIMESTAMP - 1,
    LockTime::MIN_TIMESTAMP,
    LockTime::MIN_TIMESTAMP + 1,
];

/// Invalid unix epoch timestamps for blocks, in seconds
static BLOCK_HEADER_INVALID_TIMESTAMPS: &[i64] = &[
    (i32::MAX as i64) - 1,
    (i32::MAX as i64),
    (i32::MAX as i64) + 1,
    LockTime::MAX_TIMESTAMP - 1,
    LockTime::MAX_TIMESTAMP,
    LockTime::MAX_TIMESTAMP + 1,
    // These times are currently invalid DateTimes, but they could
    // become valid in future chrono versions
    i64::MAX - 1,
    i64::MAX,
];

#[test]
fn time_check_fixed() {
    let _init_guard = zakura_test::init();

    // These checks are non-deterministic, but the times are all in the
    // distant past or far future. So it's unlikely that the test
    // machine will have a clock that makes these tests fail.
    let now = Utc::now();

    for valid_timestamp in BLOCK_HEADER_VALID_TIMESTAMPS {
        let block_header_time = match Utc.timestamp_opt(*valid_timestamp, 0) {
            LocalResult::Single(time) => time,
            LocalResult::None => {
                // Skip the test if the timestamp is invalid
                continue;
            }
            LocalResult::Ambiguous(_, _) => {
                // Utc doesn't have ambiguous times
                unreachable!();
            }
        };
        node_time_check(block_header_time, now)
            .expect("the time should be valid as a block header time");
        // Invert the check, leading to an invalid time
        node_time_check(now, block_header_time)
            .expect_err("the inverse comparison should be invalid");
    }

    for invalid_timestamp in BLOCK_HEADER_INVALID_TIMESTAMPS {
        let block_header_time = match Utc.timestamp_opt(*invalid_timestamp, 0) {
            LocalResult::Single(time) => time,
            LocalResult::None => {
                // Skip the test if the timestamp is invalid
                continue;
            }
            LocalResult::Ambiguous(_, _) => {
                // Utc doesn't have ambiguous times
                unreachable!();
            }
        };
        node_time_check(block_header_time, now)
            .expect_err("the time should be invalid as a block header time");
        // Invert the check, leading to a valid time
        node_time_check(now, block_header_time).expect("the inverse comparison should be valid");
    }
}

#[test]
fn transaction_hashes_and_auth_data_digests_match_separate_computation_across_parallel_cutoff() {
    let _init_guard = zakura_test::init();

    // Pre-v5 (genesis, Sapling era) and NU5 blocks, so both auth digest branches are covered.
    let blocks: Vec<Block> = [
        zakura_test::vectors::BLOCK_MAINNET_1_BYTES.as_slice(),
        zakura_test::vectors::BLOCK_MAINNET_419201_BYTES.as_slice(),
        zakura_test::vectors::BLOCK_MAINNET_1687107_BYTES.as_slice(),
    ]
    .into_iter()
    .map(|bytes| {
        bytes
            .zcash_deserialize_into()
            .expect("block fixture deserializes")
    })
    .collect();
    let mut transactions: Vec<_> = blocks
        .iter()
        .flat_map(|block| block.transactions.iter().cloned())
        .collect();
    assert!(
        transactions.iter().any(|tx| tx.version() >= 5),
        "fixtures include v5 transactions"
    );

    let orchard_bundle = transactions
        .iter()
        .find_map(|tx| tx.orchard_shielded_data().cloned())
        .expect("the NU5 fixture contains an Orchard bundle");
    let v6_transactions: Vec<_> = [(1, 0), (0, 1), (1, 1)]
        .into_iter()
        .map(|(orchard_actions, ironwood_actions)| {
            let mut transaction =
                fake_v6_with_orchard_and_ironwood_actions(Nu6_3, orchard_actions, ironwood_actions);
            let Transaction::V6 {
                orchard_shielded_data,
                ironwood_shielded_data,
                ..
            } = Arc::make_mut(&mut transaction)
            else {
                unreachable!("the V6 fixture helper returns a V6 transaction");
            };
            // Use fixed vector bytes in each populated slot so the fixture is deterministic.
            if orchard_shielded_data.is_some() {
                *orchard_shielded_data = Some(Box::new(orchard_bundle.clone()));
            }
            if ironwood_shielded_data.is_some() {
                *ironwood_shielded_data = Some(orchard_bundle.clone());
            }
            transaction
        })
        .collect();
    transactions.extend(v6_transactions.iter().cloned());
    let mixes = [
        ("Orchard-only V6", &v6_transactions[0..1]),
        ("Ironwood-only V6", &v6_transactions[1..2]),
        ("both pools V6", &v6_transactions[2..3]),
        ("mixed V6", v6_transactions.as_slice()),
        ("mixed versions", transactions.as_slice()),
    ];

    for threads in [1, 4] {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .build()
            .expect("the test thread pool starts");

        for (mix, transactions) in mixes {
            for count in [1, 63, 64, 65, 129] {
                let mut block = blocks[0].clone();
                block.transactions = transactions.iter().cycle().take(count).cloned().collect();

                let hashes = pool.install(|| block.transaction_hashes());
                let auth = pool.install(|| block.auth_data_digests());

                let expected_hashes: Vec<_> = block.transactions().map(|tx| tx.hash()).collect();
                let expected_auth: Vec<_> =
                    block.transactions().map(|tx| tx.auth_digest()).collect();
                let expected_ids: Vec<_> = block.transactions().map(|tx| tx.unmined_id()).collect();
                let context = format!("{mix}: {count} transactions with {threads} workers");

                assert_eq!(hashes.as_ref(), expected_hashes, "{context}");
                assert_eq!(auth.digests, expected_auth, "{context}");
                assert_eq!(
                    auth.unmined_ids(&hashes).collect::<Vec<_>>(),
                    expected_ids,
                    "{context}"
                );
                assert_eq!(auth.root, block.auth_data_root(), "{context}");
            }
        }
    }
}

#[test]
#[should_panic(expected = "come from the same block")]
fn unmined_ids_reject_hashes_from_a_different_block() {
    let block: Block = zakura_test::vectors::BLOCK_MAINNET_1687107_BYTES
        .zcash_deserialize_into()
        .expect("block fixture deserializes");
    let auth = block.auth_data_digests();
    let fewer_hashes = &block.transaction_hashes()[1..];

    let _ = auth.unmined_ids(fewer_hashes).count();
}

#[test]
fn large_few_tx_block_exceeds_byte_cutoff_and_matches_serialized_size() {
    let _init_guard = zakura_test::init();

    let mut block: Block = zakura_test::vectors::BLOCK_MAINNET_1_BYTES
        .zcash_deserialize_into()
        .expect("block fixture deserializes");
    let padded_script = crate::transparent::Script::new(&vec![0x6a; 20_000]);
    let make_v7 = |tag: u8| {
        Arc::new(Transaction::V7 {
            network_upgrade: Nu8,
            inputs: vec![crate::transparent::Input::PrevOut {
                outpoint: crate::transparent::OutPoint {
                    hash: crate::transaction::Hash([tag; 32]),
                    index: 0,
                },
                unlock_script: crate::transparent::Script::new(&[]),
                sequence: u32::MAX,
            }],
            outputs: vec![crate::transparent::Output {
                value: crate::amount::Amount::try_from(10_000).expect("valid"),
                lock_script: padded_script.clone(),
            }],
            lock_time: crate::transaction::LockTime::unlocked(),
            expiry_height: Height(1_000),
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
            v7_fields: Box::new(crate::transaction::v7::V7Fields {
                value_deltas: crate::transaction::v7::ValueDeltas {
                    transparent: 10_000i64.try_into().expect("valid"),
                    fee: (-10_000i64).try_into().expect("valid"),
                    ..Default::default()
                },
                coinbase: None,
                pq_inputs: Vec::new(),
                pq_outputs: Vec::new(),
                ..Default::default()
            }),
        })
    };

    // 19 transactions (< 64 count cutoff) with > 256 KiB of output scripts.
    block.transactions.extend((1u8..=18).map(make_v7));
    assert!(block.transactions.len() < crate::block::PARALLEL_TRANSACTION_HASHES_MIN);
    assert!(
        block.exceeds_parallel_byte_threshold(),
        "18 padded transactions must cross the byte-based parallel cutoff"
    );

    let encoded = block.zcash_serialize_to_vec().expect("block serializes");
    assert_eq!(block.zcash_serialized_size(), encoded.len());

    let serial_pool = rayon::ThreadPoolBuilder::new()
        .num_threads(1)
        .build()
        .expect("1-thread pool starts");
    let parallel_pool = rayon::ThreadPoolBuilder::new()
        .num_threads(4)
        .build()
        .expect("4-thread pool starts");

    assert_eq!(
        parallel_pool.install(|| block.transaction_hashes()),
        serial_pool.install(|| block.transaction_hashes()),
    );
    let par_auth = parallel_pool.install(|| block.auth_data_digests());
    let ser_auth = serial_pool.install(|| block.auth_data_digests());
    assert_eq!(par_auth.digests, ser_auth.digests);
    assert_eq!(par_auth.root, ser_auth.root);
}

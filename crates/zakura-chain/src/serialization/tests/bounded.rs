//! Check that decoders reject counts that cannot fit in the supplied bytes.
//!
//! These tests cover collections inside other values, limits on nested reads,
//! and buffer growth. Complete block fixtures must still decode to the same
//! values as before, leaving any bytes after the block unread.

use std::{io::Read, sync::Arc};

use crate::{
    block::{Block, CountedHeader, Hash, MAX_BLOCK_BYTES},
    parameters::Network,
    primitives::{Groth16Proof, Halo2Proof},
    serialization::{
        zcash_deserialize_bytes_external_count, CompactSizeMessage, SerializationError,
        TrustedPreallocate, ZcashDeserialize, ZcashReader, ZcashSerialize,
    },
    transaction::Transaction,
    transparent::Script,
    work::equihash::Solution,
};

fn block_for_network(network: &Network) -> Block {
    let mut block =
        Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_1_BYTES[..]).unwrap();
    Arc::make_mut(&mut block.header).solution = Solution::for_proposal_for_network(network);
    block
}

#[test]
fn header_minimum_allows_every_supported_network() {
    assert_eq!(CountedHeader::min_serialized_size(), 178);
    for network in [
        Network::Mainnet,
        Network::new_default_testnet(),
        Network::new_regtest(Default::default()),
    ] {
        let block = block_for_network(&network);
        let header = CountedHeader {
            header: block.header.clone(),
        };
        let encoded = header.zcash_serialize_to_vec().unwrap();
        assert!(encoded.len() >= 178);
        let mut bytes = encoded.as_slice();
        let headers = ZcashReader::from_slice(&mut bytes)
            .read_external_count::<Arc<CountedHeader>>(1)
            .unwrap();
        assert_eq!(*headers[0], header);
        assert!(bytes.is_empty());
        let encoded = block.zcash_serialize_to_vec().unwrap();
        assert_eq!(
            Block::zcash_deserialize_from_slice(&mut encoded.as_slice()).unwrap(),
            block
        );
    }
    let mut bytes = &[0; 177][..];
    assert!(matches!(
        ZcashReader::from_slice(&mut bytes).read_external_count::<CountedHeader>(1),
        Err(SerializationError::Parse("Vector exceeds available input"))
    ));
    assert_eq!(bytes.len(), 177);
}

#[test]
fn counted_collections_reject_missing_input_before_decoding_elements() {
    // These bytes would decode as valid hashes if the count were satisfiable.
    for remaining in [0, 1, 31, 32, 63] {
        let data = vec![0; remaining];
        let mut bytes = data.as_slice();
        let mut reader = ZcashReader::from_slice(&mut bytes);
        let (result, allocated) =
            zakura_test::allocations::measure(|| reader.read_external_count::<Hash>(2));
        assert!(matches!(
            result,
            Err(SerializationError::Parse("Vector exceeds available input"))
        ));
        assert_eq!(allocated.peak_live_bytes, 0);
        assert_eq!(reader.remaining_bytes(), Some(remaining));
    }

    let mut bytes = &[0; 64][..];
    let hashes = ZcashReader::from_slice(&mut bytes)
        .read_external_count::<Hash>(2)
        .unwrap();
    assert_eq!(hashes, [Hash([0; 32]); 2]);
    assert!(bytes.is_empty());
}

#[test]
fn nested_byte_strings_reject_counts_larger_than_the_input() {
    let mut data = CompactSizeMessage::try_from(5_000)
        .unwrap()
        .zcash_serialize_to_vec()
        .unwrap();
    data.extend([0; 4]);
    for result in [
        Script::zcash_deserialize_from_slice(&mut data.as_slice()).map(|_| ()),
        Halo2Proof::zcash_deserialize_from_slice(&mut data.as_slice()).map(|_| ()),
        String::zcash_deserialize_from_slice(&mut data.as_slice()).map(|_| ()),
    ] {
        assert!(matches!(
            result,
            Err(SerializationError::Parse(
                "Byte vector exceeds available input"
            ))
        ));
    }
}

#[test]
fn external_proof_arrays_use_their_own_encoded_element_size() {
    // V5 proofs are stored separately from their spend/output prefixes.
    let minimum = usize::try_from(Groth16Proof::min_serialized_size()).unwrap();
    let bytes = vec![0; minimum];
    assert!(ZcashReader::from_slice(&mut bytes.as_slice())
        .read_external_count::<Groth16Proof>(1)
        .is_ok());
    assert!(matches!(
        ZcashReader::from_slice(&mut &bytes[..minimum - 1]).read_external_count::<Groth16Proof>(1),
        Err(SerializationError::Parse("Vector exceeds available input"))
    ));
}

#[test]
fn slice_and_stream_decoding_agree_at_chunk_boundaries() {
    for count in [0, 1, 1_023, 1_024, 1_025, 2_047, 2_048, 2_049, 4_097] {
        let data = vec![7; count];
        let bounded = ZcashReader::from_slice(&mut data.as_slice())
            .read_bytes(count)
            .unwrap();
        let streamed = zcash_deserialize_bytes_external_count(count, data.as_slice()).unwrap();
        assert_eq!(bounded, data);
        assert_eq!(streamed, data);
    }
}

#[test]
fn bounded_transaction_minimum_is_a_codec_bound() {
    // An empty V1 transaction is structurally decodable, even though consensus
    // requires inputs/outputs. A consensus-valid minimum would reject it here.
    let mut bytes = &[1, 0, 0, 0, 0, 0, 0, 0, 0, 0][..];
    let txs = ZcashReader::from_slice(&mut bytes)
        .read_external_count::<Transaction>(1)
        .unwrap();
    assert_eq!(txs.len(), 1);
    assert!(bytes.is_empty());
    assert_eq!(txs[0].zcash_serialize_to_vec().unwrap().len(), 10);
}

#[test]
fn bounded_blocks_match_streaming_fixtures_and_preserve_trailing_input() {
    for &encoded in zakura_test::vectors::BLOCKS.iter() {
        let expected = Block::zcash_deserialize(encoded).unwrap();
        let mut with_trailing = encoded.to_vec();
        with_trailing.extend([0x12, 0x34]);
        let mut bytes = with_trailing.as_slice();
        let actual = Block::zcash_deserialize_from_slice(&mut bytes).unwrap();
        assert_eq!(actual, expected);
        assert_eq!(bytes, [0x12, 0x34]);

        let mut chunks: Vec<_> = encoded.chunks(4093).collect();
        chunks.extend([&[][..], &[0x12][..], &[], &[0x34], &[]]);
        let (actual, trailing) = Block::zcash_deserialize_bounded_from_slices(&chunks).unwrap();
        assert_eq!(actual, expected);
        assert_eq!(trailing, 2);
    }
}

#[test]
fn bounded_block_slices_enforce_input_and_block_limits() {
    let raw = &zakura_test::vectors::BLOCK_MAINNET_1_BYTES;
    let truncated: Vec<_> = raw[..raw.len() - 1].chunks(1).collect();
    assert!(Block::zcash_deserialize_bounded_from_slices(&truncated).is_err());

    let block = Block::zcash_deserialize_bounded(&mut raw.as_slice()).unwrap();
    let header = block.header.zcash_serialize_to_vec().unwrap();
    let bad_count = [&header[..], &[0xfd], &[0xe8, 0x03], &[]];
    assert!(matches!(
        Block::zcash_deserialize_bounded_from_slices(&bad_count),
        Err(SerializationError::Parse("Vector exceeds available input"))
    ));

    let chunk = [0u8; 4096];
    let oversized =
        vec![chunk.as_slice(); usize::try_from(MAX_BLOCK_BYTES).unwrap() / chunk.len() + 1];
    assert!(matches!(
        Block::zcash_deserialize_bounded_from_slices(&oversized),
        Err(SerializationError::Parse(
            "block is larger than MAX_BLOCK_BYTES"
        ))
    ));
}

#[test]
fn external_decoders_work_for_stream_and_slice_input() {
    #[derive(Debug)]
    struct ExternalByte(u8);

    impl ZcashDeserialize for ExternalByte {
        fn zcash_deserialize_from<R: Read>(
            reader: &mut ZcashReader<R>,
        ) -> Result<Self, SerializationError> {
            let mut byte = [0];
            reader.read_exact(&mut byte)?;
            Ok(Self(byte[0]))
        }
    }

    impl TrustedPreallocate for ExternalByte {
        fn max_allocation() -> u64 {
            10
        }

        fn min_serialized_size() -> u64 {
            1
        }
    }

    let streamed = Vec::<ExternalByte>::zcash_deserialize(&[1, 7][..]).unwrap();
    assert_eq!(streamed[0].0, 7);
    let sliced = Vec::<ExternalByte>::zcash_deserialize_from_slice(&mut &[1, 7][..]).unwrap();
    assert_eq!(sliced[0].0, 7);
    // Slice input knows its length, so a count the bytes cannot hold is rejected.
    assert!(Vec::<ExternalByte>::zcash_deserialize_from_slice(&mut &[2, 7][..]).is_err());
}

#[test]
fn bounded_collection_growth_never_requests_more_than_the_declared_count() {
    for count in [1_023, 1_024, 1_025, 2_047, 2_048, 2_049] {
        let encoded = vec![0; count * 192];
        let (proofs, allocations) = zakura_test::allocations::measure(|| {
            ZcashReader::from_slice(&mut encoded.as_slice())
                .read_external_count::<Groth16Proof>(count)
                .unwrap()
        });
        assert_eq!(proofs.len(), count);
        assert!(
            allocations.largest_request <= count * std::mem::size_of::<Groth16Proof>(),
            "count {count}: {allocations:?}"
        );
    }
}

#[test]
fn untrusted_blocks_and_transactions_over_the_size_limit_are_rejected_before_parsing() {
    let max = usize::try_from(MAX_BLOCK_BYTES).unwrap();
    let data = vec![0; max + 1];

    let mut input = data.as_slice();
    assert!(matches!(
        Block::zcash_deserialize_bounded(&mut input),
        Err(SerializationError::Parse(
            "block is larger than MAX_BLOCK_BYTES"
        ))
    ));
    assert_eq!(input.len(), data.len());

    let mut input = data.as_slice();
    assert!(matches!(
        Transaction::zcash_deserialize_bounded(&mut input),
        Err(SerializationError::Parse(
            "transaction is larger than MAX_BLOCK_BYTES"
        ))
    ));
    assert_eq!(input.len(), data.len());

    // At the limit, the size check passes and the parser decides.
    for result in [
        Block::zcash_deserialize_bounded(&mut &data[..max]).map(|_| ()),
        Transaction::zcash_deserialize_bounded(&mut &data[..max]).map(|_| ()),
    ] {
        assert!(!matches!(
            result,
            Err(SerializationError::Parse(
                "block is larger than MAX_BLOCK_BYTES"
                    | "transaction is larger than MAX_BLOCK_BYTES"
            ))
        ));
    }

    // Unread bytes after the value are left for the caller, as with
    // `zcash_deserialize_from_slice`.
    let mut data = zakura_test::vectors::DUMMY_TX1.to_vec();
    data.extend([1, 2, 3]);
    let mut input = data.as_slice();
    Transaction::zcash_deserialize_bounded(&mut input).unwrap();
    assert_eq!(input, [1, 2, 3]);
}

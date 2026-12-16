//! The coinbase accessors of v7 transactions.

use std::sync::Arc;

use crate::{
    block::{self, Block, Header},
    serialization::ZcashSerialize,
    transaction::Transaction,
    transparent,
};

use super::{
    super::codec::SIGHASH_INFO_V0, compact_size, decode, drop_input, encode, is_null_prevout,
    rejection::coinbase_payload, transparent_effects, transparent_envelope, usize_to_u64, Envelope,
};

/// The encoding of the null previous output.
pub(super) fn null_outpoint() -> [u8; 36] {
    transparent::OutPoint::NULL
        .zcash_serialize_to_vec()
        .expect("an outpoint serializes to a vector")
        .try_into()
        .expect("an outpoint encodes in 36 bytes")
}

/// A v7 coinbase transaction at `height` with a transparent output: its effects are the
/// transparent bundle, then the coinbase bundle.
pub(super) fn v7_coinbase_envelope(height: u32) -> Envelope {
    let mut envelope = Envelope::empty();
    let mut outputs_only = transparent_effects(null_outpoint(), 0);
    drop_input(&mut outputs_only);
    envelope.effects.push((0, 0, outputs_only));
    envelope
        .effects
        .push((1, 0, coinbase_payload(height, 10, &[], b"miner", &[], None)));
    envelope
}

fn v7_coinbase(height: u32) -> Transaction {
    decode(&v7_coinbase_envelope(height).encode()).expect("a valid v7 coinbase transaction")
}

#[test]
fn v7_coinbase_bundle_makes_a_coinbase_transaction() {
    let _init_guard = zakura_test::init();

    let tx = v7_coinbase(1234);
    assert!(tx.is_coinbase());
    assert!(!tx.is_valid_non_coinbase());
    assert_eq!(tx.coinbase_height(), Some(block::Height(1234)));
    let coinbase = tx.v7_coinbase().expect("the coinbase bundle");
    assert_eq!(coinbase.coinbase_data(), b"miner");
    assert!(tx.inputs().is_empty());
}

/// A null previous output does not make a v7 transaction a coinbase transaction: the
/// decoder rejects it, whatever its scriptSig, and the nearest valid previous outputs
/// decode as spends.
#[test]
fn v7_null_prevout_is_not_a_coinbase_input() {
    let _init_guard = zakura_test::init();

    // A scriptSig that encodes a coinbase height, which earlier versions read from a
    // coinbase input, and one that does not.
    for script_sig in [&[0x51][..], &[0x01, 0x02]] {
        let mut envelope = transparent_envelope(null_outpoint());
        let mut auth = SIGHASH_INFO_V0.to_vec();
        auth.extend(compact_size(usize_to_u64(script_sig.len())));
        auth.extend_from_slice(script_sig);
        *envelope.auth_mut(0) = auth;
        assert!(
            is_null_prevout(&decode(&envelope.encode())),
            "scriptSig {script_sig:?}"
        );
    }

    // The null previous output with one bit of its index or its hash changed.
    let mut index = null_outpoint();
    index[35] ^= 0x80;
    let mut hash = null_outpoint();
    hash[0] ^= 1;
    for outpoint in [index, hash] {
        let bytes = transparent_envelope(outpoint).encode();
        let tx = decode(&bytes).expect("a non-null previous output decodes");
        assert_eq!(encode(&tx), bytes);
        let [input] = tx.inputs() else {
            panic!("one input");
        };
        assert!(matches!(input, transparent::Input::PrevOut { .. }));
        assert!(!tx.is_coinbase());
        assert!(tx.is_valid_non_coinbase());
        assert_eq!(tx.coinbase_height(), None);
        assert_eq!(tx.v7_coinbase(), None);
    }
}

#[test]
fn block_coinbase_height_reads_the_v7_coinbase_bundle() {
    let _init_guard = zakura_test::init();

    let header: Header = crate::serialization::ZcashDeserializeInto::zcash_deserialize_into(
        &zakura_test::vectors::DUMMY_HEADER[..],
    )
    .expect("the dummy header decodes");
    let block = Block {
        header: Arc::new(header),
        transactions: vec![Arc::new(v7_coinbase(77))],
    };
    assert_eq!(block.coinbase_height(), Some(block::Height(77)));
}

#[test]
fn pre_v7_coinbase_height_is_unchanged() {
    let _init_guard = zakura_test::init();

    for (height, bytes) in zakura_test::vectors::MAINNET_BLOCKS.iter().take(20) {
        let block: Block =
            crate::serialization::ZcashDeserializeInto::zcash_deserialize_into(&bytes[..])
                .expect("test blocks decode");
        let coinbase = &block.transactions[0];
        assert_eq!(coinbase.coinbase_height(), Some(block::Height(*height)));
        assert_eq!(block.coinbase_height(), Some(block::Height(*height)));
        assert_eq!(
            block.transactions[1..]
                .iter()
                .find_map(|tx| tx.coinbase_height()),
            None
        );
    }
}

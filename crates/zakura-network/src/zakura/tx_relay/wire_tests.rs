//! The message suite for `tx-relay`'s wire.

use proptest::prelude::*;
use zakura_chain::{
    amount::{Amount, NonNegative, MAX_MONEY},
    transaction::{AuthDigest, Hash, UnminedTxId, WtxId},
};

use super::wire::{
    TxRelayMessage, MAX_HAVE_ENTRIES, MAX_TX_BYTES, TX_RELAY_SERVICE_STREAMS, TX_RELAY_STREAMS,
    TX_RELAY_V2_STREAMS,
};
use crate::zakura::{
    wire_codec::{
        message_suite::{message_suite, MessageSample, Violation},
        WireError, WireMessage,
    },
    Frame, MessageRule, Stream,
};

/// A transaction before v5, named by its mined id alone.
fn legacy(n: u8) -> UnminedTxId {
    UnminedTxId::from_legacy_id(Hash([n; 32]))
}

/// A v5 transaction, named by its mined id and authorizing-data digest.
fn witnessed(n: u8) -> UnminedTxId {
    UnminedTxId::from(WtxId {
        id: Hash([n; 32]),
        auth_digest: AuthDigest([n.wrapping_add(1); 32]),
    })
}

fn frame(message_type: u16, payload: Vec<u8>) -> Frame {
    Frame {
        message_type,
        flags: 0,
        payload,
    }
}

/// A fee of `zatoshis`.
fn fee(zatoshis: u64) -> Amount<NonNegative> {
    Amount::try_from(zatoshis).expect("a test fee is within MAX_MONEY")
}

/// The largest fee: all the money there is.
fn max_fee() -> Amount<NonNegative> {
    Amount::try_from(MAX_MONEY).expect("MAX_MONEY is a valid amount")
}

fn any_fee() -> impl Strategy<Value = Amount<NonNegative>> {
    // `MAX_MONEY` is positive, so it fits a `u64`.
    (0..=MAX_MONEY as u64).prop_map(fee)
}

fn any_id() -> impl Strategy<Value = UnminedTxId> {
    prop_oneof![
        any::<[u8; 32]>().prop_map(|id| UnminedTxId::from_legacy_id(Hash(id))),
        (any::<[u8; 32]>(), any::<[u8; 32]>())
            .prop_filter("the legacy placeholder", |(_, digest)| *digest
                != [0xFF; 32])
            .prop_map(|(id, digest)| UnminedTxId::from(WtxId {
                id: Hash(id),
                auth_digest: AuthDigest(digest),
            })),
    ]
}

impl MessageSample for TxRelayMessage {
    fn samples() -> Vec<Self> {
        // A `u32` limit always fits a `usize` on the platforms the node runs
        // on.
        let largest = MAX_TX_BYTES as usize;
        vec![
            Self::Hello {
                serves: 1,
                max_tx_bytes: MAX_TX_BYTES,
            },
            Self::Have(vec![(legacy(1), 300)]),
            Self::Have(
                (0..MAX_HAVE_ENTRIES)
                    .map(|n| (witnessed(u8::try_from(n % 250).unwrap()), 1_000))
                    .collect(),
            ),
            Self::HaveFees(vec![(legacy(1), 300, fee(0))]),
            Self::HaveFees(
                (0..MAX_HAVE_ENTRIES)
                    .map(|n| (witnessed(u8::try_from(n % 250).unwrap()), 1_000, max_fee()))
                    .collect(),
            ),
            Self::GetTxs(legacy(2)),
            Self::GetTxs(witnessed(3)),
            Self::Tx {
                id: witnessed(4),
                body: vec![7],
            },
            Self::Tx {
                id: legacy(5),
                body: vec![9; largest],
            },
            Self::NotFound(witnessed(6)),
        ]
    }

    fn arbitrary_valid() -> BoxedStrategy<Self> {
        prop_oneof![
            (any::<u16>(), any::<u32>()).prop_map(|(serves, max_tx_bytes)| Self::Hello {
                serves,
                max_tx_bytes
            }),
            prop::collection::vec((any_id(), any::<u32>()), 1..8).prop_map(Self::Have),
            prop::collection::vec((any_id(), any::<u32>(), any_fee()), 1..8)
                .prop_map(Self::HaveFees),
            any_id().prop_map(Self::GetTxs),
            (any_id(), prop::collection::vec(any::<u8>(), 1..64))
                .prop_map(|(id, body)| Self::Tx { id, body }),
            any_id().prop_map(Self::NotFound),
        ]
        .boxed()
    }

    fn violations() -> Vec<Violation<Self>> {
        let have_fees = Self::HaveFees(vec![(legacy(1), 1, fee(0))]).message_type();
        vec![
            Violation {
                // A zero count, padded to the row's minimum length.
                name: "have with no ids",
                frame: frame(Self::Have(vec![(legacy(1), 1)]).message_type(), {
                    let mut payload = vec![0];
                    payload.extend_from_slice(&[0; 68]);
                    payload
                }),
                rejected_by: |error| matches!(error, WireError::CountOutOfRange { count: 0, .. }),
            },
            Violation {
                name: "have-fees with no ids",
                frame: frame(have_fees, {
                    let mut payload = vec![0];
                    payload.extend_from_slice(&[0; 76]);
                    payload
                }),
                rejected_by: |error| matches!(error, WireError::CountOutOfRange { count: 0, .. }),
            },
            Violation {
                // One entry whose fee is one zatoshi more than all the money.
                name: "have-fees with a fee past MAX_MONEY",
                frame: frame(have_fees, {
                    let mut payload = vec![1];
                    payload.extend_from_slice(&[0; 68]);
                    // `MAX_MONEY` is positive, so it fits a `u64`.
                    payload.extend_from_slice(&(MAX_MONEY as u64 + 1).to_le_bytes());
                    payload
                }),
                rejected_by: |error| matches!(error, WireError::OutOfRange("transaction fee")),
            },
        ]
    }

    fn opaque_types() -> &'static [u16] {
        // Any body length within the row decodes: the pool, not the codec,
        // checks the body.
        &[4]
    }
}

message_suite!(message_family, TxRelayMessage);

/// Version 1 carries every row but `HaveFees`, and version 2 every row but
/// `Have`, so between them they carry the family.
#[test]
fn each_version_carries_the_family_but_the_other_announcement() {
    let rows = |layout: &[Stream]| {
        let mut rows: Vec<MessageRule> = layout
            .iter()
            .flat_map(|stream| stream.messages.expect("both layouts declare tables"))
            .copied()
            .collect();
        rows.sort_by_key(|rule| rule.message_type);
        rows
    };
    let family_but = |name: &str| {
        let mut rows: Vec<MessageRule> = TxRelayMessage::RULES
            .iter()
            .filter(|rule| rule.name != name)
            .copied()
            .collect();
        rows.sort_by_key(|rule| rule.message_type);
        rows
    };
    assert_eq!(rows(&TX_RELAY_STREAMS), family_but("have-fees"));
    assert_eq!(rows(&TX_RELAY_V2_STREAMS), family_but("have"));
}

#[test]
fn every_message_names_its_stream() {
    for message in TxRelayMessage::samples() {
        let kind = message.stream_kind();
        assert!(
            TX_RELAY_SERVICE_STREAMS
                .iter()
                .filter(|stream| stream.kind == kind)
                .any(|stream| stream
                    .messages
                    .unwrap()
                    .iter()
                    .any(|rule| rule.message_type == message.message_type())),
            "each message rides its kind's stream in some version"
        );
    }
}

/// A served body is serialized straight into its frame, and that frame is
/// the one `encode_frame` makes of the same `Tx`.
#[test]
fn a_served_frame_is_the_encoded_tx() {
    use zakura_chain::{parameters::Network, serialization::ZcashSerialize};

    for tx in Network::Mainnet.unmined_transactions_in_blocks(..).take(20) {
        let id = tx.transaction.id();
        let body = tx
            .transaction
            .transaction()
            .zcash_serialize_to_vec()
            .expect("vector transactions serialize");
        let encoded = crate::zakura::wire_codec::encode_frame(&TxRelayMessage::Tx { id, body })
            .expect("a vector transaction fits the row");
        let frame = super::wire::tx_frame(id, &tx.transaction).expect("a vector transaction fits");
        // The buffer holds no spare capacity beyond the frame.
        assert_eq!(frame.payload.capacity(), frame.payload.len());
        assert_eq!(Some(frame), Some(encoded));
    }
}

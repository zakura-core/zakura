//! The message suite for `tx-relay`'s wire.

use proptest::prelude::*;
use zakura_chain::{
    amount::{Amount, NonNegative, MAX_MONEY},
    transaction::{AuthDigest, Hash, UnminedTxId, WtxId},
};

use super::wire::{TxRelayMessage, MAX_HAVE_ENTRIES, MAX_TX_BYTES, TX_RELAY_STREAMS};
use crate::zakura::{
    wire_codec::{
        decode_frame, encode_frame,
        message_suite::{check_layout_carries_family, message_suite, MessageSample, Violation},
        WireError, WireMessage,
    },
    Frame,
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
            Self::Have(vec![(legacy(1), 300, Amount::zero())]),
            Self::Have(
                (0..MAX_HAVE_ENTRIES)
                    .map(|n| {
                        (
                            witnessed(u8::try_from(n % 250).unwrap()),
                            1_000,
                            Amount::new(MAX_MONEY),
                        )
                    })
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
            Self::HaveCredit(1),
            Self::HaveCredit(u32::MAX),
        ]
    }

    fn arbitrary_valid() -> BoxedStrategy<Self> {
        prop_oneof![
            (any::<u16>(), any::<u32>()).prop_map(|(serves, max_tx_bytes)| Self::Hello {
                serves,
                max_tx_bytes
            }),
            prop::collection::vec((any_id(), any::<u32>(), any::<Amount<NonNegative>>()), 1..8)
                .prop_map(Self::Have),
            any_id().prop_map(Self::GetTxs),
            (any_id(), prop::collection::vec(any::<u8>(), 1..64))
                .prop_map(|(id, body)| Self::Tx { id, body }),
            any_id().prop_map(Self::NotFound),
            (1..=u32::MAX).prop_map(Self::HaveCredit),
        ]
        .boxed()
    }

    fn violations() -> Vec<Violation<Self>> {
        let have = Self::Have(vec![(legacy(1), 1, Amount::zero())]).message_type();
        vec![
            Violation {
                // A zero count, padded to the row's minimum length.
                name: "have with no ids",
                frame: frame(have, {
                    let mut payload = vec![0];
                    payload.extend_from_slice(&[0; 76]);
                    payload
                }),
                rejected_by: |error| matches!(error, WireError::CountOutOfRange { count: 0, .. }),
            },
            Violation {
                name: "have credit of zero",
                frame: frame(Self::HaveCredit(1).message_type(), vec![0; 4]),
                rejected_by: |error| matches!(error, WireError::OutOfRange("have credit")),
            },
            Violation {
                // One entry whose fee is one zatoshi more than all the money.
                name: "have with a fee past MAX_MONEY",
                frame: frame(have, {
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

#[test]
fn the_layout_carries_exactly_the_family_rows() {
    check_layout_carries_family::<TxRelayMessage>(&TX_RELAY_STREAMS);
}

#[test]
fn every_message_names_its_stream() {
    for message in TxRelayMessage::samples() {
        let kind = message.stream_kind();
        let stream = TX_RELAY_STREAMS
            .iter()
            .find(|stream| stream.kind == kind)
            .expect("each message has a stream");
        assert!(stream
            .messages
            .unwrap()
            .iter()
            .any(|rule| rule.message_type == message.message_type()));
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

/// A received `Tx` keeps its frame's payload as its body, so decoding a
/// body allocates no second copy of it. Every message decodes to what it
/// encoded.
#[test]
fn a_received_tx_body_is_its_frame_payload() {
    for message in TxRelayMessage::samples() {
        let frame = encode_frame(&message).expect("each sample fits its row");
        let payload = frame.payload.as_ptr();
        let received = TxRelayMessage::decode_received(frame).expect("each sample decodes");
        if let TxRelayMessage::Tx { body, .. } = &received {
            assert_eq!(body.as_ptr(), payload, "the body is the frame's buffer");
        }
        assert_eq!(received, message);
    }
}

/// A `Tx` frame at each edge of its row decodes as `decode_frame` decodes
/// it, with or without reserved flags.
#[test]
fn a_received_tx_at_its_row_edges_decodes_as_decode_frame_does() {
    let tx = TxRelayMessage::Tx {
        id: witnessed(1),
        body: vec![1],
    }
    .message_type();
    // A `u32` limit always fits a `usize` on the platforms the node runs on.
    let largest = 64 + MAX_TX_BYTES as usize;
    for len in [0, 63, 64, 65, largest, largest + 1] {
        for flags in [0, 1] {
            let frame = Frame {
                message_type: tx,
                flags,
                payload: vec![7; len],
            };
            let expected = decode_frame::<TxRelayMessage>(&frame).ok();
            assert_eq!(
                TxRelayMessage::decode_received(frame).ok(),
                expected,
                "payload of {len} bytes, flags {flags}"
            );
        }
    }
}

proptest! {
    /// Any frame decodes to the message `decode_frame` finds in it, or to
    /// no message when `decode_frame` rejects it.
    #[test]
    fn a_received_frame_decodes_as_decode_frame_does(
        message_type in 0u16..=6,
        flags in prop_oneof![Just(0u16), any::<u16>()],
        payload in prop::collection::vec(any::<u8>(), 0..160),
    ) {
        let frame = Frame { message_type, flags, payload };
        let expected = decode_frame::<TxRelayMessage>(&frame).ok();
        prop_assert_eq!(TxRelayMessage::decode_received(frame).ok(), expected);
    }
}

#[test]
fn discovery_and_both_streams_identify_credit_aware_relay() {
    assert_eq!(super::tx_relay_service_id().as_str(), "txrelay3");
    for stream in TX_RELAY_STREAMS {
        assert_eq!(stream.version, 3);
        assert_eq!(stream.capability, 1 << 18);
    }
}

//! BPv1 wire format, message tables, `WireMessage` codecs, and shared FIFO
//! stream writer (decision-6, decision-7, decision-13, decision-14).
//!
//! BPv1 carries seven messages across two persistent ordered streams at stream
//! version 3, under one capability bit (`ZAKURA_CAP_BPV1 = 1 << 15`):
//! - Control stream (`BPV1_CONTROL_KIND = 11`): `Want`, `StripeDone`, `BlockDone`
//! - Data stream (`BPV1_DATA_KIND = 12`): `HeaderMeta`, `Part`, `Have`, `WantEnd`

use std::{collections::VecDeque, time::Duration};

use zakura_chain::block;
use zakura_quic::NodeId;

use super::{
    commitment::CoinbaseBinding,
    compact::{Compact, MAX_BYTES, MODE},
    interest::{Interest, InterestOp},
    profile::{
        Coding, CODING_BYTES, W2_MAX_COINBASE_BYTES, W2_MAX_COMMITMENT_PATH_DEPTH,
        W2_MAX_HAVE_INDICES, W2_MAX_HEADER_BYTES, W2_MAX_N, W2_MAX_PROOF_DEPTH, W2_MAX_STRIPES,
        W2_S_MAX,
    },
    slices::{SliceReply, MAX_MASK_BYTES},
    split::{Manifest, PieceFrame, MAX_MANIFEST_BYTES, MAX_PIECE_BYTES, MIN_MANIFEST_BYTES},
    tree::VerifiedPart,
};
use crate::zakura::{
    wire_codec::{
        encode_frame, BlockHash, BoundedReader, LeU16, LeU32, List, Wire, WireError, WireMessage,
        U8,
    },
    Cadence, Frame, MessageRole, MessageRule, PayloadLen, ReactorBudget, ReceiveBudget, Stream,
    StreamQueueDepths, FRAME_HEADER_BYTES,
};

/// Capability bit for BPv1 block propagation (stream version 3).
///
/// Bit `1 << 12` offered stream version 1, which carried `HeaderMeta` on the
/// control stream. It is retired and MUST NOT be reused (COMPAT-9).
pub const ZAKURA_CAP_BPV1: u64 = 1 << 15;

/// Control stream kind: `Want`, `StripeDone`, `BlockDone`.
pub const BPV1_CONTROL_KIND: u16 = 11;

/// Data stream kind: `HeaderMeta`, `Part`, `Have`, `WantEnd`.
pub const BPV1_DATA_KIND: u16 = 12;

/// Current stream version for both BPv1 streams.
///
/// Version 3 adds a mandatory mode byte after the proposer. It retires bit 13.
/// Version 2 moved `HeaderMeta` from the control stream to the data stream.
pub const BPV1_STREAM_VERSION: u16 = 3;

/// Capability bit for stream version 4, which adds split compact metadata. A
/// node offers it beside [`ZAKURA_CAP_BPV1`] only while the experiment is on.
pub const ZAKURA_CAP_BPV1_SPLIT: u64 = 1 << 19;

/// Stream version 4: version 3 with `HeaderAnnounce` on the control stream and
/// `CompactHints` on the data stream.
pub const BPV1_SPLIT_STREAM_VERSION: u16 = 4;

/// Private capability for the parity experiment. Bit 20 belongs to test services.
pub const ZAKURA_CAP_BPV1_PARITY: u64 = 1 << 21;

/// Version 5 keeps version 4's messages for blocks mined with the older profile.
pub const BPV1_PARITY_STREAM_VERSION: u16 = 5;

/// Private layout with an independent transaction metadata stream.
pub const ZAKURA_CAP_BPV1_SECTIONS: u64 = 1 << 22;
/// Layout version for independently authenticated sections.
pub const BPV1_SECTIONS_VERSION: u16 = 6;
/// QUIC stream kind for source roots and compact transaction metadata.
pub const BPV1_METADATA_KIND: u16 = 13;

/// Protocol maximum live `Want`s per connection direction; server closes only above 2×.
pub const MAX_WANTS_INFLIGHT: u32 = 64;

/// Propagation window depth in blocks below the highest admitted height.
pub const PROPAGATION_DEPTH: u32 = 16;

/// Fixed byte length of a `Want` exact-index bitmap (`ceil(MAX_N / 8) = 11`).
pub const WANT_BITMAP_BYTES: usize = 11;

/// Frame discriminators, numbered as in the BPv1 spec.
pub mod message_type {
    /// `HeaderMeta` (data, Announcement).
    pub const HEADER_META: u16 = 1;
    /// `Want` (control, Request).
    pub const WANT: u16 = 4;
    /// `StripeDone` (control, Announcement).
    pub const STRIPE_DONE: u16 = 5;
    /// `BlockDone` (control, Announcement).
    pub const BLOCK_DONE: u16 = 6;
    /// `Part` (data, Item answering `Want` or a push flag).
    pub const PART: u16 = 8;
    /// `Have` (data, Announcement).
    pub const HAVE: u16 = 9;
    /// `WantEnd` (data, Response ending `Want`).
    pub const WANT_END: u16 = 11;
    /// `NoPush` (control, Announcement).
    pub const NO_PUSH: u16 = 12;
    /// `HeaderAnnounce` (control, Announcement, versions 4 and 5).
    pub const HEADER_ANNOUNCE: u16 = 13;
    /// `CompactHints` (data, Announcement, versions 4 and 5).
    pub const COMPACT_HINTS: u16 = 14;
    /// `Interest` (control, Announcement, versions 4 and 5).
    pub const INTEREST: u16 = 15;
    /// `WantPayload` (control, Request, versions 4 and 5).
    pub const WANT_PAYLOAD: u16 = 16;
    /// `PartPayload` (data, Response, versions 4 and 5).
    pub const PART_PAYLOAD: u16 = 17;
    /// `WantPayloadEnd` (data, Response, versions 4 and 5).
    pub const WANT_PAYLOAD_END: u16 = 18;
    /// `WantSlices` (control, Request, versions 4 and 5).
    pub const WANT_SLICES: u16 = 19;
    /// `PartSlices` (data, Response, versions 4 and 5).
    pub const PART_SLICES: u16 = 20;
    /// `WantSlicesEnd` (data, Response, versions 4 and 5).
    pub const WANT_SLICES_END: u16 = 21;
    /// Candidate announcements and bounded subscriptions on version 5.
    pub const PARITY_CONTROL: u16 = 22;
    /// Candidate metadata and verified symbol batches on version 5.
    pub const PARITY_DATA: u16 = 23;
    /// Source roots and transaction hints, only on the metadata stream.
    pub const PARITY_METADATA: u16 = 24;
}

/// Exact-index 11-byte bitmap carried by `Want` (decision-14).
///
/// Bit `j mod 8` of byte `j / 8` requests stripe-relative index `j` (`0..MAX_N`).
/// Bits at or above `W2_MAX_N` (86) must be zero, and the bitmap must be non-empty.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, Hash)]
pub struct WantBitmap([u8; WANT_BITMAP_BYTES]);

impl WantBitmap {
    /// Empty bitmap (invalid on the wire; populate before sending).
    pub const EMPTY: Self = Self([0u8; WANT_BITMAP_BYTES]);

    /// Constructs a bitmap from raw bytes, rejecting empty bitmaps or set bits
    /// at or above [`W2_MAX_N`].
    pub fn from_bytes(bytes: [u8; WANT_BITMAP_BYTES]) -> Result<Self, WireError> {
        // Byte 10 holds bits 80..87; bits 86 and 87 (0xC0) are above MAX_N (86).
        if bytes[10] & 0b1100_0000 != 0 {
            return Err(WireError::OutOfRange("want bitmap high bits"));
        }
        let bitmap = Self(bytes);
        if bitmap.is_empty() {
            return Err(WireError::OutOfRange("empty want bitmap"));
        }
        Ok(bitmap)
    }

    /// Sets stripe-relative index `slot` (`0..W2_MAX_N`). Returns `false` if out of range.
    pub fn set(&mut self, slot: u32) -> bool {
        if slot >= W2_MAX_N {
            return false;
        }
        let byte = (slot / 8) as usize;
        let bit = (slot % 8) as u8;
        self.0[byte] |= 1u8 << bit;
        true
    }

    /// Whether stripe-relative index `slot` is set.
    pub const fn contains(&self, slot: u32) -> bool {
        if slot >= W2_MAX_N {
            return false;
        }
        let byte = (slot / 8) as usize;
        let bit = (slot % 8) as u8;
        (self.0[byte] & (1u8 << bit)) != 0
    }

    /// Number of requested indices (the maximum parts the server may send).
    pub fn count(&self) -> u16 {
        // Each byte has at most 8 set bits, so `count_ones()` fits in u16.
        self.0.iter().map(|b| b.count_ones() as u16).sum()
    }

    /// Whether no bits are set.
    pub fn is_empty(&self) -> bool {
        self.0.iter().all(|&b| b == 0)
    }

    /// Whether `self` and `other` share any requested bit.
    pub fn intersects(&self, other: &Self) -> bool {
        self.0.iter().zip(other.0.iter()).any(|(a, b)| (a & b) != 0)
    }

    /// Whether every set bit is strictly below `n`.
    pub fn all_below(&self, n: u32) -> bool {
        self.iter().all(|slot| slot < n)
    }

    /// Iterates set stripe-relative slots in ascending order.
    pub fn iter(&self) -> impl Iterator<Item = u32> + '_ {
        (0..W2_MAX_N).filter(|&slot| self.contains(slot))
    }
}

/// Terminal reason carried by `WantEnd`.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash)]
#[repr(u8)]
pub enum WantEndReason {
    /// Server sent the requested parts it held.
    Served = 0,
    /// Server has not admitted the block.
    UnknownBlock = 1,
    /// Server has retired the block.
    Retired = 2,
}

impl WantEndReason {
    /// Decodes a wire reason byte.
    pub fn from_u8(value: u8) -> Result<Self, WireError> {
        match value {
            0 => Ok(Self::Served),
            1 => Ok(Self::UnknownBlock),
            2 => Ok(Self::Retired),
            _ => Err(WireError::OutOfRange("want end reason")),
        }
    }
}

/// Wire item for a 32-byte raw hash (`[u8; 32]`).
#[derive(Debug)]
pub struct Hash32Item;

impl Wire for Hash32Item {
    type Value = [u8; 32];
    const MIN_LEN: usize = 32;
    const MAX_LEN: usize = 32;

    fn max_heap_bytes(_input_len: usize) -> usize {
        0
    }

    fn encode(value: &[u8; 32], out: &mut Vec<u8>) -> Result<(), WireError> {
        out.extend_from_slice(value);
        Ok(())
    }

    fn decode(reader: &mut BoundedReader<'_>) -> Result<[u8; 32], WireError> {
        reader.array("32-byte hash")
    }
}

/// Wire item for a nonzero little-endian `u32` request id (`want_id`).
#[derive(Debug)]
pub struct NonZeroLeU32;

impl Wire for NonZeroLeU32 {
    type Value = u32;
    const MIN_LEN: usize = 4;
    const MAX_LEN: usize = 4;

    fn max_heap_bytes(_input_len: usize) -> usize {
        0
    }

    fn encode(value: &u32, out: &mut Vec<u8>) -> Result<(), WireError> {
        if *value == 0 {
            return Err(WireError::OutOfRange("want_id must be nonzero"));
        }
        LeU32::encode(value, out)
    }

    fn decode(reader: &mut BoundedReader<'_>) -> Result<u32, WireError> {
        match reader.read::<LeU32>()? {
            0 => Err(WireError::OutOfRange("want_id must be nonzero")),
            value => Ok(value),
        }
    }
}

/// Wire item for a 32-byte [`NodeId`].
#[derive(Debug)]
pub struct NodeIdItem;

impl Wire for NodeIdItem {
    type Value = NodeId;
    const MIN_LEN: usize = 32;
    const MAX_LEN: usize = 32;

    fn max_heap_bytes(_input_len: usize) -> usize {
        0
    }

    fn encode(value: &NodeId, out: &mut Vec<u8>) -> Result<(), WireError> {
        out.extend_from_slice(value.as_bytes());
        Ok(())
    }

    fn decode(reader: &mut BoundedReader<'_>) -> Result<NodeId, WireError> {
        let bytes = reader.array("node id")?;
        Ok(NodeId::from_bytes(&bytes))
    }
}

/// Wire item for a 30-byte [`Coding`] tuple.
#[derive(Debug)]
pub struct CodingItem;

impl Wire for CodingItem {
    type Value = Coding;
    const MIN_LEN: usize = CODING_BYTES;
    const MAX_LEN: usize = CODING_BYTES;

    fn max_heap_bytes(_input_len: usize) -> usize {
        0
    }

    fn encode(value: &Coding, out: &mut Vec<u8>) -> Result<(), WireError> {
        out.extend_from_slice(&value.to_bytes());
        Ok(())
    }

    fn decode(reader: &mut BoundedReader<'_>) -> Result<Coding, WireError> {
        let bytes = reader.array::<CODING_BYTES>("coding tuple")?;
        Ok(Coding::from_bytes(&bytes))
    }
}

/// Wire item for [`WantBitmap`].
#[derive(Debug)]
pub struct WantBitmapItem;

impl Wire for WantBitmapItem {
    type Value = WantBitmap;
    const MIN_LEN: usize = WANT_BITMAP_BYTES;
    const MAX_LEN: usize = WANT_BITMAP_BYTES;

    fn max_heap_bytes(_input_len: usize) -> usize {
        0
    }

    fn encode(value: &WantBitmap, out: &mut Vec<u8>) -> Result<(), WireError> {
        if value.is_empty() || value.0[10] & 0b1100_0000 != 0 {
            return Err(WireError::OutOfRange("want bitmap"));
        }
        out.extend_from_slice(&value.0);
        Ok(())
    }

    fn decode(reader: &mut BoundedReader<'_>) -> Result<WantBitmap, WireError> {
        let bytes = reader.array::<WANT_BITMAP_BYTES>("want bitmap")?;
        WantBitmap::from_bytes(bytes)
    }
}

/// Wire item for an [`InterestOp`]: `u8(kind)` and three bitmaps. An `Ask` or a
/// `Cancel` fills only the first.
#[derive(Debug)]
pub struct InterestOpItem;

impl Wire for InterestOpItem {
    type Value = InterestOp;
    const MIN_LEN: usize = 1 + 3 * WANT_BITMAP_BYTES;
    const MAX_LEN: usize = Self::MIN_LEN;

    fn max_heap_bytes(_input_len: usize) -> usize {
        0
    }

    fn encode(value: &InterestOp, out: &mut Vec<u8>) -> Result<(), WireError> {
        let empty = WantBitmap::EMPTY;
        let (kind, sets) = match *value {
            InterestOp::Ask(slots) => (0, [slots, empty, empty]),
            InterestOp::Reply {
                held,
                pending,
                declined,
            } => (1, [held, pending, declined]),
            InterestOp::Cancel(slots) => (2, [slots, empty, empty]),
        };
        out.push(kind);
        for set in sets {
            out.extend_from_slice(&set.0);
        }
        Ok(())
    }

    fn decode(reader: &mut BoundedReader<'_>) -> Result<InterestOp, WireError> {
        let kind = reader.read::<U8>()?;
        let mut sets = [WantBitmap::EMPTY; 3];
        let mut named = 0u32;
        for set in &mut sets {
            set.0 = reader.array::<WANT_BITMAP_BYTES>("interest bitmap")?;
            named += u32::from(set.count());
        }
        let [first, second, third] = sets;
        let mut all = first;
        for (byte, (b, c)) in all.0.iter_mut().zip(second.0.iter().zip(&third.0)) {
            *byte |= b | c;
        }
        // Each slot is named once, and at least one is.
        let all = WantBitmap::from_bytes(all.0)?;
        if u32::from(all.count()) != named {
            return Err(WireError::OutOfRange("interest bitmaps overlap"));
        }
        match kind {
            1 => Ok(InterestOp::Reply {
                held: first,
                pending: second,
                declined: third,
            }),
            _ if first != all => Err(WireError::OutOfRange("interest bitmap")),
            0 => Ok(InterestOp::Ask(first)),
            2 => Ok(InterestOp::Cancel(first)),
            _ => Err(WireError::OutOfRange("interest kind")),
        }
    }
}

/// Wire item for a length-prefixed byte slice (`u16` length, `1..=MAX`).
#[derive(Debug)]
pub struct BytesU16<const MIN: usize, const MAX: usize>;

impl<const MIN: usize, const MAX: usize> Wire for BytesU16<MIN, MAX> {
    type Value = Vec<u8>;
    const MIN_LEN: usize = 2 + MIN;
    const MAX_LEN: usize = 2 + MAX;

    fn max_heap_bytes(input_len: usize) -> usize {
        input_len.saturating_sub(2).min(MAX)
    }

    fn encode(value: &Vec<u8>, out: &mut Vec<u8>) -> Result<(), WireError> {
        if value.len() < MIN || value.len() > MAX {
            return Err(WireError::OutOfRange("u16-prefixed bytes"));
        }
        let len = u16::try_from(value.len()).map_err(|_| WireError::OutOfRange("u16 length"))?;
        LeU16::encode(&len, out)?;
        out.extend_from_slice(value);
        Ok(())
    }

    fn decode(reader: &mut BoundedReader<'_>) -> Result<Vec<u8>, WireError> {
        let len = usize::from(reader.read::<LeU16>()?);
        if len < MIN || len > MAX {
            return Err(WireError::OutOfRange("u16-prefixed bytes"));
        }
        Ok(reader.bytes(len, "u16-prefixed bytes")?.to_vec())
    }
}

/// Index-0 commitment path siblings (`0..=32`). A CompactSize count below
/// `0xfd` is one byte, so this is the specification's `u8` count followed by
/// the hashes.
type CommitmentPath = List<Hash32Item, 0, W2_MAX_COMMITMENT_PATH_DEPTH>;

/// Wire item for the [`CoinbaseBinding`] of a `HeaderMeta`.
pub type CoinbaseBindingItem = BoundedBindingItem<W2_MAX_COINBASE_BYTES>;

/// Wire item for a [`CoinbaseBinding`] whose coinbase has at most `MAX` bytes:
/// `u32(coinbase_len) || coinbase || u8(n) || txid_siblings || u8(m) || auth_siblings || light_client_root`.
#[derive(Debug)]
pub struct BoundedBindingItem<const MAX: usize>;

impl<const MAX: usize> Wire for BoundedBindingItem<MAX> {
    type Value = CoinbaseBinding;
    const MIN_LEN: usize = 4 + 1 + 2 * CommitmentPath::MIN_LEN + 32;
    const MAX_LEN: usize = 4 + MAX + 2 * CommitmentPath::MAX_LEN + 32;

    fn max_heap_bytes(input_len: usize) -> usize {
        input_len
            .min(MAX)
            .saturating_add(CommitmentPath::max_heap_bytes(input_len).saturating_mul(2))
    }

    fn encode(value: &CoinbaseBinding, out: &mut Vec<u8>) -> Result<(), WireError> {
        if value.coinbase.is_empty() || value.coinbase.len() > MAX {
            return Err(WireError::OutOfRange("coinbase length"));
        }
        let cb_len = u32::try_from(value.coinbase.len())
            .map_err(|_| WireError::OutOfRange("coinbase length"))?;
        LeU32::encode(&cb_len, out)?;
        out.extend_from_slice(&value.coinbase);
        CommitmentPath::encode(&value.txid_siblings, out)?;
        CommitmentPath::encode(&value.auth_siblings, out)?;
        Hash32Item::encode(&value.light_client_root, out)
    }

    fn decode(reader: &mut BoundedReader<'_>) -> Result<CoinbaseBinding, WireError> {
        let cb_len = usize::try_from(reader.read::<LeU32>()?)
            .map_err(|_| WireError::OutOfRange("coinbase length"))?;
        if cb_len == 0 || cb_len > MAX {
            return Err(WireError::OutOfRange("coinbase length"));
        }
        Ok(CoinbaseBinding {
            coinbase: reader.bytes(cb_len, "coinbase")?.to_vec(),
            txid_siblings: reader.read::<CommitmentPath>()?,
            auth_siblings: reader.read::<CommitmentPath>()?,
            light_client_root: reader.read::<Hash32Item>()?,
        })
    }
}

/// Merkle siblings of one part (`0..=16`). A CompactSize count below `0xfd`
/// is one byte, so this is the specification's `u8` count followed by the
/// hashes.
type PartSiblings = List<Hash32Item, 0, W2_MAX_PROOF_DEPTH>;

/// Wire item for a part payload: the rest of the frame, `wire_len(i)` bytes
/// (`0..=S_MAX`, decision-18). Its exact length depends on the admitted
/// coding, so `PeerState` checks it against the frame length (bpv1-66).
#[derive(Debug)]
pub struct PartPayloadItem;

impl Wire for PartPayloadItem {
    type Value = Vec<u8>;
    const MIN_LEN: usize = 0;
    const MAX_LEN: usize = W2_S_MAX as usize;

    fn max_heap_bytes(input_len: usize) -> usize {
        input_len.min(W2_S_MAX as usize)
    }

    fn encode(value: &Vec<u8>, out: &mut Vec<u8>) -> Result<(), WireError> {
        if value.len() > W2_S_MAX as usize {
            return Err(WireError::OutOfRange("part payload length"));
        }
        out.extend_from_slice(value);
        Ok(())
    }

    fn decode(reader: &mut BoundedReader<'_>) -> Result<Vec<u8>, WireError> {
        let len = reader.remaining();
        if len > W2_S_MAX as usize {
            return Err(WireError::OutOfRange("part payload length"));
        }
        Ok(reader.bytes(len, "part payload")?.to_vec())
    }
}

/// Exact `Part` frame payload length for `index` under `coding`:
/// `block_id(32) || index(4) || depth(1) || siblings(32 × depth) || wire_len(index)`
/// (bpv1-66). `None` when `index` is outside the layout.
pub fn part_payload_len(coding: &Coding, index: u32) -> Option<usize> {
    // Widening u32 to usize is lossless on supported targets.
    let wire_len = coding.wire_len(index)? as usize;
    Some(32 + 4 + 1 + 32 * coding.tree_depth() + wire_len)
}

/// Exact `PartPayload` frame payload length for `index` under `coding`.
pub fn bare_part_payload_len(coding: &Coding, index: u32) -> Option<usize> {
    // Widening u32 to usize is lossless on supported targets.
    Some(32 + 4 + coding.wire_len(index)? as usize)
}

/// How a `Want` asks for its parts, and how they come.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub enum PartForm {
    /// Each part with its proof.
    #[default]
    Proven,
    /// Each part without its proof. The requester holds the checked tree.
    Payload,
    /// Only the transactions that a request names of each source part. The
    /// requester holds the others and the checked tree.
    Slices,
}

impl PartForm {
    /// The type of the message that ends such a `Want`.
    fn end_type(self) -> u16 {
        match self {
            Self::Proven => message_type::WANT_END,
            Self::Payload => message_type::WANT_PAYLOAD_END,
            Self::Slices => message_type::WANT_SLICES_END,
        }
    }

    /// Whether each answer names the request it belongs to.
    pub(super) fn names_request(self) -> bool {
        self == Self::Slices
    }
}

/// The bytes of a `PartSlices` frame payload before the reply:
/// `want_id(4) || block_id(32) || index(4)`.
pub(super) const SLICES_HEAD_BYTES: usize = 4 + 32 + 4;

/// `Have` flag bit 0: the sender pushes the listed parts behind this `Have`
/// on the same data stream (decision-24).
pub const HAVE_FLAG_PUSH: u8 = 0b0000_0001;

/// `Have` flag bit 1: the receiver pushes the listed parts onward as their
/// holder (decision-24). Valid only beside [`HAVE_FLAG_PUSH`], and only from
/// the block's proposer.
pub const HAVE_FLAG_RELAY: u8 = 0b0000_0010;

/// `Have` flag bit 2: the indices follow as a bitmap, not as a `u16` list
/// (decision-33).
pub const HAVE_FLAG_BITMAP: u8 = 0b0000_0100;

/// Longest `Have` bitmap: `ceil(MAX_PARTS / 8)` = 5,504 bytes.
// `MAX_PARTS` (44,032) fits `usize` on every supported target.
pub const HAVE_BITMAP_MAX_BYTES: usize = (W2_MAX_STRIPES * W2_MAX_N).div_ceil(8) as usize;

/// The flags of one `Have` (decision-19, decision-24).
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, Hash)]
pub enum HaveFlags {
    /// An announcement: the receiver may pull the listed parts.
    #[default]
    Plain,
    /// The sender pushes the listed parts behind this `Have`.
    Push,
    /// The proposer pushes the listed parts behind this `Have`, and the
    /// receiver pushes them onward as their holder.
    Relay,
}

impl HaveFlags {
    /// Whether the sender pushes the listed parts behind this `Have`.
    pub const fn push(self) -> bool {
        matches!(self, Self::Push | Self::Relay)
    }

    /// Whether the receiver pushes the listed parts onward.
    pub const fn relay(self) -> bool {
        matches!(self, Self::Relay)
    }

    /// The push and relay bits of the wire byte.
    pub const fn bits(self) -> u8 {
        match self {
            Self::Plain => 0,
            Self::Push => HAVE_FLAG_PUSH,
            Self::Relay => HAVE_FLAG_PUSH | HAVE_FLAG_RELAY,
        }
    }

    /// The flags whose wire bits are `bits`: `0`, push, or push and relay.
    /// Relay without push is not a flag set.
    pub const fn from_bits(bits: u8) -> Option<Self> {
        match bits {
            0 => Some(Self::Plain),
            HAVE_FLAG_PUSH => Some(Self::Push),
            0b0000_0011 => Some(Self::Relay),
            _ => None,
        }
    }
}

/// How a `Have` encodes its indices (decision-33).
///
/// The sender picks [`HaveForm::smaller`] for the block's geometry. The
/// decoder learns the form from [`HAVE_FLAG_BITMAP`] and a bitmap's length
/// from the frame, so it decodes a `Have` before the receiver knows the
/// block. `PeerState` checks the bitmap's length against the admitted
/// geometry with [`HaveForm::fits`].
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, Hash)]
pub enum HaveForm {
    /// `u16(count)`, then one `u16` per index, strictly increasing.
    #[default]
    List,
    /// The rest of the payload, `len` bytes: bit `i mod 8` of byte `i / 8`
    /// announces wire index `i`. A conformant sender sizes it
    /// `ceil(total_parts / 8)`.
    Bitmap {
        /// Bitmap length in bytes (`1..=HAVE_BITMAP_MAX_BYTES`).
        len: u16,
    },
}

impl HaveForm {
    /// The smaller form for `count` indices of a block with `total_parts`
    /// parts. A tie keeps the list.
    pub fn smaller(total_parts: u32, count: usize) -> Self {
        let bitmap_len = total_parts.div_ceil(8);
        match u16::try_from(bitmap_len) {
            Ok(len)
                if (1..=HAVE_BITMAP_MAX_BYTES).contains(&usize::from(len))
                    && usize::from(len) < Self::List.indices_len(count) =>
            {
                Self::Bitmap { len }
            }
            _ => Self::List,
        }
    }

    /// Payload bytes that `count` indices take in this form, the flags byte
    /// excluded.
    pub fn indices_len(self, count: usize) -> usize {
        match self {
            Self::List => count.saturating_mul(2).saturating_add(2),
            Self::Bitmap { len } => usize::from(len),
        }
    }

    /// Whether this form fits a block of `total_parts` parts: a list always
    /// does, and a bitmap must be exactly `ceil(total_parts / 8)` bytes
    /// (close-16).
    pub fn fits(self, total_parts: u32) -> bool {
        match self {
            Self::List => true,
            Self::Bitmap { len } => u32::from(len) == total_parts.div_ceil(8),
        }
    }
}

/// Appends a `Have`'s flags byte and indices in `form` (decision-33).
///
/// `indices` must hold `1..=MAX_HAVE_INDICES` strictly increasing indices,
/// each below `2^16` for a list or below `8 * len` for a bitmap. The encoder
/// reserves the exact length before it writes.
pub fn encode_have_indices(
    flags: HaveFlags,
    form: HaveForm,
    indices: &[u32],
    out: &mut Vec<u8>,
) -> Result<(), WireError> {
    if !(1..=W2_MAX_HAVE_INDICES).contains(&indices.len()) {
        return Err(WireError::OutOfRange("have index count"));
    }
    if indices.windows(2).any(|pair| pair[1] <= pair[0]) {
        return Err(WireError::OutOfRange(
            "have indices not strictly increasing",
        ));
    }
    // The indices increase strictly, so the last is the largest.
    let last = *indices
        .last()
        .expect("the count check admits no empty list");
    out.reserve(1 + form.indices_len(indices.len()));
    match form {
        HaveForm::List => {
            if last > u32::from(u16::MAX) {
                return Err(WireError::OutOfRange("have list index above u16"));
            }
            out.push(flags.bits());
            // The count check bounds the count by 4,096, which fits u16.
            out.extend_from_slice(&(indices.len() as u16).to_le_bytes());
            for &index in indices {
                // The last index bounds every index by `u16::MAX`.
                out.extend_from_slice(&(index as u16).to_le_bytes());
            }
        }
        HaveForm::Bitmap { len } => {
            let len = usize::from(len);
            // Widening u32 to usize is lossless on supported targets.
            if !(1..=HAVE_BITMAP_MAX_BYTES).contains(&len) || last as usize >= len * 8 {
                return Err(WireError::OutOfRange("have bitmap length"));
            }
            out.push(flags.bits() | HAVE_FLAG_BITMAP);
            let start = out.len();
            out.resize(start + len, 0);
            for &index in indices {
                // Widening u32 to usize is lossless; `index / 8 < len`.
                out[start + (index / 8) as usize] |= 1 << (index % 8);
            }
        }
    }
    Ok(())
}

/// Reads a `Have`'s flags byte and indices (decision-33). A flags byte with
/// a reserved bit, or with relay but not push, is a reserved flag, which
/// closes with row 1. Any other refusal closes with row 2.
pub fn decode_have_indices(
    reader: &mut BoundedReader<'_>,
) -> Result<(HaveFlags, HaveForm, Vec<u32>), WireError> {
    let byte = reader.read::<U8>()?;
    let flags = HaveFlags::from_bits(byte & !HAVE_FLAG_BITMAP)
        .ok_or(WireError::ReservedFlags(u16::from(byte)))?;
    if byte & HAVE_FLAG_BITMAP == 0 {
        let count = usize::from(reader.read::<LeU16>()?);
        if !(1..=W2_MAX_HAVE_INDICES).contains(&count) {
            return Err(WireError::OutOfRange("have index count"));
        }
        if count * 2 > reader.remaining() {
            return Err(WireError::Truncated("have indices"));
        }
        let mut indices = Vec::with_capacity(count);
        for _ in 0..count {
            let index = u32::from(reader.read::<LeU16>()?);
            if indices.last().is_some_and(|&prev| index <= prev) {
                return Err(WireError::OutOfRange(
                    "have indices not strictly increasing",
                ));
            }
            indices.push(index);
        }
        return Ok((flags, HaveForm::List, indices));
    }
    // A bitmap is the rest of the payload.
    let len = reader.remaining();
    if !(1..=HAVE_BITMAP_MAX_BYTES).contains(&len) {
        return Err(WireError::OutOfRange("have bitmap length"));
    }
    let bitmap = reader.bytes(len, "have bitmap")?;
    // A byte has at most 8 set bits, so each count fits usize.
    let count: usize = bitmap.iter().map(|byte| byte.count_ones() as usize).sum();
    if !(1..=W2_MAX_HAVE_INDICES).contains(&count) {
        return Err(WireError::OutOfRange("have index count"));
    }
    let mut indices = Vec::with_capacity(count);
    for (at, &byte) in bitmap.iter().enumerate() {
        let mut bits = byte;
        while bits != 0 {
            // `at < 5,504`, so `8 * at + 7` fits u32.
            indices.push(at as u32 * 8 + bits.trailing_zeros());
            bits &= bits - 1;
        }
    }
    Ok((
        flags,
        HaveForm::Bitmap {
            // The length check bounds `len` by 5,504, which fits u16.
            len: len as u16,
        },
        indices,
    ))
}

/// Wire item for a `Have`'s flags byte and indices in either form
/// (decision-33).
#[derive(Debug)]
pub struct HaveIndicesItem;

impl Wire for HaveIndicesItem {
    type Value = (HaveFlags, HaveForm, Vec<u32>);
    /// The flags byte and a one-byte bitmap.
    const MIN_LEN: usize = 1 + 1;
    /// The flags byte and a list of `MAX_HAVE_INDICES`, which is longer than
    /// the longest bitmap.
    const MAX_LEN: usize = 1 + 2 + 2 * W2_MAX_HAVE_INDICES;

    fn max_heap_bytes(input_len: usize) -> usize {
        // A list allocates 4 bytes per 2 bytes read, a bitmap 4 bytes per
        // bit, and either at most `MAX_HAVE_INDICES` indices.
        input_len
            .saturating_mul(32)
            .min(W2_MAX_HAVE_INDICES * std::mem::size_of::<u32>())
    }

    fn encode(value: &Self::Value, out: &mut Vec<u8>) -> Result<(), WireError> {
        let (flags, form, indices) = value;
        encode_have_indices(*flags, *form, indices, out)
    }

    fn decode(reader: &mut BoundedReader<'_>) -> Result<Self::Value, WireError> {
        decode_have_indices(reader)
    }
}

// The flags byte and the longest bitmap fit the item.
const _: () = assert!(HaveIndicesItem::MAX_LEN > HAVE_BITMAP_MAX_BYTES);

/// Payload type aliases tying each row's [`PayloadLen`] directly to its codec items.
type HeaderMetaPayload = (
    BytesU16<1, W2_MAX_HEADER_BYTES>,
    CoinbaseBindingItem,
    MetaLayout,
);

/// Decode the coding before the extension so no untrusted count drives allocation.
struct MetaLayout;

impl Wire for MetaLayout {
    type Value = (Coding, [u8; 32], NodeId, Option<Compact>);
    const MIN_LEN: usize = CODING_BYTES + 64 + 1;
    const MAX_LEN: usize = CODING_BYTES + 64 + MAX_BYTES;

    fn max_heap_bytes(input_len: usize) -> usize {
        // Arc aligns the trailing bytes after its two reference counters.
        let word = std::mem::size_of::<usize>();
        input_len.min(MAX_BYTES).next_multiple_of(word) + 2 * word
    }

    fn encode(
        (coding, root, node, compact): &Self::Value,
        out: &mut Vec<u8>,
    ) -> Result<(), WireError> {
        CodingItem::encode(coding, out)?;
        Hash32Item::encode(root, out)?;
        NodeIdItem::encode(node, out)?;
        if let Some(data) = compact {
            if Some(data.0.len()) != Compact::size(coding) {
                return Err(WireError::OutOfRange("compact extent"));
            }
            out.extend_from_slice(&data.0);
        } else {
            out.push(0);
        }
        Ok(())
    }

    fn decode(reader: &mut BoundedReader<'_>) -> Result<Self::Value, WireError> {
        let coding = reader.read::<CodingItem>()?;
        let root = reader.read::<Hash32Item>()?;
        let node = reader.read::<NodeIdItem>()?;
        let compact = match reader.take_remaining() {
            [0] => None,
            [0, ..] => return Err(WireError::TrailingBytes),
            bytes @ [MODE, ..] => {
                let size = Compact::size(&coding).ok_or(WireError::OutOfRange("compact extent"))?;
                match bytes.len().cmp(&size) {
                    std::cmp::Ordering::Less => return Err(WireError::Truncated("compact")),
                    std::cmp::Ordering::Greater => return Err(WireError::TrailingBytes),
                    std::cmp::Ordering::Equal => Some(Compact(bytes.into())),
                }
            }
            [] => return Err(WireError::Truncated("mode")),
            _ => return Err(WireError::OutOfRange("compact mode")),
        };
        Ok((coding, root, node, compact))
    }
}

/// The longest coinbase that a `HeaderAnnounce` carries. The announcement goes
/// ahead of block data on the control stream, so it stays small. A solution
/// with a longer coinbase leaves through the full-block path.
pub const MAX_ANNOUNCE_COINBASE_BYTES: usize = 64 * 1024;

type HeaderAnnouncePayload = (
    BytesU16<1, W2_MAX_HEADER_BYTES>,
    BoundedBindingItem<MAX_ANNOUNCE_COINBASE_BYTES>,
    AnnounceLayout,
);

/// Decode the coding before the manifest so no untrusted count drives allocation.
struct AnnounceLayout;

impl Wire for AnnounceLayout {
    type Value = (Coding, [u8; 32], NodeId, Manifest);
    const MIN_LEN: usize = CODING_BYTES + 64 + MIN_MANIFEST_BYTES;
    const MAX_LEN: usize = CODING_BYTES + 64 + MAX_MANIFEST_BYTES;

    fn max_heap_bytes(input_len: usize) -> usize {
        // The digests and offsets decode to their wire sizes, beside one
        // fixed-size record.
        input_len.min(MAX_MANIFEST_BYTES) + 128
    }

    fn encode(
        (coding, root, node, manifest): &Self::Value,
        out: &mut Vec<u8>,
    ) -> Result<(), WireError> {
        if !manifest.fits(coding) {
            return Err(WireError::OutOfRange("compact extent"));
        }
        CodingItem::encode(coding, out)?;
        Hash32Item::encode(root, out)?;
        NodeIdItem::encode(node, out)?;
        manifest.encode(out);
        Ok(())
    }

    fn decode(reader: &mut BoundedReader<'_>) -> Result<Self::Value, WireError> {
        let coding = reader.read::<CodingItem>()?;
        let root = reader.read::<Hash32Item>()?;
        let node = reader.read::<NodeIdItem>()?;
        let manifest = Manifest::decode(reader, &coding)?;
        Ok((coding, root, node, manifest))
    }
}

type CompactHintsPayload = (BlockHash, LeU16, PieceBytesItem);

/// Wire item for the bytes of one metadata piece: the rest of the frame. The
/// admitted manifest fixes the exact length.
#[derive(Debug)]
pub struct PieceBytesItem;

impl Wire for PieceBytesItem {
    type Value = Vec<u8>;
    const MIN_LEN: usize = 1;
    const MAX_LEN: usize = MAX_PIECE_BYTES;

    fn max_heap_bytes(input_len: usize) -> usize {
        input_len.min(MAX_PIECE_BYTES)
    }

    fn encode(value: &Vec<u8>, out: &mut Vec<u8>) -> Result<(), WireError> {
        if value.is_empty() || value.len() > MAX_PIECE_BYTES {
            return Err(WireError::OutOfRange("metadata piece length"));
        }
        out.extend_from_slice(value);
        Ok(())
    }

    fn decode(reader: &mut BoundedReader<'_>) -> Result<Vec<u8>, WireError> {
        let len = reader.remaining();
        if len == 0 || len > MAX_PIECE_BYTES {
            return Err(WireError::OutOfRange("metadata piece length"));
        }
        Ok(reader.bytes(len, "metadata piece")?.to_vec())
    }
}

/// Wire item for the rest of a frame: 1 to `MAX` bytes that only the admitted
/// block's layout gives a meaning and an exact length.
#[derive(Debug)]
struct TailItem<const MAX: usize>;

impl<const MAX: usize> Wire for TailItem<MAX> {
    type Value = Vec<u8>;
    const MIN_LEN: usize = 1;
    const MAX_LEN: usize = MAX;

    fn max_heap_bytes(input_len: usize) -> usize {
        input_len.min(MAX)
    }

    fn encode(value: &Vec<u8>, out: &mut Vec<u8>) -> Result<(), WireError> {
        if value.is_empty() || value.len() > MAX {
            return Err(WireError::OutOfRange("tail length"));
        }
        out.extend_from_slice(value);
        Ok(())
    }

    fn decode(reader: &mut BoundedReader<'_>) -> Result<Vec<u8>, WireError> {
        let len = reader.remaining();
        if len == 0 || len > MAX {
            return Err(WireError::OutOfRange("tail length"));
        }
        Ok(reader.bytes(len, "tail")?.to_vec())
    }
}

type WantSlicesPayload = (
    NonZeroLeU32,
    BlockHash,
    LeU32,
    WantBitmapItem,
    TailItem<MAX_MASK_BYTES>,
);
/// The mask of one part, then its slices.
type PartSlicesPayload = (
    NonZeroLeU32,
    BlockHash,
    LeU32,
    TailItem<{ W2_S_MAX as usize + MAX_MASK_BYTES }>,
);
type WantPayload = (NonZeroLeU32, BlockHash, LeU32, WantBitmapItem);
type StripeDonePayload = (BlockHash, LeU32);
type BlockDonePayload = BlockHash;
type NoPushPayload = BlockHash;
type InterestPayload = (BlockHash, LeU32, InterestOpItem);
type PartPayload = (BlockHash, LeU32, PartSiblings, PartPayloadItem);
type BarePartPayload = (BlockHash, LeU32, PartPayloadItem);
type HavePayload = (BlockHash, HaveIndicesItem);
type WantEndPayload = (NonZeroLeU32, LeU16, U8);

/// Longest time a buffered `Have` index waits before `PeerState` flushes it
/// (opt-11). The `Have` row's declared cadence derives from it.
pub const HAVE_FLUSH_INTERVAL: Duration = Duration::from_millis(2);

/// The cadence of an announcement whose sender leaves at least
/// `send_interval` between two messages: the receiver refills twice as fast
/// and holds a connection-wide outage's backlog.
const fn announcement_cadence(send_interval: Duration) -> Cadence {
    Cadence {
        capacity: Cadence::min_capacity(send_interval),
        // Half of a sub-second interval in nanoseconds fits u64.
        refill_interval: Duration::from_nanos((send_interval.as_nanos() / 2) as u64),
        send_interval,
    }
}

/// `HeaderMeta` cadence: one message per admitted block, with no sender
/// timer; the receiver refills 16 messages a second.
const HEADER_META_CADENCE: Cadence = announcement_cadence(Duration::from_millis(125));

/// `Have` cadence, set by the sender's flush timer.
const HAVE_CADENCE: Cadence = announcement_cadence(HAVE_FLUSH_INTERVAL);

/// `StripeDone` / `BlockDone` / `NoPush` cadence: each is sent at most once per
/// stripe or block per connection, with no sender timer.
const DONE_CADENCE: Cadence = announcement_cadence(Duration::from_millis(10));

/// `HeaderMeta` message rule.
pub const HEADER_META_RULE: MessageRule = MessageRule {
    name: "header-meta",
    message_type: message_type::HEADER_META,
    payload: PayloadLen::of::<HeaderMetaPayload>(),
    role: MessageRole::Announcement {
        cadence: HEADER_META_CADENCE,
    },
};

/// `Want` message rule (Request, `max_in_flight = 64`).
pub const WANT_RULE: MessageRule = MessageRule {
    name: "want",
    message_type: message_type::WANT,
    payload: PayloadLen::of::<WantPayload>(),
    role: MessageRole::Request {
        max_in_flight: MAX_WANTS_INFLIGHT,
        cadence: None,
    },
};

/// `WantPayload` message rule: a `Want` whose sender holds the block's checked
/// part tree, so the parts come without proofs. It shares the `Want` bounds.
pub const WANT_PAYLOAD_RULE: MessageRule = MessageRule {
    name: "want-payload",
    message_type: message_type::WANT_PAYLOAD,
    payload: PayloadLen::of::<WantPayload>(),
    role: MessageRole::Request {
        max_in_flight: MAX_WANTS_INFLIGHT,
        cadence: None,
    },
};

/// `WantSlices` message rule: a `Want` for some transactions of source parts.
/// It shares the `Want` bounds.
pub const WANT_SLICES_RULE: MessageRule = MessageRule {
    name: "want-slices",
    message_type: message_type::WANT_SLICES,
    payload: PayloadLen::of::<WantSlicesPayload>(),
    role: MessageRole::Request {
        max_in_flight: MAX_WANTS_INFLIGHT,
        cadence: None,
    },
};

/// `StripeDone` message rule.
pub const STRIPE_DONE_RULE: MessageRule = MessageRule {
    name: "stripe-done",
    message_type: message_type::STRIPE_DONE,
    payload: PayloadLen::of::<StripeDonePayload>(),
    role: MessageRole::Announcement {
        cadence: DONE_CADENCE,
    },
};

/// `BlockDone` message rule.
pub const BLOCK_DONE_RULE: MessageRule = MessageRule {
    name: "block-done",
    message_type: message_type::BLOCK_DONE,
    payload: PayloadLen::of::<BlockDonePayload>(),
    role: MessageRole::Announcement {
        cadence: DONE_CADENCE,
    },
};

/// `NoPush` message rule.
pub const NO_PUSH_RULE: MessageRule = MessageRule {
    name: "no-push",
    message_type: message_type::NO_PUSH,
    payload: PayloadLen::of::<NoPushPayload>(),
    role: MessageRole::Announcement {
        cadence: DONE_CADENCE,
    },
};

/// `Part` message rule: a non-ending `Response` to `Want`, or a push
/// (decision-6, decision-24).
pub const PART_RULE: MessageRule = MessageRule {
    name: "part",
    message_type: message_type::PART,
    payload: PayloadLen::of::<PartPayload>(),
    role: MessageRole::Response {
        request: message_type::WANT,
        ends_exchange: false,
    },
};

/// `PartPayload` message rule: a part without its proof, in answer to a
/// `WantPayload`. The `WantPayloadEnd` that follows ends the exchange.
pub const PART_PAYLOAD_RULE: MessageRule = MessageRule {
    name: "part-payload",
    message_type: message_type::PART_PAYLOAD,
    payload: PayloadLen::of::<BarePartPayload>(),
    role: MessageRole::Response {
        request: message_type::WANT_PAYLOAD,
        ends_exchange: false,
    },
};

/// `PartSlices` message rule: some transactions of one part, in answer to a
/// `WantSlices`. The `WantSlicesEnd` that follows ends the exchange.
pub const PART_SLICES_RULE: MessageRule = MessageRule {
    name: "part-slices",
    message_type: message_type::PART_SLICES,
    payload: PayloadLen::of::<PartSlicesPayload>(),
    role: MessageRole::Response {
        request: message_type::WANT_SLICES,
        ends_exchange: false,
    },
};

/// `Have` message rule.
pub const HAVE_RULE: MessageRule = MessageRule {
    name: "have",
    message_type: message_type::HAVE,
    payload: PayloadLen::of::<HavePayload>(),
    role: MessageRole::Announcement {
        cadence: HAVE_CADENCE,
    },
};

/// `WantEnd` message rule (`Response` ending `Want` on the data stream).
pub const WANT_END_RULE: MessageRule = MessageRule {
    name: "want-end",
    message_type: message_type::WANT_END,
    payload: PayloadLen::of::<WantEndPayload>(),
    role: MessageRole::Response {
        request: message_type::WANT,
        ends_exchange: true,
    },
};

/// `WantPayloadEnd` message rule: a `WantEnd` for a `WantPayload`.
pub const WANT_PAYLOAD_END_RULE: MessageRule = MessageRule {
    name: "want-payload-end",
    message_type: message_type::WANT_PAYLOAD_END,
    payload: PayloadLen::of::<WantEndPayload>(),
    role: MessageRole::Response {
        request: message_type::WANT_PAYLOAD,
        ends_exchange: true,
    },
};

/// `WantSlicesEnd` message rule: a `WantEnd` for a `WantSlices`.
pub const WANT_SLICES_END_RULE: MessageRule = MessageRule {
    name: "want-slices-end",
    message_type: message_type::WANT_SLICES_END,
    payload: PayloadLen::of::<WantEndPayload>(),
    role: MessageRole::Response {
        request: message_type::WANT_SLICES,
        ends_exchange: true,
    },
};

/// `HeaderAnnounce` message rule: a block's metadata without its hints.
pub const HEADER_ANNOUNCE_RULE: MessageRule = MessageRule {
    name: "header-announce",
    message_type: message_type::HEADER_ANNOUNCE,
    payload: PayloadLen::of::<HeaderAnnouncePayload>(),
    role: MessageRole::Announcement {
        cadence: HEADER_META_CADENCE,
    },
};

/// `CompactHints` message rule: each piece at most once per block per
/// connection, with no sender timer.
pub const COMPACT_HINTS_RULE: MessageRule = MessageRule {
    name: "compact-hints",
    message_type: message_type::COMPACT_HINTS,
    payload: PayloadLen::of::<CompactHintsPayload>(),
    role: MessageRole::Announcement {
        cadence: DONE_CADENCE,
    },
};

/// `Interest` message rule: each slot is asked, answered and cancelled at most
/// once per connection, with no sender timer.
pub const INTEREST_RULE: MessageRule = MessageRule {
    name: "interest",
    message_type: message_type::INTEREST,
    payload: PayloadLen::of::<InterestPayload>(),
    role: MessageRole::Announcement {
        cadence: DONE_CADENCE,
    },
};

/// The larger of two payload or frame caps.
pub(super) const fn max_payload(a: usize, b: usize) -> usize {
    if a > b {
        a
    } else {
        b
    }
}

/// Control-stream frame cap derived from the largest control payload.
pub const CONTROL_FRAME_CAP: u32 = (max_payload(
    WANT_RULE.payload.max(),
    max_payload(
        STRIPE_DONE_RULE.payload.max(),
        max_payload(BLOCK_DONE_RULE.payload.max(), NO_PUSH_RULE.payload.max()),
    ),
) + FRAME_HEADER_BYTES) as u32;

/// Data-stream frame cap derived from the larger of `HeaderMeta`'s and
/// `Part`'s max payloads. A `HeaderMeta` coinbase may reach
/// `MAX_BLOCK_BYTES` (decision-23).
pub const DATA_FRAME_CAP: u32 =
    (max_payload(HEADER_META_RULE.payload.max(), PART_RULE.payload.max()) + FRAME_HEADER_BYTES)
        as u32;

/// Per-connection budget for the BPv1 control stream's small messages.
pub const BPV1_CONTROL_BUDGET: ReactorBudget = ReactorBudget {
    // Peers announce unasked.
    receive: ReceiveBudget::unsolicited_only(512 * 1024),
    output: 512 * 1024,
}
.assert_frame_cap(CONTROL_FRAME_CAP);

/// Bytes for one maximum `HeaderMeta` frame and `PULL_WINDOW = 64` maximum
/// `Part` frames, with an 8 MiB minimum.
// Widening usize to u64 is lossless on supported targets.
const BPV1_DATA_BUDGET_BYTES: u64 = max_payload(
    8 * 1024 * 1024,
    HEADER_META_RULE.payload.max()
        + FRAME_HEADER_BYTES
        + 64 * (PART_RULE.payload.max() + FRAME_HEADER_BYTES),
) as u64;

/// Per-connection receive and output budget for the BPv1 data stream.
pub const BPV1_DATA_BUDGET: ReactorBudget = ReactorBudget {
    receive: ReceiveBudget::unsolicited_only(BPV1_DATA_BUDGET_BYTES),
    output: BPV1_DATA_BUDGET_BYTES,
}
.assert_frame_cap(DATA_FRAME_CAP);

/// BPv1's two persistent ordered streams, admitted together as one session.
pub const BPV1_STREAMS: [Stream; 2] = [
    Stream {
        kind: BPV1_CONTROL_KIND,
        version: BPV1_STREAM_VERSION,
        frame_cap: CONTROL_FRAME_CAP,
        capability: ZAKURA_CAP_BPV1,
        messages: Some(&[WANT_RULE, STRIPE_DONE_RULE, BLOCK_DONE_RULE, NO_PUSH_RULE]),
        queue_depths: Some(StreamQueueDepths {
            inbound: 128,
            outbound: 128,
        }),
        // Control outranks data, so queued parts never delay a `Want` or a
        // stop.
        priority: 30,
        ..Stream::PERSISTENT
    },
    Stream {
        kind: BPV1_DATA_KIND,
        version: BPV1_STREAM_VERSION,
        frame_cap: DATA_FRAME_CAP,
        capability: ZAKURA_CAP_BPV1,
        // `HeaderMeta` shares the stream with the block traffic it precedes
        // (bpv1-8).
        messages: Some(&[HEADER_META_RULE, PART_RULE, HAVE_RULE, WANT_END_RULE]),
        // Sixteen outbound frames: eight flagged parts, each a `Have` and its
        // `Part`. With two, one flagged part filled the queue and the writer
        // waited a round trip on a short burst. Frames past the transport
        // queue can't be cancelled, so the rest of the backlog waits in
        // `DataWriter`'s queue, where a `StripeDone` or `Have` removes the
        // parts the peer no longer needs and a `HeaderMeta` goes to the front
        // (bpv1-8). The session's output byte gate still bounds the bytes.
        queue_depths: Some(StreamQueueDepths {
            inbound: 128,
            outbound: 16,
        }),
        // A block in flight outranks header sync, block sync and tx relay on
        // the same connection.
        priority: 20,
        // An 8 MB block's part is 65,831 bytes, so the default 64 KiB made
        // every part wait on the connection task. 256 KiB lets a holder hand
        // QUIC several parts at once. Those parts can't be cancelled, and a
        // peer that stops reading holds up to 256 KiB more before
        // `DataWriter` waits.
        write_ahead_bytes: if zakura_chain::block::MAX_BLOCK_BYTES == 256_000_000 {
            zakura_quic::MAX_WRITE_AHEAD_BYTES
        } else {
            256 * 1024
        },
        ..Stream::PERSISTENT
    },
];

const _: () = assert!(BPV1_STREAMS[0].priority > BPV1_STREAMS[1].priority);

/// Version 4's control frame cap, derived from its `HeaderAnnounce`.
pub const SPLIT_CONTROL_FRAME_CAP: u32 =
    (HEADER_ANNOUNCE_RULE.payload.max() + FRAME_HEADER_BYTES) as u32;

// Version 4 uses the common prefix of each table. Each version 5 envelope
// starts with a one-byte operation and a 32-byte candidate identifier.
const PARITY_CONTROL_RULES: &[MessageRule] = &[
    WANT_RULE,
    STRIPE_DONE_RULE,
    BLOCK_DONE_RULE,
    NO_PUSH_RULE,
    HEADER_ANNOUNCE_RULE,
    INTEREST_RULE,
    WANT_PAYLOAD_RULE,
    WANT_SLICES_RULE,
    MessageRule {
        name: "parity-control",
        message_type: message_type::PARITY_CONTROL,
        payload: PayloadLen::between(33, 65_536),
        role: MessageRole::Announcement {
            cadence: DONE_CADENCE,
        },
    },
];

const PARITY_DATA_RULES: &[MessageRule] = &[
    HEADER_META_RULE,
    COMPACT_HINTS_RULE,
    PART_RULE,
    HAVE_RULE,
    WANT_END_RULE,
    PART_PAYLOAD_RULE,
    WANT_PAYLOAD_END_RULE,
    PART_SLICES_RULE,
    WANT_SLICES_END_RULE,
    MessageRule {
        name: "parity-data",
        message_type: message_type::PARITY_DATA,
        payload: PayloadLen::between(33, 600_000),
        role: MessageRole::Announcement {
            cadence: HAVE_CADENCE,
        },
    },
];

/// The two streams of version 4. They keep version 3's queues and priorities,
/// so the comparison changes only the messages.
pub const BPV1_SPLIT_STREAMS: [Stream; 2] = [
    Stream {
        version: BPV1_SPLIT_STREAM_VERSION,
        frame_cap: SPLIT_CONTROL_FRAME_CAP,
        capability: ZAKURA_CAP_BPV1_SPLIT,
        messages: Some(PARITY_CONTROL_RULES.split_at(8).0),
        ..BPV1_STREAMS[0]
    },
    Stream {
        version: BPV1_SPLIT_STREAM_VERSION,
        capability: ZAKURA_CAP_BPV1_SPLIT,
        messages: Some(PARITY_DATA_RULES.split_at(9).0),
        ..BPV1_STREAMS[1]
    },
];

/// The parity envelopes fit the existing frame caps, queues and byte budgets.
pub const BPV1_PARITY_STREAMS: [Stream; 2] = [
    Stream {
        version: BPV1_PARITY_STREAM_VERSION,
        capability: ZAKURA_CAP_BPV1_PARITY,
        messages: Some(PARITY_CONTROL_RULES),
        ..BPV1_SPLIT_STREAMS[0]
    },
    Stream {
        version: BPV1_PARITY_STREAM_VERSION,
        capability: ZAKURA_CAP_BPV1_PARITY,
        messages: Some(PARITY_DATA_RULES),
        ..BPV1_SPLIT_STREAMS[1]
    },
];

/// One outstanding transaction section in each direction per active candidate.
pub const METADATA_FRAME_CAP: u32 = 600_000 + FRAME_HEADER_BYTES as u32;
/// Fund the four-candidate queue independently of control and symbol frames.
pub const METADATA_BUDGET: ReactorBudget = ReactorBudget {
    receive: ReceiveBudget::unsolicited_only(4 * METADATA_FRAME_CAP as u64),
    output: 4 * METADATA_FRAME_CAP as u64,
}
.assert_frame_cap(METADATA_FRAME_CAP);

/// Version 6 sends authenticated parity roots before seeds. The transaction
/// list uses its own ordered stream at the same priority as those seeds.
pub const BPV1_SECTION_STREAMS: [Stream; 3] = [
    Stream {
        version: BPV1_SECTIONS_VERSION,
        capability: ZAKURA_CAP_BPV1_SECTIONS,
        ..BPV1_PARITY_STREAMS[0]
    },
    Stream {
        version: BPV1_SECTIONS_VERSION,
        capability: ZAKURA_CAP_BPV1_SECTIONS,
        ..BPV1_PARITY_STREAMS[1]
    },
    Stream {
        kind: BPV1_METADATA_KIND,
        version: BPV1_SECTIONS_VERSION,
        frame_cap: METADATA_FRAME_CAP,
        capability: ZAKURA_CAP_BPV1_SECTIONS,
        messages: Some(&[MessageRule {
            name: "parity-metadata",
            message_type: message_type::PARITY_METADATA,
            payload: PayloadLen::between(33, 600_000),
            role: MessageRole::Announcement {
                cadence: HAVE_CADENCE,
            },
        }]),
        queue_depths: Some(StreamQueueDepths {
            inbound: 4,
            outbound: 4,
        }),
        ..BPV1_PARITY_STREAMS[1]
    },
];

const _: () = {
    Stream::validate_layout(&BPV1_SECTION_STREAMS);
    Stream::validate_layout(&BPV1_SPLIT_STREAMS);
    Stream::validate_layout(&BPV1_PARITY_STREAMS);
    BPV1_CONTROL_BUDGET.assert_frame_cap(SPLIT_CONTROL_FRAME_CAP);
    // A session that holds early data keeps room for one largest part, so a
    // metadata piece must fit in that room.
    assert!(COMPACT_HINTS_RULE.payload.max() <= PART_RULE.payload.max());
};

/// Returns `true` if `stream` declares `message_type`.
const fn carries(stream: &Stream, message_type: u16) -> bool {
    let Some(messages) = stream.messages else {
        return false;
    };
    let mut i = 0;
    while i < messages.len() {
        if messages[i].message_type == message_type {
            return true;
        }
        i += 1;
    }
    false
}

/// Compile-time layout validation: every cap fits, all rules are well formed,
/// `Part` shares its stream with the `WantEnd` that ends its exchange
/// (decision-6), and `HeaderMeta` shares its stream with the parts and
/// `Have`s it precedes (bpv1-8).
const _: () = {
    Stream::validate_layout(&BPV1_STREAMS);
    assert!(carries(&BPV1_STREAMS[1], message_type::HEADER_META));
    assert!(carries(&BPV1_STREAMS[1], message_type::PART));
    assert!(carries(&BPV1_STREAMS[1], message_type::HAVE));
    assert!(carries(&BPV1_STREAMS[1], message_type::WANT_END));
    // Exact wire payload bounds sanity checks.
    assert!(WANT_RULE.payload.min() == 51 && WANT_RULE.payload.max() == 51);
    assert!(STRIPE_DONE_RULE.payload.min() == 36 && STRIPE_DONE_RULE.payload.max() == 36);
    assert!(BLOCK_DONE_RULE.payload.min() == 32 && BLOCK_DONE_RULE.payload.max() == 32);
    assert!(NO_PUSH_RULE.payload.min() == 32 && NO_PUSH_RULE.payload.max() == 32);
    assert!(WANT_END_RULE.payload.min() == 7 && WANT_END_RULE.payload.max() == 7);
    assert!(HAVE_RULE.payload.min() == 34 && HAVE_RULE.payload.max() == 8_227);
    assert!(PART_RULE.payload.min() == 32 + 4 + 1);
    assert!(PART_RULE.payload.max() == 32 + 4 + 1 + 16 * 32 + 65_536);
};

/// Prefix read from a raw `Part` frame payload before reading proof/payload (bpv1-13).
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct PartPrefix {
    /// Block consensus hash.
    pub block_id: block::Hash,
    /// Wire part index.
    pub index: u32,
}

/// Reads only the 36-byte `(block_id, index)` prefix of a `Part` payload without
/// allocating or touching the proof or 64 KiB payload (bpv1-13).
pub fn read_part_prefix(payload: &[u8]) -> Result<PartPrefix, WireError> {
    let (block_id, index) = BoundedReader::new(payload).read::<(BlockHash, LeU32)>()?;
    Ok(PartPrefix { block_id, index })
}

/// One of the seven BPv1 wire messages (decision-13).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Bpv1Message {
    /// Block header, coinbase commitment binding, coding tuple, `part_root`,
    /// and `proposer_node`.
    HeaderMeta {
        /// Serialized consensus block header (always full header, decision-2).
        header: Vec<u8>,
        /// Coinbase transaction + txid and auth-data index-0 proofs + light-client root.
        binding: CoinbaseBinding,
        /// Body coding parameters.
        coding: Coding,
        /// Merkle root of all coded parts.
        part_root: [u8; 32],
        /// Transport identity of the proposer.
        proposer_node: NodeId,
        /// Ordered transaction hints and coded leaf hashes for compact proposals.
        compact: Option<Compact>,
    },
    /// A `HeaderMeta` whose hints follow as `CompactHints`.
    HeaderAnnounce {
        /// Serialized consensus block header.
        header: Vec<u8>,
        /// Coinbase transaction + txid and auth-data index-0 proofs + light-client root.
        binding: CoinbaseBinding,
        /// Body coding parameters.
        coding: Coding,
        /// Merkle root of all coded parts.
        part_root: [u8; 32],
        /// Transport identity of the proposer.
        proposer_node: NodeId,
        /// Commits to each `CompactHints` of the block.
        manifest: Manifest,
    },
    /// One piece of a block's hints or part hashes.
    CompactHints {
        /// Block consensus hash.
        block_id: block::Hash,
        /// The piece's index in the block's manifest.
        piece: u16,
        /// The bytes that the manifest commits to.
        bytes: Vec<u8>,
    },
    /// Exact-index pull request for one stripe (decision-14).
    Want {
        /// Request identifier (`!= 0`, unique among live `Want`s on this connection).
        want_id: u32,
        /// Block consensus hash.
        block_id: block::Hash,
        /// Target stripe index.
        stripe: u32,
        /// Exact stripe-relative indices requested.
        requested: WantBitmap,
        /// Whether the parts come with their proofs. A request for slices is a
        /// `WantSlices`.
        form: PartForm,
    },
    /// Pull of the transactions that the sender lacks of some source parts.
    WantSlices {
        /// Reservation identifier, shared with `Want`.
        want_id: u32,
        /// Target block hash.
        block_id: block::Hash,
        /// Stripe index.
        stripe: u32,
        /// Exact stripe-relative indices requested.
        requested: WantBitmap,
        /// Per requested part, in order: one bit for each transaction with
        /// bytes in it, set for those to send.
        masks: Vec<u8>,
    },
    /// Sender holds `k` verified parts of `stripe`.
    StripeDone {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Completed stripe index.
        stripe: u32,
    },
    /// Sender assembled `block_id` (or is the proposer).
    BlockDone {
        /// Block consensus hash.
        block_id: block::Hash,
    },
    /// Sender's pool holds every transaction of `block_id`. It needs no more
    /// parts, but it does not hold them yet, so it can't serve them.
    NoPush {
        /// Block consensus hash.
        block_id: block::Hash,
    },
    /// Interest in parts that a peer may get before this node does.
    Interest(Interest),
    /// One coded part and its Merkle inclusion proof.
    Part {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Wire part index.
        index: u32,
        /// Leaf-to-root Merkle siblings.
        siblings: Vec<[u8; 32]>,
        /// The payload's first `wire_len(index)` bytes (decision-18).
        payload: Vec<u8>,
    },
    /// One coded part without its proof.
    PartPayload {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Wire part index.
        index: u32,
        /// The payload, `wire_len(index)` bytes.
        payload: Vec<u8>,
    },
    /// Some transactions of one source part.
    PartSlices {
        /// The request that it answers.
        want_id: u32,
        /// Block consensus hash.
        block_id: block::Hash,
        /// Wire part index.
        index: u32,
        /// The part's mask of the transactions that follow, then their bytes in
        /// the part.
        reply: Vec<u8>,
    },
    /// Strictly increasing list of verified part indices held by the sender.
    Have {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Push and relay flags (decision-24).
        flags: HaveFlags,
        /// How the indices travel: a `u16` list or a bitmap (decision-33).
        form: HaveForm,
        /// Strictly increasing wire part indices (`1..=4,096`).
        indices: Vec<u32>,
    },
    /// Terminal response ending `want_id` on the data stream.
    WantEnd {
        /// Request identifier being ended.
        want_id: u32,
        /// Number of parts sent in answer to this `Want`.
        sent: u16,
        /// Reason the `Want` ended.
        reason: WantEndReason,
        /// How the `Want` asked for its parts.
        form: PartForm,
    },
}

impl WireMessage for Bpv1Message {
    type Error = WireError;
    const RULES: &'static [MessageRule] = &[
        HEADER_META_RULE,
        WANT_RULE,
        STRIPE_DONE_RULE,
        BLOCK_DONE_RULE,
        NO_PUSH_RULE,
        PART_RULE,
        HAVE_RULE,
        WANT_END_RULE,
        HEADER_ANNOUNCE_RULE,
        COMPACT_HINTS_RULE,
        INTEREST_RULE,
        WANT_PAYLOAD_RULE,
        PART_PAYLOAD_RULE,
        WANT_PAYLOAD_END_RULE,
        WANT_SLICES_RULE,
        PART_SLICES_RULE,
        WANT_SLICES_END_RULE,
    ];

    fn message_type(&self) -> u16 {
        match self {
            Self::HeaderMeta { .. } => message_type::HEADER_META,
            Self::HeaderAnnounce { .. } => message_type::HEADER_ANNOUNCE,
            Self::CompactHints { .. } => message_type::COMPACT_HINTS,
            Self::Want {
                form: PartForm::Proven,
                ..
            } => message_type::WANT,
            Self::Want {
                form: PartForm::Payload,
                ..
            } => message_type::WANT_PAYLOAD,
            // `encode_payload` refuses the first, which names no transactions.
            Self::Want {
                form: PartForm::Slices,
                ..
            }
            | Self::WantSlices { .. } => message_type::WANT_SLICES,
            Self::PartSlices { .. } => message_type::PART_SLICES,
            Self::StripeDone { .. } => message_type::STRIPE_DONE,
            Self::BlockDone { .. } => message_type::BLOCK_DONE,
            Self::NoPush { .. } => message_type::NO_PUSH,
            Self::Interest(_) => message_type::INTEREST,
            Self::Part { .. } => message_type::PART,
            Self::PartPayload { .. } => message_type::PART_PAYLOAD,
            Self::Have { .. } => message_type::HAVE,
            Self::WantEnd { form, .. } => form.end_type(),
        }
    }

    // `HeaderMeta`, `Part`, and `Have` write each field through its item from
    // a reference, so a 64 KiB part payload or a coinbase is never copied into
    // an owned tuple first. The items hold every bound.
    fn encode_payload(&self, out: &mut Vec<u8>) -> Result<(), WireError> {
        match self {
            Self::HeaderMeta {
                header,
                binding,
                coding,
                part_root,
                proposer_node,
                compact,
            } => {
                BytesU16::<1, W2_MAX_HEADER_BYTES>::encode(header, out)?;
                CoinbaseBindingItem::encode(binding, out)?;
                MetaLayout::encode(&(*coding, *part_root, *proposer_node, compact.clone()), out)
            }
            Self::HeaderAnnounce {
                header,
                binding,
                coding,
                part_root,
                proposer_node,
                manifest,
            } => {
                BytesU16::<1, W2_MAX_HEADER_BYTES>::encode(header, out)?;
                BoundedBindingItem::<MAX_ANNOUNCE_COINBASE_BYTES>::encode(binding, out)?;
                AnnounceLayout::encode(
                    &(*coding, *part_root, *proposer_node, manifest.clone()),
                    out,
                )
            }
            Self::CompactHints {
                block_id,
                piece,
                bytes,
            } => {
                BlockHash::encode(block_id, out)?;
                LeU16::encode(piece, out)?;
                PieceBytesItem::encode(bytes, out)
            }
            Self::Want {
                form: PartForm::Slices,
                ..
            } => return Err(WireError::OutOfRange("want form")),
            Self::Want {
                want_id,
                block_id,
                stripe,
                requested,
                ..
            } => WantPayload::encode(&(*want_id, *block_id, *stripe, *requested), out),
            Self::WantSlices {
                want_id,
                block_id,
                stripe,
                requested,
                masks,
            } => {
                WantPayload::encode(&(*want_id, *block_id, *stripe, *requested), out)?;
                TailItem::<MAX_MASK_BYTES>::encode(masks, out)
            }
            Self::PartSlices {
                want_id,
                block_id,
                index,
                reply,
            } => {
                NonZeroLeU32::encode(want_id, out)?;
                BlockHash::encode(block_id, out)?;
                LeU32::encode(index, out)?;
                TailItem::<{ W2_S_MAX as usize + MAX_MASK_BYTES }>::encode(reply, out)
            }
            Self::StripeDone { block_id, stripe } => {
                StripeDonePayload::encode(&(*block_id, *stripe), out)
            }
            Self::BlockDone { block_id } => BlockDonePayload::encode(block_id, out),
            Self::NoPush { block_id } => NoPushPayload::encode(block_id, out),
            Self::Interest(Interest {
                block_id,
                stripe,
                op,
            }) => InterestPayload::encode(&(*block_id, *stripe, *op), out),
            Self::PartPayload {
                block_id,
                index,
                payload,
            } => {
                BlockHash::encode(block_id, out)?;
                LeU32::encode(index, out)?;
                PartPayloadItem::encode(payload, out)
            }
            Self::Part {
                block_id,
                index,
                siblings,
                payload,
            } => {
                BlockHash::encode(block_id, out)?;
                LeU32::encode(index, out)?;
                PartSiblings::encode(siblings, out)?;
                PartPayloadItem::encode(payload, out)
            }
            Self::Have {
                block_id,
                flags,
                form,
                indices,
            } => {
                BlockHash::encode(block_id, out)?;
                encode_have_indices(*flags, *form, indices, out)
            }
            // A fieldless `repr(u8)` enum's discriminant is its declared value.
            Self::WantEnd {
                want_id,
                sent,
                reason,
                ..
            } => WantEndPayload::encode(&(*want_id, *sent, *reason as u8), out),
        }
    }

    fn decode_payload(
        message_type: u16,
        reader: &mut BoundedReader<'_>,
    ) -> Result<Self, WireError> {
        Ok(match message_type {
            message_type::HEADER_META => {
                let (header, binding, (coding, part_root, proposer_node, compact)) =
                    reader.read::<HeaderMetaPayload>()?;
                Self::HeaderMeta {
                    header,
                    binding,
                    coding,
                    part_root,
                    proposer_node,
                    compact,
                }
            }
            message_type::HEADER_ANNOUNCE => {
                let (header, binding, (coding, part_root, proposer_node, manifest)) =
                    reader.read::<HeaderAnnouncePayload>()?;
                Self::HeaderAnnounce {
                    header,
                    binding,
                    coding,
                    part_root,
                    proposer_node,
                    manifest,
                }
            }
            message_type::COMPACT_HINTS => {
                let (block_id, piece, bytes) = reader.read::<CompactHintsPayload>()?;
                Self::CompactHints {
                    block_id,
                    piece,
                    bytes,
                }
            }
            message_type::WANT | message_type::WANT_PAYLOAD => {
                let (want_id, block_id, stripe, requested) = reader.read::<WantPayload>()?;
                Self::Want {
                    want_id,
                    block_id,
                    stripe,
                    requested,
                    form: if message_type == message_type::WANT {
                        PartForm::Proven
                    } else {
                        PartForm::Payload
                    },
                }
            }
            message_type::WANT_SLICES => {
                let (want_id, block_id, stripe, requested, masks) =
                    reader.read::<WantSlicesPayload>()?;
                Self::WantSlices {
                    want_id,
                    block_id,
                    stripe,
                    requested,
                    masks,
                }
            }
            message_type::PART_SLICES => {
                let (want_id, block_id, index, reply) = reader.read::<PartSlicesPayload>()?;
                Self::PartSlices {
                    want_id,
                    block_id,
                    index,
                    reply,
                }
            }
            message_type::STRIPE_DONE => {
                let (block_id, stripe) = reader.read::<StripeDonePayload>()?;
                Self::StripeDone { block_id, stripe }
            }
            message_type::BLOCK_DONE => Self::BlockDone {
                block_id: reader.read::<BlockDonePayload>()?,
            },
            message_type::INTEREST => {
                let (block_id, stripe, op) = reader.read::<InterestPayload>()?;
                Self::Interest(Interest {
                    block_id,
                    stripe,
                    op,
                })
            }
            message_type::NO_PUSH => Self::NoPush {
                block_id: reader.read::<NoPushPayload>()?,
            },
            message_type::PART => {
                let (block_id, index, siblings, payload) = reader.read::<PartPayload>()?;
                Self::Part {
                    block_id,
                    index,
                    siblings,
                    payload,
                }
            }
            message_type::PART_PAYLOAD => {
                let (block_id, index, payload) = reader.read::<BarePartPayload>()?;
                Self::PartPayload {
                    block_id,
                    index,
                    payload,
                }
            }
            message_type::HAVE => {
                let (block_id, (flags, form, indices)) = reader.read::<HavePayload>()?;
                Self::Have {
                    block_id,
                    flags,
                    form,
                    indices,
                }
            }
            message_type::WANT_END
            | message_type::WANT_PAYLOAD_END
            | message_type::WANT_SLICES_END => {
                let (want_id, sent, reason) = reader.read::<WantEndPayload>()?;
                Self::WantEnd {
                    want_id,
                    sent,
                    reason: WantEndReason::from_u8(reason)?,
                    form: match message_type {
                        message_type::WANT_END => PartForm::Proven,
                        message_type::WANT_PAYLOAD_END => PartForm::Payload,
                        _ => PartForm::Slices,
                    },
                }
            }
            other => return Err(WireError::UnknownMessageType(other)),
        })
    }

    fn max_heap_bytes(message_type: u16, payload_len: usize) -> usize {
        match message_type {
            message_type::HEADER_META => HeaderMetaPayload::max_heap_bytes(payload_len),
            message_type::HEADER_ANNOUNCE => HeaderAnnouncePayload::max_heap_bytes(payload_len),
            message_type::COMPACT_HINTS => CompactHintsPayload::max_heap_bytes(payload_len),
            message_type::PART => PartPayload::max_heap_bytes(payload_len),
            message_type::PART_PAYLOAD => BarePartPayload::max_heap_bytes(payload_len),
            message_type::WANT_SLICES => WantSlicesPayload::max_heap_bytes(payload_len),
            message_type::PART_SLICES => PartSlicesPayload::max_heap_bytes(payload_len),
            message_type::HAVE => HavePayload::max_heap_bytes(payload_len),
            _ => 0,
        }
    }
}

/// An item queued inside [`Bpv1FifoQueue`], preserving strict FIFO order across
/// `Part`s, `Have`s, and `WantEnd`s (decision-7). Items wait unencoded: the
/// writer encodes only the head of the queue.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DataQueueItem {
    /// A `HeaderMeta`, queued ahead of every item but earlier `HeaderMeta`s
    /// (bpv1-8). Cancellation never removes it.
    HeaderMeta(Box<Bpv1Message>),
    /// A metadata piece, queued ahead of every item but the `HeaderMeta`s and
    /// pieces already queued.
    Hints {
        /// Block consensus hash.
        block_id: block::Hash,
        /// The piece, encoded once for every peer.
        frame: PieceFrame,
    },
    /// A `Want` reply: a part belonging to `(block_id, stripe, index)` that
    /// may be cancelled before dequeue on `StripeDone`, `BlockDone`, or
    /// `Retire`.
    Part {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Stripe index.
        stripe: u32,
        /// The verified part to write. Its payload is shared with `BlockTable`.
        part: VerifiedPart,
        /// Whether the part goes with its proof.
        form: PartForm,
    },
    /// A `WantSlices` reply. It is cancelled as a `Part` is.
    Slices {
        /// The request that it answers.
        want_id: u32,
        /// Block consensus hash.
        block_id: block::Hash,
        /// Stripe index.
        stripe: u32,
        /// The slices that go.
        reply: SliceReply,
    },
    /// A pushed part and the single-index `Have` that must precede it.
    FlaggedPart {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Stripe index.
        stripe: u32,
        /// The verified part to write.
        part: VerifiedPart,
        /// Push and relay flags (decision-24).
        flags: HaveFlags,
        /// Index form for this one part.
        form: HaveForm,
        /// This node is relaying a proposer's seed.
        holder_push: bool,
    },
    /// A `Have` batch queued behind preceding parts (bpv1-26). A flagged
    /// `Have` queues ahead of the parts it flags (bpv1-72).
    Have {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Push and relay flags (decision-24).
        flags: HaveFlags,
        /// The smaller index form for the block's geometry (decision-33).
        form: HaveForm,
        /// Strictly increasing wire indices.
        indices: Vec<u32>,
    },
    /// A `WantEnd` queued behind all parts it answered (bpv1-29, bpv1-55).
    WantEnd {
        /// Request identifier being ended.
        want_id: u32,
        /// Parts sent for this `Want`.
        sent: u16,
        /// End reason.
        reason: WantEndReason,
        /// How the `Want` asked for its parts.
        form: PartForm,
    },
}

impl DataQueueItem {
    /// Encodes the item's wire frame. A flagged part also needs its prefix.
    pub fn encode(&self) -> Option<Frame> {
        match self {
            Self::HeaderMeta(message) => encode_frame(message.as_ref()).ok(),
            Self::Hints { frame, .. } => Some(Frame {
                message_type: message_type::COMPACT_HINTS,
                flags: 0,
                payload: frame.wire()[FRAME_HEADER_BYTES..].to_vec(),
            }),
            Self::Part {
                block_id,
                part,
                form: PartForm::Payload,
                ..
            } => encode_frame(&Bpv1Message::PartPayload {
                block_id: *block_id,
                index: part.index(),
                payload: part.wire_payload().to_vec(),
            })
            .ok(),
            Self::Part { block_id, part, .. } | Self::FlaggedPart { block_id, part, .. } => {
                Some(encode_part_frame(*block_id, part))
            }
            Self::Slices {
                want_id,
                block_id,
                reply,
                ..
            } => encode_frame(&Bpv1Message::PartSlices {
                want_id: *want_id,
                block_id: *block_id,
                index: reply.index,
                reply: reply.build()?,
            })
            .ok(),
            Self::Have {
                block_id,
                flags,
                form,
                indices,
            } => encode_have_frame(*block_id, *flags, *form, indices).ok(),
            Self::WantEnd {
                want_id,
                sent,
                reason,
                form,
            } => encode_frame(&Bpv1Message::WantEnd {
                want_id: *want_id,
                sent: *sent,
                reason: *reason,
                form: *form,
            })
            .ok(),
        }
    }

    /// Encodes the item for outbound transport delivery, sharing pre-encoded
    /// `Bytes` across peers for `Part` and `FlaggedPart` frames.
    pub(crate) fn encode_outbound(&self) -> Option<crate::zakura::transport::OutboundFrame> {
        use crate::zakura::transport::{OutboundFrame, PreEncodedFrame};
        // Retain at most one full metadata frame. Compare all fields before reusing bytes.
        if let Self::HeaderMeta(meta) = self {
            if std::env::var_os("WAVE_SHARED_META").is_some() {
                type Cache = Option<(Box<Bpv1Message>, bytes::Bytes)>;
                static LAST: std::sync::Mutex<Cache> = std::sync::Mutex::new(None);
                let mut last = LAST
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let bytes = match last.as_ref() {
                    Some((previous, bytes)) if previous == meta => bytes.clone(),
                    _ => {
                        let mut frame = vec![0; FRAME_HEADER_BYTES];
                        meta.encode_payload(&mut frame).ok()?;
                        let len = u32::try_from(frame.len() - FRAME_HEADER_BYTES).ok()?;
                        frame[..2].copy_from_slice(&message_type::HEADER_META.to_le_bytes());
                        frame[4..8].copy_from_slice(&len.to_le_bytes());
                        let bytes = bytes::Bytes::from(frame);
                        *last = Some((meta.clone(), bytes.clone()));
                        bytes
                    }
                };
                return Some(OutboundFrame::PreEncoded(PreEncodedFrame {
                    payload_len: bytes.len() - FRAME_HEADER_BYTES,
                    message_type: message_type::HEADER_META,
                    bytes,
                }));
            }
        }
        match self {
            Self::Hints { frame, .. } => {
                let bytes = frame.wire();
                Some(OutboundFrame::PreEncoded(PreEncodedFrame {
                    payload_len: bytes.len() - FRAME_HEADER_BYTES,
                    message_type: message_type::COMPACT_HINTS,
                    bytes,
                }))
            }
            Self::Part {
                block_id,
                part,
                form: PartForm::Payload,
                ..
            } => {
                let (bytes, payload_len) =
                    part.preencoded_payload_frame(*block_id, message_type::PART_PAYLOAD);
                Some(OutboundFrame::PreEncoded(PreEncodedFrame {
                    bytes,
                    message_type: message_type::PART_PAYLOAD,
                    payload_len,
                }))
            }
            Self::Part { block_id, part, .. } | Self::FlaggedPart { block_id, part, .. } => {
                let (bytes, payload_len) =
                    part.preencoded_wire_frame(*block_id, message_type::PART);
                Some(OutboundFrame::PreEncoded(PreEncodedFrame {
                    bytes,
                    message_type: message_type::PART,
                    payload_len,
                }))
            }
            _ => self.encode().map(OutboundFrame::Frame),
        }
    }

    /// Encodes the announcement preceding a flagged part.
    pub fn encode_prefix(&self) -> Result<Option<Frame>, WireError> {
        match self {
            Self::FlaggedPart {
                block_id,
                part,
                flags,
                form,
                ..
            } => encode_have_frame(*block_id, *flags, *form, &[part.index()]).map(Some),
            _ => Ok(None),
        }
    }
}

/// A push-flagged `Have` that a peer step emitted for the flagged parts
/// behind it. The session writes no `Have` item for it: each flagged part
/// queues as a [`DataQueueItem::FlaggedPart`] that carries its own one-index
/// copy of the flag (bpv1-72).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PushPrefix {
    block_id: block::Hash,
    flags: HaveFlags,
    form: HaveForm,
    indices: Vec<u32>,
}

impl PushPrefix {
    /// The prefix for a push-flagged `Have` of `indices`. One index takes
    /// the list form unless the block's bitmap is shorter than four bytes.
    pub fn new(block_id: block::Hash, flags: HaveFlags, form: HaveForm, indices: Vec<u32>) -> Self {
        let form = match form {
            HaveForm::Bitmap { len } if len < 4 => form,
            _ => HaveForm::List,
        };
        Self {
            block_id,
            flags,
            form,
            indices,
        }
    }

    /// The flagged part `part` of stripe `stripe` behind this prefix, or
    /// `None` when the prefix does not flag it.
    pub fn flagged_part(
        &self,
        block_id: block::Hash,
        stripe: u32,
        part: VerifiedPart,
        holder_push: bool,
    ) -> Option<DataQueueItem> {
        let covered =
            self.block_id == block_id && self.indices.binary_search(&part.index()).is_ok();
        covered.then_some(DataQueueItem::FlaggedPart {
            block_id,
            stripe,
            part,
            flags: self.flags,
            form: self.form,
            holder_push,
        })
    }
}

/// Encodes a `Have` frame from borrowed indices:
/// `block_id(32) || flags(1) || indices in form` (decision-33). It writes
/// into one buffer of the exact length and does not clone the indices.
pub fn encode_have_frame(
    block_id: block::Hash,
    flags: HaveFlags,
    form: HaveForm,
    indices: &[u32],
) -> Result<Frame, WireError> {
    let mut payload = Vec::with_capacity(32 + 1 + form.indices_len(indices.len()));
    payload.extend_from_slice(&block_id.0);
    encode_have_indices(flags, form, indices, &mut payload)?;
    Ok(Frame {
        message_type: message_type::HAVE,
        flags: 0,
        payload,
    })
}

/// Encodes `part` of `block_id` as a W2 `Part` frame:
/// `block_id(32) || index(4) || depth(1) || siblings(32 × depth) || payload`,
/// with the payload trimmed to `wire_len(index)` (decision-18).
pub fn encode_part_frame(block_id: block::Hash, part: &VerifiedPart) -> Frame {
    let siblings = part.siblings();
    let wire_payload = part.wire_payload();
    let mut payload = Vec::with_capacity(32 + 4 + 1 + siblings.len() * 32 + wire_payload.len());
    payload.extend_from_slice(&block_id.0);
    payload.extend_from_slice(&part.index().to_le_bytes());
    // A verified part's proof depth is at most `W2_MAX_PROOF_DEPTH`, which fits a byte.
    payload.push(siblings.len() as u8);
    for sib in siblings {
        payload.extend_from_slice(sib);
    }
    payload.extend_from_slice(wire_payload);
    Frame {
        message_type: message_type::PART,
        flags: 0,
        payload,
    }
}

/// Two private tree proposals can use the same final-hop queue. Remember
/// the first local push even when its queue temporarily drains.
#[derive(Debug)]
struct TreePair {
    height: u32,
    first: block::Hash,
    second: Option<block::Hash>,
    burst: u8,
}

impl TreePair {
    /// During contention, give the second branch at least one in four
    /// holder slots. A solitary branch can use every available slot.
    fn choose(&mut self, items: &VecDeque<DataQueueItem>) -> usize {
        let Some(second) = self.second else {
            return 0;
        };
        let mut first_at = None;
        let mut second_at = None;
        for (at, item) in items.iter().enumerate() {
            // Preserve FIFO across announcements, seeds, the short stripe,
            // and any other block. Each flagged push stays indivisible.
            let DataQueueItem::FlaggedPart {
                block_id,
                stripe: 0..=60,
                holder_push: true,
                ..
            } = item
            else {
                break;
            };
            if *block_id == self.first {
                first_at.get_or_insert(at);
            } else if *block_id == second {
                second_at.get_or_insert(at);
            } else {
                break;
            }
            if let (Some(a), Some(b)) = (first_at, second_at) {
                if self.burst >= 3 {
                    self.burst = 0;
                    return b;
                }
                self.burst += 1;
                return a;
            }
        }
        self.burst = 0;
        0
    }
}

/// Output queue for one BPv1 data stream (decision-7).
///
/// `Serve` responses, pushed parts, `Have` announcements, and
/// `WantEnd`s all enqueue here, so `WantEnd`-behind-parts (bpv1-29) and
/// `Have`-behind-parts (bpv1-26) hold by construction. The queue never refuses
/// an item: send-once and the live-`Want` limit bound what it holds, and the
/// transport's output gate bounds the encoded bytes (bpv1-51, bpv1-55).
#[derive(Debug, Default)]
pub struct Bpv1FifoQueue {
    items: VecDeque<DataQueueItem>,
    part_bytes: usize,
    pair: Option<Box<TreePair>>,
}

impl Bpv1FifoQueue {
    /// Track at most two same-height blocks per peer. A third block keeps
    /// its FIFO position. A later height starts a new comparison.
    pub(super) fn note_tree_push(&mut self, id: block::Hash, height: u32) {
        if let Some(pair) = self.pair.as_mut() {
            if height == pair.height && id != pair.first && pair.second.is_none() {
                pair.second = Some(id);
            }
            if height <= pair.height {
                return;
            }
        }
        self.pair = Some(Box::new(TreePair {
            height,
            first: id,
            second: None,
            burst: 0,
        }));
    }

    /// Payload bytes of the queued parts (`queue.bytes`).
    pub fn part_bytes(&self) -> usize {
        self.part_bytes
    }

    /// Total queued items.
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Whether the queue is empty.
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Queues `item` behind every queued item.
    pub fn push_back(&mut self, item: DataQueueItem) {
        self.part_bytes += Self::bytes(&item);
        self.items.push_back(item);
    }

    /// Queues a `HeaderMeta` ahead of every queued item except earlier
    /// `HeaderMeta`s, so it precedes all of its block's traffic (bpv1-8).
    pub fn push_header_meta(&mut self, message: Box<Bpv1Message>) {
        let at = self
            .items
            .iter()
            .take_while(|item| matches!(item, DataQueueItem::HeaderMeta(_)))
            .count();
        self.items.insert(at, DataQueueItem::HeaderMeta(message));
    }

    /// Queues a metadata piece ahead of every part, `Have` and `WantEnd`.
    pub(super) fn push_hints(&mut self, block_id: block::Hash, frame: PieceFrame) {
        let at = self
            .items
            .iter()
            .take_while(|item| {
                matches!(
                    item,
                    DataQueueItem::HeaderMeta(_) | DataQueueItem::Hints { .. }
                )
            })
            .count();
        self.items
            .insert(at, DataQueueItem::Hints { block_id, frame });
    }

    /// Cancels the queued unsent piece `piece` of `block_id`, which the peer
    /// sent meanwhile.
    pub(super) fn cancel_hints(&mut self, block_id: block::Hash, piece: usize) -> usize {
        self.remove(|item| {
            matches!(item, DataQueueItem::Hints { block_id: b, frame }
                if *b == block_id && frame.piece() == piece)
        })
    }

    /// Queues the holder push `item` in the peer's stripe rotation: stripe
    /// `s` ranks `(s + offset) % stripes`. The item goes ahead of the first
    /// queued holder push of the same block with a later rank, and so ahead
    /// of every item queued behind that push, `Have`s and seeds included.
    /// With no such push it queues last. Holders give each peer a different
    /// first stripe, so every stripe reaches each peer at an even pace
    /// (Plan 14). Any other item queues as [`Self::push_back`] does.
    pub fn push_holder_interleaved(&mut self, item: DataQueueItem, offset: u32, stripes: u32) {
        let DataQueueItem::FlaggedPart {
            block_id,
            stripe,
            holder_push: true,
            ..
        } = &item
        else {
            return self.push_back(item);
        };
        let stripes = stripes.max(1);
        let rank = |stripe: u32| (stripe % stripes + offset % stripes) % stripes;
        let (block_id, new_rank) = (*block_id, rank(*stripe));
        let at = self.items.iter().position(|queued| {
            matches!(queued, DataQueueItem::FlaggedPart {
                block_id: b, stripe: s, holder_push: true, ..
            } if *b == block_id && rank(*s) > new_rank)
        });
        match at {
            Some(at) => {
                self.part_bytes += Self::bytes(&item);
                self.items.insert(at, item);
            }
            None => self.push_back(item),
        }
    }

    /// Pops the next item to write. When the head is a holder push, the
    /// first queued `Want` reply, a `Part` or a `WantEnd`, goes first, so
    /// pushes never delay a pull's reply (Plan 15 Fix 3.3). Replies keep
    /// their order, so a `WantEnd` still follows the parts it answered.
    pub fn pop_for_write(&mut self) -> Option<DataQueueItem> {
        let head_is_holder_push = matches!(
            self.items.front(),
            Some(DataQueueItem::FlaggedPart {
                holder_push: true,
                ..
            })
        );
        if !head_is_holder_push {
            return self.pop_front();
        }
        let reply = self.items.iter().position(|item| {
            matches!(
                item,
                DataQueueItem::Part { .. }
                    | DataQueueItem::Slices { .. }
                    | DataQueueItem::WantEnd { .. }
            )
        });
        let at = reply.unwrap_or_else(|| {
            self.pair
                .as_mut()
                .map_or(0, |pair| pair.choose(&self.items))
        });
        if at == 0 {
            return self.pop_front();
        }
        let item = self.items.remove(at)?;
        self.part_bytes -= Self::bytes(&item);
        Some(item)
    }

    /// Pops the next item in strict FIFO order.
    pub fn pop_front(&mut self) -> Option<DataQueueItem> {
        let item = self.items.pop_front()?;
        self.part_bytes -= Self::bytes(&item);
        Some(item)
    }

    /// Cancels queued unsent `Part`s of `(block_id, stripe)` (on `StripeDone`, bpv1-38).
    /// Returns the number of cancelled parts. Never removes `WantEnd`s.
    pub fn cancel_stripe(&mut self, block_id: block::Hash, stripe: u32) -> usize {
        self.remove(|item| {
            matches!(item, DataQueueItem::Part { block_id: b, stripe: s, .. }
                | DataQueueItem::Slices { block_id: b, stripe: s, .. }
                | DataQueueItem::FlaggedPart { block_id: b, stripe: s, .. }
                if *b == block_id && *s == stripe)
        })
    }

    /// Cancels the queued unsent push of part `index` of `block_id`
    /// (03 §5.4). Returns the number of cancelled parts.
    pub fn cancel_push(&mut self, block_id: block::Hash, index: u32) -> usize {
        self.remove(|item| {
            matches!(item, DataQueueItem::FlaggedPart { block_id: b, part, .. }
                if *b == block_id && part.index() == index)
        })
    }

    /// Purges queued unsent `Part`s and `Have`s for `block_id` (on `BlockDone` or
    /// `Retire`, bpv1-38, bpv1-46). Never removes `HeaderMeta`s or `WantEnd`s.
    pub fn purge_block(&mut self, block_id: block::Hash, include_haves: bool) -> usize {
        if let Some(pair) = self.pair.as_mut() {
            if pair.first == block_id {
                if let Some(next) = pair.second.take() {
                    pair.first = next;
                    pair.burst = 0;
                } else {
                    self.pair = None;
                }
            } else if pair.second == Some(block_id) {
                pair.second = None;
                pair.burst = 0;
            }
        }
        self.remove(|item| match item {
            DataQueueItem::Part { block_id: b, .. }
            | DataQueueItem::Slices { block_id: b, .. }
            | DataQueueItem::FlaggedPart { block_id: b, .. } => *b == block_id,
            // The peer holds the whole block, or the block retired.
            DataQueueItem::Hints { block_id: b, .. } => *b == block_id,
            DataQueueItem::Have { block_id: b, .. } => include_haves && *b == block_id,
            DataQueueItem::HeaderMeta(_) | DataQueueItem::WantEnd { .. } => false,
        })
    }

    fn remove(&mut self, mut cancel: impl FnMut(&DataQueueItem) -> bool) -> usize {
        let before = self.items.len();
        let mut freed = 0;
        self.items.retain(|item| {
            let drop = cancel(item);
            if drop {
                freed += Self::bytes(item);
            }
            !drop
        });
        self.part_bytes -= freed;
        before - self.items.len()
    }

    fn bytes(item: &DataQueueItem) -> usize {
        match item {
            DataQueueItem::Part { part, .. } | DataQueueItem::FlaggedPart { part, .. } => {
                part.wire_payload().len()
            }
            DataQueueItem::Slices { reply, .. } => reply.len(),
            DataQueueItem::HeaderMeta(_)
            | DataQueueItem::Hints { .. }
            | DataQueueItem::Have { .. }
            | DataQueueItem::WantEnd { .. } => 0,
        }
    }
}

#[cfg(test)]
mod frame_cap_registry_tests {
    /// Section 8's registry row states these caps.
    #[test]
    fn frame_caps_match_the_registry() {
        assert_eq!(
            (super::CONTROL_FRAME_CAP, super::DATA_FRAME_CAP),
            match zakura_chain::block::MAX_BLOCK_BYTES {
                32_000_000 => (59, 2_080_011),
                64_000_000 => (59, 2_170_123),
                128_000_000 => (59, 2_333_963),
                256_000_000 => (59, 2_596_107),
                _ => (59, 2_071_819),
            },
            "update the section 8 registry row with the caps"
        );
    }
}

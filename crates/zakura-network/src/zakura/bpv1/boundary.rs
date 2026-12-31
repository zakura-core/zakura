//! Block timings by hash and peer, for the partial-overlap experiment.
//!
//! `WAVE_BOUNDARY_TRACE` picks a bounded share of the connections. Both ends
//! pick the same ones, so each traced frame has a sender line
//! (`frame_sent`, from the connection task) and a receiver line
//! (`frame_arrived`). They match on block, kind, index and stream offsets.
//! [`BlockStages`] logs one line per block that names the stages this node
//! never reached. Times on two hosts still carry both clocks' errors.

use std::collections::VecDeque;

use zakura_chain::block;
use zakura_quic::{FrameArrival, FrameTag, NodeId};
use zakura_rt::time::Instant;

use crate::zakura::{handshake::FRAME_HEADER_BYTES, transport::Frame, ZakuraPeerId};

use super::{
    overlap::overlap,
    peer::RecvPartPrefix,
    service::parse_header,
    slices::MAX_MASK_BYTES,
    wire::{message_type, PartForm, BPV1_CONTROL_KIND, BPV1_DATA_KIND, SLICES_HEAD_BYTES},
};

/// This node, if it traces its BPv1 frames to and from `peer`.
pub(in crate::zakura) fn traces(
    kind: u16,
    local: Option<NodeId>,
    peer: &ZakuraPeerId,
) -> Option<NodeId> {
    let share = overlap().traced;
    if share == 0 || !matches!(kind, BPV1_CONTROL_KIND | BPV1_DATA_KIND) {
        return None;
    }
    let peer = peer.node_id()?;
    local.filter(|local| samples(share, local, &peer))
}

/// Whether `share` in 256 connections include this one. Both ends agree.
pub(super) fn samples(share: u16, a: &NodeId, b: &NodeId) -> bool {
    let (low, high) = if a.as_bytes() <= b.as_bytes() {
        (a, b)
    } else {
        (b, a)
    };
    let mut hash = blake3::Hasher::new();
    hash.update(low.as_bytes()).update(high.as_bytes());
    u16::from(hash.finalize().as_bytes()[0]) < share
}

/// Names one encoded frame of `local`, or `None` if it carries no block.
pub(in crate::zakura) fn encoded_tag(local: NodeId, frame: &[u8]) -> Option<FrameTag> {
    let (header, payload) = frame.split_at_checked(FRAME_HEADER_BYTES)?;
    tag(local, u16::from_le_bytes([header[0], header[1]]), payload)
}

fn tag(local: NodeId, message: u16, payload: &[u8]) -> Option<FrameTag> {
    let hash = |at: usize| {
        let bytes = payload.get(at..at + 32)?.try_into().ok()?;
        Some(block::Hash(bytes))
    };
    let index = |at: usize| {
        let bytes = payload.get(at..at + 4)?.try_into().ok()?;
        Some(u32::from_le_bytes(bytes))
    };
    let (kind, block_id, index) = match message {
        message_type::HEADER_META | message_type::HEADER_ANNOUNCE => {
            let len = usize::from(u16::from_le_bytes(payload.get(..2)?.try_into().ok()?));
            let header = parse_header(payload.get(2..2 + len)?)?;
            let kind = match message {
                message_type::HEADER_META => "header_meta",
                _ => "header_announce",
            };
            (kind, header.hash(), None)
        }
        message_type::COMPACT_HINTS => {
            let piece = payload.get(32..34)?.try_into().ok()?;
            let piece = u16::from_le_bytes(piece);
            ("compact_hints", hash(0)?, Some(u32::from(piece)))
        }
        message_type::PART => ("part", hash(0)?, index(32)),
        message_type::PART_PAYLOAD => ("part_payload", hash(0)?, index(32)),
        message_type::PART_SLICES => ("part_slices", hash(4)?, index(36)),
        message_type::HAVE => ("have", hash(0)?, None),
        // The index of a request or stop is its stripe.
        message_type::WANT => ("want", hash(4)?, index(36)),
        message_type::WANT_PAYLOAD => ("want_payload", hash(4)?, index(36)),
        message_type::WANT_SLICES => ("want_slices", hash(4)?, index(36)),
        message_type::STRIPE_DONE => ("stripe_done", hash(0)?, index(32)),
        message_type::BLOCK_DONE => ("block_done", hash(0)?, None),
        message_type::NO_PUSH => ("no_push", hash(0)?, None),
        message_type::INTEREST => ("interest", hash(0)?, index(32)),
        _ => return None,
    };
    Some(FrameTag {
        local,
        block_id: block_id.to_string().into(),
        kind,
        index,
    })
}

/// Logs when the bytes of `frame` arrived at `local` from `peer`.
pub(in crate::zakura) fn trace_arrival(
    local: NodeId,
    frame: &Frame,
    arrival: Option<FrameArrival>,
    stream: u64,
    peer: &ZakuraPeerId,
) {
    let Some(tag) = tag(local, frame.message_type, &frame.payload) else {
        return;
    };
    let now = zakura_rt::time::Instant::now();
    let ago = |at: zakura_rt::time::Instant| {
        u64::try_from(now.saturating_duration_since(at).as_micros()).unwrap_or(u64::MAX)
    };
    let released = arrival.as_ref().and_then(|arrival| arrival.delivered);
    let missing = match (&arrival, released) {
        (None, _) => "offsets,released,woken",
        (_, None) => "released",
        _ => "",
    };
    tracing::debug!(target: "bpv1_stage", block_id = %tag.block_id,
        local = ?tag.local, peer = ?peer.node_id(), kind = tag.kind, index = tag.index,
        stream,
        start = arrival.as_ref().map(|arrival| arrival.offsets.start),
        end = arrival.as_ref().map(|arrival| arrival.offsets.end),
        released_first_ago_us = released.map(|(first, _)| ago(first)),
        released_last_ago_us = released.map(|(_, last)| ago(last)),
        woken_first_ago_us = arrival.as_ref().map(|arrival| ago(arrival.woken.0)),
        woken_last_ago_us = arrival.as_ref().map(|arrival| ago(arrival.woken.1)),
        missing, "frame_arrived");
}

/// A point one block passes at one node, in the usual order.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(usize)]
pub(super) enum Stage {
    /// This node published its own solution.
    Published,
    /// The first metadata was decoded.
    Metadata,
    /// The header chain answered for the header.
    HeaderChecked,
    /// The coinbase commitment matched the metadata.
    Authenticated,
    /// The block table admitted the block.
    Admitted,
    /// Every piece of a split announcement's hints arrived.
    Hints,
    /// The pool lookup started.
    LookupStarted,
    /// The pool lookup finished.
    LookupFinished,
    /// The first request for whole parts left for the writer.
    Requested,
    /// The first standing request to a peer other than the proposer.
    Subscribed,
    /// The first demand to the proposer for parts that no peer holds.
    Demanded,
    /// The first request for slices.
    RequestedSlices,
    /// The first verified part from a peer was stored.
    FirstPart,
    /// The last verified part from a peer was stored.
    LastPart,
    /// The whole body was assembled.
    Body,
    /// The verifier returned its verdict.
    Verdict,
}

const STAGES: [(Stage, &str); 16] = [
    (Stage::Published, "published"),
    (Stage::Metadata, "metadata"),
    (Stage::HeaderChecked, "header_checked"),
    (Stage::Authenticated, "authenticated"),
    (Stage::Admitted, "admitted"),
    (Stage::Hints, "hints"),
    (Stage::LookupStarted, "lookup_started"),
    (Stage::LookupFinished, "lookup_finished"),
    (Stage::Requested, "requested"),
    (Stage::Subscribed, "subscribed"),
    (Stage::Demanded, "demanded"),
    (Stage::RequestedSlices, "requested_slices"),
    (Stage::FirstPart, "first_part"),
    (Stage::LastPart, "last_part"),
    (Stage::Body, "body"),
    (Stage::Verdict, "verdict"),
];

/// The most blocks one node records at once.
const MAX_BLOCKS: usize = 16;

/// The most part frames that one block records.
const MAX_PART_FRAMES: usize = 1 << 14;

/// One frame with a part, or with slices of one, that a peer sent.
#[derive(Clone, Debug)]
#[cfg_attr(
    not(test),
    allow(dead_code, reason = "only the replay counts repair bytes")
)]
pub(super) struct PartFrame {
    pub(super) at: Instant,
    pub(super) form: PartForm,
    /// The part's wire index.
    pub(super) index: u32,
    /// The frame's bytes, with its header.
    pub(super) bytes: usize,
    /// The first bytes of the slices' reply, which hold its mask.
    pub(super) mask: Vec<u8>,
}

/// The repair traffic of one block at this node.
#[derive(Clone, Debug, Default)]
pub(super) struct Repair {
    /// Every part frame, with those that nobody asked for.
    pub(super) frames: Vec<PartFrame>,
    /// The part frames past [`MAX_PART_FRAMES`].
    pub(super) unrecorded: usize,
    /// The bytes of every request for parts, with the interest messages.
    pub(super) request_bytes: usize,
}

#[derive(Debug)]
struct BlockTimes {
    block_id: block::Hash,
    /// The peer whose metadata came first.
    peer: Option<NodeId>,
    at: [Option<Instant>; STAGES.len()],
    repair: Repair,
}

/// Each recent block's stages at this node.
#[derive(Debug, Default)]
pub(super) struct BlockStages {
    blocks: VecDeque<BlockTimes>,
}

impl BlockStages {
    /// Records that `block_id` reached `stage`. A repeated stage keeps its
    /// first time, except [`Stage::LastPart`].
    pub(super) fn reached(
        &mut self,
        block_id: block::Hash,
        stage: Stage,
        peer: Option<NodeId>,
        now: Instant,
    ) {
        // `Stage` is a fieldless `repr(usize)` enum, so the cast is its index.
        let slot = &mut self.block(block_id, peer, now).at[stage as usize];
        if stage == Stage::LastPart {
            *slot = Some(now);
        } else {
            slot.get_or_insert(now);
        }
    }

    /// Records a part frame that arrived.
    pub(super) fn part_arrived(&mut self, part: &RecvPartPrefix, now: Instant) {
        let repair = &mut self.block(part.block_id, None, now).repair;
        if repair.frames.len() == MAX_PART_FRAMES {
            repair.unrecorded = repair.unrecorded.saturating_add(1);
            return;
        }
        let mask = match part.form {
            PartForm::Slices => {
                let reply = part.payload.get(SLICES_HEAD_BYTES..).unwrap_or_default();
                reply[..reply.len().min(MAX_MASK_BYTES)].to_vec()
            }
            _ => Vec::new(),
        };
        repair.frames.push(PartFrame {
            at: now,
            form: part.form,
            index: part.index,
            bytes: FRAME_HEADER_BYTES + part.payload.len(),
            mask,
        });
    }

    /// Records that a request of `bytes` for parts left for the writer.
    pub(super) fn requested(&mut self, block_id: block::Hash, bytes: usize, now: Instant) {
        let repair = &mut self.block(block_id, None, now).repair;
        repair.request_bytes = repair.request_bytes.saturating_add(bytes);
    }

    /// The record of `block_id`. A new one can displace the oldest.
    fn block(
        &mut self,
        block_id: block::Hash,
        peer: Option<NodeId>,
        now: Instant,
    ) -> &mut BlockTimes {
        let known = self.blocks.iter().position(|b| b.block_id == block_id);
        let at = known.unwrap_or_else(|| {
            if self.blocks.len() == MAX_BLOCKS {
                if let Some(oldest) = self.blocks.pop_front() {
                    oldest.log(now);
                }
            }
            self.blocks.push_back(BlockTimes {
                block_id,
                peer,
                at: [None; STAGES.len()],
                repair: Repair::default(),
            });
            self.blocks.len() - 1
        });
        &mut self.blocks[at]
    }

    /// The repair traffic of one recorded block.
    #[cfg(test)]
    pub(super) fn repair(&self, block_id: &block::Hash) -> Option<Repair> {
        let block = self.blocks.iter().find(|b| b.block_id == *block_id)?;
        Some(block.repair.clone())
    }

    /// Each stage's name and time for one recorded block.
    #[cfg(test)]
    pub(super) fn times(&self, block_id: &block::Hash) -> Vec<(&'static str, Option<Instant>)> {
        self.blocks
            .iter()
            .filter(|times| times.block_id == *block_id)
            .flat_map(|times| STAGES.iter().zip(times.at))
            .map(|((_, name), at)| (*name, at))
            .collect()
    }

    /// Logs and forgets a block that retired.
    pub(super) fn retired(&mut self, block_id: &block::Hash, now: Instant) {
        if let Some(at) = self.blocks.iter().position(|b| b.block_id == *block_id) {
            if let Some(times) = self.blocks.remove(at) {
                times.log(now);
            }
        }
    }
}

impl BlockTimes {
    /// The stages with their age at `now`, and the stages that never came.
    fn summary(&self, now: Instant) -> (String, String) {
        let (mut seen, mut missing) = (Vec::new(), Vec::new());
        for ((_, name), at) in STAGES.iter().zip(self.at) {
            match at {
                Some(at) => seen.push(format!(
                    "{name}:{}",
                    now.saturating_duration_since(at).as_micros()
                )),
                None => missing.push(*name),
            }
        }
        (seen.join(","), missing.join(","))
    }

    fn log(&self, now: Instant) {
        let (ago_us, missing) = self.summary(now);
        tracing::debug!(target: "bpv1_stage", block_id = %self.block_id, peer = ?self.peer,
            %ago_us, %missing, part_frames = self.repair.frames.len(),
            part_bytes = self.repair.frames.iter().map(|frame| frame.bytes).sum::<usize>(),
            unrecorded = self.repair.unrecorded, request_bytes = self.repair.request_bytes,
            "block_stages");
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::zakura::{
        bpv1::wire::Bpv1Message,
        wire_codec::{encode_frame, message_suite::MessageSample},
    };

    fn node(byte: u8) -> NodeId {
        zakura_quic::NodeSecretKey::from_bytes(&[byte; 32]).public()
    }

    #[test]
    fn both_ends_sample_the_same_connections() {
        let nodes: Vec<_> = (1..=24).map(node).collect();
        let mut picked = 0;
        for a in &nodes {
            for b in &nodes {
                assert_eq!(samples(64, a, b), samples(64, b, a));
                assert!(samples(256, a, b) && !samples(0, a, b));
                picked += usize::from(samples(64, a, b));
            }
        }
        // A quarter of 576 pairs, with room for the hash.
        assert!((72..216).contains(&picked), "{picked}");
    }

    #[test]
    fn every_block_frame_has_a_name() {
        let mut kinds = std::collections::BTreeSet::new();
        for message in Bpv1Message::samples() {
            let block = match &message {
                // The samples' headers are not real ones.
                Bpv1Message::HeaderMeta { .. }
                | Bpv1Message::HeaderAnnounce { .. }
                | Bpv1Message::WantEnd { .. } => None,
                Bpv1Message::Want { block_id, .. }
                | Bpv1Message::StripeDone { block_id, .. }
                | Bpv1Message::BlockDone { block_id }
                | Bpv1Message::NoPush { block_id }
                | Bpv1Message::Interest(super::super::interest::Interest { block_id, .. })
                | Bpv1Message::Part { block_id, .. }
                | Bpv1Message::WantSlices { block_id, .. }
                | Bpv1Message::PartSlices { block_id, .. }
                | Bpv1Message::PartPayload { block_id, .. }
                | Bpv1Message::CompactHints { block_id, .. }
                | Bpv1Message::Have { block_id, .. } => Some(block_id.to_string()),
            };
            let frame = encode_frame(&message).unwrap();
            let named = tag(node(1), frame.message_type, &frame.payload);
            assert_eq!(
                named.as_ref().map(|tag| tag.block_id.to_string()),
                block,
                "{message:?}"
            );
            if let (Some(tag), Bpv1Message::Part { index, .. }) = (&named, &message) {
                assert_eq!(tag.index, Some(*index));
            }
            if let (Some(tag), Bpv1Message::Want { stripe, .. }) = (&named, &message) {
                assert_eq!(tag.index, Some(*stripe));
            }
            kinds.extend(named.map(|tag| tag.kind));
        }
        assert_eq!(kinds.len(), 12, "{kinds:?}");
        assert!(encoded_tag(node(1), &[8, 0, 0]).is_none());
    }

    #[test]
    fn a_header_meta_frame_is_named_by_its_header() {
        use zakura_chain::serialization::{ZcashDeserializeInto, ZcashSerialize};
        let block: std::sync::Arc<block::Block> = zakura_test::vectors::BLOCK_MAINNET_1_BYTES
            .zcash_deserialize_into()
            .unwrap();
        let header = block.header.zcash_serialize_to_vec().unwrap();
        let mut payload = u16::try_from(header.len()).unwrap().to_le_bytes().to_vec();
        payload.extend(&header);
        payload.extend([0; 40]);
        let named = tag(node(1), message_type::HEADER_META, &payload).unwrap();
        assert_eq!(*named.block_id, *block.hash().to_string());
        assert!(tag(node(1), message_type::HEADER_META, &payload[..99]).is_none());
    }

    #[test]
    fn a_block_names_the_stages_it_never_reached() {
        let t = Instant::now();
        let id = block::Hash([3; 32]);
        let mut stages = BlockStages::default();
        let ms = Duration::from_millis;
        stages.reached(id, Stage::Metadata, Some(node(1)), t);
        stages.reached(id, Stage::Metadata, Some(node(2)), t + ms(5));
        stages.reached(id, Stage::FirstPart, None, t + ms(6));
        stages.reached(id, Stage::LastPart, None, t + ms(6));
        stages.reached(id, Stage::LastPart, None, t + ms(8));
        assert_eq!(stages.blocks[0].peer, Some(node(1)));
        let (seen, missing) = stages.blocks[0].summary(t + ms(10));
        assert_eq!(seen, "metadata:10000,first_part:4000,last_part:2000");
        assert_eq!(
            missing,
            "published,header_checked,authenticated,admitted,hints,lookup_started,lookup_finished,requested,subscribed,demanded,requested_slices,body,verdict"
        );
        for byte in 0..40 {
            stages.reached(block::Hash([byte; 32]), Stage::Body, None, t);
        }
        assert_eq!(stages.blocks.len(), MAX_BLOCKS);
        stages.retired(&block::Hash([39; 32]), t);
        assert_eq!(stages.blocks.len(), MAX_BLOCKS - 1);
    }

    #[test]
    fn stage_order_matches_the_table() {
        for (at, (stage, _)) in STAGES.iter().enumerate() {
            assert_eq!(*stage as usize, at);
        }
    }
}

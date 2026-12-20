use super::events::BlockSupplier;

use super::{state::*, wire::DecodedBlockPayload, *};
use zakura_node_services::block_memory::{
    Admission, AdmissionFailure, BlockHandle, DecodedBlockPool, OwnedBlock,
};

#[derive(Clone, Debug)]
pub(crate) struct ReorderBuffer {
    blocks: BTreeMap<block::Height, BufferedBlock>,
    released: Vec<BodyId>,
    buffered_bytes: u64,
    decoded_attributed_memory_bytes: u64,
}

impl ReorderBuffer {
    pub(super) fn new() -> Self {
        Self {
            blocks: BTreeMap::new(),
            released: Vec::new(),
            buffered_bytes: 0,
            decoded_attributed_memory_bytes: 0,
        }
    }

    #[cfg(test)]
    pub(super) fn retained_ids(&self) -> impl Iterator<Item = BodyId> + '_ {
        self.blocks.values().map(|entry| entry.body.id)
    }

    pub(super) fn take_released(&mut self) -> Vec<BodyId> {
        std::mem::take(&mut self.released)
    }

    pub(super) fn buffered_bytes(&self) -> u64 {
        self.buffered_bytes
    }

    /// Update the buffered-byte total.
    fn set_buffered_bytes(&mut self, bytes: u64) {
        self.buffered_bytes = bytes;
    }

    pub(super) fn decoded_attributed_memory_bytes(&self) -> u64 {
        self.decoded_attributed_memory_bytes
    }

    #[cfg(test)]
    pub(super) fn decoded_attributed_memory_bytes_scanned(&self) -> u64 {
        self.blocks
            .values()
            .map(|buffered| buffered.body.decoded_attributed_memory_size_bytes())
            .fold(0u64, u64::saturating_add)
    }

    pub(super) fn len(&self) -> usize {
        self.blocks.len()
    }

    /// Each buffered body, read from the map.
    #[cfg(any(test, zakura_sim))]
    pub(super) fn ownership(
        &self,
        payloads: &BTreeMap<BodyId, BufferedBlockBody>,
    ) -> Vec<RetainedBody> {
        self.blocks
            .iter()
            .map(|(height, buffered)| RetainedBody {
                payload_id: buffered.body.id.0,
                policy_decoded_bytes: buffered.body.decoded_bytes,
                height: *height,
                owner: buffered.owner,
                bytes: buffered.bytes,
                admitted_estimate_bytes: buffered.admitted_estimate_bytes,
                allocation: payloads[&buffered.body.id].allocation(),
                decoded_attributed_memory_bytes: payloads[&buffered.body.id]
                    .measured_decoded_attributed_memory_bytes(),
            })
            .collect()
    }

    pub(super) fn contains(&self, height: block::Height) -> bool {
        self.blocks.contains_key(&height)
    }

    pub(super) fn contains_at_or_above(&self, height: block::Height) -> bool {
        self.blocks.range(height..).next().is_some()
    }

    pub(super) fn hash(&self, height: block::Height) -> Option<block::Hash> {
        self.blocks.get(&height).map(|buffered| buffered.hash)
    }

    /// Buffer a received body with its wire `bytes` size.
    ///
    /// Retained bodies carry no wire-budget charge (the resident look-ahead gate
    /// bounds them via `buffered_bytes`), so an insert can never fail on budget.
    #[cfg(test)]
    pub(super) fn insert(
        &mut self,
        height: block::Height,
        block: Arc<block::Block>,
        bytes: u64,
        peer: ZakuraPeerId,
    ) -> ReorderInsertResult {
        let previous_block_hash = block.header.previous_block_hash;
        self.insert_body(
            super::test_work_owner(),
            zakura_header_chain::SourceId::from_digest([1; 32]),
            height,
            block.hash(),
            previous_block_hash,
            BodyFacts {
                id: BodyId(u64::from(height.0) + 1),
                decoded_bytes: block.attributed_memory_size_bytes(),
                raw_wire_bytes: None,
            },
            bytes,
            None,
            BlockSupplier { peer, conn_id: 0 },
        )
    }

    /// Buffer a received body, keeping raw block bytes when the peer routine can
    /// provide them so non-contiguous backlog does not retain decoded blocks.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn insert_body(
        &mut self,
        owner: zakura_header_chain::BodyWorkOwner,
        source: zakura_header_chain::SourceId,
        height: block::Height,
        hash: block::Hash,
        previous_block_hash: block::Hash,
        body: BodyFacts,
        bytes: u64,
        admitted_estimate_bytes: Option<u64>,
        supplier: BlockSupplier,
    ) -> ReorderInsertResult {
        if self.blocks.contains_key(&height) {
            return ReorderInsertResult::Duplicate;
        }

        let decoded_attributed_memory_size_bytes = body.decoded_attributed_memory_size_bytes();
        self.blocks.insert(
            height,
            BufferedBlock {
                owner,
                source,
                hash,
                previous_block_hash,
                body,
                bytes,
                admitted_estimate_bytes,
                supplier,
            },
        );
        self.set_buffered_bytes(self.buffered_bytes.saturating_add(bytes));
        self.decoded_attributed_memory_bytes = self
            .decoded_attributed_memory_bytes
            .saturating_add(decoded_attributed_memory_size_bytes);
        ReorderInsertResult::Inserted
    }

    pub(super) fn drain_contiguous_prefix(
        &mut self,
        verified_block_tip: block::Height,
    ) -> Vec<DrainedBlock> {
        let mut released = Vec::new();
        let mut next = match next_height(verified_block_tip) {
            Some(next) => next,
            None => return released,
        };

        while let Some(buffered) = self.blocks.remove(&next) {
            self.set_buffered_bytes(self.buffered_bytes.saturating_sub(buffered.bytes));
            self.decoded_attributed_memory_bytes = self
                .decoded_attributed_memory_bytes
                .saturating_sub(buffered.body.decoded_attributed_memory_size_bytes());
            released.push(DrainedBlock {
                owner: buffered.owner,
                source: buffered.source,
                height: next,
                hash: buffered.hash,
                previous_block_hash: buffered.previous_block_hash,
                body: buffered.body,
                bytes: buffered.bytes,
                admitted_estimate_bytes: buffered.admitted_estimate_bytes,
                supplier: buffered.supplier,
            });
            let Some(after) = next_height(next) else {
                break;
            };
            next = after;
        }

        released
    }

    /// Drop every buffered body and return the total bytes they held (the
    /// retained-size accounting the resident view reads; not a budget charge).
    pub(crate) fn clear(&mut self) -> u64 {
        self.drop_from(block::Height::MIN)
    }

    /// Drop buffered bodies at or below `through` and return the bytes they held.
    pub(crate) fn drop_through(&mut self, through: block::Height) -> u64 {
        let heights: Vec<_> = self
            .blocks
            .range(..=through)
            .map(|(height, _)| *height)
            .collect();
        let mut released = 0u64;
        for height in heights {
            if let Some(buffered) = self.blocks.remove(&height) {
                self.released.push(buffered.body.id);
                self.set_buffered_bytes(self.buffered_bytes.saturating_sub(buffered.bytes));
                self.decoded_attributed_memory_bytes = self
                    .decoded_attributed_memory_bytes
                    .saturating_sub(buffered.body.decoded_attributed_memory_size_bytes());
                released = released.saturating_add(buffered.bytes);
            }
        }
        released
    }

    /// Drop buffered bodies at or above `from` and return the bytes they held.
    pub(crate) fn drop_from(&mut self, from: block::Height) -> u64 {
        let heights: Vec<_> = self
            .blocks
            .range(from..)
            .map(|(height, _)| *height)
            .collect();
        let mut released = 0u64;
        for height in heights {
            if let Some(buffered) = self.blocks.remove(&height) {
                self.released.push(buffered.body.id);
                self.set_buffered_bytes(self.buffered_bytes.saturating_sub(buffered.bytes));
                self.decoded_attributed_memory_bytes = self
                    .decoded_attributed_memory_bytes
                    .saturating_sub(buffered.body.decoded_attributed_memory_size_bytes());
                released = released.saturating_add(buffered.bytes);
            }
        }
        released
    }
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(super) enum ReorderInsertResult {
    Inserted,
    Duplicate,
}

/// One block released from the contiguous reorder prefix, still in whatever
/// buffered form it was held in (raw bytes for backlog entries), so draining
/// into `applying` never forces a decode.
#[derive(Clone, Debug)]
pub(super) struct DrainedBlock {
    pub(super) owner: zakura_header_chain::BodyWorkOwner,
    pub(super) source: zakura_header_chain::SourceId,
    pub(super) height: block::Height,
    pub(super) hash: block::Hash,
    pub(super) previous_block_hash: block::Hash,
    pub(super) body: BodyFacts,
    pub(super) bytes: u64,
    pub(super) admitted_estimate_bytes: Option<u64>,
    pub(super) supplier: BlockSupplier,
}

/// One retained body, as the owner snapshots read it.
#[cfg(any(test, zakura_sim))]
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct RetainedBody {
    /// Runtime identity of this body.
    pub payload_id: u64,
    /// Decoded size recorded by policy at its last materialization or demotion.
    pub policy_decoded_bytes: u64,
    /// The body's height.
    pub height: block::Height,
    /// The request the body answered.
    pub owner: zakura_header_chain::BodyWorkOwner,
    /// Wire bytes.
    pub bytes: u64,
    /// The size estimate the body's request reserved at admission. `None` for
    /// a body admitted on its wire size with no request estimate.
    pub admitted_estimate_bytes: Option<u64>,
    /// The address of the allocation that identifies the body: its raw frame
    /// payload when one is kept, else its decoded block. Two holders that
    /// share one allocation report the same address.
    pub allocation: usize,
    /// The attributed size of the decoded block the body holds, measured
    /// from the block. 0 for raw bytes.
    pub decoded_attributed_memory_bytes: u64,
}

#[derive(Clone, Debug)]
struct BufferedBlock {
    owner: zakura_header_chain::BodyWorkOwner,
    source: zakura_header_chain::SourceId,
    hash: block::Hash,
    previous_block_hash: block::Hash,
    body: BodyFacts,
    bytes: u64,
    /// The size estimate the body's request reserved at admission. `None` for a
    /// body admitted on its wire size with no request estimate. Wire bytes minus
    /// this is the hint's error, which the look-ahead bound accounts for.
    admitted_estimate_bytes: Option<u64>,
    /// The peer that delivered this body, so an apply rejection can be attributed
    /// back to it for misbehavior scoring.
    supplier: BlockSupplier,
}

/// Identity of one payload retained by sequencer IO.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(super) struct BodyId(pub(super) u64);

/// Value-only body facts used by sequencing decisions.
#[derive(Clone, Copy, Debug)]
pub(super) struct BodyFacts {
    pub(super) id: BodyId,
    pub(super) decoded_bytes: u64,
    pub(super) raw_wire_bytes: Option<usize>,
}

impl BodyFacts {
    pub(super) fn decoded_attributed_memory_size_bytes(&self) -> u64 {
        self.decoded_bytes
    }

    pub(super) fn is_decoded(&self) -> bool {
        self.decoded_bytes > 0
    }

    /// Decide whether IO must discard a decoded copy while keeping raw bytes.
    pub(super) fn retain_for_backlog_in_place(&mut self) -> bool {
        if self.raw_wire_bytes.is_some() && self.decoded_bytes > 0 {
            self.decoded_bytes = 0;
            true
        } else {
            false
        }
    }
}

/// A payload effect that IO applies after a completed policy transition.
#[derive(Clone, Copy, Debug)]
pub(super) enum PayloadChange {
    KeepRaw(BodyId),
    Release(BodyId),
    /// The body left the sequencer while the driver still holds its
    /// submission. IO drops the payload, and the lease for the
    /// `decoded_bytes` the driver's block holds rides with that block until
    /// the block leaves the pipeline or its last holder drops (F-902).
    Detach {
        id: BodyId,
        decoded_bytes: u64,
    },
}

#[derive(Clone, Debug)]
pub(super) enum BufferedBlockBody {
    RawFramePayload(DecodedBlockPayload),
    // Only tests hand the sequencer a decoded body without its raw bytes.
    #[cfg_attr(not(test), allow(dead_code))]
    Decoded {
        block: BlockHandle,
        decoded_attributed_memory_size_bytes: u64,
    },
    DecodedWithRawFramePayload {
        block: BlockHandle,
        raw_frame_payload: DecodedBlockPayload,
        decoded_attributed_memory_size_bytes: u64,
    },
}

impl BufferedBlockBody {
    #[cfg(test)]
    pub(super) fn from_decoded_block(
        block: Arc<block::Block>,
        raw_frame_payload: Option<DecodedBlockPayload>,
    ) -> Self {
        let decoded_attributed_memory_size_bytes = block.attributed_memory_size_bytes();
        let block = block.into();
        match raw_frame_payload {
            Some(raw_frame_payload) => BufferedBlockBody::DecodedWithRawFramePayload {
                block,
                raw_frame_payload,
                decoded_attributed_memory_size_bytes,
            },
            None => BufferedBlockBody::Decoded {
                block,
                decoded_attributed_memory_size_bytes,
            },
        }
    }

    /// The body a peer routine hands the sequencer for `block`, which it decoded
    /// from `raw_frame_payload`. The caller holds a
    /// [`charge_decoded_handoff`](super::sequencer_task::charge_decoded_handoff)
    /// charge, so the block fits under [`BS_MAX_DECODED_SUBMISSION_WINDOW_BYTES`].
    /// A routine without that charge hands over the raw frame payload alone, and
    /// the sequencer decodes it when it submits it (#1522).
    ///
    /// One cap holds at every height, because the input queue is not the
    /// checkpoint window.
    pub(super) fn for_handoff(block: OwnedBlock, raw_frame_payload: DecodedBlockPayload) -> Self {
        let decoded_attributed_memory_size_bytes = block.decoded_bytes();
        BufferedBlockBody::DecodedWithRawFramePayload {
            block: BlockHandle::Owned(block),
            raw_frame_payload,
            decoded_attributed_memory_size_bytes,
        }
    }

    pub(super) fn decoded_attributed_memory_size_bytes(&self) -> u64 {
        match self {
            BufferedBlockBody::RawFramePayload(_) => 0,
            BufferedBlockBody::Decoded {
                decoded_attributed_memory_size_bytes,
                ..
            }
            | BufferedBlockBody::DecodedWithRawFramePayload {
                decoded_attributed_memory_size_bytes,
                ..
            } => *decoded_attributed_memory_size_bytes,
        }
    }

    /// Drop the decoded copy when raw bytes remain available for later decoding.
    pub(super) fn retain_for_backlog_in_place(&mut self) {
        if let BufferedBlockBody::DecodedWithRawFramePayload {
            raw_frame_payload, ..
        } = self
        {
            *self = BufferedBlockBody::RawFramePayload(raw_frame_payload.clone());
        }
    }

    /// The address of the allocation that identifies this body: its raw frame
    /// payload when one is kept, else its decoded block. Demoting a body to its
    /// raw payload, or caching a decode, keeps the address, and two holders
    /// that share one allocation report the same address.
    #[cfg(any(test, zakura_sim))]
    pub(super) fn allocation(&self) -> usize {
        match self {
            BufferedBlockBody::RawFramePayload(raw_frame_payload)
            | BufferedBlockBody::DecodedWithRawFramePayload {
                raw_frame_payload, ..
            } => raw_frame_payload.allocation(),
            BufferedBlockBody::Decoded { block, .. } => match block {
                BlockHandle::Shared(block) => Arc::as_ptr(block).addr(),
                BlockHandle::Owned(_) => std::ptr::from_ref(block.header()).addr(),
            },
        }
    }

    /// The attributed size of the decoded block this body holds, measured
    /// from the block rather than read from the stored size. 0 for raw bytes.
    #[cfg(any(test, zakura_sim))]
    pub(super) fn measured_decoded_attributed_memory_bytes(&self) -> u64 {
        match self {
            BufferedBlockBody::RawFramePayload(_) => 0,
            BufferedBlockBody::Decoded { block, .. }
            | BufferedBlockBody::DecodedWithRawFramePayload { block, .. } => {
                block.attributed_memory_size_bytes()
            }
        }
    }

    /// This body's decoded block when another handle, such as detached
    /// verifier work, still holds it after the body lets go.
    pub(super) fn decoded_block_held_elsewhere(&self) -> Option<OwnedBlock> {
        match self {
            BufferedBlockBody::RawFramePayload(_) => None,
            BufferedBlockBody::Decoded { block, .. }
            | BufferedBlockBody::DecodedWithRawFramePayload { block, .. } => block
                .owned()
                .filter(|block| block.has_other_holders())
                .cloned(),
        }
    }

    /// Whether this body currently holds a decoded block.
    #[cfg(test)]
    pub(super) fn is_decoded(&self) -> bool {
        !matches!(self, BufferedBlockBody::RawFramePayload(_))
    }

    /// Return the decoded block, decoding from the retained raw bytes if needed
    /// and caching the decoded copy in place (the entry enters the decode
    /// window; `retain_for_backlog_in_place` is the matching downgrade).
    /// A refused decode keeps the raw bytes for a later attempt.
    pub(super) fn decoded_block(
        &mut self,
        pool: &DecodedBlockPool,
        admission: Admission,
    ) -> Result<BlockHandle, DecodeRefusal> {
        match self {
            BufferedBlockBody::Decoded { block, .. }
            | BufferedBlockBody::DecodedWithRawFramePayload { block, .. } => Ok(block.clone()),
            BufferedBlockBody::RawFramePayload(payload) => {
                let block =
                    pool.try_admit(payload.decode_block(), admission)
                        .map_err(|rejected| DecodeRefusal {
                            reason: rejected.reason,
                            decoded_bytes: rejected.decoded_bytes,
                        })?;
                let decoded_attributed_memory_size_bytes = block.decoded_bytes();
                let block = BlockHandle::Owned(block);
                *self = BufferedBlockBody::DecodedWithRawFramePayload {
                    block: block.clone(),
                    raw_frame_payload: payload.clone(),
                    decoded_attributed_memory_size_bytes,
                };
                Ok(block)
            }
        }
    }
}

/// Why the pool refused a body's decoded block, and the block's measured size.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(super) struct DecodeRefusal {
    pub(super) reason: AdmissionFailure,
    /// Attributed bytes of the refused decoded block.
    pub(super) decoded_bytes: u64,
}

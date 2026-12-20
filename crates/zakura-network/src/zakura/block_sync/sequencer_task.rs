//! The Sequencer's own serial task (Sequencer task boundary split).
//!
//! Sequencer task moves the consensus-critical commit pipeline (`Sequencer`: reorder →
//! applying → `SubmitBlock` → apply-finished) off the reactor's single thread
//! and into this spawned serial task. The reactor keeps issuance, peer matching,
//! serving, and the producer; peer routines forward block bodies over a bounded
//! body input channel, while the reactor forwards progress-critical control
//! events over a non-blocking control channel. The reactor learns committed
//! progress back over a non-blocking `watch` ([`SequencerView`]).
//!
//! The task has two halves. [`SequencerState`] decides body acceptance, frontier
//! advance and reset, apply-completion handling, body retry, submission retry, and
//! required evidence, and returns each decision's shared-resource effects as
//! [`SequencerOperation`]s. [`SequencerIO`] owns the input channels, the input-queue
//! accounting, the work queue, the peer registry, the action
//! channel, the committed throughput meter, the view `watch`, timers, and traces.
//! It feeds each input to the state, runs the returned operations in order, and
//! publishes the view.
//!
//! A body's ownership moves in three steps. A peer routine charges the input-queue
//! counters when it queues a [`SequencedBody`]. IO releases that charge when it
//! receives the body, then retains the payload in `SequencerPayloads`. State
//! keeps the corresponding identity and size facts. IO applies the payload
//! operations that state emits at frontier, reset, and completion boundaries.
//! A submitted body also lives in the driver's `SubmitBlock` action, and
//! the `Sequencer` keeps its in-flight charge until the exact completion arrives.
//! A body that leaves the sequencer first detaches: IO drops its payload, and
//! the pool lease for the driver's decoded block rides with that block.

use zakura_node_services::block_memory::{
    Admission, AdmissionFailure, BlockHandle, DecodedBlockPool, OwnedBlock,
};
use zakura_rt::sync::atomic::{AtomicU64, Ordering};

use super::{
    admission::PoolShortfall,
    events::*,
    peer_registry::{retry_deadline_instant, PeerRegistry},
    reactor::ActionClass,
    reorder::BufferedBlockBody,
    sequencer::*,
    state::*,
    work_queue::WorkQueue,
    *,
};
use std::collections::BTreeSet;

mod state;
#[cfg(any(test, feature = "p2p-fuzz"))]
pub use state::{
    replay_sequencer_evidence_bytes, replay_sequencer_order_bytes, replay_sequencer_reset_bytes,
    SequencerReplaySummary,
};

mod trace;

use state::{BodyAcceptance, ReceivedBody, SequencerOperation, SequencerState};

/// A received body a peer routine matched (or accepted unmatched) and forwards
/// to the commit pipeline. This is the only bounded Sequencer input: a slow
/// verifier can backpressure body intake, but must not block apply/frontier
/// control events that release budget and drive the next scheduling reaction.
///
/// The body keeps its decoded block only while the decoded budget had room
/// for it at the handoff (see [`BufferedBlockBody::for_handoff`]). Otherwise
/// it holds the raw frame payload, so a slow verifier can't fill the queue
/// with `submitted_apply_limit` decoded block graphs (#1522).
#[derive(Debug)]
pub(super) struct SequencedBody {
    pub(super) owner: zakura_header_chain::BodyWorkOwner,
    pub(super) source: zakura_header_chain::SourceId,
    pub(super) height: block::Height,
    pub(super) hash: block::Hash,
    pub(super) previous_block_hash: block::Hash,
    pub(super) body: BufferedBlockBody,
    pub(super) bytes: u64,
    /// The size estimate this body's request reserved at admission. `None` for
    /// a body admitted on its wire size with no request estimate.
    pub(super) admitted_estimate_bytes: Option<u64>,
    pub(super) supplier: BlockSupplier,
    pub(super) received_at: Instant,
    /// Pool lease carried from request credit through sequencer retention
    /// (`decision-4`). `None` when block sync runs without a `MemoryPool`.
    pub(super) body_lease: Option<crate::zakura::memory::PoolLease>,
    /// How long the request this body completed took, for the look-ahead cap.
    pub(super) fetch_elapsed: Option<Duration>,
    queue_accounting: SequencerInputAccounting,
}

/// A handed-off body's decoded bytes, charged to the input queue before the body
/// exists. Dropping it returns the charge. [`Self::hand_over`] moves the charge to
/// the [`SequencedBody`] that holds the decoded block.
#[derive(Debug)]
#[must_use = "dropping the charge returns its room"]
pub(super) struct DecodedHandoffCharge {
    input_decoded_attributed_memory_bytes: Arc<AtomicU64>,
    decoded_bytes: u64,
}

impl DecodedHandoffCharge {
    /// End this owner's release obligation, because a new [`SequencedBody`] takes it.
    pub(super) fn hand_over(mut self) {
        self.decoded_bytes = 0;
    }
}

impl Drop for DecodedHandoffCharge {
    fn drop(&mut self) {
        release_atomic_bytes(
            &self.input_decoded_attributed_memory_bytes,
            self.decoded_bytes,
        );
    }
}

/// Charges a handed-off body's `decoded_bytes` to the input queue when the
/// queue, `applying` and the body fit under
/// [`BS_MAX_DECODED_SUBMISSION_WINDOW_BYTES`], and returns that charge.
///
/// The charge comes before the check, so routines that hand off at once each
/// count the others' bodies, and no two take the same room. A routine whose
/// check fails takes its charge back. Its body keeps only raw bytes and never
/// enters the decoded pool, so a refusal fires no capacity wakeup.
///
/// The sequencer task publishes a body's decoded bytes in `applying` before it
/// releases the body's input-queue charge, so a body that moves between the
/// two is always counted.
pub(super) fn charge_decoded_handoff(
    input_decoded_attributed_memory_bytes: &Arc<AtomicU64>,
    view: &watch::Receiver<SequencerView>,
    decoded_bytes: u64,
) -> Option<DecodedHandoffCharge> {
    let queued = input_decoded_attributed_memory_bytes
        .fetch_add(decoded_bytes, Ordering::AcqRel)
        .saturating_add(decoded_bytes);
    let charge = DecodedHandoffCharge {
        input_decoded_attributed_memory_bytes: input_decoded_attributed_memory_bytes.clone(),
        decoded_bytes,
    };
    (queued.saturating_add(view.borrow().applying_decoded_attributed_memory_bytes)
        <= BS_MAX_DECODED_SUBMISSION_WINDOW_BYTES)
        .then_some(charge)
}

impl SequencedBody {
    /// Queue `body`, charging its wire bytes and decoded bytes to the input
    /// queue.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new_queued(
        owner: zakura_header_chain::BodyWorkOwner,
        source: zakura_header_chain::SourceId,
        height: block::Height,
        hash: block::Hash,
        previous_block_hash: block::Hash,
        body: BufferedBlockBody,
        bytes: u64,
        admitted_estimate_bytes: Option<u64>,
        peer: ZakuraPeerId,
        received_at: Instant,
        input_bytes: Arc<AtomicU64>,
        input_decoded_attributed_memory_bytes: Arc<AtomicU64>,
    ) -> Self {
        add_atomic_bytes(
            &input_decoded_attributed_memory_bytes,
            body.decoded_attributed_memory_size_bytes(),
        );
        Self::new_handed_off(
            owner,
            source,
            height,
            hash,
            previous_block_hash,
            body,
            bytes,
            admitted_estimate_bytes,
            BlockSupplier { peer, conn_id: 0 },
            received_at,
            input_bytes,
            input_decoded_attributed_memory_bytes,
        )
    }

    /// Queue `body`, whose decoded bytes [`charge_decoded_handoff`] already
    /// charged to the input queue, and charge its wire bytes.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new_handed_off(
        owner: zakura_header_chain::BodyWorkOwner,
        source: zakura_header_chain::SourceId,
        height: block::Height,
        hash: block::Hash,
        previous_block_hash: block::Hash,
        body: BufferedBlockBody,
        bytes: u64,
        admitted_estimate_bytes: Option<u64>,
        supplier: BlockSupplier,
        received_at: Instant,
        input_bytes: Arc<AtomicU64>,
        input_decoded_attributed_memory_bytes: Arc<AtomicU64>,
    ) -> Self {
        let decoded_attributed_memory_size_bytes = body.decoded_attributed_memory_size_bytes();
        Self {
            owner,
            source,
            height,
            hash,
            previous_block_hash,
            body,
            bytes,
            admitted_estimate_bytes,
            supplier,
            received_at,
            body_lease: None,
            fetch_elapsed: None,
            queue_accounting: SequencerInputAccounting::new(
                input_bytes,
                bytes,
                input_decoded_attributed_memory_bytes,
                decoded_attributed_memory_size_bytes,
            ),
        }
    }

    /// Transfer this body out of queue ownership before processing it.
    #[cfg(test)]
    pub(super) fn leave_queue(&mut self) {
        self.queue_accounting.release();
    }

    /// Move this body's input-queue charge out of it, so the caller releases
    /// the charge once the body's next holder is published.
    fn take_queue_charge(&mut self) -> SequencerInputAccounting {
        self.queue_accounting.take()
    }

    /// The wire bytes this body charges to the input-queue counter: its size
    /// while queued, zero once it left the queue.
    #[cfg(test)]
    pub(super) fn queued_bytes(&self) -> u64 {
        if self.queue_accounting.active {
            self.queue_accounting.bytes
        } else {
            0
        }
    }
}

#[derive(Debug)]
struct SequencerInputAccounting {
    input_bytes: Arc<AtomicU64>,
    bytes: u64,
    input_decoded_attributed_memory_bytes: Arc<AtomicU64>,
    decoded_attributed_memory_size_bytes: u64,
    active: bool,
}

impl SequencerInputAccounting {
    /// Charge `bytes` to the input queue's wire counter, and take over the
    /// `decoded_attributed_memory_size_bytes` the caller already charged to its
    /// decoded counter.
    fn new(
        input_bytes: Arc<AtomicU64>,
        bytes: u64,
        input_decoded_attributed_memory_bytes: Arc<AtomicU64>,
        decoded_attributed_memory_size_bytes: u64,
    ) -> Self {
        add_atomic_bytes(&input_bytes, bytes);
        // Gauge increments commute, so concurrent charges and releases leave the
        // gauge equal to the counter. This lossy cast is metrics-only.
        metrics::gauge!("sync.block.sequencer_input.queued_bytes").increment(bytes as f64);
        Self {
            input_bytes,
            bytes,
            input_decoded_attributed_memory_bytes,
            decoded_attributed_memory_size_bytes,
            active: true,
        }
    }

    /// Move the charge into the returned value, leaving this one released.
    fn take(&mut self) -> Self {
        Self {
            input_bytes: self.input_bytes.clone(),
            bytes: self.bytes,
            input_decoded_attributed_memory_bytes: self
                .input_decoded_attributed_memory_bytes
                .clone(),
            decoded_attributed_memory_size_bytes: self.decoded_attributed_memory_size_bytes,
            active: std::mem::take(&mut self.active),
        }
    }

    fn release(&mut self) {
        if !std::mem::take(&mut self.active) {
            return;
        }
        release_atomic_bytes(&self.input_bytes, self.bytes);
        // This lossy cast is metrics-only.
        metrics::gauge!("sync.block.sequencer_input.queued_bytes").decrement(self.bytes as f64);
        release_atomic_bytes(
            &self.input_decoded_attributed_memory_bytes,
            self.decoded_attributed_memory_size_bytes,
        );
    }
}

impl Drop for SequencerInputAccounting {
    fn drop(&mut self) {
        self.release();
    }
}

/// Progress-critical Sequencer events forwarded by the reactor.
///
/// These locally-generated events must not sit behind downloaded bodies, so
/// they use a separate prioritized channel.
#[derive(Debug)]
pub(super) enum SequencerControlInput {
    /// Reauthorize compatible body work under the latest exact authority.
    WorkAuthorityRefreshed {
        authority: zakura_header_chain::BodyWorkAuthority,
    },
    /// Retire body work after the header-chain engine invalidates its lineage.
    BodyWorkEpochChanged {
        authority: zakura_header_chain::BodyWorkAuthority,
        frontiers: BlockSyncFrontiers,
    },
    /// Refresh the global CAS coordinate used only by synchronous state writes.
    StateVersionChanged(zakura_header_chain::StateVersion),
    /// A committed transition cleared the persistent alarm for this exact work.
    BodyAlarmCleared {
        scope: zakura_header_chain::BodyWorkAuthority,
        hash: block::Hash,
    },
    /// A verified-tip advance (frontier growth/commit).
    FrontierAdvance {
        frontiers: BlockSyncFrontiers,
        release_applied: bool,
    },
    /// A chain-tip reset (reorg/checkpoint/coalesced update). The two `peer_*`
    /// bools are the peer-outstanding-derived halves of the reset decision,
    /// precomputed by the reactor (which owns peer state); the task ORs them with
    /// its own Sequencer-internal predicates.
    FrontierReset {
        frontiers: BlockSyncFrontiers,
        preserve_active_successors: bool,
        /// `peers.any(outstanding.end_height() >= tip+1)` — half of
        /// `has_active_successor_after`.
        peer_has_successor_after: bool,
        /// `peers.any(outstanding.expected_hash(tip) is Some(h) && h != hash)` —
        /// the peer-outstanding clause of `reset_tip_conflicts_with_local_work`.
        peer_outstanding_conflicts_at_tip: bool,
    },
    /// A verifier apply completion.
    ApplyFinished {
        owner: Box<zakura_header_chain::BodyWorkOwner>,
        source: zakura_header_chain::SourceId,
        token: BlockApplyToken,
        height: block::Height,
        hash: block::Hash,
        outcome: BlockApplyOutcome,
        eligible_sources: BTreeSet<zakura_header_chain::SourceId>,
        persisted_availability: Option<zakura_header_chain::BodyUnavailableSummary>,
        semantic_completion: Option<(
            zakura_header_chain::BodyWorkOwner,
            zakura_header_chain::StateVersion,
        )>,
        /// The body-work epoch of the committed view that judged
        /// `semantic_completion`.
        committed_epoch: Option<zakura_header_chain::BodyWorkEpoch>,
    },
}

/// The progress view the reactor reacts to. A `watch` (latest-wins) send never
/// blocks, so the task never blocks on the reactor and the bounded input channel
/// cannot deadlock against it.
#[derive(Copy, Clone, Debug, PartialEq)]
pub(super) struct SequencerView {
    /// Accounting drift has permanently closed this request-budget generation.
    pub(super) accounting_closed: bool,
    pub(super) verified_tip: block::Height,
    pub(super) verified_hash: block::Hash,
    /// The top of the commit window above `verified_tip`
    /// ([`CommitWindow::top`](super::admission::CommitWindow::top)).
    pub(super) commit_window_top: block::Height,
    pub(super) download_floor: block::Height,
    pub(super) finalized: block::Height,
    /// Increments only when the task performs a destructive `reset_to`, so the
    /// reactor distinguishes an advance (drop outstanding *through* tip) from a
    /// reset (drop *all* outstanding).
    pub(super) reset_epoch: u64,
    /// Increments once per processed frontier/reset/apply input (NOT per accepted
    /// body). The reactor runs its heavy serving/producer/schedule reaction only
    /// when this advances: a pure body buffer/submit needs nothing but the
    /// forwarding peer's own reschedule, while a frontier advance, reset, or
    /// apply-finished must re-query and reschedule.
    pub(super) reaction_epoch: u64,
    pub(super) reorder_len: u64,
    pub(super) applying_len: u64,
    pub(super) reorder_buffered_bytes: u64,
    pub(super) applying_buffered_bytes: u64,
    pub(super) sequencer_input_decoded_attributed_memory_bytes: u64,
    pub(super) reorder_decoded_attributed_memory_bytes: u64,
    pub(super) applying_decoded_attributed_memory_bytes: u64,
    pub(super) active_pipeline_decoded_attributed_memory_bytes: u64,
    pub(super) unsubmitted_applying_count: u64,
    /// Submitted decoded bodies awaiting matching completion, including entries
    /// detached from `applying` but still retained by the driver.
    pub(super) in_flight_submission_count: u64,
    pub(super) in_flight_submission_bytes: u64,
    pub(super) committed_bytes_per_sec: u64,
    pub(super) committed_blocks_per_sec: u64,
}

/// Build the initial view from the startup frontiers and the node's commit
/// window, before the task runs.
pub(super) fn initial_view(
    frontiers: BlockSyncFrontiers,
    commit_window: &super::admission::CommitWindow,
) -> SequencerView {
    SequencerView {
        accounting_closed: false,
        verified_tip: frontiers.verified_block_tip,
        verified_hash: frontiers.verified_block_hash,
        commit_window_top: commit_window.top(frontiers.verified_block_tip),
        download_floor: frontiers.verified_block_tip,
        finalized: frontiers.finalized_height,
        reset_epoch: 0,
        reaction_epoch: 0,
        reorder_len: 0,
        applying_len: 0,
        reorder_buffered_bytes: 0,
        applying_buffered_bytes: 0,
        sequencer_input_decoded_attributed_memory_bytes: 0,
        reorder_decoded_attributed_memory_bytes: 0,
        applying_decoded_attributed_memory_bytes: 0,
        active_pipeline_decoded_attributed_memory_bytes: 0,
        unsubmitted_applying_count: 0,
        in_flight_submission_count: 0,
        in_flight_submission_bytes: 0,
        committed_bytes_per_sec: 0,
        committed_blocks_per_sec: 0,
    }
}

impl state::SequencerEvidence {
    /// The [`ActionClass`] of [`Self::into_action`]'s result.
    fn class(&self) -> ActionClass {
        match self {
            Self::RecordBodyUnavailable { .. } | Self::RecordBodyInvalid { .. } => {
                ActionClass::Required
            }
            Self::Misbehavior { .. } => ActionClass::Optional,
        }
    }

    fn metric_label(&self) -> &'static str {
        match self {
            Self::RecordBodyUnavailable { .. } => "record_body_unavailable",
            Self::RecordBodyInvalid { .. } => "record_body_invalid",
            Self::Misbehavior { .. } => "misbehavior",
        }
    }

    fn into_action(self) -> BlockSyncAction {
        match self {
            Self::RecordBodyUnavailable {
                expected_version,
                failure,
            } => BlockSyncAction::RecordBodyUnavailable {
                expected_version,
                failure,
            },
            Self::RecordBodyInvalid {
                expected_version,
                invalid,
            } => BlockSyncAction::RecordBodyInvalid {
                expected_version,
                invalid,
            },
            Self::Misbehavior { supplier, reason } => BlockSyncAction::Misbehavior {
                peer: supplier.peer,
                conn_id: Some(supplier.conn_id),
                reason,
            },
        }
    }
}

/// Pool lease shrink/release operations deferred until after holder-release
/// observation so payloads drop and report release before `PoolLease::drop`.
#[derive(Default)]
pub(super) struct DeferredLeaseSettlement {
    released: Vec<crate::zakura::memory::PoolLease>,
    /// Bodies kept raw, with their decoded block when another holder still
    /// holds it.
    shrink_to_wire: Vec<(super::reorder::BodyId, Option<OwnedBlock>)>,
    /// Bodies that left while another holder still holds their decoded
    /// block: the block, its decoded bytes and the body's lease. See
    /// [`keep_with_block`].
    still_held: Vec<(OwnedBlock, u64, crate::zakura::memory::PoolLease)>,
}

/// Runtime payload storage. Policy receives only identities and measured facts.
#[derive(Debug, Default)]
pub(super) struct SequencerPayloads {
    entries: std::collections::BTreeMap<super::reorder::BodyId, BufferedBlockBody>,
    /// Per-payload pool leases (`(wire_bytes, lease)`) following retained bodies
    /// until `PayloadChange::Release`, `PayloadChange::Detach` or teardown
    /// (`decision-4`).
    leases:
        std::collections::BTreeMap<super::reorder::BodyId, (u64, crate::zakura::memory::PoolLease)>,
    next_id: u64,
    /// The last payload that the decoded-block pool or its lease's consumer
    /// refused for capacity, with its admission and its decoded size.
    /// Decoding it again before both have room for that size would only
    /// repeat the refusal.
    capacity_refused: Option<(super::reorder::BodyId, Admission, u64)>,
}

/// Why [`SequencerPayloads::materialize`] could not hand out a decoded body.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum MaterializeError {
    /// The decoded-block pool refused the body.
    Admission(AdmissionFailure),
    /// A consumer refused to grow the body's lease to cover the decoded copy.
    /// The body stays raw, and the caller waits on the consumer.
    LeaseRefused(PoolShortfall),
}

pub(super) struct MaterializedBody {
    pub(super) block: BlockHandle,
    pub(super) decoded_bytes: u64,
    pub(super) newly_decoded_wire_bytes: Option<usize>,
}

impl SequencerPayloads {
    #[cfg(test)]
    pub(super) fn retained_ids(&self) -> impl Iterator<Item = super::reorder::BodyId> + '_ {
        self.entries.keys().copied()
    }

    /// Retain `body` and the lease that covers its `wire_bytes` and any
    /// decoded copy.
    pub(super) fn insert(
        &mut self,
        body: BufferedBlockBody,
        wire_bytes: u64,
        lease: Option<crate::zakura::memory::PoolLease>,
    ) -> super::reorder::BodyFacts {
        use super::reorder::{BodyFacts, BodyId};
        self.next_id = self
            .next_id
            .checked_add(1)
            .expect("sequencer payload identity exhausted");
        let id = BodyId(self.next_id);
        let raw_wire_bytes = match &body {
            BufferedBlockBody::RawFramePayload(raw)
            | BufferedBlockBody::DecodedWithRawFramePayload {
                raw_frame_payload: raw,
                ..
            } => Some(raw.block_len()),
            BufferedBlockBody::Decoded { .. } => None,
        };
        let facts = BodyFacts {
            id,
            decoded_bytes: body.decoded_attributed_memory_size_bytes(),
            raw_wire_bytes,
        };
        assert!(
            self.entries.insert(id, body).is_none(),
            "payload identities never repeat"
        );
        if let Some(lease) = lease {
            self.leases.insert(id, (wire_bytes, lease));
        }
        facts
    }

    /// Mutate/drop the payload entries without releasing or shrinking their
    /// pool leases yet, so callers can report holder releases before
    /// `PoolLease::drop` (which takes the pool mutex).
    pub(super) fn apply_entries(
        &mut self,
        changes: Vec<super::reorder::PayloadChange>,
    ) -> DeferredLeaseSettlement {
        use super::reorder::PayloadChange;
        let mut deferred = DeferredLeaseSettlement::default();
        for change in changes {
            match change {
                PayloadChange::KeepRaw(id) => {
                    let body = self
                        .entries
                        .get_mut(&id)
                        .expect("policy downgrades a retained payload");
                    let held = body.decoded_block_held_elsewhere();
                    body.retain_for_backlog_in_place();
                    deferred.shrink_to_wire.push((id, held));
                }
                PayloadChange::Release(id) => {
                    let body = self
                        .entries
                        .remove(&id)
                        .expect("policy releases a retained payload exactly once");
                    let decoded_bytes = body.decoded_attributed_memory_size_bytes();
                    self.leave(&body, decoded_bytes, id, &mut deferred);
                }
                PayloadChange::Detach { id, decoded_bytes } => {
                    let body = self
                        .entries
                        .remove(&id)
                        .expect("policy detaches a retained payload exactly once");
                    self.leave(&body, decoded_bytes, id, &mut deferred);
                }
            }
        }
        deferred
    }

    /// Settle the lease of `body`, which left the sequencer: it rides with
    /// the body's decoded block while another holder still holds the block,
    /// and releases otherwise.
    fn leave(
        &mut self,
        body: &BufferedBlockBody,
        decoded_bytes: u64,
        id: super::reorder::BodyId,
        deferred: &mut DeferredLeaseSettlement,
    ) {
        let Some((_, lease)) = self.leases.remove(&id) else {
            return;
        };
        match body.decoded_block_held_elsewhere() {
            Some(block) => deferred.still_held.push((block, decoded_bytes, lease)),
            None => deferred.released.push(lease),
        }
    }

    /// Finish shrinking and dropping pool leases whose payloads have already
    /// been downgraded or released by [`Self::apply_entries`].
    pub(super) fn settle_leases(&mut self, deferred: DeferredLeaseSettlement) {
        for (id, held) in deferred.shrink_to_wire {
            if let Some((wire_bytes, lease)) = self.leases.get_mut(&id) {
                let decoded = lease.bytes().saturating_sub(*wire_bytes);
                match held {
                    Some(block) if decoded > 0 => {
                        let part = lease.split(decoded).expect("the part fits the lease");
                        keep_with_block(block, part);
                    }
                    _ => lease.shrink_to(*wire_bytes),
                }
            }
        }
        for (block, decoded_bytes, mut lease) in deferred.still_held {
            // The raw bytes left with the body.
            lease.shrink_to(decoded_bytes);
            keep_with_block(block, lease);
        }
        drop(deferred.released);
    }

    /// Decode the payload `id` under `admission` when it is still raw, and borrow
    /// its charged block for a submission. A raw payload refused for capacity
    /// is not decoded again until the decoded-block pool has room for its
    /// decoded size and its lease has grown to cover it, so the caller reads
    /// both pools' capacity versions before this call.
    ///
    /// The body's lease grows to cover the decoded copy (`decision-4`), and
    /// [`lease_decoded_body`] picks the consumer that funds it. When no
    /// consumer can, the body stays raw, its lease returns to its wire bytes,
    /// and the error names the consumer to wait on.
    #[allow(clippy::unwrap_in_result)] // Ownership invariants must fail loudly.
    pub(super) fn materialize(
        &mut self,
        id: super::reorder::BodyId,
        pool: &DecodedBlockPool,
        admission: Admission,
        memory_pool: &crate::zakura::memory::MemoryPool,
    ) -> Result<MaterializedBody, MaterializeError> {
        let body = self
            .entries
            .get_mut(&id)
            .expect("policy names a retained payload");
        let newly_decoded_wire_bytes = match body {
            BufferedBlockBody::RawFramePayload(raw) => Some(raw.block_len()),
            _ => None,
        };
        let refused_decoded_bytes = self
            .capacity_refused
            .filter(|(refused, refused_admission, _)| {
                newly_decoded_wire_bytes.is_some()
                    && (*refused, *refused_admission) == (id, admission)
            })
            .map(|(_, _, decoded_bytes)| decoded_bytes);
        let mut funded = false;
        if let Some(decoded_bytes) = refused_decoded_bytes {
            if !pool.is_closed() && !pool.has_room_for(decoded_bytes, admission) {
                return Err(MaterializeError::Admission(AdmissionFailure::Capacity));
            }
            // The refusal measured the decoded size, so the lease grows
            // before the decode, and a refused lease costs no decode.
            if let Some((wire_bytes, lease)) = self.leases.get_mut(&id) {
                let target = wire_bytes.saturating_add(decoded_bytes);
                lease_decoded_body(lease, target, admission, memory_pool)
                    .map_err(MaterializeError::LeaseRefused)?;
                funded = true;
            }
        }
        let block = match body.decoded_block(pool, admission) {
            Ok(block) => block,
            Err(refusal) => {
                if refusal.reason == AdmissionFailure::Capacity {
                    self.capacity_refused = Some((id, admission, refusal.decoded_bytes));
                }
                if let Some((wire_bytes, lease)) = self.leases.get_mut(&id).filter(|_| funded) {
                    lease.shrink_to(*wire_bytes);
                }
                return Err(MaterializeError::Admission(refusal.reason));
            }
        };
        let decoded_bytes = body.decoded_attributed_memory_size_bytes();
        if let Some((wire_bytes, lease)) = self.leases.get_mut(&id) {
            let target = wire_bytes.saturating_add(decoded_bytes);
            if let Err(refused) = lease_decoded_body(lease, target, admission, memory_pool) {
                self.capacity_refused = Some((id, admission, decoded_bytes));
                body.retain_for_backlog_in_place();
                lease.shrink_to(*wire_bytes);
                return Err(MaterializeError::LeaseRefused(refused));
            }
        }
        Ok(MaterializedBody {
            block,
            decoded_bytes,
            newly_decoded_wire_bytes,
        })
    }
}

/// Grow `lease` to `target` bytes for a decoded body, and return the growth
/// that its consumer refused.
///
/// The reserved `Consumer::Consensus` funds the decoded submission window, so a
/// body on a bulk lease moves to Consensus here when it can.
///
/// - A commit-window body (`PipelineExempt`) always moves, so commit progress
///   never waits on bulk capacity (decision-6). Consensus holds one lease per
///   height, and admission's charge covers the decoded body, so the reserve
///   always fits it (mem-15). A Consensus refusal is an invariant breach:
///   block sync counts it, the simulator asserts it, and the body waits on
///   its bulk lease.
/// - A body above the commit window moves, or grows on Consensus, only while
///   [`FLOOR_CONSENSUS_HEADROOM_BYTES`](super::admission::FLOOR_CONSENSUS_HEADROOM_BYTES)
///   of Consensus stays free after it, so the floor can still lease
///   (liveness rule 2). Otherwise it grows on its bulk lease. The sequencer
///   submits bodies in height order, so a body above the window decodes
///   only after every commit-window body holds its lease. When the window
///   advances, the bodies that moved early are the new window's own. Bodies
///   above the window therefore never hold reserve bytes that a
///   commit-window height still needs.
fn lease_decoded_body(
    lease: &mut crate::zakura::memory::PoolLease,
    target: u64,
    admission: Admission,
    memory_pool: &crate::zakura::memory::MemoryPool,
) -> Result<(), PoolShortfall> {
    use crate::zakura::memory::Consumer;
    let exempt = admission == Admission::PipelineExempt;
    let headroom = if exempt {
        0
    } else {
        super::admission::FLOOR_CONSENSUS_HEADROOM_BYTES
    };
    if lease.consumer() == Consumer::BlockSync {
        let bytes = target.max(lease.bytes());
        // One pool call checks the body's bytes and the headroom together,
        // so concurrent leases can't spend the headroom between them.
        match memory_pool.try_acquire(
            Consumer::Consensus,
            lease.peer(),
            bytes.saturating_add(headroom),
        ) {
            Ok(mut consensus) => {
                consensus.shrink_to(bytes);
                if let Some(height) = lease.height() {
                    consensus.label_height(height);
                }
                *lease = consensus;
                return Ok(());
            }
            Err(_) if exempt => consensus_lease_refused(target),
            Err(_) => {}
        }
    }
    if target <= lease.bytes() {
        return Ok(());
    }
    let consumer = lease.consumer();
    let headroom = if consumer == Consumer::Consensus {
        headroom
    } else {
        0
    };
    let bytes = target
        .saturating_sub(lease.bytes())
        .saturating_add(headroom);
    lease
        .try_grow_to(target.saturating_add(headroom))
        .map_err(|_| {
            if exempt && consumer == Consumer::Consensus {
                consensus_lease_refused(target);
            }
            PoolShortfall { consumer, bytes }
        })?;
    lease.shrink_to(target);
    Ok(())
}

/// Hand `lease`, which covers `block`'s decoded bytes, to `block`, so it
/// lasts as long as the memory it covers (F-902).
///
/// The sequencer let go of `block`, but another holder still holds it: the
/// driver's submission, or detached verifier work such as a queued script
/// check after a failed apply. The lease ends when the block leaves the
/// pipeline, because the driver committed it or handed it to legacy fallback,
/// or when its last holder drops. The height no longer needs its Consensus
/// charge, because it is committed or its body is requested again, so the
/// lease moves to `Consumer::BlockSync` first, as a receive drain does
/// (mem-15). Only a full pool leaves part of it on Consensus.
///
/// A block that already left the pipeline belongs to state or legacy
/// fallback, so its lease drops here and moves nothing. The driver takes a
/// committed block out of the pipeline before it reports the commit.
fn keep_with_block(block: OwnedBlock, lease: crate::zakura::memory::PoolLease) {
    if block.in_pipeline() {
        block.keep_in_pipeline(super::work_queue::drain_on_block_sync(lease));
    }
}

/// Count a Consensus refusal for a commit-window body, which mem-15 rules out.
fn consensus_lease_refused(target: u64) {
    metrics::counter!("sync.block.consensus.lease_refused").increment(1);
    #[cfg(zakura_sim)]
    panic!("Consensus refused a {target}-byte commit-window body lease (mem-15)");
    #[cfg(not(zakura_sim))]
    let _ = target;
}

/// The serial commit-pipeline task's IO half. Owns [`SequencerState`], an
/// `Arc<WorkQueue>` clone, the peer registry, an action
/// sender clone, and the committed throughput meter. Runs the state's operations
/// and emits `SubmitBlock` / `Misbehavior` on the same action channel the reactor
/// uses. It settles request bytes only through the work queue.
pub(super) struct SequencerIO {
    state: SequencerState,
    payloads: SequencerPayloads,
    decoded_pool: DecodedBlockPool,
    decoded_capacity_blocked: Option<u64>,
    memory_pool: crate::zakura::memory::MemoryPool,
    /// The pool's capacity version when a lease refusal kept a body raw, the
    /// refused consumer, and the wait token that marks it waiting while
    /// contention caused the refusal (`02 §5`). The token ends while the
    /// task parks on the action channel; see [`end_pool_wait_token`].
    pool_capacity_blocked: Option<(
        u64,
        crate::zakura::memory::Consumer,
        Option<crate::zakura::memory::PoolWaitToken>,
    )>,
    /// `Consumer::BlockSync`'s benefit cap inputs, refreshed on `cap_ticks`.
    look_ahead: LookAheadCap,
    /// Whether an operator set `Consumer::BlockSync`'s cap, which the
    /// refresh then keeps.
    operator_capped: bool,
    retry_clock: Arc<dyn zakura_header_chain::Clock>,
    work: Arc<WorkQueue>,
    registry: Arc<PeerRegistry>,
    actions: mpsc::Sender<BlockSyncAction>,
    committed_throughput: ThroughputMeter,
    body_input_rx: mpsc::Receiver<SequencedBody>,
    control_input_rx: mpsc::UnboundedReceiver<SequencerControlInput>,
    _body_input_bytes: Arc<AtomicU64>,
    body_input_decoded_attributed_memory_bytes: Arc<AtomicU64>,
    view_tx: watch::Sender<SequencerView>,
    action_send_timeout: Duration,
    trace: ZakuraTrace,
    /// Receives holder changes and snapshots, in test and simulator builds.
    #[cfg(any(test, zakura_sim))]
    observer: super::block_sync_observe::ObserverSlot,
    /// The holders last reported to `observer`.
    #[cfg(any(test, zakura_sim))]
    observed_holders: Vec<(
        super::block_sync_observe::Holder,
        super::block_sync_observe::HeldBody,
    )>,
}

impl Drop for SequencerIO {
    fn drop(&mut self) {
        #[cfg(any(test, zakura_sim))]
        observe!(
            self.observer,
            super::block_sync_observe::BlockEvent::SequencerClosed
        );
        self.body_input_rx.close();
        let mut dropped_leases = Vec::new();
        while let Ok(mut body) = self.body_input_rx.try_recv() {
            #[cfg(any(test, zakura_sim))]
            self.observe_dequeued(&body);
            if let Some(lease) = body.body_lease.take() {
                dropped_leases.push(lease);
            }
        }
        #[cfg(any(test, zakura_sim))]
        self.observe_holders();
        self.payloads.entries.clear();
        #[cfg(any(test, zakura_sim))]
        self.observe_teardown();
        self.payloads.leases.clear();
        drop(dropped_leases);
    }
}

impl SequencerIO {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        sequencer: Sequencer,
        work: Arc<WorkQueue>,
        registry: Arc<PeerRegistry>,
        actions: mpsc::Sender<BlockSyncAction>,
        committed_throughput: ThroughputMeter,
        frontiers: BlockSyncFrontiers,
        current_scope: Option<zakura_header_chain::BodyWorkAuthority>,
        retry_jitter: crate::zakura::header_sync::SeededRetryJitter,
        retry_clock: Arc<dyn zakura_header_chain::Clock>,
        body_input_rx: mpsc::Receiver<SequencedBody>,
        control_input_rx: mpsc::UnboundedReceiver<SequencerControlInput>,
        body_input_bytes: Arc<AtomicU64>,
        body_input_decoded_attributed_memory_bytes: Arc<AtomicU64>,
        view_tx: watch::Sender<SequencerView>,
        action_send_timeout: Duration,
        trace: ZakuraTrace,
        decoded_pool: DecodedBlockPool,
    ) -> Self {
        Self {
            decoded_pool,
            decoded_capacity_blocked: None,
            memory_pool: work.memory_pool().clone(),
            pool_capacity_blocked: None,
            look_ahead: LookAheadCap::new(None),
            operator_capped: false,
            state: SequencerState::new(sequencer, frontiers, current_scope, retry_jitter),
            payloads: SequencerPayloads::default(),
            retry_clock,
            work,
            registry,
            actions,
            committed_throughput,
            body_input_rx,
            control_input_rx,
            _body_input_bytes: body_input_bytes,
            body_input_decoded_attributed_memory_bytes,
            view_tx,
            action_send_timeout,
            trace,
            #[cfg(any(test, zakura_sim))]
            observer: Default::default(),
            #[cfg(any(test, zakura_sim))]
            observed_holders: Vec::new(),
        }
    }

    /// This task, reporting to `observer`.
    #[cfg(any(test, zakura_sim))]
    pub(super) fn with_observer(
        mut self,
        observer: super::block_sync_observe::ObserverSlot,
    ) -> Self {
        self.observer = observer;
        self
    }

    /// Reports that `body` left the input queue.
    #[cfg(any(test, zakura_sim))]
    fn observe_dequeued(&self, body: &SequencedBody) {
        use super::block_sync_observe::{BlockEvent, HeldBody, Holder, HolderChange};
        observe!(
            self.observer,
            BlockEvent::Holder {
                body: HeldBody {
                    height: body.height,
                    owner: body.owner,
                    bytes: body.bytes,
                },
                holder: Holder::Queued {
                    allocation: body.body.allocation(),
                    decoded_attributed_memory_bytes: body
                        .body
                        .measured_decoded_attributed_memory_bytes(),
                },
                change: HolderChange::Released,
            }
        );
    }

    /// Apply the policy's payload changes. The observer sees each holder
    /// change before the lease it frees returns to the pool.
    fn apply_payload_changes(&mut self, changes: Vec<super::reorder::PayloadChange>) {
        let deferred = self.payloads.apply_entries(changes);
        #[cfg(any(test, zakura_sim))]
        self.observe_holders();
        self.payloads.settle_leases(deferred);
    }

    /// Reports every holder change since the last report, then the
    /// sequencer's snapshot. Called before each point where another task can
    /// see the sequencer's bodies: an action send, and the end of an input.
    #[cfg(any(test, zakura_sim))]
    fn observe_holders(&mut self) {
        use super::block_sync_observe::{BlockEvent, HolderChange};
        if self.observer.0.is_none() {
            return;
        }
        let ownership = self
            .state
            .sequencer()
            .ownership_snapshot(&self.payloads.entries);
        let current = ownership.holders();
        let released = self
            .observed_holders
            .iter()
            .filter(|held| !current.contains(held))
            .map(|held| (*held, HolderChange::Released));
        let retained = current
            .iter()
            .filter(|held| !self.observed_holders.contains(held))
            .map(|held| (*held, HolderChange::Retained));
        for ((holder, body), change) in released.chain(retained) {
            observe!(
                self.observer,
                BlockEvent::Holder {
                    body,
                    holder,
                    change,
                }
            );
        }
        self.observed_holders = current;
        observe!(self.observer, BlockEvent::Sequencer(ownership));
    }

    /// Reports releases after IO drops its payload storage. A driver that still runs a
    /// submission keeps its own copy of the decoded block; the block service
    /// reports that copy, not the sequencer.
    #[cfg(any(test, zakura_sim))]
    fn observe_teardown(&mut self) {
        use super::block_sync_observe::{BlockEvent, HolderChange};
        if self.observer.0.is_none() {
            return;
        }
        for (holder, body) in std::mem::take(&mut self.observed_holders) {
            observe!(
                self.observer,
                BlockEvent::Holder {
                    body,
                    holder,
                    change: HolderChange::Released,
                }
            );
        }
        observe!(
            self.observer,
            BlockEvent::Sequencer(super::block_sync_observe::SequencerOwnership::default())
        );
    }

    /// This task under `memory`'s limits: its look-ahead ceiling, and an
    /// operator's `Consumer::BlockSync` cap.
    pub(super) fn with_memory_limits(mut self, memory: &BlockSyncMemory) -> Self {
        self.look_ahead = LookAheadCap::new(memory.look_ahead_cap);
        self.operator_capped = memory.operator_capped;
        self
    }

    /// Set `Consumer::BlockSync`'s benefit cap from the peers' congestion
    /// windows and the smoothed look-ahead (`02 §4`). Runs once per
    /// [`LOOK_AHEAD_CAP_TICK`]. An operator's cap stays as the plan set it
    /// (`02 §8`).
    fn refresh_look_ahead_cap(&mut self) {
        self.committed_throughput
            .sample_at_interval(Instant::now(), LOOK_AHEAD_CAP_TICK);
        let cap = self.look_ahead.tick(
            self.committed_throughput.bytes_per_sec(),
            self.registry.sum_bbr_cwnd_bytes(),
        );
        if !self.operator_capped {
            self.memory_pool
                .set_cap(crate::zakura::memory::Consumer::BlockSync, cap);
        }
    }

    /// Seed the synchronous state-write coordinate from the startup snapshot.
    pub(super) fn with_initial_state_version(
        mut self,
        state_version: Option<zakura_header_chain::StateVersion>,
    ) -> Self {
        self.state.seed_state_version(state_version);
        self
    }

    pub(super) async fn run(mut self) {
        // Track input closure explicitly so the loop exits once both inputs close:
        // a `select!` whose arms are all disabled with no `else` panics, so the
        // top-of-loop guard breaks out before the last open channel is gated off.
        let mut control_open = true;
        let mut body_open = true;
        let pool = self.decoded_pool.clone();
        let mut cap_ticks = time::interval(LOOK_AHEAD_CAP_TICK);
        cap_ticks.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        loop {
            if pool.is_closed() {
                self.publish_view();
                break;
            }
            let submission_retry_at = self.state.submission_retry_at();
            if !control_open && !body_open && submission_retry_at.is_none() {
                break;
            }
            let refused_version = self.decoded_capacity_blocked;
            let pool_refused = self
                .pool_capacity_blocked
                .as_ref()
                .map(|(version, consumer, _)| (*version, *consumer));
            let mem_pool = self.memory_pool.clone();
            let capacity = async {
                let changed = pool.capacity().notified();
                if pool.is_closed() || Some(pool.capacity_version()) != refused_version {
                    return;
                }
                changed.await;
            };
            let pool_capacity = async {
                let Some((version, consumer)) = pool_refused else {
                    return;
                };
                let changed = mem_pool.notifier(consumer).notified();
                if mem_pool.capacity_version() != version {
                    return;
                }
                changed.await;
            };
            // Body input comes before the two capacity wakes. A capacity wake
            // only reruns the submission pass, which every accepted body also
            // runs. The memory pool wakes on any consumer's release, so ahead
            // of input it could starve the queue. The retry timer and the cap
            // tick do work of their own, at most once per interval, so they
            // stay ahead of input.
            zakura_rt::select! {
                biased;

                input = self.control_input_rx.recv(), if control_open => {
                    match input {
                        Some(input) => {
                            self.handle_control_input(input).await;
                            self.publish_view();
                        }
                        None => control_open = false,
                    }
                }

                _ = time::sleep_until(submission_retry_at.unwrap_or_else(time::Instant::now)),
                    if submission_retry_at.is_some() =>
                {
                    self.state.submission_retry_due();
                    self.submit_pending_blocks().await;
                    self.publish_view();
                }

                _ = cap_ticks.tick() => self.refresh_look_ahead_cap(),

                body = self.body_input_rx.recv(), if body_open => {
                    match body {
                        Some(mut body) => {
                            // A routine's handoff room check reads the queue's charge,
                            // then the view's `applying`. The charge outlives the view's
                            // update, so the check never misses the body between them.
                            let queue_charge = body.take_queue_charge();
                            #[cfg(any(test, zakura_sim))]
                            self.observe_dequeued(&body);
                            self.handle_accept_body(body);
                            #[cfg(any(test, zakura_sim))]
                            self.observe_holders();
                            // Publish the synchronous queue → reorder/applying ownership
                            // transfer before an action-channel send can await or time out.
                            // This updates observability without waking scheduling watchers.
                            self.publish_decoded_ownership_view();
                            drop(queue_charge);
                            self.publish_decoded_ownership_view();
                            self.submit_pending_blocks().await;
                            self.publish_view();
                        }
                        None => body_open = false,
                    }
                }

                _ = capacity, if refused_version.is_some() => {
                    self.submit_pending_blocks().await;
                    self.publish_view();
                }

                _ = pool_capacity, if pool_refused.is_some() => {
                    self.submit_pending_blocks().await;
                    self.publish_view();
                }
            }
        }
    }

    /// Feed one control input to the state and run its operations. Returns
    /// whether the input needs the reactor's query and scheduling reaction.
    async fn handle_control_input(&mut self, input: SequencerControlInput) -> bool {
        let wall_now = self.retry_clock.now();
        #[cfg(any(test, zakura_sim))]
        let applied = match &input {
            SequencerControlInput::BodyWorkEpochChanged {
                authority,
                frontiers,
            } => Some(super::block_sync_observe::BlockEvent::EpochApplied {
                epoch: authority.body_work_epoch,
                verified_tip: frontiers.verified_block_tip,
            }),
            _ => None,
        };
        let outputs = self.state.on_control_input(input, wall_now);
        #[cfg(any(test, zakura_sim))]
        if let Some(event) = applied {
            observe!(self.observer, event);
        }
        self.apply_control_outputs(outputs).await
    }

    /// Record one control transition's diagnostics and run its operations.
    async fn apply_control_outputs(&mut self, outputs: state::ControlOutputs) -> bool {
        self.apply_payload_changes(outputs.payload_changes);
        self.publish_state_metrics();
        if let Some(classified) = outputs.frontier_reset {
            if classified.kind != state::FrontierResetKind::Growth {
                metrics::counter!("sync.block.reorg.reset").increment(1);
            }
            self.trace_frontier_reset_classified(&classified);
        }
        if let Some(bytes) = outputs.committed_bytes {
            self.committed_throughput.record(bytes);
            #[cfg(feature = "sync-metrics")]
            metrics::counter!("sync.block.payload.committed.bytes").increment(bytes);
        }
        self.execute(outputs.operations).await;
        outputs.needs_reaction
    }

    /// Hand a received body, already out of queue ownership, to the state.
    fn handle_accept_body(&mut self, body: SequencedBody) {
        let queued_elapsed = body.received_at.elapsed();
        let height = body.height;
        #[cfg(any(test, zakura_sim))]
        let held = super::block_sync_observe::HeldBody {
            height,
            owner: body.owner,
            bytes: body.bytes,
        };
        if let Some(elapsed) = body.fetch_elapsed {
            self.look_ahead.record_fetch(elapsed);
        }
        let facts = self.payloads.insert(body.body, body.bytes, body.body_lease);
        let state::BodyAccepted {
            acceptance,
            payload_changes,
        } = self.state.accept_body(ReceivedBody {
            owner: body.owner,
            source: body.source,
            height,
            hash: body.hash,
            previous_block_hash: body.previous_block_hash,
            body: facts,
            bytes: body.bytes,
            admitted_estimate_bytes: body.admitted_estimate_bytes,
            supplier: body.supplier,
        });
        self.apply_payload_changes(payload_changes);
        #[cfg(any(test, zakura_sim))]
        if acceptance == BodyAcceptance::StaleScope {
            observe!(
                self.observer,
                super::block_sync_observe::BlockEvent::StaleScope {
                    body: held,
                    scope_epoch: self
                        .state
                        .current_scope()
                        .map(|scope| scope.body_work_epoch),
                }
            );
        }
        if let BodyAcceptance::RetentionDeferred {
            owner,
            height,
            hash,
            bytes,
            verified_tip,
        } = acceptance
        {
            // A refused deferral means a reset or the floor already removed this
            // exact attempt, so the height has another path to a body.
            self.work
                .defer_received_for_owner(owner, height, hash, bytes, verified_tip);
            metrics::counter!("sync.block.retention.deferred").increment(1);
        }
        self.publish_state_metrics();
        self.trace_body_accepted(height, queued_elapsed, acceptance.label());
    }

    /// Run one transition's operations in order.
    async fn execute(&mut self, operations: Vec<SequencerOperation>) {
        for operation in operations {
            match operation {
                SequencerOperation::RefreshWorkAuthority(authority) => {
                    self.work.refresh_authority(authority);
                }
                SequencerOperation::ResetWorkAbove(height) => {
                    self.work.reset_above(height);
                }
                SequencerOperation::AdvanceWorkFloor(height) => {
                    self.work.advance_floor(height);
                }
                SequencerOperation::RefreshBodyRetryScope(authority) => {
                    self.registry.refresh_body_retry_scope(authority);
                }
                SequencerOperation::RetainBodyRetryScope(authority) => {
                    self.registry.retain_body_retry_scope(Some(authority));
                }
                SequencerOperation::ClearBodyRetry { scope, hash } => {
                    self.registry.clear_body_retry(scope, hash);
                }
                SequencerOperation::DeferBodyRetry {
                    sources,
                    scope,
                    hash,
                    retry_at,
                } => {
                    self.registry.defer_body_retry(
                        sources,
                        scope,
                        hash,
                        retry_deadline_instant(retry_at, self.retry_clock.as_ref()),
                    );
                }
                SequencerOperation::DeliverEvidence => self.deliver_required_evidence().await,
                SequencerOperation::SendAction(evidence) => {
                    self.send_replaceable_evidence(evidence).await;
                }
                SequencerOperation::SubmitPending => self.submit_pending_blocks().await,
            }
        }
    }

    /// Wait on the pool after `shortfall` kept a body raw (`02 §5`).
    /// `version` is the pool's capacity version before the refused lease.
    ///
    /// The run loop polls the consumer's notifier, which this check arms,
    /// even after a final refusal. The task holds a wait token, which marks
    /// the consumer waiting for rule 3, only while contention causes the
    /// shortfall. The consumer's own cap or share marks nothing.
    fn wait_on_pool(&mut self, version: u64, shortfall: PoolShortfall) {
        let PoolShortfall { consumer, bytes } = shortfall;
        let contended = matches!(
            self.memory_pool.poll_available(consumer, bytes),
            Err(crate::zakura::memory::Refusal::Contended(_))
        );
        self.pool_capacity_blocked = Some((
            version,
            consumer,
            contended.then(|| self.memory_pool.wait_token(consumer)),
        ));
    }

    async fn submit_pending_blocks(&mut self) {
        self.decoded_capacity_blocked = None;
        self.pool_capacity_blocked = None;
        if self.decoded_pool.is_closed() {
            return;
        }
        let Some(mut pass) = self
            .state
            .begin_submission_pass(time::Instant::now(), self.actions.is_closed())
        else {
            return;
        };

        while let Some(height) = self.state.next_submission_height(&mut pass) {
            if self.decoded_pool.is_closed() {
                break;
            }
            let decode_charge = self.state.sequencer().submission_decode_charge_at(height);
            if decode_charge > 0 {
                self.publish_decoded_ownership_view_with(decode_charge);
            }
            let capacity_version = self.decoded_pool.capacity_version();
            let pool_version = self.memory_pool.capacity_version();
            let Some(submission) = self.state.submission_body(height) else {
                self.publish_decoded_ownership_view();
                continue;
            };
            let materialized = match self.payloads.materialize(
                submission.id,
                &self.decoded_pool,
                submission.admission,
                &self.memory_pool,
            ) {
                Ok(materialized) => materialized,
                Err(MaterializeError::LeaseRefused(shortfall)) => {
                    self.wait_on_pool(pool_version, shortfall);
                    self.publish_decoded_ownership_view();
                    break;
                }
                Err(MaterializeError::Admission(AdmissionFailure::Capacity)) => {
                    self.decoded_capacity_blocked = Some(capacity_version);
                    self.publish_decoded_ownership_view();
                    break;
                }
                Err(MaterializeError::Admission(_)) => {
                    self.decoded_pool.close();
                    self.publish_decoded_ownership_view();
                    break;
                }
            };
            let item = self
                .state
                .prepare_submit(height, submission.id, materialized.decoded_bytes)
                .expect("materialization and submission run synchronously under one owner");
            assert_eq!(
                item.body_id, submission.id,
                "submission names its materialized payload"
            );
            let decoded_bytes = item.decoded_bytes;
            self.record_submission_metrics(decoded_bytes, materialized.newly_decoded_wire_bytes);
            let (height, hash, token) = (item.height, item.hash, item.token);
            let send_started = time::Instant::now();
            // Publish the decode before the send can wait on a slow verifier, so
            // a routine's handoff room check counts it.
            self.publish_decoded_ownership_view();
            #[cfg(any(test, zakura_sim))]
            self.observe_holders();
            let sent = self
                .send_action(BlockSyncAction::SubmitBlock {
                    owner: item.owner,
                    source: item.source,
                    token,
                    block: materialized.block,
                })
                .await;
            metrics::histogram!("sync.block.submit.queue_wait_seconds")
                .record(send_started.elapsed().as_secs_f64());
            if !sent {
                let refused = self.state.submission_refused(
                    height,
                    token,
                    time::Instant::now(),
                    self.actions.is_closed(),
                );
                if refused.retry_scheduled {
                    metrics::counter!("sync.block.submit.retry.scheduled").increment(1);
                    self.trace_submission_retry_scheduled(height);
                }
                self.apply_payload_changes(refused.payload_changes);
                self.publish_state_metrics();
                return;
            }
            if let Some(started_at) = self.state.submission_accepted(height, hash, decoded_bytes) {
                metrics::counter!("sync.block.submit.retry.succeeded").increment(1);
                metrics::histogram!("sync.block.submit.retry.delay_seconds")
                    .record(started_at.elapsed().as_secs_f64());
            }
            self.trace_body_submitted(height, token);
        }
    }

    fn record_submission_metrics(
        &self,
        decoded_bytes: u64,
        newly_decoded_wire_bytes: Option<usize>,
    ) {
        if let Some(wire_bytes) = newly_decoded_wire_bytes {
            // Metrics use f64; admission and collection totals remain integers.
            metrics::histogram!(
                "sync.block.body.decoded.attributed_memory_size_bytes",
                "stage" => "reorder"
            )
            .record(decoded_bytes as f64);
            if wire_bytes > 0 {
                metrics::histogram!(
                    "sync.block.body.decoded.to_serialized_ratio",
                    "stage" => "reorder"
                )
                .record(decoded_bytes as f64 / wire_bytes as f64);
            }
        }
        metrics::counter!("sync.block.submit.sent").increment(1);
        let queue_depth = self
            .actions
            .max_capacity()
            .saturating_sub(self.actions.capacity());
        // Metrics accepts f64 samples; this lossy conversion is observability-only.
        metrics::histogram!(
            "sync.block.action.queue.depth",
            "action" => "submit_block"
        )
        .record(queue_depth as f64);
    }

    async fn send_action(&self, action: BlockSyncAction) -> bool {
        // `SubmitBlock` is the intended verifier-backpressure point: a slow
        // verifier blocks the task here, stopping it from draining `input`. The
        // timeout matches the reactor's `dispatch_action` so a permanently
        // stalled driver does not wedge the pipeline forever.
        let action_label = action.metric_label();
        match time::timeout(self.action_send_timeout, self.actions.send(action)).await {
            Ok(Ok(())) => true,
            Ok(Err(_)) => false,
            Err(_) => {
                metrics::counter!(
                    "sync.block.action.send_timeout",
                    "action" => action_label
                )
                .increment(1);
                false
            }
        }
    }

    /// Send a replaceable peer report or record, giving up after the bounded
    /// action-send timeout.
    async fn send_replaceable_evidence(&mut self, evidence: state::SequencerEvidence) {
        let action_label = evidence.metric_label();
        let deadline = time::Instant::now() + self.action_send_timeout;
        match reserve_action(
            &self.actions,
            evidence.class(),
            action_label,
            Some(deadline),
            || end_pool_wait_token(&mut self.pool_capacity_blocked),
        )
        .await
        {
            Some(mut permits) => send_reserved(&mut permits, evidence),
            None if !self.actions.is_closed() => {
                metrics::counter!(
                    "sync.block.action.send_timeout",
                    "action" => action_label
                )
                .increment(1);
            }
            None => {}
        }
    }

    /// Deliver the oldest pending required action once the driver has capacity.
    ///
    /// A bounded timeout is correct for replaceable submissions and telemetry.
    /// It is not correct for deterministic invalidity or the latest retry state.
    /// The state keeps the action pending until a reserved permit guarantees
    /// delivery. A closed receiver leaves this future fail-closed with the exact
    /// action still pending in the state until subsystem supervision cancels the
    /// task.
    async fn deliver_required_evidence(&mut self) {
        let Some((action_label, class)) = self
            .state
            .pending_evidence()
            .map(|evidence| (evidence.metric_label(), evidence.class()))
        else {
            return;
        };
        match reserve_action(&self.actions, class, action_label, None, || {
            end_pool_wait_token(&mut self.pool_capacity_blocked)
        })
        .await
        {
            Some(mut permits) => {
                let evidence = self
                    .state
                    .take_pending_evidence()
                    .expect("pending evidence exists because it was just observed");
                send_reserved(&mut permits, evidence);
            }
            None => {
                metrics::counter!(
                    "sync.block.action.required_receiver_closed",
                    "action" => action_label
                )
                .increment(1);
                tracing::error!(
                    action = action_label,
                    "required block-sync action receiver closed"
                );
                end_pool_wait_token(&mut self.pool_capacity_blocked);
                std::future::pending::<()>().await;
            }
        }
    }

    /// Publish gauges after a completed state mutation, before IO can suspend.
    fn publish_state_metrics(&self) {
        let sequencer = self.state.sequencer();
        // Metrics use f64; the sequencer keeps exact integer totals.
        metrics::gauge!("sync.block.reorder.buffered_bytes")
            .set(sequencer.reorder_buffered_bytes() as f64);
        metrics::gauge!("sync.block.applying.buffered_bytes")
            .set(sequencer.applying_buffered_bytes() as f64);
        metrics::gauge!("sync.block.submission.in_flight_bytes")
            .set(sequencer.in_flight_submission_bytes() as f64);
    }

    fn publish_view(&mut self) {
        self.publish_state_metrics();
        #[cfg(any(test, zakura_sim))]
        {
            self.observe_holders();
            self.work.observe_items();
        }
        self.committed_throughput
            .sample_at_interval(Instant::now(), LOOK_AHEAD_CAP_TICK);
        let sequencer_input_decoded_attributed_memory_bytes = self
            .body_input_decoded_attributed_memory_bytes
            .load(Ordering::Relaxed);
        // Retained bodies do not charge the request budget.
        let accounting_closed = !self.work.audit_funding() || self.decoded_pool.is_closed();
        let mut next = self.state.view(
            sequencer_input_decoded_attributed_memory_bytes,
            self.committed_throughput.bytes_per_sec(),
            self.committed_throughput.blocks_per_sec(),
        );
        next.accounting_closed = accounting_closed;
        // Only wake watchers (the reactor + every per-peer routine) when a field
        // they schedule against actually changed. The two committed_*_per_sec rates
        // are observability-only; without this guard a stale or duplicate
        // `ApplyFinished` input can publish an otherwise-identical view and re-wake
        // every routine's `sequencer_view.changed()` arm into an immediate refill
        // retry.
        // That is a timer-free reactor<->sequencer<->routine busy-spin: it wastes a
        // core (and starves progress under CI load) on a real clock and fully wedges
        // a `start_paused` test clock, which auto-advances only once every task
        // parks. Keep the stored rates fresh, but notify only on a schedulable change.
        publish_sequencer_view(&self.view_tx, next);
    }

    fn publish_decoded_ownership_view(&self) {
        self.publish_decoded_ownership_view_with(0);
    }

    /// [`Self::publish_decoded_ownership_view`], with `decoding_bytes` added to
    /// `applying` for a body about to be decoded.
    fn publish_decoded_ownership_view_with(&self, decoding_bytes: u64) {
        self.publish_state_metrics();
        let sequencer_input_decoded_attributed_memory_bytes = self
            .body_input_decoded_attributed_memory_bytes
            .load(Ordering::Relaxed);
        let next = self
            .state
            .view(sequencer_input_decoded_attributed_memory_bytes, 0, 0);
        self.view_tx.send_if_modified(|view| {
            view.sequencer_input_decoded_attributed_memory_bytes =
                next.sequencer_input_decoded_attributed_memory_bytes;
            view.reorder_decoded_attributed_memory_bytes =
                next.reorder_decoded_attributed_memory_bytes;
            view.applying_decoded_attributed_memory_bytes = next
                .applying_decoded_attributed_memory_bytes
                .saturating_add(decoding_bytes);
            view.active_pipeline_decoded_attributed_memory_bytes = next
                .active_pipeline_decoded_attributed_memory_bytes
                .saturating_add(decoding_bytes);
            false
        });
    }
}

fn add_atomic_bytes(counter: &AtomicU64, bytes: u64) {
    let mut current = counter.load(Ordering::Relaxed);
    loop {
        let next = current.saturating_add(bytes);
        match counter.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(observed) => current = observed,
        }
    }
}

/// Releases `bytes` from `counter`. The release orders after the caller's
/// earlier writes, such as a published view, for a reader that loads
/// `counter` with `Acquire`.
fn release_atomic_bytes(counter: &AtomicU64, bytes: u64) {
    let mut current = counter.load(Ordering::Relaxed);
    loop {
        let next = current.saturating_sub(bytes);
        match counter.compare_exchange_weak(current, next, Ordering::Release, Ordering::Relaxed) {
            Ok(_) => break,
            Err(observed) => current = observed,
        }
    }
}

fn publish_sequencer_view(view_tx: &watch::Sender<SequencerView>, next: SequencerView) {
    view_tx.send_if_modified(|current| {
        let schedulable_changed = view_schedulable_ne(current, &next);
        *current = next;
        schedulable_changed
    });
}

/// True when two views differ in any field the reactor or per-peer routines
/// schedule against. Ignores the observability-only committed throughput rates,
/// which move on nearly every sample and must not, on their own, wake — or under a
/// paused test clock, spin — the whole fleet of watchers. Admission reads the
/// reorder and applying decoded totals, so a release there wakes gated routines;
/// the input total and pipeline sum are sampled from an atomic and stay ignored.
fn view_schedulable_ne(a: &SequencerView, b: &SequencerView) -> bool {
    let strip_rates = |v: &SequencerView| {
        let mut v = *v;
        v.committed_bytes_per_sec = 0;
        v.committed_blocks_per_sec = 0;
        v.sequencer_input_decoded_attributed_memory_bytes = 0;
        v.active_pipeline_decoded_attributed_memory_bytes = 0;
        v
    };
    strip_rates(a) != strip_rates(b)
}

/// Reserve action-channel capacity under `class`'s rule. A required action
/// waits in the channel's FIFO queue, ahead of later peer-serving `try_send`
/// calls. An optional action polls every [`state::SUBMISSION_RETRY_DELAY`]
/// instead: a queued reservation would hold the control reserve while it waited
/// for its second permit. Each refused poll counts against `action_label`.
/// `park` runs once, before the first wait, so a reservation that completes
/// at once never calls it. Returns `None` once the driver closes the channel
/// or `deadline` passes.
async fn reserve_action<'a>(
    actions: &'a mpsc::Sender<BlockSyncAction>,
    class: ActionClass,
    action_label: &'static str,
    deadline: Option<time::Instant>,
    park: impl FnOnce(),
) -> Option<mpsc::PermitIterator<'a, BlockSyncAction>> {
    let mut park = Some(park);
    loop {
        match actions.try_reserve_many(class.permits()) {
            Ok(permits) => return Some(permits),
            Err(mpsc::error::TrySendError::Closed(())) => return None,
            Err(mpsc::error::TrySendError::Full(())) => {}
        }
        if let Some(park) = park.take() {
            park();
        }
        if class == ActionClass::Required {
            let reserve = actions.reserve_many(class.permits());
            return match deadline {
                Some(deadline) => {
                    let remaining = deadline.saturating_duration_since(time::Instant::now());
                    time::timeout(remaining, reserve).await.ok()?.ok()
                }
                None => reserve.await.ok(),
            };
        }
        metrics::counter!(
            "sync.block.action.control_capacity_reserved",
            "action" => action_label
        )
        .increment(1);
        let retry_at = time::Instant::now() + state::SUBMISSION_RETRY_DELAY;
        match deadline {
            Some(deadline) if deadline <= time::Instant::now() => return None,
            Some(deadline) => time::sleep_until(retry_at.min(deadline)).await,
            None => time::sleep_until(retry_at).await,
        }
    }
}

/// End the wait token in `pool_capacity_blocked` before the task parks on
/// something other than memory. A parked task leases nothing, so the token
/// would hold other consumers back for nothing (rule 3, `02 §5`). The version
/// and consumer stay, so the run loop still reruns the submission pass after
/// the pool changes. If the token alone held other consumers back, the version
/// has changed by the time the park ends, so that pass runs at once.
fn end_pool_wait_token(
    pool_capacity_blocked: &mut Option<(
        u64,
        crate::zakura::memory::Consumer,
        Option<crate::zakura::memory::PoolWaitToken>,
    )>,
) {
    if let Some((_, _, token)) = pool_capacity_blocked {
        *token = None;
    }
}

/// Send `evidence` through one reserved permit. The other permits return to the
/// channel when `permits` drops.
fn send_reserved(
    permits: &mut mpsc::PermitIterator<'_, BlockSyncAction>,
    evidence: state::SequencerEvidence,
) {
    let class = evidence.class();
    let action = evidence.into_action();
    debug_assert_eq!(class, ActionClass::of(&action));
    permits
        .next()
        .expect("a reservation holds at least one permit")
        .send(action);
}

#[cfg(all(test, not(zakura_sim)))]
mod tests {
    mod commit_metrics;
    mod ownership;

    use zakura_chain::serialization::ZcashDeserializeInto;
    use zakura_test::vectors::BLOCK_MAINNET_1_BYTES;

    use super::super::{reactor::BS_ACTION_CONTROL_RESERVE, tests::genesis_frontiers};
    use super::*;

    fn test_view() -> SequencerView {
        SequencerView {
            accounting_closed: false,
            verified_tip: block::Height(1),
            verified_hash: block::Hash([1; 32]),
            commit_window_top: crate::zakura::CommitWindow::default().top(block::Height(1)),
            download_floor: block::Height(1),
            finalized: block::Height(1),
            reset_epoch: 0,
            reaction_epoch: 0,
            reorder_len: 0,
            applying_len: 0,
            reorder_buffered_bytes: 0,
            applying_buffered_bytes: 0,
            sequencer_input_decoded_attributed_memory_bytes: 0,
            reorder_decoded_attributed_memory_bytes: 0,
            applying_decoded_attributed_memory_bytes: 0,
            active_pipeline_decoded_attributed_memory_bytes: 0,
            unsubmitted_applying_count: 0,
            in_flight_submission_count: 0,
            in_flight_submission_bytes: 0,
            committed_bytes_per_sec: 0,
            committed_blocks_per_sec: 0,
        }
    }

    fn test_block() -> Arc<block::Block> {
        Arc::new(
            BLOCK_MAINNET_1_BYTES
                .zcash_deserialize_into()
                .expect("block test vector parses"),
        )
    }

    fn queued_test_body(
        input_bytes: Arc<std::sync::atomic::AtomicU64>,
        input_decoded_attributed_memory_bytes: Arc<std::sync::atomic::AtomicU64>,
    ) -> SequencedBody {
        let block = test_block();
        let previous_block_hash = block.header.previous_block_hash;
        SequencedBody::new_queued(
            super::super::test_work_owner(),
            zakura_header_chain::SourceId::from_digest([1; 32]),
            block::Height(1),
            block.hash(),
            previous_block_hash,
            BufferedBlockBody::from_decoded_block(block, None),
            123,
            None,
            ZakuraPeerId::new(vec![1; 32]).expect("test peer id is valid"),
            Instant::now(),
            input_bytes,
            input_decoded_attributed_memory_bytes,
        )
    }

    /// Feed one apply completion through the state and run its operations.
    ///
    /// Returns whether it needs a reactor reaction and whether it may refill
    /// submission slots.
    #[allow(clippy::too_many_arguments)]
    async fn finish_apply(
        task: &mut SequencerIO,
        owner: zakura_header_chain::BodyWorkOwner,
        source: zakura_header_chain::SourceId,
        token: BlockApplyToken,
        height: block::Height,
        hash: block::Hash,
        outcome: BlockApplyOutcome,
        eligible_sources: BTreeSet<zakura_header_chain::SourceId>,
        persisted_availability: Option<zakura_header_chain::BodyUnavailableSummary>,
        semantic_completion: Option<(
            zakura_header_chain::BodyWorkOwner,
            zakura_header_chain::StateVersion,
        )>,
        committed_epoch: Option<zakura_header_chain::BodyWorkEpoch>,
    ) -> (bool, bool) {
        let outputs = task.state.on_control_input(
            SequencerControlInput::ApplyFinished {
                owner: Box::new(owner),
                source,
                token,
                height,
                hash,
                outcome,
                eligible_sources,
                persisted_availability,
                semantic_completion,
                committed_epoch,
            },
            task.retry_clock.now(),
        );
        let allows_submit = outputs
            .operations
            .iter()
            .any(|operation| matches!(operation, SequencerOperation::SubmitPending));
        let needs_reaction = task.apply_control_outputs(outputs).await;
        (needs_reaction, allows_submit)
    }

    #[test]
    fn sequenced_body_leave_and_drop_release_queue_counters_once() {
        let input_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let input_decoded_attributed_memory_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let mut body = queued_test_body(
            input_bytes.clone(),
            input_decoded_attributed_memory_bytes.clone(),
        );

        assert_eq!(input_bytes.load(std::sync::atomic::Ordering::Relaxed), 123);
        assert!(
            input_decoded_attributed_memory_bytes.load(std::sync::atomic::Ordering::Relaxed) > 0
        );

        body.leave_queue();
        assert_eq!(input_bytes.load(std::sync::atomic::Ordering::Relaxed), 0);
        assert_eq!(
            input_decoded_attributed_memory_bytes.load(std::sync::atomic::Ordering::Relaxed),
            0
        );

        drop(body);
        assert_eq!(input_bytes.load(std::sync::atomic::Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn cancelled_send_drops_its_queue_accounting() {
        let input_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let input_decoded_attributed_memory_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let (body_tx, mut body_rx) = mpsc::channel(1);
        body_tx
            .try_send(queued_test_body(
                input_bytes.clone(),
                input_decoded_attributed_memory_bytes.clone(),
            ))
            .expect("body channel has capacity");
        let blocked_body = queued_test_body(
            input_bytes.clone(),
            input_decoded_attributed_memory_bytes.clone(),
        );
        let blocked_send = tokio::spawn(async move { body_tx.send(blocked_body).await });
        tokio::task::yield_now().await;
        assert!(!blocked_send.is_finished());

        blocked_send.abort();
        let _ = blocked_send.await;
        assert_eq!(
            input_bytes.load(std::sync::atomic::Ordering::Relaxed),
            123,
            "only the body already queued remains charged"
        );

        let mut queued = body_rx.recv().await.expect("first body remains queued");
        queued.leave_queue();
        assert_eq!(input_bytes.load(std::sync::atomic::Ordering::Relaxed), 0);
        assert_eq!(
            input_decoded_attributed_memory_bytes.load(std::sync::atomic::Ordering::Relaxed),
            0
        );
    }

    #[tokio::test]
    async fn closed_receiver_with_live_permit_drops_queue_accounting() {
        let input_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let input_decoded_attributed_memory_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let (body_tx, body_rx) = mpsc::channel(1);
        let permit = body_tx
            .reserve_owned()
            .await
            .expect("receiver is initially open");
        drop(body_rx);

        permit.send(queued_test_body(
            input_bytes.clone(),
            input_decoded_attributed_memory_bytes.clone(),
        ));

        assert_eq!(input_bytes.load(std::sync::atomic::Ordering::Relaxed), 0);
        assert_eq!(
            input_decoded_attributed_memory_bytes.load(std::sync::atomic::Ordering::Relaxed),
            0
        );
    }

    /// mem-15: a commit-window body on a bulk lease moves to Consensus at
    /// decode and grows to `wire + decoded` there.
    #[test]
    fn commit_window_body_moves_to_consensus_at_decode() {
        use crate::zakura::memory::{Consumer, ConsumerSpec, MemoryPool, PoolConfig};

        let mb = 1_000_000u64;
        let config = PoolConfig::new(10 * mb, 0)
            .with_consumer(Consumer::Consensus, ConsumerSpec::reserved(5 * mb))
            .with_consumer(Consumer::BlockSync, ConsumerSpec::bulk(mb, mb, 1));
        let pool = MemoryPool::new(config);
        let mut lease = pool
            .try_acquire(Consumer::BlockSync, Some(1), mb)
            .expect("an above-window request leases block sync");
        super::lease_decoded_body(&mut lease, 5 * mb, Admission::PipelineExempt, &pool)
            .expect("the Consensus reserve fits one height");
        assert_eq!(lease.consumer(), Consumer::Consensus);
        assert_eq!(lease.bytes(), 5 * mb);
        assert_eq!(pool.consumer_leased(Consumer::BlockSync), 0);
    }

    /// A body above the commit window moves to Consensus at decode while
    /// the floor's headroom stays free after it. Past that point it grows on
    /// its BlockSync lease, or names BlockSync as the consumer to wait on. A
    /// commit-window body can still take the headroom.
    #[test]
    fn above_window_body_moves_to_consensus_while_the_floor_keeps_its_headroom() {
        use super::super::admission::FLOOR_CONSENSUS_HEADROOM_BYTES;
        use crate::zakura::memory::{Consumer, ConsumerSpec, MemoryPool, PoolConfig};

        let mb = 1_000_000u64;
        let headroom = FLOOR_CONSENSUS_HEADROOM_BYTES;
        let config = PoolConfig::new(5 * mb + headroom + 4 * mb, 0)
            .with_consumer(
                Consumer::Consensus,
                ConsumerSpec::reserved(5 * mb + headroom),
            )
            .with_consumer(Consumer::BlockSync, ConsumerSpec::bulk(0, 2 * mb, 1));
        let pool = MemoryPool::new(config);
        let _other = pool
            .try_acquire(Consumer::BlockSync, Some(2), mb)
            .expect("BlockSync has room");
        let mut moved = pool
            .try_acquire(Consumer::BlockSync, Some(1), mb)
            .expect("BlockSync has room");

        // BlockSync is full, and the reserve fits the body and the headroom.
        super::lease_decoded_body(&mut moved, 5 * mb, Admission::WithinLimit, &pool)
            .expect("the reserve fits the body and the floor's headroom");
        assert_eq!(moved.consumer(), Consumer::Consensus);
        assert_eq!(moved.bytes(), 5 * mb);
        assert_eq!(pool.consumer_leased(Consumer::BlockSync), mb);
        assert_eq!(pool.available_for(Consumer::Consensus), headroom);

        // The next body would cross the headroom, so it grows on BlockSync.
        let mut grown = pool
            .try_acquire(Consumer::BlockSync, Some(1), mb / 2)
            .expect("BlockSync has room");
        super::lease_decoded_body(&mut grown, mb, Admission::WithinLimit, &pool)
            .expect("BlockSync has room for the decoded copy");
        assert_eq!(grown.consumer(), Consumer::BlockSync);
        assert_eq!(grown.bytes(), mb);
        assert_eq!(pool.available_for(Consumer::Consensus), headroom);

        // With BlockSync full too, the body waits on BlockSync.
        let mut refused = pool.empty_lease(Consumer::BlockSync, Some(1));
        assert_eq!(
            super::lease_decoded_body(&mut refused, 1, Admission::WithinLimit, &pool),
            Err(PoolShortfall {
                consumer: Consumer::BlockSync,
                bytes: 1,
            })
        );
        assert_eq!(pool.available_for(Consumer::Consensus), headroom);

        // A commit-window body takes the headroom.
        let mut exempt = pool.empty_lease(Consumer::BlockSync, Some(1));
        super::lease_decoded_body(&mut exempt, headroom, Admission::PipelineExempt, &pool)
            .expect("the headroom funds a commit-window body");
        assert_eq!(exempt.consumer(), Consumer::Consensus);
        assert_eq!(pool.available_for(Consumer::Consensus), 0);
    }

    /// Liveness with bodies above the commit window on Consensus (mem-15,
    /// liveness rules 1 and 2).
    ///
    /// The sequencer submits bodies in height order and stops at the first
    /// refused lease. The verifier commits a checkpoint range once all its
    /// bodies are submitted, and above the last checkpoint it commits one
    /// height at a time. Every body here arrives raw on a BlockSync lease
    /// that can't grow, so only Consensus funds decoded copies. With the
    /// node's reserve, every commit-window body decodes, bodies above the
    /// window leave the floor its headroom, and every window commits. The
    /// shapes fill the widest checkpoint range's charge at several block
    /// sizes, and the semantic window at two block sizes.
    #[test]
    fn bodies_above_the_window_never_starve_the_commit_window() {
        use super::super::{
            admission::{submission_decode_admission, FLOOR_CONSENSUS_HEADROOM_BYTES},
            config::{
                BS_MAX_DECODED_SUBMISSION_WINDOW_BYTES, MIN_BS_CHECKPOINT_SUBMITTED_BLOCK_APPLIES,
            },
            reorder::{BodyFacts, BodyId, PayloadChange},
            state::next_height,
        };
        use crate::zakura::memory::{
            draft::WORST_CHECKPOINT_RANGE_CHARGE_BYTES, Consumer, ConsumerSpec, MemoryPool,
            PoolConfig,
        };
        use zakura_chain::parameters::checkpoint::list::CheckpointList;

        let reserve =
            WORST_CHECKPOINT_RANGE_CHARGE_BYTES.max(BS_MAX_DECODED_SUBMISSION_WINDOW_BYTES);
        let hash = |height: u32| {
            let mut bytes = [1; 32];
            bytes[..4].copy_from_slice(&height.to_le_bytes());
            block::Hash(bytes)
        };
        let supplier = BlockSupplier {
            peer: ZakuraPeerId::new(vec![1; 32]).unwrap(),
            conn_id: 0,
        };
        // The heights between checkpoints (`None` above the last one), each
        // body's wire bytes, and whether the reserve has room above the
        // window. Admission charges a body five times its wire bytes, so
        // each range charges up to 170 MB, and the largest semantic window
        // 530 MB.
        for (range, wire_bytes, room_above) in [
            (Some(17), 2_000_000, true),
            (Some(21), 1_600_000, true),
            (Some(85), 400_000, true),
            (Some(200), 160_000, true),
            (None, 800_000, true),
            (None, 2_000_000, false),
        ] {
            let heights: u32 = 4 * range.unwrap_or(53);
            let decoded_bytes = 4 * wire_bytes;
            let checkpoints: Vec<_> = match range {
                Some(range) => (0..=heights)
                    .step_by(usize::try_from(range).unwrap())
                    .map(|height| (block::Height(height), hash(height)))
                    .collect(),
                None => vec![(block::Height(0), hash(0))],
            };
            let last_checkpoint = checkpoints.last().unwrap().0;
            let mut sequencer =
                Sequencer::new(block::Height(0), MIN_BS_CHECKPOINT_SUBMITTED_BLOCK_APPLIES)
                    .with_commit_window(crate::zakura::CommitWindow::new(Arc::new(
                        CheckpointList::from_list(checkpoints).unwrap(),
                    )))
                    .with_decoded_window_cap(
                        last_checkpoint,
                        BS_MAX_DECODED_SUBMISSION_WINDOW_BYTES,
                    );
            let shared = u64::from(heights) * wire_bytes;
            let pool = MemoryPool::new(
                PoolConfig::new(reserve + shared, 0)
                    .with_consumer(Consumer::Consensus, ConsumerSpec::reserved(reserve))
                    .with_consumer(Consumer::BlockSync, ConsumerSpec::bulk(0, shared, 1)),
            );
            let mut leases = std::collections::BTreeMap::new();
            for height in 1..=heights {
                let facts = BodyFacts {
                    id: BodyId(u64::from(height)),
                    decoded_bytes: 0,
                    raw_wire_bytes: Some(usize::try_from(wire_bytes).unwrap()),
                };
                let accepted = sequencer.accept_buffered_body(
                    super::test_work_owner(),
                    zakura_header_chain::SourceId::from_digest([1; 32]),
                    block::Height(height),
                    hash(height),
                    hash(height - 1),
                    facts,
                    wire_bytes,
                    None,
                    supplier.clone(),
                );
                assert!(matches!(
                    accepted,
                    super::super::sequencer::AcceptOutcome::Buffered { .. }
                ));
                let mut lease = pool
                    .try_acquire(Consumer::BlockSync, Some(1), wire_bytes)
                    .unwrap();
                lease.label_height(height);
                leases.insert(height, lease);
            }
            sequencer.drain_ready_into_applying();
            let _ = sequencer.take_payload_changes();
            // A lowered cap revokes nothing, but grants no growth.
            pool.set_cap(Consumer::BlockSync, 0);

            let mut submitted = std::collections::BTreeMap::new();
            let mut moved_above_window = 0;
            while sequencer.verified_tip() < block::Height(heights) {
                let tip = sequencer.verified_tip();
                let top = sequencer.commit_window_top();
                for height in sequencer.submittable_heights() {
                    let body = sequencer.submission_body(height).unwrap();
                    let admission = submission_decode_admission(top, height);
                    let lease = leases.get_mut(&height.0).unwrap();
                    let target = wire_bytes + decoded_bytes;
                    if lease_decoded_body(lease, target, admission, &pool).is_err() {
                        assert_eq!(
                            admission,
                            Admission::WithinLimit,
                            "Consensus funds commit-window body {} ({range:?}, {wire_bytes})",
                            height.0
                        );
                        break;
                    }
                    if height > top && lease.consumer() == Consumer::Consensus {
                        moved_above_window += 1;
                    }
                    let item = sequencer
                        .prepare_submit(height, body.id, decoded_bytes)
                        .unwrap();
                    submitted.insert(height, item);
                }
                if leases
                    .range(top.0 + 1..)
                    .any(|(_, lease)| lease.consumer() == Consumer::Consensus)
                {
                    assert!(
                        pool.available_for(Consumer::Consensus) >= FLOOR_CONSENSUS_HEADROOM_BYTES,
                        "bodies above the window leave the floor its headroom"
                    );
                }

                let committed = match range {
                    Some(_) => top,
                    None => next_height(tip).unwrap(),
                }
                .min(block::Height(heights));
                assert!(
                    submitted.contains_key(&committed),
                    "every body up to {} submits ({range:?}, {wire_bytes})",
                    committed.0
                );
                sequencer.advance_verified_tip(committed, true);
                // The driver drops each committed block, which ends its lease.
                for change in sequencer.take_payload_changes() {
                    if let PayloadChange::Detach { id, .. } = change {
                        leases.remove(&u32::try_from(id.0).unwrap());
                    }
                }
                let ended: Vec<_> = submitted.range(..=committed).map(|(h, _)| *h).collect();
                for height in ended {
                    let item = submitted.remove(&height).unwrap();
                    assert!(sequencer.finish_submission(
                        item.owner,
                        item.source,
                        item.token,
                        item.height,
                        item.hash
                    ));
                }
                let _ = sequencer.take_payload_changes();
            }
            assert_eq!(
                moved_above_window > 0,
                room_above,
                "bodies above the window use Consensus when it has room ({range:?}, \
                 {wire_bytes})"
            );
        }
    }

    fn retention_test_task() -> SequencerIO {
        let frontiers = genesis_frontiers();
        let (_body_tx, body_rx) = mpsc::channel(1);
        let (_control_tx, control_rx) = mpsc::unbounded_channel();
        let (actions, _actions_rx) = mpsc::channel(1);
        let (view_tx, _view_rx) = watch::channel(initial_view(frontiers, &Default::default()));
        let budget = ByteBudget::new(1_000_000);
        SequencerIO::new(
            Sequencer::new(block::Height(0), 1),
            Arc::new(WorkQueue::with_test_pool(block::Height(0), budget.clone())),
            Arc::new(PeerRegistry::new()),
            actions,
            ThroughputMeter::new(Instant::now()),
            frontiers,
            Some(super::test_work_scope()),
            crate::zakura::header_sync::SeededRetryJitter::new([0; 32]),
            std::sync::Arc::new(crate::zakura::block_sync::BlockSyncClock),
            body_rx,
            control_rx,
            Arc::new(std::sync::atomic::AtomicU64::new(0)),
            Arc::new(std::sync::atomic::AtomicU64::new(0)),
            view_tx,
            Duration::from_secs(1),
            ZakuraTrace::noop(),
            super::test_decoded_pool(),
        )
    }

    /// A set `max_inflight_block_bytes` caps `Consumer::BlockSync` through
    /// every refresh tick (`02 §8`). Unset, the refresh sizes the cap from
    /// the peers' windows and the commit rate, here the floor.
    #[tokio::test]
    async fn refresh_ticks_keep_an_operator_block_sync_cap() {
        use crate::zakura::memory::{Consumer, MemoryPlan};

        for configured in [None, Some(64 << 20)] {
            let mut config = crate::Config::default();
            config.zakura.block_sync.max_inflight_block_bytes = configured;
            let plan = MemoryPlan::size(16 << 30, &config, &config.network)
                .expect("a default node's plan fits 16 GiB");
            let memory = BlockSyncMemory::new(plan.build_pool(), None)
                .with_operator_caps(&plan.operator_caps);
            let cap = || memory.pool.snapshot().consumers[Consumer::BlockSync.index()].cap;
            let (_body_tx, body_rx) = mpsc::channel(1);
            let (_control_tx, control_rx) = mpsc::unbounded_channel();
            let (actions, _actions_rx) = mpsc::channel(1);
            let frontiers = genesis_frontiers();
            let (view_tx, _view_rx) = watch::channel(initial_view(frontiers, &Default::default()));
            let mut task = SequencerIO::new(
                Sequencer::new(block::Height(0), 1),
                Arc::new(WorkQueue::new(
                    block::Height(0),
                    ByteBudget::new(u64::MAX),
                    memory.pool.clone(),
                )),
                Arc::new(PeerRegistry::new()),
                actions,
                ThroughputMeter::new(Instant::now()),
                frontiers,
                Some(super::test_work_scope()),
                crate::zakura::header_sync::SeededRetryJitter::new([0; 32]),
                std::sync::Arc::new(crate::zakura::block_sync::BlockSyncClock),
                body_rx,
                control_rx,
                Arc::new(std::sync::atomic::AtomicU64::new(0)),
                Arc::new(std::sync::atomic::AtomicU64::new(0)),
                view_tx,
                Duration::from_secs(1),
                ZakuraTrace::noop(),
                super::test_decoded_pool(),
            )
            .with_memory_limits(&memory);
            if let Some(bytes) = configured {
                assert_eq!(cap(), bytes, "the plan caps BlockSync at the set value");
            }

            for _ in 0..3 {
                task.refresh_look_ahead_cap();
            }

            assert_eq!(
                cap(),
                configured.unwrap_or(super::super::config::DEFAULT_BS_BBR_MIN_CWND_BYTES),
                "configured: {configured:?}"
            );
        }
    }

    #[tokio::test]
    async fn state_version_refresh_does_not_retire_body_authority() {
        let frontiers = genesis_frontiers();
        let scope = super::test_work_scope();
        let (_body_tx, body_rx) = mpsc::channel(1);
        let (_control_tx, control_rx) = mpsc::unbounded_channel();
        let (actions, _actions_rx) = mpsc::channel(1);
        let (view_tx, _view_rx) = watch::channel(initial_view(frontiers, &Default::default()));
        let budget = ByteBudget::new(123);
        let mut task = SequencerIO::new(
            Sequencer::new(block::Height(0), 1),
            Arc::new(WorkQueue::with_test_pool(block::Height(0), budget.clone())),
            Arc::new(PeerRegistry::new()),
            actions,
            ThroughputMeter::new(Instant::now()),
            frontiers,
            Some(scope),
            crate::zakura::header_sync::SeededRetryJitter::new([0; 32]),
            std::sync::Arc::new(crate::zakura::block_sync::BlockSyncClock),
            body_rx,
            control_rx,
            Arc::new(std::sync::atomic::AtomicU64::new(0)),
            Arc::new(std::sync::atomic::AtomicU64::new(0)),
            view_tx,
            Duration::from_secs(1),
            ZakuraTrace::noop(),
            super::test_decoded_pool(),
        );

        assert!(
            !task
                .handle_control_input(SequencerControlInput::StateVersionChanged(
                    zakura_header_chain::StateVersion::new(9),
                ))
                .await,
            "a CAS-coordinate refresh does not require a scheduling reaction"
        );
        assert_eq!(task.state.current_scope(), Some(scope));
        assert_eq!(
            task.state.current_state_version(),
            Some(zakura_header_chain::StateVersion::new(9))
        );
    }

    #[tokio::test]
    async fn same_target_scope_advance_preserves_downloaded_bodies() {
        let frontiers = genesis_frontiers();
        let old_scope = super::test_work_scope();
        let input_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let input_decoded_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let (_body_tx, body_rx) = mpsc::channel(1);
        let (_control_tx, control_rx) = mpsc::unbounded_channel();
        let (actions, _actions_rx) = mpsc::channel(1);
        let (view_tx, _view_rx) = watch::channel(initial_view(frontiers, &Default::default()));
        let budget = ByteBudget::new(123);
        let mut task = SequencerIO::new(
            Sequencer::new(block::Height(0), 1),
            Arc::new(WorkQueue::with_test_pool(block::Height(0), budget.clone())),
            Arc::new(PeerRegistry::new()),
            actions,
            ThroughputMeter::new(Instant::now()),
            frontiers,
            Some(old_scope),
            crate::zakura::header_sync::SeededRetryJitter::new([0; 32]),
            std::sync::Arc::new(crate::zakura::block_sync::BlockSyncClock),
            body_rx,
            control_rx,
            input_bytes.clone(),
            input_decoded_bytes.clone(),
            view_tx,
            Duration::from_secs(1),
            ZakuraTrace::noop(),
            super::test_decoded_pool(),
        );
        let mut advanced_scope = old_scope;
        advanced_scope.header.header_generation = zakura_header_chain::HeaderGeneration::new(8);
        advanced_scope.verified_generation = zakura_header_chain::VerifiedGeneration::new(9);
        advanced_scope.header.branch.anchor_hash = block::Hash([8; 32]);

        assert!(
            !task
                .handle_control_input(SequencerControlInput::WorkAuthorityRefreshed {
                    authority: advanced_scope,
                })
                .await,
            "a same-target authority advance does not require a destructive reaction"
        );
        assert_eq!(task.state.current_scope(), Some(advanced_scope));
        assert_eq!(task.state.reset_epoch(), 0);

        let mut body = queued_test_body(input_bytes, input_decoded_bytes);
        body.leave_queue();
        task.handle_accept_body(body);

        assert_eq!(task.state.sequencer().applying_len(), 1);
        assert_eq!(task.state.sequencer().reorder_len(), 0);
    }

    #[tokio::test]
    async fn body_invalid_reselection_resets_block_pipeline() {
        let frontiers = genesis_frontiers();
        let old_authority = super::test_work_scope();
        let work = Arc::new(WorkQueue::with_test_pool(
            block::Height(0),
            ByteBudget::new(u64::MAX),
        ));
        work.extend(
            old_authority,
            [(
                block::Height(2),
                block::Hash([2; 32]),
                BlockSizeEstimate::Advertised(123),
            )],
        );
        let input_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let input_decoded_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let (_body_tx, body_rx) = mpsc::channel(1);
        let (_control_tx, control_rx) = mpsc::unbounded_channel();
        let (actions, _actions_rx) = mpsc::channel(1);
        let (view_tx, _view_rx) = watch::channel(initial_view(frontiers, &Default::default()));
        let mut task = SequencerIO::new(
            Sequencer::new(block::Height(0), 1),
            work.clone(),
            Arc::new(PeerRegistry::new()),
            actions,
            ThroughputMeter::new(Instant::now()),
            frontiers,
            Some(old_authority),
            crate::zakura::header_sync::SeededRetryJitter::new([0; 32]),
            std::sync::Arc::new(crate::zakura::block_sync::BlockSyncClock),
            body_rx,
            control_rx,
            input_bytes.clone(),
            input_decoded_bytes.clone(),
            view_tx,
            Duration::from_secs(1),
            ZakuraTrace::noop(),
            super::test_decoded_pool(),
        );

        let mut body = queued_test_body(input_bytes, input_decoded_bytes);
        body.leave_queue();
        task.handle_accept_body(body);
        assert_eq!(task.state.sequencer().applying_len(), 1);
        assert_eq!(work.pending_len(), 1);

        let mut new_authority = old_authority;
        new_authority.body_work_epoch = zakura_header_chain::BodyWorkEpoch::new(1);
        assert!(
            task.handle_control_input(SequencerControlInput::BodyWorkEpochChanged {
                authority: new_authority,
                frontiers,
            })
            .await
        );

        assert_eq!(task.state.sequencer().floor(), frontiers.verified_block_tip);
        assert_eq!(task.state.sequencer().applying_len(), 0);
        assert_eq!(task.state.sequencer().reorder_len(), 0);
        assert_eq!(work.pending_len(), 0);
        assert_eq!(work.in_flight_len(), 0);
        assert_eq!(task.state.reset_epoch(), 1);
    }

    #[tokio::test]
    async fn stale_retry_completion_releases_only_exact_infrastructure() {
        let frontiers = genesis_frontiers();
        let input_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let input_decoded_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let (_body_tx, body_rx) = mpsc::channel(1);
        let (_control_tx, control_rx) = mpsc::unbounded_channel();
        let (actions, mut actions_rx) = mpsc::channel(4);
        let (view_tx, _view_rx) = watch::channel(initial_view(frontiers, &Default::default()));
        let budget = ByteBudget::new(123);
        let mut task = SequencerIO::new(
            Sequencer::new(block::Height(0), 1),
            Arc::new(WorkQueue::with_test_pool(block::Height(0), budget.clone())),
            Arc::new(PeerRegistry::new()),
            actions,
            ThroughputMeter::new(Instant::now()),
            frontiers,
            Some(super::test_work_scope()),
            crate::zakura::header_sync::SeededRetryJitter::new([0; 32]),
            std::sync::Arc::new(crate::zakura::block_sync::BlockSyncClock),
            body_rx,
            control_rx,
            input_bytes.clone(),
            input_decoded_bytes.clone(),
            view_tx,
            Duration::from_secs(1),
            ZakuraTrace::noop(),
            super::test_decoded_pool(),
        );

        let mut body = queued_test_body(input_bytes.clone(), input_decoded_bytes.clone());
        body.leave_queue();
        task.handle_accept_body(body);
        task.submit_pending_blocks().await;
        let BlockSyncAction::SubmitBlock {
            owner,
            source,
            token,
            block,
        } = actions_rx.recv().await.expect("body is submitted")
        else {
            panic!("expected a body submission");
        };
        let height = block.coinbase_height().expect("test block has height");
        let hash = block.hash();
        let outcome = super::test_block_apply_outcome(BlockApplyResult::Unavailable);

        assert_eq!(
            finish_apply(
                &mut task,
                owner,
                source,
                token,
                height,
                hash,
                outcome,
                BTreeSet::new(),
                None,
                None,
                Some(owner.authority.body_work_epoch),
            )
            .await,
            (false, false),
            "a stale transient completion cannot trigger scheduling or reaction"
        );
        assert!(!task.state.sequencer().applying_contains(height));
        assert_eq!(task.state.sequencer().in_flight_submission_count(), 0);
        assert!(
            task.state.body_retries().is_empty(),
            "stale transient completion cannot create a retry episode"
        );
        assert!(
            actions_rx.try_recv().is_err(),
            "stale completion emits no action"
        );

        let mut current_scope = super::test_work_scope();
        current_scope.verified_generation = zakura_header_chain::VerifiedGeneration::new(9);
        current_scope.body_work_epoch = zakura_header_chain::BodyWorkEpoch::new(1);
        assert!(
            task.handle_control_input(SequencerControlInput::BodyWorkEpochChanged {
                authority: current_scope,
                frontiers,
            })
            .await
        );
        assert_eq!(task.state.sequencer().floor(), block::Height(0));

        let mut old_body = queued_test_body(input_bytes, input_decoded_bytes);
        old_body.leave_queue();
        task.handle_accept_body(old_body);
        assert_eq!(task.state.sequencer().reorder_len(), 0);
        assert_eq!(task.state.sequencer().applying_len(), 0);
    }

    /// The sequencer reports a stale-scope refusal against the epoch it
    /// applied, not the reactor's. Before it applies the reset, it buffers an
    /// old-epoch body as current and reports nothing, however far the
    /// reactor's authority moved. After it applies the reset, it refuses the
    /// same body and names the epoch it applied.
    #[tokio::test]
    async fn stale_scope_refusal_names_the_epoch_the_sequencer_applied() {
        use super::super::block_sync_observe::{BlockEvent, BlockSyncObserver, ObserverSlot};

        #[derive(Debug, Default)]
        struct Refusals(std::sync::Mutex<Vec<BlockEvent>>);
        impl BlockSyncObserver for Refusals {
            fn observe(&self, event: BlockEvent) {
                if matches!(event, BlockEvent::StaleScope { .. }) {
                    self.0.lock().unwrap().push(event);
                }
            }
        }

        let frontiers = genesis_frontiers();
        let old_scope = super::test_work_scope();
        let input_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let input_decoded_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let (_body_tx, body_rx) = mpsc::channel(1);
        let (_control_tx, control_rx) = mpsc::unbounded_channel();
        let (actions, _actions_rx) = mpsc::channel(4);
        let (view_tx, _view_rx) = watch::channel(initial_view(frontiers, &Default::default()));
        let refusals = Arc::new(Refusals::default());
        let mut task = SequencerIO::new(
            Sequencer::new(block::Height(0), 1),
            Arc::new(WorkQueue::with_test_pool(
                block::Height(0),
                ByteBudget::new(123),
            )),
            Arc::new(PeerRegistry::new()),
            actions,
            ThroughputMeter::new(Instant::now()),
            frontiers,
            Some(old_scope),
            crate::zakura::header_sync::SeededRetryJitter::new([0; 32]),
            std::sync::Arc::new(crate::zakura::block_sync::BlockSyncClock),
            body_rx,
            control_rx,
            input_bytes.clone(),
            input_decoded_bytes.clone(),
            view_tx,
            Duration::from_secs(1),
            ZakuraTrace::noop(),
            super::test_decoded_pool(),
        )
        .with_observer(ObserverSlot(Some(refusals.clone())));

        // The reactor's authority can already name epoch 1 here: it reports
        // `AuthorityChanged` before it sends `BodyWorkEpochChanged`.
        let mut early = queued_test_body(input_bytes.clone(), input_decoded_bytes.clone());
        early.leave_queue();
        task.handle_accept_body(early);
        assert_eq!(task.state.sequencer().applying_len(), 1);
        assert_eq!(*refusals.0.lock().unwrap(), []);

        let mut new_scope = old_scope;
        new_scope.body_work_epoch = zakura_header_chain::BodyWorkEpoch::new(1);
        assert!(
            task.handle_control_input(SequencerControlInput::BodyWorkEpochChanged {
                authority: new_scope,
                frontiers,
            })
            .await
        );
        let mut late = queued_test_body(input_bytes, input_decoded_bytes);
        late.leave_queue();
        let owner = late.owner;
        task.handle_accept_body(late);
        assert_eq!(task.state.sequencer().applying_len(), 0);
        let refusals = refusals.0.lock().unwrap();
        let [BlockEvent::StaleScope { body, scope_epoch }] = refusals.as_slice() else {
            panic!("one refusal: {refusals:?}");
        };
        assert_eq!(body.owner, owner);
        assert_eq!(*scope_epoch, Some(new_scope.body_work_epoch));
    }

    #[tokio::test]
    async fn consensus_invalid_evidence_waits_for_action_capacity() {
        let frontiers = genesis_frontiers();
        let input_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let input_decoded_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let (_body_tx, body_rx) = mpsc::channel(1);
        let (_control_tx, control_rx) = mpsc::unbounded_channel();
        let (actions, mut actions_rx) = mpsc::channel(1 + BS_ACTION_CONTROL_RESERVE);
        let action_sender = actions.clone();
        let (view_tx, _view_rx) = watch::channel(initial_view(frontiers, &Default::default()));
        let budget = ByteBudget::new(123);
        let mut task = SequencerIO::new(
            Sequencer::new(block::Height(0), 1),
            Arc::new(WorkQueue::with_test_pool(block::Height(0), budget.clone())),
            Arc::new(PeerRegistry::new()),
            actions,
            ThroughputMeter::new(Instant::now()),
            frontiers,
            Some(super::test_work_scope()),
            crate::zakura::header_sync::SeededRetryJitter::new([0; 32]),
            std::sync::Arc::new(crate::zakura::block_sync::BlockSyncClock),
            body_rx,
            control_rx,
            input_bytes.clone(),
            input_decoded_bytes.clone(),
            view_tx,
            Duration::from_millis(20),
            ZakuraTrace::noop(),
            super::test_decoded_pool(),
        );

        let mut body = queued_test_body(input_bytes, input_decoded_bytes);
        body.leave_queue();
        task.handle_accept_body(body);
        task.submit_pending_blocks().await;
        let BlockSyncAction::SubmitBlock {
            owner,
            source,
            token,
            block,
        } = actions_rx.recv().await.expect("body is submitted")
        else {
            panic!("expected a body submission");
        };
        let height = block.coinbase_height().expect("test block has height");
        let hash = block.hash();
        let invalid = zakura_header_chain::ConsensusBodyInvalid {
            hash,
            evidence: zakura_header_chain::EvidenceId::from_digest([0xa1; 32]),
            rule: zakura_header_chain::BodyRuleId::new("test.consensus_invalid"),
            source,
        };
        let outcome = BlockApplyOutcome::consensus_invalid(invalid.clone());

        for _ in 0..action_sender.max_capacity() {
            action_sender
                .send(BlockSyncAction::Misbehavior {
                    conn_id: None,
                    peer: ZakuraPeerId::new(vec![0xee; 32])
                        .expect("the filler peer ID has the required length"),
                    reason: BlockSyncMisbehavior::InvalidBlock,
                })
                .await
                .expect("the filler occupies the action channel");
        }
        let completion = tokio::spawn(async move {
            let result = finish_apply(
                &mut task,
                owner,
                source,
                token,
                height,
                hash,
                outcome,
                BTreeSet::new(),
                None,
                Some((owner, zakura_header_chain::StateVersion::new(7))),
                Some(owner.authority.body_work_epoch),
            )
            .await;
            (task, result)
        });

        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !completion.is_finished(),
            "invalidity must remain pending after the ordinary action timeout",
        );
        for _ in 0..action_sender.max_capacity() {
            assert!(matches!(
                actions_rx.recv().await,
                Some(BlockSyncAction::Misbehavior {
                    reason: BlockSyncMisbehavior::InvalidBlock,
                    ..
                })
            ));
        }
        assert!(matches!(
            actions_rx.recv().await,
            Some(BlockSyncAction::RecordBodyInvalid {
                expected_version,
                invalid: actual,
            }) if expected_version == zakura_header_chain::StateVersion::new(7)
                && actual == invalid
        ));

        let (task, result) = completion.await.expect("the sequencer task does not panic");
        assert_eq!(result, (true, true));
        assert!(
            !task.state.sequencer().applying_contains(height),
            "the sequencer retires the body only after it hands off invalidity",
        );
        assert!(matches!(
            actions_rx.recv().await,
            Some(BlockSyncAction::Misbehavior {
                reason: BlockSyncMisbehavior::ConsensusBodyInvalid(actual),
                ..
            }) if actual == invalid
        ));
    }

    #[tokio::test]
    async fn retryable_evidence_waits_for_action_capacity() {
        let frontiers = genesis_frontiers();
        let input_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let input_decoded_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let (_body_tx, body_rx) = mpsc::channel(1);
        let (_control_tx, control_rx) = mpsc::unbounded_channel();
        let (actions, mut actions_rx) = mpsc::channel(1);
        let action_sender = actions.clone();
        let (view_tx, _view_rx) = watch::channel(initial_view(frontiers, &Default::default()));
        let budget = ByteBudget::new(123);
        let mut task = SequencerIO::new(
            Sequencer::new(block::Height(0), 1),
            Arc::new(WorkQueue::with_test_pool(block::Height(0), budget.clone())),
            Arc::new(PeerRegistry::new()),
            actions,
            ThroughputMeter::new(Instant::now()),
            frontiers,
            Some(super::test_work_scope()),
            crate::zakura::header_sync::SeededRetryJitter::new([0; 32]),
            std::sync::Arc::new(crate::zakura::block_sync::BlockSyncClock),
            body_rx,
            control_rx,
            input_bytes.clone(),
            input_decoded_bytes.clone(),
            view_tx,
            Duration::from_millis(20),
            ZakuraTrace::noop(),
            super::test_decoded_pool(),
        );

        let mut body = queued_test_body(input_bytes, input_decoded_bytes);
        body.leave_queue();
        task.handle_accept_body(body);
        task.submit_pending_blocks().await;
        let BlockSyncAction::SubmitBlock {
            owner,
            source,
            token,
            block,
        } = actions_rx.recv().await.expect("body is submitted")
        else {
            panic!("expected a body submission");
        };
        let height = block.coinbase_height().expect("test block has height");
        let hash = block.hash();
        let outcome = BlockApplyOutcome::retryable(zakura_header_chain::TransientBodyFailure {
            hash,
            evidence: zakura_header_chain::EvidenceId::from_digest([0xa2; 32]),
            kind: zakura_header_chain::TransientBodyFailureKind::VerifierUnavailable,
            availability: zakura_header_chain::BodyUnavailableSummary::default(),
        });

        action_sender
            .send(BlockSyncAction::Misbehavior {
                conn_id: None,
                peer: ZakuraPeerId::new(vec![0xee; 32])
                    .expect("the filler peer ID has the required length"),
                reason: BlockSyncMisbehavior::InvalidBlock,
            })
            .await
            .expect("the filler occupies the action channel");
        let completion = tokio::spawn(async move {
            let result = finish_apply(
                &mut task,
                owner,
                source,
                token,
                height,
                hash,
                outcome,
                BTreeSet::new(),
                None,
                Some((owner, zakura_header_chain::StateVersion::new(8))),
                Some(owner.authority.body_work_epoch),
            )
            .await;
            (task, result)
        });

        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !completion.is_finished(),
            "retry state must remain pending after the ordinary action timeout",
        );
        assert!(matches!(
            actions_rx.recv().await,
            Some(BlockSyncAction::Misbehavior {
                reason: BlockSyncMisbehavior::InvalidBlock,
                ..
            })
        ));
        assert!(matches!(
            actions_rx.recv().await,
            Some(BlockSyncAction::RecordBodyUnavailable {
                expected_version,
                failure,
            }) if expected_version == zakura_header_chain::StateVersion::new(8)
                && failure.hash == hash
                && failure.evidence
                    == zakura_header_chain::EvidenceId::from_digest([0xa2; 32])
                && failure.kind
                    == zakura_header_chain::TransientBodyFailureKind::VerifierUnavailable
        ));

        let (task, result) = completion.await.expect("the sequencer task does not panic");
        assert_eq!(result, (true, true));
        assert!(
            !task.state.sequencer().applying_contains(height),
            "the sequencer retires the body only after it hands off retry state",
        );
    }

    /// A wall clock a fixed offset from the host's, standing in for a
    /// simulated run whose scenario UTC differs from the host.
    struct OffsetClock(chrono::Duration);

    impl zakura_header_chain::Clock for OffsetClock {
        /// The host's UTC plus the offset.
        fn now(&self) -> chrono::DateTime<chrono::Utc> {
            chrono::Utc::now() + self.0
        }
    }

    #[tokio::test]
    async fn retry_deadline_follows_the_sequencer_clock() {
        let frontiers = genesis_frontiers();
        let input_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let input_decoded_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let (_body_tx, body_rx) = mpsc::channel(1);
        let (_control_tx, control_rx) = mpsc::unbounded_channel();
        let (actions, mut actions_rx) = mpsc::channel(4);
        let (view_tx, _view_rx) = watch::channel(initial_view(frontiers, &Default::default()));
        let registry = Arc::new(PeerRegistry::new());
        // A day ahead, so an episode or failure dated by the host clock lands a
        // day early: the deadline collapses to now, or the episode alarms.
        let budget = ByteBudget::new(123);
        let mut task = SequencerIO::new(
            Sequencer::new(block::Height(0), 1),
            Arc::new(WorkQueue::with_test_pool(block::Height(0), budget)),
            registry.clone(),
            actions,
            ThroughputMeter::new(Instant::now()),
            frontiers,
            Some(super::test_work_scope()),
            crate::zakura::header_sync::SeededRetryJitter::new([0; 32]),
            Arc::new(OffsetClock(chrono::Duration::days(1))),
            body_rx,
            control_rx,
            input_bytes.clone(),
            input_decoded_bytes.clone(),
            view_tx,
            Duration::from_secs(1),
            ZakuraTrace::noop(),
            super::test_decoded_pool(),
        );

        let mut body = queued_test_body(input_bytes, input_decoded_bytes);
        body.leave_queue();
        task.handle_accept_body(body);
        task.submit_pending_blocks().await;
        let BlockSyncAction::SubmitBlock {
            owner,
            source,
            token,
            block,
        } = actions_rx.recv().await.expect("body is submitted")
        else {
            panic!("expected a body submission");
        };
        let height = block.coinbase_height().expect("test block has height");
        let hash = block.hash();
        let outcome = BlockApplyOutcome::retryable(zakura_header_chain::TransientBodyFailure {
            hash,
            evidence: zakura_header_chain::EvidenceId::from_digest([0xa3; 32]),
            kind: zakura_header_chain::TransientBodyFailureKind::VerifierUnavailable,
            availability: zakura_header_chain::BodyUnavailableSummary::default(),
        });

        let before = Instant::now();
        finish_apply(
            &mut task,
            owner,
            source,
            token,
            height,
            hash,
            outcome,
            BTreeSet::new(),
            None,
            Some((owner, zakura_header_chain::StateVersion::new(8))),
            Some(owner.authority.body_work_epoch),
        )
        .await;
        let after = Instant::now();

        // The first retry backs off one second, give or take 10% jitter.
        let peer = ZakuraPeerId::new(vec![1; 32]).expect("test peer id is valid");
        let deadline = registry
            .next_body_retry_deadline(&peer, before)
            .expect("the failed supplier is deferred");
        assert!(
            deadline >= before + Duration::from_millis(900)
                && deadline <= after + Duration::from_millis(1_100),
            "the retry is one backoff out, not {:?} after the failure",
            deadline.saturating_duration_since(before),
        );
    }

    #[tokio::test]
    async fn closed_action_receiver_retains_exact_required_evidence() {
        let frontiers = genesis_frontiers();
        let input_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let input_decoded_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let (_body_tx, body_rx) = mpsc::channel(1);
        let (_control_tx, control_rx) = mpsc::unbounded_channel();
        let (actions, mut actions_rx) = mpsc::channel(1);
        let (view_tx, _view_rx) = watch::channel(initial_view(frontiers, &Default::default()));
        let budget = ByteBudget::new(123);
        let mut task = SequencerIO::new(
            Sequencer::new(block::Height(0), 1),
            Arc::new(WorkQueue::with_test_pool(block::Height(0), budget.clone())),
            Arc::new(PeerRegistry::new()),
            actions,
            ThroughputMeter::new(Instant::now()),
            frontiers,
            Some(super::test_work_scope()),
            crate::zakura::header_sync::SeededRetryJitter::new([0; 32]),
            std::sync::Arc::new(crate::zakura::block_sync::BlockSyncClock),
            body_rx,
            control_rx,
            input_bytes.clone(),
            input_decoded_bytes.clone(),
            view_tx,
            Duration::from_millis(20),
            ZakuraTrace::noop(),
            super::test_decoded_pool(),
        );

        let mut body = queued_test_body(input_bytes, input_decoded_bytes);
        body.leave_queue();
        task.handle_accept_body(body);
        task.submit_pending_blocks().await;
        let BlockSyncAction::SubmitBlock {
            owner,
            source,
            token,
            block,
        } = actions_rx.recv().await.expect("body is submitted")
        else {
            panic!("expected a body submission");
        };
        drop(actions_rx);
        let height = block.coinbase_height().expect("test block has height");
        let hash = block.hash();

        let rule: Arc<str> = Arc::from("test.retained_consensus_invalid");
        let retained_rule = Arc::downgrade(&rule);
        let outcome =
            BlockApplyOutcome::consensus_invalid(zakura_header_chain::ConsensusBodyInvalid {
                hash,
                evidence: zakura_header_chain::EvidenceId::from_digest([0xa4; 32]),
                rule: zakura_header_chain::BodyRuleId::new(rule),
                source,
            });
        let mut handoff = tokio::spawn(async move {
            finish_apply(
                &mut task,
                owner,
                source,
                token,
                height,
                hash,
                outcome,
                BTreeSet::new(),
                None,
                Some((owner, zakura_header_chain::StateVersion::new(9))),
                Some(owner.authority.body_work_epoch),
            )
            .await;
        });

        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut handoff)
                .await
                .is_err(),
            "a closed receiver must leave the required handoff fail-closed",
        );
        assert!(
            retained_rule.upgrade().is_some(),
            "the fail-closed handoff must retain the exact invalidity evidence",
        );

        handoff.abort();
        let _ = handoff.await;
        assert!(
            retained_rule.upgrade().is_none(),
            "supervision cancellation releases the retained evidence",
        );
    }

    #[tokio::test]
    // IN-02: enumerate every commitment mismatch so each proves body-only
    // attribution while preserving the independently valid header.
    async fn each_commitment_mismatch_scores_only_body_delivery() {
        let kinds = [
            zakura_header_chain::BodyCommitmentKind::HeaderHash,
            zakura_header_chain::BodyCommitmentKind::TransactionMerkleRoot,
            zakura_header_chain::BodyCommitmentKind::AuthDataRoot,
            zakura_header_chain::BodyCommitmentKind::Other("test.other_commitment"),
        ];
        for (index, kind) in kinds.into_iter().enumerate() {
            for attribution_matches in [true, false] {
                let frontiers = genesis_frontiers();
                let input_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
                let input_decoded_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
                let (_body_tx, body_rx) = mpsc::channel(1);
                let (_control_tx, control_rx) = mpsc::unbounded_channel();
                let (actions, mut actions_rx) = mpsc::channel(4);
                let (view_tx, _view_rx) =
                    watch::channel(initial_view(frontiers, &Default::default()));
                let budget = ByteBudget::new(123);
                let mut task = SequencerIO::new(
                    Sequencer::new(block::Height(0), 1),
                    Arc::new(WorkQueue::with_test_pool(block::Height(0), budget.clone())),
                    Arc::new(PeerRegistry::new()),
                    actions,
                    ThroughputMeter::new(Instant::now()),
                    frontiers,
                    Some(super::test_work_scope()),
                    crate::zakura::header_sync::SeededRetryJitter::new([0; 32]),
                    std::sync::Arc::new(crate::zakura::block_sync::BlockSyncClock),
                    body_rx,
                    control_rx,
                    input_bytes.clone(),
                    input_decoded_bytes.clone(),
                    view_tx,
                    Duration::from_secs(1),
                    ZakuraTrace::noop(),
                    super::test_decoded_pool(),
                );

                let mut body = queued_test_body(input_bytes, input_decoded_bytes);
                body.leave_queue();
                task.handle_accept_body(body);
                task.submit_pending_blocks().await;
                let BlockSyncAction::SubmitBlock {
                    owner,
                    source,
                    token,
                    block,
                } = actions_rx.recv().await.expect("body is submitted")
                else {
                    panic!("expected a body submission");
                };
                let height = block.coinbase_height().expect("test block has height");
                let hash = block.hash();
                let attributed_source = if attribution_matches {
                    source
                } else {
                    zakura_header_chain::SourceId::from_digest([9; 32])
                };
                let marker = u8::try_from(index).expect("the mismatch matrix fits in u8");
                let mismatch = zakura_header_chain::BodyPayloadMismatch {
                    evidence: zakura_header_chain::EvidenceId::from_digest(
                        [marker.wrapping_add(0x80); 32],
                    ),
                    requested: hash,
                    delivered: block::Hash([marker.wrapping_add(0x40); 32]),
                    kind,
                    source: attributed_source,
                };
                let outcome = BlockApplyOutcome::payload_mismatch(mismatch);

                assert_eq!(
                    finish_apply(
                        &mut task,
                        owner,
                        source,
                        token,
                        height,
                        hash,
                        outcome,
                        BTreeSet::new(),
                        None,
                        Some((owner, zakura_header_chain::StateVersion::default())),
                        Some(owner.authority.body_work_epoch),
                    )
                    .await,
                    (true, true),
                    "a current mismatch retires the bad body and requests more work"
                );
                assert!(!task.state.sequencer().applying_contains(height));
                assert_eq!(task.state.sequencer().in_flight_submission_count(), 0);

                if attribution_matches {
                    assert!(matches!(
                        actions_rx.recv().await,
                        Some(BlockSyncAction::Misbehavior {
                            peer,
                            reason: BlockSyncMisbehavior::BodyPayloadMismatch(actual),
                            ..
                        }) if peer == ZakuraPeerId::new(vec![1; 32])
                            .expect("test peer ID is valid")
                            && actual == mismatch
                    ));
                }
                assert!(
                    actions_rx.try_recv().is_err(),
                    "payload mismatch can emit only exact-supplier scoring, never eligibility state"
                );
            }
        }
    }

    /// The reactor can deliver a payload mismatch before the
    /// `WorkAuthorityRefreshed` of a newer committed view. It judges the
    /// completion against the authority it last sent here, so the mismatch
    /// clears the retry state this task holds, and the refresh carries no
    /// supplier suppression forward.
    #[tokio::test]
    async fn mismatch_before_authority_refresh_leaves_no_supplier_suppressed() {
        let frontiers = genesis_frontiers();
        let old_authority = super::test_work_scope();
        let registry = Arc::new(PeerRegistry::new());
        let input_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let input_decoded_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let (_body_tx, body_rx) = mpsc::channel(1);
        let (_control_tx, control_rx) = mpsc::unbounded_channel();
        let (actions, mut actions_rx) = mpsc::channel(4);
        let (view_tx, _view_rx) = watch::channel(initial_view(frontiers, &Default::default()));
        let mut task = SequencerIO::new(
            Sequencer::new(block::Height(0), 1),
            Arc::new(WorkQueue::with_test_pool(
                block::Height(0),
                ByteBudget::new(123),
            )),
            registry.clone(),
            actions,
            ThroughputMeter::new(Instant::now()),
            frontiers,
            Some(old_authority),
            crate::zakura::header_sync::SeededRetryJitter::new([0; 32]),
            std::sync::Arc::new(crate::zakura::block_sync::BlockSyncClock),
            body_rx,
            control_rx,
            input_bytes.clone(),
            input_decoded_bytes.clone(),
            view_tx,
            Duration::from_secs(1),
            ZakuraTrace::noop(),
            super::test_decoded_pool(),
        );
        let mut body = queued_test_body(input_bytes, input_decoded_bytes);
        body.leave_queue();
        task.handle_accept_body(body);
        task.submit_pending_blocks().await;
        let BlockSyncAction::SubmitBlock {
            owner,
            source,
            token,
            block,
        } = actions_rx.recv().await.expect("body is submitted")
        else {
            panic!("expected a body submission");
        };
        let height = block.coinbase_height().expect("test block has height");
        let hash = block.hash();
        // An earlier unavailable answer deferred another supplier under the old
        // authority.
        let deferred = ZakuraPeerId::new(vec![2; 32]).expect("test peer ID is valid");
        let now = Instant::now();
        registry.defer_body_retry(
            [zakura_header_chain::SourceId::from_digest(
                deferred.digest(),
            )],
            old_authority,
            hash,
            now + Duration::from_secs(60),
        );
        let mut refreshed = old_authority;
        refreshed.header.header_generation = old_authority
            .header
            .header_generation
            .checked_next()
            .expect("the test generation has a successor");

        let mismatch = zakura_header_chain::BodyPayloadMismatch {
            evidence: zakura_header_chain::EvidenceId::from_digest([0x82; 32]),
            requested: hash,
            delivered: block::Hash([0x83; 32]),
            kind: zakura_header_chain::BodyCommitmentKind::AuthDataRoot,
            source,
        };
        let outcome = BlockApplyOutcome::payload_mismatch(mismatch);
        let _ = finish_apply(
            &mut task,
            owner,
            source,
            token,
            height,
            hash,
            outcome,
            BTreeSet::new(),
            None,
            Some((owner, zakura_header_chain::StateVersion::default())),
            Some(owner.authority.body_work_epoch),
        )
        .await;
        let _ = task
            .handle_control_input(SequencerControlInput::WorkAuthorityRefreshed {
                authority: refreshed,
            })
            .await;

        assert!(
            !registry.is_body_retry_avoided(&deferred, refreshed, hash, now),
            "the mismatch reopens the body to every supplier"
        );
    }

    /// A Sequencer peer report leaves the control reserve to the reactor. With
    /// only the reserve free, a tampered body's record waits for the driver and
    /// a replaceable report times out. The height is still reset so another
    /// supplier can serve it.
    #[tokio::test]
    async fn sequencer_misbehavior_leaves_the_control_reserve() {
        for kind in [
            zakura_header_chain::BodyCommitmentKind::AuthDataRoot,
            zakura_header_chain::BodyCommitmentKind::HeaderHash,
        ] {
            let tampered = kind.proves_tampered_body();
            let frontiers = genesis_frontiers();
            let input_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let input_decoded_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let (_body_tx, body_rx) = mpsc::channel(1);
            let (_control_tx, control_rx) = mpsc::unbounded_channel();
            let (actions, mut actions_rx) = mpsc::channel(2 + BS_ACTION_CONTROL_RESERVE);
            let (view_tx, _view_rx) = watch::channel(initial_view(frontiers, &Default::default()));
            let budget = ByteBudget::new(123);
            let mut task = SequencerIO::new(
                Sequencer::new(block::Height(0), 1),
                Arc::new(WorkQueue::with_test_pool(block::Height(0), budget.clone())),
                Arc::new(PeerRegistry::new()),
                actions.clone(),
                ThroughputMeter::new(Instant::now()),
                frontiers,
                Some(super::test_work_scope()),
                crate::zakura::header_sync::SeededRetryJitter::new([0; 32]),
                std::sync::Arc::new(crate::zakura::block_sync::BlockSyncClock),
                body_rx,
                control_rx,
                input_bytes.clone(),
                input_decoded_bytes.clone(),
                view_tx,
                Duration::from_millis(20),
                ZakuraTrace::noop(),
                super::test_decoded_pool(),
            );

            let mut body = queued_test_body(input_bytes, input_decoded_bytes);
            body.supplier.conn_id = 19;
            body.leave_queue();
            task.handle_accept_body(body);
            task.submit_pending_blocks().await;
            let BlockSyncAction::SubmitBlock {
                owner,
                source,
                token,
                block,
            } = actions_rx.recv().await.expect("body is submitted")
            else {
                panic!("expected a body submission");
            };
            let height = block.coinbase_height().expect("test block has height");
            let hash = block.hash();
            // Fill the channel up to the control reserve.
            let busy_peer = ZakuraPeerId::new(vec![7; 32]).expect("test peer ID is valid");
            for _ in 0..2 {
                actions
                    .try_send(BlockSyncAction::Misbehavior {
                        conn_id: None,
                        peer: busy_peer.clone(),
                        reason: BlockSyncMisbehavior::StatusSpam,
                    })
                    .expect("the filler fits outside the control reserve");
            }
            let mismatch = zakura_header_chain::BodyPayloadMismatch {
                evidence: zakura_header_chain::EvidenceId::from_digest([0x81; 32]),
                requested: hash,
                delivered: hash,
                kind,
                source,
            };
            let outcome = BlockApplyOutcome::payload_mismatch(mismatch);

            let finished = {
                let finish = finish_apply(
                    &mut task,
                    owner,
                    source,
                    token,
                    height,
                    hash,
                    outcome,
                    BTreeSet::new(),
                    None,
                    Some((owner, zakura_header_chain::StateVersion::default())),
                    Some(owner.authority.body_work_epoch),
                );
                tokio::pin!(finish);
                let early = tokio::time::timeout(Duration::from_millis(100), &mut finish).await;
                assert_eq!(
                    early.is_err(),
                    tampered,
                    "{kind:?}: only the tampering record outlasts the 20ms send timeout"
                );
                assert_eq!(
                    actions.capacity(),
                    BS_ACTION_CONTROL_RESERVE,
                    "{kind:?}: the report left the control reserve free"
                );
                drop(
                    actions
                        .try_reserve_many(ActionClass::Required.permits())
                        .expect("a reactor control action still fits"),
                );
                for _ in 0..2 {
                    assert!(matches!(
                        actions_rx.recv().await,
                        Some(BlockSyncAction::Misbehavior {
                            reason: BlockSyncMisbehavior::StatusSpam,
                            ..
                        })
                    ));
                }
                match early {
                    Ok(finished) => finished,
                    Err(_) => finish.await,
                }
            };
            assert_eq!(finished, (true, true));
            if tampered {
                assert!(matches!(
                    actions_rx.recv().await,
                    Some(BlockSyncAction::Misbehavior {
                        peer,
                        conn_id: Some(19),
                        reason: BlockSyncMisbehavior::BodyPayloadMismatch(actual),
                        ..
                    }) if peer == ZakuraPeerId::new(vec![1; 32]).expect("test peer ID is valid")
                        && actual == mismatch
                ));
            }
            assert!(
                actions_rx.try_recv().is_err(),
                "{kind:?}: a timed-out replaceable report is dropped"
            );
            assert!(!task.state.sequencer().applying_contains(height));
            assert!(
                task.state.sequencer().floor() < height,
                "the height is requestable again"
            );
        }
    }

    #[tokio::test]
    // IN-02: persist a consensus-invalid result.
    // Attribute it only to the authenticated supplier.
    async fn body_invalid_after_header_extension_reaches_header_dag() {
        for attribution_matches in [true, false] {
            let frontiers = genesis_frontiers();
            let input_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let input_decoded_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let (_body_tx, body_rx) = mpsc::channel(1);
            let (_control_tx, control_rx) = mpsc::unbounded_channel();
            let (actions, mut actions_rx) = mpsc::channel(4);
            let (view_tx, _view_rx) = watch::channel(initial_view(frontiers, &Default::default()));
            let budget = ByteBudget::new(123);
            let mut task = SequencerIO::new(
                Sequencer::new(block::Height(0), 1),
                Arc::new(WorkQueue::with_test_pool(block::Height(0), budget.clone())),
                Arc::new(PeerRegistry::new()),
                actions,
                ThroughputMeter::new(Instant::now()),
                frontiers,
                Some(super::test_work_scope()),
                crate::zakura::header_sync::SeededRetryJitter::new([0; 32]),
                std::sync::Arc::new(crate::zakura::block_sync::BlockSyncClock),
                body_rx,
                control_rx,
                input_bytes.clone(),
                input_decoded_bytes.clone(),
                view_tx,
                Duration::from_secs(1),
                ZakuraTrace::noop(),
                super::test_decoded_pool(),
            );

            let mut body = queued_test_body(input_bytes, input_decoded_bytes);
            body.leave_queue();
            task.handle_accept_body(body);
            task.submit_pending_blocks().await;
            let BlockSyncAction::SubmitBlock {
                owner,
                source,
                token,
                block,
            } = actions_rx.recv().await.expect("body is submitted")
            else {
                panic!("expected a body submission");
            };
            let height = block.coinbase_height().expect("test block has height");
            let hash = block.hash();
            let attributed_source = if attribution_matches {
                source
            } else {
                zakura_header_chain::SourceId::from_digest([9; 32])
            };
            let invalid = zakura_header_chain::ConsensusBodyInvalid {
                hash,
                evidence: zakura_header_chain::EvidenceId::from_digest([8; 32]),
                rule: zakura_header_chain::BodyRuleId::new("test.consensus_invalid"),
                source: attributed_source,
            };
            let outcome = BlockApplyOutcome::consensus_invalid(invalid.clone());
            let mut refreshed_authority = owner.authority();
            refreshed_authority.header.header_generation =
                zakura_header_chain::HeaderGeneration::new(8);
            refreshed_authority.header.branch.target_tip_hash = block::Hash([8; 32]);
            assert!(
                !task
                    .handle_control_input(SequencerControlInput::WorkAuthorityRefreshed {
                        authority: refreshed_authority,
                    })
                    .await
            );
            let semantic_owner = refreshed_authority.bind(owner.session_id(), owner.request_id());

            assert_eq!(
                finish_apply(
                    &mut task,
                    owner,
                    source,
                    token,
                    height,
                    hash,
                    outcome,
                    BTreeSet::new(),
                    None,
                    Some((semantic_owner, zakura_header_chain::StateVersion::default(),)),
                    Some(owner.authority.body_work_epoch),
                )
                .await,
                (true, true)
            );
            assert!(!task.state.sequencer().applying_contains(height));
            assert_eq!(task.state.sequencer().in_flight_submission_count(), 0);

            if attribution_matches {
                assert!(matches!(
                    actions_rx.recv().await,
                    Some(BlockSyncAction::RecordBodyInvalid {
                        expected_version,
                        invalid: actual,
                    }) if expected_version == zakura_header_chain::StateVersion::default()
                        && actual == invalid
                ));
                assert!(matches!(
                    actions_rx.recv().await,
                    Some(BlockSyncAction::Misbehavior {
                        peer,
                        reason: BlockSyncMisbehavior::ConsensusBodyInvalid(actual),
                        ..
                    }) if peer == ZakuraPeerId::new(vec![1; 32]).expect("test peer ID is valid")
                        && actual == invalid
                ));
            } else {
                assert!(
                    actions_rx.try_recv().is_err(),
                    "mismatched body attribution can neither mutate state nor score a peer"
                );
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn submission_retries_after_action_channel_capacity_returns() {
        let frontiers = genesis_frontiers();
        let body_input_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let body_input_decoded_attributed_memory_bytes =
            Arc::new(std::sync::atomic::AtomicU64::new(0));
        let (body_tx, body_rx) = mpsc::channel(1);
        let (_control_tx, control_rx) = mpsc::unbounded_channel();
        let (actions, mut actions_rx) = mpsc::channel(1);
        actions
            .try_send(BlockSyncAction::QueryNeededBlocks {
                query_id: std::num::NonZeroU64::new(1).expect("one is nonzero"),
                from: block::Height(1),
                limit: 1,
                best_header_tip: block::Height(1),
                scope: super::test_work_scope(),
            })
            .expect("test fills the action channel");
        let (view_tx, mut view_rx) = watch::channel(initial_view(frontiers, &Default::default()));
        let budget = ByteBudget::new(123);
        let task = SequencerIO::new(
            Sequencer::new(block::Height(0), 1),
            Arc::new(WorkQueue::with_test_pool(block::Height(0), budget.clone())),
            Arc::new(PeerRegistry::new()),
            actions,
            ThroughputMeter::new(Instant::now()),
            frontiers,
            Some(super::test_work_scope()),
            crate::zakura::header_sync::SeededRetryJitter::new([0; 32]),
            std::sync::Arc::new(crate::zakura::block_sync::BlockSyncClock),
            body_rx,
            control_rx,
            body_input_bytes.clone(),
            body_input_decoded_attributed_memory_bytes.clone(),
            view_tx,
            Duration::from_secs(1),
            ZakuraTrace::noop(),
            super::test_decoded_pool(),
        );
        let task = tokio::spawn(task.run());

        body_tx
            .send(queued_test_body(
                body_input_bytes,
                body_input_decoded_attributed_memory_bytes,
            ))
            .await
            .expect("body queues");

        time::timeout(Duration::from_secs(2), async {
            while view_rx.borrow_and_update().unsubmitted_applying_count == 0 {
                view_rx
                    .changed()
                    .await
                    .expect("sequencer view remains live");
            }
        })
        .await
        .expect("initial submission times out");

        assert!(matches!(
            actions_rx.recv().await,
            Some(BlockSyncAction::QueryNeededBlocks { .. })
        ));

        let retried = time::timeout(Duration::from_secs(1), actions_rx.recv())
            .await
            .expect("submission is retried after capacity returns")
            .expect("action channel remains live");
        assert!(matches!(
            retried,
            BlockSyncAction::SubmitBlock { owner, source, .. }
                if owner == super::super::test_work_owner()
                    && source == zakura_header_chain::SourceId::from_digest([1; 32])
        ));

        task.abort();
    }

    /// v12 F-313: two routines hand off at once into room for one body. The
    /// second charge counts the first, so only one body keeps its decoded copy.
    #[test]
    fn simultaneous_handoffs_cannot_share_one_body_of_room() {
        const BODY: u64 = 1_000;
        let input_decoded = Arc::new(AtomicU64::new(0));
        let mut view = initial_view(genesis_frontiers(), &Default::default());
        view.applying_decoded_attributed_memory_bytes =
            BS_MAX_DECODED_SUBMISSION_WINDOW_BYTES - BODY;
        let (_view_tx, view_rx) = watch::channel(view);

        let first = charge_decoded_handoff(&input_decoded, &view_rx, BODY);
        assert!(first.is_some());
        assert!(charge_decoded_handoff(&input_decoded, &view_rx, BODY).is_none());
        assert_eq!(input_decoded.load(Ordering::Relaxed), BODY);
        drop(first);
        assert_eq!(input_decoded.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn handoff_publishes_applying_decoded_bytes_before_submission() {
        let frontiers = genesis_frontiers();
        let body_input_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let body_input_decoded_attributed_memory_bytes =
            Arc::new(std::sync::atomic::AtomicU64::new(0));
        let mut body = queued_test_body(
            body_input_bytes.clone(),
            body_input_decoded_attributed_memory_bytes.clone(),
        );
        let (_body_tx, body_rx) = mpsc::channel(1);
        let (_control_tx, control_rx) = mpsc::unbounded_channel();
        let (actions, _actions_rx) = mpsc::channel(1);
        let (view_tx, view_rx) = watch::channel(initial_view(frontiers, &Default::default()));
        let budget = ByteBudget::new(123);
        let mut task = SequencerIO::new(
            Sequencer::new(block::Height(0), 1),
            Arc::new(WorkQueue::with_test_pool(block::Height(0), budget.clone())),
            Arc::new(PeerRegistry::new()),
            actions,
            ThroughputMeter::new(Instant::now()),
            frontiers,
            Some(super::test_work_scope()),
            crate::zakura::header_sync::SeededRetryJitter::new([0; 32]),
            std::sync::Arc::new(crate::zakura::block_sync::BlockSyncClock),
            body_rx,
            control_rx,
            body_input_bytes,
            body_input_decoded_attributed_memory_bytes,
            view_tx,
            Duration::from_secs(60),
            ZakuraTrace::noop(),
            super::test_decoded_pool(),
        );

        body.leave_queue();
        task.handle_accept_body(body);
        task.publish_decoded_ownership_view();

        let handoff = *view_rx.borrow();
        assert_eq!(handoff.sequencer_input_decoded_attributed_memory_bytes, 0);
        assert!(handoff.applying_decoded_attributed_memory_bytes > 0);
        assert_eq!(handoff.reorder_decoded_attributed_memory_bytes, 0);
        assert_eq!(
            handoff.active_pipeline_decoded_attributed_memory_bytes,
            handoff.applying_decoded_attributed_memory_bytes
        );
    }

    #[test]
    fn dropping_task_releases_queue_and_leaves_the_published_decoded_view() {
        let frontiers = genesis_frontiers();
        let (body_tx, body_rx) = mpsc::channel(1);
        let body_input_bytes = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let body_input_decoded_attributed_memory_bytes =
            Arc::new(std::sync::atomic::AtomicU64::new(0));
        body_tx
            .try_send(queued_test_body(
                body_input_bytes.clone(),
                body_input_decoded_attributed_memory_bytes.clone(),
            ))
            .expect("body channel has capacity");
        let (_control_tx, control_rx) = mpsc::unbounded_channel();
        let (actions, _actions_rx) = mpsc::channel(1);
        let mut initial = initial_view(frontiers, &Default::default());
        initial.reorder_decoded_attributed_memory_bytes = 10;
        initial.applying_decoded_attributed_memory_bytes = 20;
        initial.active_pipeline_decoded_attributed_memory_bytes =
            body_input_decoded_attributed_memory_bytes
                .load(std::sync::atomic::Ordering::Relaxed)
                .saturating_add(30);
        let (view_tx, view_rx) = watch::channel(initial);
        let budget = ByteBudget::new(1);
        let task = SequencerIO::new(
            Sequencer::new(block::Height(0), 1),
            Arc::new(WorkQueue::with_test_pool(block::Height(0), budget.clone())),
            Arc::new(PeerRegistry::new()),
            actions,
            ThroughputMeter::new(Instant::now()),
            frontiers,
            Some(super::test_work_scope()),
            crate::zakura::header_sync::SeededRetryJitter::new([0; 32]),
            std::sync::Arc::new(crate::zakura::block_sync::BlockSyncClock),
            body_rx,
            control_rx,
            body_input_bytes.clone(),
            body_input_decoded_attributed_memory_bytes.clone(),
            view_tx,
            Duration::from_secs(1),
            ZakuraTrace::noop(),
            super::test_decoded_pool(),
        );

        drop(task);

        assert_eq!(
            body_input_bytes.load(std::sync::atomic::Ordering::Relaxed),
            0
        );
        assert_eq!(
            body_input_decoded_attributed_memory_bytes.load(std::sync::atomic::Ordering::Relaxed),
            0
        );
        let terminal = *view_rx.borrow();
        assert_eq!(terminal.reorder_decoded_attributed_memory_bytes, 10);
        assert_eq!(terminal.applying_decoded_attributed_memory_bytes, 20);
    }

    #[tokio::test(start_paused = true)]
    async fn sequencer_view_rate_refresh_does_not_wake_watchers() {
        let initial = test_view();
        let (view_tx, mut view_rx) = watch::channel(initial);

        let rate_only = SequencerView {
            committed_bytes_per_sec: 1024,
            committed_blocks_per_sec: 3,
            ..initial
        };
        publish_sequencer_view(&view_tx, rate_only);

        assert_eq!(*view_rx.borrow(), rate_only);
        assert!(
            time::timeout(Duration::from_millis(1), view_rx.changed())
                .await
                .is_err(),
            "throughput-only view refresh must not wake watchers"
        );

        let schedulable = SequencerView {
            reaction_epoch: 1,
            ..rate_only
        };
        publish_sequencer_view(&view_tx, schedulable);

        view_rx
            .changed()
            .await
            .expect("sequencer view sender is still live");
        assert_eq!(*view_rx.borrow(), schedulable);
    }

    #[tokio::test(start_paused = true)]
    async fn accounting_closure_is_published_and_wakes_view_watchers() {
        let mut task = retention_test_task();
        let mut view = task.view_tx.subscribe();
        assert!(!view.borrow_and_update().accounting_closed);
        task.work.set_estimate_floor_for_tests(1);
        task.work.extend(
            super::test_work_scope(),
            [(
                block::Height(1),
                block::Hash([1; 32]),
                super::super::request::BlockSizeEstimate::Confirmed(100),
            )],
        );
        let claim = task
            .work
            .take_request(
                block::Height(1),
                block::Height(1),
                1,
                100,
                7,
                std::num::NonZeroU64::new(1).unwrap(),
            )
            .admit_for_connection(
                block::Height(0),
                crate::zakura::CommitWindow::default().top(block::Height(0)),
                0,
                None,
                zakura_rt::sync::CancellationToken::new(),
            )
            .unwrap()
            .publish(|_| {})
            .unwrap();
        let held = task.work.retain_funding_for_test(1);
        assert!(!task.work.budget().is_closed());
        task.publish_view();
        assert!(
            view.borrow().accounting_closed,
            "the view must expose accounting closure"
        );
        time::timeout(Duration::from_secs(1), view.changed())
            .await
            .unwrap()
            .unwrap();
        assert!(view.borrow_and_update().accounting_closed);
        assert_eq!(task.work.budget().reserved(), 100);
        drop(held);
        drop(claim);
        task.work.reset_above(block::Height(0));
        task.publish_view();
        assert!(
            view.borrow().accounting_closed,
            "reset does not reopen the generation"
        );
        assert_eq!(
            task.work.budget().reserved(),
            99,
            "quarantine retains unmatched funding"
        );
        assert!(
            !view.has_changed().unwrap(),
            "unchanged closure does not create a wake loop"
        );
    }
}

//! The want-work fill pass.
//!
//! [`PeerRoutine::try_fill`] runs one synchronous pass of request attempts, and
//! [`PeerRoutine::try_issue_one`] shows one attempt's phases in order.
//! [`PeerState`](super::state::PeerState) and the pure planners in [`plan`] make
//! the decisions. The methods below read shared state, acquire resources, and
//! publish at the existing synchronization points.

use std::{num::NonZeroU64, sync::Arc};

use zakura_chain::block;
use zakura_rt::time::Instant;

use super::{PeerIO, PeerRoutine};
use crate::zakura::{
    block_sync::{
        admission::{floor_rescue_high, AdmissionSnapshot, PoolShortfall},
        events::RoutineToReactor,
        regulated::live_requester::FencedRequest,
        request::{BlockRangeRequest, ExpectedBlock},
        state::{OutstandingBlockRange, ReceivedBlockTracker, RequestKey},
        work_queue::{AdmitRefusal, RequestWrite, TakenRequest, UnpublishedRequest, WorkItem},
        BlockSyncMessage,
    },
    regulation::{Exchange, ExchangeWriter, PoolEntry},
    transport::{FrameWriteClaim, GuardedFrameSlot, GuardedReserveError},
    Frame, FramedSend,
};

mod plan;
#[cfg(any(test, feature = "p2p-fuzz"))]
pub use plan::{replay_block_fill_bytes, BlockFillReplaySummary};
#[cfg(all(test, not(zakura_sim)))]
mod tests;

use plan::{RetryDeadlines, RetryFact, TakePlan};

/// Why a fill pass stopped issuing requests. Typed so every admission refusal is
/// attributed exhaustively; the `as_str` labels feed the `sync.block.fill_stop`
/// metric and the fill-stop trace.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(super) enum FillStop {
    NoStatus,
    CwndSaturated,
    NoWork,
    /// The resident look-ahead gate refused an above-window take (either lane: the floor lane or the speculative lane / above floor lane).
    LookaheadCap,
    /// The gate has headroom, but the pool consumer the take leases from
    /// can't fund one byte. Only the above-floor lane stops here. The routine
    /// waits until the consumer can fund the shortfall.
    InflightBudget(PoolShortfall),
    RetryAvoid,
    Budget,
    /// The byte budget closed after an accounting drift, so no request may
    /// acquire funding or publish.
    AccountingClosed,
    /// The session's cancellation token fired before the attempt was funded.
    Cancelled,
    /// A reset or revocation retired the provisional take before funding.
    StaleWork,
    Internal,
    OutboundFull,
    SendError,
    /// The proven-peer no-progress request cap: this peer has served at least one
    /// body but reached `max_requests_without_block_progress` with no further
    /// accepted body, so the no-progress liveness deadline governs from here.
    NoBlockProgressRequestCap,
    /// The probe-first cap: an unproven peer's single cold-start probe is in flight,
    /// so no further request is issued until it serves (or fails) a body.
    InitialBlockProbeRequestCap,
    /// Too many fully received requests still owe their ending
    /// (see `MAX_PENDING_ENDINGS`).
    PendingEndings,
}

impl FillStop {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            FillStop::NoStatus => "no_status",
            FillStop::CwndSaturated => "cwnd_saturated",
            FillStop::NoWork => "no_work",
            FillStop::LookaheadCap => "lookahead_cap",
            FillStop::InflightBudget(_) => "inflight_budget",
            FillStop::RetryAvoid => "retry_avoid",
            FillStop::Budget => "budget",
            FillStop::AccountingClosed => "accounting_closed",
            FillStop::Cancelled => "cancelled",
            FillStop::StaleWork => "stale_work",
            FillStop::Internal => "internal",
            FillStop::OutboundFull => "outbound_full",
            FillStop::SendError => "send_error",
            FillStop::NoBlockProgressRequestCap => "no_block_progress_request_cap",
            FillStop::InitialBlockProbeRequestCap => "initial_block_probe_request_cap",
            FillStop::PendingEndings => "pending_endings",
        }
    }
}

/// Peer-local limits for one fill attempt, decided by
/// [`PeerState::fill_limits`](super::state::PeerState::fill_limits) before any
/// capacity is acquired.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(super) struct FillLimits {
    /// The inclusive range this peer advertised it can serve.
    pub(super) servable_low: block::Height,
    pub(super) servable_high: block::Height,
    /// Whether the congestion window is full for above-floor work, so only the
    /// floor bypass has a slot.
    pub(super) floor_bypass_only: bool,
    /// The request's block-count cap.
    pub(super) max_count: usize,
    /// The peer's response byte cap, at least one.
    pub(super) response_byte_cap: u64,
    /// Congestion-window byte headroom for a floor take, including the floor
    /// bypass. `None` when the window counts requests rather than bytes.
    pub(super) floor_cwnd_bytes: Option<u64>,
    /// Congestion-window byte headroom for an above-floor take, without the
    /// floor bypass. `None` when the window counts requests rather than bytes.
    pub(super) above_floor_cwnd_bytes: Option<u64>,
}

impl FillLimits {
    /// Refuse above-floor work while only the floor bypass has a slot: the
    /// bypass funds the floor, never a speculative fetch.
    fn above_floor_slot(&self) -> Result<(), FillStop> {
        if self.floor_bypass_only {
            Err(FillStop::CwndSaturated)
        } else {
            Ok(())
        }
    }
}

/// What one fill pass did.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(super) struct FillReport {
    /// Why the pass stopped. Holds the empty-queue stop until the pass ends.
    pub(super) stop: FillStop,
    /// Requests the pass published.
    pub(super) sent: u32,
    /// Heights the retry filter refused, before or after the take. These
    /// heights made no progress in this pass; `retry_at` schedules their next
    /// attempt.
    pub(super) filtered_heights: usize,
    /// When to retry work that the retry filter refused, if it refused any.
    pub(super) retry_at: Option<Instant>,
    /// Whether a floor probe deferred to a preferred carrier. Only a floor
    /// ranking change can then hand this routine that work.
    pub(super) floor_deferred: bool,
}

impl FillReport {
    /// A pass that has issued nothing yet. It holds the empty-queue stop.
    fn new() -> Self {
        Self {
            stop: FillStop::NoWork,
            sent: 0,
            filtered_heights: 0,
            retry_at: None,
            floor_deferred: false,
        }
    }
}

/// What a floor probe found.
enum FloorProbe {
    /// No pending height this peer serves in the floor-rescue window.
    Empty,
    /// A preferred carrier should serve the first such height.
    Deferred,
    /// This peer takes the floor lane from this height.
    Take(block::Height),
}

/// Requester and transport capacity for one request, acquired before any work
/// is taken or any byte is charged. Dropping it releases what it still holds,
/// in field order.
struct RequestCapacity<'a> {
    /// A reserved slot in this peer's guarded outbound queue.
    slot: GuardedFrameSlot<'a>,
    /// The writer-fenced exchange that the request's response will end.
    exchange: Exchange,
    /// This request's entry in the node-wide requester pool.
    entry: PoolEntry,
}

/// A contiguous run that the work queue holds provisionally for one attempt's
/// exact owner. Dropping the [`TakenRequest`] at any stop before funding returns
/// the run; funding moves it into an [`UnpublishedRequest`].
struct TakenWork {
    /// The download floor that both lanes planned against.
    download_floor: block::Height,
    /// The commit-window top that planned the take.
    commit_window_top: block::Height,
    request: TakenRequest,
}

/// How publication of one prepared request ended.
#[derive(Debug)]
enum PublishOutcome {
    /// The request entered the guarded transport queue. This means queue
    /// admission, not wire delivery.
    Published(RequestKey),
    /// The writer fence retired, or the connection closed, before publication.
    FenceRefused,
    /// A reset or cancellation revoked the attempt's provisional work.
    ClaimRefused,
    /// The transport queue closed during publication. The caller settles the
    /// claim, and the outstanding record stays until the routine collects its
    /// skipped write.
    TransportClosed(Arc<RequestWrite>),
}

impl PeerRoutine {
    /// Run a fill pass unless this peer's outbound queue is full. A full queue
    /// publishes nothing, so the routine waits for the queue, not the pool.
    pub(super) fn fill_unless_outbound_full(&mut self) -> Option<FillReport> {
        if self.io.session.outbound_capacity() > 0 {
            return Some(self.try_fill());
        }
        self.gc_skipped_outstanding();
        // A wait token would hold other consumers back for this routine
        // until the queue drains (rule 3, `02 §5`).
        self.io.release_pool_wait();
        None
    }

    /// Fill this peer's available slots in a single pass, letting the byte budget
    /// (re-checked by each attempt's funding) be the congestion window.
    ///
    /// There is no floor gate: downloads are governed by the byte budget and
    /// per-peer slots, never floor-distance / near-tip lag. The pass never
    /// awaits. Other tasks change shared state between its synchronous operations.
    pub(super) fn try_fill(&mut self) -> FillReport {
        self.state.note_request_pool(false);
        self.gc_skipped_outstanding();
        // The BBR cwnd is clamped to the peer's advertised hard cap inside
        // `available_slots`, so there is no separate window to reconcile on a
        // `Status` change.
        // GC this routine's own fully-committed outstanding requests: when the
        // committed floor passes the end of a request, its bodies are no longer
        // needed, so release its reservation and free its slot promptly rather
        // than waiting for the request's own timeout. This GCs *our own* covered
        // requests; it is never a fetch throttle and never churns other peers (a
        // partially-received request whose suffix is still above the floor is left
        // in place).
        self.gc_obsolete_outstanding();
        self.gc_committed_outstanding();
        // Drop expired retry-avoid entries: those heights are contestable by this
        // routine again.
        // Eligibility, floor ranking, and retry checks all use this one sample.
        let now = Instant::now();
        self.state.prune_retry_avoid(now);
        let mut report = FillReport::new();
        let request_sender = self.io.session.request_sender();
        report.stop = loop {
            match self.try_issue_one(&request_sender, now, &mut report) {
                Ok(()) => report.sent = report.sent.saturating_add(1),
                Err(FillStop::InflightBudget(shortfall)) => {
                    // Admission read the pool before this check, so an
                    // attempt retries only after the pool gained the bytes.
                    if !self.io.wait_on_pool(shortfall) {
                        break FillStop::InflightBudget(shortfall);
                    }
                }
                Err(stop) => break stop,
            }
        };
        self.finish_fill_pass(report);
        report
    }

    /// Try to publish one request. Each phase hands its result to the next or
    /// stops the pass. A guard that an earlier phase acquired settles when it drops.
    fn try_issue_one(
        &mut self,
        request_sender: &FramedSend,
        now: Instant,
        report: &mut FillReport,
    ) -> Result<(), FillStop> {
        // A closed budget refuses every later phase, so stop before acquiring anything.
        if self.io.budget.is_closed() {
            return Err(FillStop::AccountingClosed);
        }
        // Local eligibility: status, the no-progress cap, and the congestion window.
        let limits = self.state.fill_limits(&self.config, now)?;
        // Capacity: a requester pool entry, an exchange, and a transport slot.
        if let Some(stop) = self.requester_stop() {
            return Err(stop);
        }
        let capacity = self.io.acquire_request_capacity(request_sender);
        self.state
            .note_request_pool(matches!(capacity, Err(FillStop::Budget)));
        let capacity = capacity?;
        // A later failure of this attempt still consumes its request ID.
        let request_id = self.state.allocate_request_id().ok_or(FillStop::Internal)?;
        // Selection: the floor lane, then the above-floor lane.
        let TakenWork {
            download_floor,
            commit_window_top,
            mut request,
        } = self.select_work(&limits, request_id, now, report)?;
        // Retry filter: keep the first allowed contiguous run.
        self.filter_retry(&mut request, now, report)?;
        self.trace_work_taken(
            limits.servable_low,
            limits.servable_high,
            request.items().len(),
        );

        // Funding: the queue derives the charge and floor exception from the
        // retained run, never from the probe.
        let unpublished = self.io.fund(request, download_floor, commit_window_top)?;
        self.trace_request_funded(&unpublished);

        // Preparation: the request, its response authorization, and its frame.
        let request = block_range_request(&unpublished)?;
        let writer = self.io.authorize_response(
            &request,
            self.state.max_response_bytes,
            capacity.entry,
            capacity.exchange,
        )?;
        let queued_at = Instant::now();
        let frame = self.io.encode_request(&request)?;
        let deadline = self.state.request_deadline(
            &self.config,
            unpublished.priority(),
            unpublished.bytes(),
            queued_at,
        );

        // Publication: writer fence, work claim, outstanding record, then send.
        let (start_height, count) = (request.start_height, request.count);
        match self.publish_request(
            unpublished,
            request,
            capacity.slot,
            frame,
            &writer,
            queued_at,
            deadline,
        ) {
            PublishOutcome::Published(key) => {
                self.complete_request(key, limits.floor_bypass_only, queued_at);
                Ok(())
            }
            PublishOutcome::FenceRefused | PublishOutcome::ClaimRefused => {
                self.io.requester.retire(start_height, true);
                Err(FillStop::Internal)
            }
            PublishOutcome::TransportClosed(claim) => {
                tracing::debug!(
                    peer = ?self.io.peer,
                    generation = self.io.generation,
                    ?start_height,
                    count,
                    "block request transport closed during publication"
                );
                claim.delivery_failed();
                self.io.requester.retire(start_height, true);
                Err(FillStop::SendError)
            }
        }
    }

    /// Attribute the pass's stop, end a stale memory wait, and ask for more
    /// work if pending work runs low.
    fn finish_fill_pass(&mut self, report: FillReport) {
        // The routine waits on the pool only while its latest pass stopped on
        // a memory shortfall. Any other stop leaves it no refused request, and
        // its wait would hold other consumers back for nothing (rule 3,
        // `02 §5`). The requester pool's refusal is the other `Budget` stop.
        let memory_refused = match report.stop {
            FillStop::Budget => !self.state.request_pool_waiting,
            FillStop::InflightBudget(_) => true,
            _ => false,
        };
        if !memory_refused {
            self.io.release_pool_wait();
        }
        // A pass that issued nothing is a candidate bubble; the reason + the live
        // slot/budget/work snapshot let a trace tell a legitimate stop (no_work with
        // empty queue, cwnd_saturated) from a recoverable one (slots + budget + work
        // all free, stopped anyway). The at-cap gauge is latched here so every gate
        // refusal — floor arm, speculative arm, in bypass or not — sets it.
        if report.stop == FillStop::LookaheadCap {
            metrics::gauge!("sync.block.backlog.at_cap").set(1.0);
        }
        metrics::counter!("sync.block.fill_stop", "reason" => report.stop.as_str()).increment(1);
        if report.filtered_heights > 0 {
            // Widening usize to u64 is lossless on supported targets.
            metrics::counter!("sync.block.fill.retry_filtered_heights")
                .increment(report.filtered_heights as u64);
        }
        if report.sent == 0 {
            self.trace_fill_stop(report.stop.as_str());
        }

        // If pending work is running low, ping the reactor to re-query (the
        // producer self-gates on low-water, so this is idempotent/cheap).
        if report.stop != FillStop::AccountingClosed
            && self.io.work.pending_len() < self.state.refill_low_water_blocks(&self.config)
        {
            let _ = self
                .io
                .routine_to_reactor
                .try_send(RoutineToReactor::RequeryNeeded);
        }
    }

    /// Take one contiguous run for `request_id`: the floor lane first, then the
    /// above-floor lane. Sets `report.floor_deferred` if the floor lane
    /// deferred to a preferred carrier.
    ///
    /// Both lanes plan against one admission snapshot, so they decide against
    /// the same memory picture.
    fn select_work(
        &self,
        limits: &FillLimits,
        request_id: NonZeroU64,
        now: Instant,
        report: &mut FillReport,
    ) -> Result<TakenWork, FillStop> {
        let view = *self.io.sequencer_view.borrow();
        let snapshot = self.io.admission_snapshot(&view);
        let floor_start = match self.probe_floor(limits, view.download_floor, now) {
            FloorProbe::Empty => None,
            FloorProbe::Deferred => {
                report.floor_deferred = true;
                None
            }
            FloorProbe::Take(start) => Some(start),
        };
        self.take_selected(limits, request_id, snapshot, floor_start, now, report)
    }

    /// Take the run that `snapshot` admits through [`plan::take_lanes`]. A
    /// refusal drops the take, which returns its run.
    ///
    /// The retry filter first tests the height the take would start with. A
    /// take hides its run from every other routine's probe until it publishes
    /// or returns the run, so this routine never takes a run it would refuse.
    fn take_selected(
        &self,
        limits: &FillLimits,
        request_id: NonZeroU64,
        snapshot: AdmissionSnapshot,
        floor_start: Option<block::Height>,
        now: Instant,
        report: &mut FillReport,
    ) -> Result<TakenWork, FillStop> {
        let mut taken = None;
        plan::take_lanes(
            limits,
            snapshot,
            floor_start,
            |lane, take| {
                if lane == plan::Lane::AboveFloor {
                    // A refusal stops the pass before this take, and
                    // `finish_fill_pass` latches the gauge at cap.
                    metrics::gauge!("sync.block.backlog.at_cap").set(0.0);
                }
                if let Some(first) = self
                    .io
                    .work
                    .first_pending_item_in_range(take.low, take.high)
                {
                    let run = plan::select_retry_run(&[first], |(height, item)| {
                        self.retry_fact(*height, item, now)
                    });
                    if run.keep.is_none() {
                        return Err(self.refuse_retry(report, now, 1, run.timed_rejection));
                    }
                }
                let request = self.io.take_work(take, request_id);
                let first = request.items().first().map(|(height, _)| *height);
                taken = Some(request);
                Ok(first)
            },
            || {
                self.io
                    .work
                    .first_pending_in_range(limits.servable_low, limits.servable_high)
            },
        )?;
        Ok(TakenWork {
            download_floor: snapshot.download_floor,
            commit_window_top: snapshot.commit_window_top,
            request: taken.expect("`take_lanes` succeeds only after a take returned work"),
        })
    }

    /// The first pending height this peer can serve in the floor-rescue window,
    /// unless a preferred carrier should serve it. A preferred peer must serve
    /// the missing height; a peer that only serves the committed floor cannot
    /// take this request.
    fn probe_floor(
        &self,
        limits: &FillLimits,
        download_floor: block::Height,
        now: Instant,
    ) -> FloorProbe {
        let floor_high = floor_rescue_high(download_floor);
        let Some(start) = self
            .io
            .work
            .first_pending_in_range(limits.servable_low, limits.servable_high.min(floor_high))
        else {
            return FloorProbe::Empty;
        };
        let deferred = self.io.registry.floor_has_preferred_unsaturated_server(
            start,
            &self.io.peer,
            self.state.window.bbr_rtprop_ms(now),
            limits.floor_bypass_only,
        );
        if deferred {
            FloorProbe::Deferred
        } else {
            FloorProbe::Take(start)
        }
    }

    /// Peer-local retry bias: if the contiguous chunk we just took holds
    /// heights this routine recently *failed* (RangeUnavailable / timeout /
    /// send-failure), put those back so another peer can contest them first,
    /// and only keep the run this routine is allowed to re-take.
    ///
    /// [`Self::take_selected`] already refused a run whose first height the
    /// filter excludes, so this filter returns work only when the take started
    /// at another height or ran past the first. Returning the work wakes the
    /// routines waiting for it, which could not see it while this take held
    /// it. If the whole chunk is excluded, the pass stops; the routine wakes to
    /// retry when the avoid window expires (see `earliest_deadline_sleep`).
    ///
    /// Production requests one block at a time (`BS_BLOCKS_PER_RESPONSE`), so a
    /// partially filtered run is unreachable today. The partial branch stays,
    /// because the wire format allows longer ranges. The `multi_item_` tests and
    /// the fill driver exercise it.
    fn filter_retry(
        &self,
        request: &mut TakenRequest,
        now: Instant,
        report: &mut FillReport,
    ) -> Result<(), FillStop> {
        let run = plan::select_retry_run(request.items(), |(height, item)| {
            self.retry_fact(*height, item, now)
        });
        let Some(keep) = run.keep else {
            let heights = request.items().len();
            request.retain_range(0..0);
            return Err(self.refuse_retry(report, now, heights, run.timed_rejection));
        };
        let filtered = request.items().len() - keep.len();
        if filtered > 0 {
            report.filtered_heights += filtered;
            request.retain_range(keep);
            report.retry_at = [
                report.retry_at,
                self.retry_filter_wake_deadline(now, run.timed_rejection),
            ]
            .into_iter()
            .flatten()
            .min();
        }
        Ok(())
    }

    /// Stop the pass on `heights` heights that the retry filter refused, and
    /// schedule their retry.
    fn refuse_retry(
        &self,
        report: &mut FillReport,
        now: Instant,
        heights: usize,
        timed_rejection: bool,
    ) -> FillStop {
        report.filtered_heights += heights;
        // The pass stops here, and this wake replaces any earlier attempt's.
        report.retry_at = self.retry_filter_wake_deadline(now, timed_rejection);
        FillStop::RetryAvoid
    }

    /// Read one item's retry facts from their owners.
    fn retry_fact(&self, height: block::Height, item: &WorkItem, now: Instant) -> RetryFact {
        if self.io.requester.blocks_retry(height) {
            return RetryFact::ProtocolBlocked;
        }
        let avoided = self.state.is_retry_avoided(height)
            || self
                .io
                .registry
                .is_floor_height_avoided(&self.io.peer, height, now)
            || self
                .io
                .registry
                .is_body_retry_avoided(&self.io.peer, item.scope, item.hash, now);
        if avoided {
            RetryFact::Avoided
        } else {
            RetryFact::Allowed
        }
    }

    /// When to retry after the filter returned work. See [`plan::retry_wake_deadline`].
    pub(super) fn retry_filter_wake_deadline(
        &self,
        now: Instant,
        timed_rejection: bool,
    ) -> Option<Instant> {
        plan::retry_wake_deadline(
            now,
            timed_rejection,
            RetryDeadlines {
                local: self.state.retry_avoid_expiry(),
                floor_watchdog: self
                    .io
                    .registry
                    .next_floor_avoid_deadline(&self.io.peer, now),
                body_retry: self
                    .io
                    .registry
                    .next_body_retry_deadline(&self.io.peer, now),
                retirement: self
                    .io
                    .requester
                    .retirement_deadline(self.config.effective_liveness_timeout()),
            },
        )
    }

    /// Publish a prepared request. The writer fence admits publication, then the
    /// work claim admits it under the work-queue lock. Inside both, the routine
    /// records the outstanding request and then sends the frame, so a reset or
    /// writer start cannot observe a published claim without its record. A
    /// refusal drops `unpublished`, which returns its run and releases its funding.
    #[allow(clippy::too_many_arguments)]
    fn publish_request(
        &mut self,
        unpublished: UnpublishedRequest,
        request: BlockRangeRequest,
        slot: GuardedFrameSlot<'_>,
        frame: Frame,
        writer: &ExchangeWriter,
        queued_at: Instant,
        deadline: Instant,
    ) -> PublishOutcome {
        let mut claim = None;
        let mut issued = None;
        let mut delivered = false;
        let fenced = writer.publish(|| {
            claim = unpublished.publish(|claim| {
                let write_claim: Arc<dyn FrameWriteClaim> = Arc::new(FencedRequest {
                    exchange: writer.clone(),
                    work: claim.clone(),
                });
                let key = self.state.window.outstanding.push(OutstandingBlockRange {
                    request,
                    max_response_bytes: self.state.max_response_bytes,
                    queued_at,
                    deadline,
                    delivery_snapshot: self.state.window.delivery_snapshot(queued_at),
                    delivered_bytes: 0,
                    received: ReceivedBlockTracker::default(),
                });
                self.io.writes.insert(key, claim.status());
                issued = Some(key);
                delivered = slot.send_request(frame, write_claim);
            });
        });
        // The claim records the request only when it admits publication.
        match (fenced, claim, issued) {
            (false, ..) => PublishOutcome::FenceRefused,
            (true, Some(claim), Some(_)) if !delivered => PublishOutcome::TransportClosed(claim),
            (true, Some(_), Some(key)) => PublishOutcome::Published(key),
            (true, ..) => PublishOutcome::ClaimRefused,
        }
    }

    /// Record a published request: metrics, liveness, shared claims, and diagnostics.
    fn complete_request(&mut self, key: RequestKey, floor_bypass: bool, queued_at: Instant) {
        metrics::counter!("sync.block.request.sent").increment(1);
        let request = &self
            .state
            .request(key)
            .expect("publication recorded this request earlier in this synchronous attempt")
            .request;
        let estimate_kind = if request.estimated_bytes
            >= u64::from(request.count).saturating_mul(block::MAX_BLOCK_BYTES)
        {
            "worst_case"
        } else {
            "hinted"
        };
        metrics::counter!("sync.block.request.size_estimate", "kind" => estimate_kind).increment(1);
        if floor_bypass {
            // A floor request borrowed a bypass slot while the cwnd was saturated.
            metrics::counter!("sync.block.request.floor_bypass").increment(1);
        }
        self.state
            .window
            .arm_liveness(queued_at, self.config.effective_liveness_timeout());
        self.publish_request_claims(key);
        self.publish_slot_diagnostics();
        if let Some(outstanding) = self.state.request(key) {
            self.trace_get_blocks_sent(&outstanding.request, floor_bypass);
        }
    }
}

impl PeerIO {
    /// Acquire a requester pool entry, an exchange, and a guarded transport slot,
    /// in that order. A refusal releases whatever this call already acquired.
    /// `FillStop::Budget` means the node-wide requester pool is empty.
    fn acquire_request_capacity<'a>(
        &self,
        request_sender: &'a FramedSend,
    ) -> Result<RequestCapacity<'a>, FillStop> {
        let Some(entry) = self.requester.pool.try_entry() else {
            return Err(FillStop::Budget);
        };
        let Some(exchange) = self.requester.open() else {
            return Err(FillStop::SendError);
        };
        let slot = match request_sender.try_reserve_guarded() {
            Ok(slot) => slot,
            Err(GuardedReserveError::Full) => return Err(FillStop::OutboundFull),
            Err(error) => {
                tracing::debug!(
                    peer = ?self.peer,
                    generation = self.generation,
                    ?error,
                    "could not reserve guarded block request transport capacity"
                );
                self.session.cancel_token().cancel();
                return Err(FillStop::SendError);
            }
        };
        Ok(RequestCapacity {
            slot,
            exchange,
            entry,
        })
    }

    /// Take `take` from the work queue for this attempt's exact owner.
    fn take_work(&self, take: TakePlan, request_id: NonZeroU64) -> TakenRequest {
        self.work.take_request(
            take.low,
            take.high,
            take.max_count,
            take.max_bytes,
            self.generation,
            request_id,
        )
    }

    /// Fund the retained run. A refusal drops the take, which quietly returns
    /// the run: the returning routine must not re-wake its own want-work arm
    /// into a take/return spin, and any peer waiting on budget capacity wakes
    /// when capacity actually returns.
    fn fund(
        &mut self,
        request: TakenRequest,
        download_floor: block::Height,
        commit_window_top: block::Height,
    ) -> Result<UnpublishedRequest, FillStop> {
        let funded = request
            .admit_for_connection(
                download_floor,
                commit_window_top,
                self.conn_id,
                self.conn_credit.clone(),
                self.session.cancel_token(),
            )
            .map_err(|refusal| match refusal {
                AdmitRefusal::AccountingClosed => FillStop::AccountingClosed,
                AdmitRefusal::Capacity(shortfall) => {
                    // The routine retries when the pool changes, and waits
                    // until a request leases or a later pass stops for
                    // another reason (`02 §5`). The refusal armed the
                    // consumer's poll, so a release before this check also
                    // wakes the routine.
                    self.wait_on_pool(shortfall);
                    FillStop::Budget
                }
                AdmitRefusal::Cancelled => FillStop::Cancelled,
                AdmitRefusal::StaleClaim => FillStop::StaleWork,
                // The owner cap is the byte cwnd's hard ceiling.
                AdmitRefusal::OwnerCap => FillStop::CwndSaturated,
                AdmitRefusal::Empty | AdmitRefusal::MissingOwner | AdmitRefusal::AmountOverflow => {
                    FillStop::Internal
                }
            })?;
        self.release_pool_wait();
        Ok(funded)
    }

    /// Reserve response authorization for `request`, up to this peer's
    /// `max_response_bytes`. A valid scheduler request cannot fail here, so a
    /// failure cancels the routine.
    fn authorize_response(
        &self,
        request: &BlockRangeRequest,
        max_response_bytes: u32,
        entry: PoolEntry,
        exchange: Exchange,
    ) -> Result<ExchangeWriter, FillStop> {
        let expected: Vec<_> = request
            .expected_blocks
            .iter()
            .map(|block| block.hash)
            .collect();
        self.requester
            .reserve(
                request.start_height,
                &expected,
                max_response_bytes,
                entry,
                exchange,
            )
            .map_err(|error| {
                tracing::error!(
                    ?error,
                    "valid scheduler request could not reserve its response"
                );
                self.cancel.cancel();
                FillStop::Internal
            })
    }

    /// Encode the request's `GetBlocks` frame. A failure cancels the session.
    fn encode_request(&self, request: &BlockRangeRequest) -> Result<Frame, FillStop> {
        BlockSyncMessage::GetBlocks {
            start_height: request.start_height,
            count: request.count,
        }
        .encode_frame()
        .map_err(|_| {
            self.session.cancel_token().cancel();
            FillStop::SendError
        })
    }
}

/// Build the request for a funded run. The run's size estimates sum to the
/// funded reservation.
fn block_range_request(funded: &UnpublishedRequest) -> Result<BlockRangeRequest, FillStop> {
    let items = funded.items();
    let (Some((start_height, first_item)), Ok(count)) =
        (items.first().copied(), u32::try_from(items.len()))
    else {
        return Err(FillStop::Internal);
    };
    Ok(BlockRangeRequest {
        owner: funded.owner(),
        start_height,
        count,
        anchor_hash: first_item.hash,
        // The summed size-estimate reservation for this request (released on a
        // send failure); equals the sum of the per-height `expected_blocks`
        // estimates.
        estimated_bytes: funded.bytes(),
        expected_blocks: items
            .iter()
            .map(|(height, item)| ExpectedBlock {
                height: *height,
                hash: item.hash,
                estimated_bytes: item.estimated_bytes,
            })
            .collect(),
    })
}

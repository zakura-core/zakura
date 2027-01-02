//! Serving: one path for every request row, from admission to the ending.
//!
//! A reactor implements [`Produce`] for a request row: the response cap, one
//! `produce` step, and the ending to send after a local failure.
//! [`Serve`] owns everything else.
//!
//! 1. **Admission never waits.** [`Serve::admit`] counts one commitment for
//!    the session and queues the request. The reader keeps reading, so no
//!    stream layout can trap responses behind waiting requests.
//! 2. **The serving task waits instead.** For each queued request, in order,
//!    it takes peer and node response slots, then their output bytes for the
//!    whole response cap, then a peer execution slot and a node execution
//!    slot. Only then does it allocate the response channel and spawn `produce`.
//! 3. **`produce` never waits for the peer.** Its [`ResponseSink`] queues
//!    frames against output bytes that are already granted. `produce` gives
//!    back its execution slots as soon as it returns.
//! 4. **Each response keeps its order.** By default each session's writer
//!    sends whole responses in admission order. A row may choose
//!    [`OutputOrder::Ready`] instead, so a finished response never waits for an
//!    earlier one. Either way, a response's output grants return when its last
//!    frame finishes its transport write. Response slots return at the same time.
//!    These slots bound response bookkeeping even when encoded responses are tiny.
//!    Waiting requests retain commitments, so each session queues at most twice
//!    its advertised limit beyond the responses that hold output capacity.
//! 5. **Every admitted request ends exactly once.** If `produce` returns
//!    without an ending, Serve queues [`Produce::local_failure`]'s ending. The
//!    connection stays open. Only an ending that cannot be queued retires the
//!    session. A panic in any serving task closes the connection.
//!
//! # Commitments and the margin
//!
//! A peer may have `limit` requests open, where `limit` is the highest limit
//! this node advertised on the connection. A commitment is released when its
//! ending enters the ordered output, before the ending is transmitted. A
//! conformant peer sends its next request only after it receives an ending,
//! so this node's tally never exceeds `limit` for a conformant peer.
//!
//! Serve still acts only above a proven margin. Even if the release happened
//! when the ending's write completed, the tally would include at most `limit`
//! further requests, one for each ending in transit. So:
//!
//! - up to `limit` open requests are normal;
//! - `limit + 1 ..= 2 × limit` are served and counted in
//!   `zakura.p2p.serve.over_limit`, never acted on;
//! - request `2 × limit + 1` is a protocol violation.
//!
//! Commitments are counted per session. A retired session's jobs may still be
//! running after the peer reconnects, and they never count against the new
//! session. They still hold the peer's execution and output budgets, which
//! the peer's sessions share.
//!
//! # Cancellation
//!
//! Cancellation never aborts `produce`. It marks the [`WorkLease`] cancelled,
//! and the execution slots stay held until `produce` and every lease clone
//! drop, so a blocking operation that is still running keeps its capacity.
//!
//! # Properties and their tests
//!
//! | Property | Test |
//! | --- | --- |
//! | Parts, then exactly one ending | `a_request_ends_with_its_parts_then_one_ending` |
//! | Admission order (the default): whole responses in admission order | `output_is_whole_responses_in_admission_order` |
//! | Ready order: a finished response does not wait for an earlier one | `ready_output_does_not_wait_for_an_earlier_response` |
//! | Ready order: interleaved responses keep their own order, and each returns its grants at its last write | `ready_output_interleaves_responses_and_returns_each_grant_at_its_last_write` |
//! | Ready order: a completed range's output always precedes a replacement for the same heights | `a_same_height_replacement_never_precedes_the_old_ranges_output` (GetBlocks) |
//! | Running `produce` steps never exceed node slots | `peak_running_produce_steps_stay_within_node_slots` |
//! | `limit` requests re-sent at each ending never fault | `exactly_limit_open_requests_never_fault_when_resent_at_each_ending` |
//! | Up to `2 × limit` served and traced; one more faults | `requests_within_twice_the_limit_are_served_and_traced_and_one_more_faults` |
//! | The highest advertised limit applies | `the_enforced_limit_is_the_highest_advertised` |
//! | A retired session's work never counts against the next | `a_retired_sessions_running_jobs_do_not_count_against_the_next_session` |
//! | Cancellation never aborts work or frees its slot early | `cancellation_lets_produce_finish_before_its_slot_returns`, `cancellation_keeps_the_node_slot_until_the_work_ends` |
//! | The node slot returns before the peer slot | `the_node_slot_returns_before_the_peer_slot` |
//! | A non-reading peer holds output but no execution | `a_non_reading_peer_holds_output_bytes_but_no_execution_slot` |
//! | At the serving pool's floor, a non-reading peer leaves room for another peer's largest response | `a_peer_that_stops_reading_leaves_room_for_another_peers_largest_response` |
//! | Output returns when the last frame is written | `output_bytes_return_only_when_the_last_frame_is_written` |
//! | `responses_written` waits for every admitted response's last write | `responses_written_waits_for_the_last_frame_or_cancellation` |
//! | Tiny responses stop at the response count limit | `tiny_responses_with_a_blocked_writer_hold_response_slots` |
//! | Response slots span peers and session replacement | `response_slots_bound_all_peers_and_survive_session_replacement` |
//! | A stalled peer does not block another | `a_stalled_produce_on_one_peer_does_not_block_another` |
//! | A local failure ends the exchange; the connection stays | `a_local_failure_after_a_prefix_sends_the_failure_ending` |
//! | The ending frees the commitment before execution ends | `the_ending_frees_the_commitment_before_execution_ends` |
//! | The sink checks rows, frames, bytes, and the ending reserve | the `the_sink_*` and `a_*cap*` tests |
//! | Every budget returns after any operation sequence | `cancelling_a_session_frees_every_budget`, `operation_sequences_keep_every_bound` |
//! | Waiting requests allocate no response channel | `queued_requests_allocate_only_commitments_until_dispatch` |
//! | Serving output leaves a queue slot for control | `serving_output_keeps_a_queue_slot_for_control_messages` |
//! | The ending frees the count before the peer can replace the request | `ending_publication_frees_the_count_before_a_peer_can_replace_its_request` |
//! | A serving panic closes only its own connection | `serving_panics_close_the_connection_even_with_a_blocked_writer`, `a_writer_panic_records_the_cause_and_cancels_the_connection` |

mod capacity;
mod completion;
mod lease;
mod push;
mod sink;

#[cfg(test)]
pub(crate) mod tests;

use std::{future::Future, sync::Arc};

use futures::future::Either;
use thiserror::Error;

use crate::zakura::{CloseOutcome, CloseRow};
use zakura_rt::sync::{
    atomic::{AtomicU32, Ordering},
    mpsc, watch, CancellationToken, Mutex, PoisonError,
};

#[cfg(any(test, zakura_sim))]
pub(crate) use capacity::ServeReports;
pub(crate) use capacity::{ServeCapacity, ServeConfigError, ServeLimits, ServePoolBacking};
pub(crate) use completion::{Completion, CompletionId, Completions};
#[cfg(any(test, zakura_sim))]
pub(crate) use lease::ReleaseReport;
pub(crate) use lease::{ExecutionSlots, WorkLease};
#[cfg(any(test, zakura_sim))]
pub use push::ServeInUse;
pub(crate) use push::{Push, PushPermit, PushSend};
pub(crate) use sink::{Responded, ResponseCap, ResponseSink, SinkError, SinkProgress};

use capacity::{PeerBudgets, ServeMetrics};
pub(super) use sink::ending_reserve;
use sink::{ResponseFrame, SinkCore};

use super::{OutputGrant, SlotPermit};
use crate::zakura::{memory::PoolLease, wire_codec::WireMessage, FramedSend, ZakuraPeerId};

/// A reactor's serving logic for one request row.
pub(crate) trait Produce: Send + Sync + 'static {
    /// The decoded request.
    type Request: Send + Sync + 'static;
    /// The reactor's message family.
    type Message: WireMessage<Error: std::fmt::Display> + Send + 'static;

    /// The most the response may carry. The requester reserves the same value.
    fn response_cap(&self, request: &Self::Request) -> ResponseCap;

    /// Produce the response.
    ///
    /// The only way to obtain [`Responded`] is [`ResponseSink::finish`], so a
    /// successful `produce` queues exactly one ending. Long operations check
    /// [`WorkLease::is_cancelled`] and move a lease clone into any blocking
    /// task, so the capacity stays held until that task ends.
    fn produce(
        &self,
        request: &Self::Request,
        lease: WorkLease,
        sink: ResponseSink<Self::Message>,
    ) -> impl Future<Output = Result<Responded, ServeEnd>> + Send;

    /// The ending for a response that a local failure cut short after `sent`.
    ///
    /// It must be a legal ending for `request` after `sent`. Serve reserves
    /// room for the largest ending, so it always fits.
    fn local_failure(&self, request: &Self::Request, sent: SinkProgress) -> Self::Message;

    /// Reports one serving step for `request`, in test and simulator builds.
    #[cfg(any(test, zakura_sim))]
    fn observe(&self, _request: &Self::Request, _step: ServeStep<'_, Self::Message>) {}

    /// Reports that `request` holds its execution slots, in test and
    /// simulator builds. Dispatch calls this once it took the slots and
    /// before it spawns the request's task. The returned report runs once the
    /// slots return, after the last lease clone drops.
    #[cfg(any(test, zakura_sim))]
    fn observe_lease(&self, _request: &Self::Request) -> Option<ReleaseReport> {
        None
    }
}

/// One step of a response's task, as [`Produce::observe`] sees it.
#[cfg(any(test, zakura_sim))]
pub(crate) enum ServeStep<'a, M> {
    /// Serve queued `ending` after a local failure cut the response short.
    FailureEnding(&'a M),
}

/// Why `produce` returned without an ending.
#[derive(Debug)]
pub(crate) enum ServeEnd {
    /// The lease was cancelled; the requester is gone.
    Cancelled,
    /// A local failure stopped the work. The peer is not at fault.
    LocalFault(String),
}

/// A peer broke the protocol while requesting.
#[derive(Copy, Clone, Debug, Eq, Error, PartialEq)]
pub(crate) enum ServeViolation {
    /// The peer has more open requests than any conformant peer could have.
    #[error("{open} open requests exceed twice the advertised limit of {limit}")]
    OverCommitted {
        /// Open requests on this session, this one included.
        open: u32,
        /// The highest limit this node advertised on the connection.
        limit: u32,
    },
}

impl ServeViolation {
    /// The regulation close-spec row this violation breaks.
    pub(crate) fn close_row(&self) -> CloseRow {
        match self {
            Self::OverCommitted { .. } => CloseRow::REG_CLOSE_5,
        }
    }
}

/// How a session's writer orders the frames of different responses.
///
/// Each response always sends its own frames in order, then its ending.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub(crate) enum OutputOrder {
    /// Whole responses in admission order.
    #[default]
    Admission,
    /// Frames in the order producers queue them, so a finished response never
    /// waits for an earlier one.
    ///
    /// Every sink queues straight into one session queue, so frames of
    /// different responses may interleave. That is simpler than holding a
    /// started response back until it ends, and it keeps no per-response
    /// buffer. A row may choose this only if its requester matches each frame
    /// to its exchange without relying on response order.
    ///
    /// Reusing a request key stays ordered: the ending enters that one queue
    /// under the completion lock (see [`Commitment::queue_ending`]), and the
    /// sink accepts nothing after it. So once a caller drains a key's
    /// completion, all of that request's frames are already queued ahead of
    /// anything a replacement admitted afterwards can queue.
    Ready,
}

/// The open requests of one session, and the limit they are checked against.
#[derive(Debug)]
struct Commitments {
    open: AtomicU32,
    limit: AtomicU32,
    /// The stream's tap and the row's message type, once the service attaches
    /// them, which report each change of `open`.
    #[cfg(any(test, zakura_sim))]
    tap: std::sync::OnceLock<(Arc<crate::zakura::StreamTap>, u16)>,
}

#[cfg(any(test, zakura_sim))]
impl Commitments {
    /// Reports that the request the service handles now was counted.
    fn counted(&self) {
        if let Some((tap, message_type)) = self.tap.get() {
            tap.regulated(crate::zakura::Transition::CommitmentCounted {
                seq: tap.serving(),
                message_type: *message_type,
            });
        }
    }

    /// Reports that one commitment was released.
    fn released(&self) {
        if let Some((tap, message_type)) = self.tap.get() {
            tap.regulated(crate::zakura::Transition::CommitmentReleased {
                message_type: *message_type,
            });
        }
    }
}

/// Whether `open` commitments, this request's included, exceed `limit` within
/// the margin a conformant peer can reach. Only more than twice the limit is a
/// protocol violation; see the module docs for the margin.
fn commitment_over_limit(open: u32, limit: u32) -> Result<bool, ServeViolation> {
    if open > limit.saturating_mul(2) {
        return Err(ServeViolation::OverCommitted { open, limit });
    }
    Ok(open > limit)
}

/// One open request. Dropping it releases the commitment.
#[derive(Debug)]
pub(super) struct Commitment(Option<Arc<Commitments>>, Option<Completion>);

impl Commitment {
    /// Publish and mark complete under the same lock. A receiver that has seen
    /// the ending must also see completion when it checks for a reused key.
    fn queue_ending<T, E>(&mut self, publish: impl FnOnce() -> Result<T, E>) -> Result<T, E> {
        // Publishing can wake another thread that transmits the ending and admits
        // its replacement before send returns. A failed publication also ends this lease.
        self.release();
        if let Some(completed) = &mut self.1 {
            completed.queue_ending(publish)
        } else {
            publish()
        }
    }

    fn release(&mut self) {
        if let Some(counts) = self.0.take() {
            counts.open.fetch_sub(1, Ordering::AcqRel);
            #[cfg(any(test, zakura_sim))]
            counts.released();
        }
    }
}

impl Drop for Commitment {
    fn drop(&mut self) {
        self.release();
    }
}

/// Mutable output byte grants held together under one lock so `ResponseGrants`
/// stays compact and preserves drop order (`node`, then `peer`).
#[derive(Debug)]
pub(super) struct OutputGrants {
    node: NodeOutputGrant,
    peer: OutputGrant,
}

/// A response's node-wide output bytes.
#[derive(Debug)]
enum NodeOutputGrant {
    /// The memory pool's lease, which replaces the node-wide output and
    /// response gates. It never shrinks below `min_bytes`.
    Pool { lease: PoolLease, min_bytes: u64 },
    /// The node-wide static grant, taken only without a memory pool.
    Static(OutputGrant),
}

impl NodeOutputGrant {
    fn shrink_to(&mut self, bytes: u64) {
        match self {
            Self::Pool { lease, min_bytes } => lease.shrink_to(bytes.max(*min_bytes)),
            Self::Static(grant) => grant.shrink_to(bytes),
        }
    }
}

/// How [`ResponseGrants::acquire`] waits at each gate.
trait GateWait {
    /// Await `acquire` at the gate `bound`, counting a delay if it is not
    /// ready at once. `None` ends the acquisition, which releases every grant
    /// taken before it.
    async fn wait<T>(&self, bound: &'static str, acquire: impl Future<Output = T>) -> Option<T>;

    /// Told right after a gate granted a budget that [`Push::in_use`] reads.
    #[cfg(any(test, zakura_sim))]
    fn took_budget(&self) {}
}

/// The peer and node output bytes of one response.
#[derive(Debug)]
pub(super) struct ResponseGrants {
    // Field order is drop order: byte grants (pool, node, peer) return before
    // response slots and peer budgets.
    output: Mutex<OutputGrants>,
    /// The node-wide response slot, taken only without a memory pool.
    _node_response: Option<SlotPermit>,
    _peer_response: SlotPermit,
    // Keep every peer budget discoverable while queued output survives a session.
    _peer_budgets: PeerBudgets,
    // Returns last, once every grant above has returned.
    _unwritten: Option<Unwritten>,
}

impl ResponseGrants {
    fn new(
        node: NodeOutputGrant,
        node_response: Option<SlotPermit>,
        peer: OutputGrant,
        peer_response: SlotPermit,
        peer_budgets: PeerBudgets,
    ) -> Self {
        Self {
            output: Mutex::new(OutputGrants { node, peer }),
            _node_response: node_response,
            _peer_response: peer_response,
            _peer_budgets: peer_budgets,
            _unwritten: None,
        }
    }

    /// Take the response slots and output bytes of a response of `bytes` to
    /// `peer_id`, in the order every served and pushed response takes them:
    /// the peer's response slot, the node's, the peer's output bytes, then
    /// the node's. A gate whose wait ends without a grant releases every
    /// grant taken and returns `None`.
    ///
    /// With a memory pool, the pool's lease replaces the node-wide response
    /// and output gates, so a stalled reader holds only its own peer's gates
    /// and its pool part while it waits (`#1888`). The per-peer gates stay.
    /// A `Serving` lease holds at least one response slot's bytes, so the
    /// pool's byte cap also bounds the count of unsent responses node-wide.
    async fn acquire(
        capacity: &ServeCapacity,
        peer: &PeerBudgets,
        peer_id: &ZakuraPeerId,
        bytes: u64,
        gates: &impl GateWait,
    ) -> Option<Self> {
        let backing = capacity.pool_backing.as_deref();
        let peer_response = gates
            .wait("peer_output_responses", peer.output_responses.reserve())
            .await?;
        #[cfg(any(test, zakura_sim))]
        gates.took_budget();
        let node_response = match backing {
            Some(_) => None,
            None => {
                let node_response = gates
                    .wait(
                        "node_output_responses",
                        capacity.node_output_responses.reserve(),
                    )
                    .await?;
                #[cfg(any(test, zakura_sim))]
                gates.took_budget();
                Some(node_response)
            }
        };
        let peer_output = gates
            .wait("peer_output", peer.output.grant(peer.output.clamp(bytes)))
            .await?;
        #[cfg(any(test, zakura_sim))]
        gates.took_budget();
        let node = match backing {
            // The pool's lease changes no budget that `Push::in_use` reads.
            Some(backing) => {
                let min_bytes = backing.min_response_bytes();
                let lease = gates
                    .wait(
                        "memory_pool_output",
                        ServeCapacity::acquire_pool_lease(backing, peer_id, bytes.max(min_bytes)),
                    )
                    .await?;
                NodeOutputGrant::Pool { lease, min_bytes }
            }
            None => {
                let node_output = &capacity.node_output;
                let grant = gates
                    .wait("node_output", node_output.grant(node_output.clamp(bytes)))
                    .await?;
                #[cfg(any(test, zakura_sim))]
                gates.took_budget();
                NodeOutputGrant::Static(grant)
            }
        };
        Some(Self::new(
            node,
            node_response,
            peer_output,
            peer_response,
            peer.clone(),
        ))
    }

    /// Shrink all output grants (and any backing memory-pool lease) to `bytes`,
    /// returning any surplus immediately (`decision-11`).
    pub(super) fn shrink_to(&self, bytes: u64) {
        self.output
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .shrink_to(bytes);
    }

    /// [`Self::shrink_to`] for grants nothing shares yet, without the lock.
    pub(super) fn shrink_unshared_to(&mut self, bytes: u64) {
        self.output
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .shrink_to(bytes);
    }
}

impl OutputGrants {
    fn shrink_to(&mut self, bytes: u64) {
        // Release node surplus first, then peer, matching drop order.
        self.node.shrink_to(bytes);
        self.peer.shrink_to(bytes);
    }
}

/// One admitted request in its session's count of unwritten responses.
/// Dropping it marks the response written or abandoned.
#[derive(Debug)]
pub(super) struct Unwritten(Arc<watch::Sender<usize>>);

impl Unwritten {
    fn new(count: &Arc<watch::Sender<usize>>) -> Self {
        count.send_modify(|count| *count += 1);
        Self(count.clone())
    }
}

impl Drop for Unwritten {
    fn drop(&mut self) {
        self.0.send_modify(|count| *count -= 1);
    }
}

/// Waits until a session has written every response it admitted.
#[derive(Clone, Debug)]
pub(crate) struct ResponsesWritten(Arc<watch::Sender<usize>>);

impl ResponsesWritten {
    /// Resolves once every admitted request's last frame has finished its
    /// transport write, or the request was dropped with its session.
    pub(crate) async fn wait(&self) {
        let mut count = self.0.subscribe();
        // The sender lives in `self`, so the wait cannot fail.
        let _ = count.wait_for(|count| *count == 0).await;
    }

    /// Whether every admitted request's last frame has finished its transport
    /// write, or the request was dropped with its session.
    pub(crate) fn is_written(&self) -> bool {
        *self.0.borrow() == 0
    }
}

/// An admitted request that waits for capacity.
struct Job<R> {
    request: R,
    commitment: Commitment,
    unwritten: Unwritten,
}

/// Serving for one peer session and one request row.
///
/// Dropping it stops admission; queued requests still run unless the session
/// is cancelled.
pub(crate) struct Serve<P: Produce> {
    commitments: Arc<Commitments>,
    /// Admitted requests whose responses are not fully written.
    unwritten: Arc<watch::Sender<usize>>,
    max_in_flight: u32,
    jobs: mpsc::UnboundedSender<Job<P::Request>>,
    metrics: Arc<ServeMetrics>,
}

impl<P: Produce> std::fmt::Debug for Serve<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Serve")
            .field("commitments", &self.commitments)
            .finish_non_exhaustive()
    }
}

impl<R> std::fmt::Debug for Job<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Job").finish_non_exhaustive()
    }
}

impl ServeCapacity {
    /// Bind `produce` to one peer session.
    ///
    /// `advertised` is the limit this node advertised to the peer; the row's
    /// `max_in_flight` caps it. Sessions of one peer share its budgets, so
    /// reconnecting never adds capacity. `cancel` ends the session's serving:
    /// queued requests are dropped and running `produce` steps see their
    /// lease cancelled. A panic in any serving task also closes `connection`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn session<P: Produce>(
        &self,
        produce: Arc<P>,
        peer: &ZakuraPeerId,
        advertised: u32,
        send: FramedSend,
        cancel: CancellationToken,
        connection: CancellationToken,
        close_cause: crate::zakura::CloseCause,
    ) -> Serve<P> {
        self.session_with_order(
            OutputOrder::Admission,
            produce,
            peer,
            advertised,
            send,
            cancel,
            connection,
            close_cause,
        )
    }

    /// [`Self::session`], writing responses in `order`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn session_with_order<P: Produce>(
        &self,
        order: OutputOrder,
        produce: Arc<P>,
        peer: &ZakuraPeerId,
        advertised: u32,
        send: FramedSend,
        cancel: CancellationToken,
        connection: CancellationToken,
        close_cause: crate::zakura::CloseCause,
    ) -> Serve<P> {
        let (jobs, queued) = mpsc::unbounded_channel();
        let (output, writer) = match order {
            OutputOrder::Admission => {
                let (order, responses) = mpsc::unbounded_channel();
                (
                    Output::Admission(order),
                    Either::Left(write_in_order(responses, send, cancel.clone())),
                )
            }
            OutputOrder::Ready => {
                let (frames, ready) = mpsc::unbounded_channel();
                (
                    Output::Ready(frames),
                    Either::Right(write_ready(ready, send, cancel.clone())),
                )
            }
        };
        let serve = Serve {
            commitments: Arc::new(Commitments {
                open: AtomicU32::new(0),
                limit: AtomicU32::new(0),
                #[cfg(any(test, zakura_sim))]
                tap: std::sync::OnceLock::new(),
            }),
            unwritten: Arc::new(watch::Sender::new(0)),
            max_in_flight: self.max_in_flight,
            jobs,
            metrics: self.metrics.clone(),
        };
        serve.advertise(advertised);
        let tasks = ServingTasks {
            peer: peer.clone(),
            cancel: cancel.clone(),
            connection,
            close_cause,
        };
        let dispatch = Dispatch {
            produce,
            capacity: self.clone(),
            peer: self.peer(peer),
            output,
            cancel,
            tasks: tasks.clone(),
        };
        tasks.spawn_session(dispatch.run(queued));
        tasks.spawn_session(writer);
        serve
    }
}

impl<P: Produce> Serve<P> {
    /// Admit `request` without waiting.
    ///
    /// Returns an error only for a protocol violation: more open requests
    /// than any conformant peer could have. See the module docs for the
    /// margin.
    pub(crate) fn admit(&self, request: P::Request) -> Result<(), ServeViolation> {
        self.admit_inner(request, None)
    }

    /// Admit with a session-local completion lease, released at its ending or cancellation.
    /// Drain the completion queue before checking whether a request key is still live.
    pub(crate) fn admit_tracked(
        &self,
        request: P::Request,
        completed: Completion,
    ) -> Result<(), ServeViolation> {
        self.admit_inner(request, Some(completed))
    }

    fn admit_inner(
        &self,
        request: P::Request,
        completed: Option<Completion>,
    ) -> Result<(), ServeViolation> {
        let open = self.commitments.open.fetch_add(1, Ordering::AcqRel) + 1;
        #[cfg(any(test, zakura_sim))]
        self.commitments.counted();
        let commitment = Commitment(Some(self.commitments.clone()), completed);
        let limit = self.commitments.limit.load(Ordering::Acquire);
        if commitment_over_limit(open, limit)? {
            self.metrics.over_limit(open, limit);
        }
        self.metrics.admitted();
        // A closed channel means the session is cancelled. Dropping the job
        // releases its commitment.
        let _ = self.jobs.send(Job {
            request,
            commitment,
            unwritten: Unwritten::new(&self.unwritten),
        });
        Ok(())
    }

    /// Record a limit advertised to the peer on this connection.
    ///
    /// The enforced limit is the highest one advertised, capped by the row's
    /// `max_in_flight`: after a lowered advertisement, a conformant peer may
    /// still have the old limit's requests open.
    pub(crate) fn advertise(&self, limit: u32) {
        self.commitments
            .limit
            .fetch_max(limit.clamp(1, self.max_in_flight), Ordering::AcqRel);
    }

    /// Waits until this session has written every response it admitted.
    pub(crate) fn responses_written(&self) -> ResponsesWritten {
        ResponsesWritten(self.unwritten.clone())
    }

    /// Open requests on this session.
    #[cfg(any(test, zakura_sim))]
    pub(crate) fn open(&self) -> u32 {
        self.commitments.open.load(Ordering::Acquire)
    }

    /// Reports each commitment this session counts and releases on `tap`,
    /// as the request row `message_type`'s. Only the first call attaches
    /// one.
    #[cfg(any(test, zakura_sim))]
    pub(crate) fn observe_with(&self, tap: Arc<crate::zakura::StreamTap>, message_type: u16) {
        let _ = self.commitments.tap.set((tap, message_type));
    }
}

/// Supervise each task independently of the session reader and ordered writer.
#[derive(Clone)]
struct ServingTasks {
    peer: ZakuraPeerId,
    cancel: CancellationToken,
    connection: CancellationToken,
    close_cause: crate::zakura::CloseCause,
}

impl ServingTasks {
    /// Spawn a task that runs once per serving session, boxed like other per-session tasks.
    fn spawn_session(&self, task: impl Future<Output = ()> + Send + 'static) {
        crate::zakura::transport::spawn_supervised_peer_task(
            "serve_session",
            self.peer.clone(),
            || {},
            self.on_panic(),
            task,
        );
    }

    /// Spawn a task for one served request.
    fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) {
        // Dispatch spawns one task per served request, so keep it unboxed.
        crate::zakura::transport::spawn_supervised_peer_task_unboxed(
            "serve_request",
            self.peer.clone(),
            || {},
            self.on_panic(),
            task,
        );
    }

    fn on_panic(&self) -> impl FnOnce() + Send + 'static {
        let cancel = self.cancel.clone();
        let connection = self.connection.clone();
        let close_cause = self.close_cause.clone();
        move || {
            close_cause.record(CloseOutcome::SERVICE_PANIC);
            cancel.cancel();
            connection.cancel();
        }
    }
}

/// The serving task of one session: waits for capacity, then spawns `produce`.
struct Dispatch<P> {
    produce: Arc<P>,
    capacity: ServeCapacity,
    peer: PeerBudgets,
    output: Output,
    cancel: CancellationToken,
    tasks: ServingTasks,
}

/// Where dispatch sends each response's frames, by [`OutputOrder`].
enum Output {
    /// One channel per response, handed to the writer in admission order.
    Admission(mpsc::UnboundedSender<mpsc::UnboundedReceiver<ResponseFrame>>),
    /// One frame queue that every response of the session shares.
    Ready(mpsc::UnboundedSender<ResponseFrame>),
}

impl Output {
    /// The frame sender for the next dispatched response, or `None` once the
    /// writer has stopped.
    fn response(&self) -> Option<mpsc::UnboundedSender<ResponseFrame>> {
        match self {
            Self::Admission(order) => {
                let (frames, response) = mpsc::unbounded_channel();
                order.send(response).ok()?;
                Some(frames)
            }
            Self::Ready(frames) => (!frames.is_closed()).then(|| frames.clone()),
        }
    }
}

impl<P: Produce> Dispatch<P> {
    async fn run(self, mut queued: mpsc::UnboundedReceiver<Job<P::Request>>) {
        loop {
            let job = zakura_rt::select! {
                biased;
                () = self.cancel.cancelled() => return,
                job = queued.recv() => match job {
                    Some(job) => job,
                    None => return,
                },
            };
            let waiting = self.capacity.metrics.waiting();
            let cap = self.produce.response_cap(&job.request);
            let Some((mut grants, slots)) = self.acquire(cap).await else {
                return;
            };
            // The grants return when the response's last frame is written.
            grants._unwritten = Some(job.unwritten);
            drop(waiting);
            // Dispatch consumes jobs in admission order. Take the response's
            // output before spawning its producer, after capacity is reserved.
            let Some(frames) = self.output.response() else {
                self.cancel.cancel();
                return;
            };
            let task = Task {
                produce: self.produce.clone(),
                metrics: self.capacity.metrics.clone(),
                cancel: self.cancel.clone(),
            };
            let core = SinkCore::new(
                self.capacity.request,
                P::Message::RULES,
                cap,
                frames,
                Arc::new(grants),
                job.commitment,
            );
            // Capacity that was already free skips the cancellation wait, so the
            // session can end during `acquire`. Start nothing for a cancelled
            // session. Returning releases the grants.
            if self.cancel.is_cancelled() {
                return;
            }
            #[cfg(any(test, zakura_sim))]
            let slots = slots.reporting_release(self.produce.observe_lease(&job.request));
            self.tasks.spawn(task.run(job.request, core, slots));
        }
    }

    /// Take response slots, output bytes, then execution slots (see
    /// [`ResponseGrants::acquire`]). Returns `None` if cancellation wins,
    /// releasing every acquired grant.
    async fn acquire(&self, cap: ResponseCap) -> Option<(ResponseGrants, ExecutionSlots)> {
        let grants = ResponseGrants::acquire(
            &self.capacity,
            &self.peer,
            &self.tasks.peer,
            cap.output_bytes(),
            self,
        )
        .await?;
        let peer = self
            .wait("peer_execution", self.peer.execution.reserve())
            .await?;
        let node = self
            .wait("node_execution", self.capacity.node_execution.reserve())
            .await?;
        Some((grants, ExecutionSlots::new(peer, node, self.peer.clone())))
    }
}

/// Dispatch's waits end when the session is cancelled.
impl<P: Produce> GateWait for Dispatch<P> {
    async fn wait<T>(&self, bound: &'static str, acquire: impl Future<Output = T>) -> Option<T> {
        zakura_rt::pin!(acquire);
        if let Some(ready) = futures::FutureExt::now_or_never(&mut acquire) {
            return Some(ready);
        }
        self.capacity.metrics.delayed(bound);
        zakura_rt::select! {
            biased;
            () = self.cancel.cancelled() => None,
            acquired = acquire => Some(acquired),
        }
    }
}

/// One spawned `produce` step and its ending.
struct Task<P> {
    produce: Arc<P>,
    metrics: Arc<ServeMetrics>,
    cancel: CancellationToken,
}

impl<P: Produce> Task<P> {
    async fn run(self, request: P::Request, core: SinkCore, slots: ExecutionSlots) {
        let active = self.metrics.active();
        let lease = WorkLease::new(slots);
        let core = Arc::new(Mutex::new(core));
        let produced = {
            let produced =
                self.produce
                    .produce(&request, lease.clone(), ResponseSink::new(core.clone()));
            zakura_rt::pin!(produced);
            zakura_rt::select! {
                produced = &mut produced => produced,
                () = self.cancel.cancelled() => {
                    lease.cancel();
                    produced.await
                }
            }
        };
        // Execution ends when the last lease clone drops.
        drop(lease);
        drop(active);
        let outcome = match produced {
            Ok(Responded { .. }) => "ending",
            Err(ServeEnd::Cancelled) => "cancelled",
            Err(ServeEnd::LocalFault(detail)) => {
                tracing::debug!(%detail, "serving failed locally; sending the failure ending");
                "local_fault"
            }
        };
        self.metrics.ended(outcome);
        let mut core = core.lock().unwrap_or_else(PoisonError::into_inner);
        if core.ended() || self.cancel.is_cancelled() {
            return;
        }
        let ending = self.produce.local_failure(&request, core.progress());
        if let Err(error) = core.push(&ending, true) {
            // The exchange cannot end, so the session cannot stay usable.
            tracing::warn!(%error, "serving could not queue a failure ending; retiring the session");
            self.cancel.cancel();
        }
        // Only a queued ending ends the sink.
        #[cfg(any(test, zakura_sim))]
        if core.ended() {
            self.produce
                .observe(&request, ServeStep::FailureEnding(&ending));
        }
    }
}

/// Write whole responses in admission order.
///
/// A response whose frames stop without an ending means its task ended
/// without one, so the exchange can never end: the session retires.
async fn write_in_order(
    mut responses: mpsc::UnboundedReceiver<mpsc::UnboundedReceiver<ResponseFrame>>,
    send: FramedSend,
    cancel: CancellationToken,
) {
    loop {
        let mut response = zakura_rt::select! {
            biased;
            () = cancel.cancelled() => return,
            response = responses.recv() => match response {
                Some(response) => response,
                None => return,
            },
        };
        loop {
            let frame = zakura_rt::select! {
                biased;
                () = cancel.cancelled() => return,
                frame = response.recv() => frame,
            };
            let Some(frame) = frame else {
                tracing::warn!("a served response ended without an ending; retiring the session");
                cancel.cancel();
                return;
            };
            let ends = frame.ends;
            if !write(&send, &cancel, frame).await {
                return;
            }
            if ends {
                break;
            }
        }
    }
}

/// Write frames in the order producers queue them.
///
/// This writer cannot see a response stop without an ending. [`Task::run`]
/// covers that instead: it queues the failure ending or retires the session,
/// and a panic closes the connection.
async fn write_ready(
    mut frames: mpsc::UnboundedReceiver<ResponseFrame>,
    send: FramedSend,
    cancel: CancellationToken,
) {
    loop {
        let frame = zakura_rt::select! {
            biased;
            () = cancel.cancelled() => return,
            frame = frames.recv() => match frame {
                Some(frame) => frame,
                None => return,
            },
        };
        if !write(&send, &cancel, frame).await {
            return;
        }
    }
}

/// Write one frame through a guarded response slot, so its guard holds the
/// response's grants until the transport write finishes. Returns `false` once
/// the session is cancelled, cancelling it if the transport closed.
async fn write(send: &FramedSend, cancel: &CancellationToken, frame: ResponseFrame) -> bool {
    let slot = zakura_rt::select! {
        biased;
        () = cancel.cancelled() => return false,
        slot = send.reserve_response_guarded() => slot,
    };
    match slot {
        Ok(slot) => {
            slot.send_outbound(frame.frame, frame.guard);
            true
        }
        Err(_) => {
            cancel.cancel();
            false
        }
    }
}

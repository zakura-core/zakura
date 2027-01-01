use super::work_queue::{WorkQueue, WorkReturnOutcome};
use super::{
    config::*, events::*, peer_registry::*, regulated::status_sender::StatusSend, sequencer::*,
    sequencer_task::*, state::*, trace::*, wire::*, *,
};
use crate::zakura::{
    OrderedSendError, ServiceAdmissionDecision, ServicePeerDirection, ServicePeerSnapshot,
    ZakuraBlockSyncCandidateState,
};
use rand_10::Rng;
use state::{
    admission_decision, block_sync_frontiers, body_completion_authority,
    empty_state_header_quiet_required, floor_cancel_avoids_peer, floor_claim_expired,
    AuthorityUpdate, BootstrapGate, FrontierUpdate, HintUpdate, NeededReply, QueryOpening,
    QueryPlan, QueryStart, ReactorProgress, ReactorState, ViewReaction, WorkFacts, WorkReads,
};
use std::num::NonZeroU64;
use zakura_node_services::task::spawn_erased_named;
use zakura_rt::sync::atomic::{AtomicU64, Ordering};

mod state;
pub(super) use state::ActionClass;
#[cfg(any(test, feature = "p2p-fuzz"))]
pub use state::{
    replay_block_query_bytes, replay_block_reactor_bytes, trace_block_reactor_bytes,
    BlockQueryReplaySummary, BlockReactorHistory, BlockReactorReplaySummary, BlockReactorStep,
    ReactorMachineView,
};
pub use state::{ActionRefusal, ReactorSnapshot, ReactorTransition};
#[cfg(any(test, zakura_sim, feature = "p2p-fuzz"))]
pub use state::{PendingNeededQuery, QueryReplyOutcome};
#[cfg(test)]
mod tests;
mod trace;

/// Upper bound on how long the Sequencer task will wait to enqueue a verifier
/// action before abandoning it. Reactor action sends are non-blocking.
const ACTION_SEND_TIMEOUT: Duration = Duration::from_secs(5);

/// Spare action-channel slots kept above `submitted_apply_limit` for queries and
/// misbehavior actions.
const BS_ACTION_SPARE_POOL: usize = 128;

/// Action slots that expendable peer traffic cannot consume.
///
/// The Sequencer's submission bound accounts for its data-plane actions. This
/// reservation protects a reactor-local needed-body refill from untrusted
/// serving and misbehavior-report floods that occupy the spare pool.
pub(super) const BS_ACTION_CONTROL_RESERVE: usize = 1;

/// Bound on the shared routine→reactor channel (status-advertise / serve /
/// re-query / serving-misbehavior). Sized generously so a transient burst of
/// per-peer events never makes a routine's `try_send` drop a serving/status
/// request; the routine never blocks on it (the only blocking routine send is the
/// Sequencer `AcceptBody`), so a full channel just defers an idempotent ping.
const ROUTINE_TO_REACTOR_DEPTH: usize = 1024;

/// Node-wide cap on outbound block requests in flight, across every active and
/// draining session. It preserves one full protocol window while bounding
/// authorization state.
///
/// Each request holds one entry of the routines' shared request pool until its
/// response ends, and asks for at most `advertised_max_blocks_per_response`
/// heights, so in-flight heights never exceed this many requests' worth (per-peer
/// and per-session limits only lower that). That also caps the refill low-water
/// target, at this many requests' worth plus one [`NEEDED_BLOCK_REFILL_LIMIT`]
/// batch. Past the pool's worth, every free entry already has a pending height
/// to take. The extra batch lets a full pool start its next refill query while a
/// batch of work is still pending, rather than only once pending work has run
/// out and replacement requests are already waiting. Only one refill query runs
/// at a time and each returns at most one batch, so a bigger reserve can't
/// refill any faster. It only absorbs a longer burst by queuing more work.
// `MAX_BS_INFLIGHT_REQUESTS` is a `u32`, which fits in `usize` on supported targets.
const BS_REQUEST_POOL_ENTRIES: usize = MAX_BS_INFLIGHT_REQUESTS as usize;

/// State's header range read cap, mirrored here to keep `zakura-network` from
/// depending upward on `zakura-state`.
const NEEDED_BLOCK_REFILL_LIMIT: u32 = 4_000;

/// Delay before the reactor retries a failed body-missing metadata query.
pub(super) const NEEDED_BLOCK_QUERY_RETRY_DELAY: Duration = Duration::from_millis(250);

/// Give a far-ahead empty-state header bootstrap time to collect its first pages.
/// The fixed deadline bounds the wait when new headers continue to arrive.
/// The delay reduces duplicate checkpoint requests during initial header paging.
pub(super) const EMPTY_STATE_HEADER_QUIET_PERIOD: Duration = Duration::from_secs(30);

/// One complete maximum checkpoint gap.
/// The minimum lets a small startup window complete a checkpoint between header-page commits.
pub(super) const EMPTY_STATE_HEADER_QUIET_MIN_LAG: u32 = 400;

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
struct FloorGapDiagnostics {
    height: block::Height,
    state: &'static str,
    servable_peers: usize,
    available_peers: usize,
    outstanding_peers: usize,
    oldest_outstanding_ms: Option<u64>,
    next_deadline_ms: Option<u64>,
}

fn synchronize_persisted_body_alarm(
    registry: &PeerRegistry,
    view: Option<&zakura_header_chain::CommittedHeaderChainView>,
) {
    let alarm = view.and_then(|view| {
        view.alarms
            .header_best_body_unavailable
            .filter(|summary| summary.alarmed)
            .map(|summary| {
                (
                    zakura_header_chain::BodyWorkAuthority::for_view(view),
                    view.frontiers.header_best.hash,
                    retry_deadline_instant(summary.next_probe_at, &BlockSyncClock),
                )
            })
    });
    registry.set_persisted_body_alarm(alarm);
}

/// Spawn a block-sync reactor and return its handle plus action stream.
///
/// Checks the final config's serving limits before creating any task, channel,
/// or advertised limit, so no caller can negotiate with an unfundable config.
#[allow(clippy::unwrap_in_result)] // Its expects are local constant invariants, not config errors.
pub fn spawn_block_sync_reactor(
    mut startup: BlockSyncStartup,
) -> Result<
    (
        BlockSyncHandle,
        mpsc::Receiver<BlockSyncAction>,
        JoinHandle<()>,
    ),
    BlockSyncStartError,
> {
    startup
        .config
        .validate_serving()
        .map_err(BlockSyncStartError::InvalidConfig)?;
    startup.config.warn_ignored_max_blocks_per_response();
    let body_retention = startup.body_retention.clone();
    debug_assert!(
        !startup.state_queries_enabled
            || startup.committed_views.is_some()
            || startup.header_tip.is_some(),
        "state-backed block sync must have a frontier source",
    );

    let committed_view = startup
        .committed_views
        .as_ref()
        .and_then(|snapshots| snapshots.borrow().clone());
    if let Some(view) = committed_view.as_ref() {
        startup.frontiers = block_sync_frontiers(view);
        startup.best_header_tip = (
            view.frontiers.header_best.height,
            view.frontiers.header_best.hash,
        );
    }

    let state = BlockSyncState::new(&startup);
    let progress = ReactorProgress::new(
        startup.frontiers,
        startup.best_header_tip,
        initial_view(startup.frontiers, &startup.commit_window),
    );
    let mut local_status = progress.local_status(&startup.config, committed_view.as_ref());
    if let Some(retention) = &body_retention {
        local_status = retention.apply(local_status);
    }
    let (events_tx, events_rx) =
        mpsc::channel(startup.config.peer_limits.inbound_queue_depth.max(1));
    let events_keepalive = events_tx.clone();
    let (lifecycle_tx, lifecycle_rx) = mpsc::unbounded_channel();
    let (needed_query_failure_tx, needed_query_failure_rx) = mpsc::unbounded_channel();
    let needed_query_failure_keepalive = needed_query_failure_tx.clone();
    // Size the action channel so the Sequencer can dispatch a full checkpoint
    // window of `SubmitBlock`s (`submitted_apply_limit`) plus the query/misbehavior
    // spare pool. The resident look-ahead gate — not this channel — bounds body
    // memory, and `SubmitBlock` only carries an `Arc<Block>` already accounted in
    // `applying`, so the larger channel costs negligible memory while removing a
    // head-of-line stall that throttled body intake behind commit submission.
    let actions_capacity = startup
        .config
        .submitted_apply_limit()
        .saturating_add(BS_ACTION_SPARE_POOL);
    let (actions_tx, actions_rx) = mpsc::channel(actions_capacity);
    let (peers_tx, peers_rx) = watch::channel(state.peer_snapshot(startup.config.peer_limits));
    let (status_tx, status_rx) = watch::channel(local_status);
    let (candidates_tx, candidates_rx) = watch::channel(ZakuraBlockSyncCandidateState::default());

    // The Sequencer (commit pipeline) and the committed-throughput meter move out
    // of the reactor onto their own serial task (Sequencer task). Downloaded
    // bodies use a bounded input channel; progress-critical frontier/apply control
    // events use a separate non-blocking channel so body backlog cannot halt
    // budget release and scheduling.
    let mut sequencer = Sequencer::new(
        startup.frontiers.verified_block_tip,
        startup.config.submitted_apply_limit(),
    )
    .with_commit_window(startup.commit_window.clone());
    if let Some(max_checkpoint_height) = startup.max_checkpoint_height {
        sequencer = sequencer.with_decoded_window_cap(
            max_checkpoint_height,
            BS_MAX_DECODED_SUBMISSION_WINDOW_BYTES,
        );
    }
    let committed_throughput = ThroughputMeter::new(Instant::now());
    // Bound the body input channel at the submission window so a slow verifier
    // backpressures body intake without an unbounded block queue. Control events
    // are tiny and locally generated; they must not block behind this queue.
    let (sequencer_input_tx, sequencer_body_input_rx) =
        mpsc::channel(startup.config.submitted_apply_limit().max(1));
    let (sequencer_control_tx, sequencer_control_rx) = mpsc::unbounded_channel();
    let initial_body_scope = committed_view
        .as_ref()
        .map(zakura_header_chain::BodyWorkAuthority::for_view);
    let initial_state_version = committed_view
        .as_ref()
        .map(|snapshot| snapshot.state_version);
    let sequencer_input_bytes = Arc::new(AtomicU64::new(0));
    let sequencer_input_decoded_attributed_memory_bytes = Arc::new(AtomicU64::new(0));
    let (sequencer_view_tx, sequencer_view_rx) =
        watch::channel(initial_view(startup.frontiers, &startup.commit_window));
    // Shared peer facts are also the exact per-supplier body-retry admission gate.
    let registry = PeerRegistry::new();
    #[cfg(any(test, zakura_sim))]
    let registry = registry.with_observer(startup.observer.clone());
    let registry = Arc::new(registry);
    registry.retain_body_retry_scope(initial_body_scope);
    synchronize_persisted_body_alarm(&registry, committed_view.as_ref());
    let mut retry_jitter_seed = [0u8; 32];
    zakura_rt::rand::rng().fill_bytes(&mut retry_jitter_seed);

    let sequencer_task = SequencerIO::new(
        sequencer,
        state.work_queue.clone(),
        registry.clone(),
        actions_tx.clone(),
        committed_throughput,
        startup.frontiers,
        initial_body_scope,
        crate::zakura::header_sync::SeededRetryJitter::new(retry_jitter_seed),
        Arc::new(BlockSyncClock),
        sequencer_body_input_rx,
        sequencer_control_rx,
        sequencer_input_bytes.clone(),
        sequencer_input_decoded_attributed_memory_bytes.clone(),
        sequencer_view_tx,
        ACTION_SEND_TIMEOUT,
        startup.trace.clone(),
        startup.decoded_pool.clone(),
    )
    .with_initial_state_version(initial_state_version)
    .with_memory_limits(&startup.memory);
    #[cfg(any(test, zakura_sim))]
    let sequencer_task = sequencer_task.with_observer(startup.observer.clone());
    spawn_erased_named("block_sync_sequencer", sequencer_task.run());

    // the shared per-peer fact table read by the producer / candidate / trace
    // and written by the routines (servable/caps/outstanding) and the reactor
    // (admission/teardown entry insert/remove).
    // The shared routine→reactor channel: every per-peer pipe-routine forwards its
    // serving / status-advertise / re-query / serving-misbehavior concerns here.
    let (routine_to_reactor_tx, routine_to_reactor_rx) = mpsc::channel(ROUTINE_TO_REACTOR_DEPTH);
    let routine_to_reactor_keepalive = routine_to_reactor_tx.clone();

    // The shared download primitives every pipe-routine is wired with at spawn
    // (`service::add_peer`), carried through the handle.
    let routine_wiring = RoutineWiring {
        decoded_pool: startup.decoded_pool.clone(),
        request_pool: crate::zakura::regulation::ReservationPool::new(BS_REQUEST_POOL_ENTRIES)
            .expect("the protocol request ceiling is positive and representable"),
        serving: Arc::new(super::regulated::session::Serving::new(
            startup.range_source.clone(),
            &startup.config,
            startup.memory.pool.clone(),
        )),
        config: startup.config.clone(),
        work: state.work_queue.clone(),
        registry: registry.clone(),
        received_throughput: state.received_throughput.clone(),
        sequencer_input: sequencer_input_tx.clone(),
        sequencer_input_bytes: sequencer_input_bytes.clone(),
        sequencer_input_decoded_attributed_memory_bytes:
            sequencer_input_decoded_attributed_memory_bytes.clone(),
        #[cfg(test)]
        actions: actions_tx.clone(),
        routine_to_reactor: routine_to_reactor_tx,
        view: sequencer_view_rx.clone(),
        trace: startup.trace.clone(),
        #[cfg(any(test, zakura_sim))]
        observer: startup.observer.clone(),
    };
    #[cfg(any(test, zakura_sim))]
    let routine_wiring = {
        let mut routine_wiring = routine_wiring;
        Arc::get_mut(&mut routine_wiring.serving)
            .expect("nothing shares serving before the handle exists")
            .observer = startup.observer.clone();
        routine_wiring
    };

    let handle = BlockSyncHandle {
        accounting: state.work_queue.budget(),
        events: events_tx,
        lifecycle: lifecycle_tx,
        needed_query_failures: needed_query_failure_tx,
        peers: peers_rx,
        status: status_rx,
        candidates: candidates_rx,
        routine_wiring: Some(routine_wiring),
    };
    let bootstrap = BootstrapGate::new(
        startup.committed_views.is_none()
            || startup.frontiers.verified_block_tip > block::Height(0),
        committed_view.as_ref().and_then(|snapshot| {
            empty_state_header_quiet_required(snapshot)
                .then(|| time::Instant::now() + EMPTY_STATE_HEADER_QUIET_PERIOD)
        }),
    );
    let reactor = ReactorIO {
        state: ReactorState::new(
            startup.state_queries_enabled,
            progress,
            bootstrap,
            committed_view,
        ),
        body_retention,
        published_body_alarm: None,
        startup,
        resources: state,
        registry,
        events: events_rx,
        _events_keepalive: events_keepalive,
        lifecycle: lifecycle_rx,
        needed_query_failures: needed_query_failure_rx,
        _needed_query_failure_keepalive: needed_query_failure_keepalive,
        actions: actions_tx,
        routine_to_reactor: routine_to_reactor_rx,
        _routine_to_reactor_keepalive: routine_to_reactor_keepalive,
        peers: peers_tx,
        status: status_tx,
        candidates: candidates_tx,
        sequencer_input: sequencer_input_tx,
        sequencer_input_bytes,
        sequencer_input_decoded_attributed_memory_bytes,
        sequencer_control: sequencer_control_tx,
        sequencer_view: sequencer_view_rx,
    };
    let task = spawn_erased_named("block_sync_reactor", reactor.run());

    Ok((handle, actions_rx, task))
}

/// The block-sync reactor task's runtime half.
///
/// It owns the channels, watches, timers, peer sessions, and shared-state
/// handles. It reads inputs, feeds them to [`ReactorState`], and runs the
/// operations that state chooses. A synchronous dispatch result reaches
/// [`ReactorState`] before the next input.
#[derive(Debug)]
pub(super) struct ReactorIO {
    /// The reactor's logical state.
    state: ReactorState,
    body_retention: Option<BodyRetention>,
    startup: BlockSyncStartup,
    /// Peer sessions and handles to the shared download owners.
    resources: BlockSyncState,
    /// Shared per-peer fact table: servable/caps/outstanding written by the
    /// per-peer pipe-routines; read by producer/candidate/trace. The reactor owns
    /// only entry insert (admission) / remove (teardown).
    registry: Arc<PeerRegistry>,
    events: mpsc::Receiver<BlockSyncEvent>,
    /// A keep-alive sender clone for the bounded driver-event channel so the
    /// receiver never resolves to `None` while the reactor lives. The service no
    /// longer stores an `events` sender (it was only used by the deleted
    /// `deliver_frame` pipe path), so without this the channel would close as soon
    /// as a consumer moved (not cloned) the handle. The reactor never sends on it.
    _events_keepalive: mpsc::Sender<BlockSyncEvent>,
    lifecycle: mpsc::UnboundedReceiver<BlockSyncEvent>,
    needed_query_failures: mpsc::UnboundedReceiver<NeededBlocksQueryFailure>,
    /// Keep the private driver-completion channel open while the reactor lives.
    _needed_query_failure_keepalive: mpsc::UnboundedSender<NeededBlocksQueryFailure>,
    actions: mpsc::Sender<BlockSyncAction>,
    /// Shared routine→reactor channel: status advertisement (`StatusReceived`),
    /// the producer re-query ping (`RequeryNeeded`), and misbehavior reports
    /// (`Misbehavior`).
    routine_to_reactor: mpsc::Receiver<RoutineToReactor>,
    /// A keep-alive sender clone so the receiver never resolves to `None` while
    /// the reactor lives, even before any peer connects or after all disconnect.
    /// The reactor never sends on it; only shutdown (dropping the reactor) closes
    /// the channel.
    _routine_to_reactor_keepalive: mpsc::Sender<RoutineToReactor>,
    peers: watch::Sender<ServicePeerSnapshot>,
    status: watch::Sender<BlockSyncStatus>,
    candidates: watch::Sender<ZakuraBlockSyncCandidateState>,
    /// Bounded body channel to the Sequencer task. Only per-peer routines send
    /// downloaded bodies here; the reactor keeps a sender clone for diagnostics.
    sequencer_input: mpsc::Sender<SequencedBody>,
    /// Serialized bytes currently queued in [`Self::sequencer_input`].
    sequencer_input_bytes: Arc<AtomicU64>,
    /// Decoded attributed-memory bytes currently queued in [`Self::sequencer_input`].
    sequencer_input_decoded_attributed_memory_bytes: Arc<AtomicU64>,
    /// Non-blocking control channel to the Sequencer task. Frontier and apply
    /// progress must never wait behind downloaded body backlog.
    sequencer_control: mpsc::UnboundedSender<SequencerControlInput>,
    /// Latest-wins progress view published by the Sequencer task.
    sequencer_view: watch::Receiver<SequencerView>,
    /// Last labeled persistent alarm exported to metrics, for exact clearing.
    published_body_alarm: Option<zakura_header_chain::Frontier>,
}

impl ReactorIO {
    async fn run(mut self) {
        let mut header_tip = self.startup.header_tip.clone();
        let mut header_tip_open = header_tip.is_some();
        let mut committed_views = self.startup.committed_views.clone();
        let mut body_claim_generation = self
            .startup
            .body_claims
            .as_ref()
            .map(|claims| claims.subscribe());
        let mut retained_height = self
            .body_retention
            .as_ref()
            .map(|retention| retention.retained_height.clone());
        let mut retention_open = retained_height.is_some();
        set_block_reactor_active_connection_gauge(self.resources.peers.len());
        // Per-peer request timeouts are owned by the routines. This local tick
        // also retries the level-triggered needed-body query, so a lost routine
        // notification or a full action queue cannot consume the refill need.
        let mut metrics_ticks = time::interval(self.startup.config.request_timeout);

        self.query_needed_blocks().await;
        self.publish_metrics();
        self.refresh_throughput();
        self.trace_sync_state(true);
        loop {
            #[cfg(any(test, zakura_sim))]
            self.resources.work_queue.observe_items();
            // Arm the floor watchdog to the earliest outstanding floor-claim
            // deadline (event-driven, like the per-peer routine's own-timeout
            // arm): force-cancel an expired floor request exactly when it expires
            // instead of polling. Rebuilt each iteration, so any event that adds,
            // completes, or advances the floor re-arms it to the next deadline.
            let floor_watchdog = self.earliest_floor_deadline_sleep();
            zakura_rt::pin!(floor_watchdog);
            let empty_state_header_quiet = self.empty_state_header_quiet_sleep();
            zakura_rt::pin!(empty_state_header_quiet);
            let needed_query_retry = self.needed_query_retry_sleep();
            zakura_rt::pin!(needed_query_retry);
            let status_refresh_at = self.state.status.refresh_at();
            let status_refresh = async move {
                match status_refresh_at {
                    Some(deadline) => time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            };
            zakura_rt::pin!(status_refresh);
            let body_claim_expiry_at = self
                .startup
                .body_claims
                .as_ref()
                .and_then(|claims| claims.next_expiry());
            let body_claim_expiry = async move {
                match body_claim_expiry_at {
                    Some(deadline) => time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            };
            zakura_rt::pin!(body_claim_expiry);
            zakura_rt::select! {
                _ = self.startup.shutdown.cancelled() => break,
                // `Some` is a generation change: a fallback release, or a new
                // claim with an earlier expiry, which the next
                // iteration re-arms `body_claim_expiry` for. `None` is that timer.
                wake = async {
                    let generation = async {
                        match body_claim_generation.as_mut() {
                            Some(rx) => rx.changed().await,
                            None => std::future::pending().await,
                        }
                    };
                    zakura_rt::select! {
                        changed = generation => Some(changed),
                        () = &mut body_claim_expiry => None,
                    }
                } => {
                    if let Some(Err(_)) = wake {
                        body_claim_generation = None;
                    }
                    if let Some(claims) = self.startup.body_claims.as_ref() {
                        let expired = claims.prune_expired(Instant::now()) > 0;
                        // The query below reads every change so far, so the
                        // generation this prune bumped needs no second pass.
                        if let Some(rx) = body_claim_generation.as_mut() {
                            rx.borrow_and_update();
                        }
                        // A release or expiry can free a pending height that
                        // selection skipped, so wake the routines.
                        if expired || !matches!(wake, Some(Err(_))) {
                            self.resources.work_queue.wake_after_body_claim_change();
                            self.query_needed_blocks_with_options(true).await;
                        }
                    }
                }
                event = self.lifecycle.recv() => {
                    let Some(event) = event else { break };
                    self.handle_event(event).await;
                }
                failure = self.needed_query_failures.recv() => {
                    let Some(failure) = failure else { break };
                    self.handle_needed_blocks_query_failed(failure.query_id, failure.scope);
                }
                event = self.events.recv() => {
                    let Some(event) = event else { break };
                    self.handle_event(event).await;
                }
                changed = async {
                    match committed_views.as_mut() {
                        Some(snapshots) => snapshots.changed().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if changed.is_ok() {
                        if let Some(snapshot) = committed_views
                            .as_ref()
                            .and_then(|snapshots| snapshots.borrow().clone())
                        {
                            self.observe_committed_view(snapshot).await;
                        }
                    } else {
                        committed_views = None;
                    }
                }
                changed = async {
                    match header_tip.as_mut() {
                        Some(header_tip) => header_tip.changed().await,
                        None => std::future::pending().await,
                    }
                }, if header_tip_open => {
                    match changed {
                        Ok(()) => {
                            let header_tip = header_tip
                                .as_mut()
                                .expect("header tip receiver exists while header_tip_open is true");
                            let (height, hash) = *header_tip.borrow_and_update();
                            self.handle_header_tip_changed(height, hash).await;
                            self.publish_metrics();
                        }
                        Err(_) => header_tip_open = false,
                    }
                }
                changed = async {
                    let Some(retained_height) = retained_height.as_mut() else {
                        return std::future::pending().await;
                    };
                    retained_height.changed().await
                }, if retention_open => {
                    // Preserve the final floor if the state writer shuts down.
                    retention_open = changed.is_ok();
                    if retention_open {
                        self.flush_status_refresh();
                    }
                }
                changed = self.sequencer_view.changed() => {
                    match changed {
                        Ok(()) => {
                            let view = *self.sequencer_view.borrow_and_update();
                            self.on_sequencer_view_changed(view).await;
                            self.publish_metrics();
                            // Snapshot the progress state on every view change, not
                            // only on the periodic tick. Commit progress (including
                            // the final `applying -> 0` settle near the tip) arrives
                            // as a view change; without a snapshot here the trace's
                            // last `commit_state` row lags the live metric, and the
                            // e2e oracle reads a stale `applying > 0` "leak" after the
                            // node has actually settled (the live metric reads 0).
                            self.trace_sync_state(false);
                        }
                        Err(_) => break,
                    }
                }
                message = self.routine_to_reactor.recv() => {
                    // The routine→reactor channel is held alive by the wiring on
                    // the handle (cloned into every spawned pipe-routine and on the
                    // service); `recv()` only resolves to `None` once every sender
                    // is dropped (shutdown). The reactor handles serving / status
                    // advertisement / re-query / serving-misbehavior here.
                    match message {
                        Some(message) => self.handle_routine_message(message).await,
                        None => break,
                    }
                }
                _ = metrics_ticks.tick() => {
                    self.restart_body_alarm_for_new_supplier();
                    self.query_needed_blocks().await;
                    self.publish_metrics();
                    self.refresh_throughput();
                    self.trace_sync_state(true);
                }
                _ = &mut status_refresh => self.flush_status_refresh(),
                _ = &mut floor_watchdog => {
                    self.run_floor_watchdog(Instant::now());
                    self.publish_metrics();
                }
                _ = &mut empty_state_header_quiet,
                    if self.state.bootstrap.is_header_quiet() =>
                {
                    self.state.bootstrap.start_body_sync();
                    self.query_needed_blocks_with_options(true).await;
                }
                _ = &mut needed_query_retry, if self.state.queries.retry_at().is_some() => {
                    let elapsed = self.state.queries.retry_elapsed();
                    self.report_transition(elapsed);
                    self.query_needed_blocks().await;
                }
            }
        }
    }

    fn needed_query_retry_sleep(&self) -> time::Sleep {
        match self.state.queries.retry_at() {
            Some(deadline) => time::sleep_until(deadline),
            None => time::sleep(Duration::from_secs(3600)),
        }
    }

    fn empty_state_header_quiet_sleep(&self) -> time::Sleep {
        match self.state.bootstrap.header_quiet_until() {
            Some(deadline) => time::sleep_until(deadline),
            None => time::sleep(Duration::from_secs(3600)),
        }
    }

    /// Sleep future resolving at the earliest outstanding floor-claim deadline, so
    /// the reactor force-cancels an expired floor request exactly when it expires
    /// rather than on a fixed poll. Defaults to a long idle sleep when no floor
    /// claim is outstanding; any reactor event recomputes it on the next iteration.
    fn earliest_floor_deadline_sleep(&self) -> time::Sleep {
        let earliest = self
            .state
            .progress
            .floor_watchdog_height()
            .and_then(|height| self.registry.earliest_outstanding_deadline_at(height));
        match earliest {
            Some(deadline) => time::sleep(deadline.saturating_duration_since(Instant::now())),
            None => time::sleep(Duration::from_secs(3600)),
        }
    }

    fn run_floor_watchdog(&mut self, now: Instant) {
        let Some(height) = self.state.progress.floor_watchdog_height() else {
            return;
        };
        let registry = self.registry.clone();
        let work_queue = self.resources.work_queue.clone();
        cancel_expired_floor_claims(
            &registry,
            &work_queue,
            height,
            now,
            self.startup.config.effective_floor_peer_avoid_cooldown(),
            |claim, released| {
                self.trace_floor_watchdog_cancelled(claim, released);
                metrics::counter!("sync.block.floor_watchdog.cancelled").increment(1);
                tracing::debug!(
                    peer = ?claim.peer,
                    height = ?claim.height,
                    estimated_bytes = claim.meta.estimated_bytes,
                    released = released.released_bytes,
                    "force-cancelled expired Zakura block-sync floor request"
                );
            },
        );
    }

    async fn handle_event(&mut self, event: BlockSyncEvent) {
        self.startup
            .trace
            .emit_event(|| BlockEventReceived::new(&event));
        match event {
            BlockSyncEvent::PeerConnected(session) => self.handle_peer_connected(session).await,
            BlockSyncEvent::PeerDisconnected(peer) => self.handle_peer_disconnected(peer),
            BlockSyncEvent::RetryBodyAvailability { hash } => self.retry_body_availability(hash),
            #[cfg(any(test, feature = "proptest-impl"))]
            BlockSyncEvent::HeaderTipChanged { height, hash } => {
                self.handle_header_tip_changed(height, hash).await
            }
            #[cfg(any(test, feature = "proptest-impl"))]
            BlockSyncEvent::StateFrontiersChanged(frontiers) => {
                self.handle_state_frontiers_changed(frontiers).await
            }
            #[cfg(any(test, feature = "proptest-impl"))]
            BlockSyncEvent::ChainTipGrow(frontiers) => {
                self.handle_state_frontiers_changed(frontiers).await
            }
            #[cfg(any(test, feature = "proptest-impl"))]
            BlockSyncEvent::ChainTipReset(frontiers) => {
                self.handle_chain_tip_reset(frontiers, true).await
            }
            BlockSyncEvent::ScopedNeededBlocks {
                query_id,
                scope,
                body_anchor,
                blocks,
            } => {
                self.handle_scoped_needed_blocks(query_id, scope, body_anchor, blocks)
                    .await;
            }
            #[cfg(test)]
            BlockSyncEvent::NeededBlocks(blocks) => {
                let scope = self
                    .state
                    .body_work_scope()
                    .expect("test reactors start with a committed view");
                self.state.queries.clear();
                self.handle_needed_blocks(scope, blocks).await;
            }
            BlockSyncEvent::BlockApplyFinished {
                owner,
                source,
                token,
                height,
                hash,
                outcome,
            } => {
                let (semantic_completion, committed_epoch) =
                    self.body_completion_authority(source, &owner);
                self.handle_block_apply_finished(
                    owner,
                    source,
                    token,
                    height,
                    hash,
                    outcome,
                    semantic_completion,
                    committed_epoch,
                )
                .await
            }
        }
        self.publish_metrics();
    }

    fn admission_decision_for(
        &self,
        peer: &ZakuraPeerId,
        direction: ServicePeerDirection,
    ) -> ServiceAdmissionDecision {
        admission_decision(
            self.startup.config.peer_limits,
            direction,
            self.resources.peers.contains_key(peer),
            self.admitted_count(direction),
        )
    }

    fn admitted_count(&self, direction: ServicePeerDirection) -> usize {
        self.resources
            .peers
            .values()
            .filter(|peer| peer.direction == direction)
            .count()
    }

    fn publish_peer_snapshot(&self) {
        let _ = self.peers.send(
            self.resources
                .peer_snapshot(self.startup.config.peer_limits),
        );
    }

    fn publish_candidate_state(&self) {
        let has_body_gaps = !self.state.needed_heights.is_empty();
        let needed = &self.state.needed_heights;
        let mut admitted_node_ids: Vec<_> = self
            .registry
            .candidate_snapshot()
            .into_iter()
            .filter_map(|(peer_id, received_status, servable_low, servable_high)| {
                if has_body_gaps {
                    let can_serve_any = received_status
                        && needed
                            .iter()
                            .any(|height| servable_low <= *height && *height <= servable_high);
                    if !can_serve_any {
                        return None;
                    }
                }
                peer_id.node_id()
            })
            .collect();
        admitted_node_ids.sort_unstable();
        admitted_node_ids.dedup();

        let _ = self.candidates.send(ZakuraBlockSyncCandidateState {
            missing_block_bodies: self.state.needed_heights.clone(),
            admitted_node_ids,
        });
    }

    async fn handle_peer_connected(&mut self, session: BlockSyncPeerSession) {
        // A session already torn down must not be kept: its sender holds the
        // session's reservation, and its disconnect has been or will be sent.
        if session.cancel_token().is_cancelled() {
            return;
        }
        let peer = session.peer_id().clone();
        let direction = session.direction();
        let decision = self.admission_decision_for(&peer, direction);
        if decision != ServiceAdmissionDecision::Admit {
            // Reject: cancel the session (which also cancels the already-spawned
            // pipe-routine, whose `Drop` returns any taken work). Its teardown
            // closes the registry entry and queues the disconnect that removes
            // it. Removing it here could remove a newer session's entry.
            metrics::counter!("sync.block.peer.parked").increment(1);
            tracing::info!(
                ?peer,
                ?direction,
                ?decision,
                "locally parking Zakura block-sync service session"
            );
            self.resources.parked_peers.insert(peer.clone());
            session.cancel_token().cancel();
            self.publish_peer_snapshot();
            self.publish_candidate_state();
            return;
        }

        self.resources.parked_peers.remove(&peer);
        // inverted inbound flow: the per-peer pipe-routine was already spawned by
        // `service::add_peer` (the pipe spawn point), wired with the shared
        // primitives and its registry generation. The reactor keeps only a thin
        // serving handle (session + serving meters) — it neither spawns the
        // routine nor holds a per-peer inbound channel.
        let peer_state = PeerBlockState::new(session);
        self.resources.peers.insert(peer.clone(), peer_state);
        self.state.status.admit(&peer, Instant::now());
        set_block_reactor_active_connection_gauge(self.resources.peers.len());

        self.trace_peer_connected(&peer, direction, self.resources.peers.len());
        self.publish_peer_snapshot();
        self.publish_candidate_state();
        self.send_status(&peer, self.local_status(), Instant::now(), "peer_connected");
        self.flush_status_refresh();
        // The routine fills its own slots; it begins want-work as soon as it has
        // a status and work.
    }

    fn handle_peer_disconnected(&mut self, peer: ZakuraPeerId) {
        // The pipe-routine cancels on the session token (transport disconnect);
        // its `Drop` guard returns its unreceived outstanding heights to
        // `work.pending` and releases their budget. The reactor only drops its
        // thin serving handle and the closed registry entry. A replacement
        // admitted before this event keeps its entry.
        if self.resources.peers.remove(&peer).is_some() {
            self.state.status.remove(&peer);
            set_block_reactor_active_connection_gauge(self.resources.peers.len());
            self.trace_peer_disconnected(
                &peer,
                self.registry_received_status(&peer),
                self.resources.peers.len(),
            );
        }
        self.registry.remove_closed_session(&peer);
        self.resources.parked_peers.remove(&peer);
        self.flush_status_refresh();
        self.publish_peer_snapshot();
        self.publish_candidate_state();
    }

    fn registry_received_status(&self, peer: &ZakuraPeerId) -> bool {
        self.registry.has_received_status(peer)
    }

    async fn handle_header_tip_changed(&mut self, height: block::Height, hash: block::Hash) {
        self.state.progress.observe_header_tip(height, hash);
        self.query_needed_blocks().await;
    }

    /// Run the operations a new committed view asks for, in the order the
    /// view's state chose them.
    async fn observe_committed_view(
        &mut self,
        view: zakura_header_chain::CommittedHeaderChainView,
    ) {
        let previous_status = self.local_status();
        synchronize_persisted_body_alarm(&self.registry, Some(&view));
        // Read before the frontier advance below lets the queue drop the tip's work.
        let verified = view.frontiers.verified_best;
        let verified_on_selected =
            self.resources.work_queue.hash_for_height(verified.height) == Some(verified.hash);
        let update = self
            .state
            .observe_committed_view(view, time::Instant::now());
        if verified_on_selected
            && !matches!(update.authority, Some(AuthorityUpdate::EpochChanged { .. }))
        {
            self.state.record_verified_on_selected(verified);
        }
        if self.local_status() != previous_status {
            self.flush_status_refresh();
        }
        if let Some(gate_change) = update.gate_change {
            self.report_transition(gate_change);
        }
        if let Some(authority) = update.authority {
            self.report_transition(authority.transition());
        }

        if let Some((scope, hash)) = update.alarm_cleared {
            let _ = self
                .sequencer_control
                .send(SequencerControlInput::BodyAlarmCleared { scope, hash });
        }
        if let Some(state_version) = update.state_version {
            let _ = self
                .sequencer_control
                .send(SequencerControlInput::StateVersionChanged(state_version));
        }
        match update.authority {
            None => {}
            Some(AuthorityUpdate::EpochChanged {
                authority,
                frontiers,
            }) => {
                let _ = self
                    .sequencer_control
                    .send(SequencerControlInput::BodyWorkEpochChanged {
                        authority,
                        frontiers,
                    });
            }
            Some(AuthorityUpdate::Refreshed(authority)) => {
                self.resources.work_queue.refresh_authority(authority);
                let _ = self
                    .sequencer_control
                    .send(SequencerControlInput::WorkAuthorityRefreshed { authority });
            }
        }
        match update.frontiers {
            FrontierUpdate::Unchanged => {}
            FrontierUpdate::Initial(frontiers) => {
                self.handle_chain_tip_reset(frontiers, false).await
            }
            FrontierUpdate::Advanced(frontiers) => {
                self.handle_state_frontiers_changed(frontiers).await
            }
        }
        match update.hints {
            HintUpdate::Unchanged => {}
            HintUpdate::Apply { after_revision } => self.apply_body_size_hints(after_revision),
            HintUpdate::Restart { revision } => self
                .state
                .queries
                .start_hint_refresh(revision, self.resources.work_queue.queued_bounds()),
        }
        if update.forces_refill(self.state.queries.hint_refresh().is_some()) {
            self.query_needed_blocks_with_options(true).await;
        }
    }

    /// Apply the committed view's body-size hint batches newer than
    /// `after_revision` to queued work.
    fn apply_body_size_hints(&self, after_revision: u64) {
        let Some(view) = self.state.committed_view() else {
            return;
        };
        let scope = zakura_header_chain::BodyWorkAuthority::for_view(view);
        let batches = view.body_size_hint_batches.as_deref().unwrap_or_default();
        self.resources.work_queue.refresh_size_estimates(
            scope,
            batches
                .iter()
                .filter(|batch| batch.revision > after_revision)
                .flat_map(|batch| batch.updates.iter().copied())
                .map(|(height, hash, hint)| {
                    (
                        height,
                        hash,
                        match hint {
                            zakura_header_chain::BodySizeHint::Known(size) => {
                                BlockSizeEstimate::Advertised(size.get())
                            }
                            zakura_header_chain::BodySizeHint::Unknown => {
                                BlockSizeEstimate::Unknown
                            }
                        },
                    )
                }),
        );
    }

    async fn handle_state_frontiers_changed(&mut self, frontiers: BlockSyncFrontiers) {
        // Reactor-owned prep: fold the finalized height forward (the Sequencer
        // task folds it too, but the reactor mirror must not regress in the
        // window before the view comes back), then forward the Sequencer-side
        // advance. The stale-frontier guard reads the verified-tip mirror; a
        // genuinely stale update is dropped here so we do not forward a no-op.
        if !self.state.progress.observe_frontiers(frontiers) {
            tracing::debug!(
                current = ?self.state.progress.verified_block_tip,
                stale = ?frontiers.verified_block_tip,
                "ignoring stale Zakura block-sync frontier update"
            );
            return;
        }
        // The `frontiers_changed` trace now fires from the view reaction, where the
        // task has reported whether the tip actually moved (a same-tip snapshot is a
        // no-op there, matching the original's `if advance.changed` gating).
        let tip = frontiers.verified_block_tip;
        let capacity = self.sequencer_input.capacity();
        let max_capacity = self.sequencer_input.max_capacity();
        let started = Instant::now();
        let send_result = self
            .sequencer_control
            .send(SequencerControlInput::FrontierAdvance {
                frontiers,
                release_applied: true,
            });
        self.trace_sequencer_control_send(
            "frontier_advance",
            if send_result.is_ok() {
                "queued"
            } else {
                "closed"
            },
            started.elapsed(),
            Some(tip),
            None,
            capacity,
            max_capacity,
        );
    }

    /// Drop now-committed heights from the published `needed_heights` set when the
    /// floor advances. The producer (`handle_needed_blocks`) only ever *grows*
    /// `needed_heights`; this prunes the heights the floor passed so the candidate
    /// gap clears promptly without waiting for the next `NeededBlocks` snapshot.
    /// Reads the `request_floor` mirror (the Sequencer's download floor now lives
    /// on the task); this is a GC/candidate use, never a fetch throttle.
    fn prune_needed_below_floor(&mut self) {
        if self.state.prune_needed_below_floor() {
            self.publish_candidate_state();
        }
    }

    async fn handle_chain_tip_reset(
        &mut self,
        frontiers: BlockSyncFrontiers,
        preserve_active_successors: bool,
    ) {
        let reset = self.state.reset_queries(frontiers.verified_block_tip);
        self.report_transition(reset);
        // Reactor-owned prep: precompute the two peer-outstanding-derived halves
        // of the reset decision (the reactor owns peer state; the task ORs them
        // with its Sequencer-internal predicates). The `verified_tip()`/`floor()`
        // reads in the original decision are NOT recomputed here: the task owns
        // them and makes the destructive-vs-growth call against its own
        // authoritative copy.
        let tip = frontiers.verified_block_tip;
        // peer `outstanding` lives in the routines, mirrored into the registry
        // (per-peer *unreceived* in-flight heights). The reactor reads it from the
        // registry to precompute the two peer-derived halves of the reset
        // decision. Received-and-buffered heights are caught by the Sequencer's own
        // reorder/applying predicates, so reading only unreceived heights here is a
        // benign (correct) narrowing of the original expected-blocks scan.
        let peer_has_successor_after = next_height(tip)
            .map(|next| self.registry.any_outstanding_at_or_above(next))
            .unwrap_or(false);
        let peer_outstanding_conflicts_at_tip = self
            .registry
            .any_outstanding_conflicts_at(tip, frontiers.verified_block_hash);

        // The `chain_tip_reset` trace now fires from the view reaction on a
        // `reset_epoch` bump (the task's destructive path), so it is not emitted for
        // a growth-classified reset — matching the original.
        let capacity = self.sequencer_input.capacity();
        let max_capacity = self.sequencer_input.max_capacity();
        let started = Instant::now();
        let send_result = self
            .sequencer_control
            .send(SequencerControlInput::FrontierReset {
                frontiers,
                preserve_active_successors,
                peer_has_successor_after,
                peer_outstanding_conflicts_at_tip,
            });
        self.trace_sequencer_control_send(
            "frontier_reset",
            if send_result.is_ok() {
                "queued"
            } else {
                "closed"
            },
            started.elapsed(),
            Some(tip),
            None,
            capacity,
            max_capacity,
        );
    }

    /// React to the latest progress view from the Sequencer task: update the
    /// reactor's mirrors, then run the serving/peer/candidate/producer half
    /// (status refresh, candidate prune, drop-outstanding, re-query, re-schedule).
    async fn on_sequencer_view_changed(&mut self, view: SequencerView) {
        // The mirrors update on every view, even one that only reflects
        // buffering or submission, so the producer lower bound, candidate
        // prune, and trace read the latest floor and tip.
        //
        // The heavy serving, candidate, and producer reaction runs only when
        // `reaction_epoch` advances: for a frontier advance, reset, or
        // apply-finished. A pure body buffer or submit needs no reaction.
        let ViewReaction::React {
            reset,
            tip_advanced,
        } = self.state.observe_view(view)
        else {
            return;
        };
        self.report_transition(ReactorTransition::View {
            reset,
            tip_advanced,
        });

        if reset {
            // A destructive reset. The Sequencer already pinned its floor and
            // tip, ran `work.reset_above` on the dropped successor heights, and
            // bumped `reset_epoch`. Each pipe-routine watches the same view and
            // clears its own outstanding requests in place on that bump, so the
            // transport stays up and no respawn can double-claim work. The state
            // already dropped the pending query: its bounds predate the reset
            // and must not suppress the post-reset refill through deduplication.
            self.trace_chain_tip_reset(view.verified_tip);
        } else if tip_advanced {
            // A non-destructive frontier advance drops no outstanding request.
            // A still-open request for a now-committed height releases its
            // reservation on delivery or on its own timeout.
            self.trace_frontiers_changed(view.verified_tip);
        }
        self.prune_needed_below_floor();

        self.flush_status_refresh();
        // After a destructive reset the WorkQueue is empty above the new floor,
        // but peer routines clear their registry outstanding asynchronously. A
        // plain query can see the pre-reset outstanding amount, decide the
        // pipeline is full, and skip the refill until an external wake. The
        // forced post-reset query prevents that stall.
        self.query_needed_blocks_with_options(reset).await;
    }

    async fn handle_needed_blocks(
        &mut self,
        scope: zakura_header_chain::BodyWorkAuthority,
        blocks: Vec<BlockSyncBlockMeta>,
    ) {
        // The state reports every header-known, body-missing height above the
        // download floor, but it has no visibility into our in-memory buffers.
        // Heights already at or below the body download floor, held in the
        // reorder buffer (received, waiting for a lower gap to fill), or in
        // `applying` (submitted, awaiting commit) must not be scheduled again:
        // `refresh_needed` builds one maximal contiguous range and `ensure`
        // rejects any range overlapping a queued/assigned one, so a held run
        // sitting above an open gap would otherwise block the gap below it from
        // ever being queued, freezing `body_download_floor` and re-requesting
        // already-held blocks forever. Only schedule heights we do not already
        // hold in memory and have not already submitted contiguously.
        // Producer filter (Sequencer task substitution): the Sequencer's reorder/applying/
        // submitted predicates are no longer reactor-local. They are replaced by
        // the structural invariant "held-or-outstanding ⟺ `work.in_flight`":
        // every buffered/applying/submitted/outstanding height was taken into
        // `in_flight` at issuance and leaves only via `advance_floor` (committed)
        // or `reset_above` (reset). So a height above the request floor that is
        // not in `in_flight` is genuinely missing and re-queuable; one that is
        // in `in_flight` is already claimed and must not be re-issued. The
        // `request_floor` mirror is the producer's lower bound only.
        //
        // `!has_outstanding_request` is kept (the registry's per-peer outstanding):
        // the `in_flight ⟺ outstanding` half of the invariant breaks transiently
        // when a reject/timeout rollback `reset_above`s a still-downloading
        // successor out of `in_flight` while its peer request is still
        // outstanding-but-unreceived. Without this clause the producer would
        // re-queue that height and issue a duplicate concurrent fetch (the original
        // filter excluded it the same way; the stale outstanding clears on its own
        // timeout). The hash is checked so a reanchor (different hash) still
        // re-queues. The registry's outstanding is routine-owned, so this clause is
        // now backed by per-peer state independent of `work.in_flight`.
        //
        // The clause matches on height and hash, never on the full
        // `BodyWorkAuthority`. Outstanding entries are routine-owned and keep the
        // authority that issued them, so a same-epoch authority refresh would make
        // every live request look absent and admit a duplicate fetch. Height and hash
        // are sufficient: `BodyWorkEpochChanged` bumps `reset_epoch`, and every
        // routine clears its outstanding in place on that bump, so no entry from an
        // invalidated lineage survives into the current epoch.
        let now = Instant::now();
        let blocks: Vec<_> = blocks
            .into_iter()
            .filter(|block| {
                block.height > self.state.progress.request_floor
                    && !self.resources.work_queue.in_flight_contains(block.height)
                    && !self
                        .registry
                        .has_outstanding_request(block.height, block.hash)
                    // A BPv1 claim, or a reservation for BPv1's metadata,
                    // holds the body. The claims' expiry timer and release
                    // wake re-run this query.
                    && !self.startup.body_claims.as_ref().is_some_and(|claims| {
                        claims.defer_to_bpv1(block.hash, block.height.0, now)
                    })
            })
            .collect();

        self.state
            .set_needed_heights(blocks.iter().map(|block| block.height));

        // The WorkQueue producer is additive and idempotent: `extend` inserts only
        // heights above the floor that are not already pending or in flight, so a
        // buffered/in-flight height is never re-queued and a stale snapshot cannot
        // duplicate work. Heights below the floor are GC'd by `advance_floor`;
        // heights above a reset target by `reset_above`. The per-peer routines pick
        // the new work up via `work.subscribe_available()` (the wake), so the
        // reactor no longer schedules here. Stale-hash pruning of an *outstanding*
        // request is now owned by the routine (and reset = in-place clear) rather
        // than the reactor's old `drop_ranges_not_in_needed`.
        //
        // `extend` runs BEFORE the candidate publish so the candidate watch update
        // is a reliable "work is now in `pending`" signal: a routine that sees the
        // candidate set grow (or any observer of the candidate watch) can rely on
        // the matching heights already being takeable, with no extend-vs-observe
        // race.
        let count = self.resources.work_queue.extend(
            scope,
            blocks
                .into_iter()
                .map(|block| (block.height, block.hash, block.size)),
        );
        self.trace_work_extended(count);
        self.publish_candidate_state();
    }

    async fn handle_scoped_needed_blocks(
        &mut self,
        query_id: NonZeroU64,
        scope: zakura_header_chain::BodyWorkAuthority,
        body_anchor: zakura_header_chain::Frontier,
        blocks: Vec<BlockSyncBlockMeta>,
    ) {
        let (reply, transition) =
            self.state
                .complete_needed_query(query_id, scope, body_anchor, &blocks);
        self.report_transition(transition);
        let (completed_query, scope, rebased) = match reply {
            NeededReply::Stale => {
                metrics::counter!("sync.block.stale_completion.total", "kind" => "needed_blocks_query")
                    .increment(1);
                return;
            }
            NeededReply::StaleAuthority => {
                metrics::counter!("sync.block.stale_completion.total", "kind" => "needed_blocks")
                    .increment(1);
                self.query_needed_blocks().await;
                return;
            }
            NeededReply::AnchorAdvanced(frontiers) => {
                self.handle_state_frontiers_changed(frontiers).await;
                return;
            }
            NeededReply::AnchorReset(frontiers) => {
                self.handle_chain_tip_reset(frontiers, false).await;
                return;
            }
            NeededReply::Accept(query) => (query, scope, false),
            NeededReply::Rebased {
                query,
                scope,
                advance,
            } => {
                metrics::counter!("sync.block.needed_query.rebased").increment(1);
                if let Some(frontiers) = advance {
                    self.handle_state_frontiers_changed(frontiers).await;
                }
                (query, scope, true)
            }
        };
        if completed_query.hint_revision.is_some() {
            self.resources.work_queue.refresh_size_estimates(
                scope,
                blocks
                    .iter()
                    .map(|block| (block.height, block.hash, block.size)),
            );
        }
        self.handle_needed_blocks(scope, blocks).await;
        if self.state.queries.advance_hint_refresh(&completed_query) || rebased {
            self.query_needed_blocks_with_options(true).await;
        }
    }

    fn handle_needed_blocks_query_failed(
        &mut self,
        query_id: NonZeroU64,
        scope: zakura_header_chain::BodyWorkAuthority,
    ) {
        let failure = self.state.queries.fail(query_id, scope, Instant::now());
        self.report_transition(failure);
        if !failure.retired_failed_query() {
            metrics::counter!("sync.block.stale_completion.total", "kind" => "needed_blocks_query_failed")
                .increment(1);
            return;
        }
        metrics::counter!("sync.block.needed_query.retry_scheduled").increment(1);
    }

    /// Header tip minus verified body tip, emitted as the `body_lag` trace field
    /// only. Downloads gate on byte budget + per-peer slots — never on this lag
    /// (no near-tip pause).
    fn body_lag(&self) -> u32 {
        self.state.progress.body_lag()
    }

    /// Handle one shared routine→reactor message (inverted inbound flow). The per-peer
    /// pipe-routines forward only the concerns that need reactor-global state:
    /// status advertisement, the producer re-query, and misbehavior reports.
    async fn handle_routine_message(&mut self, message: RoutineToReactor) {
        match message {
            RoutineToReactor::StatusReceived { peer, send_reply } => {
                self.handle_status_received(peer, send_reply);
            }
            RoutineToReactor::RequeryNeeded => {
                // A full channel can drop `StatusReceived`, so the re-query
                // also checks the alarm for a new supplier.
                self.restart_body_alarm_for_new_supplier();
                self.query_needed_blocks().await;
            }
            RoutineToReactor::Misbehavior { peer, reason } => {
                self.report_misbehavior(peer, reason).await;
            }
        }
    }

    /// A routine applied a peer's `Status` (servable/caps already written to the
    /// registry by the routine, generation-gated). The reactor advertises our
    /// `Status` reply if the routine's rate meter allowed it and republishes the
    /// candidate set.
    fn handle_status_received(&mut self, peer: ZakuraPeerId, send_reply: bool) {
        if !self.resources.peers.contains_key(&peer) {
            return;
        }
        self.publish_candidate_state();
        self.restart_body_alarm_for_new_supplier();
        if send_reply {
            self.send_status(&peer, self.local_status(), Instant::now(), "status_reply");
        }
        self.flush_status_refresh();
    }

    fn restart_body_alarm_for_new_supplier(&mut self) {
        let Some(header) = self.state.alarmed_header() else {
            return;
        };
        let eligible_sources = self.registry.eligible_sources(header.height);
        let Some(request) = self
            .state
            .propose_supplier_restart(&eligible_sources, utc_now())
        else {
            return;
        };
        if self.dispatch_action(request.action()).is_ok() {
            self.state.alarm_request_accepted(request);
        }
    }

    fn retry_body_availability(&mut self, hash: block::Hash) {
        let Some(header) = self
            .state
            .alarmed_header()
            .filter(|header| header.hash == hash)
        else {
            return;
        };
        let eligible_sources = self.registry.eligible_sources(header.height);
        let Some(request) = self
            .state
            .propose_operator_retry(hash, &eligible_sources, utc_now())
        else {
            return;
        };
        if self.dispatch_action(request.action()).is_ok() {
            self.state.alarm_request_accepted(request);
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_block_apply_finished(
        &mut self,
        owner: zakura_header_chain::BodyWorkOwner,
        source: zakura_header_chain::SourceId,
        token: BlockApplyToken,
        height: block::Height,
        hash: block::Hash,
        outcome: BlockApplyOutcome,
        semantic_completion: Option<(
            zakura_header_chain::BodyWorkOwner,
            zakura_header_chain::StateVersion,
        )>,
        committed_epoch: Option<zakura_header_chain::BodyWorkEpoch>,
    ) {
        // The whole commit-pipeline body (token validate, applying removal,
        // throughput record, rollback + misbehavior, drain + submit) runs on the
        // Sequencer task. The reactor
        // forwards the completion and reacts to the resulting progress view
        // (serving/status/query/schedule) on the `view` arm.
        self.trace_apply_finished(
            height,
            token,
            outcome.result(),
            self.resources.work_queue.budget().reserved(),
        );
        let persisted_availability = self.state.committed_view().and_then(|snapshot| {
            (snapshot.frontiers.header_best.hash == hash)
                .then_some(snapshot.alarms.header_best_body_unavailable)
                .flatten()
        });
        let capacity = self.sequencer_input.capacity();
        let max_capacity = self.sequencer_input.max_capacity();
        let started = Instant::now();
        let send_result = self
            .sequencer_control
            .send(SequencerControlInput::ApplyFinished {
                owner: Box::new(owner),
                source,
                token,
                height,
                hash,
                outcome,
                eligible_sources: self.registry.eligible_sources(height),
                persisted_availability,
                semantic_completion,
                committed_epoch,
            });
        self.trace_sequencer_control_send(
            "apply_finished",
            if send_result.is_ok() {
                "queued"
            } else {
                "closed"
            },
            started.elapsed(),
            Some(height),
            Some(token),
            capacity,
            max_capacity,
        );
    }

    async fn query_needed_blocks(&mut self) {
        self.query_needed_blocks_with_options(false).await
    }

    /// Producer refill. When `force` is set (destructive reset), skip the
    /// low-water gate so a still-uncleared registry outstanding snapshot cannot
    /// suppress the post-`reset_above` re-query.
    ///
    /// The action channel's answer reaches [`ReactorState`] before this
    /// returns, so no other input observes the proposal.
    async fn query_needed_blocks_with_options(&mut self, force: bool) {
        let (opening, gate_change) = self.state.open_query(force);
        if let Some(gate_change) = gate_change {
            self.report_transition(gate_change);
        }
        let start = match opening {
            QueryOpening::Closed => return,
            QueryOpening::Refresh(refresh) => QueryStart::Refresh(refresh),
            QueryOpening::NeedsWork => match self.query_work_facts(force) {
                Some(facts) => QueryStart::Work(facts),
                None => return,
            },
        };
        let proposal = match self.state.propose_query(force, start) {
            QueryPlan::Idle | QueryPlan::Covered => return,
            QueryPlan::NoAuthority => {
                tracing::error!(
                    "cannot schedule Zakura body work without a committed engine snapshot"
                );
                return;
            }
            QueryPlan::IdsExhausted => {
                tracing::error!("exhausted Zakura body-work state-query identifiers");
                return;
            }
            QueryPlan::Dispatch(proposal) => proposal,
        };
        match self.dispatch_action(proposal.action()) {
            Ok(()) => {
                let accepted = self.state.queries.accepted(proposal);
                self.report_transition(accepted);
            }
            Err(refusal) => {
                let refused = self
                    .state
                    .queries
                    .refused(proposal, refusal, Instant::now());
                self.report_transition(refused);
                if refusal != ActionRefusal::Closed {
                    metrics::counter!("sync.block.needed_query.retry_scheduled").increment(1);
                }
            }
        }
    }

    /// Read the shared-owner facts an ordinary refill query needs, in stages:
    /// an idle refill stops after the first unclaimed height, and a forced one
    /// skips the backlog. `None` means the refill is idle.
    fn query_work_facts(&self, force: bool) -> Option<WorkFacts> {
        let first_unclaimed = self
            .resources
            .work_queue
            .first_unclaimed_above(self.state.progress.request_floor);
        let backlog = match self.state.work_reads(force, first_unclaimed) {
            WorkReads::Idle => return None,
            WorkReads::Facts { backlog } => backlog.then(|| self.local_body_work_blocks()),
        };
        Some(WorkFacts {
            first_unclaimed,
            backlog,
            low_water: self.refill_low_water_blocks(),
        })
    }

    /// Judges a body completion against the committed view whose authority
    /// this reactor last sent to the Sequencer, and returns that view's
    /// body-work epoch.
    ///
    /// A newer view in the watch is not yet the Sequencer's: judging against it
    /// would rebase the completion past retry state the Sequencer has not
    /// rekeyed.
    fn body_completion_authority(
        &self,
        source: zakura_header_chain::SourceId,
        owner: &zakura_header_chain::BodyWorkOwner,
    ) -> (
        Option<(
            zakura_header_chain::BodyWorkOwner,
            zakura_header_chain::StateVersion,
        )>,
        Option<zakura_header_chain::BodyWorkEpoch>,
    ) {
        let Some(current) = self.state.committed_view() else {
            return (None, None);
        };
        let semantic_completion = body_completion_authority(current, source, owner)
            .inspect_err(|reason| {
                metrics::counter!(
                    "sync.header_chain.stale_completion.total",
                    "kind" => format!("body_{reason:?}")
                )
                .increment(1);
            })
            .ok();
        (semantic_completion, Some(current.body_work_epoch))
    }

    fn local_body_work_blocks(&self) -> usize {
        // The unreceived in-flight heights live in the routines, mirrored into the
        // registry's per-peer outstanding set (per-request granularity: each entry
        // is one still-unreceived requested height). `total_unreceived` sums them.
        // The sum ignores the entries' issuing authority for the same reason the
        // producer filter does: a same-epoch refresh leaves live requests on their
        // older authority, and counting them by authority would undercount the
        // pipeline and refill against work that is already outstanding.
        let outstanding = self.registry.total_unreceived();

        // Count only the download pipeline (pending WorkQueue heights + the
        // unreceived heights of in-flight requests) against the refill low-water
        // mark, never the commit pipeline (`reorder` + `applying`). Downloads are
        // bounded by the in-flight byte budget and per-peer slots, not by how fast
        // commit/verify drains. Including reorder/applying here would pace
        // downloads to commit speed: a slow commit lets those buffers grow, the
        // low-water gate stops refilling, and `outstanding` collapses. Memory is
        // already bounded because the resident look-ahead gate counts retained
        // reorder/applying bodies, so downloads may legitimately run far ahead of
        // commit up to that budget.
        self.resources
            .work_queue
            .pending_len()
            .saturating_add(outstanding)
    }

    fn refill_low_water_blocks(&self) -> usize {
        refill_low_water_target(&self.registry, &self.startup.config)
    }

    fn send_status(
        &mut self,
        peer: &ZakuraPeerId,
        status: BlockSyncStatus,
        now: Instant,
        reason: &'static str,
    ) -> bool {
        let (Some(peer_state), Some(delivery)) = (
            self.resources.peers.get(peer),
            self.state.status.delivery_mut(peer),
        ) else {
            return false;
        };
        let session = peer_state.session.clone();
        // Delivery tracks the local status; traces show what the wire carries.
        let sent = session.wire_status(status);
        let msg = BlockSyncMessage::Status(sent);
        let started = Instant::now();
        let error = match session.offer_status(status) {
            Ok(StatusSend::Queued) => {
                delivery.queued(status, now);
                self.trace_message_sent(peer, &msg, "queued", started.elapsed());
                self.trace_status_sent(peer, reason, sent);
                return true;
            }
            // The connection's cadence allows the next Status later.
            // Legal pacing is not queue pressure.
            Ok(StatusSend::Deferred(at)) => {
                delivery.deferred_until(status, now, at);
                self.trace_message_sent(peer, &msg, "deferred", started.elapsed());
                return false;
            }
            // The previous Status frame is still waiting for its transport
            // write. The queue may have free slots, so this is not a queue failure.
            Ok(StatusSend::Unwritten) => {
                delivery.queue_full(now);
                tracing::debug!(?peer, "previous Zakura block-sync Status is unwritten");
                self.trace_message_sent(peer, &msg, "unwritten", started.elapsed());
                return false;
            }
            Ok(StatusSend::QueueFull) => {
                delivery.queue_full(now);
                tracing::debug!(?peer, "Zakura block-sync Status queue is full");
                self.trace_message_sent(peer, &msg, "full", started.elapsed());
                self.trace_queue_send_failed(
                    peer,
                    &msg,
                    &OrderedSendError::Full,
                    session.outbound_capacity(),
                    session.outbound_max_capacity(),
                    Some(reason),
                );
                return false;
            }
            Err(error) => error,
        };
        tracing::debug!(?peer, ?error, "failed to queue Zakura block-sync Status");
        self.trace_status_send_failed(peer, reason);
        self.trace_message_sent(peer, &msg, "error", started.elapsed());
        self.trace_queue_send_failed(
            peer,
            &msg,
            &error,
            session.outbound_capacity(),
            session.outbound_max_capacity(),
            Some(reason),
        );
        session.cancel_token().cancel();
        false
    }

    fn flush_status_refresh(&mut self) {
        let status = self.local_status();
        self.status.send_if_modified(|current| {
            if *current == status {
                return false;
            }
            *current = status;
            true
        });
        let unready: HashSet<_> = self
            .registry
            .candidate_snapshot()
            .into_iter()
            .filter_map(|(peer, received_status, _, _)| (!received_status).then_some(peer))
            .collect();
        let now = Instant::now();
        let due = self.state.status.due(
            status,
            Self::live_status_peers(&self.resources, &unready),
            now,
        );
        for peer in due {
            self.send_status(&peer, status, now, "refresh");
        }
        // A send can cancel its session, so rearm from the sessions still live.
        let live = Self::live_status_peers(&self.resources, &unready);
        self.state.status.rearm(status, live);
    }

    /// The uncancelled peer sessions, each with whether the peer supplied its status.
    fn live_status_peers<'a>(
        resources: &'a BlockSyncState,
        unready: &'a HashSet<ZakuraPeerId>,
    ) -> impl Iterator<Item = (&'a ZakuraPeerId, bool)> {
        resources
            .peers
            .iter()
            .filter(|(_, peer)| !peer.session.cancel_token().is_cancelled())
            .map(|(id, _)| (id, !unready.contains(id)))
    }

    fn floor_gap_diagnostics(&self, now: Instant) -> Option<FloorGapDiagnostics> {
        let height = next_height(self.state.progress.request_floor)?;
        if height > self.state.progress.best_header_tip {
            return None;
        }

        let (servable_peers, outstanding_peers) = self.registry.floor_gap_servable(height);
        let claims = self.registry.outstanding_claims_at(height);
        let available_peers = 0usize;
        let oldest_outstanding_ms = claims
            .iter()
            .map(|claim| elapsed_ms_u64(now.saturating_duration_since(claim.meta.queued_at)))
            .max();
        let next_deadline_ms = claims
            .iter()
            .map(|claim| elapsed_ms_u64(claim.meta.deadline.saturating_duration_since(now)))
            .min();

        // Sequencer task: the Sequencer's per-height `applying`/`submitted_apply`/`reorder`
        // membership is no longer reactor-visible (it lives on the task). A height
        // held in any of those buffers is in `work.in_flight` (the structural
        // invariant), so it classifies here as `outstanding` (a peer holds the
        // request) or `in_flight_without_outstanding` (taken/buffered, no live
        // request). This trace field loses that finer commit-pipeline breakdown;
        // the periodic `BLOCK_SYNC_STATE` row still carries the reorder/applying
        // counts from the view.
        let state = if outstanding_peers > 0 {
            "outstanding"
        } else if self.resources.work_queue.pending_contains(height) {
            "queued"
        } else if self.resources.work_queue.in_flight_contains(height) {
            // Held in `in_flight` but no peer has an outstanding request for it:
            // a taken-then-buffered/applying height (or one whose holder dropped).
            "in_flight_without_outstanding"
        } else if self.state.needed_heights.binary_search(&height).is_ok() {
            "needed_unscheduled"
        } else {
            "absent"
        };

        Some(FloorGapDiagnostics {
            height,
            state,
            servable_peers,
            available_peers,
            outstanding_peers,
            oldest_outstanding_ms,
            next_deadline_ms,
        })
    }

    fn publish_metrics(&mut self) {
        // These lossy casts are metrics-only gauges; consensus and scheduling
        // continue to use the original integer values.
        let view = *self.sequencer_view.borrow();
        let sequencer_input_decoded_attributed_memory_bytes = self
            .sequencer_input_decoded_attributed_memory_bytes
            .load(Ordering::Relaxed);
        metrics::gauge!("sync.block.best_header_tip.height")
            .set(self.state.progress.best_header_tip.0 as f64);
        metrics::gauge!("sync.block.verified_tip.height")
            .set(self.state.progress.verified_block_tip.0 as f64);
        metrics::gauge!("sync.block.missing_bodies").set(self.state.needed_heights.len() as f64);
        metrics::gauge!("sync.block.sequencer_input.decoded.attributed_memory_bytes")
            .set(sequencer_input_decoded_attributed_memory_bytes as f64);
        metrics::gauge!("sync.block.reorder.decoded.attributed_memory_bytes")
            .set(view.reorder_decoded_attributed_memory_bytes as f64);
        metrics::gauge!("sync.block.applying.decoded.attributed_memory_bytes")
            .set(view.applying_decoded_attributed_memory_bytes as f64);
        metrics::gauge!("sync.block.active_pipeline.decoded.attributed_memory_bytes").set(
            sequencer_input_decoded_attributed_memory_bytes
                .saturating_add(view.reorder_decoded_attributed_memory_bytes)
                .saturating_add(view.applying_decoded_attributed_memory_bytes) as f64,
        );
        metrics::gauge!("sync.block.applying")
            .set(self.state.progress.last_view.applying_len as f64);
        metrics::gauge!("sync.block.applying.unsubmitted")
            .set(view.unsubmitted_applying_count as f64);
        // Outstanding (unreceived in-flight) heights summed across peers from the
        // registry (the routines own the per-peer outstanding now).
        metrics::gauge!("sync.block.outstanding").set(self.registry.total_unreceived() as f64);
        self.publish_body_unavailable_metrics();
    }

    fn publish_body_unavailable_metrics(&mut self) {
        let current = self.state.committed_view().and_then(|snapshot| {
            snapshot
                .alarms
                .header_best_body_unavailable
                .filter(|summary| summary.alarmed)
                .map(|summary| (snapshot.frontiers.header_best, summary))
        });
        let current_frontier = current.map(|(frontier, _)| frontier);
        if self.published_body_alarm != current_frontier {
            if let Some(previous) = self.published_body_alarm {
                let hash = format!("{:?}", previous.hash);
                let height = previous.height.0.to_string();
                metrics::gauge!(
                    "sync.header_chain.body_unavailable",
                    "hash" => hash.clone(),
                    "height" => height.clone(),
                )
                .set(0.0);
                for name in [
                    "sync.header_chain.body_unavailable.age_seconds",
                    "sync.header_chain.body_unavailable.attempts",
                    "sync.header_chain.body_unavailable.available_suppliers",
                ] {
                    metrics::gauge!(name, "hash" => hash.clone(), "height" => height.clone())
                        .set(0.0);
                }
            }
            self.published_body_alarm = current_frontier;
        }
        metrics::gauge!("sync.header_chain.body_unavailable.active")
            .set(f64::from(current.is_some()));
        if let Some((frontier, summary)) = current {
            let hash = format!("{:?}", frontier.hash);
            let height = frontier.height.0.to_string();
            let age_seconds = utc_now()
                .signed_duration_since(summary.started_at)
                .num_milliseconds()
                .max(0) as f64
                / 1_000.0;
            metrics::gauge!(
                "sync.header_chain.body_unavailable",
                "hash" => hash.clone(),
                "height" => height.clone(),
            )
            .set(1.0);
            metrics::gauge!(
                "sync.header_chain.body_unavailable.age_seconds",
                "hash" => hash.clone(),
                "height" => height.clone(),
            )
            .set(age_seconds);
            metrics::gauge!(
                "sync.header_chain.body_unavailable.attempts",
                "hash" => hash.clone(),
                "height" => height.clone(),
            )
            .set(f64::from(summary.attempts));
            metrics::gauge!(
                "sync.header_chain.body_unavailable.available_suppliers",
                "hash" => hash,
                "height" => height,
            )
            .set(f64::from(summary.suppliers));
        }
    }

    fn local_status(&self) -> BlockSyncStatus {
        let status = self
            .state
            .progress
            .local_status(&self.startup.config, self.state.committed_view());
        self.body_retention
            .as_ref()
            .map_or(status, |retention| retention.apply(status))
    }

    /// Hand a data-plane action to the action driver without letting a slow or
    /// stalled driver wedge the reactor.
    ///
    /// A [`ActionClass::Required`] action may use the protected control
    /// reserve. A [`ActionClass::Optional`] action must leave it free.
    fn dispatch_action(&self, action: BlockSyncAction) -> Result<(), ActionRefusal> {
        let action_label = action.metric_label();
        let queue_depth = self
            .actions
            .max_capacity()
            .saturating_sub(self.actions.capacity());
        // Reserve before reporting, so a refused action never traces as
        // dispatched. An optional action acquires its slot and the protected
        // control capacity in one semaphore operation. The Sequencer sends
        // concurrently, so a separate capacity check has a race.
        let class = ActionClass::of(&action);
        let mut permits = match self.actions.try_reserve_many(class.permits()) {
            Ok(permits) => permits,
            Err(mpsc::error::TrySendError::Full(())) => {
                return Err(match class {
                    ActionClass::Required => {
                        metrics::counter!(
                            "sync.block.action.send_queue_full",
                            "action" => action_label
                        )
                        .increment(1);
                        ActionRefusal::Full
                    }
                    ActionClass::Optional => {
                        metrics::counter!(
                            "sync.block.action.control_capacity_reserved",
                            "action" => action_label
                        )
                        .increment(1);
                        ActionRefusal::ControlReserve
                    }
                });
            }
            Err(mpsc::error::TrySendError::Closed(())) => return Err(ActionRefusal::Closed),
        };
        // Metrics accepts f64 samples; this lossy conversion is observability-only.
        metrics::histogram!(
            "sync.block.action.queue.depth",
            "action" => action_label
        )
        .record(queue_depth as f64);
        self.startup
            .trace
            .emit_event(|| BlockActionDispatched::new(&action));
        permits
            .next()
            .expect("the reservation holds at least one permit for this action")
            .send(action);
        Ok(())
    }

    async fn report_misbehavior(&mut self, peer: ZakuraPeerId, reason: BlockSyncMisbehavior) {
        // This path only records misbehavior: trace and forward it, but never
        // cancel the session. Only a proven tampered body, reported by the
        // sequencer, disconnects (see `BlockSyncMisbehavior::proves_tampered_body`).
        metrics::counter!("sync.block.peer.violation").increment(1);
        // The Misbehavior action carries the violation to the driver as a record.
        // Deliver it without ever blocking the reactor: awaiting a full `actions`
        // channel here was the backpressure stall that delayed request timeouts and
        // lifecycle draining whenever the action driver was slow. `try_send` keeps
        // the reactor live.
        let action = BlockSyncAction::Misbehavior {
            peer,
            conn_id: None,
            reason,
        };
        if self.dispatch_action(action).is_err() {
            metrics::counter!("sync.block.peer.violation.action_dropped").increment(1);
        }
    }
}

/// Cancel every expired claim at the floor `height`.
///
/// Each cancellation settles in a fixed order: clear the matching registry
/// owner, then revoke that owner's work, which settles its funding. A claim
/// whose owner the registry no longer holds, such as one a replacement session
/// superseded, changes nothing. `cancelled` observes each settled claim before
/// the next one settles.
fn cancel_expired_floor_claims(
    registry: &PeerRegistry,
    work_queue: &WorkQueue,
    height: block::Height,
    now: Instant,
    avoid_cooldown: Duration,
    mut cancelled: impl FnMut(&OutstandingClaim, WorkReturnOutcome),
) {
    let (servable_peers, _) = registry.floor_gap_servable(height);
    for claim in registry.outstanding_claims_at(height) {
        if !floor_claim_expired(&claim, now) {
            continue;
        }
        if !registry.clear_outstanding_height_for_owner(&claim.peer, claim.height, claim.meta.owner)
        {
            continue;
        }
        let released = work_queue.revoke_for_owner(claim.meta.owner, [claim.height]);
        // Settlement arbitrates against writer startup, so `released` says
        // whether this owner had started writing.
        if floor_cancel_avoids_peer(servable_peers, &released) {
            registry.avoid_floor_height_until(&claim.peer, claim.height, now + avoid_cooldown);
        }
        cancelled(&claim, released);
    }
}

fn elapsed_ms_u64(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn set_block_reactor_active_connection_gauge(active_connections: usize) {
    // Active Zakura reactor sessions are bounded by the configured connection
    // limit, far below f64's exact integer range.
    metrics::gauge!("zakura.p2p.reactor.active_connections", "reactor" => "block_sync")
        .set(active_connections as f64);
}

/// Refill low-water target in heights: one full local per-peer window for each
/// peer that sent a status, never more than the request pool's worth plus one
/// refill batch (see [`BS_REQUEST_POOL_ENTRIES`]), and never less than one request.
fn refill_low_water_target(registry: &PeerRegistry, config: &ZakuraBlockSyncConfig) -> usize {
    let status_peers = registry.peers_with_status().max(1);
    let max_blocks_per_response = usize::try_from(config.advertised_max_blocks_per_response())
        .expect("advertised block count fits usize");
    let max_inflight_per_peer = usize::try_from(config.advertised_max_inflight_requests())
        .expect("u32 max inflight requests fits in usize on supported targets")
        .min(EFFECTIVE_BS_OUTBOUND_INFLIGHT_PER_PEER);

    let cap = BS_REQUEST_POOL_ENTRIES
        .saturating_mul(max_blocks_per_response)
        .saturating_add(
            usize::try_from(NEEDED_BLOCK_REFILL_LIMIT).expect("the refill batch fits usize"),
        );

    status_peers
        .saturating_mul(max_inflight_per_peer)
        .saturating_mul(max_blocks_per_response)
        .min(cap)
        .max(max_blocks_per_response)
}

pub(super) fn tolerated_bytes(reserved_bytes: u64, tolerance_percent: u32) -> u64 {
    reserved_bytes.saturating_mul(u64::from(tolerance_percent.max(100))) / 100
}

#[cfg(test)]
mod refill_target_tests {
    use super::*;

    /// Admit `count` peers, each with a status that advertises `[low, high]`.
    fn registry_with_status_peers(
        config: &ZakuraBlockSyncConfig,
        count: u16,
        low: u32,
        high: u32,
    ) -> PeerRegistry {
        let registry = PeerRegistry::new();
        for id in 0..count {
            let mut bytes = vec![0; 32];
            bytes[..2].copy_from_slice(&id.to_be_bytes());
            let peer = ZakuraPeerId::new(bytes).expect("32-byte test peer id is valid");
            let generation = registry
                .admit_session(
                    &peer,
                    ServicePeerDirection::Inbound,
                    config,
                    0,
                    Instant::now(),
                )
                .generation();
            registry.upsert_status(
                &peer,
                generation,
                BlockSyncStatus {
                    servable_low: block::Height(low),
                    servable_high: block::Height(high),
                    ..BlockSyncStatus::default()
                },
            );
        }
        registry
    }

    /// One refill batch in heights.
    fn refill_batch() -> usize {
        usize::try_from(NEEDED_BLOCK_REFILL_LIMIT).unwrap()
    }

    /// The default config's cap: a full pool of one-block requests plus one batch.
    fn default_cap() -> usize {
        BS_REQUEST_POOL_ENTRIES + refill_batch()
    }

    /// Status-only peers count toward the target but can't push it past the cap.
    #[test]
    fn status_only_peers_cannot_grow_the_refill_target_past_the_cap() {
        let config = ZakuraBlockSyncConfig::default();
        // The default inbound limit's worth of peers whose statuses advertise only
        // genesis, so none of them can serve a far-behind node's missing work.
        let registry = registry_with_status_peers(&config, 256, 0, 0);
        assert_eq!(registry.peers_with_status(), 256);

        // Before the cap this was 256 * 32,000 = 8,192,000 queued heights.
        assert_eq!(refill_low_water_target(&registry, &config), default_cap());
    }

    /// Useful suppliers still grow the target until it covers the whole pool.
    #[test]
    fn useful_suppliers_still_fill_the_refill_target_up_to_the_cap() {
        // One default supplier keeps its full window, as on main, and a second
        // one reaches the cap.
        let config = ZakuraBlockSyncConfig::default();
        let one = registry_with_status_peers(&config, 1, 0, 3_000_000);
        assert_eq!(
            refill_low_water_target(&one, &config),
            usize::try_from(DEFAULT_BS_MAX_INFLIGHT).unwrap()
        );
        let two = registry_with_status_peers(&config, 2, 0, 3_000_000);
        assert_eq!(refill_low_water_target(&two, &config), default_cap());

        // Small per-peer windows still add up until the cap is reached.
        let config = ZakuraBlockSyncConfig {
            max_inflight_requests: 64,
            ..ZakuraBlockSyncConfig::default()
        };
        let some = registry_with_status_peers(&config, 512, 0, 3_000_000);
        assert_eq!(
            refill_low_water_target(&some, &config),
            BS_REQUEST_POOL_ENTRIES
        );
        let enough = registry_with_status_peers(&config, 600, 0, 3_000_000);
        assert_eq!(refill_low_water_target(&enough, &config), default_cap());
    }

    /// With every pool entry outstanding, refill becomes due as soon as pending
    /// work drops below one batch, not only once it has run out.
    #[test]
    fn a_full_request_pool_still_refills_before_pending_work_runs_out() {
        let config = ZakuraBlockSyncConfig::default();
        let registry = registry_with_status_peers(&config, 12, 0, 3_000_000);
        let target = refill_low_water_target(&registry, &config);

        let outstanding = BS_REQUEST_POOL_ENTRIES;
        let pending = refill_batch() - 1;
        assert!(
            outstanding + pending < target,
            "a full pool with less than a batch pending must still refill"
        );
    }
}

use zakura_node_services::block_memory::DecodedBlockPool;
use zakura_rt::sync::{atomic::AtomicU64, Mutex};

use crate::zakura::memory::{Consumer, MemoryPool, OperatorCap};

use super::{
    admission::min_rate_transfer_time,
    bbr::{rounded_usize, BbrState},
    config::*,
    request::*,
    work_queue::WorkQueue,
    *,
};
use crate::zakura::{ServicePeerDirection, ServicePeerSnapshot, ZakuraBlockSyncCandidateState};
use std::num::NonZeroU64;

mod outstanding;

pub(super) use outstanding::OutstandingRequests;
pub use outstanding::RequestKey;
#[cfg(any(test, zakura_sim))]
pub use outstanding::{RequestOwnership, RequestedHeight};

/// Hard ceiling on outbound block-range requests kept in flight to one peer.
///
/// A safety bound only; the binding per-peer concurrency is the peer's advertised
/// `max_inflight_requests` (config `max_inflight_requests`, clamped to
/// [`MAX_BS_INFLIGHT_REQUESTS`]).
// `MAX_BS_INFLIGHT_REQUESTS` is a `u32`, which fits in `usize` on supported targets.
pub(super) const EFFECTIVE_BS_OUTBOUND_INFLIGHT_PER_PEER: usize = MAX_BS_INFLIGHT_REQUESTS as usize;

/// Cached chain frontiers used by the block-sync reactor.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct BlockSyncFrontiers {
    /// Shared finalized height supplied by state.
    pub finalized_height: block::Height,
    /// Highest verified block-body height supplied by state.
    pub verified_block_tip: block::Height,
    /// Hash of [`verified_block_tip`](Self::verified_block_tip).
    pub verified_block_hash: block::Hash,
}

/// Failed body-missing metadata query returned through the private driver channel.
#[derive(Copy, Clone, Debug)]
pub(super) struct NeededBlocksQueryFailure {
    pub(super) query_id: NonZeroU64,
    pub(super) scope: zakura_header_chain::BodyWorkAuthority,
}

/// Block sync's leases from the node-wide memory pool (`02 §3–5`).
///
/// Requests above the commit window, and the bodies that answer them, lease
/// from `Consumer::BlockSync`. Commit-window requests lease from the reserved
/// `Consumer::Consensus`. GetBlocks output leases from serving's per-peer pool.
#[derive(Clone, Debug)]
pub struct BlockSyncMemory {
    pub(super) pool: MemoryPool,
    /// An optional ceiling that lowers the derived look-ahead cap.
    pub(super) look_ahead_cap: Option<u64>,
    /// Whether an operator set `Consumer::BlockSync`'s cap. The plan sizes
    /// the pool with that cap, and the sequencer keeps it rather than
    /// sizing the cap from throughput (`02 §8`).
    pub(super) operator_capped: bool,
}

impl BlockSyncMemory {
    /// Block sync's memory from the node's `pool`.
    pub fn new(pool: MemoryPool, look_ahead_cap: Option<u64>) -> Self {
        Self {
            pool,
            look_ahead_cap,
            operator_capped: false,
        }
    }

    /// This memory under the operator caps of the plan that built its pool.
    /// An operator cap on `Consumer::BlockSync` holds for the node's life.
    pub fn with_operator_caps(mut self, caps: &[OperatorCap]) -> Self {
        self.operator_capped = caps.iter().any(|cap| cap.consumer == Consumer::BlockSync);
        self
    }

    /// Block sync's memory on the plan a default Mainnet node sizes at
    /// `budget_b`, built by the plan and pool constructors the node uses.
    #[cfg(any(test, zakura_sim, feature = "zakura-testkit"))]
    pub fn for_default_node(budget_b: u64) -> Self {
        let config = crate::Config::default();
        let plan = crate::zakura::memory::MemoryPlan::size(budget_b, &config, &config.network)
            .expect("a default node's plan fits the test budget");
        Self::new(plan.build_pool(), None).with_operator_caps(&plan.operator_caps)
    }

    /// Block sync's memory on a pool that reserves `consensus` bytes and caps
    /// block sync at `block_sync` bytes, for tests and fuzzers that bound
    /// block sync's leases. `observer` sees the pool's lease events.
    #[cfg(any(test, zakura_sim))]
    pub fn with_block_bytes(
        consensus: u64,
        block_sync: u64,
        observer: Option<std::sync::Arc<dyn crate::zakura::memory::PoolObserver>>,
    ) -> Self {
        use crate::zakura::memory::{Consumer, ConsumerSpec, PoolConfig};
        let config = PoolConfig::new(consensus.saturating_add(block_sync.saturating_mul(2)), 0)
            .with_consumer(Consumer::Consensus, ConsumerSpec::reserved(consensus))
            .with_consumer(Consumer::BlockSync, ConsumerSpec::bulk(0, block_sync, 1))
            .with_consumer(Consumer::Serving, ConsumerSpec::bulk(0, block_sync, 1))
            .with_serving_per_peer_cap(block_sync);
        Self::new(MemoryPool::new(config).with_observer(observer), None)
    }

    /// Block sync's memory on a 16 GiB default node's plan, for tests.
    #[cfg(any(test, zakura_sim, feature = "zakura-testkit"))]
    pub fn for_tests() -> Self {
        Self::for_default_node(16 << 30)
    }
}

/// Startup inputs for the dependency-neutral block-sync reactor.
#[derive(Clone, Debug)]
pub struct BlockSyncStartup {
    pub(super) body_retention: Option<BodyRetention>,
    pub(super) range_source: Arc<dyn BlockRangeSource>,
    /// Cached state frontiers at startup.
    pub frontiers: BlockSyncFrontiers,
    /// Durable best header tip at startup.
    pub best_header_tip: (block::Height, block::Hash),
    /// Header-sync best-tip watch used as the moving body-download target.
    pub header_tip: Option<watch::Receiver<(block::Height, block::Hash)>>,
    /// Atomic durable header-engine views used to own body work.
    pub committed_views:
        Option<watch::Receiver<Option<zakura_header_chain::CommittedHeaderChainView>>>,
    /// Local stream-6 configuration.
    pub config: ZakuraBlockSyncConfig,
    /// Shared native decoded retention through the last driver or backend holder.
    pub decoded_pool: DecodedBlockPool,
    /// Shared shutdown signal owned by the embedding endpoint or test harness.
    pub shutdown: CancellationToken,
    /// Enables query actions for state-backed metadata.
    pub state_queries_enabled: bool,
    /// JSONL trace emitter for block-sync scheduling, download, and commit rows.
    pub trace: ZakuraTrace,
    /// The verifier's last checkpoint height. When set, the submission window
    /// above it is capped at `BS_MAX_DECODED_SUBMISSION_WINDOW_BYTES` of
    /// decoded blocks. `None` keeps the count-only window.
    pub max_checkpoint_height: Option<block::Height>,
    /// Where the commit window ends above the verified tip.
    /// [`Self::with_checkpoints`] sets it from the same checkpoint list as
    /// `max_checkpoint_height`.
    pub commit_window: super::admission::CommitWindow,
    /// Optional shared body-claim set owned with BPv1.
    /// Native block sync skips any hash with an unexpired claim and re-queries
    /// when a claim releases with `Fallback` or expires.
    pub body_claims: Option<zakura_node_services::body_claims::SharedBodyClaims>,
    /// Block sync's leases from the node-wide memory pool.
    pub memory: BlockSyncMemory,
    /// Receives block sync's events in test and simulator builds.
    #[cfg(any(test, zakura_sim))]
    pub observer: super::block_sync_observe::ObserverSlot,
}

impl BlockSyncStartup {
    /// Build block-sync startup config from durable/frontier facts.
    ///
    /// This assumes archive storage unless [`Self::with_retention`] is supplied.
    pub fn new(
        frontiers: BlockSyncFrontiers,
        best_header_tip: (block::Height, block::Hash),
        header_tip: watch::Receiver<(block::Height, block::Hash)>,
        decoded_pool: DecodedBlockPool,
        config: ZakuraBlockSyncConfig,
        memory: BlockSyncMemory,
    ) -> Self {
        Self {
            body_retention: None,
            decoded_pool,
            range_source: Arc::new(super::source::EmptyBlockRangeSource),
            frontiers,
            best_header_tip,
            header_tip: Some(header_tip),
            committed_views: None,
            config,
            shutdown: CancellationToken::new(),
            state_queries_enabled: true,
            trace: ZakuraTrace::noop(),
            max_checkpoint_height: None,
            commit_window: Default::default(),
            body_claims: None,
            memory,
            #[cfg(any(test, zakura_sim))]
            observer: Default::default(),
        }
    }

    /// Build production block sync from the sole committed frontier publisher.
    ///
    /// Pruned storage must also supply [`Self::with_retention`].
    pub fn new_with_committed_views(
        frontiers: BlockSyncFrontiers,
        best_header_tip: (block::Height, block::Hash),
        committed_views: watch::Receiver<Option<zakura_header_chain::CommittedHeaderChainView>>,
        decoded_pool: DecodedBlockPool,
        config: ZakuraBlockSyncConfig,
        memory: BlockSyncMemory,
    ) -> Self {
        Self {
            body_retention: None,
            decoded_pool,
            range_source: Arc::new(super::source::EmptyBlockRangeSource),
            frontiers,
            best_header_tip,
            header_tip: None,
            committed_views: Some(committed_views),
            config,
            shutdown: CancellationToken::new(),
            state_queries_enabled: true,
            trace: ZakuraTrace::noop(),
            max_checkpoint_height: None,
            commit_window: Default::default(),
            body_claims: None,
            memory,
            #[cfg(any(test, zakura_sim))]
            observer: Default::default(),
        }
    }

    /// Attach a shared [`zakura_node_services::body_claims::SharedBodyClaims`] set
    /// so native block sync skips BPv1-claimed bodies until fallback release or expiry.
    pub fn with_body_claims(
        mut self,
        body_claims: zakura_node_services::body_claims::SharedBodyClaims,
    ) -> Self {
        self.body_claims = Some(body_claims);
        self
    }

    /// Attach the storage-owned retained-body floor and the network's genesis hash.
    ///
    /// The floor must be initialized from disk and updated after pruning commits,
    /// before publishing the corresponding verified tip. Genesis remains servable
    /// separately when checkpoint retention is ahead of that tip.
    pub fn with_retention(
        mut self,
        retained_height: watch::Receiver<block::Height>,
        genesis_hash: block::Hash,
    ) -> Self {
        self.body_retention = Some(BodyRetention {
            retained_height,
            genesis_hash,
        });
        self
    }

    /// Verify with `checkpoints`. The submission window's decoded cap applies
    /// above the last listed checkpoint. The commit window ends at the next
    /// listed checkpoint above the verified tip, or
    /// `SEMANTIC_COMMIT_WINDOW_BLOCKS` above the tip past the last one.
    pub fn with_checkpoints(
        mut self,
        checkpoints: Arc<zakura_chain::parameters::checkpoint::list::CheckpointList>,
    ) -> Self {
        self.max_checkpoint_height = Some(checkpoints.max_height());
        self.commit_window = super::admission::CommitWindow::new(checkpoints);
        self
    }

    /// Serve GetBlocks from `source`. Without one, every request ends with
    /// `RangeUnavailable`.
    pub fn with_range_source(mut self, source: Arc<dyn BlockRangeSource>) -> Self {
        self.range_source = source;
        self
    }

    pub(super) fn inert(
        config: ZakuraBlockSyncConfig,
        memory: BlockSyncMemory,
    ) -> Result<Self, BlockSyncStartError> {
        let decoded_pool = config
            .decoded_block_pool(0)
            .map_err(BlockSyncStartError::InvalidConfig)?;
        Ok(Self {
            body_retention: None,
            decoded_pool,
            range_source: Arc::new(super::source::EmptyBlockRangeSource),
            frontiers: BlockSyncFrontiers {
                finalized_height: block::Height::MIN,
                verified_block_tip: block::Height::MIN,
                verified_block_hash: block::Hash([0; 32]),
            },
            best_header_tip: (block::Height::MIN, block::Hash([0; 32])),
            header_tip: None,
            committed_views: None,
            config,
            shutdown: CancellationToken::new(),
            state_queries_enabled: false,
            trace: ZakuraTrace::noop(),
            max_checkpoint_height: None,
            commit_window: Default::default(),
            body_claims: None,
            memory,
            #[cfg(any(test, zakura_sim))]
            observer: Default::default(),
        })
    }
}

#[derive(Clone, Debug)]
pub(super) struct BodyRetention {
    pub(super) retained_height: watch::Receiver<block::Height>,
    pub(super) genesis_hash: block::Hash,
}

impl BodyRetention {
    pub(super) fn apply(&self, mut status: BlockSyncStatus) -> BlockSyncStatus {
        let retained_height = *self.retained_height.borrow();
        if retained_height > status.servable_high {
            status.servable_low = block::Height::MIN;
            status.servable_high = block::Height::MIN;
            status.tip_hash = self.genesis_hash;
        } else {
            status.servable_low = retained_height;
        }
        status
    }
}

/// Cheap cloneable handle used by services and drivers to inform block sync.
///
/// per-peer routines carries the shared per-peer download primitives here too, so
/// `service::add_peer` (the pipe-routine spawn point) can wire each per-peer
/// pipe-routine with the same `WorkQueue`/`ByteBudget`/`PeerRegistry`/Sequencer/
/// action/routine-to-reactor channels the reactor created.
#[derive(Clone, Debug)]
pub struct BlockSyncHandle {
    pub(super) accounting: crate::zakura::transport::BudgetReader,
    pub(super) events: mpsc::Sender<BlockSyncEvent>,
    pub(super) lifecycle: mpsc::UnboundedSender<BlockSyncEvent>,
    pub(super) needed_query_failures: mpsc::UnboundedSender<NeededBlocksQueryFailure>,
    pub(super) peers: watch::Receiver<ServicePeerSnapshot>,
    pub(super) status: watch::Receiver<BlockSyncStatus>,
    pub(super) candidates: watch::Receiver<ZakuraBlockSyncCandidateState>,
    /// Shared primitives every per-peer pipe-routine is wired with at spawn
    /// (`service::add_peer`). `None` for the inert/handle-less test constructors
    /// that never spawn routines.
    pub(super) routine_wiring: Option<RoutineWiring>,
}

/// What a detached [`BlockSyncHandle`] sends, for a test that stands in for
/// the reactor. Control events and query failures arrive on separate
/// channels, as they do at the reactor.
#[cfg(any(test, zakura_sim, feature = "zakura-testkit"))]
#[derive(Debug)]
pub struct DetachedHandleEvents {
    accounting: ByteBudget,
    lifecycle: mpsc::UnboundedReceiver<BlockSyncEvent>,
    needed_query_failures: mpsc::UnboundedReceiver<NeededBlocksQueryFailure>,
    // Held so the handle's bounded queue and watches stay open.
    _events: mpsc::Receiver<BlockSyncEvent>,
    _peers: watch::Sender<ServicePeerSnapshot>,
    _status: watch::Sender<BlockSyncStatus>,
    _candidates: watch::Sender<ZakuraBlockSyncCandidateState>,
}

#[cfg(any(test, zakura_sim, feature = "zakura-testkit"))]
impl DetachedHandleEvents {
    /// Inject a local accounting failure through the real budget closure signal.
    pub fn fail_accounting(&self) {
        self.accounting
            .close(crate::zakura::transport::BudgetClosure::Funding {
                logical: 1,
                funded: 0,
            });
    }

    /// The next control event sent with [`BlockSyncHandle::send_control`],
    /// if one is waiting.
    pub fn try_next_control(&mut self) -> Option<BlockSyncEvent> {
        self.lifecycle.try_recv().ok()
    }

    /// The next needed-blocks query failure, with its query and scope, if
    /// one is waiting.
    pub fn try_next_query_failure(
        &mut self,
    ) -> Option<(NonZeroU64, zakura_header_chain::BodyWorkAuthority)> {
        self.needed_query_failures
            .try_recv()
            .ok()
            .map(|failure| (failure.query_id, failure.scope))
    }
}

#[cfg(any(test, zakura_sim, feature = "zakura-testkit"))]
impl BlockSyncHandle {
    /// A handle with no reactor behind it, and the receiver of what it
    /// sends. Peers added through it get no routines.
    pub fn detached() -> (Self, DetachedHandleEvents) {
        let config = ZakuraBlockSyncConfig::default();
        let (events, events_rx) = mpsc::channel(config.peer_limits.inbound_queue_depth.max(1));
        let (lifecycle, lifecycle_rx) = mpsc::unbounded_channel();
        let (needed_query_failures, needed_query_failures_rx) = mpsc::unbounded_channel();
        let (peers_tx, peers) = watch::channel(ServicePeerSnapshot::new(0, 0, config.peer_limits));
        let (status_tx, status) = watch::channel(config.initial_status());
        let (candidates_tx, candidates) = watch::channel(ZakuraBlockSyncCandidateState::default());
        let accounting = ByteBudget::new(config.inflight_block_bytes());
        let handle = BlockSyncHandle {
            accounting: accounting.reader(),
            events,
            lifecycle,
            needed_query_failures,
            peers,
            status,
            candidates,
            routine_wiring: None,
        };
        let receiver = DetachedHandleEvents {
            accounting,
            lifecycle: lifecycle_rx,
            needed_query_failures: needed_query_failures_rx,
            _events: events_rx,
            _peers: peers_tx,
            _status: status_tx,
            _candidates: candidates_tx,
        };
        (handle, receiver)
    }
}

/// The shared download primitives a per-peer pipe-routine is constructed with.
/// Created once in `spawn_block_sync_reactor` and threaded through the handle to
/// `service::add_peer`.
#[derive(Clone, Debug)]
pub(super) struct RoutineWiring {
    pub(super) decoded_pool: DecodedBlockPool,
    pub(super) request_pool: crate::zakura::regulation::ReservationPool,
    pub(super) serving: Arc<super::regulated::session::Serving>,
    pub(super) config: ZakuraBlockSyncConfig,
    pub(super) work: Arc<WorkQueue>,
    pub(super) registry: Arc<super::peer_registry::PeerRegistry>,
    pub(super) received_throughput: Arc<Mutex<ThroughputMeter>>,
    pub(super) sequencer_input: mpsc::Sender<super::sequencer_task::SequencedBody>,
    pub(super) sequencer_input_bytes: Arc<AtomicU64>,
    pub(super) sequencer_input_decoded_attributed_memory_bytes: Arc<AtomicU64>,
    #[cfg(test)]
    pub(super) actions: mpsc::Sender<BlockSyncAction>,
    pub(super) routine_to_reactor: mpsc::Sender<super::events::RoutineToReactor>,
    pub(super) view: watch::Receiver<super::sequencer_task::SequencerView>,
    pub(super) trace: ZakuraTrace,
    #[cfg(any(test, zakura_sim))]
    pub(super) observer: super::block_sync_observe::ObserverSlot,
}

impl BlockSyncHandle {
    /// Wait for request or decoded-retention accounting to close admission.
    /// The driver must not replace capacity while old owners retain resources.
    pub async fn accounting_closed(&self) {
        let Some(wiring) = self.routine_wiring.as_ref() else {
            return self.accounting.closed().await;
        };
        zakura_rt::select! {
            () = self.accounting.closed() => {},
            () = wiring.decoded_pool.closed() => {},
        }
    }

    /// Whether an accounting failure has closed request or decoded admission.
    pub fn is_accounting_closed(&self) -> bool {
        self.accounting.is_closed()
            || self
                .routine_wiring
                .as_ref()
                .is_some_and(|wiring| wiring.decoded_pool.is_closed())
    }

    /// Send a fact/event to the block-sync reactor.
    pub async fn send(
        &self,
        event: BlockSyncEvent,
    ) -> Result<(), mpsc::error::SendError<BlockSyncEvent>> {
        self.events.send(event).await
    }

    /// Try to send a fact/event without awaiting.
    pub fn try_send(
        &self,
        event: BlockSyncEvent,
    ) -> Result<(), mpsc::error::TrySendError<BlockSyncEvent>> {
        self.events.try_send(event)
    }

    /// Send a control-plane event without sharing the bounded wire-event queue.
    pub fn send_control(
        &self,
        event: BlockSyncEvent,
    ) -> Result<(), mpsc::error::SendError<BlockSyncEvent>> {
        self.lifecycle
            .send(event)
            .map_err(|error| mpsc::error::SendError(error.0))
    }

    /// Report one failed body-missing metadata query to the reactor.
    pub fn send_needed_blocks_query_failure(
        &self,
        query_id: NonZeroU64,
        scope: zakura_header_chain::BodyWorkAuthority,
    ) -> Result<(), mpsc::error::SendError<()>> {
        self.needed_query_failures
            .send(NeededBlocksQueryFailure { query_id, scope })
            .map_err(|_| mpsc::error::SendError(()))
    }

    /// Request a fresh body-availability episode for one exact persistent alarm.
    pub fn retry_body_availability(
        &self,
        hash: block::Hash,
    ) -> Result<(), mpsc::error::SendError<BlockSyncEvent>> {
        self.send_control(BlockSyncEvent::RetryBodyAvailability { hash })
    }

    /// Send a peer lifecycle event without sharing the bounded wire-event queue.
    pub fn send_lifecycle(
        &self,
        event: BlockSyncEvent,
    ) -> Result<(), mpsc::error::SendError<BlockSyncEvent>> {
        self.send_control(event)
    }

    /// Return the currently cached peer slot snapshot.
    pub fn peer_snapshot(&self) -> ServicePeerSnapshot {
        *self.peers.borrow()
    }

    /// Subscribe to block-sync peer slot snapshots.
    pub fn subscribe_peer_snapshot(&self) -> watch::Receiver<ServicePeerSnapshot> {
        self.peers.clone()
    }

    /// Park `peer` for `cooldown`, exactly as the no-progress liveness deadline
    /// does when it evicts an unproductive block-sync peer.
    #[cfg(test)]
    pub(crate) fn park_peer_for_test(&self, peer: &ZakuraPeerId, cooldown: std::time::Duration) {
        let wiring = self
            .routine_wiring
            .as_ref()
            .expect("a handle from spawn_block_sync_reactor always carries routine wiring");
        wiring
            .registry
            .park_peer_until(peer, Instant::now() + cooldown);
    }

    /// Park this connection's session exactly as its no-progress routine does.
    #[cfg(test)]
    pub(crate) fn park_session_for_test(
        &self,
        peer: &ZakuraPeerId,
        conn_id: crate::zakura::ZakuraConnId,
        cooldown: std::time::Duration,
    ) {
        let wiring = self
            .routine_wiring
            .as_ref()
            .expect("a handle from spawn_block_sync_reactor always carries routine wiring");
        wiring
            .registry
            .park_session_for_test(peer, conn_id, Instant::now() + cooldown);
    }

    /// Return the reactor's current local serving status, independent of peer delivery.
    pub fn local_status(&self) -> BlockSyncStatus {
        *self.status.borrow()
    }

    /// Subscribe to block-sync candidate-selection hints.
    pub fn subscribe_candidate_state(&self) -> watch::Receiver<ZakuraBlockSyncCandidateState> {
        self.candidates.clone()
    }

    /// Return the currently cached block-sync candidate-selection hints.
    pub fn candidate_state(&self) -> ZakuraBlockSyncCandidateState {
        self.candidates.borrow().clone()
    }
}

/// The reactor's peer sessions and its handles to the shared download owners.
/// The reactor's logical state lives in its `ReactorState`.
#[derive(Debug)]
pub(super) struct BlockSyncState {
    /// Thin per-peer handles the reactor keeps for demux/serving/admission. The
    /// per-peer *download* state moved into the spawned [`PeerRoutine`](super::peer_routine)
    /// (per-peer routines); the cross-peer facts the reactor/producer need live in the
    /// [`PeerRegistry`](super::peer_registry).
    pub(super) peers: HashMap<ZakuraPeerId, PeerBlockState>,
    pub(super) parked_peers: HashSet<ZakuraPeerId>,
    /// Sorted set of needed download heights. Replaces the central
    /// `BlockRangeScheduler`: the per-peer issuance path pulls work in its own
    /// servable range, dedup/covered are `in_flight`, and the floor is GC only.
    /// `Arc` so the state stays cheaply `Clone` and the queue is shared with the
    /// Sequencer task and the per-peer routines.
    pub(super) work_queue: Arc<WorkQueue>,
    /// Throughput of bodies received off the wire (the download rate). Shared
    /// with the per-peer routines (they `record` on receipt); the reactor samples
    /// it each trace tick. Compared against the Sequencer task's committed
    /// throughput it separates a download-limited sync from a commit-limited one.
    pub(super) received_throughput: Arc<Mutex<ThroughputMeter>>,
}

impl BlockSyncState {
    pub(super) fn new(startup: &BlockSyncStartup) -> Self {
        // The budget is the request owners' settlement ledger (03 §4). The
        // pool bounds the bytes, so the ledger has no limit of its own.
        let budget = ByteBudget::new(u64::MAX);
        #[cfg(any(test, zakura_sim))]
        let budget = budget.with_observer(startup.observer.budget_observer());
        let work_queue = WorkQueue::new(
            startup.frontiers.verified_block_tip,
            budget,
            startup.memory.pool.clone(),
        )
        .with_owner_cap(startup.config.owner_reservation_cap())
        .with_body_claims(startup.body_claims.clone());
        #[cfg(any(test, zakura_sim))]
        let work_queue = work_queue.with_observer(startup.observer.clone());
        let work_queue = Arc::new(work_queue);
        Self {
            peers: HashMap::new(),
            parked_peers: HashSet::new(),
            work_queue,
            received_throughput: Arc::new(Mutex::new(ThroughputMeter::new(Instant::now()))),
        }
    }

    pub(super) fn peer_snapshot(&self, limits: ServicePeerLimits) -> ServicePeerSnapshot {
        let inbound = self
            .peers
            .values()
            .filter(|peer| peer.direction == ServicePeerDirection::Inbound)
            .count();
        let outbound = self
            .peers
            .values()
            .filter(|peer| peer.direction == ServicePeerDirection::Outbound)
            .count();
        ServicePeerSnapshot::new(inbound, outbound, limits)
    }
}

/// Carved out of `PeerBlockState` so the window math stays unit-testable
/// while the per-peer download state moves into the spawned
/// [`PeerRoutine`](super::peer_routine) (per-peer routines). The routine embeds one of these.
#[derive(Clone, Debug)]
pub(super) struct DownloadWindow {
    pub(super) max_inflight_requests: u32,
    pub(super) outstanding: OutstandingRequests,
    /// Per-peer BBR-lite estimators + cwnd — the sole congestion controller. Under
    /// [`CwndUnit::Bytes`] the cwnd is itself a byte budget sourced from header size
    /// hints (no fixed per-request byte weight), so there is no `nominal_request_bytes`.
    bbr: BbrState,
    /// Whether the cwnd budgets outstanding work in request slots or reserved bytes.
    cwnd_unit: CwndUnit,
    /// Request-count cap used while byte-cwnd has no fresh BDP sample.
    pub(super) startup_request_cap: usize,
    /// The episode's start plus its fixed allowance. The liveness deadline adds
    /// the transfer time of the next owed body, so returned and completed
    /// ranges stop counting at once. See [`Self::block_liveness_deadline`].
    pub(super) liveness_base_deadline: Option<Instant>,
    /// The congestion grace the current no-progress episode spent, if any.
    /// Block progress and disarm start a new episode.
    liveness_grace: Option<Duration>,
    /// Last time this peer was sent a block-body request.
    pub(super) last_request_at: Option<Instant>,
    /// Last time this peer sent an accepted full block body.
    pub(super) last_block_at: Option<Instant>,
    /// Consecutive `GetBlocks` requests sent since the last accepted full block body.
    pub(super) requests_without_block_progress: u32,
    /// Maximum no-progress requests this peer may receive in its current proof state.
    max_requests_without_block_progress: u32,
    /// Maximum no-progress requests this peer may receive before its first accepted body.
    initial_block_probe_requests: u32,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(super) enum LivenessOutcome {
    Ok,
    Disarm,
    Park,
}

impl DownloadWindow {
    pub(super) fn new(config: &ZakuraBlockSyncConfig) -> Self {
        Self {
            max_inflight_requests: config.advertised_max_inflight_requests(),
            outstanding: OutstandingRequests::default(),
            bbr: BbrState::new(config),
            cwnd_unit: config.bbr_cwnd_unit,
            startup_request_cap: usize::try_from(config.initial_inflight_requests)
                .unwrap_or(usize::MAX)
                .max(1),
            liveness_base_deadline: None,
            liveness_grace: None,
            last_request_at: None,
            last_block_at: None,
            requests_without_block_progress: 0,
            max_requests_without_block_progress: config.max_requests_without_block_progress,
            initial_block_probe_requests: config.initial_block_probe_requests,
        }
    }

    pub(super) fn delivery_snapshot(&self, now: Instant) -> DeliverySnapshot {
        self.bbr.delivery_snapshot(now)
    }

    /// Record a completed request into the BBR estimators (RTprop / BtlBw / delivered)
    /// and advance the ProbeRtt phase machine. `delivered_bytes` is the request's total
    /// delivered body bytes — under the single-block-per-request invariant
    /// (`BS_BLOCKS_PER_RESPONSE = 1`) this is the completing body's
    /// `serialized_bytes`. Call after removing the completed request from `outstanding`,
    /// so the in-flight measure reflects the post-completion queue depth.
    pub(super) fn record_delivery(
        &mut self,
        now: Instant,
        elapsed: Duration,
        blocks: u32,
        delivered_bytes: u64,
        snapshot: DeliverySnapshot,
    ) {
        // The ProbeRtt drain check compares this against `min_cwnd`, so the in-flight
        // measure MUST be in the cwnd's unit: request count under `Blocks`, reserved
        // body bytes under `Bytes`. Passing the raw request count under `Bytes` made the
        // drain check (`count <= min_cwnd_bytes`) trivially true, so the hold timer
        // started before the byte queue had actually drained and the RTprop sample could
        // still be contended.
        let inflight = match self.cwnd_unit {
            // `outstanding.len()` (a `usize` request count) widens to `u64` losslessly.
            CwndUnit::Blocks => self.outstanding.len() as u64,
            CwndUnit::Bytes => self.outstanding_reserved_bytes(),
        };
        self.bbr
            .record_delivery(now, elapsed, blocks, delivered_bytes, inflight, snapshot);
    }

    /// The effective BBR cwnd as a **request count**, for diagnostics that compare
    /// against the request-count hard cap (the periodic slot trace, cross-peer floor
    /// bias). Under `Blocks` this is the cwnd directly; under `Bytes` it is the byte
    /// cwnd divided by a representative body size, so it reads as "requests this peer's
    /// byte window admits". The byte cwnd itself is available via
    /// [`bbr_effective_cwnd_bytes`](Self::bbr_effective_cwnd_bytes).
    pub(super) fn bbr_effective_cwnd(&self) -> usize {
        match self.cwnd_unit {
            CwndUnit::Blocks => self.bbr.effective_cwnd(),
            CwndUnit::Bytes => {
                let cwnd_bytes = self.bbr.effective_cwnd() as u64;
                let rep = self.representative_body_bytes();
                usize::try_from((cwnd_bytes / rep.max(1)).max(1)).unwrap_or(usize::MAX)
            }
        }
    }

    /// The effective byte cwnd under `Bytes` (`None` under `Blocks`), for tracing.
    pub(super) fn bbr_effective_cwnd_bytes(&self) -> Option<u64> {
        matches!(self.cwnd_unit, CwndUnit::Bytes).then(|| self.bbr.effective_cwnd() as u64)
    }

    /// A representative body size in bytes for converting a byte cwnd into a request
    /// count: the mean reserved bytes across in-flight requests, falling back to the
    /// per-block worst case when nothing is outstanding. Used only for diagnostics and
    /// the floor-bypass byte bonus, never for admission.
    fn representative_body_bytes(&self) -> u64 {
        let outstanding = self.outstanding.len() as u64;
        if outstanding == 0 {
            return block::MAX_BLOCK_BYTES;
        }
        (self.outstanding_reserved_bytes() / outstanding).max(1)
    }

    /// Current RTprop estimate in ms (windowed min as of `now`), for tracing and
    /// floor-server preference. Filtering by `now` reports `None` (worst floor server)
    /// once a deteriorating peer's only fast samples age past the horizon, rather than a
    /// stale-low RTprop.
    pub(super) fn bbr_rtprop_ms(&self, now: Instant) -> Option<u64> {
        self.bbr.rtprop_ms(now)
    }

    /// The current BtlBw estimate in milli-blocks/sec (blocks/sec × 1000), for tracing.
    /// `None` under `Bytes`, where [`bbr_btlbw_bytes_per_sec`](Self::bbr_btlbw_bytes_per_sec)
    /// is the meaningful rate.
    pub(super) fn bbr_btlbw_milliblocks(&self, now: Instant) -> Option<u64> {
        matches!(self.cwnd_unit, CwndUnit::Blocks)
            .then(|| self.bbr.btlbw_milliblocks_per_sec(now))
            .flatten()
    }

    /// Current BtlBw estimate in bytes/sec under `Bytes` (`None` under `Blocks`), as of
    /// `now`. Filtering by `now` keeps a stale-high rate from tightening the above-floor
    /// request deadline after the peer has stopped delivering.
    pub(super) fn bbr_btlbw_bytes_per_sec(&self, now: Instant) -> Option<u64> {
        if !matches!(self.cwnd_unit, CwndUnit::Bytes) {
            return None;
        }
        self.bbr
            .btlbw_units_per_sec(now)
            // A non-negative finite bytes/sec rate rounds into u64 for any real link.
            .map(|rate| rate.round() as u64)
    }

    /// Bytes reserved across this peer's in-flight requests, for tracing the byte window
    /// occupancy.
    pub(super) fn bbr_inflight_bytes(&self) -> u64 {
        self.outstanding_reserved_bytes()
    }

    /// Total delivered through this peer's completed requests, for tracing — blocks
    /// under `Blocks`, bytes under `Bytes`.
    pub(super) fn bbr_delivered(&self) -> u64 {
        self.bbr.delivered()
    }

    /// The current BBR phase as a numeric code (0 = ProbeBw, 1 = ProbeRtt), for tracing.
    pub(super) fn bbr_phase_code(&self) -> u64 {
        self.bbr.phase_code()
    }

    /// The smoothed request round-trip in milliseconds the delay-gradient tracks.
    pub(super) fn bbr_smoothed_elapsed_ms(&self) -> Option<u64> {
        self.bbr.smoothed_elapsed_ms()
    }

    /// The delay-gradient cwnd ceiling in blocks once it binds (`None` while unbounded).
    pub(super) fn bbr_delay_cap(&self) -> Option<u64> {
        self.bbr
            .delay_cap()
            .map(|cap| u64::try_from(cap).unwrap_or(u64::MAX))
    }

    /// This peer's reliability estimate (goodput fraction) in per-mille (0–1000), for
    /// tracing the cwnd discount applied to a request-dropping carrier.
    pub(super) fn bbr_reliability_permille(&self) -> u64 {
        self.bbr.reliability_permille()
    }

    #[cfg(test)]
    pub(super) fn available_slots(&self) -> usize {
        self.available_slots_at(Instant::now())
    }

    pub(super) fn available_slots_at(&self, now: Instant) -> usize {
        self.available_slots_with_bonus_at(0, now)
    }

    /// Available headroom allowing `bonus` extra in-flight requests beyond the BBR cwnd,
    /// still clamped to the peer's advertised hard cap. `bonus == 0` is the normal
    /// (above-floor) capacity used by [`Self::available_slots_at`]; a small positive `bonus` is
    /// the floor bypass — it lets the lowest missing height be fetched even when the
    /// peer is saturated at its cwnd, without ever exceeding the advertised inflight.
    ///
    /// The return value is non-zero exactly when there is room for at least one more
    /// request; callers use it as a gate, not an absolute count. Under
    /// [`CwndUnit::Bytes`] the cwnd is itself a byte budget (`BtlBw_bytes × RTprop ×
    /// gain`, from header size hints) compared against reserved body bytes, so a peer
    /// serving large bodies holds fewer in flight and a peer serving small bodies holds
    /// many — the in-flight *request* count falls out of `cwnd_bytes / body_size`. The
    /// controller is unit-agnostic; only this comparison differs — the seam that makes
    /// switching units a small change.
    pub(super) fn available_slots_with_bonus_at(&self, bonus: usize, now: Instant) -> usize {
        // BBR-lite is the sole congestion controller: cap in-flight at the BDP-derived
        // cwnd so a peer's queue stays at ~one BDP and head-of-line latency tracks
        // RTprop. The floor bypass adds `bonus` on top.
        let hard_cap = self.hard_outbound_capacity();
        match self.cwnd_unit {
            CwndUnit::Blocks => {
                let cwnd_slots = self
                    .bbr
                    .effective_cwnd()
                    .saturating_add(bonus)
                    .min(hard_cap);
                cwnd_slots.saturating_sub(self.outstanding.len())
            }
            CwndUnit::Bytes => {
                // The peer's advertised request-count cap still binds in byte mode: a peer
                // serving tiny bodies must never be issued more in-flight *requests* than it
                // advertised it will service, however much byte headroom the cwnd still
                // shows. Once the request count reaches the hard cap there is no slot,
                // regardless of bytes — mirroring the blocks-unit ceiling (review fix F2).
                let outstanding = self.outstanding.len();
                if outstanding >= hard_cap {
                    return 0;
                }
                if !self.bbr.has_fresh_bdp(now) {
                    let startup_cap = self.startup_request_cap.saturating_add(bonus).min(hard_cap);
                    if outstanding >= startup_cap {
                        return 0;
                    }
                }
                // The cwnd is already a byte budget. The floor bypass grants `bonus`
                // *representative* bodies of extra byte headroom — sized to the recent
                // per-request reservation, NOT the 2 MB worst case — so a starved floor
                // can still be fetched when the byte window is full without ballooning
                // the in-flight bytes far past the cwnd (which would defeat the byte
                // denomination's head-of-line bound). The take is still count-capped to
                // one block and passes the real `ByteBudget` reservation.
                let reserved = self.outstanding_reserved_bytes();
                let representative = self.representative_body_bytes();
                let bonus_bytes = (bonus as u64).saturating_mul(representative);
                let cwnd_bytes = (self.bbr.effective_cwnd() as u64).saturating_add(bonus_bytes);
                usize::try_from(cwnd_bytes.saturating_sub(reserved)).unwrap_or(usize::MAX)
            }
        }
    }

    /// Remaining cwnd **byte** headroom for a take under [`CwndUnit::Bytes`]: byte window
    /// (plus `bonus` representative bodies of floor-bypass headroom) less bytes already
    /// reserved in-flight. `None` under [`CwndUnit::Blocks`], where the window is a request
    /// count (via `available_slots_with_bonus` + per-request cap), not a byte ceiling.
    ///
    /// Used as the byte cap of the work-queue take, this makes the byte cwnd a real
    /// admission limit (outstanding reserved bytes ≤ window) rather than a nonzero gate, so
    /// a small window cannot issue a large multi-body request. The take always admits its
    /// first item for floor progress, so the only permitted overshoot is that single body.
    pub(super) fn cwnd_byte_headroom_at(&self, bonus: usize, now: Instant) -> Option<u64> {
        match self.cwnd_unit {
            CwndUnit::Blocks => None,
            // `available_slots_with_bonus` already returns the remaining byte headroom
            // (cwnd bytes + bonus bodies − reserved) under `Bytes`.
            CwndUnit::Bytes => Some(self.available_slots_with_bonus_at(bonus, now) as u64),
        }
    }

    #[cfg(test)]
    pub(super) fn available_slots_with_bonus(&self, bonus: usize) -> usize {
        self.available_slots_with_bonus_at(bonus, Instant::now())
    }

    #[cfg(test)]
    pub(super) fn cwnd_byte_headroom(&self, bonus: usize) -> Option<u64> {
        self.cwnd_byte_headroom_at(bonus, Instant::now())
    }

    /// Scale a base floor-bypass slot count by the peer's reliability discount, so the
    /// above-window bypass (slots granted *beyond* the cwnd to keep the lowest missing
    /// height moving through a saturated carrier) shrinks with the same signal that shrinks
    /// the window. A healthy peer (factor ≈ 1) keeps the full bypass; a sealed peer
    /// (factor → 0) gets none, so a wedged peer receives no requests of any kind.
    pub(super) fn scaled_floor_bonus(&self, base: usize) -> usize {
        // Shares the finite/non-negative rounding policy with `effective_cwnd` via
        // `rounded_usize`: the fallback `0` seals the bypass on a non-finite factor rather
        // than opening it (base ≥ 0 and factor ∈ [0, 1], so the fallback is defensive only).
        rounded_usize(base as f64 * self.bbr.reliability_factor(), 0)
    }

    #[cfg(test)]
    pub(super) fn reliability_factor(&self) -> f64 {
        self.bbr.reliability_factor()
    }

    /// Bytes reserved across this peer's in-flight requests (the per-request size
    /// estimates of heights not yet received).
    pub(super) fn outstanding_reserved_bytes(&self) -> u64 {
        self.outstanding.reserved_bytes()
    }

    /// Record `timed_out` requests that expired without a body. Applies the BBR cwnd dip
    /// once (one multiplicative, min-cwnd-bounded dip per batch) and ages the reliability
    /// EWMA once per timed-out request, so a chronically dropping peer keeps a suppressed
    /// cwnd (a smaller share of the work) rather than fully recovering on its next success.
    pub(super) fn record_timeout(&mut self, timed_out: usize) {
        self.bbr.dip_on_timeout();
        self.bbr.penalize_reliability(timed_out);
    }

    /// Age the reliability EWMA by **one** goodput failure for a short response (a
    /// `BlocksDone` terminator or `RangeUnavailable`) that left `missing > 0` heights
    /// unreceived. One failure *per request*, matching the per-request timeout charge
    /// ([`record_timeout`](Self::record_timeout)) and the per-request delivery credit
    /// ([`credit_late_delivery`](Self::credit_late_delivery)): the EWMA is a per-request
    /// goodput fraction, so charging one-per-missing-height would near-seal a peer for a
    /// single protocol-legal short answer to a multi-block request (our requests carry one
    /// block, so the two denominations coincide). Unlike a timeout this does *not* dip the
    /// cwnd — a short response is a goodput, not a latency/congestion, signal — but it must
    /// still count so a peer cannot deliver one body per request to keep its
    /// liveness/no-progress accounting reset while dropping the rest.
    pub(super) fn penalize_short_response(&mut self, missing: usize) {
        if missing > 0 {
            self.bbr.penalize_reliability(1);
        }
    }

    /// Credit the reliability EWMA for a body that arrived *late* — after its request had
    /// timed out and been charged as a failure. Offsets that charge: a suddenly-slower peer
    /// whose fast-window backlog drains past the per-request deadline stays "weaker but
    /// kept" instead of being sealed like a dropping/wedged peer (which sends no late body).
    pub(super) fn credit_late_delivery(&mut self) {
        self.bbr.credit_late_success();
    }

    pub(super) fn has_block_progress(&self) -> bool {
        self.last_block_at.is_some()
    }

    pub(super) fn no_progress_request_cap(&self) -> u32 {
        if self.has_block_progress() {
            self.max_requests_without_block_progress
        } else {
            self.initial_block_probe_requests
        }
    }

    /// Count the request just issued. Only the first request starts the episode.
    pub(super) fn arm_liveness(&mut self, now: Instant, allowance: Duration) {
        self.outstanding.charge_last_for_liveness();
        self.last_request_at = Some(now);
        self.requests_without_block_progress =
            self.requests_without_block_progress.saturating_add(1);
        self.liveness_base_deadline.get_or_insert(now + allowance);
    }

    /// The deadline by which the peer must send another accepted body: the
    /// episode's base, plus the next owed body at
    /// [`DEADLINE_MIN_BYTES_PER_SEC`](super::admission::DEADLINE_MIN_BYTES_PER_SEC),
    /// plus any spent congestion grace.
    ///
    /// Responses share one ordered stream, so the next accepted body is at
    /// most one protocol-maximum body away. Later owed bodies add no time, so
    /// a silent peer cannot hold its episode open by taking new requests.
    ///
    /// Without the requester's figure, only `outstanding` counts. See
    /// [`Self::block_liveness_deadline_owing`].
    pub(super) fn block_liveness_deadline(&self) -> Option<Instant> {
        self.block_liveness_deadline_owing(0)
    }

    /// [`Self::block_liveness_deadline`] where the peer still owes
    /// `authorized` body bytes under its live response authorizations.
    ///
    /// A request that timed out leaves `outstanding`, but the requester still
    /// accepts its body, and that body counts as progress. So the next body's
    /// transfer time comes from the authorizations. Each outstanding request
    /// is also authorized, so `outstanding` only covers a caller with no
    /// requester.
    pub(super) fn block_liveness_deadline_owing(&self, authorized: u64) -> Option<Instant> {
        let next_body = self
            .outstanding
            .transfer_bytes()
            .max(authorized)
            .min(block::MAX_BLOCK_BYTES);
        self.liveness_base_deadline.map(|base| {
            base + min_rate_transfer_time(next_body) + self.liveness_grace.unwrap_or_default()
        })
    }

    /// Start a new episode after an accepted body. Its deadline is
    /// `allowance` plus the next owed body's transfer time.
    pub(super) fn note_block_progress(&mut self, now: Instant, allowance: Duration) {
        self.last_block_at = Some(now);
        self.requests_without_block_progress = 0;
        self.outstanding.clear_liveness_charges();
        self.liveness_grace = None;
        self.liveness_base_deadline = (!self.outstanding.is_empty()).then(|| now + allowance);
    }

    pub(super) fn disarm_liveness_after_progress_if_idle(&mut self) {
        if self.outstanding.is_empty()
            && matches!(
                (self.last_request_at, self.last_block_at),
                (Some(request_at), Some(block_at)) if block_at >= request_at
            )
        {
            self.disarm_liveness();
        }
    }

    pub(super) fn clear_liveness_if_idle(&mut self) {
        if self.outstanding.is_empty() {
            self.disarm_liveness();
        }
    }

    /// End the no-progress episode, so the next one may spend a fresh grace.
    fn disarm_liveness(&mut self) {
        self.liveness_base_deadline = None;
        self.liveness_grace = None;
    }

    /// Clear the probe streak after we return requests on our own initiative,
    /// such as a view reset. Keep proof of earlier
    /// progress, but let even an unproven peer receive work again when we resume.
    pub(super) fn note_locally_returned_requests(&mut self) {
        self.requests_without_block_progress = 0;
        self.clear_liveness_if_idle();
    }

    /// End a locally retired obligation whose write settled as `write`. A
    /// request that never reached the wire refunds its own probe charge.
    pub(super) fn retire_locally(
        &mut self,
        key: RequestKey,
        write: WriteOutcome,
    ) -> Option<OutstandingBlockRange> {
        let charged = self.outstanding.is_charged_for_liveness(key);
        let outstanding = self.outstanding.remove(key)?;
        if write == WriteOutcome::Skipped && charged {
            self.requests_without_block_progress =
                self.requests_without_block_progress.saturating_sub(1);
        }
        if self.requests_without_block_progress == 0 {
            self.clear_liveness_if_idle();
        }
        Some(outstanding)
    }

    /// Give a briefly congested writer time to deliver our queued request before
    /// parking the peer for not answering it. This spends the episode's one grace;
    /// the caller bounds its length.
    pub(super) fn extend_liveness_deadline(&mut self, timeout: Duration) {
        self.liveness_grace = Some(timeout);
    }

    /// Whether the current no-progress episode has not yet spent its grace.
    pub(super) fn liveness_grace_available(&self) -> bool {
        self.liveness_grace.is_none()
    }

    #[cfg(test)]
    pub(super) fn check_liveness(&self, now: Instant) -> LivenessOutcome {
        self.check_liveness_owing(now, 0)
    }

    /// Judge the liveness deadline at `now`, where the peer still owes
    /// `authorized` body bytes; see [`Self::block_liveness_deadline_owing`].
    pub(super) fn check_liveness_owing(&self, now: Instant, authorized: u64) -> LivenessOutcome {
        match self.block_liveness_deadline_owing(authorized) {
            None => LivenessOutcome::Ok,
            // Defensive: a deadline that exists with no recorded request was never armed by
            // `arm_liveness` (which always sets `last_request_at`), so it was not actually
            // earned by an outstanding request. Unreachable in production — every deadline
            // setter runs after a request is sent — so disarm it rather than disconnect the
            // peer over a deadline it never earned. Reached only by tests that set the
            // deadline directly.
            Some(deadline) if self.last_request_at.is_none() && now >= deadline => {
                LivenessOutcome::Disarm
            }
            Some(deadline) if now < deadline => LivenessOutcome::Ok,
            Some(_) => LivenessOutcome::Park,
        }
    }

    pub(super) fn hard_outbound_capacity(&self) -> usize {
        usize::try_from(self.max_inflight_requests)
            .expect("u32 max inflight requests fits in usize on supported targets")
            .min(EFFECTIVE_BS_OUTBOUND_INFLIGHT_PER_PEER)
    }

    pub(super) fn outstanding_key_for_height(&self, height: block::Height) -> Option<RequestKey> {
        self.outstanding.key_for_height(height)
    }

    pub(super) fn outstanding_key_for_start(
        &self,
        start_height: block::Height,
    ) -> Option<RequestKey> {
        self.outstanding.key_for_start(start_height)
    }
}

/// Thin per-peer handle the reactor keeps to serve inbound
/// `GetBlocks` (the session clone + serving meters), advertise our `Status`, count
/// admission, and tear down. The per-peer *download* state + inbound decode live
/// in the per-peer pipe-routine ([`PeerRoutine`](super::peer_routine)); servable/
/// caps live in the [`PeerRegistry`](super::peer_registry). There is no reactor→
/// routine channel (inverted data flow): the routine owns its own `FramedRecv`.
#[derive(Debug)]
pub(super) struct PeerBlockState {
    pub(super) session: BlockSyncPeerSession,
    pub(super) direction: ServicePeerDirection,
}

impl PeerBlockState {
    pub(super) fn new(session: BlockSyncPeerSession) -> Self {
        Self {
            direction: session.direction(),
            session,
        }
    }
}

/// How a published request's frame write settled.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(super) enum WriteOutcome {
    /// Transport skipped the frame, or will skip it, so the peer never saw it.
    Skipped,
    /// Transport started writing the frame, so the peer may owe a response.
    Started,
}

#[derive(Clone, Debug)]
pub(super) struct OutstandingBlockRange {
    pub(super) request: BlockRangeRequest,
    /// The response-byte cap authorized when the request was issued.
    pub(super) max_response_bytes: u32,
    pub(super) queued_at: Instant,
    pub(super) deadline: Instant,
    pub(super) delivery_snapshot: DeliverySnapshot,
    pub(super) delivered_bytes: u64,
    pub(super) received: ReceivedBlockTracker,
}

#[derive(Copy, Clone, Debug)]
pub(super) struct DeliverySnapshot {
    pub(super) delivered: u64,
    pub(super) delivered_at: Instant,
}

impl OutstandingBlockRange {
    /// Maximum serialized body bytes this request can still deliver: its
    /// remaining response-byte authorization, capped by its remaining bodies at
    /// the protocol's maximum body size.
    pub(super) fn transfer_bytes(&self) -> u64 {
        let remaining = self
            .request
            .expected_blocks
            .len()
            .saturating_sub(self.received.len());
        // A request has at most MAX_BS_BLOCKS_PER_REQUEST heights, so the count fits.
        let remaining = remaining as u64;
        u64::from(self.max_response_bytes)
            .saturating_sub(self.delivered_bytes)
            .min(remaining * block::MAX_BLOCK_BYTES)
    }

    /// Size estimates still reserved for unreceived heights.
    pub(super) fn reserved_bytes(&self) -> u64 {
        self.request
            .expected_blocks
            .iter()
            .filter(|expected| !self.has_received(expected.height))
            .fold(0u64, |acc, expected| {
                acc.saturating_add(expected.estimated_bytes)
            })
    }

    pub(super) fn estimated_bytes_for_height(&self, height: block::Height) -> Option<u64> {
        self.request.estimated_bytes_for_height(height)
    }

    pub(super) fn has_received(&self, height: block::Height) -> bool {
        self.request
            .offset_for_height(height)
            .is_some_and(|offset| self.received.contains_offset(offset))
    }

    pub(super) fn mark_received(&mut self, height: block::Height) {
        if let Some(offset) = self.request.offset_for_height(height) {
            self.received.insert_offset(offset);
        }
    }

    pub(super) fn record_body_bytes(&mut self, bytes: u64) {
        self.delivered_bytes = self.delivered_bytes.saturating_add(bytes);
    }

    /// Mark every requested height at or below `tip` as received and return the
    /// sum of the per-height size estimates those newly-received heights still
    /// held, so the caller releases exactly the reservation those heights held.
    pub(super) fn mark_received_through(&mut self, tip: block::Height) -> u64 {
        self.request
            .expected_blocks
            .iter()
            .filter(|expected| {
                expected.height <= tip
                    && self
                        .request
                        .offset_for_height(expected.height)
                        .is_some_and(|offset| self.received.insert_offset(offset))
            })
            .fold(0u64, |acc, expected| {
                acc.saturating_add(expected.estimated_bytes)
            })
    }

    pub(super) fn is_complete(&self) -> bool {
        self.received.len() == self.request.expected_blocks.len()
    }
}

/// Per-height request reservation: `Reserved(estimate) -> Released`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(super) enum BlockBudgetLedger {
    Reserved(u64),
    Released,
}

impl BlockBudgetLedger {
    pub(super) fn reserved(estimate: u64) -> Self {
        Self::Reserved(estimate)
    }

    pub(super) fn reserved_charge(self) -> u64 {
        match self {
            Self::Reserved(bytes) => bytes,
            Self::Released => 0,
        }
    }

    pub(super) fn is_reserved(self) -> bool {
        matches!(self, Self::Reserved(_))
    }

    /// Release the reserved estimate exactly once, returning the released bytes.
    pub(super) fn release_reserved(&mut self) -> u64 {
        let released = self.reserved_charge();
        *self = Self::Released;
        released
    }
}

/// Number of distinct request offsets the [`ReceivedBlockTracker`] bitset can hold —
/// one per bit of its `u128`.
const RECEIVED_TRACKER_OFFSET_CAPACITY: u32 = u128::BITS;

// A request range carries one received-offset bit per requested height (offsets
// `0..count`). If the advertised block-count cap ever exceeded the bitset width,
// `bit_for_offset` would return `None` for the overflowing heights, so they could
// never be marked received, `is_complete()` would be unreachable, and the range would
// wedge (its reservation never released). Couple the two so a future cap bump that
// outgrows the bitset fails to compile instead of silently wedging.
const _: () = assert!(MAX_BS_BLOCKS_PER_REQUEST <= RECEIVED_TRACKER_OFFSET_CAPACITY);

#[derive(Clone, Debug, Default)]
pub(super) struct ReceivedBlockTracker {
    bits: u128,
}

impl ReceivedBlockTracker {
    pub(super) fn len(&self) -> usize {
        // At most 128 set bits fit in usize on every supported target.
        self.bits.count_ones() as usize
    }

    fn contains_offset(&self, offset: u32) -> bool {
        Self::bit_for_offset(offset).is_some_and(|bit| self.bits & bit != 0)
    }

    fn insert_offset(&mut self, offset: u32) -> bool {
        let Some(bit) = Self::bit_for_offset(offset) else {
            return false;
        };
        if self.bits & bit != 0 {
            return false;
        }
        self.bits |= bit;
        true
    }

    fn bit_for_offset(offset: u32) -> Option<u128> {
        1u128.checked_shl(offset)
    }
}

#[derive(Clone, Debug)]
pub(super) struct RateMeter {
    pub(super) next_allowed: Instant,
    pub(super) interval: Duration,
}

impl RateMeter {
    pub(super) fn new(interval: Duration) -> Self {
        Self {
            next_allowed: Instant::now(),
            interval,
        }
    }

    pub(super) fn try_take(&mut self, now: Instant) -> bool {
        if now < self.next_allowed {
            return false;
        }
        self.next_allowed = now + self.interval;
        true
    }

    pub(super) fn is_ready(&self, now: Instant) -> bool {
        now >= self.next_allowed
    }
}

/// Tracks block-body throughput (bytes and block counts) over the interval
/// between samples, so the trace snapshot can report download/commit rates while
/// driving toward the 1–2 Gbps target. `record` accumulates; `sample` snapshots
/// the per-second rate since the last sample and resets the window. The last
/// computed rate is cached so it can be read from the immutable trace path. Cost
/// is two saturating adds per body and one division per sample tick.
#[derive(Clone, Debug)]
pub(super) struct ThroughputMeter {
    bytes: u64,
    blocks: u64,
    window_start: Instant,
    last_bytes_per_sec: u64,
    last_blocks_per_sec: u64,
}

impl ThroughputMeter {
    pub(super) fn new(now: Instant) -> Self {
        Self {
            bytes: 0,
            blocks: 0,
            window_start: now,
            last_bytes_per_sec: 0,
            last_blocks_per_sec: 0,
        }
    }

    pub(super) fn record(&mut self, bytes: u64) {
        self.bytes = self.bytes.saturating_add(bytes);
        self.blocks = self.blocks.saturating_add(1);
    }

    /// Keep frequent queue updates from draining an incomplete rate window.
    pub(super) fn sample_at_interval(&mut self, now: Instant, interval: Duration) {
        if now.saturating_duration_since(self.window_start) >= interval {
            self.sample(now);
        }
    }

    /// Recompute the cached per-second rates from the bytes/blocks accumulated
    /// since the last sample, then reset the window. A non-positive interval
    /// (clock not advanced between samples) leaves the cached rates untouched.
    pub(super) fn sample(&mut self, now: Instant) {
        let elapsed = now
            .saturating_duration_since(self.window_start)
            .as_secs_f64();
        if elapsed <= 0.0 {
            return;
        }
        // `as u64` truncates a finite, non-negative rate; both numerator and
        // denominator are non-negative so the cast cannot wrap or go negative.
        self.last_bytes_per_sec = (self.bytes as f64 / elapsed) as u64;
        self.last_blocks_per_sec = (self.blocks as f64 / elapsed) as u64;
        self.bytes = 0;
        self.blocks = 0;
        self.window_start = now;
    }

    pub(super) fn bytes_per_sec(&self) -> u64 {
        self.last_bytes_per_sec
    }

    pub(super) fn blocks_per_sec(&self) -> u64 {
        self.last_blocks_per_sec
    }
}

/// Number of recent completed range-fetch durations retained for the node-wide
/// p99 range-fetch-time measurement (`02 §4`).
const RANGE_FETCH_LATENCY_WINDOW: usize = 256;

/// How often the sequencer refreshes `Consumer::BlockSync`'s benefit cap.
pub(super) const LOOK_AHEAD_CAP_TICK: Duration = Duration::from_secs(1);

/// Per-tick decay of the smoothed commit rate: the peak loses `1/43` of
/// itself each [`LOOK_AHEAD_CAP_TICK`], a half-life of about 30 seconds.
const COMMIT_RATE_DECAY_DIVISOR: u64 = 43;

/// `Consumer::BlockSync`'s benefit cap (`02 §4`):
/// `sum(peer BBR cwnds) + 2 × commit_rate × p99_range_fetch_time`, floored at
/// `DEFAULT_BS_BBR_MIN_CWND_BYTES`. The sequencer owns it and refreshes it on
/// its own tick.
///
/// The commit rate is a decaying peak, so a floor stall that stops commits for
/// a few seconds doesn't collapse the look-ahead that would end the stall.
#[derive(Clone, Debug)]
pub(super) struct LookAheadCap {
    /// A ring of the last [`RANGE_FETCH_LATENCY_WINDOW`] completed range-fetch
    /// durations, in microseconds.
    fetch_samples_us: [u64; RANGE_FETCH_LATENCY_WINDOW],
    fetch_samples: usize,
    fetch_cursor: usize,
    commit_rate_peak: u64,
    /// An optional ceiling that lowers the derived look-ahead.
    cap_override: Option<u64>,
}

impl LookAheadCap {
    pub(super) fn new(cap_override: Option<u64>) -> Self {
        Self {
            fetch_samples_us: [0; RANGE_FETCH_LATENCY_WINDOW],
            fetch_samples: 0,
            fetch_cursor: 0,
            commit_rate_peak: 0,
            cap_override,
        }
    }

    /// Record one completed block-range fetch (`O(1)`, zero allocation).
    pub(super) fn record_fetch(&mut self, elapsed: Duration) {
        let us = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        self.fetch_samples_us[self.fetch_cursor] = us;
        self.fetch_cursor = (self.fetch_cursor + 1) % RANGE_FETCH_LATENCY_WINDOW;
        if self.fetch_samples < RANGE_FETCH_LATENCY_WINDOW {
            self.fetch_samples += 1;
        }
    }

    /// Fold one tick's commit rate into the decaying peak, and return the
    /// benefit cap for peers whose congestion windows sum to `sum_cwnd`.
    pub(super) fn tick(&mut self, commit_bytes_per_sec: u64, sum_cwnd: u64) -> u64 {
        let decayed = self.commit_rate_peak - self.commit_rate_peak / COMMIT_RATE_DECAY_DIVISOR;
        self.commit_rate_peak = commit_bytes_per_sec.max(decayed);
        sum_cwnd
            .saturating_add(self.look_ahead_bytes())
            .max(DEFAULT_BS_BBR_MIN_CWND_BYTES)
    }

    /// 99th percentile of the retained range-fetch durations, or `None` before
    /// any range fetch has completed.
    pub(super) fn p99_fetch_time(&self) -> Option<Duration> {
        if self.fetch_samples == 0 {
            return None;
        }
        let mut samples = self.fetch_samples_us;
        let samples = &mut samples[..self.fetch_samples];
        let rank = (self.fetch_samples.saturating_mul(99)).div_ceil(100);
        let idx = rank.saturating_sub(1).min(self.fetch_samples - 1);
        Some(Duration::from_micros(*samples.select_nth_unstable(idx).1))
    }

    /// The look-ahead from the commit-rate peak and the p99 range-fetch time
    /// (`02 §4`): `2 × commit_rate × p99_range_fetch_time`, lowered by the
    /// optional ceiling. Zero before any range fetch completed.
    pub(super) fn look_ahead_bytes(&self) -> u64 {
        let Some(p99) = self.p99_fetch_time() else {
            return 0;
        };
        let raw = 2u128
            .saturating_mul(u128::from(self.commit_rate_peak))
            .saturating_mul(p99.as_micros())
            / 1_000_000;
        let derived = u64::try_from(raw).unwrap_or(u64::MAX);
        match self.cap_override {
            Some(cap) => derived.min(cap),
            None => derived,
        }
    }
}

// `ByteBudget` was promoted to `transport/guard.rs` so byte-rate protection is
// reusable across services. Re-exported here so existing block_sync call sites
// (`reorder.rs`, `scheduler.rs`, `tests.rs`, and the field on this module's
// state) keep resolving unchanged.
pub(crate) use crate::zakura::transport::ByteBudget;

pub(super) fn next_height(height: block::Height) -> Option<block::Height> {
    height.0.checked_add(1).map(block::Height)
}

pub(super) fn previous_height(height: block::Height) -> Option<block::Height> {
    height.0.checked_sub(1).map(block::Height)
}

pub(super) fn height_after_count(start: block::Height, count: u32) -> Option<block::Height> {
    start.0.checked_add(count).map(block::Height)
}

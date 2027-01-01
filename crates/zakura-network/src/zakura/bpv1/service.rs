//! BPv1 IO layer: [`Bpv1Service`], [`Bpv1Handle`], peer routines, node driver,
//! proposer driver, `zakura-quic` `PathSource`, and metrics/trace translation.
//!
//! IO makes no protocol decisions: every rule lives in [`PeerState`],
//! [`BlockTable`], [`PeerPaths`], and [`ProposerState`]. Shared state sits
//! behind short, non-awaited [`Mutex`] locks.

use std::{collections::VecDeque, fmt, net::SocketAddr, sync::Arc, time::Duration};

use futures::future::BoxFuture;
use rand_10::RngExt;

use zakura_chain::{
    block::{self, Block, Header, Height},
    parameters::Network,
    serialization::{CompactSizeMessage, ZcashDeserialize, ZcashSerialize},
    transaction::UnminedTxId,
};
use zakura_header_chain::{EngineSnapshot, FrontierSet};
use zakura_quic::{ConnLoad, NodeId};
use zakura_rt::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        mpsc, watch, CancellationToken, Mutex, MutexGuard, PoisonError, Semaphore,
    },
    task,
    time::{self, Instant},
};

use super::{
    assemble::{assemble_body_with_options, assemble_from_pool, AssembledBody},
    blocks::{
        peer_tiebreak, BlockEvent, BlockInput, BlockOutcome, BlockOutput, BlockPhase, BlockStep,
        BlockTable, FallbackReason, MetaEnvelope, PartProofKey, PartSource, PullPeerState,
        StripeJob, VerifierVerdict,
    },
    boundary::{samples, BlockStages, Stage},
    close::{Bpv1CloseCause, Bpv1CloseRow},
    codec::{coding_threads, decode_and_check_stripe, encode_body, CoderPool},
    commitment::{
        check_txid_path, coinbase_paths, commitment_payload, template_paths, verify_commitment,
        versioned_commitment, CoinbasePaths, CommitmentFields, MetaForm, COMMITMENT_PAYLOAD_LEN,
    },
    compact::rebuild_time,
    config::{HavePacing, ZakuraBpv1Config, PATH_POLL_INTERVAL},
    hint_schedule::{HintPeer, HintSchedule},
    interest::{Interest, InterestOp},
    memory::{block_push_bytes, Bpv1Memory, Leased, ASSEMBLED_BLOCK_BYTES},
    overlap::{overlap, Overlap},
    paths::{self, Arrival, PathEstimate},
    peer::{
        stall_timeout, DropReason, PartAuth, PartCheck, PartResult, PartToken, PeerConfig,
        PeerEvent, PeerInput, PeerOutput, PeerState, PeerStep, RecvHave, RecvHints, RecvPartPrefix,
        RecvWant, RecvWantEnd, Seed, Seeds, ServeDone, ServePartQueued, PULL_WINDOW,
    },
    ports::{
        BlockFallbackPort, BlockStreamHandle, BlockVerifierPort, BodyStorePort, HeaderAdmissionPort,
    },
    profile::{Coding, Profile, W2_PROFILE_ID},
    proposer::{
        compute_body_identity, Bpv1PublishSkip, PreparedCommitment, ProposerEvent, ProposerInput,
        ProposerOutput, ProposerState, ProposerStep, SeedDeal, TemplateId, TemplatePaths,
    },
    pull_trace::{is_sampled_part, PullOutcome, PullTraceRecord},
    route::{
        charge_part, held_parts, pull_state, refused_grant, replay_admitted, route_block_output,
        route_peer_output, BlockRoute, Broadcast, PeerRoute,
    },
    slices::{SliceReply, SliceSource, SliceUse},
    split::{Manifest, PieceFrame},
    stripe_gate::{DecodeOrder, StripeJobGate, VerificationGuard},
    tree::{verify_part_proof, verify_tree_part, PartTree, VerifiedPart},
    tx_holders::TxHolders,
    unknown_parent::{
        check_binding_and_height, check_proof_of_work, check_target_bound, target_bound_applies,
        UnknownParentVerdict,
    },
    wire::{
        message_type, read_part_prefix, Bpv1FifoQueue, Bpv1Message, DataQueueItem, HaveFlags,
        PartForm, PushPrefix, WantBitmap, WantEndReason, BPV1_CONTROL_KIND, BPV1_DATA_KIND,
        BPV1_SPLIT_STREAM_VERSION, SLICES_HEAD_BYTES,
    },
};
use crate::zakura::{
    memory::{MemoryPool, PoolLease},
    wire_codec::{decode_frame, encode_frame, BlockHash, BoundedReader, LeU32, WireError},
    CustomService, Frame, FramedRecv, FramedSend, Peer, Service, ServicePeerDirection,
    SessionOpening, SessionPolicy, Stream, ZakuraConnId, ZakuraPeerId, ZakuraServiceId,
    FRAME_HEADER_BYTES,
};

/// This node's seed for its holder push stripe rotation: its id's first
/// eight bytes.
fn local_rotation_seed(local: &NodeId) -> u64 {
    let mut word = [0u8; 8];
    word.copy_from_slice(&local.as_bytes()[..8]);
    u64::from_le_bytes(word)
}

/// The first stripe of `peer`'s holder push rotation at node `local`, for
/// [`Bpv1FifoQueue::push_holder_interleaved`].
pub(super) fn holder_push_offset(local: &NodeId, peer: &NodeId, stripes: u32) -> u32 {
    let offset = peer_tiebreak(local_rotation_seed(local), peer);
    // The remainder of a `u32` stripe count fits u32.
    (offset % u64::from(stripes.max(1))) as u32
}

/// Whether a connection can send `bytes` more at once: no write waits, and the
/// congestion window has room. The load lags by at most 50 ms.
fn has_headroom(load: &ConnLoad, bytes: usize) -> bool {
    // usize -> u64 widens on every supported target.
    load.queued_send_bytes == 0 && load.cwnd.saturating_sub(load.bytes_in_flight) >= bytes as u64
}

/// Converts a `zakura-quic` [`ConnLoad`] snapshot into a routing [`PathEstimate`].
fn conn_load_to_path_estimate(load: &ConnLoad) -> PathEstimate {
    PathEstimate {
        min_rtt: load.min_rtt,
        rate_in: load.rate_in,
        rate_out: load.rate_out,
        loss_ppm: None,
    }
}

/// Bundle of the node-service ports injected into [`Bpv1Service`].
pub struct Bpv1Ports {
    /// Read-only view of the core pool, independent of transaction relay.
    pub pool: Option<zakura_node_services::mempool::port::PoolReader>,
    /// Exact-header headerchain admission port.
    pub header_admission: Arc<dyn HeaderAdmissionPort>,
    /// Retained part & decoded block memory store.
    pub body_store: Arc<dyn BodyStorePort>,
    /// Consensus block verifier.
    pub verifier: Arc<dyn BlockVerifierPort>,
    /// Shared body-claim port coordinating with native block sync.
    pub fallback: Arc<dyn BlockFallbackPort>,
    /// Durable header-chain snapshots. The driver feeds their frontiers to
    /// `BlockTable`.
    pub committed_snapshots: watch::Receiver<Option<EngineSnapshot>>,
}

/// The commitments one encode produced for the templates that joined it.
/// The encoding caller holds the lock for the whole encode, so a joining
/// caller's `lock` returns once the commitments are in.
type EncodeResults = Arc<Mutex<HashMap<TemplateId, PreparedCommitment>>>;

/// A loss sample needs this many packets sent since the last one.
const LOSS_SAMPLE_PACKETS: u64 = 64;

/// Fewer packets that still make a loss sample once [`LOSS_FLUSH_AFTER`]
/// passed since the last one.
const LOSS_FLUSH_PACKETS: u64 = 32;

/// How long a path waits before [`LOSS_FLUSH_PACKETS`] make a loss sample.
const LOSS_FLUSH_AFTER: Duration = Duration::from_secs(2);

/// How long an idle path's loss estimate takes to halve.
const LOSS_IDLE_HALF_LIFE: Duration = Duration::from_secs(60);

/// A connection path's recent loss: an exponentially weighted average of
/// loss samples, each over at least [`LOSS_SAMPLE_PACKETS`] packets, that
/// decays toward zero while no sample comes. One lost packet in a short
/// burst no longer pins a path above the degraded threshold until its next
/// burst.
///
/// The samples count this node's own sent packets, ACK-only packets
/// included, which QUIC never declares lost. So the estimate measures this
/// node's send direction. That is the direction a holder choice depends on,
/// because the proposer pushes to its holders. For supplier ranking it is a
/// proxy for the supplier's direction, diluted by ACK-only packets on a
/// node that mostly receives.
#[derive(Clone, Default)]
struct PathLoss {
    /// The path and its packet counters when the pending sample started.
    previous: Option<(SocketAddr, u64, u64, Instant)>,
    /// The average loss in parts per million, and when it last changed.
    ewma: Option<(u32, Instant)>,
}

impl PathLoss {
    /// Takes a sample from `load` when enough packets went out, folds it
    /// into the average with weight 1/4, and returns the average decayed
    /// to `now`. A new path or counters that went back reset the estimate.
    fn sample(&mut self, load: &ConnLoad, now: Instant) -> Option<u32> {
        let sent = load.path_sent_packets;
        let lost = load.path_lost_packets;
        match self.previous {
            Some((remote, old_sent, old_lost, since))
                if remote == load.remote && sent >= old_sent && lost >= old_lost =>
            {
                let sent_delta = sent - old_sent;
                // A few packets cannot distinguish an isolated loss from a poor path.
                let flush = sent_delta >= LOSS_FLUSH_PACKETS
                    && now.saturating_duration_since(since) >= LOSS_FLUSH_AFTER;
                if sent_delta < LOSS_SAMPLE_PACKETS && !flush {
                    return self.current(now);
                }
                let lost_delta = (lost - old_lost).min(sent_delta);
                // At most 1,000,000, so the sample fits u32.
                let sample = (u128::from(lost_delta) * 1_000_000 / u128::from(sent_delta)) as u32;
                let ewma = self.current(now).map_or(sample, |old| {
                    // At most 1,000,000, so the average fits u32.
                    ((3 * u64::from(old) + u64::from(sample)) / 4) as u32
                });
                self.ewma = Some((ewma, now));
            }
            _ => self.ewma = None,
        }
        self.previous = Some((load.remote, sent, lost, now));
        self.current(now)
    }

    /// The average loss decayed to `now`.
    fn current(&self, now: Instant) -> Option<u32> {
        self.ewma.map(|(ppm, at)| {
            paths::decay(ppm, now.saturating_duration_since(at), LOSS_IDLE_HALF_LIFE)
        })
    }

    /// Whether time-based decay or sample flush requires re-sampling even when
    /// the transport's `ConnLoad` watch has not changed since the last tick.
    fn needs_time_tick(&self, now: Instant) -> bool {
        self.ewma.is_some_and(|(ppm, _)| ppm > 0)
            || self.previous.is_some_and(|(_, _, _, since)| {
                now.saturating_duration_since(since) >= LOSS_FLUSH_AFTER
            })
    }
}

#[cfg(test)]
#[test]
fn path_loss_ewma_needs_enough_packets_and_decays_when_idle() {
    let t0 = Instant::now();
    let idle = |ppm, elapsed| paths::decay(ppm, elapsed, LOSS_IDLE_HALF_LIFE);
    let mut sampler = PathLoss::default();
    let mut load = ConnLoad::with_path(Duration::from_millis(25), 1_000, 1_000);
    assert_eq!(sampler.sample(&load, t0), None);
    // 40 packets within 2 s make no sample.
    load.path_sent_packets = 40;
    load.path_lost_packets = 4;
    assert_eq!(sampler.sample(&load, t0 + Duration::from_millis(50)), None);
    // 64 packets do: 6 lost in 64.
    load.path_sent_packets = 64;
    load.path_lost_packets = 6;
    let t1 = t0 + Duration::from_millis(100);
    assert_eq!(sampler.sample(&load, t1), Some(93_750));
    // A clean sample moves the average a quarter of the way.
    load.path_sent_packets = 128;
    assert_eq!(sampler.sample(&load, t1), Some(70_312));
    // 32 packets make a sample only once 2 s passed.
    load.path_sent_packets = 160;
    let second = Duration::from_secs(1);
    assert_eq!(
        sampler.sample(&load, t1 + second),
        Some(idle(70_312, second))
    );
    let t2 = t1 + LOSS_FLUSH_AFTER;
    let flushed = idle(70_312, LOSS_FLUSH_AFTER) * 3 / 4;
    assert_eq!(sampler.sample(&load, t2), Some(flushed));
    // An idle path's estimate halves every 60 s.
    assert_eq!(
        sampler.sample(&load, t2 + LOSS_IDLE_HALF_LIFE),
        Some(flushed / 2)
    );
    assert_eq!(
        sampler.sample(&load, t2 + LOSS_IDLE_HALF_LIFE * 2),
        Some(flushed / 4)
    );
    // A migrated path starts over.
    load.remote.set_port(load.remote.port() + 1);
    assert_eq!(sampler.sample(&load, t2), None);
}

/// One peer's current session as the node driver sees it. The driver sends
/// [`PeerInput`]s straight to the session's routine.
#[derive(Clone)]
struct LiveSession {
    #[cfg(not(zakura_sim))]
    parity: Option<parity::Link>,
    conn_id: ZakuraConnId,
    session_gen: u64,
    inputs: mpsc::UnboundedSender<PeerInput>,
    /// Ends this session only.
    cancel: CancellationToken,
    /// Closes the connection.
    connection: CancellationToken,
    /// The connection's path load, when the transport reports one.
    load: Option<watch::Receiver<ConnLoad>>,
    path_loss: PathLoss,
    /// Last `PathEstimate` handed to `BlockTable`, so idle ticks skip unchanged peers.
    last_observed: Option<PathEstimate>,
    /// Bytes currently held in the session's data early-record buffer.
    early_data_bytes: Arc<AtomicUsize>,
    snapshot: Arc<Mutex<PullPeerState>>,
    /// Whether the peer reads split announcements.
    split: bool,
}

/// Async completion returned to the BPv1 driver task.
enum DriverMsg {
    /// Consecutive ordinary announcements for one block. Keep each queue
    /// timestamp so the wait histogram still counts individual messages.
    Offers(block::Hash, Vec<Queued>),
    BlockInput(Box<BlockInput>, Option<PoolLease>),
    ReplayActiveToPeer {
        peer_node: NodeId,
        session_gen: u64,
    },
    /// A session left `sessions`; the driver ends it in the table.
    SessionEnded {
        peer_node: NodeId,
        session_gen: u64,
    },
    WakeTick,
    /// Runs a test's check in the driver at the message's place in its
    /// queue.
    #[cfg(test)]
    Probe(Box<dyn FnOnce(&Arc<SharedNode>) + Send>),
}

/// The driver queue that carries an input.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum DriverLane {
    /// Taken before any queued `Normal` input.
    Urgent,
    /// Taken in arrival order after every queued `Urgent` input.
    Normal,
}

impl DriverLane {
    /// The lane of `input` (Plan 15 Fix 4.3). An input that finishes work
    /// this node started for a block's progress goes first, so queued peer
    /// announcements never delay it. Peer bookkeeping and periodic inputs
    /// keep arrival order.
    ///
    /// The match names every input, so a new input must choose its lane. Every
    /// urgent input must stay bounded, so peers cannot fill the urgent lane.
    fn of(input: &BlockInput) -> Self {
        match input {
            // The result of a job the table started, at most one per job.
            // Admission gates every relay hop: parts verify only against an
            // admitted `part_root` (bpv1-1). A block found in the pool goes to
            // the verifier. A compact result installs parts
            // or frees its job's scratch. Verified hints start that job, and
            // the block takes each piece of them once. A stripe result gates assembly. An
            // assembly and a verdict send `BlockDone` and free the block's
            // slot.
            BlockInput::HeaderAdmitted { .. }
            | BlockInput::UnknownParentChecked { .. }
            | BlockInput::CommitmentChecked { .. }
            | BlockInput::HintsVerified { .. }
            | BlockInput::HintsRefused { .. }
            | BlockInput::HintsChecked { .. }
            | BlockInput::HintsLookedUp { .. }
            | BlockInput::PoolBodyFound { .. }
            | BlockInput::CompactDone { .. }
            | BlockInput::StripeJobDone { .. }
            | BlockInput::BlockAssembled { .. }
            | BlockInput::VerifierVerdict { .. } => Self::Urgent,
            // A verified part's insert can complete a stripe or start this
            // node's holder push. The part buffer budget bounds the charged
            // parts in flight. Relay flags share this lane so an insert
            // cannot advertise a seed before the driver knows it must relay
            // it. Slices that did not make their part leave the stripe short
            // until the plan asks again, once per proof job. Only an admitted block's proposer may flag relay, once per
            // part and on at most `n − k` parts of a stripe (bpv1-69).
            BlockInput::InsertPart { .. }
            | BlockInput::PartUnjoined { .. }
            | BlockInput::PushFlagged { relay: true, .. } => Self::Urgent,
            // Peer bookkeeping and session churn. A failed proof closes its
            // sender, so a released part charge is churn too.
            BlockInput::PushFlagged { relay: false, .. }
            | BlockInput::PeerAnnounced { .. }
            | BlockInput::PeerBlockDone { .. }
            | BlockInput::Interest { .. }
            | BlockInput::PlanPulls { .. }
            | BlockInput::ReleaseClaims { .. }
            | BlockInput::ReleasePartCharge { .. }
            | BlockInput::RateSample { .. }
            | BlockInput::MetaSessionEnded { .. }
            | BlockInput::SessionEnded { .. } => Self::Normal,
            // Inputs applied without a queue: timers, frontier moves,
            // metadata a session received, and this node's own blocks.
            BlockInput::Tick { .. }
            | BlockInput::PathsObservedBatch { .. }
            | BlockInput::TipHeight { .. }
            | BlockInput::ParentAdmitted { .. }
            | BlockInput::FallbackDone { .. }
            | BlockInput::MetaReceived { .. }
            | BlockInput::BlockAdmittedLocal { .. }
            | BlockInput::ProposedCommitFailed { .. } => Self::Normal,
        }
    }

    /// The lane's metric label.
    fn label(self) -> &'static str {
        match self {
            Self::Urgent => "urgent",
            Self::Normal => "normal",
        }
    }
}

/// A driver message and when it was queued.
struct Queued {
    msg: DriverMsg,
    at: Instant,
}

/// One driver queue's sender. It stamps each message with the time it was
/// queued, for `driver.queue_wait_seconds`.
#[derive(Clone)]
struct DriverTx(mpsc::UnboundedSender<Queued>);

impl DriverTx {
    fn send_input(&self, urgent: &Self, input: BlockInput, lease: Option<PoolLease>) {
        let tx = match DriverLane::of(&input) {
            DriverLane::Urgent => urgent,
            DriverLane::Normal => self,
        };
        tx.send(DriverMsg::BlockInput(Box::new(input), lease));
    }

    /// Queues `msg`. A driver that stopped drops it.
    fn send(&self, msg: DriverMsg) {
        let _ = self.0.send(Queued {
            msg,
            at: Instant::now(),
        });
    }
}

/// Active pull timing state for `arrival_error.seconds` and [`PullTraceRecord`].
#[derive(Copy, Clone, Debug)]
struct ActivePullTelemetry {
    block_id: block::Hash,
    stripe: u32,
    bytes: u64,
    issued_at: Instant,
    estimated_arrival: Instant,
    first_part_at: Option<Instant>,
    rtt_ms: Option<u64>,
    rate_bps: Option<u64>,
    outcome: PullOutcome,
}

/// Shared node state accessed by peer routines, driver task, and proposer driver
/// strictly under short, non-awaited locks (`opt-6`).
struct SharedNode {
    #[cfg(not(zakura_sim))]
    parity: parity::State,
    #[cfg(not(zakura_sim))]
    tx_pause: crate::zakura::tx_relay::pause::Pause,
    pool: Option<zakura_node_services::mempool::port::PoolReader>,
    compact_reuse: AtomicBool,
    compact_proposals: AtomicBool,
    /// The hints in each piece of a split announcement, or 0 for none.
    split_entries: u16,
    /// When this node pulls slices of a part.
    slices: SliceUse,
    /// Whether it keeps what its pool held of a block to serve slices.
    pool_slices: bool,
    /// Which peers `tx-relay` heard each transaction from.
    tx_holders: Option<TxHolders>,
    /// When this node sends each peer the pieces of a split announcement.
    hint_schedule: HintSchedule,
    have_pacing: HavePacing,
    config: ZakuraBpv1Config,
    profile: Profile,
    network: Network,
    chain_id: [u8; 32],
    local_node: NodeId,
    next_session_gen: AtomicU64,
    /// The block table beside the `Propagation` lease that covers it.
    table: Mutex<Leased<BlockTable>>,
    measure_table: bool,
    lean_parts: bool,
    peer_proof: bool,
    seed_pacing: std::sync::OnceLock<zakura_quic::PrivateSeedPacing>,
    /// The proposer beside the `Propagation` lease that covers its prepared
    /// encodings.
    proposer: Mutex<Leased<ProposerState>>,
    sessions: Mutex<HashMap<NodeId, LiveSession>>,
    header_admission: Arc<dyn HeaderAdmissionPort>,
    body_store: Arc<dyn BodyStorePort>,
    verifier: Arc<dyn BlockVerifierPort>,
    fallback: Arc<dyn BlockFallbackPort>,
    verify_sem: Arc<Semaphore>,
    /// Proof permits for proposer seeds (`PartAuth::Seed`: relay seeds,
    /// direct copies and covers), apart from `verify_sem`, so a seed never
    /// waits behind pulled or pushed parts' proofs: its holder push waits on
    /// it. A relay seed can still wait behind other seeds' proofs.
    seed_verify_sem: Arc<Semaphore>,
    /// Stripe job permits: decodes go before checks.
    stripe_jobs: Arc<StripeJobGate>,
    /// The Reed–Solomon coders that stripe jobs share.
    coders: Arc<CoderPool>,
    driver_tx: DriverTx,
    /// Inputs the driver takes before any queued on `driver_tx`: the
    /// [`DriverLane::Urgent`] inputs.
    driver_urgent_tx: DriverTx,
    shutdown: CancellationToken,
    /// Monotonic template id generator for [`Bpv1ProposerHook`].
    next_template_id: AtomicU64,
    /// In-flight encodes that other templates can join, keyed by
    /// body identity.
    encodes: Mutex<HashMap<[u8; 32], EncodeResults>>,
    /// The pool that leases each encode and each assembled block.
    memory: Bpv1Memory,
    /// Held while a solve restores an evicted encoding, so at most one
    /// restore encodes at a time, as the `Propagation` reserve counts.
    restore: Mutex<()>,
    /// Part bytes this node wrote to peers, per block
    /// (`upload.bytes_over_body`).
    uploads: UploadCounts,
    /// Active incremental streaming assembly/pre-verification sessions keyed by block hash.
    streams: Mutex<HashMap<block::Hash, Arc<dyn BlockStreamHandle>>>,
    /// The metrics that the path tick sets.
    table_metrics: TableMetrics,
    /// Each recent block's stages, while this node traces boundaries.
    stages: Option<Mutex<BlockStages>>,
    /// Whether `stages` also counts each block's part frames and requests.
    trace_repair: bool,
}

impl fmt::Debug for SharedNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedNode")
            .field("local_node", &self.local_node)
            .field("profile", &self.profile)
            .finish_non_exhaustive()
    }
}

/// The metrics of the driver's path tick, which shows the table's sizes.
///
/// Only the tick sets them, so steps on other tasks cannot show their sizes
/// out of order, and no step reads the sizes or touches a metric. The gauges
/// lag the table by at most one [`PATH_POLL_INTERVAL`] plus one driver batch.
struct TableMetrics {
    pending_meta: metrics::Gauge,
    part_buffer: metrics::Gauge,
    path_entries: metrics::Gauge,
    unmeasured_peers: metrics::Gauge,
    path_tick_seconds: metrics::Histogram,
}

impl TableMetrics {
    /// Resolves the metrics from the global recorder, which the node
    /// installs before it starts BPv1.
    fn new() -> Self {
        Self {
            pending_meta: metrics::gauge!("zakura.p2p.bpv1.pending_meta.count"),
            part_buffer: metrics::gauge!("zakura.p2p.bpv1.part_buffer.bytes"),
            path_entries: metrics::gauge!("zakura.p2p.bpv1.path.entries"),
            unmeasured_peers: metrics::gauge!("zakura.p2p.bpv1.path.unmeasured_peers"),
            path_tick_seconds: metrics::histogram!("zakura.p2p.bpv1.driver.path_tick_seconds"),
        }
    }

    /// Shows `sizes`.
    fn show(&self, sizes: TableSizes) {
        // Counts and byte totals stay far below 2^53, so f64 holds them exactly.
        self.pending_meta.set(sizes.pending_meta as f64);
        self.part_buffer.set(sizes.part_buffer as f64);
        self.path_entries.set(sizes.path_entries as f64);
        self.unmeasured_peers.set(sizes.unmeasured_peers as f64);
    }
}

/// The table sizes that [`TableMetrics`] shows, read under one table lock.
struct TableSizes {
    pending_meta: usize,
    part_buffer: u64,
    path_entries: usize,
    unmeasured_peers: usize,
}

impl TableSizes {
    fn of(table: &BlockTable) -> Self {
        Self {
            pending_meta: table.pending_meta_len(),
            part_buffer: table.part_buffer_bytes(),
            path_entries: table.paths().len(),
            unmeasured_peers: table.paths().unmeasured_pull_peers(),
        }
    }
}

/// Part bytes this node wrote to peers, per admitted block that has not
/// retired. Sessions add to a block's count as they write its parts, so a
/// part write queues no driver input.
#[derive(Debug, Default)]
struct UploadCounts {
    blocks: Mutex<HashMap<block::Hash, u64>>,
}

impl UploadCounts {
    /// Counts `bytes` of `block_id` parts written to a peer. A block that is
    /// not admitted or already retired counts nothing.
    fn add(&self, block_id: block::Hash, bytes: u64) {
        if let Some(uploaded) = lock(&self.blocks).get_mut(&block_id) {
            *uploaded = uploaded.saturating_add(bytes);
        }
    }

    /// Opens a block's count at its admission and drops it when the block
    /// retires. For `Uploaded`, returns the block's uploaded bytes and its
    /// `body_bytes`.
    ///
    /// Admission's event runs before the step's `BlockAdmitted` broadcast,
    /// so the count opens before any session can write a part of the block.
    fn on_event(&self, event: &BlockEvent) -> Option<(u64, u64)> {
        match event {
            BlockEvent::BlockAdmitted { block_id } => {
                lock(&self.blocks).insert(*block_id, 0);
                None
            }
            BlockEvent::Uploaded {
                block_id,
                body_bytes,
            } => {
                let uploaded = lock(&self.blocks).remove(block_id).unwrap_or(0);
                Some((uploaded, *body_bytes))
            }
            BlockEvent::Retired { block_id } => {
                lock(&self.blocks).remove(block_id);
                None
            }
            _ => None,
        }
    }

    #[cfg(test)]
    fn open_blocks(&self) -> usize {
        lock(&self.blocks).len()
    }
}

/// Locks `mutex`, taking the value even if a panicking holder poisoned it.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl SharedNode {
    fn lock_table(&self) -> MutexGuard<'_, Leased<BlockTable>> {
        lock(&self.table)
    }

    /// Records that `block_id` reached `stage` here, while tracing.
    fn reached(&self, block_id: block::Hash, stage: Stage, peer: Option<NodeId>) {
        if let Some(stages) = &self.stages {
            lock(stages).reached(block_id, stage, peer, Instant::now());
        }
    }

    /// Records the requests for parts that leave for the writer.
    fn trace_request(&self, msg: &Bpv1Message, to_proposer: impl Fn(&block::Hash) -> bool) {
        let (block_id, stage) = match msg {
            Bpv1Message::Want { block_id, .. } => (block_id, Stage::Requested),
            Bpv1Message::WantSlices { block_id, .. } => (block_id, Stage::RequestedSlices),
            Bpv1Message::Interest(Interest {
                block_id,
                op: InterestOp::Ask(_),
                ..
            }) if to_proposer(block_id) => (block_id, Stage::Demanded),
            Bpv1Message::Interest(Interest {
                block_id,
                op: InterestOp::Ask(_),
                ..
            }) => (block_id, Stage::Subscribed),
            _ => return,
        };
        self.reached(*block_id, stage, None);
        if let Some(stages) = self.stages.as_ref().filter(|_| self.trace_repair) {
            let frame = encode_frame(msg);
            let bytes = frame.map_or(0, |frame| FRAME_HEADER_BYTES + frame.payload.len());
            lock(stages).requested(*block_id, bytes, Instant::now());
        }
    }

    /// Records the stages that the table's own events mark.
    fn track_stages(&self, event: &BlockEvent) {
        match event {
            BlockEvent::CommitmentVerified { block_id } => {
                self.reached(*block_id, Stage::Authenticated, None);
            }
            BlockEvent::BlockAdmitted { block_id } => {
                self.reached(*block_id, Stage::Admitted, None);
            }
            BlockEvent::PartInserted {
                block_id,
                first: true,
                ..
            } => {
                self.reached(*block_id, Stage::FirstPart, None);
                self.reached(*block_id, Stage::LastPart, None);
            }
            BlockEvent::Verdict { block_id, .. } => {
                self.reached(*block_id, Stage::Verdict, None);
            }
            BlockEvent::Retired { block_id } => {
                if let Some(stages) = &self.stages {
                    lock(stages).retired(block_id, Instant::now());
                }
            }
            _ => {}
        }
    }

    /// Runs `change` on the table, then resizes the table's lease to what the
    /// table now holds, under the same lock.
    fn change_table<R>(&self, change: impl FnOnce(&mut BlockTable) -> R) -> R {
        self.lock_table().change(change)
    }

    /// Record elapsed contention separately from work under the lock.
    /// Resolve and update metrics only after releasing the table.
    fn measured_change<R>(
        &self,
        kind: &'static str,
        change: impl FnOnce(&mut BlockTable) -> R,
    ) -> R {
        if !self.measure_table {
            return self.change_table(change);
        }
        let wait = Instant::now();
        let mut table = self.lock_table();
        let acquired = Instant::now();
        let result = table.change(change);
        drop(table);
        let held = acquired.elapsed();
        metrics::histogram!("zakura.p2p.bpv1.table.wait_seconds", "kind"=>kind)
            .record(acquired.saturating_duration_since(wait).as_secs_f64());
        metrics::histogram!("zakura.p2p.bpv1.table.hold_seconds", "kind"=>kind)
            .record(held.as_secs_f64());
        result
    }

    fn lock_proposer(&self) -> MutexGuard<'_, Leased<ProposerState>> {
        lock(&self.proposer)
    }

    /// Steps the proposer with `input`, then resizes the proposer's lease to
    /// what its prepared encodings hold, under the same lock.
    fn step_proposer(&self, input: ProposerInput) -> ProposerStep {
        self.lock_proposer().change(|proposer| proposer.step(input))
    }

    /// Steps the end of an encode with `input`, then releases the encode's
    /// `lease` under the proposer lock, once the proposer's lease covers the
    /// encoding. The proposer counts a new encode under the same lock before
    /// its lease is taken, so the shell never holds more encode leases than
    /// the proposer has encodes in flight (mem-5).
    fn finish_encode(&self, input: ProposerInput, lease: Option<PoolLease>) -> ProposerStep {
        let mut proposer = self.lock_proposer();
        let step = proposer.change(|proposer| proposer.step(input));
        drop(lease);
        step
    }

    fn lock_sessions(&self) -> MutexGuard<'_, HashMap<NodeId, LiveSession>> {
        lock(&self.sessions)
    }

    /// Returns the coinbase Merkle paths and body identity of `block` from the
    /// prepared template body its coinbase commits to.
    ///
    /// Returns `None` unless the template's txid path joins `block`'s coinbase
    /// to its header's Merkle root. The header then commits to the template's
    /// transactions, which BPv1 sends. The proposer checks the auth-data path
    /// against the header's block commitments.
    fn reuse_template_paths(
        &self,
        block: &Block,
        commitment_hash: [u8; 32],
        tx_count: u32,
    ) -> Option<(CoinbasePaths, [u8; 32])> {
        let (body_identity, paths) = self
            .lock_proposer()
            .prepared_paths(commitment_hash, tx_count)
            .map(|(body_identity, paths)| (body_identity, paths.clone()))?;
        let coinbase = block.transactions.first()?;
        check_txid_path(&block.header, coinbase, &paths.txid_siblings).ok()?;
        let coinbase = coinbase.zcash_serialize_to_vec().ok()?;
        Some((
            CoinbasePaths {
                coinbase,
                txid_siblings: paths.txid_siblings,
                auth_siblings: paths.auth_siblings,
            },
            body_identity,
        ))
    }

    fn record_pull_trace(&self, rec: PullTraceRecord) {
        let err_secs = (rec.observed_last_ms as f64 - rec.estimated_ms as f64) / 1_000.0;
        metrics::histogram!("zakura.p2p.bpv1.arrival_error.seconds").record(err_secs);
        tracing::debug!(
            peer = ?rec.peer,
            block_id = ?rec.block_id,
            stripe = rec.stripe,
            bytes = rec.bytes,
            rtt_ms = ?rec.rtt_ms,
            rate_bps = ?rec.rate_bps,
            estimated_ms = rec.estimated_ms,
            observed_first_ms = ?rec.observed_first_ms,
            observed_last_ms = rec.observed_last_ms,
            outcome = ?rec.outcome,
            "bpv1 pull completed"
        );
    }

    /// Sends `input` to `peer`'s session. With `session_gen`, only that
    /// session generation receives it. Returns `input` if no session took it.
    fn send_to(
        &self,
        peer: &NodeId,
        session_gen: Option<u64>,
        input: PeerInput,
    ) -> Result<(), PeerInput> {
        match self
            .lock_sessions()
            .get(peer)
            .filter(|sess| session_gen.is_none_or(|gen| gen == sess.session_gen))
        {
            Some(sess) => sess.inputs.send(input).map_err(|refused| refused.0),
            None => Err(input),
        }
    }

    /// Returns live sessions ordered for `broadcast`:
    /// - `BlockAdmitted`: sessions holding buffered early data wake first
    ///   (largest backlog first), then farthest RTT first, so buffered seed
    ///   parts enter proof verification ahead of idle sessions.
    /// - `Ready { push: true }` (holder push): farthest RTT first so high-RTT
    ///   peers enter the async run queue and QUIC send queue ahead of nearby
    ///   peers.
    fn ordered_broadcast_targets(
        &self,
        broadcast: &Broadcast,
    ) -> Vec<(NodeId, mpsc::UnboundedSender<PeerInput>)> {
        if broadcast.admits() {
            let mut targets: Vec<(usize, Duration, NodeId, mpsc::UnboundedSender<PeerInput>)> = {
                let sessions = self.lock_sessions();
                sessions
                    .iter()
                    .map(|(&peer, sess)| {
                        let early = sess.early_data_bytes.load(Ordering::Acquire);
                        let rtt = sess
                            .load
                            .as_ref()
                            .and_then(|load| load.borrow().min_rtt)
                            .unwrap_or(Duration::ZERO);
                        (early, rtt, peer, sess.inputs.clone())
                    })
                    .collect()
            };
            targets.sort_unstable_by(|a, b| {
                b.0.cmp(&a.0)
                    .then_with(|| b.1.cmp(&a.1))
                    .then_with(|| a.2.as_bytes().cmp(b.2.as_bytes()))
            });
            return targets
                .into_iter()
                .map(|(_, _, peer, inputs)| (peer, inputs))
                .collect();
        }
        if broadcast.is_push_ready() {
            let mut targets: Vec<(Duration, NodeId, mpsc::UnboundedSender<PeerInput>)> = {
                let sessions = self.lock_sessions();
                sessions
                    .iter()
                    .map(|(&peer, sess)| {
                        let rtt = sess
                            .load
                            .as_ref()
                            .and_then(|load| load.borrow().min_rtt)
                            .unwrap_or(Duration::ZERO);
                        (rtt, peer, sess.inputs.clone())
                    })
                    .collect()
            };
            targets.sort_unstable_by(|a, b| {
                b.0.cmp(&a.0)
                    .then_with(|| a.1.as_bytes().cmp(b.1.as_bytes()))
            });
            return targets
                .into_iter()
                .map(|(_, peer, inputs)| (peer, inputs))
                .collect();
        }
        self.lock_sessions()
            .iter()
            .map(|(&peer, sess)| (peer, sess.inputs.clone()))
            .collect()
    }

    /// Sends `broadcast` to every live session in its prioritized order.
    fn broadcast(&self, broadcast: &Broadcast) {
        if broadcast.admits() || broadcast.is_push_ready() {
            for (peer, inputs) in self.ordered_broadcast_targets(broadcast) {
                let _ = inputs.send(broadcast.input_for(&peer));
            }
            return;
        }
        for (peer, sess) in self.lock_sessions().iter() {
            #[cfg(test)]
            if let Some(p) = session_replay::probe() {
                p.sent.fetch_add(1, Ordering::Relaxed);
            }
            let _ = sess.inputs.send(broadcast.input_for(peer));
        }
    }

    /// Picks when each session may send the metadata pieces of `broadcast`.
    fn schedule_hints(&self, broadcast: &mut Broadcast) {
        let Some((block_id, bytes)) = broadcast.hints() else {
            return;
        };
        let Some(proposer) = self.lock_table().proposer_of(&block_id) else {
            return;
        };
        if proposer != self.local_node && !self.hint_schedule.orders_relays() {
            return;
        }
        let loads: Vec<_> = {
            let sessions = self.lock_sessions();
            let readers = sessions.iter().filter(|(_, session)| session.split);
            readers
                .map(|(&peer, session)| (peer, session.load.as_ref().map(|load| *load.borrow())))
                .collect()
        };
        let table = self.lock_table();
        let peers = loads
            .into_iter()
            .filter(|(peer, _)| *peer != proposer)
            .map(|(id, load)| HintPeer {
                id,
                rtt: load.and_then(|load| load.min_rtt),
                ready: !table.paths().is_degraded(&id)
                    && load.is_some_and(|load| has_headroom(&load, bytes)),
            })
            .collect();
        drop(table);
        let now = Instant::now();
        let starts = if proposer == self.local_node {
            self.hint_schedule.own(peers, now)
        } else {
            let later = now + self.have_pacing.delay;
            self.hint_schedule.relayed(peers, now, later)
        };
        for (peer, start) in &starts {
            tracing::debug!(target: "bpv1_stage", %block_id, local = ?self.local_node, ?peer,
                hold_us = start.saturating_duration_since(now).as_micros(), "hints_scheduled");
        }
        broadcast.schedule_hints(starts);
    }

    /// Closes `peer`'s connection for a protocol violation on `stream_kind`
    /// if `session_gen` still owns it (`bpv1-61`).
    fn protocol_close(&self, peer: &NodeId, session_gen: u64, stream_kind: u16, row: Bpv1CloseRow) {
        let connection = self
            .lock_sessions()
            .get(peer)
            .filter(|sess| sess.session_gen == session_gen)
            .map(|sess| sess.connection.clone());
        if let Some(connection) = connection {
            record_close_metric(row.cause(stream_kind));
            connection.cancel();
        }
    }

    /// Queues `input` on its [`DriverLane`] for the driver, the sole
    /// ordered executor of `BlockTable` transitions.
    fn drive(&self, input: BlockInput) {
        self.driver_tx
            .send_input(&self.driver_urgent_tx, input, None);
    }

    /// Whether a template of layout `coding` announces its hints in pieces.
    /// Every live peer must read them, because no older peer can check the
    /// commitment that such a template mines.
    fn proposes_split(&self, coding: &Coding) -> bool {
        Manifest::can_split(coding, self.split_entries)
            && self.lock_sessions().values().all(|session| session.split)
    }

    fn collect_peer_states(&self) -> Vec<PullPeerState> {
        let snaps: Vec<Arc<Mutex<PullPeerState>>> = self
            .lock_sessions()
            .values()
            .map(|s| s.snapshot.clone())
            .collect();
        snaps.into_iter().map(|s| *lock(&s)).collect()
    }

    /// Executes `outputs` of a proposer step in order.
    fn run_proposer_outputs(self: &Arc<Self>, outputs: Vec<ProposerOutput>) {
        let mut seed_block = None;
        for out in outputs {
            match out {
                ProposerOutput::AdmitSolvedLocal {
                    height,
                    envelope,
                    parts,
                } => {
                    seed_block = (self.seed_pacing.get().is_some()
                        && envelope.proposer_node == self.local_node
                        && !envelope.is_compact()
                        && super::proposer::cold_mesh(&envelope.coding)
                        && super::compact::private_switch("WAVE_TREE"))
                    .then_some(envelope.block_id);
                    self.apply_block_input(BlockInput::BlockAdmittedLocal {
                        height,
                        envelope,
                        parts,
                    });
                }
                ProposerOutput::QueueSeeds {
                    peer,
                    block_id,
                    seeds,
                    copies,
                    hold,
                } => {
                    for seed in seeds.iter().filter(|_| hold.is_zero()) {
                        let deal = match seed.deal {
                            SeedDeal::One => "1",
                            SeedDeal::Two => "2",
                            SeedDeal::Direct => "direct",
                        };
                        // Widening usize to u64 is lossless on supported 64-bit targets.
                        metrics::counter!("zakura.p2p.bpv1.seed.bytes", "deal" => deal)
                            .increment(seed.part.wire_payload().len() as u64);
                        tracing::debug!(target: "bpv1_stage", %block_id, ?peer,
                            index = seed.part.index(), deal, "seed_queued");
                    }
                    let start = seed_block == Some(block_id) && hold.is_zero() && !seeds.is_empty();
                    let seeds = seeds
                        .into_iter()
                        .map(|seed| Seed {
                            part: seed.part,
                            relay: seed.relay,
                        })
                        .collect();
                    let queued = self.send_to(
                        &peer,
                        None,
                        PeerInput::Seeds(Seeds {
                            block_id,
                            seeds,
                            copies,
                            hold,
                        }),
                    );
                    if start && queued.is_ok() {
                        seed_block = None;
                        if self
                            .seed_pacing
                            .get()
                            .is_some_and(|control| control.begin())
                        {
                            tracing::info!(target: "bpv1_stage", %block_id,
                                "private proposer socket pacing 7800 Mbps for 380 ms");
                        }
                    }
                }
                ProposerOutput::StartEncode { .. } | ProposerOutput::SetCommitment { .. } => {}
            }
        }
    }

    fn apply_block_input(self: &Arc<Self>, input: BlockInput) {
        self.apply_leased_input(input, None);
    }

    fn apply_leased_input(self: &Arc<Self>, input: BlockInput, lease: Option<PoolLease>) {
        let kind = match &input {
            BlockInput::PeerAnnounced { .. } => "offer",
            BlockInput::InsertPart { .. } => "insert",
            BlockInput::PushFlagged { .. } => "flag",
            _ => "other",
        };
        let step = self.measured_change(kind, |table| {
            step_block_table(table, &*self.fallback, Instant::now(), input)
        });
        // The table now funds installed parts. Free the worker slot before
        // dispatch can start replacement work.
        drop(lease);
        self.dispatch_block_step(step);
    }

    fn dispatch_block_step(self: &Arc<Self>, step: BlockStep) {
        if let Some((block_id, ordinal, payload)) = step.stream_source {
            let handle = lock(&self.streams).get(&block_id).cloned();
            if let Some(handle) = handle {
                handle.push_source(ordinal, payload);
            }
        }
        for event in step.events {
            self.track_uploads(&event);
            self.track_stages(&event);
            record_block_event(&event);
        }
        // Reserve verification guards before spawning any output in this step so
        // `StripeJob::Check` emitted alongside `SubmitVerifier` waits until
        // verification finishes instead of competing on the shared Rayon pool.
        let mut verification_guards: VecDeque<VerificationGuard> = step
            .outputs
            .iter()
            .filter(|output| {
                matches!(
                    output,
                    BlockOutput::SubmitVerifier { .. } | BlockOutput::VerifyPoolBody { .. }
                )
            })
            .map(|_| self.stripe_jobs.begin_verification())
            .collect();
        for output in step.outputs {
            #[cfg(test)]
            if let Some(p) = session_replay::probe() {
                if let BlockOutput::PartReady { push: false, .. } = &output {
                    p.ready.fetch_add(1, Ordering::Relaxed);
                }
            }
            self.execute_block_output(output, &mut verification_guards);
        }
    }

    /// Records a retired block's uploaded part bytes over its body size.
    fn track_uploads(&self, event: &BlockEvent) {
        if let Some((uploaded, body_bytes)) = self.uploads.on_event(event) {
            if body_bytes > 0 {
                // Byte counts stay far below 2^53, so the f64 ratio is exact enough.
                let ratio = uploaded as f64 / body_bytes as f64;
                metrics::histogram!("zakura.p2p.bpv1.upload.bytes_over_body").record(ratio);
            }
        }
    }

    /// The pool that compact blocks may use, unless it is empty.
    fn compact_snapshot(&self) -> Option<Arc<zakura_node_services::mempool::port::PoolSnapshot>> {
        self.pool
            .as_ref()
            .filter(|_| self.compact_reuse.load(Ordering::Acquire))
            .and_then(|pool| pool.snapshot())
            .filter(|snapshot| snapshot.active && !snapshot.is_empty())
    }

    /// Looks up one piece's hints in the pool, before the block's other hints
    /// are here. Without a pool or a lease for the transactions, the lookup of
    /// the whole block does the work.
    fn lookup_hints(
        self: &Arc<Self>,
        block_id: block::Hash,
        coding: Coding,
        run: super::split::HintRun,
    ) {
        let Some((snapshot, lease)) = self.compact_snapshot().zip(self.memory.lease(run.bytes))
        else {
            return;
        };
        let node = Arc::clone(self);
        drop(task::spawn_blocking_named("bpv1-hint-lookup", move || {
            node.reached(block_id, Stage::LookupStarted, None);
            let hits = super::compact::PieceHits::find(&coding, run, Some(lease), |hint| {
                snapshot.hinted(hint).map(|tx| &tx.transaction)
            });
            drop(snapshot);
            let peer_states = if hits.missing_parts.is_empty() {
                Vec::new()
            } else {
                node.collect_peer_states()
            };
            node.drive(BlockInput::HintsLookedUp {
                block_id,
                hits: Arc::new(hits),
                peer_states,
            });
        }));
    }

    /// Looks up a block's hints in the pool and gives the table what the pool
    /// holds of the body at once. The worker then rebuilds the parts that the
    /// pool covers, which this node or its peers may still need.
    fn start_compact(
        self: &Arc<Self>,
        (work_id, block_id): (super::blocks::WorkId, block::Hash),
        coding: Coding,
        (part_root, tree): ([u8; 32], Option<Arc<PartTree>>),
        (compact, known): (super::compact::Compact, Vec<Arc<super::compact::PieceHits>>),
        (normal, urgent): (DriverTx, DriverTx),
    ) {
        let started = Instant::now();
        let Some((snapshot, lease)) = self.compact_snapshot().and_then(|snapshot| {
            self.memory
                .lease(super::memory::COMPACT_WORK_BYTES)
                .map(|lease| (snapshot, lease))
        }) else {
            normal.send_input(
                &urgent,
                BlockInput::CompactDone {
                    work_id,
                    parts: Vec::new(),
                    peer_states: self.collect_peer_states(),
                },
                None,
            );
            return;
        };
        metrics::histogram!("zakura.p2p.bpv1.compact.snapshot.seconds")
            .record(started.elapsed().as_secs_f64());
        let node = Arc::clone(self);
        metrics::counter!("zakura.p2p.bpv1.compact.jobs").increment(1);
        drop(task::spawn_named("bpv1-compact", async move {
            let worker = Arc::clone(&node);
            let found = (normal.clone(), urgent.clone());
            let looked_up = task::spawn_blocking_named("bpv1-compact-lookup", move || {
                let lookup = Instant::now();
                worker.reached(block_id, Stage::LookupStarted, None);
                let matches = compact.lookup_rest(&coding, &known, |hint| {
                    snapshot.hinted(hint).map(|tx| &tx.transaction)
                });
                drop((snapshot, known));
                // The block takes the lease that an assembled block needs. Without
                // one, only the parts can complete the block.
                let body = worker
                    .memory
                    .lease(ASSEMBLED_BLOCK_BYTES)
                    .and_then(|lease| compact.body(&coding, &matches, Some(lease)));
                metrics::histogram!("zakura.p2p.bpv1.compact.lookup.seconds")
                    .record(lookup.elapsed().as_secs_f64());
                worker.reached(block_id, Stage::LookupFinished, None);
                let mut released = None;
                if let Some(mut body) = body {
                    // A whole body can still fill the gaps of a peer.
                    let gaps = worker.pool_slices || !body.missing_parts.is_empty();
                    if worker.slices != SliceUse::Never && gaps {
                        body.prepare_slices(&coding, &compact, worker.tx_holders.as_ref());
                    }
                    metrics::histogram!("zakura.p2p.bpv1.compact.missing.parts")
                        .record(body.missing_parts.len() as f64);
                    let (normal, urgent) = found;
                    let peer_states = if body.missing_parts.is_empty() {
                        released = Some(body.released());
                        Vec::new()
                    } else {
                        worker.collect_peer_states()
                    };
                    normal.send_input(
                        &urgent,
                        BlockInput::PoolBodyFound {
                            work_id,
                            body,
                            peer_states,
                        },
                        None,
                    );
                }
                (compact, matches, lease, released)
            })
            .await;
            let rebuilt = match looked_up {
                Ok((compact, matches, lease, released)) => {
                    // Only peers need the parts of a body that the pool holds whole. The verifier
                    // needs the CPUs first, but only for as long as peers wait for a rebuild.
                    if let Some(released) = released {
                        let _ = time::timeout(rebuild_time(&coding), released).await;
                    }
                    task::spawn_blocking_named("bpv1-compact-rebuild", move || {
                        let rebuild = Instant::now();
                        let parts = compact.rebuild(&coding, &part_root, tree.as_ref(), matches);
                        metrics::histogram!("zakura.p2p.bpv1.compact.rebuild.seconds")
                            .record(rebuild.elapsed().as_secs_f64());
                        metrics::histogram!("zakura.p2p.bpv1.compact.verified.parts")
                            .record(parts.len() as f64);
                        let bytes: usize = parts.iter().map(|part| part.wire_payload().len()).sum();
                        metrics::histogram!("zakura.p2p.bpv1.compact.verified.bytes")
                            .record(bytes as f64);
                        (parts, Some(lease))
                    })
                    .await
                }
                Err(error) => Err(error),
            };
            let (parts, lease) = rebuilt.unwrap_or_else(|error| {
                tracing::warn!(?error, "BPv1 compact worker failed");
                (Vec::new(), None)
            });
            metrics::histogram!("zakura.p2p.bpv1.compact.job.seconds")
                .record(started.elapsed().as_secs_f64());
            normal.send_input(
                &urgent,
                BlockInput::CompactDone {
                    work_id,
                    parts,
                    peer_states: node.collect_peer_states(),
                },
                lease,
            );
        }));
    }

    /// Hands an assembled block to the consensus verifier and waits for its verdict.
    async fn verify_block(
        &self,
        work_id: super::blocks::WorkId,
        block_id: block::Hash,
        block: Result<
            zakura_node_services::block_memory::OwnedBlock,
            zakura_node_services::block_memory::AdmissionFailure,
        >,
    ) -> VerifierVerdict {
        self.reached(block_id, Stage::Body, None);
        let verdict = match block {
            Ok(owned) => {
                tracing::info!(target: "bpv1_measure", %block_id, "bpv1_verifier_intake");
                self.verifier.submit(owned, work_id).await
            }
            // Distinct local decoded-pool capacity outcome.
            Err(_) => VerifierVerdict::LocalCapacity,
        };
        tracing::info!(target: "bpv1_measure", %block_id, ?verdict, "bpv1_verifier_result");
        verdict
    }

    fn execute_block_output(
        self: &Arc<Self>,
        output: BlockOutput,
        verification_guards: &mut VecDeque<VerificationGuard>,
    ) {
        if let BlockOutput::MetaRejected {
            block_id,
            peer,
            session_gen,
        } = &output
        {
            tracing::debug!(target: "bpv1_stage", %block_id, ?peer, session_gen,
                "header_meta_rejected");
        }
        match &output {
            BlockOutput::PublishAdmitted { admitted }
                if !admitted.as_proposer
                    && super::compact::private_switch("WAVE_STREAM_VERIFY") =>
            {
                if let Bpv1Message::HeaderMeta {
                    header,
                    binding,
                    coding,
                    ..
                }
                | Bpv1Message::HeaderAnnounce {
                    header,
                    binding,
                    coding,
                    ..
                } = admitted.header_meta.as_ref()
                {
                    if let Some(handle) = self.verifier.start_stream(
                        self.profile,
                        admitted.block_id,
                        header.clone(),
                        binding.coinbase.clone(),
                        *coding,
                    ) {
                        lock(&self.streams).insert(admitted.block_id, handle);
                    }
                }
            }
            BlockOutput::CheckHints { block_id, .. } => {
                self.reached(*block_id, Stage::Hints, None);
            }
            BlockOutput::PublishRetire { block_id, .. } => {
                if let Some(handle) = lock(&self.streams).remove(block_id) {
                    handle.abort();
                }
            }
            _ => {}
        }
        match route_block_output(output) {
            BlockRoute::Peer {
                peer,
                session_gen,
                input,
            } => {
                if let Err(input) = self.send_to(&peer, session_gen, input) {
                    // The driver reads the pull capacities when it takes the
                    // release.
                    if let Some(release) = refused_grant(peer, session_gen, input, Vec::new) {
                        self.drive(release);
                    }
                }
            }
            BlockRoute::Broadcast(mut broadcast) => {
                if !self.hint_schedule.is_off() {
                    self.schedule_hints(&mut broadcast);
                }
                self.broadcast(&broadcast);
                if broadcast.admits() {
                    self.driver_tx.send(DriverMsg::WakeTick);
                }
            }
            BlockRoute::Shell(output) => self.run_shell_output(output, verification_guards),
        }
    }

    /// Runs one [`BlockRoute::Shell`] output.
    fn run_shell_output(
        self: &Arc<Self>,
        output: BlockOutput,
        verification_guards: &mut VecDeque<VerificationGuard>,
    ) {
        match output {
            BlockOutput::AdmitHeader {
                work_id,
                block_id,
                header_bytes,
                from_peer,
                session_gen,
            } => {
                tracing::debug!(target: "bpv1_stage", %block_id, peer = ?from_peer,
                    session_gen, work_id = work_id.0, "header_admission_queued");
                let Some(header) = parse_header(&header_bytes) else {
                    self.drive(BlockInput::HeaderAdmitted {
                        work_id,
                        result: super::blocks::HeaderAdmissionResult::PeerInvalid,
                    });
                    return;
                };
                let node = Arc::clone(self);
                let header = Arc::new(header);
                drop(task::spawn_named("bpv1-admit-header", async move {
                    tracing::debug!(target: "bpv1_stage", %block_id, peer = ?from_peer,
                        session_gen, work_id = work_id.0, "header_admission_started");
                    let result = node
                        .header_admission
                        .admit(header, from_peer, session_gen, work_id)
                        .await;
                    tracing::debug!(target: "bpv1_stage", %block_id, peer = ?from_peer,
                        session_gen, work_id = work_id.0, ?result, "header_admission_result");
                    node.reached(block_id, Stage::HeaderChecked, None);
                    node.drive(BlockInput::HeaderAdmitted { work_id, result });
                }));
            }
            BlockOutput::CheckUnknownParent {
                work_id,
                block_id,
                envelope,
                top,
            } => {
                let node = Arc::clone(self);
                drop(task::spawn_named("bpv1-check-unknown-parent", async move {
                    let verdict = check_unknown_parent(&node, envelope, top).await;
                    tracing::debug!(target: "bpv1_stage", %block_id,
                        work_id = work_id.0, ?verdict, "unknown_parent_checked");
                    node.drive(BlockInput::UnknownParentChecked { work_id, verdict });
                }));
            }
            BlockOutput::VerifyCommitment {
                work_id,
                block_id,
                height,
                envelope,
            } => {
                let node = Arc::clone(self);
                drop(task::spawn_named("bpv1-verify-commit", async move {
                    tracing::debug!(target: "bpv1_stage", %block_id,
                        work_id = work_id.0, "commitment_check_started");
                    let network = node.network.clone();
                    let chain_id = node.chain_id;
                    let checked = match task::spawn_blocking(move || {
                        verify_envelope_commitment(&network, Height(height), chain_id, &envelope)
                    })
                    .await
                    {
                        Ok(checked) => checked,
                        // The check ends early only by panicking on the
                        // peer's envelope or at shutdown. A rerun on the
                        // runtime worker would panic there too, so the
                        // envelope fails.
                        Err(error) => {
                            tracing::warn!(%block_id, %error, "BPv1 commitment check did not finish");
                            None
                        }
                    };
                    tracing::debug!(target: "bpv1_stage", %block_id,
                        work_id = work_id.0, ok = checked.is_some(), "commitment_check_finished");
                    // decision-26: admission picks the `Have` initial group
                    // among the live peers.
                    let peers: Vec<NodeId> = node.lock_sessions().keys().copied().collect();
                    let rng_seed = zakura_rt::rand::rng().random::<u64>();
                    node.drive(BlockInput::CommitmentChecked {
                        work_id,
                        ok: checked.is_some(),
                        tree: checked.flatten(),
                        peers,
                        rng_seed,
                    });
                }));
            }
            BlockOutput::ClosePeer {
                peer,
                session_gen,
                row,
            } => {
                // Blocks close only for `HeaderMeta` rows 3 and 4, read on data.
                self.protocol_close(&peer, session_gen, BPV1_DATA_KIND, row);
            }
            BlockOutput::ClaimBody { .. }
            | BlockOutput::ExtendBodyClaim { .. }
            | BlockOutput::ReleaseBodyClaim { .. } => {
                unreachable!("step_block_table applies body-claim outputs under the table lock")
            }
            BlockOutput::StartCompact {
                work_id,
                block_id,
                coding,
                part_root,
                compact,
                tree,
                known,
            } => self.start_compact(
                (work_id, block_id),
                coding,
                (part_root, tree),
                (compact, known),
                (self.driver_tx.clone(), self.driver_urgent_tx.clone()),
            ),
            BlockOutput::CheckHints {
                block_id,
                work_id,
                coding,
                part_root,
                compact,
            } => {
                let node = Arc::clone(self);
                drop(task::spawn_blocking_named("bpv1-hint-tree", move || {
                    let tree = compact.checked_tree(&coding, &part_root).map(Arc::new);
                    node.drive(BlockInput::HintsChecked {
                        block_id,
                        work_id,
                        tree,
                        peer_states: node.collect_peer_states(),
                    });
                }));
            }
            BlockOutput::HintsRefused { block_id } => self.drive(BlockInput::HintsRefused {
                block_id,
                peer_states: self.collect_peer_states(),
            }),
            BlockOutput::LookupHints {
                block_id,
                coding,
                run,
            } => self.lookup_hints(block_id, coding, run),
            BlockOutput::StartStripeJob {
                deadline,
                work_id,
                kind,
                block_id,
                stripe,
                coding,
                enc_id,
                held,
            } => {
                let node = Arc::clone(self);
                let label = match kind {
                    StripeJob::Decode => "decode",
                    StripeJob::Check => "check",
                };
                // The `check` share is the all-systematic fast-path rate (decision-10).
                metrics::counter!("zakura.p2p.bpv1.stripe.jobs", "kind" => label).increment(1);
                #[cfg(test)]
                let spawned = Instant::now();
                drop(task::spawn_named("bpv1-stripe-job", async move {
                    let wait = std::time::Instant::now();
                    #[cfg(test)]
                    if let Some(p) = session_replay::probe() {
                        p.sample("dispatch", spawned.elapsed());
                    }
                    let _permit = if super::compact::private_switch("WAVE_DECODE_AGE") {
                        node.stripe_jobs
                            .acquire_ranked(kind, Some(DecodeOrder::Deadline(deadline)))
                            .await
                    } else if super::compact::private_switch("WAVE_PREFIX_GATE") {
                        node.stripe_jobs
                            .acquire_ranked(kind, Some(DecodeOrder::Prefix(block_id, stripe)))
                            .await
                    } else {
                        node.stripe_jobs.acquire(kind).await
                    };
                    if matches!(kind, StripeJob::Check)
                        && matches!(
                            node.lock_table().block_phase(&block_id),
                            None | Some(BlockPhase::Retired | BlockPhase::Fallback)
                        )
                    {
                        drop(held);
                        node.drive(BlockInput::StripeJobDone {
                            work_id,
                            block_id,
                            stripe,
                            result: Err(()),
                        });
                        return;
                    }
                    let wait_us = wait.elapsed().as_micros();
                    #[cfg(test)]
                    if let Some(p) = session_replay::probe() {
                        p.sample("gate", wait.elapsed());
                    }
                    tracing::debug!(target: "bpv1_stage", %block_id, stripe, job = label,
                        "stripe_job_started");
                    let started = Instant::now();
                    metrics::gauge!("zakura.p2p.bpv1.work.leases", "kind" => label).increment(1.0);
                    let coders = Arc::clone(&node.coders);
                    let res = task::spawn_blocking(move || {
                        #[cfg(test)]
                        if let Some(p) = session_replay::probe() {
                            p.sample("worker", started.elapsed());
                        }
                        decode_and_check_stripe(&coding, &enc_id, stripe, &held, &coders)
                            .map_err(|_| ())
                    })
                    .await
                    .unwrap_or(Err(()));
                    #[cfg(test)]
                    if let Some(p) = session_replay::probe() {
                        assert!(res.is_ok());
                        lock(&p.finished).push((stripe, p.us()));
                    }
                    eprintln!(
                        "BPJOB {block_id} {stripe} {label} {wait_us} {}",
                        started.elapsed().as_micros()
                    );
                    metrics::gauge!("zakura.p2p.bpv1.work.leases", "kind" => label).decrement(1.0);
                    tracing::debug!(target: "bpv1_stage", %block_id, stripe, job = label,
                        ok = res.is_ok(), duration_ms = started.elapsed().as_millis(),
                        "stripe_job_finished");
                    // An urgent input: the result gates the block's assembly.
                    node.drive(BlockInput::StripeJobDone {
                        work_id,
                        block_id,
                        stripe,
                        result: res,
                    });
                }));
            }
            BlockOutput::VerifyPoolBody {
                work_id,
                block_id,
                header_bytes,
                coinbase_bytes,
                coding,
                body,
                parts,
            } => {
                let node = Arc::clone(self);
                let verification_guard = verification_guards
                    .pop_front()
                    .expect("dispatch_block_step reserved one verification guard per submission");
                let stream = lock(&self.streams).remove(&block_id);
                let missing = parts.len();
                drop(task::spawn_named("bpv1-verify-pool-body", async move {
                    let profile = node.profile;
                    let assembled = task::spawn_blocking(move || {
                        let block = assemble_from_pool(
                            &profile,
                            &header_bytes,
                            &coding,
                            &coinbase_bytes,
                            &body,
                            &parts,
                        );
                        (block, body)
                    })
                    .await;
                    let verdict = match assembled {
                        // The lease in `_body` covers the block until its verdict.
                        Ok((Some(block), _body)) => {
                            trace_assembled(block_id);
                            tracing::info!(%block_id, missing, "compact_pool_submit");
                            if let Some(handle) = stream {
                                if missing > 0 {
                                    handle.publish_partial().await;
                                } else {
                                    handle.abort();
                                }
                            }
                            let owned = node
                                .body_store
                                .admit_from_mempool(block.header, block.transactions);
                            node.verify_block(work_id, block_id, owned).await
                        }
                        Ok((None, _)) => VerifierVerdict::RootMismatch,
                        // The assembly task ended without a result, which says
                        // nothing about the body.
                        Err(_) => VerifierVerdict::LocalCapacity,
                    };
                    drop(verification_guard);
                    node.drive(BlockInput::VerifierVerdict {
                        work_id,
                        block_id,
                        verdict,
                    });
                }));
            }
            BlockOutput::StripeSourcesReady {
                block_id,
                stripe,
                sources,
            } => {
                let handle = lock(&self.streams).get(&block_id).cloned();
                if let Some(handle) = handle {
                    handle.push_stripe(stripe as usize, sources);
                }
            }
            BlockOutput::SubmitVerifier {
                work_id,
                block_id,
                header_bytes,
                coinbase_bytes,
                coding,
                layout,
                stripe_sources,
            } => {
                let node = Arc::clone(self);
                let stream_handle = lock(&self.streams).remove(&block_id);
                let verification_guard = verification_guards
                    .pop_front()
                    .expect("dispatch_block_step reserved one verification guard per submission");
                drop(task::spawn_named("bpv1-assemble-verify", async move {
                    let verification_guard = verification_guard;
                    // The lease covers the assembled block until its verdict.
                    // Without one, the block falls back as a local limit.
                    let Some(assembled_lease) = node.memory.lease(ASSEMBLED_BLOCK_BYTES) else {
                        if let Some(handle) = stream_handle {
                            handle.abort();
                        }
                        drop(verification_guard);
                        node.drive(BlockInput::VerifierVerdict {
                            work_id,
                            block_id,
                            verdict: VerifierVerdict::LocalCapacity,
                        });
                        return;
                    };
                    let streamed = match stream_handle {
                        Some(handle) => handle.finish(stripe_sources.clone()).await,
                        None => None,
                    };
                    let verdict = if let Some((header, transactions)) = streamed {
                        trace_assembled(block_id);
                        node.drive(BlockInput::BlockAssembled { work_id, block_id });
                        let owned = node.body_store.admit_from_mempool(header, transactions);
                        node.verify_block(work_id, block_id, owned).await
                    } else {
                        let profile = node.profile;
                        let assembled = task::spawn_blocking(move || {
                            let parallel = super::compact::private_switch("WAVE_COLD_PARSE");
                            let layout = layout.as_ref().filter(|_| parallel);
                            assemble_body_with_options(
                                &profile,
                                &header_bytes,
                                &coding,
                                &coinbase_bytes,
                                &stripe_sources,
                                layout,
                                parallel,
                            )
                            .ok()
                        })
                        .await;
                        match assembled {
                            // The assembly task ended without a result, which says
                            // nothing about the body. The table still needs a
                            // verdict to end verification and free the slot.
                            Err(_) => VerifierVerdict::LocalCapacity,
                            Ok(Some(AssembledBody::Unmined(pool_block))) => {
                                trace_assembled(block_id);
                                node.drive(BlockInput::BlockAssembled { work_id, block_id });
                                let owned = node
                                    .body_store
                                    .admit_from_mempool(pool_block.header, pool_block.transactions);
                                node.verify_block(work_id, block_id, owned).await
                            }
                            Ok(Some(AssembledBody::Block(block))) => {
                                trace_assembled(block_id);
                                // BlockTable sends BlockDone only after canonical assembly succeeds.
                                node.drive(BlockInput::BlockAssembled { work_id, block_id });
                                let owned = node.body_store.admit_assembled(block);
                                node.verify_block(work_id, block_id, owned).await
                            }
                            Ok(None) => VerifierVerdict::RootMismatch,
                        }
                    };
                    // Validation work is finished; release deferred stripe checks now.
                    drop(verification_guard);
                    // The verdict frees the block's slot, so the lease ends
                    // first and the slot's next block finds it free.
                    drop(assembled_lease);
                    node.drive(BlockInput::VerifierVerdict {
                        work_id,
                        block_id,
                        verdict,
                    });
                }));
            }
            routed => unreachable!("route_block_output keeps {routed:?} off the shell"),
        }
    }
}

/// Records when this node held `block`'s whole body, for the experiment's scorer.
fn trace_assembled(block_id: block::Hash) {
    let utc = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    if let Some(dir) = std::env::var_os("TIP_TRACE") {
        use std::io::Write as _;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(std::path::PathBuf::from(dir).join("bpbody.log"))
            .expect("trace file");
        writeln!(file, "{} {utc} {block_id}", std::process::id()).expect("trace write");
    }
    tracing::info!(target: "bpv1_measure", %block_id, "bpv1_body_assembled");
}

/// The part tree that `envelope`'s hints describe, if it has any. `None` unless
/// its coinbase commits its layout under `chain_id` at `admitted_height`
/// (bpv1-2, check-3).
pub(super) fn verify_envelope_commitment(
    network: &Network,
    admitted_height: Height,
    chain_id: [u8; 32],
    envelope: &MetaEnvelope,
) -> Option<Option<Arc<PartTree>>> {
    let header = parse_header(&envelope.header_bytes)?;
    let fields = CommitmentFields {
        compact: envelope.compact.clone(),
        manifest: envelope.manifest.clone(),
        chain_id,
        profile_id: W2_PROFILE_ID,
        coding: envelope.coding,
        part_root: envelope.part_root,
        proposer_node: envelope.proposer_node,
    };
    let (_, tree) = verify_commitment(
        network,
        admitted_height,
        &header,
        &envelope.binding,
        &fields,
    )
    .ok()?;
    Some(tree.map(Arc::new))
}

/// Runs the checks on `envelope`, whose parent header is unknown, in their
/// order: the binding, height, and proof-of-work checks on a blocking thread,
/// because they decode and hash an untrusted coinbase before any proof of
/// work, then the target bound.
async fn check_unknown_parent(
    node: &SharedNode,
    envelope: Box<MetaEnvelope>,
    top: u32,
) -> UnknownParentVerdict {
    let network = node.network.clone();
    let checked = task::spawn_blocking(move || {
        let header = parse_header(&envelope.header_bytes).ok_or(UnknownParentVerdict::Invalid(
            Bpv1CloseRow::Row3InvalidHeader,
        ))?;
        let height = check_binding_and_height(&header, &envelope, top)?;
        let target = check_proof_of_work(&network, &header)?;
        Ok::<_, UnknownParentVerdict>((height, target))
    })
    .await;
    let (height, target) = match checked {
        Ok(Ok(checked)) => checked,
        Ok(Err(verdict)) => return verdict,
        // A check that never finished faults no peer: block sync owns the block.
        Err(_) => return UnknownParentVerdict::Drop,
    };
    let bound = if target_bound_applies(&node.network, height) {
        node.header_admission.target_bound().await
    } else {
        None
    };
    check_target_bound(&node.network, target, height, bound)
}

/// Cloneable control & proposer handle for a running [`Bpv1Service`].
#[derive(Clone, Debug)]
pub struct Bpv1Handle {
    node: Arc<SharedNode>,
}

/// Choose the format before the template commits to its hints.
pub(super) fn use_compact_template(coding: &Coding) -> bool {
    super::compact::Compact::should_propose(coding)
        && !(super::proposer::cold_mesh(coding)
            && super::compact::private_switch("WAVE_COLD_PLAIN"))
}

fn template_key(identity: [u8; 32], form: MetaForm) -> [u8; 32] {
    match form {
        MetaForm::Plain | MetaForm::Parity => identity,
        MetaForm::Compact => blake3::derive_key("Zakura BPv1 compact template", &identity),
        MetaForm::Split => blake3::derive_key("Zakura BPv1 split template", &identity),
    }
}

/// Cover the paths and optional extension until the proposer owns them.
fn encoding_charge(coding: Coding, form: MetaForm) -> u64 {
    let hints = || super::compact::Compact::size(&coding).unwrap_or_default();
    let metadata = match form {
        MetaForm::Plain | MetaForm::Parity => 0,
        MetaForm::Compact => hints(),
        MetaForm::Split => hints().saturating_add(super::split::MAX_MANIFEST_BYTES),
    };
    coding
        .encoded_bytes()
        .saturating_add(super::memory::MAX_ENCODING_PATH_BYTES)
        .saturating_add(u64::try_from(metadata).expect("metadata fits in a frame"))
}

/// The body after a solved block's coinbase, as BPv1 keys its encoding.
struct SolvedBody {
    /// [`compute_body_identity`] of the body.
    identity: [u8; 32],
    /// The body serialized from the block's own transactions, or `None` when
    /// the identity came from server template bytes or a prepared template.
    own_bytes: Option<Vec<u8>>,
}

/// Builds `block`'s coinbase Merkle paths and the identity of its body after
/// the coinbase by hashing every transaction.
///
/// `server_transactions` holds the serialized transactions of the server
/// template that `block` came from, if any, so the body is not serialized
/// again.
fn hash_solved_body(
    block: &Block,
    block_id: block::Hash,
    tx_count: u32,
    server_transactions: Option<&[u8]>,
) -> Option<(CoinbasePaths, SolvedBody)> {
    let cb_paths = coinbase_paths(block).ok()?;
    let prepared_body = server_transactions.and_then(|bytes| {
        prepared_body_after_coinbase(bytes, block.transactions.len(), &cb_paths.coinbase)
    });
    let body = match prepared_body {
        Some(body) => {
            tracing::debug!(
                target: "bpv1_stage",
                %block_id,
                body_bytes = body.len(),
                "prepared_server_body_reused"
            );
            SolvedBody {
                identity: compute_body_identity(tx_count, body),
                own_bytes: None,
            }
        }
        None => {
            let body = serialize_body_after_coinbase(block)?;
            SolvedBody {
                identity: compute_body_identity(tx_count, &body),
                own_bytes: Some(body),
            }
        }
    };
    Some((cb_paths, body))
}

/// Serializes `block`'s transactions after its coinbase.
fn serialize_body_after_coinbase(block: &Block) -> Option<Vec<u8>> {
    let mut body = Vec::new();
    for tx in block.transactions.iter().skip(1) {
        tx.zcash_serialize(&mut body).ok()?;
    }
    Some(body)
}

/// Returns the transaction bytes BPv1 encodes from a resolved server template.
fn prepared_body_after_coinbase<'a>(
    mut transactions: &'a [u8],
    count: usize,
    coinbase: &[u8],
) -> Option<&'a [u8]> {
    let stored_count = CompactSizeMessage::zcash_deserialize(&mut transactions).ok()?;
    if usize::from(stored_count) != count {
        return None;
    }
    transactions.strip_prefix(coinbase)
}

impl Bpv1Handle {
    /// When `block_id` reached each stage here. Empty without a trace.
    #[cfg(test)]
    pub(super) fn block_stages(
        &self,
        block_id: &block::Hash,
    ) -> Vec<(&'static str, Option<Instant>)> {
        self.node
            .stages
            .as_ref()
            .map_or_else(Vec::new, |stages| lock(stages).times(block_id))
    }

    /// One block's repair traffic at this node, if it traces blocks.
    #[cfg(all(test, not(zakura_sim)))]
    pub(super) fn block_repair(&self, block_id: &block::Hash) -> Option<super::boundary::Repair> {
        let stages = self.node.stages.as_ref().filter(|_| self.node.trace_repair);
        lock(stages?).repair(block_id)
    }

    /// The announcement of a block in the table, with its hints.
    #[cfg(all(test, not(zakura_sim)))]
    pub(super) fn block_envelope(
        &self,
        block_id: &block::Hash,
    ) -> Option<super::blocks::MetaEnvelope> {
        self.node.lock_table().envelope(block_id)
    }

    /// The layout of a block in the table.
    #[cfg(all(test, not(zakura_sim)))]
    pub(super) fn block_layout(
        &self,
        block_id: &block::Hash,
    ) -> Option<Arc<super::slices::Layout>> {
        self.node.lock_table().layout(block_id)
    }

    pub(crate) fn attach_private_seed_pacing(&self, control: zakura_quic::PrivateSeedPacing) {
        let _ = self.node.seed_pacing.set(control);
    }

    /// Publishes a solved block over BPv1 if its v6 coinbase holds a valid
    /// prepared commitment.
    ///
    /// Returns `true` when BPv1 publication started; `false` when the block has
    /// no matching commitment (e.g., pool-built coinbase -> existing relay).
    pub fn publish_solved_block(&self, block: &Block, height: u32) -> bool {
        self.publish_solved_block_with_transactions(block, height, None)
            .is_ok()
    }

    /// Publishes `block` as [`Self::publish_solved_block`] does, with
    /// `server_transactions` from the server template it came from, if any.
    ///
    /// Returns why BPv1 skipped the block, after it counts the skip in
    /// `zakura.p2p.bpv1.origin_publish_skipped`.
    pub(super) fn publish_solved_block_with_transactions(
        &self,
        block: &Block,
        height: u32,
        server_transactions: Option<&[u8]>,
    ) -> Result<(), Bpv1PublishSkip> {
        let block_id = block.hash();
        let published = self.try_publish_solved_block(block_id, block, height, server_transactions);
        if let Err(reason) = published {
            record_publish_skipped(block_id, reason);
        }
        published
    }

    fn try_publish_solved_block(
        &self,
        block_id: block::Hash,
        block: &Block,
        height: u32,
        server_transactions: Option<&[u8]>,
    ) -> Result<(), Bpv1PublishSkip> {
        // O(1) coinbase commitment pre-check BEFORE building
        // Merkle sibling paths or serializing block transactions so pool-built
        // coinbases and non-BPv1 solves incur virtually zero overhead.
        let coinbase = block
            .transactions
            .first()
            .ok_or(Bpv1PublishSkip::NoCoinbase)?;
        let (version, commitment_hash) =
            versioned_commitment(coinbase).map_err(|_| Bpv1PublishSkip::NoCommitment)?;
        let header_bytes = block
            .header
            .zcash_serialize_to_vec()
            .map_err(|_| Bpv1PublishSkip::Serialize)?;
        let tx_count =
            u32::try_from(block.transactions.len()).map_err(|_| Bpv1PublishSkip::Serialize)?;
        #[cfg(not(zakura_sim))]
        if version == 4 {
            return parity::publish(&self.node, block, block_id, commitment_hash, header_bytes);
        }
        let reused = self
            .node
            .reuse_template_paths(block, commitment_hash, tx_count);
        if reused.is_some() {
            tracing::debug!(target: "bpv1_stage", %block_id, "template_paths_reused");
        }
        let (cb_paths, body) = match reused {
            Some((cb_paths, identity)) => (
                cb_paths,
                SolvedBody {
                    identity,
                    own_bytes: None,
                },
            ),
            None => {
                let (paths, mut body) =
                    hash_solved_body(block, block_id, tx_count, server_transactions)
                        .ok_or(Bpv1PublishSkip::Serialize)?;
                body.identity = template_key(body.identity, MetaForm::from_version(version));
                (paths, body)
            }
        };
        let evicted = self
            .node
            .lock_proposer()
            .needs_encoding(body.identity, commitment_hash);
        let body_identity = if evicted {
            self.restore_evicted_encoding(
                block_id,
                block,
                (version, commitment_hash),
                tx_count,
                &cb_paths,
                body,
            )?
        } else {
            body.identity
        };
        let peers: Vec<NodeId> = self.node.lock_sessions().keys().copied().collect();
        let paths = self.node.lock_table().paths().clone();

        let step = self.node.step_proposer(ProposerInput::Solved {
            block_id,
            height,
            header_bytes,
            coinbase_bytes: cb_paths.coinbase,
            txid_siblings: cb_paths.txid_siblings,
            auth_siblings: cb_paths.auth_siblings,
            body_identity,
            peers,
            paths: Box::new(paths),
        });
        let mut skipped = None;
        for ev in &step.events {
            match ev {
                ProposerEvent::PublishSkipped { reason, .. } => skipped = Some(*reason),
                _ => record_proposer_event(ev),
            }
        }
        if let Some(reason) = skipped {
            return Err(reason);
        }

        self.node.reached(block_id, Stage::Published, None);
        // Execute outputs in order: `AdmitSolvedLocal` publishes `HeaderMeta` and
        // `BlockDone` to every peer before any `QueueSeeds`.
        self.node.run_proposer_outputs(step.outputs);
        Ok(())
    }

    /// Encodes `block`'s body again after its prepared encoding was evicted,
    /// because this node issued the block's commitment `commitment_hash` to
    /// a recent template. A miner may solve a template many refreshes old,
    /// and without the encoding the block would leave BPv1 for existing
    /// relay. Returns the identity of the body the block carries.
    ///
    /// The body comes from the block's own transactions, so server template
    /// bytes that miss the block cannot key the encoding. The restore reuses
    /// `body`'s bytes when the caller serialized them from the block, and
    /// serializes the block's transactions otherwise. `cb_paths` are the
    /// block's own index-0 Merkle paths. Those paths hold for any coinbase,
    /// so they serve as the template paths.
    ///
    /// The encode runs on the calling thread, because only a solve whose
    /// template fell out of the [`MAX_PREPARED_ENCODINGS`] prepared
    /// encodings gets here. Restores run one at a time, and the encode
    /// takes a `Propagation` lease. When the pool can't fund it, the solve
    /// skips BPv1 as [`Bpv1PublishSkip::EncodeFailed`].
    ///
    /// [`MAX_PREPARED_ENCODINGS`]: super::proposer::MAX_PREPARED_ENCODINGS
    fn restore_evicted_encoding(
        &self,
        block_id: block::Hash,
        block: &Block,
        (version, commitment_hash): (u8, [u8; 32]),
        tx_count: u32,
        cb_paths: &CoinbasePaths,
        body: SolvedBody,
    ) -> Result<[u8; 32], Bpv1PublishSkip> {
        let form = MetaForm::from_version(version);
        let (body_identity, body) = match body.own_bytes {
            Some(own_bytes) => (body.identity, own_bytes),
            None => {
                let own_bytes =
                    serialize_body_after_coinbase(block).ok_or(Bpv1PublishSkip::Serialize)?;
                (
                    template_key(compute_body_identity(tx_count, &own_bytes), form),
                    own_bytes,
                )
            }
        };
        let _restoring = lock(&self.node.restore);
        // Server bytes that miss the block key no prepared body, but the
        // block's own body may still have one. A restore that this one
        // waited for may also have restored it.
        let evicted = self
            .node
            .lock_proposer()
            .needs_encoding(body_identity, commitment_hash);
        if !evicted {
            return Ok(body_identity);
        }
        // The encode's lease covers its parts until the proposer holds them
        // under its own lease, as for a template's encode. Without one, the
        // solve publishes no BPv1 block.
        let encoding_bytes = self
            .node
            .profile
            // Widening usize to u64 is lossless on supported targets.
            .derive_coding(body.len() as u64, tx_count)
            .map_or(0, |coding| encoding_charge(coding, form));
        let encode_lease = self
            .node
            .memory
            .lease(encoding_bytes)
            .ok_or(Bpv1PublishSkip::EncodeFailed)?;
        let encoded = encode_body(&self.node.profile, &body, tx_count)
            .map_err(|_| Bpv1PublishSkip::EncodeFailed)?;
        // The coinbase commits to the issued format. A later settings
        // change or preparation timeout must never change a solved template.
        let compact = if form != MetaForm::Plain {
            let mut ids = Vec::new();
            let mut lengths = Vec::new();
            for transaction in block.transactions.iter().skip(1) {
                ids.push(transaction.unmined_id());
                lengths.push(
                    u32::try_from(transaction.zcash_serialized_size())
                        .map_err(|_| Bpv1PublishSkip::Serialize)?,
                );
            }
            Some(
                super::compact::Compact::prepare(&encoded, &ids, &lengths)
                    .ok_or(Bpv1PublishSkip::CommitmentMismatch)?,
            )
        } else {
            None
        };
        let manifest = match (form, &compact) {
            (MetaForm::Split, Some(compact)) => Some(
                Manifest::prepare(&encoded.coding, compact, self.node.split_entries)
                    .ok_or(Bpv1PublishSkip::CommitmentMismatch)?,
            ),
            _ => None,
        };
        let paths = TemplatePaths {
            compact,
            manifest,
            tx_count,
            txid_siblings: cb_paths.txid_siblings.clone(),
            auth_siblings: cb_paths.auth_siblings.clone(),
        };
        let restored = {
            let mut proposer = self.node.lock_proposer();
            let restored = proposer.change(|proposer| {
                proposer.restore_encoding(body_identity, commitment_hash, encoded, paths)
            });
            drop(encode_lease);
            restored
        };
        tracing::debug!(target: "bpv1_stage", %block_id, restored, "origin_encoding_restored");
        if restored {
            Ok(body_identity)
        } else {
            // The body does not encode to the commitment the coinbase holds.
            Err(Bpv1PublishSkip::CommitmentMismatch)
        }
    }

    /// Retires `block_id` if this node proposed it, because its local commit
    /// failed after [`Self::publish_solved_block`] started relaying it.
    ///
    /// Retirement drops the parts still queued to peers, ends their `Want`s,
    /// and keeps the block out of the replay to sessions that connect later.
    pub fn retire_failed_block(&self, block_id: block::Hash) {
        #[cfg(not(zakura_sim))]
        self.node.parity.retire_failed_proposal(block_id);
        self.node
            .apply_block_input(BlockInput::ProposedCommitFailed { block_id });
    }

    /// Number of currently live BPv1 peer sessions.
    #[cfg(any(test, zakura_sim))]
    pub fn live_sessions(&self) -> usize {
        self.node.lock_sessions().len()
    }

    /// Current lifecycle phase of `block_id` in `BlockTable`, if known.
    #[cfg(any(test, zakura_sim))]
    pub fn block_phase(&self, block_id: &block::Hash) -> Option<super::blocks::BlockPhase> {
        self.node.lock_table().block_phase(block_id)
    }

    /// The [`Coding`] `BlockTable` admitted for `block_id`, if known.
    #[cfg(any(test, zakura_sim))]
    pub fn block_coding(&self, block_id: &block::Hash) -> Option<Coding> {
        self.node.lock_table().block_coding(block_id)
    }

    /// Current number of path entries tracked in `PeerPaths` (`bpv1-65`).
    #[cfg(any(test, zakura_sim))]
    pub fn path_entries(&self) -> usize {
        self.node.lock_table().paths().len()
    }

    /// Peer part bytes `BlockTable` charges against its part buffer budget.
    #[cfg(any(test, zakura_sim))]
    pub fn retained_part_bytes(&self) -> u64 {
        self.node.lock_table().part_buffer_bytes()
    }

    /// Bytes the block table and the proposer hold beyond their
    /// `Propagation` leases, read under each machine's lock. Only a refused
    /// resize leaves any.
    #[cfg(any(test, zakura_sim))]
    pub fn unfunded_bytes(&self) -> u64 {
        let table = self.node.lock_table().unfunded_bytes();
        table.saturating_add(self.node.lock_proposer().unfunded_bytes())
    }

    /// Select the proposal format for future templates. Issued templates keep their format.
    pub fn set_compact_proposals(&self, enabled: bool) {
        self.node
            .compact_proposals
            .store(enabled, Ordering::Release);
    }

    /// Enable or disable new local work. Jobs already running finish normally.
    pub fn set_compact_reuse(&self, enabled: bool) {
        self.node.compact_reuse.store(enabled, Ordering::Release);
    }

    /// Prepare the commitment for the canonical body and cached transaction IDs.
    /// An empty length list selects an ordinary template.
    ///
    /// A template whose body is already encoding waits for that encode
    /// instead of starting another. The encoding keeps the body's Merkle
    /// paths, so a solve of the template skips hashing its transactions.
    pub(crate) fn prepare_commitment(
        &self,
        light_client_root: [u8; 32],
        height: Height,
        after_coinbase: &[UnminedTxId],
        body_after_coinbase: &[u8],
        lengths: &[u32],
    ) -> Option<PreparedCommitment> {
        use zakura_chain::parameters::NetworkUpgrade;

        // decision-9: post-NU7 (v6 coinbase) templates only.
        if NetworkUpgrade::current(&self.node.network, height) < NetworkUpgrade::Nu7 {
            return None;
        }
        if self.node.lock_sessions().is_empty() {
            return None;
        }

        // The coinbase is the one transaction outside the body.
        let tx_count = u32::try_from(after_coinbase.len().saturating_add(1)).ok()?;
        let mut body_identity = compute_body_identity(tx_count, body_after_coinbase);
        let coding = self
            .node
            .profile
            .derive_coding(u64::try_from(body_after_coinbase.len()).ok()?, tx_count)
            .ok()
            .filter(|coding| {
                self.node.compact_proposals.load(Ordering::Acquire)
                    && lengths.len() == after_coinbase.len()
                    && use_compact_template(coding)
            });
        #[cfg(not(zakura_sim))]
        if coding.is_some() && super::overlap::parity_enabled() {
            if let Some(prepared) = parity::prepare(
                &self.node,
                light_client_root,
                body_identity,
                after_coinbase,
                body_after_coinbase,
                lengths,
            ) {
                return Some(prepared);
            }
        }
        let form = match &coding {
            Some(coding) if self.node.proposes_split(coding) => MetaForm::Split,
            Some(_) => MetaForm::Compact,
            None => MetaForm::Plain,
        };
        body_identity = template_key(body_identity, form);
        let template_id = TemplateId(self.node.next_template_id.fetch_add(1, Ordering::AcqRel));

        // Lock this call's results before the proposer step, so a template
        // that joins its encode waits until the encode ends.
        let results = EncodeResults::default();
        let mut own_results = lock(&results);
        // The proposer lock stays held until the template has found the
        // encode it joined, so that encode can't finish and leave first.
        let (step, joined) = {
            let mut proposer = self.node.lock_proposer();
            let step = proposer.change(|proposer| {
                proposer.step(ProposerInput::TemplateBuilt {
                    template_id,
                    body_identity,
                    light_client_root,
                })
            });
            let mut encodes = lock(&self.node.encodes);
            if step
                .outputs
                .iter()
                .any(|out| matches!(out, ProposerOutput::StartEncode { .. }))
            {
                encodes.insert(body_identity, Arc::clone(&results));
            }
            // A template that joined an in-flight encode gets no output now.
            let joined = if step.outputs.is_empty() {
                encodes.get(&body_identity).cloned()
            } else {
                None
            };
            (step, joined)
        };
        for ev in &step.events {
            record_proposer_event(ev);
        }
        if let Some(joined) = joined {
            drop(own_results);
            // The lock returns once the encoding caller has finished.
            return lock(&joined).remove(&template_id);
        }

        let mut own = None;
        for out in step.outputs {
            match out {
                ProposerOutput::SetCommitment { commitment, .. } => own = Some(commitment),
                ProposerOutput::StartEncode { work_id, .. } => {
                    // The encode's lease covers its parts until the proposer
                    // holds them under its own lease.
                    let encoding_bytes = self
                        .node
                        .profile
                        // Widening usize to u64 is lossless on supported targets.
                        .derive_coding(body_after_coinbase.len() as u64, tx_count)
                        .map_or(0, |coding| encoding_charge(coding, form));
                    let encode_lease = self.node.memory.lease(encoding_bytes);
                    let encoded = encode_lease.as_ref().and_then(|_| {
                        encode_body(&self.node.profile, body_after_coinbase, tx_count).ok()
                    });
                    let input = match encoded {
                        Some(encoded) => {
                            // A large body has thousands of leaves, so the
                            // paths build before the proposer lock.
                            let (txid_siblings, auth_siblings) = template_paths(after_coinbase);
                            let mut manifest = None;
                            let compact = (form != MetaForm::Plain)
                                .then(|| {
                                    let start = Instant::now();
                                    let result = super::compact::Compact::prepare(
                                        &encoded,
                                        after_coinbase,
                                        lengths,
                                    );
                                    if form == MetaForm::Split {
                                        manifest = result.as_ref().and_then(|compact| {
                                            Manifest::prepare(
                                                &encoded.coding,
                                                compact,
                                                self.node.split_entries,
                                            )
                                        });
                                    }
                                    let elapsed = start.elapsed();
                                    tracing::info!(
                                        tx_count,
                                        micros = elapsed.as_micros(),
                                        prepared = result.is_some(),
                                        "compact_preparation"
                                    );
                                    metrics::histogram!("zakura.p2p.bpv1.compact.prepare.seconds")
                                        .record(elapsed.as_secs_f64());
                                    result
                                })
                                .flatten();
                            ProposerInput::EncodeDone {
                                work_id,
                                encoded,
                                paths: TemplatePaths {
                                    compact,
                                    manifest,
                                    tx_count,
                                    txid_siblings,
                                    auth_siblings,
                                },
                            }
                        }
                        None => ProposerInput::EncodeFailed { work_id },
                    };
                    let done_step = self.node.finish_encode(input, encode_lease);
                    // After a failed encode, another template may already
                    // have started the body's next encode under this key.
                    let mut encodes = lock(&self.node.encodes);
                    if encodes
                        .get(&body_identity)
                        .is_some_and(|ours| Arc::ptr_eq(ours, &results))
                    {
                        encodes.remove(&body_identity);
                    }
                    drop(encodes);
                    // A failed encode issues no commitment, so joined
                    // templates get `None`.
                    for ev in &done_step.events {
                        record_proposer_event(ev);
                    }
                    for out in done_step.outputs {
                        if let ProposerOutput::SetCommitment {
                            template_id: id,
                            commitment,
                        } = out
                        {
                            if id == template_id {
                                own = Some(commitment);
                            } else {
                                own_results.insert(id, commitment);
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        own
    }
}

impl zakura_node_services::bpv1_proposer::Bpv1ProposerHook for Bpv1Handle {
    fn should_prepare_template(&self, height: Height) -> bool {
        use zakura_chain::parameters::NetworkUpgrade;

        NetworkUpgrade::current(&self.node.network, height) >= NetworkUpgrade::Nu7
            && !self.node.lock_sessions().is_empty()
    }

    fn prepare_template_commitment(
        &self,
        light_client_root: [u8; 32],
        height: Height,
        after_coinbase: &[UnminedTxId],
        body_after_coinbase: &[u8],
    ) -> Option<[u8; COMMITMENT_PAYLOAD_LEN]> {
        self.prepare_template_with_lengths(
            light_client_root,
            height,
            after_coinbase,
            &[],
            body_after_coinbase,
        )
    }

    fn prepare_template_with_lengths(
        &self,
        light_client_root: [u8; 32],
        height: Height,
        after_coinbase: &[UnminedTxId],
        lengths: &[u32],
        body_after_coinbase: &[u8],
    ) -> Option<[u8; COMMITMENT_PAYLOAD_LEN]> {
        let commitment = self.prepare_commitment(
            light_client_root,
            height,
            after_coinbase,
            body_after_coinbase,
            lengths,
        )?;
        commitment.script[2..].try_into().ok()
    }

    fn empty_template_commitment(&self, height: Height) -> Option<[u8; COMMITMENT_PAYLOAD_LEN]> {
        if !self.should_prepare_template(height) {
            return None;
        }
        // An empty body has one transaction, the coinbase, and no bytes after it.
        let encoded = encode_body(&self.node.profile, &[], 1).ok()?;
        let commitment_hash = self
            .node
            .lock_proposer()
            .commitment_hash(encoded.coding, encoded.part_root);
        Some(commitment_payload(commitment_hash))
    }

    fn publish_solved_block(&self, block: Arc<Block>, height: Height) -> bool {
        Bpv1Handle::publish_solved_block(self, &block, height.0)
    }

    fn publish_prepared_server_block(
        &self,
        block: Arc<Block>,
        height: Height,
        server_transactions: &[u8],
    ) -> bool {
        self.publish_solved_block_with_transactions(&block, height.0, Some(server_transactions))
            .is_ok()
    }

    fn retire_failed_block(&self, hash: block::Hash) {
        Bpv1Handle::retire_failed_block(self, hash);
    }
}

/// Zakura v2 [`Service`] implementing BPv1 block propagation.
pub struct Bpv1Service {
    node: Arc<SharedNode>,
    /// The layouts this node offers.
    streams: Vec<Stream>,
}

impl fmt::Debug for Bpv1Service {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Bpv1Service")
            .field("local_node", &self.node.local_node)
            .finish()
    }
}

/// What BPv1 needs to start, apart from the memory pool. The endpoint starts
/// BPv1 once it has built the pool that funds it (`02 §4`).
pub struct Bpv1Startup {
    /// The operator's `[network.zakura.bpv1]` settings.
    pub config: ZakuraBpv1Config,
    /// Block gossip's advertisement pacing, which unflagged `Have`s follow
    /// (decision-26).
    pub have_pacing: HavePacing,
    /// The coding profile.
    pub profile: Profile,
    /// The network the node runs on.
    pub network: Network,
    /// The endpoint's node id.
    pub local_node: NodeId,
    /// The node-service ports.
    pub ports: Bpv1Ports,
    /// Ends BPv1's tasks.
    pub shutdown: CancellationToken,
}

impl Bpv1Startup {
    /// Starts BPv1, funding what it holds from `memory_pool`'s
    /// `Consumer::Propagation`, and returns it as a [`CustomService`] with its
    /// [`Bpv1Handle`]. `tx_sessions` is the record that `tx-relay` writes.
    pub(in crate::zakura) fn start(
        self,
        memory_pool: MemoryPool,
        tx_sessions: Option<crate::zakura::TxRelaySessions>,
    ) -> (CustomService, Bpv1Handle) {
        let (service, handle) = Bpv1Service::start_with(self, memory_pool, overlap(), tx_sessions);
        let custom = CustomService {
            service,
            provides: vec![bpv1_service_id()],
            seeks: vec![bpv1_service_id()],
            tx_relay_sessions: None,
        };
        (custom, handle)
    }
}

impl Bpv1Service {
    /// Creates a new [`Bpv1Service`] and its control [`Bpv1Handle`], spawning the
    /// node-wide BPv1 driver task. What the service holds leases from
    /// `memory_pool`'s `Consumer::Propagation`.
    pub fn start(startup: Bpv1Startup, memory_pool: MemoryPool) -> (Arc<Self>, Bpv1Handle) {
        Self::start_with(startup, memory_pool, overlap(), None)
    }

    /// [`Self::start`] with the experiment's switches given.
    pub(super) fn start_with(
        startup: Bpv1Startup,
        memory_pool: MemoryPool,
        overlap: &Overlap,
        tx_sessions: Option<crate::zakura::TxRelaySessions>,
    ) -> (Arc<Self>, Bpv1Handle) {
        let Bpv1Startup {
            config,
            have_pacing,
            profile,
            network,
            local_node,
            ports,
            shutdown,
        } = startup;
        debug_assert!(
            crate::zakura::BASE_SEND_WINDOW_BYTES >= block_push_bytes(profile),
            "the base send window holds every part of one largest block"
        );
        let chain_id = network.genesis_hash().0;
        let (driver_tx, driver_rx) = mpsc::unbounded_channel();
        let memory = Bpv1Memory::new(memory_pool);
        let (driver_urgent_tx, driver_urgent_rx) = mpsc::unbounded_channel();
        let node = Arc::new(SharedNode {
            #[cfg(not(zakura_sim))]
            parity: parity::State::default(),
            pool: ports.pool,
            compact_reuse: AtomicBool::new(config.compact_reuse),
            compact_proposals: AtomicBool::new(config.compact_proposals),
            split_entries: overlap.split_entries,
            slices: overlap.slices,
            pool_slices: overlap.pool_slices,
            #[cfg(not(zakura_sim))]
            tx_pause: tx_sessions
                .as_ref()
                .map(|s| s.pause.clone())
                .unwrap_or_default(),
            tx_holders: tx_sessions.and_then(|s| s.holders),
            hint_schedule: overlap.schedule,
            have_pacing,
            measure_table: super::compact::private_switch("WAVE_PEER_TIMING"),
            seed_pacing: std::sync::OnceLock::new(),
            lean_parts: !cfg!(zakura_sim) && super::compact::private_switch("WAVE_LEAN_PARTS"),
            peer_proof: super::compact::private_switch("WAVE_PEER_PROOF"),
            table: Mutex::new(memory.leased(BlockTable::new(super::blocks::BlockConfig {
                hint_mode: overlap.hint_mode,
                two_suppliers: overlap.two_suppliers,
                late_suppliers: overlap.late_suppliers,
                tree_use: overlap.tree_use,
                slices: overlap.slices,
                slice_proposer: overlap.slice_proposer,
                pool_slices: overlap.pool_slices,
                ..config.block_config(profile, have_pacing)
            }))),
            proposer: Mutex::new(memory.leased(ProposerState::new(
                config.proposer_config(chain_id, local_node),
            ))),
            sessions: Mutex::new(HashMap::new()),
            header_admission: ports.header_admission,
            body_store: ports.body_store,
            verifier: ports.verifier,
            fallback: ports.fallback,
            verify_sem: Arc::new(Semaphore::new(config.verify_concurrency.max(1))),
            seed_verify_sem: Arc::new(Semaphore::new(config.verify_concurrency.max(1))),
            stripe_jobs: StripeJobGate::new(config.decode_concurrency),
            coders: Arc::new(CoderPool::new(config.decode_concurrency, coding_threads())),
            config,
            profile,
            network,
            chain_id,
            local_node,
            next_session_gen: AtomicU64::new(1),
            driver_tx: DriverTx(driver_tx),
            driver_urgent_tx: DriverTx(driver_urgent_tx),
            shutdown,
            next_template_id: AtomicU64::new(1),
            encodes: Mutex::new(HashMap::new()),
            restore: Mutex::new(()),
            memory,
            uploads: UploadCounts::default(),
            streams: Mutex::new(HashMap::new()),
            table_metrics: TableMetrics::new(),
            stages: (overlap.traced > 0).then(Default::default),
            trace_repair: overlap.trace_repair,
        });

        let driver_node = Arc::clone(&node);
        drop(task::spawn_named(
            "bpv1-driver",
            run_bpv1_driver(
                driver_node,
                DriverQueues {
                    normal: driver_rx,
                    urgent: driver_urgent_rx,
                },
                ports.committed_snapshots,
            ),
        ));

        let handle = Bpv1Handle {
            node: Arc::clone(&node),
        };
        let streams = overlap.streams();
        (Arc::new(Self { node, streams }), handle)
    }
}

/// Service identifier advertised in Zakura discovery records for BPv1.
pub fn bpv1_service_id() -> ZakuraServiceId {
    ZakuraServiceId::try_from("bpv1").expect("the bpv1 service id is non-empty bounded ASCII")
}

impl Service for Bpv1Service {
    fn name(&self) -> &'static str {
        "bpv1"
    }

    fn streams(&self) -> &[Stream] {
        &self.streams
    }

    fn session_policy(&self) -> SessionPolicy {
        SessionPolicy {
            opening: SessionOpening::EitherSide,
            reopen: true,
        }
    }

    fn wants_peer(
        &self,
        _peer: &ZakuraPeerId,
        _negotiated: u64,
        _direction: ServicePeerDirection,
    ) -> bool {
        self.node
            .config
            .admits_session(self.node.lock_sessions().len())
    }

    fn owns_connection_for_peer(&self, peer: &ZakuraPeerId, conn_id: ZakuraConnId) -> bool {
        let Some(peer_node) = peer.node_id() else {
            return false;
        };
        self.node
            .lock_sessions()
            .get(&peer_node)
            .is_some_and(|s| s.conn_id == conn_id)
    }

    fn add_peer(&self, mut peer: Peer) {
        let Some(peer_node) = peer.id.node_id() else {
            return;
        };
        let Some((_, version, ctrl_recv, ctrl_send)) =
            peer.take_versioned_stream_with_session_id(BPV1_CONTROL_KIND)
        else {
            return;
        };
        let split = version >= BPV1_SPLIT_STREAM_VERSION;
        let Some((_, data_version, data_recv, data_send)) =
            peer.take_versioned_stream_with_session_id(BPV1_DATA_KIND)
        else {
            return;
        };
        if data_version != version {
            return;
        }
        let (meta_recv, meta_send) = if version == super::wire::BPV1_SECTIONS_VERSION {
            let Some((_, meta_version, recv, send)) =
                peer.take_versioned_stream_with_session_id(super::wire::BPV1_METADATA_KIND)
            else {
                return;
            };
            if meta_version != version {
                return;
            }
            (Some(recv), Some(send))
        } else {
            (None, None)
        };

        let conn_id = peer.conn_id;
        let peer_cancel = peer.cancel_token();
        let session_cancel = peer_cancel.child_token();
        let (inputs, inputs_rx) = mpsc::unbounded_channel();

        // The generation is taken under the sessions lock, so a peer's
        // sessions enter the map in generation order.
        let (session_gen, snapshot, early_data_bytes) = {
            let mut sessions = self.node.lock_sessions();
            if !self.node.config.admits_session(sessions.len())
                && !sessions.contains_key(&peer_node)
            {
                session_cancel.cancel();
                return;
            }
            let session_gen = self.node.next_session_gen.fetch_add(1, Ordering::AcqRel);
            let early_data_bytes = Arc::new(AtomicUsize::new(0));
            let snapshot = Arc::new(Mutex::new(PullPeerState {
                peer: peer_node,
                session_gen,
                ahead_bytes: 0,
                can_pull: true,
                split,
                window_remaining: PULL_WINDOW,
            }));
            let live = LiveSession {
                #[cfg(not(zakura_sim))]
                parity: meta_send.map(|metadata| {
                    parity::Link::new(
                        peer_node,
                        session_gen,
                        ctrl_send.clone(),
                        data_send.clone(),
                        metadata,
                        peer.load().cloned(),
                        session_cancel.clone(),
                    )
                }),
                path_loss: PathLoss::default(),
                last_observed: None,
                conn_id,
                session_gen,
                inputs,
                cancel: session_cancel.clone(),
                connection: peer_cancel.clone(),
                load: peer.load().cloned(),
                early_data_bytes: early_data_bytes.clone(),
                snapshot: snapshot.clone(),
                split,
            };
            if let Some(prev) = sessions.insert(peer_node, live) {
                prev.cancel.cancel();
            }
            self.node.fallback.set_peer_live(peer_node, true);
            (session_gen, snapshot, early_data_bytes)
        };

        let node = Arc::clone(&self.node);
        // Audit crossing #5: replay currently active admitted blocks so a newly joined
        // or reconnected session learns in-flight blocks immediately.
        self.node.driver_tx.send(DriverMsg::ReplayActiveToPeer {
            peer_node,
            session_gen,
        });
        drop(task::spawn_named(
            "bpv1-peer-routine",
            run_peer_routine(
                node,
                conn_id,
                peer_node,
                session_gen,
                ctrl_recv,
                ctrl_send,
                data_recv,
                data_send,
                meta_recv,
                inputs_rx,
                snapshot,
                early_data_bytes,
                split,
                session_cancel,
                peer_cancel,
            ),
        ));
    }

    fn remove_peer(&self, peer: &ZakuraPeerId, conn_id: ZakuraConnId) {
        let Some(peer_node) = peer.node_id() else {
            return;
        };
        // Cancel under the lock, as `add_peer` does for a replaced session,
        // so an uncancelled session is always the registered one.
        let mut sessions = self.node.lock_sessions();
        if sessions
            .get(&peer_node)
            .is_some_and(|s| s.conn_id == conn_id)
        {
            if let Some(sess) = sessions.remove(&peer_node) {
                sess.cancel.cancel();
            }
            self.node.fallback.set_peer_live(peer_node, false);
        }
    }
}

// ============================================================================
// Node-wide BPv1 Driver Task
// ============================================================================

/// Converts a change of committed header-chain frontiers into `BlockTable`
/// inputs.
///
/// A new verified tip moves the window and ends a collecting or fallback
/// block that native block sync committed. A new best header wakes the metadata
/// pending on it, and the metadata for the header itself when the snapshot
/// skipped its parent. The watch coalesces, so other metadata whose
/// parent a snapshot skipped ages out instead.
pub(crate) fn frontier_inputs(last: Option<FrontierSet>, next: FrontierSet) -> Vec<BlockInput> {
    let mut inputs = Vec::new();
    if last.map(|last| last.verified_best) != Some(next.verified_best) {
        inputs.push(BlockInput::TipHeight {
            height: next.verified_best.height.0,
            hash: next.verified_best.hash,
        });
        inputs.push(BlockInput::FallbackDone {
            block_id: next.verified_best.hash,
        });
    }
    if last.map(|last| last.header_best) != Some(next.header_best) {
        inputs.push(BlockInput::ParentAdmitted {
            hash: next.header_best.hash,
            height: next.header_best.height.0,
        });
    }
    inputs
}

/// Waits for the next committed snapshot's frontiers. Pends forever once the
/// snapshot sender is gone.
async fn next_frontiers(
    snapshots: &mut watch::Receiver<Option<EngineSnapshot>>,
) -> Option<FrontierSet> {
    if snapshots.changed().await.is_err() {
        return std::future::pending().await;
    }
    snapshots
        .borrow_and_update()
        .as_ref()
        .map(|snapshot| snapshot.frontiers)
}

/// The driver's two input queues. It takes every `urgent` input before the
/// next `normal` one.
struct DriverQueues {
    normal: mpsc::UnboundedReceiver<Queued>,
    urgent: mpsc::UnboundedReceiver<Queued>,
}

impl Queued {
    fn offer(&self) -> Option<(block::Hash, NodeId, &[u32])> {
        let DriverMsg::BlockInput(input, None) = &self.msg else {
            return None;
        };
        match input.as_ref() {
            BlockInput::PeerAnnounced {
                block_id,
                peer,
                indices,
                ..
            } => Some((*block_id, *peer, indices)),
            _ => None,
        }
    }
}

// Stop at one wire frame's index budget or 16 small frames. Never wait to fill a group.
const OFFER_BATCH: usize = 16;
const OFFER_INDICES: usize = super::profile::W2_MAX_HAVE_INDICES;

impl DriverQueues {
    /// Runs `first`, an `urgent` message, and the `urgent` messages already
    /// queued behind it, up to [`DRIVER_BATCH`], as one batch.
    fn run_urgent_batch(&mut self, first: Queued, mut run: impl FnMut(Queued, DriverLane)) {
        run(first, DriverLane::Urgent);
        for _ in 1..DRIVER_BATCH {
            let Ok(msg) = self.urgent.try_recv() else {
                break;
            };
            run(msg, DriverLane::Urgent);
        }
    }

    /// Reserve one slot for the normal message we already dequeued.
    /// Both lanes count toward the limit between timer checks.
    fn run_batch(&mut self, first: Queued, merge: bool, mut run: impl FnMut(Queued, DriverLane)) {
        let mut normal = first;
        let mut remaining = DRIVER_BATCH;
        loop {
            while remaining > 1 {
                let Ok(urgent) = self.urgent.try_recv() else {
                    break;
                };
                run(urgent, DriverLane::Urgent);
                remaining -= 1;
            }
            let mut pending = None;
            if merge && remaining > 1 {
                if let Some((id, _, indices)) = normal.offer() {
                    let mut size = indices.len();
                    let at = normal.at;
                    let mut group = Vec::new();
                    while group.len() + 1 < OFFER_BATCH && remaining > 1 && size < OFFER_INDICES {
                        let Ok(next) = self.normal.try_recv() else {
                            break;
                        };
                        match next.offer() {
                            Some((other, _, ids))
                                if other == id && size + ids.len() <= OFFER_INDICES =>
                            {
                                size += ids.len();
                                group.push(next);
                                remaining -= 1;
                            }
                            _ => {
                                pending = Some(next);
                                break;
                            }
                        }
                    }
                    if !group.is_empty() {
                        group.insert(0, normal);
                        normal = Queued {
                            at,
                            msg: DriverMsg::Offers(id, group),
                        };
                    }
                }
            }
            run(normal, DriverLane::Normal);
            remaining -= 1;
            if let Some(next) = pending {
                normal = next;
                continue;
            }
            if remaining == 0 {
                break;
            }
            let Ok(next) = self.normal.try_recv() else {
                break;
            };
            normal = next;
        }
    }
}

/// The driver drains ordinary readiness before any other effect or timer.
#[derive(Default)]
struct ReadyBatch {
    plans: Option<super::blocks::InsertPlans>,
    combine: bool,
    pending: Option<(block::Hash, Vec<u32>)>,
}

impl ReadyBatch {
    fn finish(&mut self, node: &Arc<SharedNode>) {
        self.flush(node);
        if let Some(plans) = self.plans.as_mut().filter(|q| q.count > 0) {
            let peers = node.collect_peer_states();
            let step = node.measured_change("dirty", |table| {
                table.flush_inserts(Instant::now(), plans, &peers)
            });
            node.dispatch_block_step(step);
        }
    }

    fn flush(&mut self, node: &SharedNode) {
        let Some((block_id, ids)) = self.pending.take() else {
            return;
        };
        let indices: Arc<[u32]> = ids.into();
        #[cfg(test)]
        if let Some(p) = session_replay::probe() {
            p.ready.fetch_add(1, Ordering::Relaxed);
        }
        for sess in node.lock_sessions().values() {
            #[cfg(test)]
            if let Some(p) = session_replay::probe() {
                p.sent.fetch_add(1, Ordering::Relaxed);
            }
            let _ = sess.inputs.send(PeerInput::SharedReady {
                block_id,
                indices: indices.clone(),
            });
        }
    }

    fn dispatch(&mut self, node: &Arc<SharedNode>, mut step: BlockStep) {
        // Only an isolated ordinary notification may join an adjacent step.
        if let [BlockOutput::PartReady {
            block_id,
            indices,
            push: false,
        }] = step.outputs.as_mut_slice()
        {
            let cap = super::peer::HAVE_FLUSH_COUNT;
            if self
                .pending
                .as_ref()
                .is_some_and(|(id, v)| id != block_id || v.len() + indices.len() > cap)
            {
                self.flush(node);
            }
            let (_, batch) = self
                .pending
                .get_or_insert_with(|| (*block_id, Vec::with_capacity(cap)));
            batch.append(indices);
            let full = batch.len() >= cap;
            step.outputs.clear();
            node.dispatch_block_step(step);
            if full {
                self.flush(node);
            }
        } else {
            self.flush(node);
            node.dispatch_block_step(step);
        }
    }
}

/// Runs one queued driver message and records how long it waited in its
/// lane and how long it ran.
fn run_queued(
    node: &Arc<SharedNode>,
    queued: Queued,
    lane: DriverLane,
    snapshots: &mut watch::Receiver<Option<EngineSnapshot>>,
    frontiers: &mut Option<FrontierSet>,
    states: &mut Option<Vec<PullPeerState>>,
    ready: &mut Option<ReadyBatch>,
) {
    let started = Instant::now();
    #[cfg(test)]
    if let Some(p) = session_replay::probe() {
        p.sample(lane.label(), started.saturating_duration_since(queued.at));
    }
    metrics::histogram!("zakura.p2p.bpv1.driver.queue_wait_seconds", "lane" => lane.label())
        .record(started.saturating_duration_since(queued.at).as_secs_f64());
    if let DriverMsg::Offers(_, group) = &queued.msg {
        for other in &group[1..] {
            metrics::histogram!("zakura.p2p.bpv1.driver.queue_wait_seconds", "lane" => lane.label())
                .record(started.saturating_duration_since(other.at).as_secs_f64());
        }
        // The group contains at most 16 frames, which f64 represents exactly.
        metrics::histogram!("zakura.p2p.bpv1.driver.offers_per_step").record(group.len() as f64);
    }
    if let Some(batch) = ready {
        if !matches!(&queued.msg,DriverMsg::BlockInput(input,_) if matches!(input.as_ref(),BlockInput::InsertPart{..}))
            || snapshots.has_changed().unwrap_or(false)
        {
            batch.finish(node);
        }
    }
    run_driver_msg(node, queued.msg, snapshots, frontiers, states, ready);
    metrics::histogram!("zakura.p2p.bpv1.driver.step_duration_seconds", "lane" => lane.label())
        .record(started.elapsed().as_secs_f64());
}

/// The most queued messages the driver takes in one batch before it runs
/// its due timers and polls its queues again.
const DRIVER_BATCH: usize = 256;

/// Applies `next` frontiers after `frontiers`, and keeps them as the last.
fn apply_frontiers(
    node: &Arc<SharedNode>,
    frontiers: &mut Option<FrontierSet>,
    next: Option<FrontierSet>,
) {
    let Some(next) = next else { return };
    for input in frontier_inputs(frontiers.replace(next), next) {
        node.apply_block_input(input);
    }
}

/// Runs one driver message. A session's planning input plans with the pull
/// capacities in `states`, read once per batch, instead of each session
/// locking every session's snapshot per input.
fn run_driver_msg(
    node: &Arc<SharedNode>,
    msg: DriverMsg,
    snapshots: &mut watch::Receiver<Option<EngineSnapshot>>,
    frontiers: &mut Option<FrontierSet>,
    states: &mut Option<Vec<PullPeerState>>,
    ready: &mut Option<ReadyBatch>,
) {
    if matches!(&msg, DriverMsg::BlockInput(..) | DriverMsg::Offers(..)) {
        // Headerchain publishes a header's snapshot before it
        // answers the header's admission, so a snapshot can
        // wait here behind the answer. Apply it first: the
        // sessions then hear that `top` rose before they hear
        // that the table rejected the header's metadata
        // (bpv1-21).
        if snapshots.has_changed().unwrap_or(false) {
            let next = snapshots
                .borrow_and_update()
                .as_ref()
                .map(|snapshot| snapshot.frontiers);
            if let Some(batch) = ready {
                batch.finish(node);
            }
            apply_frontiers(node, frontiers, next);
        }
    }
    let refresh = |cached: &mut Vec<PullPeerState>, peer: NodeId| {
        // The sender may have freed its window since the batch began.
        let snapshot = node.lock_sessions().get(&peer).map(|s| s.snapshot.clone());
        let at = cached.iter().position(|s| s.peer == peer);
        match (at, snapshot) {
            (Some(i), Some(s)) => cached[i] = *lock(&s),
            (None, Some(s)) => cached.push(*lock(&s)),
            (Some(i), None) => {
                cached.remove(i);
            }
            (None, None) => {}
        }
    };
    match msg {
        DriverMsg::Offers(block_id, group) => {
            let offers: Vec<_> = group
                .iter()
                .map(|q| {
                    let (_, peer, indices) =
                        q.offer().expect("group contains only ordinary offers");
                    (peer, indices)
                })
                .collect();
            if let Some(cached) = states {
                for &(peer, _) in &offers {
                    refresh(cached, peer);
                }
            }
            let peers = states.get_or_insert_with(|| node.collect_peer_states());
            let step = node.measured_change("group", |table| {
                table.step_offers(Instant::now(), block_id, &offers, peers)
            });
            node.dispatch_block_step(step);
        }
        DriverMsg::BlockInput(mut input, lease) => {
            if let Some(batch) = ready.as_mut().filter(|b| {
                b.plans.is_some() && matches!(input.as_ref(), BlockInput::InsertPart { .. })
            }) {
                let plans = batch.plans.as_mut().expect("insert grouping enabled");
                let step = node.measured_change("insert", |table| {
                    let step = table.defer_insert(Instant::now(), *input, plans);
                    finish_step(table, &*node.fallback, step)
                });
                drop(lease);
                // Eight inserts bound the delay before a freed supplier gets another request.
                let barrier = plans.count >= 8
                    || step
                        .outputs
                        .iter()
                        .any(|out| !matches!(out, BlockOutput::PartReady { push: false, .. }));
                if batch.combine {
                    batch.dispatch(node, step);
                } else {
                    node.dispatch_block_step(step);
                }
                if barrier {
                    batch.finish(node);
                }
                *states = None;
                return;
            }
            if let Some((peer, peer_states)) = input.peer_states_mut() {
                if let Some(cached) = states {
                    refresh(cached, peer);
                }
                *peer_states = states
                    .get_or_insert_with(|| node.collect_peer_states())
                    .clone();
            }
            if let (Some(batch), BlockInput::InsertPart { .. }) = (ready, input.as_ref()) {
                let step = node.measured_change("insert", |table| {
                    step_block_table(table, &*node.fallback, Instant::now(), *input)
                });
                drop(lease);
                batch.dispatch(node, step);
            } else {
                node.apply_leased_input(*input, lease)
            }
        }
        DriverMsg::ReplayActiveToPeer {
            peer_node,
            session_gen,
        } => {
            let inputs = replay_admitted(&node.lock_table());
            for input in inputs {
                let _ = node.send_to(&peer_node, Some(session_gen), input);
            }
        }
        DriverMsg::SessionEnded {
            peer_node,
            session_gen,
        } => {
            // The batch's capacities still list the ended session.
            *states = None;
            // Hold `sessions` while the table ends the session.
            // Another session of the peer that is already live
            // shows in `peer_states` and keeps the node's facts
            // (bpv1-89). One that opens later registers after
            // this end, so the end never clears what it rebuilt.
            let step = {
                let sessions = node.lock_sessions();
                let peer_states = sessions.values().map(|s| *lock(&s.snapshot)).collect();
                node.change_table(|table| {
                    step_block_table(
                        table,
                        &*node.fallback,
                        Instant::now(),
                        BlockInput::SessionEnded {
                            peer: peer_node,
                            session_gen,
                            peer_states,
                        },
                    )
                })
            };
            node.dispatch_block_step(step);
        }
        DriverMsg::WakeTick => {}
        #[cfg(test)]
        DriverMsg::Probe(probe) => probe(node),
    }
}

async fn run_bpv1_driver(
    node: Arc<SharedNode>,
    mut queues: DriverQueues,
    mut snapshots: watch::Receiver<Option<EngineSnapshot>>,
) {
    let combine = super::compact::private_switch("WAVE_READY_BATCH");
    let defer = super::compact::private_switch("WAVE_INSERT_BATCH");
    let mut ready = (combine || defer).then(|| ReadyBatch {
        plans: defer.then(Default::default),
        combine,
        pending: None,
    });
    let merge = super::compact::private_switch("WAVE_PEER_BATCH");
    let mut next_path_at = Instant::now();
    let mut frontiers = None;
    let initial = snapshots
        .borrow_and_update()
        .as_ref()
        .map(|snapshot| snapshot.frontiers);
    apply_frontiers(&node, &mut frontiers, initial);

    zakura_rt::pin! {
        let shutdown = node.shutdown.cancelled();
        let wake_sleep = time::sleep(Duration::ZERO);
    }
    let mut armed_wake: Option<Instant> = None;

    loop {
        // The select takes a ready queue before it polls a timer, so a
        // steady backlog would starve a timer arm. The driver instead runs
        // its due timers here, between any two batches (F-1008).
        let wake_at = run_due_timers(&node, &mut next_path_at);
        if armed_wake != Some(wake_at) {
            armed_wake = Some(wake_at);
            wake_sleep.as_mut().reset(wake_at);
        }
        zakura_rt::select! {
            biased;
            _ = &mut shutdown => break,
            msg = queues.urgent.recv() => {
                let Some(msg) = msg else { break };
                let mut states = None;
                queues.run_urgent_batch(msg, |msg, lane| {
                    run_queued(&node, msg, lane, &mut snapshots, &mut frontiers, &mut states, &mut ready);
                });
                if let Some(batch)=&mut ready {batch.finish(&node);}
            }
            msg = queues.normal.recv() => {
                let Some(msg) = msg else { break };
                // Take what is already queued as one batch, each urgent
                // input first.
                let mut states = None;
                queues.run_batch(msg, merge, |msg, lane| {
                    run_queued(&node, msg, lane, &mut snapshots, &mut frontiers, &mut states, &mut ready);
                });
                if let Some(batch)=&mut ready {batch.finish(&node);}
            }
            next = next_frontiers(&mut snapshots) => apply_frontiers(&node, &mut frontiers, next),
            _ = &mut wake_sleep => {
                armed_wake = None;
            }
        }
    }
}

/// Steps the table's `Tick` once its earliest deadline has passed, and the
/// path tick once `next_path_at` has. Returns when the next of them is due.
fn run_due_timers(node: &Arc<SharedNode>, next_path_at: &mut Instant) -> Instant {
    let now = Instant::now();
    if *next_path_at <= now {
        run_path_tick(node);
        *next_path_at = now + PATH_POLL_INTERVAL;
    }
    let mut deadline = node.lock_table().next_deadline();
    if deadline.is_some_and(|at| at <= now) {
        let states = node.collect_peer_states();
        node.apply_block_input(BlockInput::Tick {
            peer_states: states,
        });
        deadline = node.lock_table().next_deadline();
    }
    deadline.map_or(*next_path_at, |at| at.min(*next_path_at))
}

/// Feeds every live peer's path estimate to the table in one batch, which
/// recomputes the path medians once. Then shows the table's sizes.
///
/// The tick reads the estimates under `sessions` alone and steps the table
/// after releasing it. A session leaves `sessions` before it queues its
/// `SessionEnded`, and only this driver runs `SessionEnded`, so the table
/// takes the batch before the end of any session the batch saw (`bpv1-65`).
fn run_path_tick(node: &Arc<SharedNode>) {
    #[cfg(not(zakura_sim))]
    parity::mesh_tick(node);
    let started = Instant::now();
    let estimates: Vec<(NodeId, PathEstimate)> = {
        let mut sessions = node.lock_sessions();
        let mut estimates = Vec::with_capacity(sessions.len());
        for (peer, live) in sessions.iter_mut() {
            let Some(load_rx) = live.load.as_mut() else {
                continue;
            };
            let changed = load_rx.has_changed().unwrap_or(false);
            if live.last_observed.is_some() && !changed && !live.path_loss.needs_time_tick(started)
            {
                continue;
            }
            let load = load_rx.borrow_and_update();
            let mut estimate = conn_load_to_path_estimate(&load);
            estimate.loss_ppm = live.path_loss.sample(&load, started);
            if live.last_observed != Some(estimate) {
                live.last_observed = Some(estimate);
                estimates.push((*peer, estimate));
            }
        }
        estimates
    };
    if estimates.is_empty() {
        let sizes = TableSizes::of(&node.lock_table());
        node.table_metrics.show(sizes);
        node.table_metrics
            .path_tick_seconds
            .record(started.elapsed().as_secs_f64());
        return;
    }
    // New round trips change the grace.
    let (step, sizes) = node.change_table(|table| {
        let step = step_block_table(
            table,
            &*node.fallback,
            Instant::now(),
            BlockInput::PathsObservedBatch { estimates },
        );
        (step, TableSizes::of(table))
    });
    node.table_metrics.show(sizes);
    node.dispatch_block_step(step);
    node.table_metrics
        .path_tick_seconds
        .record(started.elapsed().as_secs_f64());
}

// ============================================================================
// Per-Session Peer Routine Task
// ============================================================================

/// Bound one peer's run of small inline seed proofs. At 40–100 µs per
/// proof, four proofs or 250 µs lets a busy session drain a short burst.
/// Check elapsed time after each proof. A single slow proof can run longer.
#[derive(Default)]
struct SeedBudget {
    first: Option<Instant>,
    count: u8,
}

impl SeedBudget {
    fn due(&mut self, start: Instant, end: Instant) -> bool {
        let first = *self.first.get_or_insert(start);
        self.count += 1;
        if self.count >= 4 || end.saturating_duration_since(first) >= Duration::from_micros(250) {
            *self = Self::default();
            true
        } else {
            false
        }
    }
}

/// One live BPv1 session: its [`PeerState`], its two stream writers, and the
/// IO that runs the machine's outputs. Every input goes through
/// [`Session::apply`].
struct Session {
    node: Arc<SharedNode>,
    state: PeerState,
    peer_node: NodeId,
    ctrl: ControlWriter,
    data: DataWriter,
    seed_budget: Option<SeedBudget>,
    verify_tx: mpsc::UnboundedSender<(PartToken, PartResult)>,
    pulls: PullTelemetry,
    pushes: PushTelemetry,
    early_data_bytes: Arc<AtomicUsize>,
    /// The pull capacity `BlockTable` plans this session with.
    snapshot: Arc<Mutex<PullPeerState>>,
    /// Cancelled once the session is replaced, removed, or ending.
    cancel: CancellationToken,
}

/// When this node wrote its pushed parts to the session's peer, per block
///: a holder's push, or the proposer's flagged
/// seeds. A row at the first pushed part written and a row when the push
/// ends give the observed push finish.
#[derive(Default)]
struct PushTelemetry {
    blocks: HashMap<block::Hash, PushWrites>,
}

/// One block's pushed-part writes to one peer.
struct PushWrites {
    first: Instant,
    last: Instant,
    parts: u32,
}

impl PushTelemetry {
    fn written(&mut self, block_id: block::Hash, peer: &NodeId, now: Instant) {
        let writes = self.blocks.entry(block_id).or_insert_with(|| {
            tracing::debug!(?block_id, ?peer, "bpv1 push first part written");
            PushWrites {
                first: now,
                last: now,
                parts: 0,
            }
        });
        writes.last = now;
        writes.parts = writes.parts.saturating_add(1);
    }

    /// Logs the trace row of this node's push of `block_id` to `peer`:
    /// the parts it wrote and the last write after the first.
    fn finish(&mut self, block_id: block::Hash, peer: &NodeId) {
        if let Some(writes) = self.blocks.remove(&block_id) {
            tracing::debug!(
                ?block_id,
                ?peer,
                parts = writes.parts,
                last_after_first_ms = writes
                    .last
                    .saturating_duration_since(writes.first)
                    .as_millis(),
                "bpv1 push last part written"
            );
        }
    }
}

/// Open pull timings of one session, for `arrival_error.seconds` and the pull trace.
#[derive(Default)]
struct PullTelemetry {
    active: HashMap<u32, ActivePullTelemetry>,
    /// Arrival estimate of the grant whose `Want` the machine sends next.
    granted_arrival: Option<Arrival>,
}

/// Plan another Want before proof completion when the peer owes less
/// than one bandwidth-delay product. Pushes never trigger a pull.
pub(super) fn pipeline_next_want(
    config: &ZakuraBpv1Config,
    state: &PeerState,
    token: PartToken,
    coding: &Coding,
    bdp: impl FnOnce() -> u64,
    states: impl FnOnce() -> Vec<PullPeerState>,
) -> Option<BlockInput> {
    if !config.pipeline_pulls
        || !state.verifying_pulled_part(&token)
        || state.outstanding_bytes() >= bdp()
    {
        return None;
    }
    let (stripe, _) = coding.split_index(token.index)?;
    Some(BlockInput::PlanPulls {
        peer: state.remote_node(),
        block_id: token.block_id,
        stripe,
        peer_states: states(),
    })
}

impl Session {
    /// Steps the machine with `input` and runs its outputs. Returns `false`
    /// once the session must end.
    async fn apply(&mut self, now: Instant, input: PeerInput) -> bool {
        if let PeerInput::PullGranted(grant) = &input {
            self.pulls.granted_arrival = Some(grant.arrival);
            tracing::debug!(target: "bpv1_stage", block_id = %grant.block_id,
                peer = ?self.peer_node, stripe = grant.stripe, requested = ?grant.requested,
                session_gen = self.state.session_gen(), "pull_granted");
        }
        let step = self.state.step(now, input);
        self.early_data_bytes
            .store(self.state.early_data_bytes(), Ordering::Release);
        self.execute(now, step).await
    }

    /// Records `step`'s events and runs its outputs in order, including the
    /// outputs of the serve steps that a `ServeWant` takes.
    async fn execute(&mut self, now: Instant, step: PeerStep) -> bool {
        // Publish freed capacity before a planning input can reach the driver.
        *lock(&self.snapshot) = pull_state(&self.state, now);
        self.observe(now, &step);
        let mut work: VecDeque<PeerOutput> = step.outputs.into();
        let mut flagged = None;
        while let Some(output) = work.pop_front() {
            match output {
                PeerOutput::ServeWant {
                    want_id,
                    block_id,
                    stripe,
                    eligible_slots,
                    form,
                    requested,
                    masks,
                } => {
                    let sent = if form == PartForm::Slices {
                        let masks = (&requested, masks.as_slice());
                        self.serve_slices(want_id, (block_id, stripe), &eligible_slots, masks)
                    } else {
                        self.serve_want(want_id, block_id, stripe, eligible_slots, form)
                    };
                    let done = self.state.step(
                        Instant::now(),
                        PeerInput::ServeDone(ServeDone {
                            want_id,
                            sent,
                            reason: WantEndReason::Served,
                        }),
                    );
                    self.observe(now, &done);
                    work.extend(done.outputs);
                }
                PeerOutput::SendHave {
                    block_id,
                    flags,
                    form,
                    indices,
                } if flags.push() => {
                    flagged = Some(PushPrefix::new(block_id, flags, form, indices));
                }
                other => {
                    if !self.run(other, flagged.as_ref()).await {
                        return false;
                    }
                }
            }
        }
        true
    }

    /// Queues the transactions that `masks` name of each part of
    /// `eligible_slots` that this node holds, or that its pool has some of, and
    /// returns for how many parts it did. It asks nobody for the others. Masks that do
    /// not fit the block's layout get no answer but the `WantSlicesEnd`.
    fn serve_slices(
        &mut self,
        want_id: u32,
        (block_id, stripe): (block::Hash, u32),
        eligible_slots: &[u32],
        (requested, masks): (&WantBitmap, &[u8]),
    ) -> u16 {
        let (layout, parts, pool) = {
            let table = self.node.lock_table();
            let parts = held_parts(&table, &block_id, stripe, eligible_slots);
            (table.layout(&block_id), parts, table.pool_body(&block_id))
        };
        let Some(layout) = layout else {
            return 0;
        };
        let Some(masks) = layout.masks(stripe, requested, masks) else {
            return 0;
        };
        let mut sent = 0;
        for (slot, mask) in masks {
            if !eligible_slots.contains(&slot) {
                continue;
            }
            let Some(index) = layout.coding().wire_index(stripe, slot) else {
                continue;
            };
            let from = match parts.iter().find(|part| part.index() == index) {
                Some(part) => Some(SliceSource::Part(part.clone())),
                None => pool
                    .as_ref()
                    .map(|pool| SliceSource::Pool(Arc::downgrade(pool))),
            };
            let reply = from.and_then(|from| SliceReply::new(&layout, index, mask, from));
            let Some(reply) = reply else {
                continue;
            };
            self.data.push(DataQueueItem::Slices {
                want_id,
                block_id,
                stripe,
                reply,
            });
            let _ = self.state.step(
                Instant::now(),
                PeerInput::ServePartQueued(ServePartQueued {
                    want_id,
                    block_id,
                    index,
                }),
            );
            sent += 1;
        }
        sent
    }

    /// Queues the held parts of `eligible_slots` for `want_id` and returns how
    /// many it queued.
    fn serve_want(
        &mut self,
        want_id: u32,
        block_id: block::Hash,
        stripe: u32,
        eligible_slots: Vec<u32>,
        form: PartForm,
    ) -> u16 {
        #[cfg(test)]
        let served = Instant::now();
        let parts = held_parts(&self.node.lock_table(), &block_id, stripe, &eligible_slots);
        #[cfg(test)]
        if let Some(p) = session_replay::probe() {
            p.sample("serve_lookup", served.elapsed());
        }
        // A `Want` names at most `n` slots of one stripe, so the count fits.
        let sent = parts.len() as u16;
        for part in parts {
            let index = part.index();
            self.data.push(DataQueueItem::Part {
                block_id,
                stripe,
                part,
                form,
            });
            // A queued part only marks the send-once record; it emits nothing.
            let _ = self.state.step(
                Instant::now(),
                PeerInput::ServePartQueued(ServePartQueued {
                    want_id,
                    block_id,
                    index,
                }),
            );
        }
        sent
    }

    /// Runs one machine output other than `ServeWant`. Returns `false` once
    /// the session must end.
    async fn run(&mut self, output: PeerOutput, flagged: Option<&PushPrefix>) -> bool {
        let node = &self.node;
        let peer = self.peer_node;
        let session_gen = self.state.session_gen();
        let output =
            // The driver reads the pull capacities when it takes the input.
            match route_peer_output(peer, session_gen, output, Vec::new) {
                // The driver is the sole ordered executor of `BlockTable`
                // transitions and their effects.
                PeerRoute::Table(mut input) => {
                    // `add_peer` and `remove_peer` cancel a session under the
                    // sessions lock as it stops being registered, so a flag
                    // it sends later is never live (bpv1-89).
                    if let BlockInput::PushFlagged { live, .. } = &mut input {
                        *live = !self.cancel.is_cancelled();
                    }
                    if let BlockInput::PeerAnnounced { block_id, indices, .. } = &mut input {
                        self.state.prepare_offer(block_id, indices);
                        if indices.is_empty() {
                            return true;
                        }
                    }
                    node.drive(input);
                    return true;
                }
                PeerRoute::Session(output) => output,
            };
        match output {
            PeerOutput::SendControl(msg) => {
                node.trace_request(&msg, |id| self.state.is_proposer_of(id));
                self.ctrl.push(msg);
            }
            PeerOutput::SendHeaderMeta(msg) => {
                if let Some(block_id) = header_meta_trace_id(&msg) {
                    tracing::debug!(target: "bpv1_stage", %block_id, ?peer,
                        session_gen = self.state.session_gen(), "header_meta_send_started");
                }
                // The announcement overtakes every queued part, and stays
                // behind the control messages already queued.
                if matches!(*msg, Bpv1Message::HeaderAnnounce { .. }) {
                    self.ctrl.push(msg);
                } else {
                    self.data.push_header_meta(msg);
                }
            }
            PeerOutput::SendHints { block_id, frame } => self.data.push_hints(block_id, frame),
            PeerOutput::CancelQueuedHints { block_id, piece } => {
                self.data.queue.cancel_hints(block_id, piece);
            }
            PeerOutput::VerifyHints(hints) => {
                let RecvHints {
                    block_id,
                    piece,
                    bytes,
                } = hints;
                // The table lock covers only the lookup, not the hash. A
                // `None` piece came from another peer first.
                let wanted = node.lock_table().wants_hints(&block_id, piece);
                if let Some(manifest) = wanted {
                    if !manifest.accepts(piece, &bytes) {
                        let now = Instant::now();
                        let step = self.state.step(now, PeerInput::HintsFailed { block_id });
                        self.observe(now, &step);
                        if let Some(cause) = self.state.close_cause() {
                            record_close_metric(cause);
                        }
                        return false;
                    }
                    // `MAX_PIECES` bounds an index that the manifest accepted.
                    if let Some(frame) = PieceFrame::new(block_id, piece as u16, &bytes) {
                        node.drive(BlockInput::HintsVerified { block_id, frame });
                    }
                }
            }
            PeerOutput::SendHave {
                block_id,
                flags,
                form,
                indices,
            } => {
                self.data.push(DataQueueItem::Have {
                    block_id,
                    flags,
                    form,
                    indices,
                });
            }
            PeerOutput::PushPart { block_id, index } => {
                let mut priority_height = None;
                let held = {
                    #[cfg(test)]
                    let read = Instant::now();
                    let table = node.lock_table();
                    #[cfg(test)]
                    if let Some(p) = session_replay::probe() {
                        p.sample("push_wait", read.elapsed());
                    }
                    if self.data.branch_priority {
                        priority_height = table.local_tree_height(&block_id, &peer);
                    }
                    table
                        .admitted_descriptor(&block_id)
                        .and_then(|(c, _)| Some((c.split_index(index)?, c.stripes)))
                        .zip(table.get_part(&block_id, index).cloned())
                };
                if let Some((((stripe, _), stripes), part)) = held {
                    if tracing::enabled!(target: "bpv1_stage", tracing::Level::DEBUG) {
                        let path = node
                            .lock_sessions()
                            .get(&peer)
                            .filter(|live| live.session_gen == self.state.session_gen())
                            .and_then(|live| live.load.as_ref())
                            .map(|load| conn_load_to_path_estimate(&load.borrow()));
                        tracing::debug!(target: "bpv1_stage", %block_id, ?peer, index, ?path,
                            "holder_push_queued");
                    }
                    let Some(item) =
                        flagged.and_then(|f| f.flagged_part(block_id, stripe, part, true))
                    else {
                        debug_assert!(false, "holder push has no flagged announcement");
                        return true;
                    };
                    if let Some(height) = priority_height {
                        self.data.queue.note_tree_push(block_id, height);
                        self.data.push(item);
                    } else if stripes == 1
                        || (stripes == 62 && super::compact::private_switch("WAVE_TREE"))
                    {
                        self.data.push(item);
                    } else {
                        let offset = holder_push_offset(&node.local_node, &peer, stripes);
                        self.data.push_holder(item, offset, stripes);
                    }
                }
            }
            PeerOutput::SendSeedPart { block_id, part } => {
                let stripe = node
                    .lock_table()
                    .admitted_descriptor(&block_id)
                    .and_then(|(c, _)| c.split_index(part.index()))
                    .map(|(s, _)| s)
                    .unwrap_or(0);
                let Some(item) =
                    flagged.and_then(|f| f.flagged_part(block_id, stripe, part, false))
                else {
                    debug_assert!(false, "proposer seed has no flagged announcement");
                    return true;
                };
                self.data.push(item);
            }
            PeerOutput::SendWantEnd {
                want_id,
                sent,
                reason,
                form,
            } => {
                // `WantEnd` stays behind the parts it answered (bpv1-29).
                self.data.push(DataQueueItem::WantEnd {
                    want_id,
                    sent,
                    reason,
                    form,
                });
            }
            PeerOutput::ServeWant { .. } => unreachable!("Session::execute serves wants"),
            PeerOutput::SubmitHeaderMeta { block_id, message } => {
                if let Some(env) = decode_meta_envelope(block_id, *message) {
                    // The table checks its metadata caps before this session
                    // reads its next frame, so a flood waits in the sender's
                    // stream window instead of the driver's queue.
                    node.apply_block_input(BlockInput::MetaReceived {
                        envelope: env,
                        from_peer: peer,
                        session_gen: self.state.session_gen(),
                    });
                } else {
                    tracing::debug!(target: "bpv1_stage", %block_id, ?peer,
                        session_gen = self.state.session_gen(), "header_meta_envelope_rejected");
                }
            }
            PeerOutput::VerifyPart {
                token,
                payload,
                check,
            } => {
                // Charge the part buffer before proof and take
                // `(coding, part_root)` from the block table's admitted descriptor.
                // usize -> u64 widens on every supported target.
                let bytes = match check {
                    // The joined part takes a whole part's room.
                    PartCheck::Slices(_) => self.state.part_bytes_of(&token.block_id),
                    _ => payload.len() as u64,
                };
                // One lock per part: the charge also reads the peer's
                // bandwidth-delay product for the pipelined pull.
                let charge = node.measured_change("charge", |table| {
                    charge_part(table, Instant::now(), peer, token, bytes)
                        .map(|key| (key, table.paths().pull_bdp(&peer)))
                });
                let (key, bdp) = match charge {
                    Ok(charged) => charged,
                    // A refusal only clears the attempt and records the drop.
                    Err(refused) => {
                        let now = Instant::now();
                        let step = self.state.step(now, refused);
                        self.observe(now, &step);
                        return true;
                    }
                };
                if let Some(plan) = pipeline_next_want(
                    &node.config,
                    &self.state,
                    token,
                    &key.coding,
                    || bdp,
                    Vec::new,
                ) {
                    node.drive(plan);
                }
                let seed = self.state.verifying_seed(&token);
                let sem = if seed {
                    node.seed_verify_sem.clone()
                } else {
                    node.verify_sem.clone()
                };
                let dispatch = if !node.lean_parts {
                    ProofDispatch::Task
                } else if node.peer_proof && key.coding.part_bytes <= 65_536 {
                    ProofDispatch::Peer
                } else {
                    ProofDispatch::Worker
                };
                if node.lean_parts && node.peer_proof && key.coding.part_bytes <= 65_536 {
                    metrics::counter!("zakura.p2p.bpv1.peer_proofs").increment(1);
                }
                let budget = self.seed_budget.as_mut().filter(|_| seed);
                let start = budget.as_ref().map(|_| Instant::now());
                let immediate = submit_part_proof(
                    sem,
                    dispatch,
                    peer,
                    token,
                    self.verify_tx.clone(),
                    node.driver_tx.clone(),
                    // A join only reads what it shares, so a panic breaks nothing.
                    std::panic::AssertUnwindSafe(move || {
                        let part = match check {
                            PartCheck::Slices(ask) => {
                                let reply = payload.get(SLICES_HEAD_BYTES..).unwrap_or_default();
                                return ask.join(token.index, reply).into();
                            }
                            PartCheck::Tree(tree) => {
                                parse_and_verify_payload_frame(&payload, &key, &tree, token.index)
                            }
                            PartCheck::Proof => {
                                parse_and_verify_part_frame(&payload, &key, token.index)
                            }
                        };
                        part.map_or(PartResult::Invalid, PartResult::Verified)
                    }),
                );
                if immediate {
                    // Forwarded parts and replies still yield after every proof.
                    let due = match (budget, start) {
                        (Some(budget), Some(start)) => budget.due(start, Instant::now()),
                        _ => true,
                    };
                    if due {
                        task::yield_now().await;
                    }
                }
            }
            PeerOutput::CancelQueuedPush { block_id, index } => {
                let cancelled = self.data.queue.cancel_push(block_id, index);
                tracing::debug!(target: "bpv1_stage", %block_id, ?peer, index, cancelled,
                    "queued_push_cancelled");
            }
            PeerOutput::CancelQueuedStripe { block_id, stripe } => {
                let cancelled = self.data.queue.cancel_stripe(block_id, stripe);
                tracing::debug!(target: "bpv1_stage", %block_id, ?peer, stripe, cancelled,
                    "queued_stripe_cancelled");
            }
            PeerOutput::PurgeQueuedBlock {
                block_id,
                include_haves,
            } => {
                self.data.queue.purge_block(block_id, include_haves);
                // The peer finished the block or it retired: this holder's
                // push to the peer is over.
                self.pushes.finish(block_id, &self.peer_node);
            }
            PeerOutput::PauseDataReads => {
                metrics::gauge!("zakura.p2p.bpv1.early.paused_peers").increment(1.0);
            }
            PeerOutput::ResumeDataReads => {
                metrics::gauge!("zakura.p2p.bpv1.early.paused_peers").decrement(1.0);
            }
            PeerOutput::CloseProtocol(cause) => {
                // Loop teardown cancels the connection uniformly.
                record_close_metric(cause);
                return false;
            }
            PeerOutput::CloseNeutralStall => {
                metrics::counter!("zakura.p2p.bpv1.session.stall_closed").increment(1);
                return false;
            }
            routed => unreachable!("route_peer_output sends {routed:?} to the table"),
        }
        true
    }

    /// Records the frame the data writer just handed to the transport and
    /// starts the next one.
    async fn written(&mut self, written: Written) -> bool {
        let conn_id = self.state.session_gen();
        match written {
            Written::Part {
                block_id,
                stripe,
                index,
                bytes,
            } => self.part_written(block_id, stripe, index, bytes, false, false),
            Written::FlaggedPart {
                block_id,
                stripe,
                index,
                bytes,
                flags,
                holder_push,
            } => {
                self.have_written(block_id, flags, &[index]);
                self.part_written(block_id, stripe, index, bytes, true, holder_push);
            }
            Written::Have {
                block_id,
                flags,
                indices,
            } => self.have_written(block_id, flags, &indices),
            Written::WantEnd {
                want_id,
                sent,
                reason,
            } => {
                // The supplier logs the receiver as `peer`.
                if tracing::enabled!(target: "bpv1_stage", tracing::Level::DEBUG) {
                    if let Some(block_id) = self.state.unwritten_end_block(want_id) {
                        tracing::debug!(target: "bpv1_stage", %block_id, peer = ?self.peer_node,
                            want_id, sent, ?reason, session_gen = conn_id, "want_end_sent");
                    }
                }
                if !self.apply(Instant::now(), PeerInput::WantEndWritten).await {
                    return false;
                }
            }
            Written::Hints(block_id, piece) => {
                tracing::debug!(target: "bpv1_stage", %block_id, peer = ?self.peer_node,
                    piece, session_gen = conn_id, "compact_hints_written");
            }
            Written::HeaderMeta(block_id) => {
                if let Some(block_id) = block_id {
                    tracing::debug!(target: "bpv1_stage", %block_id, peer = ?self.peer_node,
                        session_gen = conn_id, "header_meta_written");
                }
            }
        }
        self.data.start();
        true
    }

    fn have_written(&self, block_id: block::Hash, flags: HaveFlags, indices: &[u32]) {
        tracing::debug!(target: "bpv1_stage", %block_id, peer = ?self.peer_node,
            push = flags.push(), relay = flags.relay(), ?indices,
            session_gen = self.state.session_gen(), "have_written");
    }

    fn part_written(
        &mut self,
        block_id: block::Hash,
        stripe: u32,
        index: u32,
        bytes: u64,
        push: bool,
        holder_push: bool,
    ) {
        tracing::debug!(target: "bpv1_stage", %block_id, peer = ?self.peer_node,
            stripe, index, bytes, push, holder_push, session_gen = self.state.session_gen(),
            "part_written");
        #[cfg(test)]
        if !push {
            if let Some(p) = session_replay::probe() {
                p.bytes[7].fetch_add(bytes as usize, Ordering::Relaxed);
            }
        }
        self.node.uploads.add(block_id, bytes);
        if push {
            self.pushes
                .written(block_id, &self.peer_node, Instant::now());
        }
    }
}

/// What the data writer just handed to the transport.
#[derive(Clone, Debug)]
pub(super) enum Written {
    Part {
        block_id: block::Hash,
        stripe: u32,
        index: u32,
        bytes: u64,
    },
    FlaggedPart {
        block_id: block::Hash,
        stripe: u32,
        index: u32,
        bytes: u64,
        flags: HaveFlags,
        /// This node relays a proposer's seed as its holder.
        holder_push: bool,
    },
    Have {
        block_id: block::Hash,
        flags: HaveFlags,
        indices: Vec<u32>,
    },
    WantEnd {
        want_id: u32,
        sent: u16,
        reason: WantEndReason,
    },
    /// The block a `HeaderMeta` names, when stage tracing is on.
    HeaderMeta(Option<block::Hash>),
    /// A metadata piece.
    Hints(block::Hash, usize),
}

impl Written {
    fn of(item: DataQueueItem) -> Self {
        match item {
            DataQueueItem::HeaderMeta(message) => {
                Written::HeaderMeta(header_meta_trace_id(&message))
            }
            DataQueueItem::Hints { block_id, frame } => Written::Hints(block_id, frame.piece()),
            DataQueueItem::Part {
                block_id,
                stripe,
                part,
                ..
            } => Written::Part {
                block_id,
                stripe,
                index: part.index(),
                // usize -> u64 widens on every supported target.
                bytes: part.wire_payload().len() as u64,
            },
            DataQueueItem::Slices {
                block_id,
                stripe,
                reply,
                ..
            } => Written::Part {
                block_id,
                stripe,
                index: reply.index,
                // usize -> u64 widens on every supported target.
                bytes: reply.len() as u64,
            },
            DataQueueItem::FlaggedPart {
                block_id,
                stripe,
                part,
                flags,
                holder_push,
                ..
            } => Written::FlaggedPart {
                block_id,
                stripe,
                index: part.index(),
                // usize -> u64 widens on every supported target.
                bytes: part.wire_payload().len() as u64,
                flags,
                holder_push,
            },
            DataQueueItem::Have {
                block_id,
                flags,
                indices,
                ..
            } => Written::Have {
                block_id,
                flags,
                indices,
            },
            DataQueueItem::WantEnd {
                want_id,
                sent,
                reason,
                ..
            } => Written::WantEnd {
                want_id,
                sent,
                reason,
            },
        }
    }
}

/// The data stream's one writer (decision-7).
///
/// Items wait unencoded in a FIFO. The writer encodes the head only after the
/// previous frame entered the transport's queue, so the transport's output
/// gate bounds this session's encoded data bytes to the one frame waiting for
/// its grant. A full gate makes the queue wait; nothing is dropped.
/// The session's routine drives the write in its own `select!`, so a blocked
/// write never stalls control reads, timers, or shutdown (`bpv1-54`).
/// The `bpv1-header-meta-want` stream's FIFO writer (decision-7). The session
/// loop polls it, so a peer that stops reading control stops only this
/// writer. A frame that waits [`stall_timeout`] for its bytes ends the session.
struct ControlWriter {
    send: FramedSend,
    queue: VecDeque<Box<Bpv1Message>>,
    in_flight: Option<ControlWrite>,
}

struct ControlWrite {
    msg: Box<Bpv1Message>,
    stall_at: Instant,
    write: BoxFuture<'static, bool>,
}

impl ControlWriter {
    fn new(send: FramedSend) -> Self {
        Self {
            send,
            queue: VecDeque::new(),
            in_flight: None,
        }
    }

    /// Queues `msg` behind every queued message and starts writing if idle.
    fn push(&mut self, msg: Box<Bpv1Message>) {
        self.queue.push_back(msg);
        self.start();
    }

    /// Starts writing the head of the queue unless a frame is in flight.
    fn start(&mut self) {
        if self.in_flight.is_some() {
            return;
        }
        while let Some(msg) = self.queue.pop_front() {
            let Ok(frame) = encode_frame(msg.as_ref()) else {
                continue;
            };
            // Widening usize to u64 is lossless on supported targets.
            let stall_at = Instant::now() + stall_timeout(frame.payload.len() as u64);
            let send = self.send.clone();
            let write = Box::pin(async move { send.send(frame).await.is_ok() });
            self.in_flight = Some(ControlWrite {
                msg,
                stall_at,
                write,
            });
            return;
        }
    }

    fn is_writing(&self) -> bool {
        self.in_flight.is_some()
    }

    /// When the frame in flight stalls, if one is in flight.
    fn stall_at(&self) -> Option<Instant> {
        self.in_flight.as_ref().map(|write| write.stall_at)
    }

    /// Waits until the frame in flight enters the transport's queue. Returns
    /// its message, or `None` once the stream closed. Cancel-safe: the frame
    /// stays in flight until this completes.
    async fn written(&mut self) -> Option<Box<Bpv1Message>> {
        let ok = (&mut self.in_flight.as_mut()?.write).await;
        let write = self.in_flight.take()?;
        ok.then_some(write.msg)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ProofDispatch {
    Task,
    Worker,
    Peer,
}

/// The private trial lets a peer verify a small part when it has credit.
/// Return true when the caller ran the proof. A busy semaphore still
/// parks an async waiter and sends the proof to the blocking pool.
fn submit_part_proof(
    sem: Arc<Semaphore>,
    dispatch: ProofDispatch,
    peer: NodeId,
    token: PartToken,
    tx: mpsc::UnboundedSender<(PartToken, PartResult)>,
    release_tx: DriverTx,
    verify: impl FnOnce() -> PartResult + Send + std::panic::UnwindSafe + 'static,
) -> bool {
    let started = move || {
        tracing::debug!(target: "bpv1_stage", block_id = %token.block_id, ?peer,
            index = token.index, session_gen = token.session_gen,
            "part_proof_started");
    };
    let finished = move |verified: PartResult| {
        tracing::debug!(target: "bpv1_stage", block_id = %token.block_id, ?peer,
            index = token.index, session_gen = token.session_gen,
            ok = matches!(verified, PartResult::Verified(_)), "part_proof_finished");
        #[cfg(test)]
        if let Some(p) = session_replay::probe() {
            lock(&p.proofs).insert((peer, token.index), Instant::now());
        }
        finish_part_proof(&tx, &release_tx, peer, token, verified);
    };
    if dispatch != ProofDispatch::Task {
        let check = move |permit| {
            let _permit = permit;
            let verified = std::panic::catch_unwind(verify).unwrap_or_else(|_| {
                tracing::warn!(block_id = %token.block_id, "BPv1 part proof panicked");
                PartResult::Invalid
            });
            finished(verified);
        };
        let launch = move |permit, inline| {
            started();
            if inline {
                check(permit);
            } else {
                drop(task::spawn_blocking_named("bpv1-verify-part", move || {
                    check(permit);
                }));
            }
        };
        if let Ok(permit) = Arc::clone(&sem).try_acquire_owned() {
            let inline = dispatch == ProofDispatch::Peer;
            launch(permit, inline);
            return inline;
        }
        drop(task::spawn_named("bpv1-wait-proof", async move {
            if let Ok(permit) = sem.acquire_owned().await {
                launch(permit, false);
            }
        }));
        return false;
    }
    drop(task::spawn_named("bpv1-verify-part", async move {
        let Ok(_permit) = sem.acquire_owned().await else {
            return;
        };
        started();
        let verified = match task::spawn_blocking(verify).await {
            Ok(verified) => verified,
            Err(error) => {
                tracing::warn!(block_id = %token.block_id, %error, "BPv1 part proof did not finish");
                PartResult::Invalid
            }
        };
        finished(verified);
    }));
    false
}

/// Hands a proof result to its session. A failed proof, or a result its ended
/// session never reads, releases the part's charge; a delivered part's insert
/// takes the charge instead.
fn finish_part_proof(
    session: &mpsc::UnboundedSender<(PartToken, PartResult)>,
    driver: &DriverTx,
    peer: NodeId,
    token: PartToken,
    verified: PartResult,
) {
    let failed = !matches!(verified, PartResult::Verified(_));
    if session.send((token, verified)).is_err() || failed {
        driver.send(DriverMsg::BlockInput(
            Box::new(BlockInput::ReleasePartCharge {
                block_id: token.block_id,
                index: token.index,
                from_peer: peer,
                session_gen: token.session_gen,
                peer_states: Vec::new(),
            }),
            None,
        ));
    }
}

/// The block a `HeaderMeta` names, when stage tracing is on.
fn header_meta_trace_id(msg: &Bpv1Message) -> Option<block::Hash> {
    match msg {
        Bpv1Message::HeaderMeta { header, .. } | Bpv1Message::HeaderAnnounce { header, .. } if tracing::enabled!(target: "bpv1_stage", tracing::Level::DEBUG) => {
            parse_header(header).map(|parsed| parsed.hash())
        }
        _ => None,
    }
}

/// Traces a control message the transport just queued.
fn trace_control_written(msg: &Bpv1Message, peer: NodeId, session_gen: u64) {
    if let Bpv1Message::Want {
        block_id,
        want_id,
        stripe,
        requested,
        ..
    } = msg
    {
        tracing::debug!(target: "bpv1_stage", %block_id, ?peer, want_id, stripe,
            ?requested, session_gen, "want_written");
    }
}

pub(super) struct DataWriter {
    send: FramedSend,
    pub(super) queue: Bpv1FifoQueue,
    branch_priority: bool,
    in_flight: Option<(Written, BoxFuture<'static, bool>)>,
    /// The peer this writer sends to, for stage tracing.
    peer: Option<NodeId>,
    /// Whether this node traces the frames to `peer`.
    traced: bool,
}

impl DataWriter {
    pub(super) fn new(send: FramedSend) -> Self {
        Self {
            send,
            queue: Bpv1FifoQueue::default(),
            branch_priority: super::compact::private_switch("WAVE_BRANCH_PRIORITY")
                && super::compact::private_switch("WAVE_TREE"),
            in_flight: None,
            peer: None,
            traced: false,
        }
    }

    pub(super) fn with_peer(mut self, local: NodeId, peer: NodeId) -> Self {
        self.peer = Some(peer);
        self.traced = samples(overlap().traced, &local, &peer);
        self
    }

    /// Traces that the writer picked `item`, and what still waits behind it.
    fn trace_selected(&self, item: &DataQueueItem) {
        let (kind, block_id, index) = match item {
            DataQueueItem::HeaderMeta(meta) => ("header_meta", header_meta_trace_id(meta), None),
            DataQueueItem::Hints { block_id, frame } => (
                "compact_hints",
                Some(*block_id),
                // `MAX_PIECES` bounds the index.
                Some(frame.piece() as u32),
            ),
            DataQueueItem::Part { block_id, part, .. }
            | DataQueueItem::FlaggedPart { block_id, part, .. } => {
                ("part", Some(*block_id), Some(part.index()))
            }
            DataQueueItem::Slices {
                block_id, reply, ..
            } => ("part_slices", Some(*block_id), Some(reply.index)),
            DataQueueItem::Have { block_id, .. } => ("have", Some(*block_id), None),
            DataQueueItem::WantEnd { .. } => return,
        };
        let Some(block_id) = block_id else {
            return;
        };
        tracing::debug!(target: "bpv1_stage", %block_id, peer = ?self.peer, kind, index,
            queued = self.queue.len(), queued_part_bytes = self.queue.part_bytes(),
            "writer_selected");
    }

    /// Traces the holder push `item` that starts its write.
    fn trace_holder_push(&self, item: &DataQueueItem) {
        let DataQueueItem::FlaggedPart {
            block_id,
            stripe,
            part,
            holder_push: true,
            ..
        } = item
        else {
            return;
        };
        let (peer, index) = (self.peer, part.index());
        tracing::debug!(target: "bpv1_stage", %block_id, ?peer, stripe, index,
            "holder_push_write_started");
    }

    /// Queues `item` behind every queued item and starts writing if idle.
    pub(super) fn push(&mut self, item: DataQueueItem) {
        self.queue.push_back(item);
        self.start();
    }

    /// Queues the holder push `item` in this peer's stripe rotation and
    /// starts writing if idle ([`Bpv1FifoQueue::push_holder_interleaved`]).
    pub(super) fn push_holder(&mut self, item: DataQueueItem, offset: u32, stripes: u32) {
        self.queue.push_holder_interleaved(item, offset, stripes);
        self.start();
    }

    /// Queues a `HeaderMeta` ahead of every queued item but earlier
    /// `HeaderMeta`s and starts writing if idle (bpv1-8). It still waits
    /// behind the frames already handed to the transport.
    pub(super) fn push_header_meta(&mut self, message: Box<Bpv1Message>) {
        self.queue.push_header_meta(message);
        self.start();
    }

    /// Queues a metadata piece ahead of every queued part and starts writing
    /// if idle.
    fn push_hints(&mut self, block_id: block::Hash, frame: PieceFrame) {
        self.queue.push_hints(block_id, frame);
        self.start();
    }

    /// Starts writing the head of the queue unless a frame is in flight.
    pub(super) fn start(&mut self) {
        if self.in_flight.is_some() {
            return;
        }
        while let Some(item) = self.queue.pop_for_write() {
            if tracing::enabled!(target: "bpv1_stage", tracing::Level::DEBUG) {
                self.trace_holder_push(&item);
                if self.traced {
                    self.trace_selected(&item);
                }
            }
            let Some(frame) = item.encode_outbound() else {
                continue;
            };
            let Ok(prefix) = item.encode_prefix() else {
                continue;
            };
            let written = Written::of(item);
            let send = self.send.clone();
            let write = async move {
                let frames = prefix
                    .into_iter()
                    .map(crate::zakura::transport::OutboundFrame::Frame)
                    .chain([frame]);
                for frame in frames {
                    match send.try_send_outbound(frame) {
                        Ok(()) => {}
                        Err(mpsc::error::TrySendError::Closed(_)) => return false,
                        Err(mpsc::error::TrySendError::Full(frame)) => {
                            metrics::counter!("zakura.p2p.bpv1.data.write.waits").increment(1);
                            tracing::trace!("bpv1 data writer waits for the output gate");
                            if send.send_outbound(frame).await.is_err() {
                                return false;
                            }
                        }
                    }
                }
                true
            };
            self.in_flight = Some((written, Box::pin(write)));
            return;
        }
    }

    pub(super) fn is_writing(&self) -> bool {
        self.in_flight.is_some()
    }

    /// Waits until the frame in flight enters the transport's queue. Returns
    /// what it wrote, or `None` once the stream closed. Cancel-safe: the
    /// frame stays in flight until this completes.
    pub(super) async fn written(&mut self) -> Option<Written> {
        let (_, write) = self.in_flight.as_mut()?;
        let ok = write.await;
        let (written, _) = self.in_flight.take()?;
        ok.then_some(written)
    }
}

/// Decodes one control-stream frame into its machine input, or the close row
/// it violates (`bpv1-61`).
pub(super) fn control_input(frame: &Frame) -> Result<PeerInput, Bpv1CloseRow> {
    let msg = decode_frame::<Bpv1Message>(frame).map_err(|error| match error {
        WireError::OutOfRange("compact extent") => Bpv1CloseRow::Row4BadMetaOrCommitment,
        _ => Bpv1CloseRow::Row2Decode,
    })?;
    Ok(match msg {
        Bpv1Message::HeaderAnnounce { ref header, .. } => {
            let block_id = parse_header(header).ok_or(Bpv1CloseRow::Row2Decode)?.hash();
            PeerInput::RecvHeaderMeta {
                block_id,
                message: Box::new(msg),
            }
        }
        Bpv1Message::Want {
            want_id,
            block_id,
            stripe,
            requested,
            form,
        } => PeerInput::RecvWant(RecvWant {
            want_id,
            block_id,
            stripe,
            requested,
            form,
            masks: Vec::new(),
        }),
        Bpv1Message::WantSlices {
            want_id,
            block_id,
            stripe,
            requested,
            masks,
        } => PeerInput::RecvWant(RecvWant {
            want_id,
            block_id,
            stripe,
            requested,
            form: PartForm::Slices,
            masks,
        }),
        Bpv1Message::StripeDone { block_id, stripe } => {
            PeerInput::RecvStripeDone { block_id, stripe }
        }
        Bpv1Message::BlockDone { block_id } => PeerInput::RecvBlockDone { block_id },
        Bpv1Message::NoPush { block_id } => PeerInput::RecvNoPush { block_id },
        Bpv1Message::Interest(interest) => PeerInput::RecvInterest(interest),
        _ => return Err(Bpv1CloseRow::Row1FrameHeader),
    })
}

/// Decodes one data-stream frame into its machine input, or the close row it
/// violates (`bpv1-61`). A `Part` keeps the received payload; only proof
/// verification copies it into a verified part.
pub(super) fn data_input(frame: Frame) -> Result<PeerInput, Bpv1CloseRow> {
    Ok(match frame.message_type {
        message_type::PART | message_type::PART_PAYLOAD => {
            // bpv1-13: inspect only the 36-byte `(block_id, index)` prefix first.
            let prefix = read_part_prefix(&frame.payload).map_err(|_| Bpv1CloseRow::Row2Decode)?;
            PeerInput::RecvPartPrefix(RecvPartPrefix {
                block_id: prefix.block_id,
                index: prefix.index,
                payload: frame.payload,
                form: if frame.message_type == message_type::PART {
                    PartForm::Proven
                } else {
                    PartForm::Payload
                },
            })
        }
        message_type::PART_SLICES => {
            // The same prefix follows the request's id.
            let prefix = frame.payload.get(4..).map(read_part_prefix);
            let prefix = prefix
                .and_then(Result::ok)
                .ok_or(Bpv1CloseRow::Row2Decode)?;
            PeerInput::RecvPartPrefix(RecvPartPrefix {
                block_id: prefix.block_id,
                index: prefix.index,
                payload: frame.payload,
                form: PartForm::Slices,
            })
        }
        message_type::HEADER_META
        | message_type::HAVE
        | message_type::WANT_END
        | message_type::WANT_PAYLOAD_END
        | message_type::WANT_SLICES_END
        | message_type::COMPACT_HINTS => {
            match decode_frame::<Bpv1Message>(&frame) {
                Ok(msg @ Bpv1Message::HeaderMeta { .. }) => {
                    let Bpv1Message::HeaderMeta { ref header, .. } = msg else {
                        unreachable!("matched HeaderMeta");
                    };
                    let block_id = parse_header(header).ok_or(Bpv1CloseRow::Row2Decode)?.hash();
                    PeerInput::RecvHeaderMeta {
                        block_id,
                        message: Box::new(msg),
                    }
                }
                Ok(Bpv1Message::CompactHints {
                    block_id,
                    piece,
                    bytes,
                }) => PeerInput::RecvHints(RecvHints {
                    block_id,
                    piece: usize::from(piece),
                    bytes,
                }),
                Ok(Bpv1Message::Have {
                    block_id,
                    flags,
                    form,
                    indices,
                }) => PeerInput::RecvHave(RecvHave {
                    block_id,
                    flags,
                    form,
                    indices,
                    frame_bytes: frame.payload.len(),
                }),
                Ok(Bpv1Message::WantEnd {
                    want_id,
                    sent,
                    reason,
                    ..
                }) => PeerInput::RecvWantEnd(RecvWantEnd {
                    want_id,
                    sent,
                    reason,
                }),
                // A `Have` flags byte other than none, push, or push and relay,
                // each with or without the bitmap bit, is a reserved flag
                // (decision-24, decision-33).
                Err(WireError::OutOfRange("compact extent")) => {
                    return Err(Bpv1CloseRow::Row4BadMetaOrCommitment)
                }
                Err(WireError::ReservedFlags(_)) => return Err(Bpv1CloseRow::Row1FrameHeader),
                _ => return Err(Bpv1CloseRow::Row2Decode),
            }
        }
        _ => return Err(Bpv1CloseRow::Row1FrameHeader),
    })
}

#[allow(clippy::too_many_arguments)]
async fn run_peer_routine(
    node: Arc<SharedNode>,
    conn_id: ZakuraConnId,
    peer_node: NodeId,
    session_gen: u64,
    mut ctrl_recv: FramedRecv,
    ctrl_send: FramedSend,
    mut data_recv: FramedRecv,
    data_send: FramedSend,
    mut meta_recv: Option<FramedRecv>,
    mut inputs: mpsc::UnboundedReceiver<PeerInput>,
    snapshot: Arc<Mutex<PullPeerState>>,
    early_data_bytes: Arc<AtomicUsize>,
    split: bool,
    session_cancel: CancellationToken,
    peer_cancel: CancellationToken,
) {
    let peer_cfg = PeerConfig {
        split,
        ..node.config.peer_config(node.profile)
    };
    let (verify_tx, mut verify_rx) = mpsc::unbounded_channel::<(PartToken, PartResult)>();
    let mut session = Session {
        snapshot,
        state: PeerState::new(peer_cfg, peer_node, session_gen),
        node: Arc::clone(&node),
        peer_node,
        ctrl: ControlWriter::new(ctrl_send),
        data: DataWriter::new(data_send).with_peer(node.local_node, peer_node),
        seed_budget: (node.lean_parts
            && node.peer_proof
            && super::compact::private_switch("WAVE_SEED_BUDGET"))
        .then(SeedBudget::default),
        verify_tx,
        pulls: PullTelemetry::default(),
        pushes: PushTelemetry::default(),
        early_data_bytes,
        cancel: session_cancel.clone(),
    };

    let mut last_snapshot: Option<PullPeerState> = None;
    let mut last_early_bytes = usize::MAX;
    {
        zakura_rt::pin! {
            let shutdown = node.shutdown.cancelled();
            let session_cancelled = session_cancel.cancelled();
            let tick_sleep = time::sleep(Duration::ZERO);
            let ctrl_stall = time::sleep(Duration::ZERO);
        }
        let mut armed_tick: Option<Instant> = None;
        let mut armed_ctrl_stall: Option<Instant> = None;

        let mut control_wait: Option<BoxFuture<'static, ()>> = None;
        let mut data_wait: Option<BoxFuture<'static, ()>> = None;

        loop {
            // Update the pull-capacity snapshot `BlockTable::plan_stripe` reads,
            // taking the lock only when the state actually changed.
            let next_snapshot = pull_state(&session.state, Instant::now());
            if last_snapshot != Some(next_snapshot) {
                *lock(&session.snapshot) = next_snapshot;
                last_snapshot = Some(next_snapshot);
            }
            let early_bytes = session.state.early_data_bytes();
            if early_bytes != last_early_bytes {
                session
                    .early_data_bytes
                    .store(early_bytes, Ordering::Release);
                last_early_bytes = early_bytes;
            }
            if session.state.is_closed() || session_cancel.is_cancelled() {
                break;
            }
            // The proposer's direct copies keep an otherwise idle upload busy
            // (decision-19). The writer admits each batch only once everything
            // queued before it is in the transport's queue.
            if !session.data.is_writing()
                && session.data.queue.is_empty()
                && session.state.has_copies()
            {
                if !session.apply(Instant::now(), PeerInput::DataIdle).await {
                    break;
                }
                continue;
            }

            let data_paused = session.state.is_data_paused();
            let next_tick_at = session.state.next_deadline();
            if next_tick_at != armed_tick {
                armed_tick = next_tick_at;
                if let Some(deadline) = next_tick_at {
                    tick_sleep.as_mut().reset(deadline);
                }
            }
            let ctrl_stall_at = session.ctrl.stall_at();
            if ctrl_stall_at != armed_ctrl_stall {
                armed_ctrl_stall = ctrl_stall_at;
                if let Some(at) = ctrl_stall_at {
                    ctrl_stall.as_mut().reset(at);
                }
            }

            let input = zakura_rt::select! {
                _ = &mut shutdown => break,
                _ = &mut session_cancelled => break,
                Some(input) = inputs.recv() => input,
                Some((token, verified)) = verify_rx.recv() => match verified {
                    PartResult::Verified(part) => PeerInput::PartVerified { token, part },
                    PartResult::Invalid => PeerInput::PartFailed { token },
                    PartResult::Unjoined(fragment) => PeerInput::PartUnjoined { token, fragment },
                },
                _ = async { if let Some(f) = &mut control_wait { f.await; } }, if control_wait.is_some() => {
                    control_wait = None;
                    continue;
                }
                _ = async { if let Some(f) = &mut data_wait { f.await; } }, if data_wait.is_some() => {
                    data_wait = None;
                    continue;
                }
                frame = async { meta_recv.as_mut()?.recv().await }, if meta_recv.is_some() => {
                    let Some(frame) = frame else { break };
                    #[cfg(not(zakura_sim))]
                    if frame.message_type == message_type::PARITY_METADATA {
                        // Each candidate consumes at most one transaction section.
                        drop(parity::receive(&node, peer_node, session_gen, frame));
                        continue;
                    }
                    peer_cancel.cancel();
                    break;
                }
                frame = ctrl_recv.recv(), if control_wait.is_none() => {
                    let Some(frame) = frame else { break };
                    #[cfg(not(zakura_sim))]
                    if frame.message_type == message_type::PARITY_CONTROL {
                        control_wait = parity::receive(&node, peer_node,session_gen,frame);
                        continue;
                    }
                    match control_input(&frame) {
                        Ok(input @ PeerInput::RecvHeaderMeta { block_id, .. }) => {
                            tracing::debug!(target: "bpv1_stage", %block_id, peer = ?peer_node,
                                session_gen, "header_meta_read");
                            node.reached(block_id, Stage::Metadata, Some(peer_node));
                            input
                        }
                        Ok(PeerInput::RecvWant(want)) => {
                            tracing::debug!(target: "bpv1_stage", block_id = %want.block_id,
                                peer = ?peer_node, want_id = want.want_id, stripe = want.stripe,
                                requested = ?want.requested, session_gen, "want_read");
                            PeerInput::RecvWant(want)
                        }
                        Ok(input) => input,
                        Err(row) => {
                            record_close_metric(row.cause(BPV1_CONTROL_KIND));
                            peer_cancel.cancel();
                            break;
                        }
                    }
                }
                frame = data_recv.recv(), if !data_paused && data_wait.is_none() => {
                    let Some(frame) = frame else { break };
                    #[cfg(not(zakura_sim))]
                    if frame.message_type == message_type::PARITY_DATA {
                        data_wait = parity::receive(&node, peer_node,session_gen,frame);
                        continue;
                    }
                    match data_input(frame) {
                        Ok(input @ PeerInput::RecvHeaderMeta { block_id, .. }) => {
                            tracing::debug!(target: "bpv1_stage", %block_id, peer = ?peer_node,
                                session_gen, "header_meta_read");
                            node.reached(block_id, Stage::Metadata, Some(peer_node));
                            input
                        }
                        Ok(PeerInput::RecvPartPrefix(part)) => {
                            tracing::debug!(target: "bpv1_stage", block_id = %part.block_id,
                                peer = ?peer_node, index = part.index, session_gen, "part_frame_read");
                            if let Some(stages) = node.stages.as_ref().filter(|_| node.trace_repair) {
                                lock(stages).part_arrived(&part, Instant::now());
                            }
                            PeerInput::RecvPartPrefix(part)
                        }
                        Ok(PeerInput::RecvHave(have)) => {
                            tracing::debug!(target: "bpv1_stage", block_id = %have.block_id,
                                peer = ?peer_node, push = have.flags.push(), relay = have.flags.relay(),
                                indices = ?have.indices,
                                session_gen, "have_read");
                            PeerInput::RecvHave(have)
                        }
                        Ok(input) => input,
                        Err(row) => {
                            record_close_metric(row.cause(BPV1_DATA_KIND));
                            peer_cancel.cancel();
                            break;
                        }
                    }
                }
                written = session.ctrl.written(), if session.ctrl.is_writing() => {
                    let Some(msg) = written else { break };
                    trace_control_written(&msg, peer_node, session_gen);
                    session.ctrl.start();
                    continue;
                }
                _ = &mut ctrl_stall, if armed_ctrl_stall.is_some() => {
                    armed_ctrl_stall = None;
                    PeerInput::ControlStalled
                }
                written = session.data.written(), if session.data.is_writing() => {
                    let Some(written) = written else { break };
                    if !session.written(written).await {
                        break;
                    }
                    continue;
                }
                _ = &mut tick_sleep, if armed_tick.is_some() => {
                    armed_tick = None;
                    PeerInput::Tick
                }
            };
            if !session.apply(Instant::now(), input).await {
                break;
            }
        }
    }

    // Unified close & teardown (`bpv1-62`):
    // cancel peer on protocol close or repeat neutral stall, stop & join data writer,
    // and emit `SessionEnded`.
    if session.state.close_cause().is_some() || session.state.is_closed_neutral() {
        peer_cancel.cancel();
    }
    session_cancel.cancel();

    // Proof results this session will never insert release their part charges.
    // Closing first sends every later result back to its worker, which
    // releases its own charge.
    verify_rx.close();
    while let Ok((token, verified)) = verify_rx.try_recv() {
        if matches!(verified, PartResult::Verified(_)) {
            node.drive(BlockInput::ReleasePartCharge {
                block_id: token.block_id,
                index: token.index,
                from_peer: peer_node,
                session_gen: token.session_gen,
                peer_states: Vec::new(),
            });
        }
    }

    let end_step = session.state.step(Instant::now(), PeerInput::SessionEnd);
    for ev in &end_step.events {
        record_peer_event(ev, &peer_node);
    }
    // `remove_peer` may have taken this session's entry first, as the handler's
    // disconnect does. Its state in the table is still this session's to end.
    node.drive(BlockInput::MetaSessionEnded {
        peer: peer_node,
        session_gen,
    });
    {
        let mut sessions = node.lock_sessions();
        if sessions
            .get(&peer_node)
            .is_some_and(|s| s.conn_id == conn_id && s.session_gen == session_gen)
        {
            sessions.remove(&peer_node);
            node.fallback.set_peer_live(peer_node, false);
        }
    }
    // `SessionEnded` releases every claim and pending push of this session,
    // including the claims of grants still queued in its inbox.
    node.driver_tx.send(DriverMsg::SessionEnded {
        peer_node,
        session_gen,
    });
}

/// Parses a `Part` frame payload and verifies its proof for `expected_index`
/// under `part_root` (bpv1-12). Returns `None` for any malformed or unproven
/// frame.
pub(super) fn parse_and_verify_part_frame(
    payload: &[u8],
    key: &PartProofKey,
    expected_index: u32,
) -> Option<VerifiedPart> {
    let coding = &key.coding;
    // Format: block_id(32) || index(4) || depth(1) || siblings(32*depth) || payload(wire_len(index))
    let mut reader = BoundedReader::new(payload);
    let (_block_id, index) = reader.read::<(BlockHash, LeU32)>().ok()?;
    if index != expected_index {
        return None;
    }
    let depth = usize::from(reader.read::<crate::zakura::wire_codec::U8>().ok()?);
    if depth != coding.tree_depth() || depth.saturating_mul(32) > reader.remaining() {
        return None;
    }
    let mut siblings = Vec::with_capacity(depth);
    for _ in 0..depth {
        siblings.push(reader.array::<32>("sibling").ok()?);
    }
    // The proof check pads the payload to `S` after checking its exact length.
    let wire_payload = reader.bytes(reader.remaining(), "part_payload").ok()?;
    verify_part_proof(
        coding,
        &key.enc_id,
        &key.part_root,
        index,
        siblings,
        wire_payload,
    )
    .ok()
}

/// Parses a `PartPayload` frame payload and verifies it for `expected_index`
/// against the block's checked `tree`. Returns `None` for any malformed or
/// different part.
pub(super) fn parse_and_verify_payload_frame(
    payload: &[u8],
    key: &PartProofKey,
    tree: &Arc<PartTree>,
    expected_index: u32,
) -> Option<VerifiedPart> {
    let mut reader = BoundedReader::new(payload);
    let (_block_id, index) = reader.read::<(BlockHash, LeU32)>().ok()?;
    if index != expected_index || tree.root() != key.part_root {
        return None;
    }
    let wire_payload = reader.bytes(reader.remaining(), "part_payload").ok()?;
    verify_tree_part(&key.coding, &key.enc_id, tree, index, wire_payload).ok()
}

/// Parses `bytes` as exactly one block header, with no trailing bytes.
pub(super) fn parse_header(bytes: &[u8]) -> Option<Header> {
    let mut slice = bytes;
    let header =
        <Header as zakura_chain::serialization::ZcashDeserialize>::zcash_deserialize(&mut slice)
            .ok()?;
    slice.is_empty().then_some(header)
}

/// The table's envelope of a decoded `HeaderMeta`, or `None` for another
/// message or a header that does not parse.
pub(super) fn decode_meta_envelope(
    block_id: block::Hash,
    message: Bpv1Message,
) -> Option<Box<MetaEnvelope>> {
    let envelope = match message {
        Bpv1Message::HeaderMeta {
            header,
            binding,
            coding,
            part_root,
            proposer_node,
            compact,
        } => MetaEnvelope {
            compact,
            manifest: None,
            block_id,
            header_bytes: header,
            binding,
            coding,
            part_root,
            proposer_node,
        },
        Bpv1Message::HeaderAnnounce {
            header,
            binding,
            coding,
            part_root,
            proposer_node,
            manifest,
        } => MetaEnvelope {
            compact: None,
            manifest: Some(manifest),
            block_id,
            header_bytes: header,
            binding,
            coding,
            part_root,
            proposer_node,
        },
        _ => return None,
    };
    parse_header(&envelope.header_bytes)?;
    Some(Box::new(envelope))
}

// ============================================================================
// Metrics & Tracing Translation
// ============================================================================

impl Session {
    /// Records `step`'s events as metrics and traces, and tracks pull timings.
    fn observe(&mut self, now: Instant, step: &PeerStep) {
        let node = &self.node;
        let peer_node = self.peer_node;
        let active_pulls = &mut self.pulls.active;
        let pending_pull_est = &mut self.pulls.granted_arrival;
        for ev in &step.events {
            record_peer_event(ev, &peer_node);
        }
        for output in &step.outputs {
            match output {
                PeerOutput::InsertPart { block_id, part, .. } => {
                    let index = part.index();
                    if is_sampled_part(block_id, index) {
                        tracing::debug!(?peer_node, ?block_id, index, "bpv1 sampled part verified");
                    }
                }
                PeerOutput::SendControl(msg) => {
                    if let Bpv1Message::Want {
                        want_id,
                        block_id,
                        stripe,
                        requested,
                        ..
                    } = msg.as_ref()
                    {
                        // The trace keeps the RTT and rate the planner used.
                        let arrival = pending_pull_est.take();
                        active_pulls.insert(
                            *want_id,
                            ActivePullTelemetry {
                                block_id: *block_id,
                                stripe: *stripe,
                                bytes: u64::from(requested.count())
                                    .saturating_mul(self.state.part_bytes_of(block_id)),
                                issued_at: now,
                                estimated_arrival: arrival.map_or(now, |a| a.at),
                                first_part_at: None,
                                // A pull RTT is far below u64::MAX milliseconds.
                                rtt_ms: arrival.map(|a| a.rtt.as_millis() as u64),
                                rate_bps: arrival.map(|a| a.rate_bps),
                                outcome: PullOutcome::OnTime,
                            },
                        );
                    }
                }
                _ => {}
            }
        }
        for ev in &step.events {
            match ev {
                PeerEvent::PartPrefix {
                    block_id,
                    index,
                    auth,
                } => {
                    if let PartAuth::Want(want_id) = auth {
                        if let Some(pull) = active_pulls.get_mut(want_id) {
                            pull.first_part_at.get_or_insert(now);
                        }
                    }
                    if is_sampled_part(block_id, *index) {
                        tracing::debug!(
                            ?peer_node,
                            ?block_id,
                            index,
                            ?auth,
                            "bpv1 sampled part arrived"
                        );
                    }
                }
                PeerEvent::PartDropped {
                    reason: DropReason::AfterStop,
                    ..
                } => {
                    metrics::counter!("zakura.p2p.bpv1.part.surplus_after_k").increment(1);
                }
                PeerEvent::WantLate { want_id, .. } => {
                    if let Some(pull) = active_pulls.get_mut(want_id) {
                        tracing::debug!(target: "bpv1_stage", block_id = %pull.block_id, peer = ?peer_node,
                            stripe = pull.stripe, want_id, "pull_late");
                        pull.outcome = PullOutcome::Late;
                    }
                }
                PeerEvent::WantDeadline { want_id, .. } => {
                    if let Some(pull) = active_pulls.get_mut(want_id) {
                        pull.outcome = PullOutcome::Deadline;
                    }
                }
                PeerEvent::WantEnded { want_id, .. } => {
                    if let Some(pull) = active_pulls.remove(want_id) {
                        let estimated_ms = pull
                            .estimated_arrival
                            .saturating_duration_since(pull.issued_at)
                            .as_millis() as u64;
                        let observed_first_ms = pull.first_part_at.map(|t| {
                            t.saturating_duration_since(pull.issued_at).as_millis() as u64
                        });
                        let observed_last_ms =
                            now.saturating_duration_since(pull.issued_at).as_millis() as u64;
                        node.record_pull_trace(PullTraceRecord {
                            peer: peer_node,
                            block_id: pull.block_id,
                            stripe: pull.stripe,
                            bytes: pull.bytes,
                            rtt_ms: pull.rtt_ms,
                            rate_bps: pull.rate_bps,
                            estimated_ms,
                            observed_first_ms,
                            observed_last_ms,
                            outcome: pull.outcome,
                        });
                    }
                }
                _ => {}
            }
        }
    }
}

fn record_close_metric(cause: Bpv1CloseCause) {
    metrics::counter!("zakura.p2p.bpv1.close", "row" => cause.row.label()).increment(1);
    tracing::debug!(
        row = cause.row.label(),
        stream_kind = cause.stream_kind,
        stream_version = cause.stream_version,
        "bpv1 protocol close"
    );
}

fn record_peer_event(event: &PeerEvent, peer: &NodeId) {
    match event {
        PeerEvent::WantEnded {
            block_id,
            want_id,
            sent,
            attributed,
            reason,
        } => {
            tracing::debug!(target: "bpv1_stage", %block_id, ?peer, want_id, sent, attributed,
                ?reason, "want_end_read");
        }
        PeerEvent::PartDropped {
            block_id,
            index,
            reason,
        } => {
            // Surplus parts after `k` are routine; every other drop loses a
            // part that the block may still need.
            if *reason != DropReason::AfterStop {
                tracing::debug!(target: "bpv1_stage", %block_id, index, ?peer, ?reason,
                    "part_dropped");
            }
            let label = match reason {
                DropReason::AfterStop => "after_stop",
                DropReason::RetiredLate => "retired_late",
                DropReason::Unwanted => "unwanted",
                DropReason::EarlyAged => "early_aged",
                DropReason::EarlyFull => "early_full",
                DropReason::EarlyOversize => "early_oversize",
                DropReason::LocalCapacity => "local_capacity",
                DropReason::NotAdmitted => "not_admitted",
                DropReason::MetaDropped => "meta_dropped",
            };
            metrics::counter!("zakura.p2p.bpv1.part.dropped", "reason" => label).increment(1);
        }
        PeerEvent::WantLate { released, .. } => {
            metrics::counter!("zakura.p2p.bpv1.pull.late").increment(1);
            // Widening usize to u64 is lossless on supported 64-bit targets.
            metrics::counter!("zakura.p2p.bpv1.pull.late_released_parts")
                .increment(*released as u64);
        }
        PeerEvent::WantDeadline { .. } => {
            metrics::counter!("zakura.p2p.bpv1.want.deadline_released").increment(1);
        }
        PeerEvent::Parked => {
            metrics::counter!("zakura.p2p.bpv1.session.parked").increment(1);
        }
        PeerEvent::HaveSent {
            block_id,
            count,
            delayed,
        } => {
            let group = if *delayed { "delayed" } else { "initial" };
            tracing::debug!(target: "bpv1_stage", %block_id, ?peer, count, group,
                "have_queued");
            // Widening usize to u64 is lossless on supported 64-bit targets.
            metrics::counter!("zakura.p2p.bpv1.have.indices", "group" => group)
                .increment(*count as u64);
        }
        PeerEvent::HaveSentToProposer { block_id, count } => {
            tracing::debug!(target: "bpv1_stage", %block_id, ?peer, count, "have_to_proposer");
            // Widening usize to u64 is lossless on supported 64-bit targets.
            metrics::counter!("zakura.p2p.bpv1.have.indices", "group" => "proposer")
                .increment(*count as u64);
        }
        PeerEvent::ProposerHeardHave { block_id, indices } => {
            tracing::debug!(target: "bpv1_stage", %block_id, ?peer, ?indices,
                "proposer_heard_have");
        }
        PeerEvent::HeldSeedsEnded {
            block_id,
            sent,
            dropped,
        } => {
            tracing::debug!(target: "bpv1_stage", %block_id, ?peer, sent, dropped, "held_seeds_ended");
            // Widening usize to u64 is lossless on supported 64-bit targets.
            metrics::counter!("zakura.p2p.bpv1.seed.held", "outcome" => "sent")
                .increment(*sent as u64);
            metrics::counter!("zakura.p2p.bpv1.seed.held", "outcome" => "dropped")
                .increment(*dropped as u64);
        }
        PeerEvent::CopiesQueued { bytes, .. } => {
            metrics::counter!("zakura.p2p.bpv1.seed.bytes", "deal" => "direct").increment(*bytes);
        }
        PeerEvent::PushFlagged { count, .. } => {
            // Widening usize to u64 is lossless on supported 64-bit targets.
            metrics::counter!("zakura.p2p.bpv1.push.flagged").increment(*count as u64);
        }
        PeerEvent::HaveSkippedAtDeadline { count, .. } => {
            // Widening usize to u64 is lossless on supported 64-bit targets.
            metrics::counter!("zakura.p2p.bpv1.have.skipped_at_deadline").increment(*count as u64);
        }
        _ => {}
    }
}

fn record_block_event(event: &BlockEvent) {
    match event {
        BlockEvent::PushLate { peer, block_id } => {
            metrics::counter!("zakura.p2p.bpv1.push.late_released").increment(1);
            tracing::debug!(target: "bpv1_stage", %block_id, ?peer, "push_late");
        }
        BlockEvent::RepairRound { block_id, round } => {
            tracing::debug!(target: "bpv1_stage", %block_id, round, "repair_round");
        }
        BlockEvent::PartDuplicates { count, .. } => {
            metrics::histogram!("zakura.p2p.bpv1.part.duplicates").record(f64::from(*count));
        }
        BlockEvent::MetaPendingAged { .. } => {
            metrics::counter!("zakura.p2p.bpv1.pending_meta.aged").increment(1);
        }
        BlockEvent::MetaPendingDropped { .. } => {
            metrics::counter!("zakura.p2p.bpv1.pending_meta.dropped").increment(1);
        }
        BlockEvent::BlockAdmitted { block_id } => {
            tracing::debug!(target: "bpv1_stage", %block_id, "block_admitted");
        }
        BlockEvent::CommitmentVerified { block_id } => {
            tracing::info!(target: "bpv1_stage", %block_id, "commitment_verified");
        }
        BlockEvent::StripeReachedK { block_id, stripe } => {
            #[cfg(test)]
            if let Some(p) = session_replay::probe() {
                lock(&p.reached).push((*stripe, p.us()));
            }
            tracing::info!(target: "bpv1_stage", %block_id, stripe, "stripe_received");
        }
        BlockEvent::Verdict { verdict, .. } => {
            let label = match verdict {
                VerifierVerdict::Valid => "valid",
                VerifierVerdict::RootMismatch => "root_mismatch",
                VerifierVerdict::LocalCapacity => "local_capacity",
                VerifierVerdict::Invalid => "invalid",
                VerifierVerdict::Duplicate => "duplicate",
            };
            metrics::counter!("zakura.p2p.bpv1.verdict", "kind" => label).increment(1);
        }
        BlockEvent::FallbackStarted { block_id, reason } => {
            let label = match reason {
                FallbackReason::Deadline => "deadline",
                FallbackReason::ReencodeFailed => "re_encode",
                FallbackReason::RootMismatch => "root_mismatch",
                FallbackReason::LocalCapacity => "local_capacity",
                FallbackReason::VerifyDeadline => "verify_deadline",
            };
            tracing::debug!(target: "bpv1_stage", %block_id, reason = label, "fallback_started");
            metrics::counter!("zakura.p2p.bpv1.fallback.reason", "reason" => label).increment(1);
        }
        BlockEvent::Parked { block_id } => {
            tracing::debug!(target: "bpv1_stage", %block_id, "verify_parked");
            metrics::counter!("zakura.p2p.bpv1.verify.parked").increment(1);
        }
        BlockEvent::Assembled { since_meta, .. } => {
            metrics::histogram!("zakura.p2p.bpv1.assembly.seconds")
                .record(since_meta.as_secs_f64());
        }
        BlockEvent::CompactInstalled => {
            metrics::counter!("zakura.p2p.bpv1.compact.installed").increment(1)
        }
        BlockEvent::PartInserted {
            block_id,
            index,
            first,
            from_peer,
            source,
        } => {
            #[cfg(test)]
            if let Some(p) = session_replay::probe() {
                if let Some(when) = lock(&p.proofs).remove(&(*from_peer, *index)) {
                    p.sample("return_insert", when.elapsed());
                }
            }
            #[cfg(test)]
            if let Some(p) = session_replay::probe() {
                if matches!(source, PartSource::Pull | PartSource::Repair) {
                    let bytes = p.lengths[*index as usize];
                    p.bytes[6].fetch_add(bytes, Ordering::Relaxed);
                    if *first && !lock(&p.reached).iter().any(|(s, _)| *s == *index / 86) {
                        p.bytes[5].fetch_add(bytes, Ordering::Relaxed);
                    }
                }
            }
            let label = match source {
                PartSource::Seed => "seed",
                PartSource::Direct => "direct",
                PartSource::Push => "push",
                PartSource::Pull => "pull",
                PartSource::Repair => "repair",
            };
            metrics::counter!("zakura.p2p.bpv1.part.received", "source" => label).increment(1);
            tracing::debug!(target: "bpv1_stage", %block_id, index, first, ?from_peer,
                source = label, "part_inserted");
        }
        BlockEvent::FirstPartStored {
            meta_to_first_part,
            first_part_to_stored,
            ..
        } => {
            metrics::histogram!("zakura.p2p.bpv1.meta_to_first_part.seconds")
                .record(meta_to_first_part.as_secs_f64());
            metrics::histogram!("zakura.p2p.bpv1.first_part_to_verified.seconds")
                .record(first_part_to_stored.as_secs_f64());
        }
        BlockEvent::Outcome { outcome, .. } => {
            let label = match outcome {
                BlockOutcome::Normal => "normal",
                BlockOutcome::Repair => "repair",
                BlockOutcome::Fallback => "fallback",
            };
            metrics::counter!("zakura.p2p.bpv1.ladder.outcome", "outcome" => label).increment(1);
        }
        _ => {}
    }
}

/// Counts and traces a solved block that BPv1 left to existing relay. No
/// reason bumps `zakura.p2p.bpv1.fallback_reason`: existing relay carries
/// the block, and most reasons, such as a pool-built coinbase, are benign.
fn record_publish_skipped(block_id: block::Hash, reason: Bpv1PublishSkip) {
    let reason = reason.label();
    metrics::counter!("zakura.p2p.bpv1.origin_publish_skipped", "reason" => reason).increment(1);
    tracing::debug!(target: "bpv1_stage", %block_id, reason, "origin_publish_skipped");
}

fn record_proposer_event(event: &ProposerEvent) {
    match event {
        ProposerEvent::PublishSkipped { block_id, reason } => {
            record_publish_skipped(*block_id, *reason);
        }
        ProposerEvent::Solved { block_id } => {
            tracing::debug!(target: "bpv1_stage", %block_id, "origin_publish");
        }
        // 04 §2: each holder's pushed seeds, push rate, and predicted finish.
        ProposerEvent::SeedPlanned {
            block_id,
            peer,
            pushed,
            other,
            push_rate,
            finish,
        } => {
            tracing::debug!(
                target: "bpv1_stage",
                %block_id,
                ?peer,
                pushed,
                other,
                push_rate,
                finish_ms = finish.as_millis(),
                "seed_planned"
            );
        }
        // One line per block on holder exclusion and balance.
        ProposerEvent::SeedPlanAudit { block_id, audit } => {
            tracing::debug!(
                target: "bpv1_stage",
                %block_id,
                eligible = audit.eligible,
                active_holders = audit.active_holders,
                max_pushed_per_block = audit.max_pushed_per_block,
                excluded_total = audit.excluded_total,
                excluded_loss = audit.excluded_loss,
                excluded_miss = audit.excluded_miss,
                capped_exclusions = audit.capped_exclusions,
                median_peer_loss_ppm = audit.median_peer_loss_ppm,
                "seed_plan_audit"
            );
        }
        _ => {}
    }
}

/// Runs one `table` transition at `now` and applies its effects on the
/// shared body claims before the caller unlocks `table`.
///
/// Publishes the window first, because native block sync and header sync read
/// it when they react to a header. Then applies the step's claims, extensions
/// and releases in order, and returns the step without them. Several tasks
/// step `table`, and each runs the rest of its outputs after unlocking. The
/// shared claims know an entry only by its hash, so a claim or release run
/// after unlocking could land after a later step's claim or release of the
/// same hash.
fn step_block_table(
    table: &mut BlockTable,
    fallback: &dyn BlockFallbackPort,
    now: Instant,
    input: BlockInput,
) -> BlockStep {
    let step = table.step(now, input);
    finish_step(table, fallback, step)
}

fn finish_step(
    table: &mut BlockTable,
    fallback: &dyn BlockFallbackPort,
    mut step: BlockStep,
) -> BlockStep {
    if let Some(window) = table.take_window_change() {
        fallback.publish_window(window);
    }
    step.outputs.retain(|output| match *output {
        BlockOutput::ClaimBody { block_id, deadline } => {
            let installed = fallback.claim(block_id, deadline);
            tracing::debug!(target: "bpv1_stage", %block_id, installed, "body_claim_installed");
            false
        }
        BlockOutput::ExtendBodyClaim { block_id, deadline } => {
            let extended = fallback.extend(block_id, deadline);
            tracing::debug!(target: "bpv1_stage", %block_id, extended, "body_claim_extended");
            false
        }
        BlockOutput::ReleaseBodyClaim { block_id, reason } => {
            let released = fallback.release(block_id, reason);
            tracing::debug!(target: "bpv1_stage", %block_id, ?reason, released,
                "body_claim_released");
            false
        }
        _ => true,
    });
    step
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One driver message for the lane tests: its input's variant and the
    /// part index or stripe that tells it apart.
    fn lane_label(msg: &DriverMsg) -> String {
        let DriverMsg::BlockInput(input, _) = msg else {
            return "other".to_string();
        };
        match &**input {
            BlockInput::InsertPart { part, .. } => format!("insert:{}", part.index()),
            BlockInput::StripeJobDone { stripe, .. } => format!("stripe_done:{stripe}"),
            BlockInput::PeerAnnounced { indices, .. } => format!("announced:{}", indices[0]),
            BlockInput::PlanPulls { stripe, .. } => format!("plan:{stripe}"),
            BlockInput::PushFlagged { indices, .. } => format!("flagged:{}", indices[0]),
            _ => "other".to_string(),
        }
    }

    #[test]
    fn grouping_respects_lane_order_timer_budget_and_barriers() {
        let (tx, normal) = mpsc::unbounded_channel();
        let (priority, urgent) = mpsc::unbounded_channel();
        let tx = DriverTx(tx);
        let offer = |id, n| {
            DriverMsg::BlockInput(
                Box::new(BlockInput::PeerAnnounced {
                    block_id: block::Hash([id; 32]),
                    peer: super::super::test_support::node_id(1),
                    peer_states: Vec::new(),
                    indices: (0..n).collect(),
                }),
                None,
            )
        };
        let mut queues = DriverQueues { normal, urgent };
        for n in [2000, 2096, 1] {
            tx.send(offer(1, n));
        }
        tx.send(offer(2, 1));
        tx.send(DriverMsg::WakeTick);
        for _ in 0..DRIVER_BATCH {
            tx.send(offer(2, 1));
        }
        DriverTx(priority).send(DriverMsg::WakeTick);
        let first = queues.normal.try_recv().unwrap();
        let mut sizes = Vec::new();
        queues.run_batch(first, true, |q, lane| {
            sizes.push(match q.msg {
                DriverMsg::Offers(_, group) => group.len(),
                DriverMsg::WakeTick if lane == DriverLane::Urgent => 0,
                DriverMsg::WakeTick => usize::MAX,
                _ => 1,
            });
        });
        assert_eq!(&sizes[..6], &[0, 2, 1, 1, usize::MAX, OFFER_BATCH]);
        assert_eq!(sizes[5..].iter().sum::<usize>(), DRIVER_BATCH - 6);
        assert_eq!(
            std::iter::from_fn(|| queues.normal.try_recv().ok()).count(),
            6
        );
    }

    /// Plan 15 Fix 4.3: stripe results and verified parts take the urgent
    /// lane with relay flags. Other flags take the normal lane.
    /// The driver runs every queued urgent input first and keeps each
    /// lane's order, so one block's inserts and stripe results reach the
    /// table in the order the sessions and stripe jobs queued them.
    #[test]
    fn urgent_lane_keeps_each_blocks_order_ahead_of_normal_inputs() {
        let encoded = super::super::codec::encode_body(&Profile::W2, &[7u8; 4_096], 1)
            .expect("a small body encodes");
        let block_id = block::Hash([9; 32]);
        let peer = super::super::test_support::node_id(1);
        let insert = |index: usize| BlockInput::InsertPart {
            block_id,
            part: encoded.parts[index].clone(),
            from_peer: peer,
            session_gen: 1,
            auth: PartAuth::Want(1),
            peer_states: Vec::new(),
        };
        let stripe_done = |stripe| BlockInput::StripeJobDone {
            work_id: super::super::blocks::WorkId(1),
            block_id,
            stripe,
            result: Err(()),
        };
        let inputs = vec![
            BlockInput::PeerAnnounced {
                peer,
                block_id,
                indices: vec![5],
                peer_states: Vec::new(),
            },
            insert(0),
            BlockInput::PlanPulls {
                peer,
                block_id,
                stripe: 0,
                peer_states: Vec::new(),
            },
            stripe_done(0),
            BlockInput::PushFlagged {
                peer,
                session_gen: 1,
                block_id,
                indices: vec![6],
                relay: false,
                live: true,
            },
            BlockInput::PushFlagged {
                peer,
                session_gen: 1,
                block_id,
                indices: vec![1],
                relay: true,
                live: true,
            },
            insert(1),
            stripe_done(1),
        ];
        let (normal_tx, normal) = mpsc::unbounded_channel();
        let (urgent_tx, urgent) = mpsc::unbounded_channel();
        let (normal_tx, urgent_tx) = (DriverTx(normal_tx), DriverTx(urgent_tx));
        for input in inputs {
            let tx = match DriverLane::of(&input) {
                DriverLane::Urgent => &urgent_tx,
                DriverLane::Normal => &normal_tx,
            };
            tx.send(DriverMsg::BlockInput(Box::new(input), None));
        }
        let mut queues = DriverQueues { normal, urgent };
        let first = queues.normal.try_recv().expect("a normal input is queued");
        let mut ran = Vec::new();
        queues.run_batch(first, false, |queued, lane| {
            ran.push((lane, lane_label(&queued.msg)));
        });
        let urgent = DriverLane::Urgent;
        let normal = DriverLane::Normal;
        assert_eq!(
            ran,
            [
                (urgent, "insert:0".to_string()),
                (urgent, "stripe_done:0".to_string()),
                (urgent, "flagged:1".to_string()),
                (urgent, "insert:1".to_string()),
                (urgent, "stripe_done:1".to_string()),
                (normal, "announced:5".to_string()),
                (normal, "plan:0".to_string()),
                (normal, "flagged:6".to_string()),
            ]
        );
    }

    /// The result of each job the table starts takes the urgent lane, so a
    /// block's admission, compact result, assembly and verdict never wait
    /// behind queued `Have`s. Peer bookkeeping keeps the normal lane, even
    /// when it plans or releases a block's pulls.
    #[test]
    fn job_results_take_the_urgent_lane_and_peer_bookkeeping_the_normal() {
        use super::super::blocks::{HeaderAdmissionResult, ReleaseReason, WorkId};
        let work_id = WorkId(1);
        let block_id = block::Hash([9; 32]);
        let peer = super::super::test_support::node_id(1);
        let urgent = [
            BlockInput::HeaderAdmitted {
                work_id,
                result: HeaderAdmissionResult::Admitted {
                    height: 5,
                    parent_hash: block::Hash([8; 32]),
                },
            },
            BlockInput::UnknownParentChecked {
                work_id,
                verdict: UnknownParentVerdict::Park,
            },
            BlockInput::CommitmentChecked {
                work_id,
                ok: true,
                peers: vec![peer],
                rng_seed: 0,
                tree: None,
            },
            // An empty result still frees its job's scratch.
            BlockInput::CompactDone {
                work_id,
                parts: Vec::new(),
                peer_states: Vec::new(),
            },
            BlockInput::BlockAssembled { work_id, block_id },
            BlockInput::VerifierVerdict {
                work_id,
                block_id,
                verdict: VerifierVerdict::Valid,
            },
        ];
        for input in &urgent {
            assert_eq!(DriverLane::of(input), DriverLane::Urgent, "{input:?}");
        }
        let normal = [
            BlockInput::ReleasePartCharge {
                block_id,
                index: 0,
                from_peer: peer,
                session_gen: 1,
                peer_states: Vec::new(),
            },
            BlockInput::ReleaseClaims {
                peer,
                session_gen: 1,
                block_id,
                stripe: 0,
                slots: vec![0],
                reason: ReleaseReason::Refused,
                peer_states: Vec::new(),
            },
            BlockInput::PeerBlockDone {
                peer,
                block_id,
                peer_states: Vec::new(),
            },
            BlockInput::MetaSessionEnded {
                peer,
                session_gen: 1,
            },
        ];
        for input in &normal {
            assert_eq!(DriverLane::of(input), DriverLane::Normal, "{input:?}");
        }
    }

    #[test]
    fn mixed_batch_bounds_urgent_work_and_keeps_the_dequeued_message() {
        let (normal_tx, normal) = mpsc::unbounded_channel();
        let (urgent_tx, urgent) = mpsc::unbounded_channel();
        let (normal_tx, urgent_tx) = (DriverTx(normal_tx), DriverTx(urgent_tx));
        normal_tx.send(DriverMsg::WakeTick);
        for _ in 0..DRIVER_BATCH {
            urgent_tx.send(DriverMsg::WakeTick);
        }
        let mut queues = DriverQueues { normal, urgent };
        let first = queues.normal.try_recv().unwrap();
        let mut lanes = Vec::new();
        queues.run_batch(first, false, |_, lane| lanes.push(lane));
        assert_eq!(lanes.len(), DRIVER_BATCH);
        assert_eq!(lanes.last(), Some(&DriverLane::Normal));
        assert_eq!(queues.urgent.len(), 1);
    }

    /// An urgent batch takes every queued urgent input in order and leaves
    /// the normal queue alone.
    #[test]
    fn urgent_batch_runs_only_urgent_inputs_in_order() {
        let (normal_tx, normal) = mpsc::unbounded_channel();
        let (urgent_tx, urgent) = mpsc::unbounded_channel();
        let (normal_tx, urgent_tx) = (DriverTx(normal_tx), DriverTx(urgent_tx));
        let replay = |session_gen| DriverMsg::ReplayActiveToPeer {
            peer_node: super::super::test_support::node_id(2),
            session_gen,
        };
        normal_tx.send(replay(10));
        for session_gen in 1..=3 {
            urgent_tx.send(replay(session_gen));
        }
        let mut queues = DriverQueues { normal, urgent };
        let first = queues.urgent.try_recv().expect("an urgent input is queued");
        let mut ran = Vec::new();
        queues.run_urgent_batch(first, |queued, lane| {
            if let DriverMsg::ReplayActiveToPeer { session_gen, .. } = queued.msg {
                ran.push((lane, session_gen));
            }
        });
        let urgent = DriverLane::Urgent;
        assert_eq!(ran, [(urgent, 1), (urgent, 2), (urgent, 3)]);
        assert!(queues.normal.try_recv().is_ok());
    }

    /// F-1008: a table deadline that passes while the driver works through
    /// a backlog runs after the batch in flight, ahead of the batches queued
    /// behind it.
    #[tokio::test(start_paused = true)]
    async fn a_due_deadline_runs_between_backlogged_batches() {
        use super::super::{
            blocks::PENDING_META_AGE,
            blocks_tests::missing_parent,
            test_support::{make_envelope, node_id, propagation_pool, startup},
        };
        let shutdown = CancellationToken::new();
        let (_service, handle) = Bpv1Service::start(
            startup(
                Profile::TINY,
                zakura_chain::parameters::Network::new_regtest(Default::default()),
                node_id(1),
                Bpv1Ports::default(),
                &shutdown,
            ),
            propagation_pool(&ZakuraBpv1Config::default(), Profile::TINY),
        );
        let node = &handle.node;
        // Let the driver reach its select.
        tokio::task::yield_now().await;

        // Metadata whose parent is missing waits until `PENDING_META_AGE`.
        node.change_table(|table| {
            let now = Instant::now();
            let coding = Profile::TINY.derive_coding(64, 2).unwrap();
            let received = table.step(
                now,
                BlockInput::MetaReceived {
                    envelope: make_envelope(
                        block::Hash([0x62; 32]),
                        coding,
                        [0xAA; 32],
                        node_id(2),
                    ),
                    from_peer: node_id(2),
                    session_gen: 1,
                },
            );
            missing_parent(table, now, &received, block::Hash([0x61; 32]));
            assert_eq!(table.pending_meta_len(), 1);
        });

        // A full batch, then a probe in the next one.
        for _ in 0..DRIVER_BATCH {
            node.driver_tx.send(DriverMsg::WakeTick);
        }
        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
        node.driver_tx.send(DriverMsg::Probe(Box::new(move |node| {
            let _ = seen_tx.send(node.lock_table().pending_meta_len());
        })));
        // The deadline passes before the driver takes the first batch.
        tokio::time::advance(PENDING_META_AGE).await;
        assert_eq!(
            seen_rx.await.expect("the driver runs the probe"),
            0,
            "the entry ages out before the second batch"
        );
        shutdown.cancel();
    }

    /// Keeps the value of `pending_meta.count` and drops every other metric.
    #[derive(Default)]
    struct PendingMetaRecorder(Arc<std::sync::atomic::AtomicU64>);

    impl metrics::Recorder for PendingMetaRecorder {
        fn describe_counter(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }

        fn describe_gauge(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }

        fn describe_histogram(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }

        fn register_counter(
            &self,
            _: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Counter {
            metrics::Counter::noop()
        }

        fn register_gauge(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
            if key.name() == "zakura.p2p.bpv1.pending_meta.count" {
                metrics::Gauge::from_arc(Arc::clone(&self.0))
            } else {
                metrics::Gauge::noop()
            }
        }

        fn register_histogram(
            &self,
            _: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Histogram {
            metrics::Histogram::noop()
        }
    }

    /// The path tick shows the sizes that every earlier step left, whichever
    /// task ran it. A step itself sets no gauge.
    #[tokio::test(start_paused = true)]
    async fn the_path_tick_shows_the_sizes_other_tasks_left() {
        use super::super::{
            blocks_tests::missing_parent,
            test_support::{make_envelope, node_id, propagation_pool, startup},
        };
        let recorder = PendingMetaRecorder::default();
        let shown = || f64::from_bits(recorder.0.load(Ordering::Relaxed));
        let shutdown = CancellationToken::new();
        let (_service, handle) = metrics::with_local_recorder(&recorder, || {
            Bpv1Service::start(
                startup(
                    Profile::TINY,
                    zakura_chain::parameters::Network::new_regtest(Default::default()),
                    node_id(1),
                    Bpv1Ports::default(),
                    &shutdown,
                ),
                propagation_pool(&ZakuraBpv1Config::default(), Profile::TINY),
            )
        });
        let node = &handle.node;
        node.change_table(|table| {
            let now = Instant::now();
            let coding = Profile::TINY.derive_coding(64, 2).unwrap();
            let received = table.step(
                now,
                BlockInput::MetaReceived {
                    envelope: make_envelope(
                        block::Hash([0x62; 32]),
                        coding,
                        [0xAA; 32],
                        node_id(2),
                    ),
                    from_peer: node_id(2),
                    session_gen: 1,
                },
            );
            missing_parent(table, now, &received, block::Hash([0x61; 32]));
            assert_eq!(table.pending_meta_len(), 1);
        });
        assert_eq!(shown(), 0.0);
        run_path_tick(node);
        assert_eq!(shown(), 1.0);
        shutdown.cancel();
    }

    /// Plan 15 Fix 4.2: part writes add to the block's count without a
    /// driver input, and the count reaches `upload.bytes_over_body` once,
    /// when the block retires.
    #[test]
    fn upload_counts_sum_part_writes_from_admission_to_retirement() {
        let counts = UploadCounts::default();
        let block_id = block::Hash([7; 32]);
        let other = block::Hash([8; 32]);
        // Writes before admission and of unknown blocks count nothing.
        counts.add(block_id, 100);
        counts.add(other, 100);
        assert_eq!(
            counts.on_event(&BlockEvent::BlockAdmitted { block_id }),
            None
        );
        counts.add(block_id, 65_536);
        counts.add(block_id, 65_536);
        counts.add(other, 1);
        counts.add(block_id, 1_000);
        assert_eq!(
            counts.on_event(&BlockEvent::Uploaded {
                block_id,
                body_bytes: 7_902_865,
            }),
            Some((132_072, 7_902_865))
        );
        assert_eq!(counts.on_event(&BlockEvent::Retired { block_id }), None);
        // Writes after retirement count nothing and leave no entry behind.
        counts.add(block_id, 65_536);
        assert_eq!(counts.open_blocks(), 0);
        // A proposed block retires without `Uploaded`; its count still closes.
        counts.on_event(&BlockEvent::BlockAdmitted { block_id: other });
        counts.add(other, 10);
        counts.on_event(&BlockEvent::Retired { block_id: other });
        assert_eq!(counts.open_blocks(), 0);
    }

    #[test]
    fn prepared_body_excludes_the_count_and_exact_coinbase() {
        let coinbase = [4, 5];
        let bytes = [253, 253, 0, 4, 5, 6, 7];
        assert_eq!(
            prepared_body_after_coinbase(&bytes, 253, &coinbase),
            Some(&bytes[5..])
        );
        assert_eq!(
            prepared_body_after_coinbase(&[1, 4, 5], 1, &coinbase),
            Some([].as_slice())
        );
        assert_eq!(prepared_body_after_coinbase(&bytes, 252, &coinbase), None);
        assert_eq!(prepared_body_after_coinbase(&bytes, 253, &[5, 4]), None);
        assert_eq!(
            prepared_body_after_coinbase(&[253, 0], 253, &coinbase),
            None
        );
    }

    /// Several tasks step the block table and run the rest of each step's
    /// outputs after unlocking it, in any order. The shared claims still
    /// follow the table's step order, so a later copy of an ended admission's
    /// metadata never takes the body back from native block sync.
    #[test]
    fn body_claims_follow_the_block_table_step_order() {
        use super::super::{
            blocks::{BlockConfig, HeaderAdmissionResult},
            test_support::{admit_work, make_envelope, node_id, TEST_TIP_HASH},
        };
        use zakura_node_services::body_claims::SharedBodyClaims;

        let claims = SharedBodyClaims::new();
        let t0 = Instant::now();
        let h = block::Hash([0xC3; 32]);
        let coding = Profile::TINY.derive_coding(64, 2).unwrap();
        let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
        let mut step = |input| step_block_table(&mut table, &claims, t0, input);
        step(BlockInput::TipHeight {
            height: 9,
            hash: TEST_TIP_HASH,
        });
        let meta = |from: u8| BlockInput::MetaReceived {
            envelope: make_envelope(h, coding, [0x5A; 32], node_id(from)),
            from_peer: node_id(from),
            session_gen: 1,
        };

        let first = step(meta(1));
        assert!(claims.is_claimed(h, t0), "the claim precedes the header");
        let ended = step(BlockInput::HeaderAdmitted {
            work_id: admit_work(&first),
            result: HeaderAdmissionResult::LocalError,
        });
        assert!(!claims.is_claimed(h, t0), "the ended admission released it");
        let retry = step(meta(2));
        assert!(
            !claims.is_claimed(h, t0),
            "native block sync keeps a released body"
        );

        // The shell runs `retry` before `ended` here, as a task that unlocked
        // later can. Neither carries a claim output to reorder.
        for output in retry.outputs.iter().chain(&ended.outputs) {
            assert!(
                !matches!(
                    output,
                    BlockOutput::ClaimBody { .. }
                        | BlockOutput::ExtendBodyClaim { .. }
                        | BlockOutput::ReleaseBodyClaim { .. }
                ),
                "{output:?} ran under the table lock"
            );
        }
        assert!(!claims.is_claimed(h, t0));
    }

    #[test]
    fn custom_service_starts_with_the_endpoint_node_id() {
        // The service exists only once the endpoint's node id does,
        // so its first session never runs under a placeholder id.
        let runtime = tokio::runtime::Runtime::new().expect("test runtime starts");
        let _guard = runtime.enter();
        let endpoint_node = zakura_quic::NodeSecretKey::from_bytes(&[7; 32]).public();
        let (_svc, handle) = super::super::test_support::startup(
            Profile::TINY,
            zakura_chain::parameters::Network::new_regtest(Default::default()),
            endpoint_node,
            Bpv1Ports::default(),
            &CancellationToken::new(),
        )
        .start(
            super::super::test_support::propagation_pool(
                &ZakuraBpv1Config::default(),
                Profile::TINY,
            ),
            None,
        );
        assert_eq!(handle.node.local_node, endpoint_node);
    }

    /// A peer that stops reading control stops only the control writer: later
    /// messages queue behind the frame in flight, which reports when it stalls.
    #[tokio::test]
    async fn control_writer_queues_behind_an_unread_frame_and_reports_its_stall() {
        use super::super::peer::REQUEST_BASE_TIMEOUT;
        use std::time::Duration;
        let (send, _unread) = crate::zakura::transport::framed_channel(1);
        let mut ctrl = ControlWriter::new(send);
        let done = |b| {
            Box::new(Bpv1Message::BlockDone {
                block_id: block::Hash([b; 32]),
            })
        };
        ctrl.push(done(1));
        assert!(
            ctrl.written().await.is_some(),
            "the first frame fills the queue"
        );
        ctrl.start();
        let before = Instant::now();
        ctrl.push(done(2));
        ctrl.push(done(3));
        let stall_at = ctrl.stall_at().expect("the second frame is in flight");
        assert!(stall_at >= before + REQUEST_BASE_TIMEOUT * 4);
        assert_eq!(ctrl.queue.len(), 1, "the third waits behind it");
        let blocked = tokio::time::timeout(Duration::from_millis(50), ctrl.written()).await;
        assert!(blocked.is_err(), "the unread stream holds the second frame");
        assert!(
            ctrl.is_writing(),
            "a timed-out wait keeps the frame in flight"
        );
    }

    /// Plan 15 Fix 4.5: a part verified from its wire frame, with the
    /// block's cached `encoding_id`, equals the proposer's part, including
    /// the short last part that the check pads with zeros.
    #[test]
    fn a_part_verified_from_its_frame_equals_the_proposers_part() {
        let encoded = super::super::codec::encode_body(&Profile::W2, &[0x5A; 100_003], 3)
            .expect("the body encodes");
        let coding = encoded.coding;
        let key = PartProofKey {
            coding,
            part_root: encoded.part_root,
            enc_id: encoded.encoding_id,
        };
        let block_id = block::Hash([3; 32]);
        let short = encoded
            .parts
            .iter()
            .filter(|part| part.wire_payload().len() < part.payload().len())
            .count();
        assert!(short > 0, "the body leaves a short part to pad");
        for part in &encoded.parts {
            let frame = super::super::wire::encode_part_frame(block_id, part);
            let verified = parse_and_verify_part_frame(&frame.payload, &key, part.index())
                .expect("the proposer's frame verifies");
            assert_eq!(verified.payload(), part.payload());
            assert_eq!(verified.wire_payload(), part.wire_payload());
            assert_eq!(verified.leaf_hash(), part.leaf_hash());
            assert_eq!(verified.stripe_root(), part.stripe_root());
        }
    }

    #[test]
    fn seed_budget_yields_on_count_or_elapsed_time_and_resets() {
        let mut budget = SeedBudget::default();
        let start = Instant::now();
        for n in 1..=8 {
            assert_eq!(budget.due(start, start), n % 4 == 0);
        }
        let late = start + Duration::from_micros(249);
        assert!(!budget.due(start, late));
        assert!(budget.due(late, late + Duration::from_micros(1)));
        assert!(!budget.due(late, late));
        assert!(budget.due(late, late + Duration::from_secs(1)));
        assert!(budget.due(start, start + Duration::from_micros(250)));
    }

    #[tokio::test]
    async fn lean_proof_waits_for_credit_and_releases_failed_attempts() {
        let encoded =
            super::super::codec::encode_body(&Profile::TINY, &[0x11; 64], 2).expect("encodes");
        let part = encoded.parts[0].clone();
        let token = PartToken {
            block_id: block::Hash([4; 32]),
            index: part.index(),
            session_gen: 1,
            attempt: 1,
        };
        let peer = NodeId::from_bytes(&[5; 32]);
        let (driver, mut released) = mpsc::unbounded_channel();
        let (session, mut results) = mpsc::unbounded_channel();
        let sem = Arc::new(Semaphore::new(1));
        let held = sem.clone().try_acquire_owned().expect("one permit");
        let submit = |check: Box<dyn FnOnce() -> PartResult + Send + std::panic::UnwindSafe>| {
            submit_part_proof(
                sem.clone(),
                ProofDispatch::Worker,
                peer,
                token,
                session.clone(),
                DriverTx(driver.clone()),
                check,
            );
        };
        submit(Box::new(move || PartResult::Verified(part)));
        assert!(
            tokio::time::timeout(Duration::from_millis(10), results.recv())
                .await
                .is_err()
        );
        drop(held);
        let (returned, valid) = tokio::time::timeout(Duration::from_secs(2), results.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(returned, token);
        assert!(matches!(valid, PartResult::Verified(_)));
        assert!(released.try_recv().is_err());

        for panics in [false, true] {
            submit(Box::new(move || {
                assert!(!panics, "simulate a worker panic");
                PartResult::Invalid
            }));
            let (returned, failed) = tokio::time::timeout(Duration::from_secs(2), results.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(returned, token);
            assert_eq!(failed, PartResult::Invalid);
            let _release = tokio::time::timeout(Duration::from_secs(2), released.recv())
                .await
                .unwrap()
                .unwrap();
            assert!(released.try_recv().is_err());
        }
    }

    #[tokio::test]
    async fn inline_proofs_require_credit_and_report_failures_once() {
        let token = PartToken {
            block_id: block::Hash([4; 32]),
            index: 0,
            session_gen: 1,
            attempt: 1,
        };
        let (driver, mut released) = mpsc::unbounded_channel();
        let (session, mut results) = mpsc::unbounded_channel();
        let sem = Arc::new(Semaphore::new(1));
        for immediate in [true, false] {
            let held = (!immediate).then(|| sem.clone().try_acquire_owned().unwrap());
            let ran_here = submit_part_proof(
                sem.clone(),
                ProofDispatch::Peer,
                NodeId::from_bytes(&[5; 32]),
                token,
                session.clone(),
                DriverTx(driver.clone()),
                || PartResult::Invalid,
            );
            assert_eq!(ran_here, immediate);
            if !immediate {
                assert!(results.try_recv().is_err());
            }
            drop(held);
            let result = tokio::time::timeout(Duration::from_secs(2), results.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(result, (token, PartResult::Invalid));
            tokio::time::timeout(Duration::from_secs(2), released.recv())
                .await
                .unwrap()
                .unwrap();
            assert!(released.try_recv().is_err());
        }
    }

    /// A verified part whose session already ended releases its charge, as a
    /// failed proof does; a delivered part keeps it for its insert.
    #[test]
    fn a_proof_result_its_session_never_reads_releases_the_charge() {
        let encoded =
            super::super::codec::encode_body(&Profile::TINY, &[0x11; 64], 2).expect("encodes");
        let part = encoded.parts[0].clone();
        let token = PartToken {
            block_id: block::Hash([4; 32]),
            index: part.index(),
            session_gen: 1,
            attempt: 1,
        };
        let peer = NodeId::from_bytes(&[5; 32]);
        let (driver, mut released) = mpsc::unbounded_channel();
        let driver = DriverTx(driver);
        let releases = |released: &mut mpsc::UnboundedReceiver<Queued>| {
            std::iter::from_fn(|| released.try_recv().ok()).count()
        };

        let (session, mut results) = mpsc::unbounded_channel();
        finish_part_proof(
            &session,
            &driver,
            peer,
            token,
            PartResult::Verified(part.clone()),
        );
        assert!(results.try_recv().is_ok());
        assert_eq!(releases(&mut released), 0, "the insert takes the charge");

        finish_part_proof(&session, &driver, peer, token, PartResult::Invalid);
        assert_eq!(releases(&mut released), 1, "a failed proof releases it");

        drop(results);
        finish_part_proof(&session, &driver, peer, token, PartResult::Verified(part));
        assert_eq!(releases(&mut released), 1, "an unread result releases it");
    }

    #[test]
    fn part_frame_payload_moves_into_the_prefix_without_a_copy() {
        // A received part costs no allocation until the block admits
        // it, so a dropped part costs none.
        let mut payload = vec![0u8; 36 + 64];
        payload[..32].copy_from_slice(&[9; 32]);
        let frame = Frame {
            message_type: message_type::PART,
            flags: 0,
            payload,
        };
        let received = frame.payload.as_ptr();
        let Ok(PeerInput::RecvPartPrefix(prefix)) = data_input(frame) else {
            panic!("a well-formed part prefix decodes");
        };
        assert_eq!(prefix.block_id, block::Hash([9; 32]));
        assert_eq!(prefix.payload.as_ptr(), received);
    }

    /// A BPv1 handle on a Regtest node with NU7 active and one live session,
    /// which `prepare_commitment` needs before it prepares a template.
    fn handle_with_a_session() -> (tokio::runtime::Runtime, Arc<Bpv1Service>, Bpv1Handle) {
        let runtime = tokio::runtime::Runtime::new().expect("test runtime starts");
        let guard = runtime.enter();
        let network = zakura_chain::parameters::Network::new_regtest(
            zakura_chain::parameters::testnet::ConfiguredActivationHeights {
                nu7: Some(1),
                ..Default::default()
            }
            .into(),
        );
        let local = zakura_quic::NodeSecretKey::from_bytes(&[1; 32]).public();
        let peer = zakura_quic::NodeSecretKey::from_bytes(&[2; 32]).public();
        let (svc, handle) = super::super::test_support::start(
            Profile::TINY,
            network,
            local,
            Bpv1Ports::default(),
            &CancellationToken::new(),
        );
        let (inputs, _inputs_rx) = mpsc::unbounded_channel();
        handle.node.lock_sessions().insert(
            peer,
            LiveSession {
                #[cfg(not(zakura_sim))]
                parity: None,
                path_loss: PathLoss::default(),
                last_observed: None,
                conn_id: 1,
                session_gen: 1,
                inputs,
                cancel: CancellationToken::new(),
                connection: CancellationToken::new(),
                load: None,
                early_data_bytes: Arc::new(AtomicUsize::new(0)),
                snapshot: Arc::new(Mutex::new(PullPeerState {
                    peer,
                    session_gen: 1,
                    ahead_bytes: 0,
                    can_pull: true,
                    split: true,
                    window_remaining: PULL_WINDOW,
                })),
                split: false,
            },
        );
        drop(guard);
        (runtime, svc, handle)
    }

    #[test]
    fn templates_joining_an_encode_each_get_their_commitment() {
        // A template for a body that is already encoding waits for
        // that encode and gets its own commitment instead of `None`.
        let (runtime, _svc, handle) = handle_with_a_session();
        let _guard = runtime.enter();
        let body = vec![7u8; 32 * 1024];

        // Holding the proposer lock queues three callers behind it. The first
        // to step starts the encode; the other two join it.
        let callers = {
            let _proposer = handle.node.lock_proposer();
            let callers: Vec<_> = (0..3u8)
                .map(|i| {
                    let handle = handle.clone();
                    let body = body.clone();
                    std::thread::spawn(move || {
                        // One placeholder ID stands for the body's one transaction.
                        let after_coinbase = [UnminedTxId::Legacy(
                            zakura_chain::transaction::Hash([7; 32]),
                        )];
                        handle.prepare_commitment([i; 32], Height(5), &after_coinbase, &body, &[])
                    })
                })
                .collect();
            std::thread::sleep(std::time::Duration::from_millis(200));
            callers
        };
        let commitments: Vec<PreparedCommitment> = callers
            .into_iter()
            .map(|caller| {
                caller
                    .join()
                    .expect("caller finishes")
                    .expect("every template gets a commitment")
            })
            .collect();
        let roots: zakura_rt::collections::HashSet<[u8; 32]> =
            commitments.iter().map(|c| c.light_client_root).collect();
        assert_eq!(roots.len(), 3, "each commitment keeps its template's root");
        assert!(commitments
            .iter()
            .all(|c| c.part_root == commitments[0].part_root));
    }

    /// A template that joins an encode finds it even when the encode finishes
    /// right after the join: each round's callers start together on a new
    /// body, so joins and finishes interleave.
    #[test]
    fn a_template_finds_the_encode_it_joined_when_the_encode_finishes_at_once() {
        let (runtime, _svc, handle) = handle_with_a_session();
        let _guard = runtime.enter();
        // One placeholder ID stands for the body's one transaction.
        let after_coinbase = [UnminedTxId::Legacy(zakura_chain::transaction::Hash(
            [7; 32],
        ))];
        const CALLERS: u8 = 4;
        for round in 0..1_000u32 {
            let body: Arc<[u8]> = round.to_le_bytes().repeat(256).into();
            let start = Arc::new(std::sync::Barrier::new(usize::from(CALLERS)));
            let callers: Vec<_> = (0..CALLERS)
                .map(|i| {
                    let (handle, body, start) =
                        (handle.clone(), Arc::clone(&body), Arc::clone(&start));
                    std::thread::spawn(move || {
                        start.wait();
                        handle.prepare_commitment([i; 32], Height(5), &after_coinbase, &body, &[])
                    })
                })
                .collect();
            for caller in callers {
                assert!(
                    caller.join().expect("caller finishes").is_some(),
                    "round {round}: every template gets a commitment"
                );
            }
        }
    }

    #[test]
    fn headroom_needs_an_empty_queue_and_an_open_window() {
        let mut load = ConnLoad::with_path(Duration::from_millis(5), 1, 1);
        load.cwnd = 2_000;
        load.bytes_in_flight = 1_400;
        assert!(has_headroom(&load, 600));
        assert!(!has_headroom(&load, 601));
        load.queued_send_bytes = 1;
        assert!(!has_headroom(&load, 600));
    }

    #[test]
    fn broadcast_orders_early_data_first_for_admit_and_farthest_rtt_first_for_hold_push() {
        use super::super::blocks::AdmittedBlock;

        let runtime = tokio::runtime::Runtime::new().expect("test runtime starts");
        let _guard = runtime.enter();
        let network = zakura_chain::parameters::Network::new_regtest(
            zakura_chain::parameters::testnet::ConfiguredActivationHeights {
                nu7: Some(1),
                ..Default::default()
            }
            .into(),
        );
        let local = zakura_quic::NodeSecretKey::from_bytes(&[1; 32]).public();
        let (_svc, handle) = super::super::test_support::start(
            Profile::TINY,
            network,
            local,
            Bpv1Ports::default(),
            &CancellationToken::new(),
        );

        let peer_near_idle = NodeId::from_bytes(&[10; 32]);
        let peer_far_idle = NodeId::from_bytes(&[11; 32]);
        let peer_unmeasured_idle = NodeId::from_bytes(&[12; 32]);
        let peer_early_small = NodeId::from_bytes(&[13; 32]);
        let peer_early_large = NodeId::from_bytes(&[14; 32]);

        let mut receivers = HashMap::new();
        let mut add_session = |peer: NodeId, early: usize, rtt_ms: Option<u64>| {
            let (inputs, rx) = mpsc::unbounded_channel();
            let load = rtt_ms.map(|ms| {
                let (_tx, rx) =
                    watch::channel(ConnLoad::with_path(Duration::from_millis(ms), 1_000, 1_000));
                rx
            });
            handle.node.lock_sessions().insert(
                peer,
                LiveSession {
                    #[cfg(not(zakura_sim))]
                    parity: None,
                    path_loss: PathLoss::default(),
                    last_observed: None,
                    conn_id: 1,
                    session_gen: 1,
                    inputs,
                    cancel: CancellationToken::new(),
                    connection: CancellationToken::new(),
                    load,
                    early_data_bytes: Arc::new(AtomicUsize::new(early)),
                    snapshot: Arc::new(Mutex::new(PullPeerState {
                        peer,
                        session_gen: 1,
                        ahead_bytes: 0,
                        can_pull: true,
                        split: true,
                        window_remaining: PULL_WINDOW,
                    })),
                    split: false,
                },
            );
            receivers.insert(peer, rx);
        };

        add_session(peer_near_idle, 0, Some(15));
        add_session(peer_far_idle, 0, Some(220));
        add_session(peer_unmeasured_idle, 0, None);
        add_session(peer_early_small, 32_768, Some(40));
        add_session(peer_early_large, 65_536, Some(10));

        let coding = Profile::TINY.derive_coding(64, 2).unwrap();
        let block_id = block::Hash([0x55; 32]);
        let deadline = Instant::now() + Duration::from_millis(500);
        let BlockRoute::Broadcast(admit_broadcast) =
            route_block_output(BlockOutput::PublishAdmitted {
                admitted: AdmittedBlock {
                    block_id,
                    coding,
                    proposer_node: local,
                    header_meta: Box::new(Bpv1Message::HeaderMeta {
                        compact: None,
                        header: vec![0u8; 140],
                        binding: super::super::commitment::CoinbaseBinding {
                            coinbase: vec![1u8; 16],
                            txid_siblings: Vec::new(),
                            auth_siblings: Vec::new(),
                            light_client_root: [0u8; 32],
                        },
                        coding,
                        part_root: [0x22; 32],
                        proposer_node: local,
                    }),
                    as_proposer: false,
                    have_deadline: Some(deadline),
                    have_group: vec![peer_far_idle],
                },
            })
        else {
            panic!("PublishAdmitted routes as Broadcast");
        };

        let admit_order: Vec<NodeId> = handle
            .node
            .ordered_broadcast_targets(&admit_broadcast)
            .into_iter()
            .map(|(peer, _)| peer)
            .collect();
        assert_eq!(
            admit_order,
            vec![
                peer_early_large,
                peer_early_small,
                peer_far_idle,
                peer_near_idle,
                peer_unmeasured_idle,
            ],
            "BlockAdmitted wakes early-data sessions first (largest backlog first), then farthest RTT first"
        );

        handle.node.broadcast(&admit_broadcast);
        for (&peer, rx) in &mut receivers {
            let Ok(PeerInput::BlockAdmitted(admitted)) = rx.try_recv() else {
                panic!("every live session receives BlockAdmitted");
            };
            if peer == peer_far_idle {
                assert_eq!(admitted.have_held_until, None);
            } else {
                assert_eq!(admitted.have_held_until, Some(deadline));
            }
        }

        let BlockRoute::Broadcast(push_broadcast) = route_block_output(BlockOutput::PartReady {
            block_id,
            indices: vec![0, 1],
            push: true,
        }) else {
            panic!("PartReady routes as Broadcast");
        };

        let push_order: Vec<NodeId> = handle
            .node
            .ordered_broadcast_targets(&push_broadcast)
            .into_iter()
            .map(|(peer, _)| peer)
            .collect();
        assert_eq!(
            push_order,
            vec![
                peer_far_idle,
                peer_early_small,
                peer_near_idle,
                peer_early_large,
                peer_unmeasured_idle,
            ],
            "HoldPush wakes sessions strictly in descending min_rtt order (unmeasured last)"
        );

        handle.node.broadcast(&push_broadcast);
        for rx in receivers.values_mut() {
            assert!(matches!(
                rx.try_recv(),
                Ok(PeerInput::Ready { push: true, .. })
            ));
        }
    }
}

#[cfg(test)]
mod compact_tests {
    use super::*;
    use crate::zakura::bpv1::{
        fuzz::chain::compact_meta,
        test_support::{
            build_v6_tx, node_id, ports, propagation_pool, regtest_nu7, startup, wait_until,
            ScriptedVerifier,
        },
    };
    use zakura_chain::transaction::VerifiedUnminedTx;
    use zakura_node_services::{
        body_claims::SharedBodyClaims,
        mempool::port::{pool_port, ChainTip, PoolSnapshot},
    };

    /// The next message queued for the driver.
    async fn queued(queue: &mut mpsc::UnboundedReceiver<Queued>) -> DriverMsg {
        time::timeout(Duration::from_secs(5), queue.recv())
            .await
            .unwrap()
            .unwrap()
            .msg
    }

    // Hold the driver queue still across completion, then exercise stale
    // delivery and shutdown before the real admission below.
    async fn check_worker_handoff(
        handle: &Bpv1Handle,
        memory: &MemoryPool,
        envelope: &MetaEnvelope,
    ) {
        use crate::zakura::{
            bpv1::{blocks::WorkId, memory::COMPACT_WORK_BYTES},
            memory::Consumer,
        };
        let used = || memory.consumer_leased(Consumer::Propagation);
        let start = || {
            let (normal, normal_rx) = mpsc::unbounded_channel();
            let (urgent, urgent_rx) = mpsc::unbounded_channel();
            handle.node.start_compact(
                (WorkId(u64::MAX), block::Hash([0; 32])),
                envelope.coding,
                (envelope.part_root, None),
                (envelope.compact.clone().unwrap(), Vec::new()),
                (DriverTx(normal), DriverTx(urgent)),
            );
            (normal_rx, urgent_rx)
        };
        let full = memory
            .try_acquire(
                Consumer::Propagation,
                None,
                memory.available_for(Consumer::Propagation),
            )
            .unwrap();
        // A refusal frees the job's scratch, so it takes the urgent lane too.
        let (_, mut refused) = start();
        let DriverMsg::BlockInput(input, None) = refused.try_recv().unwrap().msg else {
            panic!("refusal must complete without a lease")
        };
        assert!(matches!(*input, BlockInput::CompactDone { parts, .. } if parts.is_empty()));
        drop(full);

        // The clock moves only while every task waits.
        tokio::time::pause();
        let before = used();
        for deliver in [true, false] {
            let (_, mut queue) = start();
            handle.set_compact_reuse(false);
            // The body comes first, with its own lease.
            let DriverMsg::BlockInput(input, None) = queued(&mut queue).await else {
                panic!("expected the pool's body without the job's lease")
            };
            assert!(matches!(*input, BlockInput::PoolBodyFound { .. }));
            assert_eq!(
                used(),
                before + COMPACT_WORK_BYTES + super::super::memory::ASSEMBLED_BLOCK_BYTES
            );
            // The rebuild waits for the verifier to drop the body, but not for longer than peers
            // wait for a rebuild.
            let mut held = Some(input);
            if deliver {
                held = None;
            }
            let found_at = Instant::now();
            let msg = queued(&mut queue).await;
            assert_eq!(
                found_at.elapsed() < rebuild_time(&envelope.coding) / 2,
                deliver
            );
            drop(held);
            assert_eq!(used(), before + COMPACT_WORK_BYTES);
            if deliver {
                let DriverMsg::BlockInput(input, lease) = msg else {
                    panic!("expected compact completion")
                };
                assert!(
                    matches!(&*input, BlockInput::CompactDone { parts, .. } if !parts.is_empty())
                );
                handle.node.apply_leased_input(*input, lease);
            } else {
                drop(msg);
            }
            assert_eq!(used(), before);
            handle.set_compact_reuse(true);
        }
        tokio::time::resume();
    }

    #[tokio::test]
    async fn c10_c16_pool_alone_completes_an_admitted_block() {
        let shutdown = CancellationToken::new();
        let (pool, inbox) = pool_port();
        let tx = VerifiedUnminedTx::new(
            build_v6_tx(Height(1), 7).into(),
            100_000i64.try_into().unwrap(),
            0,
            0,
            Arc::default(),
        )
        .unwrap();
        let tip = ChainTip {
            height: Height(0),
            hash: block::Hash([0; 32]),
        };
        inbox.publish([], |seq| {
            PoolSnapshot::new(tip, seq, vec![tx], Default::default())
        });
        let verifier = ScriptedVerifier::new(VerifierVerdict::Valid);
        let mut ports = ports(1, verifier.clone(), SharedBodyClaims::new());
        ports.pool = Some(pool.reader());
        let setup = startup(Profile::W2, regtest_nu7(), node_id(2), ports, &shutdown);
        let memory = propagation_pool(&setup.config, Profile::W2);
        let (service, handle) = Bpv1Service::start(setup, memory.clone());
        handle.set_compact_reuse(true);
        let frame = encode_frame(&compact_meta()).unwrap();
        let PeerInput::RecvHeaderMeta { block_id, message } = data_input(frame).unwrap() else {
            unreachable!()
        };
        let envelope = decode_meta_envelope(block_id, *message).unwrap();
        check_worker_handoff(&handle, &memory, &envelope).await;
        for peer in [1, 3] {
            handle.node.drive(BlockInput::MetaReceived {
                envelope: envelope.clone(),
                from_peer: node_id(peer),
                session_gen: 1,
            });
        }
        wait_until("snapshot alone submits the block", || {
            !verifier.seen().is_empty()
        })
        .await;
        handle.set_compact_reuse(false);
        // The parts come after the submission, and peers may ask for them.
        let part = || handle.node.lock_table().get_part(&block_id, 0).cloned();
        wait_until("the snapshot rebuilds the parts", || part().is_some()).await;
        let part = part().unwrap();
        assert_eq!(
            verifier.seen(),
            [block_id],
            "the rebuilt parts need no second verification"
        );
        let frame = super::super::encode_part_frame(block_id, &part);
        assert_eq!(
            parse_and_verify_part_frame(
                &frame.payload,
                &PartProofKey {
                    coding: envelope.coding,
                    part_root: envelope.part_root,
                    enc_id: super::super::tree::encoding_id(&envelope.coding)
                },
                0
            ),
            Some(part)
        );
        assert_eq!(handle.unfunded_bytes(), 0);
        shutdown.cancel();
        drop(handle);
        drop(service);
        wait_until("all propagation leases return after shutdown", || {
            memory.consumer_leased(crate::zakura::memory::Consumer::Propagation) == 0
        })
        .await;
    }
}

#[cfg(test)]
pub(super) mod session_replay;

#[cfg(not(zakura_sim))]
mod parity;

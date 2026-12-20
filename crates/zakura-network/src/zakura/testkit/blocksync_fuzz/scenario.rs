//! Declarative scenario types for the block-sync fuzzer.
//!
//! A [`Scenario`] describes a synthetic chain, the node-under-test config, the peers
//! it downloads from (each with a [`ServeProfile`]), and a [`TipEvent`] timeline that
//! drives header growth, reanchors, and verified-tip resets (the "large → small"
//! changes). Everything is a deterministic function of `seed`, so a failing run
//! replays from its seed (bit-exact once the Phase-2 clock lands).

use std::{sync::Arc, time::Duration};

use rand_10::{rngs::StdRng, RngExt, SeedableRng};
use zakura_chain::block;

use crate::zakura::{BlockSyncStatus, ZakuraBlockSyncConfig, ZakuraPeerId, MAX_BS_RESPONSE_BYTES};

/// A latency draw, fixed or uniform over `[low, high]`.
#[derive(Clone, Copy, Debug)]
pub(crate) enum LatencyDist {
    /// Always this duration.
    Fixed(Duration),
    /// Uniform in `[low, high]`.
    Uniform { low: Duration, high: Duration },
}

impl LatencyDist {
    /// Zero latency.
    pub(crate) fn zero() -> Self {
        Self::Fixed(Duration::ZERO)
    }

    pub(crate) fn sample(&self, rng: &mut StdRng) -> Duration {
        match *self {
            Self::Fixed(duration) => duration,
            Self::Uniform { low, high } => {
                let lo = low.as_micros().min(high.as_micros());
                let hi = low.as_micros().max(high.as_micros());
                if hi == lo {
                    Duration::from_micros(u64::try_from(lo).unwrap_or(u64::MAX))
                } else {
                    let micros = rng.random_range(lo..=hi);
                    Duration::from_micros(u64::try_from(micros).unwrap_or(u64::MAX))
                }
            }
        }
    }

    fn is_zero(&self) -> bool {
        matches!(self, Self::Fixed(d) if d.is_zero())
    }
}

/// Periodic serve stall: every `every_responses` answered requests, sleep `duration`
/// before serving. Models an intermittently-stalling peer (a head-of-line inducer).
#[derive(Clone, Copy, Debug)]
pub(crate) struct IdleGap {
    pub(crate) every_responses: u64,
    pub(crate) duration: Duration,
}

/// Hold some responses back before serving them. `delay` should exceed the node's
/// request deadline so the request times out first.
#[derive(Clone, Copy, Debug)]
pub(crate) struct LateResponse {
    /// Probability in `[0, 1]` that a response is held back.
    pub(crate) probability: f64,
    /// How long a held response waits before its first block.
    pub(crate) delay: Duration,
}

/// A mid-run change to how a peer serves, applied once the peer has been connected for
/// `at`. Models a peer that was healthy and then degrades partway through a sync — the
/// two cases the failure mechanism must distinguish: a peer that *wedges* (goes silent,
/// whose block-sync session must be parked) versus one that becomes *radically slower*
/// but keeps delivering (must be kept, only weaker).
#[derive(Clone, Copy, Debug)]
pub(crate) struct Degrade {
    /// Elapsed time since this peer connected after which `mode` takes effect.
    pub(crate) at: Duration,
    pub(crate) mode: DegradeMode,
}

/// What a [`Degrade`] switches a peer to.
#[derive(Clone, Copy, Debug)]
pub(crate) enum DegradeMode {
    /// Silently drop every subsequent request (the peer keeps *reading* our requests but
    /// never answers). The node must seal it off and park the session via the liveness
    /// timer.
    GoSilent,
    /// Stop reading our stream entirely and answer nothing — a truly wedged connection.
    /// Because the peer no longer drains our bounded outbound queue, the node's
    /// `outbound_capacity()` falls to zero and stays there. This is the case the old
    /// liveness escape excused indefinitely (extend-while-outbound-full), letting a
    /// non-reading peer avoid action until the transport idle timeout (~180 s). The
    /// node must now park its block-sync session at the liveness deadline regardless
    /// of outbound state.
    ///
    /// The peer first takes `drained_requests` more `GetBlocks` off the stream and drops
    /// them, as transport buffers would before flow control blocks the writer. Regulated
    /// block sync only charges a peer for requests that left our queue, so a peer that
    /// never receives a request sent after its last body is never charged.
    Wedge { drained_requests: u32 },
    /// Switch to a finite serve bandwidth (bytes/sec) behind a fixed base RTT: the peer
    /// keeps delivering but far more slowly. The node must keep it (its cwnd/params just
    /// shrink), not park it.
    SlowTo {
        base_rtt: Duration,
        bandwidth_bytes_per_sec: u64,
    },
}

/// How a synthetic peer answers the node's `GetBlocks`. This is where slow / fast /
/// idle / withholding / reordering peers are realised; the node's real `PeerRoutine`
/// reacts to whatever this produces.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ServeProfile {
    /// Delay before the first block of each response (models RTT + serve setup). The
    /// trace-proven head-of-line effect emerges from queue depth on top of this.
    pub(crate) first_block_latency: LatencyDist,
    /// Delay between blocks inside a response (models a rate-limited serve path;
    /// effective serve rate ≈ `1 / per_block_latency`). Ignored when
    /// [`bandwidth_bytes_per_sec`](Self::bandwidth_bytes_per_sec) is set.
    pub(crate) per_block_latency: LatencyDist,
    /// Optional **byte-accurate** serve bandwidth. When set, each block's serve delay is
    /// `block_bytes / bandwidth` instead of the fixed `per_block_latency`, so a response
    /// takes `first_block_latency + Σ bytes / bandwidth` — the realistic model where a
    /// big block genuinely takes longer to transmit. This is what lets the byte-cwnd
    /// controller observe a true bytes/sec BtlBw and size-dependent transfer time.
    pub(crate) bandwidth_bytes_per_sec: Option<u64>,
    /// Optional periodic stall.
    pub(crate) idle_gap: Option<IdleGap>,
    /// Probability in `[0, 1]` that a request is silently dropped (no response),
    /// forcing the node's request timeout / re-request path. A regulated session
    /// closes once a dropped request outlives its retirement grace.
    pub(crate) drop_probability: f64,
    /// Optional late answers: the request times out at the node, but the peer still
    /// serves it in full with its ending, as a regulated peer must.
    pub(crate) late: Option<LateResponse>,
    /// Inclusive height window this peer refuses to serve (answers `RangeUnavailable`),
    /// modelling a peer that is missing a range.
    pub(crate) withhold: Option<(block::Height, block::Height)>,
    /// Serve the blocks of a response in reverse order. Regulated sessions require height
    /// order, so the node closes the connection on the first out-of-order body.
    pub(crate) reorder: bool,
    /// Optional mid-run degradation (wedge or slow-down) applied once the peer has been
    /// connected for [`Degrade::at`].
    pub(crate) degrade: Option<Degrade>,
}

impl ServeProfile {
    /// Fast, lossless, in-order serving with no added latency.
    pub(crate) fn fast() -> Self {
        Self {
            first_block_latency: LatencyDist::zero(),
            per_block_latency: LatencyDist::zero(),
            bandwidth_bytes_per_sec: None,
            idle_gap: None,
            drop_probability: 0.0,
            late: None,
            withhold: None,
            reorder: false,
            degrade: None,
        }
    }

    /// A slow peer: a fixed RTT before the first block plus per-block serve latency.
    pub(crate) fn slow(rtt: Duration, per_block: Duration) -> Self {
        Self {
            first_block_latency: LatencyDist::Fixed(rtt),
            per_block_latency: LatencyDist::Fixed(per_block),
            ..Self::fast()
        }
    }

    /// A byte-accurate peer: a fixed base RTT plus a finite serve `bandwidth` (bytes/sec),
    /// so each block takes `bytes / bandwidth` to transmit. This is the model the
    /// byte-cwnd controller is meant to track — `elapsed ≈ base_rtt + bytes / bandwidth`.
    pub(crate) fn byte_rate(base_rtt: Duration, bandwidth_bytes_per_sec: u64) -> Self {
        Self {
            first_block_latency: LatencyDist::Fixed(base_rtt),
            bandwidth_bytes_per_sec: Some(bandwidth_bytes_per_sec.max(1)),
            ..Self::fast()
        }
    }

    pub(crate) fn first_block_is_zero(&self) -> bool {
        self.first_block_latency.is_zero()
    }

    pub(crate) fn per_block_is_zero(&self) -> bool {
        self.per_block_latency.is_zero()
    }
}

/// How the harness's mock commit pipeline drains the applyQ.
///
/// The default applies each contiguous body instantly. A stall profile injects a steady
/// per-commit delay and/or a periodic burst stall, modelling a slow/bursty commit drain
/// (the trace-proven 27–53 s `commit_finish` tails). Because the commit driver only
/// releases the byte budget once it reports the durable frontier *after* applying, a slow
/// drain lets the apply backlog (and the reserved bytes that bound it) build — so a run
/// can prove the queue is bounded by the memory ceiling, not by throttling download.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct CommitProfile {
    /// Fixed delay applied before each body is committed (steady slow commit).
    pub(crate) per_commit_delay: Duration,
    /// Optional periodic burst stall: every `every_commits` applied bodies, pause for
    /// `duration` before continuing (the sawtooth the durable-watch must absorb).
    pub(crate) burst: Option<CommitBurstStall>,
}

/// A periodic burst stall in the mock commit pipeline.
#[derive(Clone, Copy, Debug)]
pub(crate) struct CommitBurstStall {
    /// Pause after every this-many applied bodies.
    pub(crate) every_commits: u64,
    /// How long each pause lasts.
    pub(crate) duration: Duration,
}

/// One synthetic peer the node downloads from.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PeerSpec {
    /// Distinct identity byte (the peer id is `[id_byte; 32]`).
    pub(crate) id_byte: u8,
    /// Lowest height this peer advertises it can serve.
    pub(crate) servable_low: block::Height,
    /// Highest height this peer advertises it can serve.
    pub(crate) servable_high: block::Height,
    /// Advertised per-response block cap.
    pub(crate) max_blocks_per_response: u32,
    /// Advertised concurrent-request cap.
    pub(crate) max_inflight_requests: u32,
    /// When (relative to run start) this peer connects.
    pub(crate) connect_at: Duration,
    /// Optional time at which this peer disconnects (models churn).
    pub(crate) disconnect_at: Option<Duration>,
    /// How this peer serves.
    pub(crate) serve: ServeProfile,
}

impl PeerSpec {
    /// A fast, full-range peer present from the start, serving `[1, servable_high]`.
    pub(crate) fn fast(id_byte: u8, servable_high: block::Height) -> Self {
        Self {
            id_byte,
            servable_low: block::Height(1),
            servable_high,
            max_blocks_per_response: 16,
            max_inflight_requests: 64,
            connect_at: Duration::ZERO,
            disconnect_at: None,
            serve: ServeProfile::fast(),
        }
    }

    /// A full-range peer with a custom serve profile.
    pub(crate) fn with_serve(
        id_byte: u8,
        servable_high: block::Height,
        serve: ServeProfile,
    ) -> Self {
        Self {
            serve,
            ..Self::fast(id_byte, servable_high)
        }
    }

    pub(crate) fn status(&self, tip_hash: block::Hash) -> BlockSyncStatus {
        BlockSyncStatus {
            servable_low: self.servable_low,
            servable_high: self.servable_high,
            tip_hash,
            max_blocks_per_response: self.max_blocks_per_response,
            max_inflight_requests: self.max_inflight_requests,
            max_response_bytes: MAX_BS_RESPONSE_BYTES,
        }
    }

    pub(crate) fn peer_id(&self) -> ZakuraPeerId {
        ZakuraPeerId::new(vec![self.id_byte; 32]).expect("synthetic peer id is within bounds")
    }

    /// Deterministic per-peer RNG seed derived from the scenario seed and identity.
    pub(crate) fn rng_seed(&self, scenario_seed: u64) -> u64 {
        scenario_seed ^ u64::from(self.id_byte).wrapping_mul(0x9e37_79b9_7f4a_7c15)
    }
}

/// What changes at a scheduled point in a run (relative to run start).
#[derive(Clone, Copy, Debug)]
pub(crate) enum TipEventKind {
    /// Advance the committed best-header download target to `height`.
    GrowTo(block::Height),
    /// Reanchor the committed best-header target at `height`.
    HeaderReanchor(block::Height),
    /// Reset the verified-body tip down to `height` (`VerifiedReset`) — a reorg/rollback.
    VerifiedReset(block::Height),
}

/// A timed change to the shared sync frontier (header growth / reanchor / reset).
#[derive(Clone, Copy, Debug)]
pub(crate) struct TipEvent {
    /// When, relative to run start, the change is published.
    pub(crate) at: Duration,
    /// The change.
    pub(crate) kind: TipEventKind,
}

/// A single fuzzer scenario.
#[derive(Clone, Debug)]
pub(crate) struct Scenario {
    /// Number of blocks in the synthetic chain `[1, blocks]`.
    pub(crate) blocks: u32,
    /// Corpus PRNG seed (block hashes/sizes are a deterministic function of it).
    pub(crate) seed: u64,
    /// Optional fixed per-block byte target (else random-small bodies).
    pub(crate) target_block_bytes: Option<usize>,
    /// Best-header download target at start (defaults to the full corpus height when
    /// built via [`Scenario::new`]). Lower values let `GrowTo` events grow the target.
    pub(crate) initial_best_header: block::Height,
    /// Block-sync config for the node under test.
    pub(crate) config: ZakuraBlockSyncConfig,
    /// The peers the node downloads from.
    pub(crate) peers: Vec<PeerSpec>,
    /// Timed frontier changes (header growth, reanchor, verified reset).
    pub(crate) timeline: Vec<TipEvent>,
    /// How the mock commit pipeline drains the applyQ (default: instant).
    pub(crate) commit: CommitProfile,
    /// Depth of each synthetic peer's bounded transport queue (both directions). `None`
    /// uses the default (1024). A *small* depth lets a peer that stops reading fill the
    /// node's outbound queue quickly, exercising the liveness path when
    /// `outbound_capacity()` is zero — the wedge case the default depth is too large to
    /// reproduce.
    pub(crate) transport_queue_depth: Option<usize>,
    /// Wall-clock bound for the run.
    pub(crate) deadline: Duration,
}

impl Scenario {
    /// Block sync's memory for this scenario, whose pool reports its lease
    /// events to `observer`. The Consensus reserve holds the widest checkpoint
    /// range, 401 heights, at admission's per-block charge, which covers
    /// Regtest's commit window. Block sync's cap is the scenario's in-flight
    /// and look-ahead bound.
    pub(crate) fn block_sync_memory(
        &self,
        observer: Arc<dyn crate::zakura::memory::PoolObserver>,
    ) -> crate::zakura::BlockSyncMemory {
        let (consensus, block_sync) = self.block_sync_memory_bytes();
        crate::zakura::BlockSyncMemory::with_block_bytes(consensus, block_sync, Some(observer))
    }

    /// The Consensus reserve and block sync's cap that
    /// [`Self::block_sync_memory`] builds.
    pub(crate) fn block_sync_memory_bytes(&self) -> (u64, u64) {
        use crate::zakura::block_sync::DESERIALIZED_MEM_FACTOR;
        use crate::zakura::MIN_BS_CHECKPOINT_SUBMITTED_BLOCK_APPLIES;
        let consensus = (MIN_BS_CHECKPOINT_SUBMITTED_BLOCK_APPLIES as u64)
            .saturating_mul(block::MAX_BLOCK_BYTES)
            .saturating_mul(1 + DESERIALIZED_MEM_FACTOR);
        let block_sync = self
            .config
            .inflight_block_bytes()
            .min(self.config.effective_max_reorder_lookahead_bytes());
        (consensus, block_sync)
    }

    /// A scenario over `blocks` heights whose initial header target is the full chain
    /// (so the node has everything to download immediately) and no timeline events.
    pub(crate) fn new(
        blocks: u32,
        seed: u64,
        config: ZakuraBlockSyncConfig,
        peers: Vec<PeerSpec>,
    ) -> Self {
        Self {
            blocks,
            seed,
            target_block_bytes: None,
            initial_best_header: block::Height(blocks),
            config,
            peers,
            timeline: Vec::new(),
            commit: CommitProfile::default(),
            transport_queue_depth: None,
            deadline: Duration::from_secs(30),
        }
    }
}

/// What a finished run reports. Invariant checks consume this and the flushed trace.
#[derive(Clone, Copy, Debug)]
pub(crate) struct FuzzOutcome {
    /// Highest contiguous committed height the mock commit pipeline reached.
    pub(crate) committed_tip: block::Height,
    /// The target the corpus defined.
    pub(crate) target: block::Height,
    /// The least room `Consumer::BlockSync` had under its effective cap
    /// after a grant, such as a request's lease. `u64::MAX` when it was
    /// granted nothing.
    pub(crate) block_sync_cap_gap: u64,
}

impl FuzzOutcome {
    pub(crate) fn reached_target(&self) -> bool {
        self.committed_tip >= self.target
    }
}

/// A default block-sync config for harness runs: generous byte budget (memory is not
/// the constraint under test by default), moderate per-response/inflight caps.
///
/// The BBR ProbeRTT cadence is scaled down to sub-second so the mechanism is exercised
/// within a fuzzer run's compressed wall-clock (production defaults are 10 s / 200 ms,
/// which never fire in a ~1 s run). `rtprop_window` matches the probe interval so a
/// stale (queue-inflated) RTprop sample ages out one interval after the probe that
/// replaced it.
pub(crate) fn fuzz_config() -> ZakuraBlockSyncConfig {
    ZakuraBlockSyncConfig {
        max_inflight_requests: 256,
        max_inflight_block_bytes: Some(u64::MAX),
        request_timeout: Duration::from_secs(30),
        bbr_probe_rtt_interval: Duration::from_millis(150),
        bbr_probe_rtt_duration: Duration::from_millis(30),
        bbr_rtprop_window: Duration::from_millis(150),
        ..ZakuraBlockSyncConfig::default()
    }
}

/// Construct a deterministic per-peer RNG.
pub(crate) fn peer_rng(scenario_seed: u64, spec: &PeerSpec) -> StdRng {
    StdRng::seed_from_u64(spec.rng_seed(scenario_seed))
}

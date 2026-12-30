use super::{wire::*, work_queue::OwnerReservationCap, *};
use zakura_node_services::block_memory::DecodedBlockPool;

/// Blocks this node requests per `GetBlocks` message and advertises per response.
///
/// Fixed at one. Multi-block requests don't raise throughput, they blunt
/// per-block congestion control, and a missing response would hold several
/// heights at the body-download floor. Serving still answers a peer's legal
/// multi-block request with a one-block prefix.
pub const BS_BLOCKS_PER_RESPONSE: u32 = 1;
/// Default advertised hard cap on concurrent in-flight block requests per peer.
///
/// This is the safety ceiling the BBR-lite cwnd is clamped to, **not** the
/// operating point: the binding per-peer concurrency is the measured
/// bandwidth-delay product (see `DownloadWindow`'s BBR controller), which is
/// normally far below this. In a homogeneous fleet this is the per-peer
/// concurrency ceiling every peer offers.
pub const DEFAULT_BS_MAX_INFLIGHT: u32 = 32000;
/// Initial per-peer cwnd (cold-start point), in blocks.
///
/// The BBR cwnd opens here and converges to the BDP-derived target once the first
/// delivery sample arrives, rather than opening at the full `max_inflight`. This
/// keeps the opening burst modest before a peer's rate/latency is known.
pub const DEFAULT_BS_INITIAL_INFLIGHT: u32 = 64;
/// Maximum peer-advertised in-flight request count accepted by this node.
///
/// This is the hard ceiling the default advertisement ([`DEFAULT_BS_MAX_INFLIGHT`]
/// = 32,000) is clamped to, and also the per-peer outstanding-request safety bound
/// (`EFFECTIVE_BS_OUTBOUND_INFLIGHT_PER_PEER`). It bounds how many concurrent
/// requests a remote peer can make us hold against it, so it doubles as a DoS bound.
pub const MAX_BS_INFLIGHT_REQUESTS: u32 = 32_768;
/// Default total response byte target advertised per range response.
pub const DEFAULT_BS_MAX_RESPONSE_BYTES: u32 = match block::MAX_BLOCK_BYTES {
    64_000_000 | 128_000_000 | 256_000_000 => block::MAX_BLOCK_BYTES as u32,
    _ => 32 * 1024 * 1024,
};
/// Worst-case serialized bytes reserved per requested block body.
///
/// Block-sync reserves a per-block size estimate at send time (this worst case
/// when no hint is known) and releases it when the body arrives, so a valid,
/// already-downloaded body is never discarded against the request budget. Each
/// body arrives in its own `Block` frame bounded by [`block::MAX_BLOCK_BYTES`]
/// at decode (`MAX_BS_MESSAGE_BYTES > MAX_BLOCK_BYTES`), so the actual size can
/// never exceed this worst case.
pub const BS_PER_BLOCK_WORST_CASE_BYTES: u64 = block::MAX_BLOCK_BYTES;
/// Default cap on the estimated *resident* memory of the look-ahead pipeline.
///
/// Denominated in resident bytes: admission charges serialized pools (reorder,
/// the applying backlog past the decode window, reservations) at their wire
/// size and the two structurally bounded decoded pools (sequencer input
/// channel, submitted decode window) at `× DESERIALIZED_MEM_FACTOR` (see
/// `admission::estimated_resident_pipeline_bytes`). Because backlog bodies
/// stay serialized, this is (to close approximation) the byte ceiling of the
/// speculative backlog itself, and total process RSS tracks it plus an
/// era-independent overhead — so the default is chosen as a memory target, not
/// derived from the wire budget. 1.5 GiB holds roughly a minute of worst-case
/// committed throughput (~70 MB/s) of look-ahead, nearly two checkpoint ranges
/// of maximum-size blocks, and multiple hours of typical-era backlog: deeper
/// speculation buys nothing the committer can consume.
pub const DEFAULT_BS_MAX_REORDER_LOOKAHEAD_BYTES: u64 = 1536 * 1024 * 1024;
/// Minimum submitted block applies required to resolve one checkpoint range.
///
/// The checkpoint verifier resolves a checkpoint window only after the whole
/// window, including the resolving checkpoint block, is queued. A node that
/// starts one height before a checkpoint-gap boundary can therefore need one
/// maximum checkpoint gap plus the boundary block in flight.
pub const MIN_BS_CHECKPOINT_SUBMITTED_BLOCK_APPLIES: usize =
    zakura_chain::parameters::checkpoint::constants::MAX_CHECKPOINT_HEIGHT_GAP + 1;
/// Decoded-byte cap on the block-sync submission window above the last checkpoint.
///
/// Above the verifier's last checkpoint, blocks are not fixed history, so the
/// count-only window could hold `submitted_apply_limit` worst-case decoded
/// blocks. There the sequencer stops keeping decoded copies and stops
/// submitting once the window's decoded heap would exceed this cap. Later
/// bodies stay raw and decode at submit as earlier submissions finish. When
/// no submission is in flight, attached or detached, the next body is always
/// allowed, so a single oversized block still progresses. Checkpoint heights
/// are exempt because a whole checkpoint range must be co-resident (see
/// [`MIN_BS_CHECKPOINT_SUBMITTED_BLOCK_APPLIES`]).
///
/// Submissions detached by a failure or reset stay charged until their exact
/// completions, so detaching one frees no room. The window passes the cap
/// only by that one oversized block, or by a body that decodes larger than
/// its estimate. While storage never completes the detached submissions,
/// submission stops once they fill the cap.
///
/// 512 MiB is about 1.5x the 354 MiB decoded-window peak measured while
/// syncing the Mainnet sandblasting range.
/// Private profiles must also fund one maximal block after the last checkpoint.
/// Otherwise the commit window never reaches the next height.
pub const BS_MAX_DECODED_SUBMISSION_WINDOW_BYTES: u64 = {
    const BASE: u64 = 512 * 1024 * 1024;
    const ONE_BLOCK: u64 = crate::zakura::memory::draft::ADMISSION_CHARGE_PER_MAX_BLOCK;
    if ONE_BLOCK > BASE {
        ONE_BLOCK
    } else {
        BASE
    }
};
/// The byte size of one full worst-case checkpoint range held in flight.
///
/// The checkpoint verifier resolves a block's commit only once the entire
/// contiguous range to the next checkpoint has been submitted, so the whole
/// range must be co-resident. This floor sizes the resident look-ahead clamp
/// (`clamp_reorder_lookahead_to_floor`); checkpoint-range liveness itself comes
/// from the commit-window admission exemption.
pub const BS_CHECKPOINT_RANGE_BYTE_FLOOR: u64 =
    // `MIN_BS_CHECKPOINT_SUBMITTED_BLOCK_APPLIES` is `MAX_CHECKPOINT_HEIGHT_GAP + 1`
    // (= 401), which fits `u64` losslessly; the product (~802 MB) cannot overflow.
    MIN_BS_CHECKPOINT_SUBMITTED_BLOCK_APPLIES as u64 * BS_PER_BLOCK_WORST_CASE_BYTES;
/// Default block-sync request timeout.
pub const DEFAULT_BS_REQUEST_TIMEOUT: Duration = Duration::from_secs(8);
/// Default short leash on a floor (lowest-missing-height) request.
///
/// A floor request that has not been served within this window is rescued to a
/// faster carrier (returned to the queue + the peer retry-avoided), never letting
/// the contiguous download floor wait on a slow peer. Far tighter than the base
/// `request_timeout`, which governs patient above-floor speculation instead.
pub const DEFAULT_BS_FLOOR_RESCUE_TIMEOUT: Duration = Duration::from_secs(2);
/// Request-timeout windows allowed before block-progress liveness parks a session.
const BLOCK_PROGRESS_TIMEOUT_REQUESTS: u32 = 4;
/// Default `GetBlocks` probes sent to a new peer before it proves block-body progress.
pub const DEFAULT_BS_INITIAL_BLOCK_PROBE_REQUESTS: u32 = 1;
/// Maximum `GetBlocks` requests sent to one peer without an accepted block body.
pub const DEFAULT_BS_MAX_REQUESTS_WITHOUT_BLOCK_PROGRESS: u32 = 64;
/// Default cooldown before a no-progress peer may be admitted again.
pub const DEFAULT_BS_NO_PROGRESS_PEER_COOLDOWN: Duration = Duration::from_secs(180);
/// Default hard floor-peer avoid cooldown after a watchdog cancellation.
pub const DEFAULT_BS_FLOOR_PEER_AVOID_COOLDOWN: Duration = DEFAULT_BS_REQUEST_TIMEOUT;
/// Bound tip-growth advertisements so peers can promptly request new block bodies.
pub const DEFAULT_BS_STATUS_REFRESH_INTERVAL: Duration = Duration::from_secs(1);
/// Default tolerated size-hint deviation percentage before a peer is reported.
pub const DEFAULT_BS_SIZE_DEVIATION_TOLERANCE: u32 = 200;
/// Maximum peer-advertised aggregate byte target accepted per requested range.
///
/// A range response is sent as one `Block` frame per body, and each body frame
/// remains independently bounded by `MAX_BS_MESSAGE_BYTES`. This aggregate cap
/// only controls how many bounded body frames a server sends before `BlocksDone`.
pub const MAX_BS_RESPONSE_BYTES: u32 = DEFAULT_BS_MAX_RESPONSE_BYTES;

/// Default steady-state cwnd gain, percent of the bandwidth-delay product. 300% ramps a
/// proven peer up as `1 → 3 → 9 …`; the reliability discount and delay-gradient ceiling
/// pull it back if the extra concurrency costs drops or standing queue.
pub const DEFAULT_BS_BBR_CWND_GAIN_PERCENT: u32 = 300;
/// Default ProbeBW up-probe pacing gain, percent.
pub const DEFAULT_BS_BBR_PROBE_BW_GAIN_PERCENT: u32 = 125;
/// Default ProbeRTT cadence: how often to drain to re-measure the min-RTT.
pub const DEFAULT_BS_BBR_PROBE_RTT_INTERVAL: Duration = Duration::from_secs(10);
/// Default ProbeRTT hold time at the drained cwnd.
pub const DEFAULT_BS_BBR_PROBE_RTT_DURATION: Duration = Duration::from_millis(200);
/// Default windowed-min horizon for the RTprop (min-RTT) estimate. Kept equal to
/// the ProbeRTT interval so a stale min is always re-probed before it expires.
pub const DEFAULT_BS_BBR_RTPROP_WINDOW: Duration = Duration::from_secs(10);
/// Default max-filter horizon for the BtlBw (delivery-rate) estimate.
pub const DEFAULT_BS_BBR_DELIVERY_RATE_WINDOW: Duration = Duration::from_secs(10);
/// Default per-RTT Startup growth (percent ⇒ ≈2×/RTT exponential ramp).
pub const DEFAULT_BS_BBR_STARTUP_GROWTH_PERCENT: u32 = 200;
/// Default minimum cwnd in blocks — keeps the pipe primed and lets ProbeRTT send.
pub const DEFAULT_BS_BBR_MIN_CWND: u32 = 4;
/// Default minimum cwnd in **bytes**: the [`CwndUnit::Bytes`] floor and the cold-start
/// window before the first delivery sample. Sized to one max block plus headroom (≈2.5 MB)
/// so a worst-case body fits, but a just-proven peer then rides its measured BDP up via the
/// gain instead of bursting to multiple megabytes. Primary live-A/B concurrency lever:
/// raise to push more in flight, lower if floor head-of-line latency regresses.
pub const DEFAULT_BS_BBR_MIN_CWND_BYTES: u64 = block::MAX_BLOCK_BYTES + 512 * 1024;
/// Default delay-gradient down-adjust threshold, percent of RTprop.
pub const DEFAULT_BS_BBR_DELAY_GRADIENT_PERCENT: u32 = 150;
/// Default weight (`0..=100`) with which measured reliability (fraction of requests that
/// deliver a body) discounts the BDP-derived cwnd. `100` = full goodput discount (a peer
/// delivering `r` of its requests holds `r ×` the cwnd); `0` = plain BBR. A dropped
/// request is expensive — it can stall the floor for a whole request-timeout — so the
/// cost is folded into the cwnd rather than ignored.
pub const DEFAULT_BS_BBR_RELIABILITY_WEIGHT_PERCENT: u32 = 100;
/// Default number of slots the floor request may borrow beyond the BBR cwnd, so the
/// lowest missing height is fetched even when every servable peer is at its cwnd.
pub const DEFAULT_BS_FLOOR_BYPASS_SLOTS: u32 = if block::MAX_BLOCK_BYTES >= 64_000_000 { 0 } else { 2 };
/// Default hard cap `C` on one peer's byte cwnd: the request bytes this node
/// authorizes one peer session to have outstanding, before the floor bypass.
///
/// A reservation lives from publication until its body arrives, so a peer
/// carrying `R` bytes per second at round trip `T` needs `R·T` bytes reserved.
/// At 1 Gbps and 250 ms that is 125,000,000 B/s × 0.25 s = 31,250,000 bytes
/// (29.8 MiB). 24 MiB would cap such a peer at about 805 Mbps. 32 MiB
/// (33,554,432 bytes) carries 1.07 Gbps at 250 ms, which leaves about 18 ms
/// for the peer's serve time.
pub const DEFAULT_BS_BBR_MAX_CWND_BYTES: u64 = if block::MAX_BLOCK_BYTES >= 64_000_000 { (block::MAX_BLOCK_BYTES / 1_000_000) << 20 } else { 32 << 20 };

/// Unit the per-peer BBR cwnd budgets in-flight work against. The controller itself is
/// unit-agnostic (it sizes a cwnd from measured delivery rate × RTprop); the unit only
/// changes how outstanding work is counted against that cwnd in `available_slots`.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CwndUnit {
    /// Count outstanding *requests* against the cwnd (one request ≈ one slot), equal
    /// weight regardless of body size. The A/B baseline — retained for comparison
    /// against the byte controller and for tests.
    Blocks,
    /// Count reserved body *bytes* against the cwnd, where the cwnd is itself a byte
    /// bandwidth-delay product sourced from the header size hints (`BtlBw_bytes ×
    /// RTprop × gain`), so a peer serving large bodies holds fewer in flight and one
    /// serving small bodies holds many. The shipped default.
    #[default]
    Bytes,
}

/// Block-sync peer status advertisement.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct BlockSyncStatus {
    /// Lower bound of the contiguous advertised body range.
    /// Separately retained genesis may also be served below this bound.
    pub servable_low: block::Height,
    /// Highest contiguous verified block body this peer can serve.
    pub servable_high: block::Height,
    /// Hash of `servable_high`.
    pub tip_hash: block::Hash,
    /// Maximum blocks the sender will serve per requested range.
    pub max_blocks_per_response: u32,
    /// Maximum concurrent `GetBlocks` requests the sender will service.
    pub max_inflight_requests: u32,
    /// Maximum total response bytes the sender targets per requested range.
    pub max_response_bytes: u32,
}

impl Default for BlockSyncStatus {
    fn default() -> Self {
        Self {
            servable_low: block::Height::MIN,
            servable_high: block::Height::MIN,
            tip_hash: block::Hash([0; 32]),
            max_blocks_per_response: BS_BLOCKS_PER_RESPONSE,
            max_inflight_requests: DEFAULT_BS_MAX_INFLIGHT,
            max_response_bytes: DEFAULT_BS_MAX_RESPONSE_BYTES,
        }
    }
}

/// Block-sync configuration nested under the Zakura P2P-v2 config.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ZakuraBlockSyncConfig {
    /// Deprecated compatibility key for older rollout configs.
    ///
    /// Zakura block sync is now selected by the top-level `v2_p2p` flag. This
    /// field is accepted but ignored so older configs keep parsing.
    #[doc(hidden)]
    #[serde(
        default,
        skip_serializing,
        deserialize_with = "deserialize_ignored_replace_legacy_syncer"
    )]
    pub replace_legacy_syncer: bool,
    /// Deprecated compatibility key for older configs.
    ///
    /// Block sync always requests and advertises one block per `GetBlocks`
    /// message (see [`BS_BLOCKS_PER_RESPONSE`]). Older configs that set this key
    /// keep parsing. The value never affects block sync. It is kept only so the
    /// reactor can warn about it once tracing is running.
    #[doc(hidden)]
    #[serde(default, skip_serializing)]
    pub max_blocks_per_response: Option<u32>,
    /// Maximum concurrent `GetBlocks` requests this node advertises per peer.
    pub max_inflight_requests: u32,
    /// Initial per-peer BBR cwnd (cold-start point), in blocks; converges to the
    /// BDP-derived target once the first delivery is measured.
    pub initial_inflight_requests: u32,
    /// Maximum total response bytes this node advertises per `GetBlocks` response.
    pub max_response_bytes: u32,
    /// The most memory block sync leases above the commit window: the
    /// requests in flight there and the bodies they deliver
    /// (`Consumer::BlockSync`).
    ///
    /// Unset, the memory plan derives this cap: each admitted connection's
    /// `bbr_max_cwnd_bytes`, plus `max_reorder_lookahead_bytes`. A set value
    /// replaces that cap. A value below the consumer's floor rises to the
    /// floor, and startup warns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_inflight_block_bytes: Option<u64>,
    /// Maximum estimated *resident* memory of look-ahead block bodies retained
    /// by the download pipeline. Serialized backlog and reservations are charged
    /// at wire size; decoded input/submission windows add
    /// `DESERIALIZED_MEM_FACTOR` times their wire size.
    pub max_reorder_lookahead_bytes: u64,
    /// How long to avoid reassigning an expired floor height to the same peer.
    #[serde(with = "zakura_chain::serialization::serde_adapters::duration")]
    pub floor_peer_avoid_cooldown: Duration,
    /// Depth for block-sync action/body channels, clamped to at least one full
    /// checkpoint range.
    pub max_submitted_block_applies: usize,
    /// Timeout for an outstanding block-body range request.
    #[serde(with = "zakura_chain::serialization::serde_adapters::duration")]
    pub request_timeout: Duration,
    /// Short leash on a floor request before its height is rescued to a faster
    /// carrier. Clamped positive and never above `request_timeout`.
    #[serde(with = "zakura_chain::serialization::serde_adapters::duration")]
    pub floor_rescue_timeout: Duration,
    /// How long to withhold a block-sync session after it makes no accepted block progress.
    #[serde(with = "zakura_chain::serialization::serde_adapters::duration")]
    pub no_progress_peer_cooldown: Duration,
    /// `GetBlocks` requests an unproven peer may receive before its first accepted body,
    /// so a peer that accepts requests but never serves bodies can't spend a full BBR
    /// cold-start burst.
    pub initial_block_probe_requests: u32,
    /// After a peer has proven progress, the cap on requests without an accepted body;
    /// past it the peer gets no more work until it makes progress or the liveness
    /// deadline parks its block-sync session.
    pub max_requests_without_block_progress: u32,
    /// The minimum interval between `Status` range corrections this node sends on one
    /// connection. Corrections wait at least 30 s anyway, so only a longer value slows them,
    /// and a new tip always follows the protocol's one-second `Status` cadence. The same
    /// interval also limits how often an inbound `Status` triggers a reply.
    #[serde(with = "zakura_chain::serialization::serde_adapters::duration")]
    pub status_refresh_interval: Duration,
    /// Percentage deviation from advertised body-size hints tolerated before soft scoring.
    pub size_deviation_tolerance: u32,
    /// Steady-state cwnd as a percent of the measured bandwidth-delay product.
    pub bbr_cwnd_gain_percent: u32,
    /// ProbeBW up-probe pacing gain, percent. Reserved: the ProbeBW gain cycle is not
    /// yet wired into the controller, so this knob is currently inert (the BtlBw
    /// max-filter already adopts higher delivery rates without an explicit up-probe).
    pub bbr_probe_bw_gain_percent: u32,
    /// How often to enter ProbeRTT to refresh the min-RTT estimate.
    #[serde(with = "zakura_chain::serialization::serde_adapters::duration")]
    pub bbr_probe_rtt_interval: Duration,
    /// How long to hold the drained cwnd during ProbeRTT.
    #[serde(with = "zakura_chain::serialization::serde_adapters::duration")]
    pub bbr_probe_rtt_duration: Duration,
    /// Windowed-min horizon for the RTprop (min-RTT) estimate.
    #[serde(with = "zakura_chain::serialization::serde_adapters::duration")]
    pub bbr_rtprop_window: Duration,
    /// Max-filter horizon for the delivery-rate (BtlBw) estimate.
    #[serde(with = "zakura_chain::serialization::serde_adapters::duration")]
    pub bbr_delivery_rate_window: Duration,
    /// Per-RTT Startup cwnd growth, percent. Reserved: there is no separate Startup ramp
    /// phase yet, so this knob is currently inert (cold start uses
    /// `initial_inflight_requests` and the BDP estimate takes over once samples arrive).
    pub bbr_startup_growth_percent: u32,
    /// Minimum cwnd, in blocks (the floor under [`CwndUnit::Blocks`]).
    pub bbr_min_cwnd: u32,
    /// Minimum cwnd, in bytes (the floor under [`CwndUnit::Bytes`]). Doubles as the
    /// cold-start byte window before the first delivery sample, and as the binding
    /// operating window for low-latency peers whose byte-BDP is below it.
    pub bbr_min_cwnd_bytes: u64,
    /// Hard cap `C` on one peer's byte cwnd. The work queue also caps one
    /// session's published reservations at `C` plus the floor bypass (see
    /// [`ZakuraBlockSyncConfig::owner_reservation_cap`]), so a session never has
    /// more request bytes outstanding than its share of the receive window.
    /// A replaced peer's retiring session keeps its own reservations until its
    /// routine exits.
    /// Must be at least `bbr_min_cwnd_bytes`.
    pub bbr_max_cwnd_bytes: u64,
    /// Delay-gradient down-adjust threshold, percent of RTprop.
    pub bbr_delay_gradient_percent: u32,
    /// Weight (`0..=100`) with which measured reliability discounts the BDP-derived cwnd:
    /// `0` = plain BBR, `100` = full goodput discount, so a request-dropping carrier holds
    /// proportionally less in flight. See [`DEFAULT_BS_BBR_RELIABILITY_WEIGHT_PERCENT`].
    pub bbr_reliability_weight_percent: u32,
    /// Unit the BBR cwnd budgets in-flight work against (`bytes` = header-hinted
    /// reserved body bytes, default; `blocks` = request count, the A/B baseline).
    pub bbr_cwnd_unit: CwndUnit,
    /// Slots a floor (lowest-missing-height) request may borrow beyond the BBR cwnd, up
    /// to the peer's advertised hard cap. Lets the floor be fetched even when every
    /// servable peer is saturated at its cwnd; `0` disables the bypass.
    pub floor_bypass_slots: u32,
    /// Block-sync peer caps and queue limits owned by this service.
    pub peer_limits: ServicePeerLimits,
    /// The most memory this node's v2 serving holds for unsent responses
    /// (`Consumer::Serving`). Block-sync responses and header-sync pages
    /// share it.
    ///
    /// Unset, the memory plan derives this cap: each admitted connection's
    /// default send window plus one session's queued output. A set value
    /// replaces that cap. When `[network.zakura.header_sync] node_serve_output_bytes` is set too, the smaller value
    /// applies. A value below the consumer's floor, two largest responses
    /// or pages, rises to the floor, and startup warns.
    ///
    /// A smaller value bounds this memory more tightly, but lets peers that
    /// read at full speed pause each other's serving.
    pub node_serve_output_bytes: Option<u64>,
}

fn deserialize_ignored_replace_legacy_syncer<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let _ = bool::deserialize(deserializer)?;
    Ok(false)
}

impl Default for ZakuraBlockSyncConfig {
    fn default() -> Self {
        Self {
            replace_legacy_syncer: false,
            max_blocks_per_response: None,
            max_inflight_requests: DEFAULT_BS_MAX_INFLIGHT,
            initial_inflight_requests: DEFAULT_BS_INITIAL_INFLIGHT,
            max_response_bytes: DEFAULT_BS_MAX_RESPONSE_BYTES,
            max_inflight_block_bytes: None,
            max_reorder_lookahead_bytes: DEFAULT_BS_MAX_REORDER_LOOKAHEAD_BYTES,
            floor_peer_avoid_cooldown: DEFAULT_BS_FLOOR_PEER_AVOID_COOLDOWN,
            max_submitted_block_applies: MIN_BS_CHECKPOINT_SUBMITTED_BLOCK_APPLIES,
            request_timeout: DEFAULT_BS_REQUEST_TIMEOUT,
            floor_rescue_timeout: DEFAULT_BS_FLOOR_RESCUE_TIMEOUT,
            no_progress_peer_cooldown: DEFAULT_BS_NO_PROGRESS_PEER_COOLDOWN,
            initial_block_probe_requests: DEFAULT_BS_INITIAL_BLOCK_PROBE_REQUESTS,
            max_requests_without_block_progress: DEFAULT_BS_MAX_REQUESTS_WITHOUT_BLOCK_PROGRESS,
            status_refresh_interval: DEFAULT_BS_STATUS_REFRESH_INTERVAL,
            size_deviation_tolerance: DEFAULT_BS_SIZE_DEVIATION_TOLERANCE,
            bbr_cwnd_gain_percent: DEFAULT_BS_BBR_CWND_GAIN_PERCENT,
            bbr_probe_bw_gain_percent: DEFAULT_BS_BBR_PROBE_BW_GAIN_PERCENT,
            bbr_probe_rtt_interval: DEFAULT_BS_BBR_PROBE_RTT_INTERVAL,
            bbr_probe_rtt_duration: DEFAULT_BS_BBR_PROBE_RTT_DURATION,
            bbr_rtprop_window: DEFAULT_BS_BBR_RTPROP_WINDOW,
            bbr_delivery_rate_window: DEFAULT_BS_BBR_DELIVERY_RATE_WINDOW,
            bbr_startup_growth_percent: DEFAULT_BS_BBR_STARTUP_GROWTH_PERCENT,
            bbr_min_cwnd: DEFAULT_BS_BBR_MIN_CWND,
            bbr_min_cwnd_bytes: DEFAULT_BS_BBR_MIN_CWND_BYTES,
            bbr_max_cwnd_bytes: DEFAULT_BS_BBR_MAX_CWND_BYTES,
            bbr_delay_gradient_percent: DEFAULT_BS_BBR_DELAY_GRADIENT_PERCENT,
            bbr_reliability_weight_percent: DEFAULT_BS_BBR_RELIABILITY_WEIGHT_PERCENT,
            bbr_cwnd_unit: CwndUnit::Bytes,
            floor_bypass_slots: DEFAULT_BS_FLOOR_BYPASS_SLOTS,
            peer_limits: ServicePeerLimits::default(),
            node_serve_output_bytes: None,
        }
    }
}

impl ZakuraBlockSyncConfig {
    /// Return the block-count advertisement for wire status messages.
    ///
    /// Always [`BS_BLOCKS_PER_RESPONSE`]. It caps both our outbound request
    /// count and how many blocks we serve per incoming request.
    pub fn advertised_max_blocks_per_response(&self) -> u32 {
        BS_BLOCKS_PER_RESPONSE
    }

    /// Warn when the deprecated `max_blocks_per_response` key asks for more
    /// blocks than block sync requests.
    ///
    /// The reactor calls this when it starts, because config deserialization
    /// runs before zakurad installs its tracing subscriber.
    pub(super) fn warn_ignored_max_blocks_per_response(&self) {
        if let Some(configured) = self
            .max_blocks_per_response
            .filter(|configured| *configured > BS_BLOCKS_PER_RESPONSE)
        {
            tracing::warn!(
                "zakura.block_sync.max_blocks_per_response = {configured} is deprecated and \
                 ignored; block sync always requests one block per GetBlocks message",
            );
        }
    }

    /// Return the locally capped in-flight advertisement for status messages.
    pub fn advertised_max_inflight_requests(&self) -> u32 {
        clamp_advertised_inflight(self.max_inflight_requests)
    }

    /// Return the non-zero response byte advertisement for status messages.
    pub fn advertised_max_response_bytes(&self) -> u32 {
        clamp_advertised_response_bytes(self.max_response_bytes)
    }

    /// Return the non-zero block-sync action/body channel depth.
    pub fn submitted_apply_limit(&self) -> usize {
        self.max_submitted_block_applies
            .max(MIN_BS_CHECKPOINT_SUBMITTED_BLOCK_APPLIES)
    }

    /// Fund decoded allocations through the pipeline and the caller's backend allowance.
    /// Four submission windows cover input, applying, driver overlap, and replacement
    /// headroom. Peer slots cover synchronous handoffs outside those collections.
    /// Retiring holders keep their slots. The count funds the pipeline, peer
    /// handoffs and `backend_blocks` current backend blocks. It does not fund
    /// prior backend generations that state readers still hold.
    /// [`Self::decoded_pipeline_byte_bound`] limits the bytes before backend retention.
    pub fn decoded_block_pool(
        &self,
        backend_blocks: u64,
    ) -> Result<DecodedBlockPool, &'static str> {
        self.decoded_block_allowance(backend_blocks).map(|blocks| {
            DecodedBlockPool::for_pipeline(blocks, self.decoded_pipeline_byte_bound())
        })
    }

    /// Return the block count that a [decoded pool](Self::decoded_block_pool) admits.
    pub(crate) fn decoded_block_allowance(
        &self,
        backend_blocks: u64,
    ) -> Result<std::num::NonZeroU64, &'static str> {
        let windows = u64::try_from(self.submitted_apply_limit())
            .ok()
            .and_then(|count| count.checked_mul(4));
        let peers = self
            .peer_limits
            .max_inbound()
            .checked_add(self.peer_limits.max_outbound())
            .and_then(|count| u64::try_from(count).ok());
        windows
            .zip(peers)
            .and_then(|(windows, peers)| windows.checked_add(peers))
            .and_then(|count| count.checked_add(backend_blocks))
            .and_then(std::num::NonZeroU64::new)
            .ok_or("decoded block-count allowance overflow")
    }

    /// Decoded bytes the pipeline may hold before gated work must wait or stay raw.
    ///
    /// This derives from what the reactor can request: the resident look-ahead budget,
    /// one commit window of maximum-size blocks, and one response. The last two can
    /// pass the look-ahead gate, so they carry the decoded multiple. The commit window
    /// itself is exempt at submission and receipts fall back to raw bytes, so reaching
    /// this bound delays only submissions above the window until earlier work finishes.
    pub fn decoded_pipeline_byte_bound(&self) -> u64 {
        BS_CHECKPOINT_RANGE_BYTE_FLOOR
            .saturating_add(u64::from(self.max_response_bytes))
            .saturating_mul(super::admission::DESERIALIZED_MEM_FACTOR)
            .saturating_add(self.effective_max_reorder_lookahead_bytes())
    }

    /// Return the resident look-ahead byte cap.
    ///
    /// Currently the raw configured value; kept as an accessor for the semantic
    /// seam with the clamp interplay. The outstanding-request cap
    /// (`max_inflight_block_bytes`) no longer implies retention, so it must not
    /// silently shrink this memory budget.
    pub fn effective_max_reorder_lookahead_bytes(&self) -> u64 {
        self.max_reorder_lookahead_bytes
    }

    /// Return the floor avoid cooldown clamped to a positive duration.
    pub fn effective_floor_peer_avoid_cooldown(&self) -> Duration {
        self.floor_peer_avoid_cooldown.max(Duration::from_millis(1))
    }

    /// Return the maximum time an active block-sync peer may go without serving
    /// an accepted full block body.
    pub(super) fn effective_liveness_timeout(&self) -> Duration {
        self.request_timeout
            .saturating_mul(BLOCK_PROGRESS_TIMEOUT_REQUESTS)
    }

    /// Return the no-progress peer cooldown clamped to a positive duration.
    pub(super) fn effective_no_progress_peer_cooldown(&self) -> Duration {
        self.no_progress_peer_cooldown.max(Duration::from_millis(1))
    }

    /// Return the floor-rescue leash, clamped positive and no looser than the base
    /// request timeout (a floor request is never more patient than a normal one).
    pub(super) fn effective_floor_rescue_timeout(&self) -> Duration {
        self.floor_rescue_timeout
            .clamp(Duration::from_millis(1), self.request_timeout)
    }

    /// Return the largest byte reservation a single floor request can need:
    /// its estimate, at most `k·B`.
    pub fn floor_request_byte_reservation(&self) -> u64 {
        self.request_byte_ceiling()
    }

    /// The largest estimate one request reserves: `k·B`, with `k` blocks per
    /// request and `B` the per-block worst case.
    fn request_byte_ceiling(&self) -> u64 {
        u64::from(self.advertised_max_blocks_per_response())
            .saturating_mul(BS_PER_BLOCK_WORST_CASE_BYTES)
    }

    /// The work queue's cap on one session's published reservations.
    ///
    /// An above-floor request may bring the session to `C + k·B`: the routine
    /// admits it only while its reservations are below the cwnd, at most `C`,
    /// and the take always keeps its first item. A floor request may also
    /// use the floor bypass, `floor_bypass_slots · k·B` more.
    pub(super) fn owner_reservation_cap(&self) -> OwnerReservationCap {
        let request = self.request_byte_ceiling();
        let above_floor = self.bbr_max_cwnd_bytes.saturating_add(request);
        let bypass = u64::from(self.floor_bypass_slots).saturating_mul(request);
        OwnerReservationCap {
            above_floor,
            floor: above_floor.saturating_add(bypass),
        }
    }

    /// The most request bytes one session may have reserved:
    /// `C + (floor_bypass_slots + 1)·k·B`. The default is 32 MiB + 3 × 2 MB.
    #[cfg(test)]
    pub fn owner_reservation_ceiling(&self) -> u64 {
        self.owner_reservation_cap().floor
    }

    /// `x`, the connections that can carry block sync: the inbound plus
    /// outbound peer limit, clamped to `max_connections`.
    pub fn block_sync_connections(&self, max_connections: usize) -> usize {
        self.peer_limits
            .effective_max_inbound_peers(max_connections)
            .saturating_add(
                self.peer_limits
                    .effective_max_outbound_peers(max_connections),
            )
            .min(max_connections)
    }

    /// The node in-flight byte budget derived from the per-peer cap:
    /// `x × C`, with `x` from [`Self::block_sync_connections`].
    pub fn derived_max_inflight_block_bytes(&self, max_connections: usize) -> u64 {
        // Widening usize to u64 is lossless on every supported target.
        (self.block_sync_connections(max_connections) as u64)
            .saturating_mul(self.bbr_max_cwnd_bytes)
    }

    /// The in-flight byte budget that [`Self::validate`] checks: the configured
    /// `max_inflight_block_bytes`, or [`Self::derived_max_inflight_block_bytes`]
    /// at `DEFAULT_ZAKURA_MAX_CONNECTIONS`. The memory plan, not this budget,
    /// bounds requests: a set value replaces `Consumer::BlockSync`'s derived
    /// cap (`02 §8`).
    pub fn inflight_block_bytes(&self) -> u64 {
        self.max_inflight_block_bytes.unwrap_or_else(|| {
            self.derived_inflight_block_bytes(crate::zakura::DEFAULT_ZAKURA_MAX_CONNECTIONS)
        })
    }

    /// This config for a node that admits `max_connections`: the peer limits
    /// resolve for those connections, and an unset serving output budget
    /// becomes one session's budget on each of those `x` connections. A
    /// configured value stays, and `max_inflight_block_bytes` stays as the
    /// operator set it.
    pub fn for_node_connections(mut self, max_connections: usize) -> Self {
        self.peer_limits = self.peer_limits.resolved_for_connections(max_connections);
        if self.node_serve_output_bytes.is_none() {
            self.node_serve_output_bytes = Some(
                super::regulated::session::derived_serving_limits(&self, max_connections)
                    .node_output_bytes,
            );
        }
        self
    }

    /// `x × C`, raised to just above one floor request so that a node without
    /// block-sync peers still validates.
    fn derived_inflight_block_bytes(&self, max_connections: usize) -> u64 {
        self.derived_max_inflight_block_bytes(max_connections)
            .max(self.floor_request_byte_reservation().saturating_add(1))
    }

    /// Validate production-safety bounds after deserialization.
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.inflight_block_bytes() == 0 {
            return Err("max_inflight_block_bytes must be greater than zero");
        }
        if self.max_reorder_lookahead_bytes == 0 {
            return Err("max_reorder_lookahead_bytes must be greater than zero");
        }
        if self.inflight_block_bytes() <= self.floor_request_byte_reservation() {
            return Err("max_inflight_block_bytes must exceed one floor request");
        }
        if self.request_timeout < Duration::from_millis(1) {
            return Err("request_timeout must be at least 1ms");
        }
        if self.bbr_min_cwnd == 0 {
            return Err("bbr_min_cwnd must be greater than zero");
        }
        if self.bbr_min_cwnd_bytes == 0 {
            return Err("bbr_min_cwnd_bytes must be greater than zero");
        }
        if self.bbr_max_cwnd_bytes < self.bbr_min_cwnd_bytes {
            return Err("bbr_max_cwnd_bytes must be at least bbr_min_cwnd_bytes");
        }
        // The block-sync share sets the QUIC stream receive window, which
        // can't exceed QUIC's ceiling.
        match block_sync_reactor_budget(self.bbr_max_cwnd_bytes, self.floor_bypass_slots) {
            Ok(budget)
                if budget.receive_total() <= zakura_quic::MAX_STREAM_RECEIVE_WINDOW_BYTES => {}
            _ => {
                return Err(
                    "bbr_max_cwnd_bytes and floor_bypass_slots must keep the block-sync \
                     receive share within the configured QUIC stream receive limit",
                )
            }
        }
        if self.max_requests_without_block_progress == 0 {
            return Err("max_requests_without_block_progress must be greater than zero");
        }
        if self.initial_block_probe_requests == 0 {
            return Err("initial_block_probe_requests must be greater than zero");
        }
        if self.bbr_cwnd_gain_percent < 100
            || self.bbr_probe_bw_gain_percent < 100
            || self.bbr_startup_growth_percent < 100
            || self.bbr_delay_gradient_percent < 100
        {
            return Err("bbr gain/threshold percentages must be at least 100");
        }
        if self.bbr_reliability_weight_percent > 100 {
            return Err("bbr_reliability_weight_percent must be at most 100");
        }
        if self.bbr_probe_rtt_interval <= self.bbr_probe_rtt_duration {
            return Err("bbr_probe_rtt_interval must exceed bbr_probe_rtt_duration");
        }
        self.validate_serving()
    }

    /// Check the limits this node promises to GetBlocks peers. The reactor
    /// requires this of every config, validated or not, before it serves.
    pub fn validate_serving(&self) -> Result<(), &'static str> {
        if !super::regulated::session::serving_sessions_fit_budget(self) {
            return Err(
                "a block-sync session's bookkeeping must fund at least one GetBlocks \
                 request",
            );
        }
        Ok(())
    }

    /// Clamp the resident look-ahead budget up to one worst-case checkpoint range
    /// of wire bytes.
    ///
    /// This is defense-in-depth for the speculative above-window lane: checkpoint
    /// sync liveness already comes from the commit-window admission exemption, but
    /// a sub-range byte budget would reject nearly all gated look-ahead work.
    /// Serialized pools are charged at wire size, so the floor is the range's
    /// wire bytes, not its decoded multiple: the bounded decode window's cost is
    /// carried by the exempt lane, which bypasses this budget entirely.
    pub fn clamp_reorder_lookahead_to_floor(&mut self) {
        let range_wire_floor = BS_CHECKPOINT_RANGE_BYTE_FLOOR;
        if self.max_reorder_lookahead_bytes > 0
            && self.max_reorder_lookahead_bytes < range_wire_floor
        {
            tracing::warn!(
                configured_max_reorder_lookahead_bytes = self.max_reorder_lookahead_bytes,
                checkpoint_range_wire_floor = range_wire_floor,
                "zakura.block_sync.max_reorder_lookahead_bytes is below the \
                 checkpoint-range wire floor; clamping it up so checkpoint sync cannot deadlock",
            );
            self.max_reorder_lookahead_bytes = range_wire_floor;
        }
    }

    /// Clamp a positive but sub-floor-request `max_inflight_block_bytes` up to
    /// just above one floor request.
    ///
    /// `validate()` requires the outstanding-request budget to cover at least
    /// one floor request (the bounded floor overdraft repays against it).
    /// Rather than refuse to start — which would break older configs written
    /// when the field also bounded retention and small values were clamped —
    /// raise the budget to the smallest valid value and warn.
    pub fn clamp_inflight_block_bytes_to_request_floor(&mut self) {
        let request_floor = self.floor_request_byte_reservation();
        if let Some(configured) = self
            .max_inflight_block_bytes
            .filter(|&bytes| bytes > 0 && bytes <= request_floor)
        {
            tracing::warn!(
                configured_max_inflight_block_bytes = configured,
                floor_request_byte_reservation = request_floor,
                "zakura.block_sync.max_inflight_block_bytes cannot cover one floor \
                 request; clamping it up so the node can start",
            );
            self.max_inflight_block_bytes = Some(request_floor.saturating_add(1));
        }
    }

    /// Build the inert local status used before the block-sync reactor is wired.
    pub fn initial_status(&self) -> BlockSyncStatus {
        BlockSyncStatus {
            max_blocks_per_response: self.advertised_max_blocks_per_response(),
            max_inflight_requests: self.advertised_max_inflight_requests(),
            max_response_bytes: self.advertised_max_response_bytes(),
            ..BlockSyncStatus::default()
        }
    }
}

/// Clamp an advertised block count to the hard stream-6 request cap.
pub fn clamp_advertised_blocks(count: u32) -> u32 {
    count.clamp(1, MAX_BS_BLOCKS_PER_REQUEST)
}

/// Clamp an advertised in-flight request count to the local status ceiling.
pub fn clamp_advertised_inflight(count: u32) -> u32 {
    count.clamp(1, MAX_BS_INFLIGHT_REQUESTS)
}

/// Clamp an advertised response byte target to the largest stream-6 message.
pub fn clamp_advertised_response_bytes(bytes: u32) -> u32 {
    bytes.clamp(1, MAX_BS_RESPONSE_BYTES)
}

#[cfg(test)]
mod owner_cap_tests {
    use super::*;
    use crate::zakura::DEFAULT_ZAKURA_MAX_CONNECTIONS;

    #[test]
    fn the_default_cwnd_cap_carries_one_gigabit_at_250_milliseconds() {
        let bytes_per_second = 1_000_000_000 / 8;
        let in_flight = bytes_per_second / 4;
        assert_eq!(in_flight, 31_250_000);
        assert!(DEFAULT_BS_BBR_MAX_CWND_BYTES >= in_flight);
    }

    #[test]
    fn the_owner_cap_adds_one_request_and_the_floor_bypass_to_the_cwnd_cap() {
        let config = ZakuraBlockSyncConfig::default();
        let cap = config.owner_reservation_cap();
        assert_eq!(
            cap.above_floor,
            DEFAULT_BS_BBR_MAX_CWND_BYTES + BS_PER_BLOCK_WORST_CASE_BYTES
        );
        assert_eq!(
            cap.floor,
            DEFAULT_BS_BBR_MAX_CWND_BYTES + 3 * BS_PER_BLOCK_WORST_CASE_BYTES
        );
        assert_eq!(config.owner_reservation_ceiling(), 33_554_432 + 6_000_000);
    }

    #[test]
    fn derived_inflight_bytes_count_block_sync_connections() {
        let config = ZakuraBlockSyncConfig::default();
        assert_eq!(
            config.block_sync_connections(DEFAULT_ZAKURA_MAX_CONNECTIONS),
            92
        );
        assert_eq!(
            config.derived_max_inflight_block_bytes(DEFAULT_ZAKURA_MAX_CONNECTIONS),
            92 * DEFAULT_BS_BBR_MAX_CWND_BYTES
        );
        // Unset, validation reads the budget at the default connection count.
        assert_eq!(config.max_inflight_block_bytes, None);
        assert_eq!(config.inflight_block_bytes(), 3_087_007_744);
        // Resolving the connections leaves the setting unset, so the memory
        // plan keeps its derived `Consumer::BlockSync` cap.
        assert_eq!(
            config
                .clone()
                .for_node_connections(16)
                .max_inflight_block_bytes,
            None
        );
        // A configured budget stays.
        let configured = ZakuraBlockSyncConfig {
            max_inflight_block_bytes: Some(6 << 30),
            ..config.clone()
        };
        assert_eq!(
            configured.for_node_connections(16).inflight_block_bytes(),
            6 << 30
        );
        // A node without block-sync peers still covers one floor request.
        let no_peers = ZakuraBlockSyncConfig {
            peer_limits: crate::zakura::ServicePeerLimits {
                max_inbound_peers: Some(0),
                max_outbound_peers: Some(0),
                ..config.peer_limits
            },
            ..config.clone()
        };
        assert_eq!(
            no_peers.inflight_block_bytes(),
            no_peers.floor_request_byte_reservation() + 1
        );
        // Unset peer limits follow the node connection cap; explicit limits bind when smaller.
        assert_eq!(config.block_sync_connections(10_000), 10_000);
        let explicit = ZakuraBlockSyncConfig {
            peer_limits: crate::zakura::ServicePeerLimits {
                max_inbound_peers: Some(256),
                max_outbound_peers: Some(256),
                ..config.peer_limits
            },
            ..config.clone()
        };
        assert_eq!(explicit.block_sync_connections(10_000), 512);
        assert_eq!(config.block_sync_connections(0), 0);
    }

    #[test]
    fn validation_requires_the_cwnd_cap_to_hold_the_minimum_cwnd() {
        let mut config = ZakuraBlockSyncConfig {
            bbr_max_cwnd_bytes: DEFAULT_BS_BBR_MIN_CWND_BYTES,
            ..ZakuraBlockSyncConfig::default()
        };
        assert_eq!(config.validate(), Ok(()));
        config.bbr_max_cwnd_bytes -= 1;
        assert_eq!(
            config.validate(),
            Err("bbr_max_cwnd_bytes must be at least bbr_min_cwnd_bytes")
        );
    }

    #[test]
    fn validation_keeps_the_block_sync_share_within_the_quic_stream_window() {
        let fixed = BLOCK_SYNC_REACTOR_BUDGET.receive_total() - DEFAULT_BS_BBR_MAX_CWND_BYTES;
        let largest_cwnd = zakura_quic::MAX_STREAM_RECEIVE_WINDOW_BYTES - fixed;
        let mut config = ZakuraBlockSyncConfig {
            bbr_max_cwnd_bytes: largest_cwnd,
            ..ZakuraBlockSyncConfig::default()
        };
        assert_eq!(config.validate(), Ok(()));
        config.bbr_max_cwnd_bytes += 1;
        assert!(config
            .validate()
            .unwrap_err()
            .starts_with("bbr_max_cwnd_bytes and floor_bypass_slots"));
        config.bbr_max_cwnd_bytes = DEFAULT_BS_BBR_MAX_CWND_BYTES;
        config.floor_bypass_slots = u32::MAX;
        assert!(config.validate().is_err());
    }
}

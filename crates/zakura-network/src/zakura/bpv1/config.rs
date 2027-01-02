//! Configuration and derived resource sizing for BPv1.
//!
//! BPv1 runs by default on every stack that runs P2P v2. Every parameter has
//! a documented default derived from the W2 2 MB block budget and the 500 ms
//! propagation target.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::{
    constants::{
        DEFAULT_ADVERT_DELAY, DEFAULT_ADVERT_WINDOW_FULL_BLOCK,
        DEFAULT_ADVERT_WINDOW_FULL_SIZE_BYTES, DEFAULT_ADVERT_WINDOW_SMALL_BLOCK,
        DEFAULT_ADVERT_WINDOW_SMALL_SIZE_BYTES,
    },
    peer::block_gossip::advert_window,
};

use super::{
    blocks::{
        BlockConfig, DEFAULT_MAX_CONCURRENT_BLOCKS, DEFAULT_PART_BUFFER_BYTES,
        MAX_NEARBY_BACKUP_PULL_RTT,
    },
    paths::{DEFAULT_HOLDER_MAX_LOSS_PPM, DEFAULT_MAX_DEGRADED_HOLDER_PPM},
    peer::{PeerConfig, DEFAULT_EARLY_AGE, DEFAULT_EARLY_PEER_BYTES_CAP},
    profile::Profile,
    wire::{BPV1_STREAMS, PART_RULE},
};

// The W2 profile's largest `Part` frame payload is the wire rule's bound.
const _: () = assert!(Profile::W2.max_part_payload_bytes() == PART_RULE.payload.max());

// The machine and the operator default share one per-peer early cap, and it
// holds exactly two maximum `Part` frames.
const _: () = assert!(
    PeerConfig::for_profile(Profile::W2).early_peer_bytes_cap == DEFAULT_EARLY_PEER_BYTES_CAP
        && DEFAULT_EARLY_PEER_BYTES_CAP == 2 * PART_RULE.payload.max()
);

/// Default BPv1 retained part-buffer budget: every coded part of the default
/// concurrent-block bound's largest W2 blocks, and at least 32 MiB.
pub const DEFAULT_PART_RETENTION_BUDGET_BYTES: u64 = DEFAULT_PART_BUFFER_BYTES;

/// Default BLAKE3 proof-verification concurrency per lane (`opt-3`).
pub const DEFAULT_VERIFY_CONCURRENCY: usize = 8;

/// Default stripe-job permits, for decodes and re-encode checks together.
/// A job runs on the blocking pool and codes its columns on Rayon's shared
/// pool, so a permit adds no thread of its own: an extra job waits on that
/// pool instead of waiting for a permit. Every B5–B8 fleet run used 4.
pub const DEFAULT_DECODE_CONCURRENCY: usize = 4;

/// `zakura-quic` `ConnLoad` poll interval.
pub const PATH_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Bytes one session holds for the transport outside its output gates: one
/// encoded frame per stream, waiting for its grant. Each stream has one
/// writer that encodes a frame only after the previous one entered the
/// transport's queue. The node envelope counts them for each connection.
// Widening `u32` to `u64` is lossless.
pub const BPV1_SESSION_HELD_OUTPUT_BYTES: u64 = BPV1_STREAMS[0].frame_cap as u64
    + BPV1_STREAMS[1].frame_cap as u64
    + BPV1_STREAMS[2].frame_cap as u64;

/// Main's block advertisement pacing, which unflagged `Have`s follow
/// (decision-26). Its values come from the network `Config`'s
/// `advert_window_*` and `advert_delay` settings; BPv1 adds none.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct HavePacing {
    /// Initial group size for blocks at or above `full_size_bytes`.
    pub full_block_window: usize,
    /// Initial group size for blocks at or below `small_size_bytes`.
    pub small_block_window: usize,
    /// Body size at or below which the small-block window applies.
    pub small_size_bytes: u64,
    /// Body size at or above which the full-block window applies.
    pub full_size_bytes: u64,
    /// Delay from admission before peers outside the initial group hear of
    /// any part.
    pub delay: Duration,
}

impl Default for HavePacing {
    fn default() -> Self {
        Self {
            full_block_window: DEFAULT_ADVERT_WINDOW_FULL_BLOCK,
            small_block_window: DEFAULT_ADVERT_WINDOW_SMALL_BLOCK,
            small_size_bytes: DEFAULT_ADVERT_WINDOW_SMALL_SIZE_BYTES,
            full_size_bytes: DEFAULT_ADVERT_WINDOW_FULL_SIZE_BYTES,
            delay: DEFAULT_ADVERT_DELAY,
        }
    }
}

impl HavePacing {
    /// The pacing that main's block gossip uses under `config`.
    pub fn from_network_config(config: &crate::Config) -> Self {
        Self {
            full_block_window: config.advert_window_full_block,
            small_block_window: config.advert_window_small_block,
            small_size_bytes: config.advert_window_small_size_bytes,
            full_size_bytes: config.advert_window_full_size_bytes,
            delay: config.advert_delay,
        }
    }

    /// The initial group size for a block of `body_bytes`, as main's
    /// advertisement window computes it.
    pub fn window(&self, body_bytes: u64) -> usize {
        advert_window(
            self.full_block_window,
            self.small_block_window,
            self.small_size_bytes,
            self.full_size_bytes,
            body_bytes,
        )
    }
}

/// How the proposer chooses and ranks holders for a solved block. The node's
/// default is [`ZakuraBpv1Config`]'s, `Spread`.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HolderPolicy {
    /// Admit holders by the median seed-arrival rule.
    Legacy,
    /// Admit near, low-loss holders first, one per pushed part, and give
    /// each holder at most its even share of a stripe's pushed parts. Each
    /// holder's fanout is priced with its path loss at no more than
    /// [`super::paths::HOLDER_EGRESS_BYTES_PER_SEC`], so a holder's push
    /// drains in about one part's fanout time, not two or three.
    Spread,
}

/// Operator configuration for `[network.zakura.bpv1]`.
///
/// The daemon registers BPv1 whenever the network runs the v2 stack.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ZakuraBpv1Config {
    /// Internal registration state for the network memory planner.
    #[serde(skip)]
    pub enabled: bool,
    /// Fixture pool lookup.
    #[serde(skip)]
    pub compact_reuse: bool,
    /// Fixture direct copies.
    #[serde(skip)]
    pub proposer_direct_copies: bool,
    /// Fixture source priority.
    #[serde(skip)]
    pub proposer_source_first_push: bool,
    /// Holder selection for the earlier protocol fixtures.
    #[serde(skip)]
    pub holder_policy: HolderPolicy,
    /// Excess loss over the median that marks a path as degraded, in parts per million.
    pub holder_max_loss_ppm: u32,
    /// Holder exclusion limit for earlier protocol fixtures.
    #[serde(skip)]
    pub max_degraded_holder_ppm: u32,
    /// Backup pull deadline for earlier protocol fixtures.
    #[serde(skip)]
    pub nearby_backup_pull_rtt_ms: u64,
    /// Pull scheduling for earlier protocol fixtures.
    #[serde(skip)]
    pub pipeline_pulls: bool,
    /// Most simultaneous BPv1 peer sessions, a reactor cap. Unset by default:
    /// the connection cap and the `[memory]` budget's sessions share bound
    /// the sessions, and each session funds its own base. A set value warns
    /// at startup if its worst case can exceed the budget.
    pub max_sessions: Option<usize>,
    /// Block table limit for earlier protocol fixtures.
    #[serde(skip)]
    pub max_concurrent_blocks: usize,
    /// Per-peer data early-record byte cap (default: two maximum W2 `Part` frames).
    pub early_peer_bytes_cap: usize,
    /// Early record lifetime in milliseconds for earlier protocol fixtures.
    #[serde(skip)]
    pub early_age_ms: u64,
    /// Legacy fixture limit for retained parts in bytes.
    #[serde(skip)]
    pub part_retention_budget_bytes: u64,
    /// Proof worker limit for earlier protocol fixtures.
    #[serde(skip)]
    pub verify_concurrency: usize,
    /// Legacy fixture limit for concurrent stripe checks.
    #[serde(skip)]
    pub decode_concurrency: usize,
}

impl Default for ZakuraBpv1Config {
    fn default() -> Self {
        Self {
            enabled: true,
            compact_reuse: true,
            proposer_direct_copies: false,
            proposer_source_first_push: false,
            holder_policy: HolderPolicy::Spread,
            holder_max_loss_ppm: DEFAULT_HOLDER_MAX_LOSS_PPM,
            max_degraded_holder_ppm: DEFAULT_MAX_DEGRADED_HOLDER_PPM,
            nearby_backup_pull_rtt_ms: 25,
            pipeline_pulls: true,
            max_sessions: None,
            max_concurrent_blocks: DEFAULT_MAX_CONCURRENT_BLOCKS,
            early_peer_bytes_cap: DEFAULT_EARLY_PEER_BYTES_CAP,
            early_age_ms: DEFAULT_EARLY_AGE.as_millis() as u64,
            part_retention_budget_bytes: DEFAULT_PART_RETENTION_BUDGET_BYTES,
            verify_concurrency: DEFAULT_VERIFY_CONCURRENCY,
            decode_concurrency: DEFAULT_DECODE_CONCURRENCY,
        }
    }
}

impl ZakuraBpv1Config {
    #[cfg(any(test, feature = "p2p-fuzz"))]
    pub(super) fn proposer_config(
        &self,
        chain_id: [u8; 32],
        local_node: zakura_quic::NodeId,
    ) -> super::proposer::ProposerConfig {
        super::proposer::ProposerConfig {
            chain_id,
            local_node,
            direct_copies: self.proposer_direct_copies,
            source_first_push: self.proposer_source_first_push,
            holder_policy: self.holder_policy,
            max_degraded_holder_ppm: self.max_degraded_holder_ppm,
        }
    }

    /// Validates that configured bounds are non-zero and self-consistent.
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.max_sessions == Some(0) {
            return Err("bpv1.max_sessions must be > 0");
        }
        if self.holder_max_loss_ppm > 1_000_000 {
            return Err("bpv1.holder_max_loss_ppm must be at most 1000000");
        }
        if self.max_degraded_holder_ppm > 1_000_000 {
            return Err("bpv1.max_degraded_holder_ppm must be at most 1000000");
        }
        // The 50 ms constant fits u64.
        if self.nearby_backup_pull_rtt_ms > MAX_NEARBY_BACKUP_PULL_RTT.as_millis() as u64 {
            return Err("bpv1.nearby_backup_pull_rtt_ms must be at most 50");
        }
        if self.max_concurrent_blocks == 0 {
            return Err("bpv1.max_concurrent_blocks must be > 0");
        }
        if self.verify_concurrency == 0 || self.decode_concurrency == 0 {
            return Err("bpv1 worker concurrencies must be > 0");
        }
        if self.early_peer_bytes_cap == 0 {
            return Err("bpv1.early_peer_bytes_cap must be > 0");
        }
        if self.part_retention_budget_bytes == 0 {
            return Err("bpv1.part_retention_budget_bytes must be > 0");
        }
        Ok(())
    }

    /// Whether a node already running `live` sessions may admit another.
    pub fn admits_session(&self, live: usize) -> bool {
        self.max_sessions.is_none_or(|max| live < max)
    }

    /// The most early-record bytes `sessions` sessions hold together: each
    /// session's data records stay within `early_peer_bytes_cap`, so the node
    /// cap is `sessions × early_peer_bytes_cap` (`02 §7` item 6).
    pub fn early_node_bytes_cap(&self, sessions: usize) -> u64 {
        // Widening usize to u64 is lossless on supported targets.
        (sessions as u64).saturating_mul(self.early_peer_bytes_cap as u64)
    }

    /// Derives [`PeerConfig`] for `profile` from this operator config.
    pub fn peer_config(&self, profile: Profile) -> PeerConfig {
        PeerConfig {
            early_peer_bytes_cap: self.early_peer_bytes_cap,
            early_age: Duration::from_millis(self.early_age_ms),
            ..PeerConfig::for_profile(profile)
        }
    }

    /// Derives [`BlockConfig`] for `profile` from this operator config and
    /// the network's advertisement pacing.
    pub fn block_config(&self, profile: Profile, have_pacing: HavePacing) -> BlockConfig {
        BlockConfig {
            profile,
            max_concurrent_blocks: self.max_concurrent_blocks,
            part_buffer_bytes: self.part_retention_budget_bytes,
            have_pacing,
            nearby_backup_pull_rtt: Duration::from_millis(self.nearby_backup_pull_rtt_ms),
            pipeline_pulls: self.pipeline_pulls,
            verify_concurrency: self.verify_concurrency,
            holder_max_loss_ppm: self.holder_max_loss_ppm,
        }
    }
}

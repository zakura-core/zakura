//! Pure node-wide block coordinator (`BlockTable`).
//!
//! `BlockTable` owns `top`, bounded pending metadata, admitted blocks, stripe
//! bitsets and verified parts, arrival-ordered pull planning (`PeerPaths`),
//! decode/check scheduling, the monotonic recovery ladder (`Normal -> Repair
//! -> Fallback`), and retention retirement.
//!
//! It holds values only: no locks, channels, tasks, or I/O handles. In
//! production the IO layer wraps `BlockTable` in a short non-awaited `Mutex`.

use std::{
    cell::OnceCell,
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::Arc,
    time::Duration,
};

use zakura_chain::block;
use zakura_node_services::body_claims::Bpv1Window;
use zakura_quic::NodeId;
use zakura_rt::{
    collections::{HashMap, HashSet},
    time::Instant,
};

use crate::peer::block_gossip::ADVERT_RANDOM_INTERVAL;

use super::{
    close::Bpv1CloseRow,
    commitment::CoinbaseBinding,
    compact::{rebuild_time, PieceHits, PoolBody},
    config::{HavePacing, DEFAULT_VERIFY_CONCURRENCY},
    interest::{Asks, Interest, InterestOp, Subscribers, DEMAND_COPIES},
    paths::{
        arrival_duration, Arrival, PathDirection, PathEstimate, PeerPaths, RateSample,
        DEFAULT_HOLDER_MAX_LOSS_PPM,
    },
    peer::{PartAuth, PartCheck, PULL_WINDOW, SLOW_X},
    profile::{
        Coding, Profile, W2_MAX_COINBASE_BYTES, W2_MAX_COMMITMENT_PATH_DEPTH, W2_MAX_HEADER_BYTES,
    },
    slices::{Fragment, Layout, LocalBody, SliceAsk, SliceUse, MAX_MASK_BYTES, SLICE_OVERHEAD},
    split::{HintMode, HintRun, PieceFrame, Stored},
    tree::{encoding_id, PartTree, TreeUse, VerifiedPart},
    unknown_parent::UnknownParentVerdict,
    wire::{Bpv1Message, WantBitmap, PROPAGATION_DEPTH},
};

#[cfg(any(test, feature = "p2p-fuzz"))]
mod fuzz;
#[cfg(any(test, feature = "p2p-fuzz"))]
mod invariants;
#[cfg(test)]
mod relay_tests;

#[cfg(any(test, feature = "p2p-fuzz"))]
pub use fuzz::{replay_bpv1_block_bytes, BlockReplaySummary};

/// The stall interval before the first repair round: `SLOW_X` × one part's
/// estimated arrival through the median path, at least [`STALL_BASE_FLOOR`]
/// (decision-22). Round `r` waits this × `2^r` after the previous one;
/// rounds repeat until the deadline (decision-17).
pub fn stall_base(paths: &PeerPaths, coding: &Coding) -> Duration {
    arrival_duration(
        paths.median_rtt(),
        u64::from(coding.part_bytes),
        paths.median_rate(PathDirection::Pull),
    )
    .max(Duration::from_millis(1))
    .saturating_mul(SLOW_X)
    .max(STALL_BASE_FLOOR)
}

/// The shortest stall interval before the first repair round. Part proofs
/// wait for the blocking pool and holder pushes arrive in bursts, so on a
/// near link a shorter first round releases the body claim and pulls parts
/// that are still in flight or in proof.
pub const STALL_BASE_FLOOR: Duration = Duration::from_millis(250);

/// The extra grace a holder's push gets past twice the holder's RTT before it
/// turns late. A holder writes each pushed part to every node in its push
/// group, so its last copy leaves well after its first.
pub const HOLDER_PUSH_LATE_GRACE: Duration = Duration::from_millis(150);

/// The longest `nearby_backup_pull_rtt_ms`, and the RTT above which a
/// pending push counts as distant. A nearby rescue takes over only a distant
/// push, so no nearby peer ever preempts another nearby peer's push.
pub const MAX_NEARBY_BACKUP_PULL_RTT: Duration = Duration::from_millis(50);

/// A stripe in its tail needs at most this many more parts. There, the
/// nearby rescue may pull a source part whose distant push is still pending.
pub const NEARBY_RESCUE_TAIL_PARTS: u32 = 4;

/// Monotonic reconstruction deadline from admission (`W2` baseline, `bpv1-57`).
/// It is the only recovery bound (decision-17).
pub const RECONSTRUCTION_DEADLINE: Duration = Duration::from_secs(15);

/// Monotonic verification deadline from a block's first verifier submission
/// (`bpv1-82`).
///
/// The body claim lasts until this deadline while the block verifies
/// (`bpv1-44`). Past it, the block falls back to block sync and frees its slot.
/// It matches the verifier's 2-minute wait for another delivery's pending
/// commit, and the node's verifier adapter cancels its router call at the same
/// bound.
pub const VERIFY_DEADLINE: Duration = Duration::from_secs(120);

/// The fixed part of how long native block sync waits for BPv1's
/// `HeaderMeta` after it learns a header in BPv1's window. The grace is
/// `2 × median RTT + META_GRACE_FLOOR`, at most [`META_GRACE_MAX`]: one round
/// trip for the header to reach this node and one for the metadata, plus local
/// scheduling.
pub const META_GRACE_FLOOR: Duration = Duration::from_millis(250);

/// The longest metadata grace. A peer can delay its packets to raise its
/// measured RTT, but never lower it, so the grace needs a ceiling. Two
/// 375 ms round trips plus [`META_GRACE_FLOOR`] reach it.
pub const META_GRACE_MAX: Duration = Duration::from_secs(1);

/// Maximum metadata entries in header admission or the commitment check.
/// Pending metadata never counts here (`bpv1-75`).
pub const MAX_ADMITTING_META_COUNT: usize = 64;

/// Maximum bytes held in metadata in header admission or the commitment check.
pub const MAX_ADMITTING_META_BYTES: usize = if super::compact::MAX_BYTES > 65536 {
    10 << 20
} else {
    8 << 20
};

/// Maximum metadata entries waiting on missing parents (`bpv1-11`).
pub const MAX_PENDING_META_COUNT: usize = 64;

/// Maximum bytes held in metadata waiting on missing parents (`bpv1-11`).
pub const MAX_PENDING_META_BYTES: usize = if super::compact::MAX_BYTES > 65536 {
    10 << 20
} else {
    8 << 20
};

/// Maximum metadata entries one peer keeps waiting on missing parents
/// (`bpv1-11`). Header sync normally delivers a parent before its child's
/// metadata arrives, so an honest peer rarely has more than one waiting; a
/// block whose metadata does not fit arrives through block sync instead.
pub const MAX_PENDING_META_PER_PEER: usize = 4;

// decision-23: each metadata budget holds at least four maximum `HeaderMeta`
// envelopes, whose coinbase may reach `MAX_BLOCK_BYTES`.
const _: () = assert!(MAX_ADMITTING_META_BYTES >= 4 * MetaEnvelope::MAX_ESTIMATED_BYTES);
const _: () = assert!(MAX_PENDING_META_BYTES >= 4 * MetaEnvelope::MAX_ESTIMATED_BYTES);

/// Maximum age of an unresolved pending metadata entry (`bpv1-11`).
pub const PENDING_META_AGE: Duration = Duration::from_secs(15);

/// Default maximum number of concurrently active collecting/decoding blocks.
pub const DEFAULT_MAX_CONCURRENT_BLOCKS: usize = 4;

/// Default budget for peer part bytes charged before proof: every coded part
/// of [`DEFAULT_MAX_CONCURRENT_BLOCKS`] largest W2 blocks, and at least 32 MiB.
///
/// A completed block keeps its parts until it leaves its slot, so a smaller
/// budget refuses the newest block's parts as `LocalCapacity` once the older
/// blocks fill it. The budget therefore follows the profile's block bound.
pub const DEFAULT_PART_BUFFER_BYTES: u64 = {
    let floor = 32 * 1024 * 1024;
    // Widening `usize` and `u32` to `u64` is lossless.
    let largest_blocks = DEFAULT_MAX_CONCURRENT_BLOCKS as u64
        * Profile::W2.max_total_parts() as u64
        * Profile::W2.s_max as u64;
    if largest_blocks > floor {
        largest_blocks
    } else {
        floor
    }
};

/// Unique monotonic work identity carried across async port/worker boundaries (`bpv1-63`).
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct WorkId(pub u64);

/// Configuration knobs for [`BlockTable`].
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct BlockConfig {
    /// Active BPv1 coding profile (`Profile::W2` or `Profile::TINY`).
    pub profile: Profile,
    /// Maximum concurrently active (non-retired) blocks admitted for collection.
    pub max_concurrent_blocks: usize,
    /// Budget for peer part bytes charged before proof, in flight or retained
    /// (`bpv1-52`).
    pub part_buffer_bytes: u64,
    /// Main's advertisement pacing for unflagged `Have`s (decision-26).
    pub have_pacing: HavePacing,
    /// Experimental: peers at most this RTT away are nearby, and serve the
    /// nearby rescue. Zero turns the rescue off.
    pub nearby_backup_pull_rtt: Duration,
    /// Experimental: whether a part that arrived under a `Want` frees its
    /// peer's room before its proof finishes. The pull cap's floor stays at
    /// 2 parts either way.
    pub pipeline_pulls: bool,
    /// The service's concurrent part-proof limit. Unverified parts at four
    /// times this mark a proof backlog, which ends pipelined room release.
    pub verify_concurrency: usize,
    /// Path loss above which a peer is degraded, in parts per million.
    pub holder_max_loss_ppm: u32,
    /// Experimental: when the table works on the pieces of a split
    /// announcement.
    pub hint_mode: HintMode,
    /// Whether one supplier takes at most half of a stripe's pulls while another
    /// is on time.
    pub two_suppliers: bool,
    /// Whether this node subscribes to parts that no known peer holds.
    pub late_suppliers: bool,
    /// What this node does with a block's checked part tree.
    pub tree_use: TreeUse,
    /// When this node pulls slices of a part.
    pub slices: SliceUse,
    /// Whether it pulls slices from the proposer whatever the block lacks.
    pub slice_proposer: bool,
    /// Whether it asks a peer once for slices of a part that no known peer
    /// holds.
    pub pool_slices: bool,
}

impl BlockConfig {
    /// Returns defaults for `profile`.
    pub fn for_profile(profile: Profile) -> Self {
        Self {
            profile,
            max_concurrent_blocks: DEFAULT_MAX_CONCURRENT_BLOCKS,
            part_buffer_bytes: DEFAULT_PART_BUFFER_BYTES,
            have_pacing: HavePacing::default(),
            nearby_backup_pull_rtt: Duration::ZERO,
            pipeline_pulls: false,
            verify_concurrency: DEFAULT_VERIFY_CONCURRENCY,
            holder_max_loss_ppm: DEFAULT_HOLDER_MAX_LOSS_PPM,
            hint_mode: HintMode::default(),
            two_suppliers: false,
            late_suppliers: false,
            tree_use: TreeUse::default(),
            slices: SliceUse::default(),
            slice_proposer: false,
            pool_slices: false,
        }
    }
}

/// What a part's proof check needs from its admitted block, as
/// [`BlockTable::charge_part`] returns it.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct PartProofKey {
    /// The block's admitted coding.
    pub coding: Coding,
    /// The block's admitted `part_root`.
    pub part_root: [u8; 32],
    /// `encoding_id(coding)`, which the table computes once per block.
    pub enc_id: [u8; 32],
}

/// Why [`BlockTable::charge_part`] refused a part before proof. The IO shell
/// drops the part without faulting the peer.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum PartRefusal {
    /// The block is unknown or retired.
    NotAdmitted,
    /// The part buffer budget is full (`LocalCapacity`).
    LocalCapacity,
}

/// Terminal ladder outcome of a block this node collected (`zakura.p2p.bpv1.ladder.outcome`).
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum BlockOutcome {
    /// Committed without a repair round.
    Normal,
    /// Committed after at least one repair round.
    Repair,
    /// Handed to block-sync fallback.
    Fallback,
}

/// Lifecycle phase of an admitted block.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum BlockPhase {
    /// Collecting parts across stripes.
    Collecting,
    /// Assembled block handed to the consensus verifier.
    Verifying,
    /// Committed / completed.
    Done,
    /// Handed off to native block sync fallback (`bpv1-41`, `bpv1-43`, `bpv1-57`).
    Fallback,
    /// Retired; buffers released (`bpv1-46`).
    Retired,
}

/// Why a block entered fallback.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum FallbackReason {
    /// Monotonic reconstruction deadline elapsed.
    Deadline,
    /// Stripe re-encode check did not match committed `stripe_root` (`bpv1-41`).
    ReencodeFailed,
    /// Assembled block's tx or auth-data root differed from header (`bpv1-43`).
    RootMismatch,
    /// Local decoded-block pool capacity or retryable verifier backpressure.
    LocalCapacity,
    /// The verification deadline elapsed before a verdict (`bpv1-82`).
    VerifyDeadline,
}

/// How a received part was requested (`part.received{source}`).
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum PartSource {
    /// A proposer seed flagged for relay: a pushed seed (decision-24).
    Seed,
    /// A proposer seed flagged for push only: loss cover or a direct copy
    /// (decision-19).
    Direct,
    /// A holder's push under a push slot (decision-24).
    Push,
    /// A `Want` while the block's ladder is `Normal`.
    Pull,
    /// A `Want` after the block entered repair.
    Repair,
}

/// Result of `HeaderAdmission::admit`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum HeaderAdmissionResult {
    /// Exact header admitted into headerchain at `height`.
    Admitted {
        /// Consensus height of the admitted header.
        height: u32,
        /// Hash of the header's parent.
        parent_hash: block::Hash,
    },
    /// Parent header is not yet in headerchain.
    MissingParent {
        /// Hash of the missing parent header.
        parent_hash: block::Hash,
    },
    /// Header is invalid by consensus/headerchain rules (`close-3`).
    PeerInvalid,
    /// Local storage/service error; never faults peer.
    LocalError,
}

/// Verdict returned by `BlockVerifier::submit`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum VerifierVerdict {
    /// Block committed as valid.
    Valid,
    /// Body transaction or auth-data root differs from header (`decision-8`, `bpv1-43`).
    RootMismatch,
    /// Local decoded-block pool capacity or retryable verifier backpressure.
    LocalCapacity,
    /// Consensus-invalid with matching roots (`bpv1-45`).
    Invalid,
    /// Another path already delivered the block.
    Duplicate,
}

/// Reason a body claim is released to `BlockFallback`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum ClaimRelease {
    /// Block committed (or duplicate).
    Committed,
    /// Handed off to native block sync fallback.
    Fallback,
    /// The first repair round lets native block sync race (decision-22).
    Repair,
    /// Retired / consensus-invalid / evicted.
    Retired,
    /// Every copy of the metadata failed its commitment check.
    FailedCommitment,
    /// The table keeps the metadata waiting for a parent that headerchain
    /// lacks, and its retry claims the body again.
    Parked,
}

/// Decoded `HeaderMeta` envelope presented to [`BlockTable`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MetaEnvelope {
    /// Block consensus hash.
    pub block_id: block::Hash,
    /// Serialized full header bytes.
    pub header_bytes: Vec<u8>,
    /// Coinbase transaction + commitment proofs.
    pub binding: CoinbaseBinding,
    /// Shared compact extension for reconstruction and relay.
    pub compact: Option<super::compact::Compact>,
    /// Commits to the compact extension's pieces. A peer's announcement
    /// carries it instead of `compact`, which the table fills in once every
    /// piece is here.
    pub manifest: Option<super::split::Manifest>,
    /// Validated body coding parameters.
    pub coding: Coding,
    /// Committed Merkle root of all coded parts.
    pub part_root: [u8; 32],
    /// Proposer's transport identity.
    pub proposer_node: NodeId,
}

impl MetaEnvelope {
    /// Fixed charge for the envelope's small fields.
    const FIXED_BYTES: usize = 160;

    /// The largest [`Self::estimated_bytes`] a decoded `HeaderMeta` yields.
    pub const MAX_ESTIMATED_BYTES: usize = W2_MAX_HEADER_BYTES
        + W2_MAX_COINBASE_BYTES
        + 2 * W2_MAX_COMMITMENT_PATH_DEPTH * 32
        + Self::FIXED_BYTES
        + super::compact::MAX_BYTES;

    /// Approximate memory charge of this envelope against the pending-meta budget.
    pub fn estimated_bytes(&self) -> usize {
        self.header_bytes.len()
            + self.binding.coinbase.len()
            + (self.binding.txid_siblings.len() + self.binding.auth_siblings.len()) * 32
            + Self::FIXED_BYTES
            + self.compact.as_ref().map_or(0, |data| data.0.len())
            + self
                .manifest
                .as_ref()
                .map_or(0, |manifest| manifest.encoded_len())
    }

    /// Whether the proposer committed to hints, which may still be on the way.
    pub(super) fn is_compact(&self) -> bool {
        self.compact.is_some() || self.manifest.is_some()
    }

    /// The `HeaderMeta` or `HeaderAnnounce` to forward. It is the same on
    /// every connection.
    pub fn header_meta(&self) -> Box<Bpv1Message> {
        if let Some(manifest) = &self.manifest {
            return Box::new(Bpv1Message::HeaderAnnounce {
                header: self.header_bytes.clone(),
                binding: self.binding.clone(),
                coding: self.coding,
                part_root: self.part_root,
                proposer_node: self.proposer_node,
                manifest: manifest.clone(),
            });
        }
        Box::new(Bpv1Message::HeaderMeta {
            header: self.header_bytes.clone(),
            binding: self.binding.clone(),
            compact: self.compact.clone(),
            coding: self.coding,
            part_root: self.part_root,
            proposer_node: self.proposer_node,
        })
    }
}

// An announcement's envelope gains its hints later. Its shorter coinbase leaves
// room for the manifest, so the bound on a `HeaderMeta` covers both.
const _: () = assert!(
    super::wire::MAX_ANNOUNCE_COINBASE_BYTES + super::split::MAX_MANIFEST_BYTES
        <= W2_MAX_COINBASE_BYTES
);

/// An admitted block descriptor that every live `PeerState` learns.
#[derive(Clone, Debug)]
pub struct AdmittedBlock {
    /// Block hash.
    pub block_id: block::Hash,
    /// Block coding layout.
    pub coding: Coding,
    /// Proposer node identity.
    pub proposer_node: NodeId,
    /// Wire `HeaderMeta` to send to peers that did not send it.
    pub header_meta: Box<Bpv1Message>,
    /// Whether this node is the proposer.
    pub as_proposer: bool,
    /// Peers that get the block's `HeaderMeta` and hear of each verified part
    /// at once (decision-26).
    pub have_group: Vec<NodeId>,
    /// When every other peer may get the `HeaderMeta` and hear of parts:
    /// admission plus the advertisement delay. `None` for this node's own
    /// block: its `HeaderMeta` goes to every peer at once, and its parts are
    /// never announced (decision-20).
    pub have_deadline: Option<Instant>,
}

/// Why a peer's pull claims are released (`BlockInput::ReleaseClaims`).
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum ReleaseReason {
    /// `WantLate`: the peer may still deliver. Each slot is released this way
    /// at most once per block (`bpv1-64`). The peer counts as tried.
    Late,
    /// The peer failed the slot: `WantEnd` arrived without it, the `Want`
    /// deadline passed, or the peer already owes it on a live `Want`. The peer
    /// counts as tried.
    Failed,
    /// The remote session no longer serves any stripe of this block.
    Retired,
    /// A local refusal (parked, window full, no session took the grant).
    /// The peer never failed the slot, so it stays eligible.
    Refused,
}

/// Snapshot of one peer's pull capacity supplied to the pull planner.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct PullPeerState {
    /// Remote peer identity.
    pub peer: NodeId,
    /// Generation of the session this snapshot describes. A grant planned
    /// from it goes to that session only, and its claims belong to it.
    pub session_gen: u64,
    /// Bytes this peer currently owes from live `Want`s (including late ones).
    pub ahead_bytes: u64,
    /// Whether this peer is open, unparked, and below `MAX_WANTS_INFLIGHT`.
    pub can_pull: bool,
    /// Whether its session can ask for slices (stream version 4).
    pub split: bool,
    /// Remaining per-peer pull window slots available.
    pub window_remaining: u32,
}

/// Synchronous input to [`BlockTable::step`].
#[derive(Clone, Debug)]
pub enum BlockInput {
    /// The verified chain tip moved (`bpv1-7`, `bpv1-46`, `bpv1-76`).
    TipHeight {
        /// Height of the new verified tip.
        height: u32,
        /// Hash of the new verified tip.
        hash: block::Hash,
    },
    /// Headerchain's best header moved to `hash`, waking pending metadata
    /// (`bpv1-11`): the entries whose parent is `hash`, and the entry for
    /// `hash` itself, which header sync admitted along with its skipped parent.
    ParentAdmitted {
        /// Hash of the new best header.
        hash: block::Hash,
        /// Height of the new best header.
        height: u32,
    },
    /// Validated-layout `HeaderMeta` received from a peer (`bpv1-1`, `bpv1-3`, `bpv1-7`).
    MetaReceived {
        /// Decoded metadata envelope.
        envelope: Box<MetaEnvelope>,
        /// Peer that sent this metadata.
        from_peer: NodeId,
        /// Session generation of `from_peer`.
        session_gen: u64,
    },
    /// Completion of `HeaderAdmission::admit` (`bpv1-1`, `bpv1-63`).
    HeaderAdmitted {
        /// Work identity returned by `AdmitHeader`.
        work_id: WorkId,
        /// Admission outcome.
        result: HeaderAdmissionResult,
    },
    /// Completion of the checks on metadata whose parent header is unknown
    /// ([`super::unknown_parent`]).
    UnknownParentChecked {
        /// Work identity returned by `CheckUnknownParent`.
        work_id: WorkId,
        /// The checks' outcome.
        verdict: UnknownParentVerdict,
    },
    /// Completion of coinbase commitment verification (`bpv1-2`, `bpv1-6`, `bpv1-63`).
    CommitmentChecked {
        /// Work identity returned by `VerifyCommitment`.
        work_id: WorkId,
        /// Whether the commitment verified cleanly.
        ok: bool,
        /// The tree that the check built from the metadata's hints.
        tree: Option<Arc<PartTree>>,
        /// Live peers, among which admission picks the `Have` initial group
        /// (decision-26).
        peers: Vec<NodeId>,
        /// Seed for the group's random slots, drawn by the IO shell.
        rng_seed: u64,
    },
    /// Local proposer solved a block: admit directly as `Done` with all parts held (`bpv1-9`).
    BlockAdmittedLocal {
        /// Block height.
        height: u32,
        /// Metadata envelope for the solved block.
        envelope: Box<MetaEnvelope>,
        /// All `stripes * n` verified parts.
        parts: Vec<VerifiedPart>,
    },
    /// `peer` flagged `indices` for push (decision-24). They count as pending
    /// claims held by the flagging session until they arrive, turn late
    /// (bpv1-64), or that session ends.
    PushFlagged {
        /// The pushing peer.
        peer: NodeId,
        /// Generation of the session that carries the pushes.
        session_gen: u64,
        /// Target block.
        block_id: block::Hash,
        /// Flagged wire indices.
        indices: Vec<u32>,
        /// Whether the proposer flagged them for relay: this node's pushed
        /// seeds, which it pushes onward once it holds them (decision-24).
        relay: bool,
        /// Whether the flagging session was still the peer's registered
        /// session when it sent the flag. A replaced or removed session can
        /// no longer deliver, so its flag expects no part (bpv1-89).
        live: bool,
    },
    /// Path estimate updates from `PathSource` (`decision-12`, `bpv1-40`,
    /// `bpv1-65`): one per live peer connection of a path poll. The table
    /// recomputes its medians once per batch.
    PathsObservedBatch {
        /// Live peer connections and their measured path estimates.
        estimates: Vec<(NodeId, PathEstimate)>,
    },
    /// A delivery-rate sample from `peer`'s answer to one `Want` (decision-21).
    RateSample {
        /// Serving peer.
        peer: NodeId,
        /// The sample's times and bytes.
        sample: RateSample,
    },
    /// One session ended, whether or not a newer session replaced it. The
    /// table forgets it as a sender of metadata still in admission: no
    /// answer can reach it.
    MetaSessionEnded {
        /// The peer of the session.
        peer: NodeId,
        /// The session's generation.
        session_gen: u64,
    },
    /// Peer session ended: release its pull claims and pending pushes
    /// (`bpv1-62`). Without a later live session of `peer`, also drop the
    /// peer's path entry (`bpv1-65`), announcements, and `BlockDone`.
    SessionEnded {
        /// Disconnected peer.
        peer: NodeId,
        /// Generation of the ended session. Only its claims and pending
        /// pushes are released; another session's stay.
        session_gen: u64,
        /// Every live session's pull capacity, read when the table takes
        /// this input. An entry for another session of `peer` means the
        /// peer reconnected, so its node facts stay (bpv1-89).
        peer_states: Vec<PullPeerState>,
    },
    /// `peer` sent `BlockDone` for `block_id`, so it holds every part. Only
    /// repair rounds ask it for parts it did not announce (decision-20).
    PeerBlockDone {
        /// Announcing peer.
        peer: NodeId,
        /// Target block.
        block_id: block::Hash,
        /// Snapshot of all live peers' pull capacities.
        peer_states: Vec<PullPeerState>,
    },
    /// A session's `Interest` message, or its refusal to send this node's.
    Interest {
        /// The session's peer and generation.
        session: (NodeId, u64),
        /// What the peer says.
        interest: Interest,
        /// Snapshot of all live peers' pull capacities.
        peer_states: Vec<PullPeerState>,
    },
    /// Peer announced holding `indices` of `block_id` with `Have`.
    PeerAnnounced {
        /// Announcing peer.
        peer: NodeId,
        /// Target block.
        block_id: block::Hash,
        /// Part indices announced by `peer`.
        indices: Vec<u32>,
        /// Snapshot of all live peers' pull capacities.
        peer_states: Vec<PullPeerState>,
    },
    /// Explicit pull-planning pass for `(block_id, stripe)` (e.g., after `WantEnd` or part arrival).
    PlanPulls {
        /// The peer whose `Want` ended. The room it freed also plans every
        /// stripe that waits for it.
        peer: NodeId,
        /// Target block.
        block_id: block::Hash,
        /// Target stripe.
        stripe: u32,
        /// Snapshot of live peers' pull capacities.
        peer_states: Vec<PullPeerState>,
    },
    /// Release pull claims held by one session of `peer`.
    ReleaseClaims {
        /// Peer whose claims are being released.
        peer: NodeId,
        /// Generation of the session that holds the claims. A claim that
        /// another session of `peer` holds stays (bpv1-63).
        session_gen: u64,
        /// Target block.
        block_id: block::Hash,
        /// Target stripe.
        stripe: u32,
        /// Stripe-relative slots to release.
        slots: Vec<u32>,
        /// Why the claims are released; decides whether `peer` counts as tried.
        reason: ReleaseReason,
        /// Snapshot of live peers' pull capacities for immediate re-plan.
        peer_states: Vec<PullPeerState>,
    },
    /// A session checked a metadata piece against [`BlockTable::wants_hints`].
    HintsVerified {
        /// Block hash.
        block_id: block::Hash,
        /// The piece, in the frame that relays it.
        frame: PieceFrame,
    },
    /// Answers [`BlockOutput::HintsRefused`].
    HintsRefused {
        /// Block hash.
        block_id: block::Hash,
        /// Live pull capacity, for stripes that waited for the hints.
        peer_states: Vec<PullPeerState>,
    },
    /// Result of checking the joined leaf table against the admitted root.
    HintsChecked {
        /// Block hash.
        block_id: block::Hash,
        /// Identifies the admission that requested this check.
        work_id: WorkId,
        /// The table's part tree, if its root is the admitted part root.
        tree: Option<Arc<PartTree>>,
        /// Live pull capacity after the check.
        peer_states: Vec<PullPeerState>,
    },
    /// The answer to [`BlockOutput::LookupHints`].
    HintsLookedUp {
        /// Block hash.
        block_id: block::Hash,
        /// What the pool holds of one piece.
        hits: Arc<PieceHits>,
        /// Live pull capacity, for the stripes with gaps.
        peer_states: Vec<PullPeerState>,
    },
    /// A compact worker found a block's transactions in the pool. The worker
    /// still rebuilds the parts and sends [`Self::CompactDone`].
    PoolBodyFound {
        /// Admission that dispatched the compact job.
        work_id: WorkId,
        /// What the pool holds of the body.
        body: PoolBody,
        /// Live pull capacity for the parts that the pool can't rebuild.
        peer_states: Vec<PullPeerState>,
    },
    /// A compact worker finished or skipped one snapshot.
    CompactDone {
        /// Admission that dispatched this job.
        work_id: WorkId,
        /// Source parts with ordinary inclusion proofs.
        parts: Vec<VerifiedPart>,
        /// Live pull capacity for replanning affected stripes.
        peer_states: Vec<PullPeerState>,
    },
    /// A peer's slices did not make their part.
    PartUnjoined {
        /// The peer that sent them.
        peer: NodeId,
        /// Its session.
        session_gen: u64,
        /// Target block.
        block_id: block::Hash,
        /// Wire part index.
        index: u32,
        /// The slices, if they only left gaps.
        fragment: Option<Fragment>,
        /// Live pull capacity to plan the rest.
        peer_states: Vec<PullPeerState>,
    },
    /// Verified part delivered by a peer (`bpv1-22`, `bpv1-23`, `decision-10`).
    ///
    /// The part's bytes must already be charged by [`BlockTable::charge_part`]
    /// for `(index, from_peer, session_gen)`; an uncharged part is not stored.
    /// Storing the part keeps the charge; a duplicate or stale part releases
    /// it.
    InsertPart {
        /// Target block.
        block_id: block::Hash,
        /// Proof-verified part.
        part: VerifiedPart,
        /// Peer that supplied the part.
        from_peer: NodeId,
        /// Generation of the session that accepted the part.
        session_gen: u64,
        /// How the session authorized the part.
        auth: PartAuth,
        /// Snapshot of live peers' pull capacities (used if a stripe still needs parts).
        peer_states: Vec<PullPeerState>,
    },
    /// A part charged by [`BlockTable::charge_part`] will not be inserted: its
    /// proof failed, or its session ended first. Release its charge.
    ReleasePartCharge {
        /// Target block.
        block_id: block::Hash,
        /// Wire part index.
        index: u32,
        /// Peer that sent the part.
        from_peer: NodeId,
        /// Generation of the session that accepted the part.
        session_gen: u64,
        /// Current pull-capable peer states, to plan the reopened slot.
        peer_states: Vec<PullPeerState>,
    },
    /// Completion of a stripe decode or re-encode check (`bpv1-41`, `bpv1-63`).
    StripeJobDone {
        /// Work identity from `StartStripeJob`.
        work_id: WorkId,
        /// Target block.
        block_id: block::Hash,
        /// Target stripe.
        stripe: u32,
        /// `Ok(all_n_parts)` on root match, `Err(())` on re-encode failure.
        result: Result<Vec<VerifiedPart>, ()>,
    },
    /// Canonical block assembly succeeded in IO before verifier submission.
    BlockAssembled {
        /// Work identity from `SubmitVerifier`.
        work_id: WorkId,
        /// Target block.
        block_id: block::Hash,
    },
    /// Verdict from `BlockVerifier::submit` (`bpv1-43`, `bpv1-45`, `bpv1-63`).
    VerifierVerdict {
        /// Work identity from `SubmitVerifier`.
        work_id: WorkId,
        /// Target block.
        block_id: block::Hash,
        /// Consensus verdict.
        verdict: VerifierVerdict,
    },
    /// Native block sync committed this block; ends it if it is collecting or
    /// in fallback (`bpv1-57`).
    FallbackDone {
        /// Committed block.
        block_id: block::Hash,
    },
    /// The local commit of a block this node proposed failed after BPv1
    /// published it; retires the block so it is no longer served (`bpv1-45`).
    ProposedCommitFailed {
        /// The proposed block.
        block_id: block::Hash,
    },
    /// Periodic / timer tick: ages pending metadata, advances stall/repair ladder, enforces deadlines.
    Tick {
        /// Snapshot of live peers' pull capacities for repair pulls.
        peer_states: Vec<PullPeerState>,
    },
}

impl BlockInput {
    /// The live sessions' pull capacities that a session's input plans
    /// with, or `None` for an input that plans nothing or that the driver
    /// builds itself (`SessionEnded`, `Tick`). The driver replaces them with
    /// the capacities it reads when it takes the input.
    pub(crate) fn peer_states_mut(&mut self) -> Option<(NodeId, &mut Vec<PullPeerState>)> {
        match self {
            Self::Interest {
                session: (peer, _),
                peer_states,
                ..
            }
            | Self::PeerBlockDone {
                peer, peer_states, ..
            }
            | Self::PeerAnnounced {
                peer, peer_states, ..
            }
            | Self::PlanPulls {
                peer, peer_states, ..
            }
            | Self::ReleaseClaims {
                peer, peer_states, ..
            }
            | Self::PartUnjoined {
                peer, peer_states, ..
            }
            | Self::ReleasePartCharge {
                from_peer: peer,
                peer_states,
                ..
            }
            | Self::InsertPart {
                from_peer: peer,
                peer_states,
                ..
            } => Some((*peer, peer_states)),
            _ => None,
        }
    }
}

/// Effect emitted by [`BlockTable::step`] for IO to execute.
#[derive(Clone, Debug)]
pub enum BlockOutput {
    /// Submit exact header to `HeaderAdmission`.
    AdmitHeader {
        /// Work identity for coalescing & staleness filtering.
        work_id: WorkId,
        /// Block hash.
        block_id: block::Hash,
        /// Serialized header bytes.
        header_bytes: Vec<u8>,
        /// Peer that sent `HeaderMeta`.
        from_peer: NodeId,
        /// Session generation of `from_peer`.
        session_gen: u64,
    },
    /// Check the binding, height, target, and proof of work of metadata whose
    /// parent header is unknown, off the driver ([`super::unknown_parent`]).
    CheckUnknownParent {
        /// Work identity.
        work_id: WorkId,
        /// Block hash.
        block_id: block::Hash,
        /// Metadata envelope to check.
        envelope: Box<MetaEnvelope>,
        /// `top` when the check starts. The block's height must lie above it.
        top: u32,
    },
    /// Verify the coinbase commitment for an admitted header on a worker (`bpv1-2`).
    VerifyCommitment {
        /// Work identity.
        work_id: WorkId,
        /// Block hash.
        block_id: block::Hash,
        /// Admitted height from `HeaderAdmission`.
        height: u32,
        /// Metadata envelope to verify.
        envelope: Box<MetaEnvelope>,
    },
    /// Close the offending peer session with a cited close row (`bpv1-61`).
    ClosePeer {
        /// Offending peer.
        peer: NodeId,
        /// Session generation that sent the bad message.
        session_gen: u64,
        /// Cited close row (3 or 4).
        row: Bpv1CloseRow,
    },
    /// Claim body ownership in `BlockFallback` so native block sync skips it.
    ClaimBody {
        /// Claimed block hash.
        block_id: block::Hash,
        /// Monotonic expiry deadline.
        deadline: Instant,
    },
    /// Move BPv1's live body claim to the later `deadline` (`bpv1-44`). An
    /// expired or released claim stays gone, because block sync may already
    /// own the body.
    ExtendBodyClaim {
        /// Claimed block hash.
        block_id: block::Hash,
        /// Monotonic expiry deadline.
        deadline: Instant,
    },
    /// Release body claim in `BlockFallback`.
    ReleaseBodyClaim {
        /// Block hash.
        block_id: block::Hash,
        /// Why the claim is released.
        reason: ClaimRelease,
    },
    /// Publish an admitted block to every live `PeerState`.
    PublishAdmitted {
        /// The admitted block descriptor.
        admitted: AdmittedBlock,
    },
    /// Grant an arrival-ordered pull to one `PeerState` session of `peer`.
    GrantPull {
        /// Chosen pull server.
        peer: NodeId,
        /// Generation of the session that the plan read, which owns the
        /// grant's claims. No other session of `peer` takes the grant.
        session_gen: u64,
        /// Block hash.
        block_id: block::Hash,
        /// Target stripe.
        stripe: u32,
        /// Stripe-relative bitmap of parts to request.
        requested: WantBitmap,
        /// Arrival estimate for the last requested part (arms `WantLate`).
        arrival: Arrival,
        /// How the parts come.
        check: PartCheck,
    },
    /// Offer a snapshot of verified parts to one nearby session.
    OfferParts {
        /// Recipient of the offer.
        peer: NodeId,
        /// Block hash.
        block_id: block::Hash,
        /// Servable wire indices.
        indices: Vec<u32>,
    },
    /// Ask one session to push an assigned verified part in the private relay trial.
    ForwardPart {
        /// Destination of the push.
        peer: NodeId,
        /// Block hash.
        block_id: block::Hash,
        /// Wire part index.
        index: u32,
    },
    /// Notify peer routines that `indices` of `block_id` are verified and servable (`opt-5`).
    PartReady {
        /// Block hash.
        block_id: block::Hash,
        /// Newly servable wire indices.
        indices: Vec<u32>,
        /// Whether `indices` are this node's pushed seeds, which routines
        /// push onward from whichever source delivered them (decision-24,
        /// bpv1-71).
        push: bool,
    },
    /// Notify peer routines that this node holds `k` parts of `stripe` (`StripeDone`).
    NotifyStripeDone {
        /// Block hash.
        block_id: block::Hash,
        /// Completed stripe.
        stripe: u32,
    },
    /// Notify peer routines that this node assembled `block_id` (`BlockDone`).
    NotifyBlockDone {
        /// Block hash.
        block_id: block::Hash,
    },
    /// Tell every peer to push nothing more of `block_id`, because the pool holds all of its
    /// transactions (`NoPush`).
    NotifyNoPush {
        /// Block hash.
        block_id: block::Hash,
    },
    /// Check the joined leaf table outside the block table lock.
    CheckHints {
        /// Block hash.
        block_id: block::Hash,
        /// Return this ID in [`BlockInput::HintsChecked`].
        work_id: WorkId,
        /// Admitted coding layout.
        coding: Coding,
        /// Admitted part root.
        part_root: [u8; 32],
        /// Joined metadata awaiting authentication.
        compact: super::compact::Compact,
    },
    /// The committed pieces do not describe the block. Plan its parts without
    /// them, in [`BlockInput::HintsRefused`].
    HintsRefused {
        /// Block hash.
        block_id: block::Hash,
    },
    /// Send the metadata pieces of `block_id` to every peer that lacks them.
    HintsReady {
        /// Block hash.
        block_id: block::Hash,
        /// Splits `compact` into pieces.
        manifest: super::split::Manifest,
        /// Every hint and part hash of the block.
        compact: super::compact::Compact,
    },
    /// Send `interest` to the session.
    Interest {
        /// The session's peer and generation.
        session: (NodeId, u64),
        /// What to say.
        interest: Interest,
    },
    /// Send one verified metadata piece to every peer that lacks it.
    ForwardHints {
        /// Block hash.
        block_id: block::Hash,
        /// The piece.
        frame: PieceFrame,
    },
    /// Look one verified piece's hints up in the pool, before the block's other
    /// hints are here. A node without a pool never answers.
    LookupHints {
        /// Block hash.
        block_id: block::Hash,
        /// Validated coding parameters.
        coding: Coding,
        /// The hints.
        run: HintRun,
    },
    /// Try one pool snapshot after publishing admission.
    ///
    /// The worker answers with [`BlockInput::PoolBodyFound`] if the pool holds
    /// some of the body, and always with [`BlockInput::CompactDone`] after that.
    StartCompact {
        /// Admission that owns this work.
        work_id: WorkId,
        /// The admitted block.
        block_id: block::Hash,
        /// Admitted layout.
        coding: Coding,
        /// Admitted part root.
        part_root: [u8; 32],
        /// Authenticated hints.
        compact: super::compact::Compact,
        /// Their checked part tree, if this node keeps it.
        tree: Option<Arc<PartTree>>,
        /// What earlier lookups of single pieces found.
        known: Vec<Arc<PieceHits>>,
    },
    /// Submit a block from the pool's transactions, before all parts are here.
    VerifyPoolBody {
        /// Work identity, answered by [`BlockInput::VerifierVerdict`].
        work_id: WorkId,
        /// Block hash.
        block_id: block::Hash,
        /// Serialized header bytes.
        header_bytes: Vec<u8>,
        /// Serialized coinbase bytes.
        coinbase_bytes: Vec<u8>,
        /// Admitted layout.
        coding: Coding,
        /// The transactions that the pool holds.
        body: PoolBody,
        /// The payloads of `body.missing_parts`, which carry the others.
        parts: Vec<Arc<[u8]>>,
    },
    /// Decode a stripe or re-check its encoding on a worker (`bpv1-41`, `decision-10`).
    ///
    /// Both kinds run the same decode and re-encode check; `Check` is the
    /// low-priority pass after the all-systematic fast path.
    StartStripeJob {
        /// Each admission sets the same reconstruction budget. The gate can
        /// compare these local deadlines without taking the block table lock.
        deadline: Instant,
        /// Work identity.
        work_id: WorkId,
        /// Decode or check.
        kind: StripeJob,
        /// Block hash.
        block_id: block::Hash,
        /// Target stripe.
        stripe: u32,
        /// Coding tuple.
        coding: Coding,
        /// `encoding_id = T("encoding", coding)`.
        enc_id: [u8; 32],
        /// Length-`n` slot vector containing the `k` held verified parts.
        held: Vec<Option<VerifiedPart>>,
    },
    /// One stripe now holds all `k` verified/decoded source payloads (padding slots
    /// zero-filled) for opt-in incremental streaming assembly and pre-verification.
    StripeSourcesReady {
        /// Target block.
        block_id: block::Hash,
        /// Completed stripe index.
        stripe: u32,
        /// All `k` padded source payloads in slot order.
        sources: Vec<Arc<[u8]>>,
    },
    /// Assemble the canonical block from all stripes' `k` source parts and submit to `BlockVerifier` (`bpv1-42`, `bpv1-44`).
    SubmitVerifier {
        /// Work identity.
        work_id: WorkId,
        /// Block hash.
        block_id: block::Hash,
        /// Serialized header bytes.
        header_bytes: Vec<u8>,
        /// Serialized coinbase bytes.
        coinbase_bytes: Vec<u8>,
        /// Coding tuple.
        coding: Coding,
        /// Optional transaction boundaries for parsing verified source parts.
        layout: Option<super::compact::Compact>,
        /// Each stripe's `k` padded source payloads in slot order, one entry
        /// per stripe. Padding parts (decision-18) are zeros. An empty body
        /// has no stripes.
        stripe_sources: Vec<Vec<Arc<[u8]>>>,
    },
    /// Publish block retirement to every live `PeerState`.
    PublishRetire {
        /// Retired block hash.
        block_id: block::Hash,
        /// Stripe count (for retired counters).
        stripes: u32,
        /// Parts per stripe (for retired counters).
        n: u32,
    },
    /// Keep this session reading so it can deliver the missing parent header.
    MetaNeedsParent {
        /// Block hash.
        block_id: block::Hash,
        /// Peer that sent the metadata.
        peer: NodeId,
        /// Session generation.
        session_gen: u64,
    },
    /// Notify the peer that delivered a `HeaderMeta` that it was neutrally
    /// rejected/expired (clearing `meta_received_pending`).
    MetaRejected {
        /// Block hash.
        block_id: block::Hash,
        /// Peer that sent the metadata.
        peer: NodeId,
        /// Session generation.
        session_gen: u64,
    },
    /// Evict a long-retired block's per-connection counters once safely below
    /// the propagation window.
    PublishEvictRetired {
        /// Evicted block hash.
        block_id: block::Hash,
    },
    /// Tell every live `PeerState` that `top` rose by `heights`, which paces
    /// its dropped-metadata allowance (bpv1-21).
    PublishTopRaised {
        /// How many heights `top` rose.
        heights: u32,
    },
}

/// Worker job on a stripe that reached `k` parts.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum StripeJob {
    /// Some held parts are parity: decode before the stripe is assemblable.
    Decode,
    /// All `k` source parts are held: the stripe is already assemblable, and
    /// the re-encode check runs at low priority (`decision-10`).
    Check,
}

/// Typed observability event emitted by [`BlockTable::step`].
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum BlockEvent {
    /// Pending metadata aged out and dropped.
    MetaPendingAged {
        /// Block hash.
        block_id: block::Hash,
    },
    /// Pending metadata was dropped, or refused a place, to keep the pending
    /// budget's per-peer and node-wide bounds (`bpv1-11`).
    MetaPendingDropped {
        /// Block hash.
        block_id: block::Hash,
    },
    /// Coinbase commitment checked and valid.
    CommitmentVerified {
        /// Block hash.
        block_id: block::Hash,
    },
    /// Block admitted into active `BlockTable` state.
    BlockAdmitted {
        /// Block hash.
        block_id: block::Hash,
    },
    /// A local proof won a slot without a network delivery.
    CompactInstalled,
    /// Verified part arrived at `BlockTable`.
    PartInserted {
        /// Block hash.
        block_id: block::Hash,
        /// Wire part index.
        index: u32,
        /// True when this was the first copy stored (`bpv1-22`).
        first: bool,
        /// Peer that supplied the part.
        from_peer: NodeId,
        /// How the part was requested (`part.received{source}`).
        source: PartSource,
    },
    /// Stripe reached `k` verified parts.
    StripeReachedK {
        /// Block hash.
        block_id: block::Hash,
        /// Stripe index.
        stripe: u32,
    },
    /// All stripes became assemblable.
    Assembled {
        /// Block hash.
        block_id: block::Hash,
        /// Time since `HeaderMeta` arrived (`assembly.seconds`).
        since_meta: Duration,
    },
    /// The block stored its first peer part (`meta_to_first_part.seconds`,
    /// `first_part_to_verified.seconds`).
    FirstPartStored {
        /// Block hash.
        block_id: block::Hash,
        /// From `HeaderMeta` arrival to the first part's charge, before proof.
        meta_to_first_part: Duration,
        /// From that charge to storing the first verified part.
        first_part_to_stored: Duration,
    },
    /// Terminal ladder outcome, emitted once per collected block.
    Outcome {
        /// Block hash.
        block_id: block::Hash,
        /// How the block ended.
        outcome: BlockOutcome,
    },
    /// A block this node did not propose retired: the IO shell records the
    /// part bytes it uploaded to peers over `body_bytes`
    /// (`upload.bytes_over_body`).
    Uploaded {
        /// Block hash.
        block_id: block::Hash,
        /// The block's `body_bytes`.
        body_bytes: u64,
    },
    /// Assembled block handed to `BlockVerifier`.
    Handoff {
        /// Block hash.
        block_id: block::Hash,
    },
    /// A retryable verdict parked the assembled block until its parent commits
    /// (`bpv1-84`).
    Parked {
        /// Block hash.
        block_id: block::Hash,
    },
    /// Verdict received from `BlockVerifier`.
    Verdict {
        /// Block hash.
        block_id: block::Hash,
        /// The verifier's verdict.
        verdict: VerifierVerdict,
    },
    /// Recovery ladder entered repair round `round`.
    RepairRound {
        /// Block hash.
        block_id: block::Hash,
        /// 1-based repair round number.
        round: u8,
    },
    /// Block transitioned to fallback (`bpv1-57`).
    FallbackStarted {
        /// Block hash.
        block_id: block::Hash,
        /// Reason for fallback.
        reason: FallbackReason,
    },
    /// Block retired and buffers released (`bpv1-46`).
    Retired {
        /// Block hash.
        block_id: block::Hash,
    },
    /// At retirement: how many parts of the block this node received again
    /// after it held them, such as a holder push crossing a direct copy
    /// (`part.duplicates`, decision-19).
    PartDuplicates {
        /// Block hash.
        block_id: block::Hash,
        /// Second copies received.
        count: u32,
    },
    /// A holder's flagged pushes turned late; the late rule released them
    /// (decision-24, bpv1-64).
    PushLate {
        /// The late holder.
        peer: NodeId,
        /// Block hash.
        block_id: block::Hash,
    },
    /// Late pull released a slot claim once (`bpv1-64`).
    PullLate {
        /// Slow peer whose claim was released.
        peer: NodeId,
        /// Block hash.
        block_id: block::Hash,
        /// Stripe index.
        stripe: u32,
        /// Stripe-relative slot released.
        slot: u32,
    },
}

/// The nearby rescue's view of one block for a plan: the
/// nearby peers other than the proposer that sent `BlockDone`. Empty when
/// the rescue is off.
struct NearbyRescue {
    nearby: Duration,
    /// Whether the plan may take a distant push's slot. A proof backlog
    /// outside repair pauses it.
    takes_tail: bool,
    proposer: NodeId,
    /// Nearby `BlockDone` peers, by id.
    done: Vec<NodeId>,
    /// The block's tie-break seed.
    seed: u64,
}

impl NearbyRescue {
    fn new(
        paths: &PeerPaths,
        block: &ActiveBlock,
        nearby: Duration,
        proof_backed_up: bool,
    ) -> Self {
        let proposer = block.meta.proposer_node;
        let mut done: Vec<NodeId> = block
            .done_peers
            .iter()
            .filter(|peer| **peer != proposer && is_nearby(paths, peer, nearby))
            .copied()
            .collect();
        done.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        Self {
            nearby,
            takes_tail: !proof_backed_up,
            proposer,
            done,
            seed: block.tiebreak_seed,
        }
    }

    /// The nearby `BlockDone` peers that a plan may ask for `slot` before
    /// repair: source slots only, and none that announced it.
    fn done_sources<'a>(
        &'a self,
        slot: u32,
        k: u32,
        announcers: &'a HashSet<NodeId>,
    ) -> impl Iterator<Item = &'a NodeId> + 'a {
        self.done
            .iter()
            .filter(move |peer| slot < k && !announcers.contains(*peer))
    }

    // Move the accounting claim only after a nearby advertiser can take it.
    // The distant request and any push keep their original deadlines.
    fn race_last_parity(
        &self,
        now: Instant,
        paths: &PeerPaths,
        st: &mut StripeState,
        coding: &Coding,
        room: &mut PullRoom,
        retired: &HashSet<(NodeId, u64)>,
    ) -> Option<(NodeId, PlannedPull)> {
        let (parity, owner) = st.last_parity(coding, paths)?;
        if self.nearby.is_zero() || !self.takes_tail || !st.verifying.is_empty() {
            tracing::trace!(
                disabled = self.nearby.is_zero(),
                backlog = !self.takes_tail,
                verifying = st.verifying.len(),
                "last_part_paused"
            );
            return None;
        }
        if st
            .incoming
            .values()
            .any(|p| !is_distant(paths, &p.sender.0))
        {
            tracing::trace!("last_part_wait_for_push");
            return None;
        }
        let bytes = u64::from(coding.part_bytes);
        let mut best = None;
        for slot in 0..coding.n {
            if slot == parity || st.has(slot, coding.k) || st.rescued.contains_key(&slot) {
                continue;
            }
            for &peer in &st.announcers[slot as usize] {
                if peer == self.proposer
                    || st.tried[slot as usize].contains(&peer)
                    || !is_nearby(paths, &peer, self.nearby)
                {
                    tracing::trace!(
                        slot,
                        ?peer,
                        proposer = peer == self.proposer,
                        tried = st.tried[slot as usize].contains(&peer),
                        "last_part_ineligible"
                    );
                    continue;
                }
                let Some(&(ahead, _, session, _)) = room.get(&peer).filter(|r| r.1 >= PART_SHARES)
                else {
                    tracing::trace!(slot, ?peer, "last_part_no_window");
                    st.waits_for_room.insert(peer);
                    continue;
                };
                if retired.contains(&(peer, session)) {
                    tracing::trace!(slot, ?peer, session, "last_part_retired");
                    continue;
                }
                let Some(arrival) = paths.arrival_with_room(&peer, ahead, bytes, now) else {
                    tracing::trace!(slot, ?peer, "last_part_byte_limit");
                    st.waits_for_room.insert(peer);
                    continue;
                };
                let rank = SupplierRank::new(
                    paths,
                    bytes,
                    &arrival,
                    ahead,
                    &peer,
                    self.seed,
                    Duration::ZERO,
                );
                let key = (rank, slot < coding.k, slot);
                if best.is_none_or(|(old, _, _)| key < old) {
                    best = Some((key, peer, arrival));
                }
            }
        }
        let ((_, _, slot), peer, arrival) = best?;
        let (ahead, window, session, _) = room.get_mut(&peer)?;
        *ahead = ahead.saturating_add(bytes);
        *window -= PART_SHARES;
        st.waits_for_room.clear();
        st.raced_parity = true;
        st.claims.remove(&parity);
        st.tried[parity as usize].insert(owner.0);
        st.rescued.insert(
            parity,
            Rescued {
                sender: owner,
                late_at: None,
            },
        );
        if let Some(push) = st.incoming.remove(&slot) {
            st.tried[slot as usize].insert(push.sender.0);
            st.rescued.insert(
                slot,
                Rescued {
                    sender: push.sender,
                    late_at: Some(push.late_at),
                },
            );
        }
        st.sliced.remove(&slot);
        st.claims.insert(slot, (peer, *session));
        let mut requested = WantBitmap::EMPTY;
        requested.set(slot);
        Some((
            peer,
            PlannedPull {
                session_gen: *session,
                requested,
                arrival,
            },
        ))
    }

    /// In the stripe's tail, moves each source slot whose push from a
    /// distant peer is still pending, or that a distant peer's pull claims,
    /// to the nearby peer that would deliver it first among those that hold
    /// it: announcers and `BlockDone` peers. The slot stops counting as
    /// pending from the push or the distant claim, which may still deliver
    /// it as a duplicate. The distant peer counts as tried for the slot, and
    /// its deadline still counts: the slot keeps it in `rescued` until its
    /// copy arrives or it turns late.
    ///
    /// Only nearby claims stop the rescue: a stripe whose open distant
    /// `Want`s fill `k` still races them, at most
    /// [`NEARBY_RESCUE_TAIL_PARTS`] per plan. A raced claim moves, so
    /// `held + claims` stays the same, and taking a push's slot adds a claim
    /// only while `held + claims < k` (bpv1-28). Each grant spends the
    /// peer's room.
    fn take_distant_tail(
        &self,
        now: Instant,
        paths: &PeerPaths,
        st: &mut StripeState,
        coding: &Coding,
        room: &mut PullRoom,
        grants: &mut HashMap<NodeId, PlannedPull>,
        retired: &HashSet<(NodeId, u64)>,
    ) {
        if self.nearby.is_zero()
            || (!self.takes_tail && st.repair_round == 0)
            || st.held_count.saturating_add(NEARBY_RESCUE_TAIL_PARTS) < coding.k
        {
            return;
        }
        let part_bytes = u64::from(coding.part_bytes);
        // Each distant slot, its distant peer, and whether a pull claims it.
        // A part that arrived and waits for its proof needs no rescue.
        let mut slots: Vec<(u32, NodeId, bool)> = st
            .incoming
            .iter()
            .map(|(&slot, pending)| (slot, pending.sender.0, false))
            .chain(
                st.claims
                    .iter()
                    .map(|(&slot, &(peer, _))| (slot, peer, true)),
            )
            .filter(|&(slot, peer, _)| {
                slot < coding.k && !st.verifying(slot) && is_distant(paths, &peer)
            })
            .collect();
        slots.sort_unstable_by_key(|&(slot, ..)| slot);
        let mut raced: u32 = 0;
        for (slot, sender, claimed) in slots {
            let nearby_claims = st
                .claims
                .values()
                .filter(|(peer, _)| is_nearby(paths, peer, self.nearby))
                .count();
            // A stripe has at most `MAX_N` slots, so the counts fit u32.
            if st.held_count.saturating_add(nearby_claims as u32) >= coding.k {
                break;
            }
            let full = st.held_count.saturating_add(st.claims.len() as u32) >= coding.k;
            if (claimed && raced >= NEARBY_RESCUE_TAIL_PARTS) || (!claimed && full) {
                continue;
            }
            let tried = &st.tried[slot as usize];
            let mut best: Option<(Arrival, SupplierRank, NodeId)> = None;
            let mut room_waiters: Vec<NodeId> = Vec::new();
            for &peer in st.announcers[slot as usize].iter().chain(self.done.iter()) {
                if peer == self.proposer
                    || peer == sender
                    || tried.contains(&peer)
                    || !is_nearby(paths, &peer, self.nearby)
                {
                    continue;
                }
                // `pull_room` leaves out a peer with a full window, so a
                // peer missing from it waits for room like one at zero.
                let Some(&(ahead, _, session, _)) =
                    room.get(&peer).filter(|room| room.1 >= PART_SHARES)
                else {
                    room_waiters.push(peer);
                    continue;
                };
                if retired.contains(&(peer, session)) {
                    continue;
                }
                let Some(arrival) = paths.arrival_with_room(&peer, ahead, part_bytes, now) else {
                    room_waiters.push(peer);
                    continue;
                };
                let rank = SupplierRank::new(
                    paths,
                    part_bytes,
                    &arrival,
                    ahead,
                    &peer,
                    self.seed,
                    Duration::ZERO,
                );
                if best.is_none_or(|(_, b_rank, _)| rank < b_rank) {
                    best = Some((arrival, rank, peer));
                }
            }
            let Some((arrival, _, peer)) = best else {
                st.waits_for_room.extend(room_waiters);
                continue;
            };
            let Some((ahead, window, session_gen, _)) = room.get_mut(&peer) else {
                continue;
            };
            *ahead = ahead.saturating_add(part_bytes);
            *window = window.saturating_sub(PART_SHARES);
            let session_gen = *session_gen;
            // The distant `Want` or push stays live and may still deliver.
            let rescued = if claimed {
                raced += 1;
                st.claims.get(&slot).map(|&owner| Rescued {
                    sender: owner,
                    late_at: None,
                })
            } else {
                st.incoming.remove(&slot).map(|pending| Rescued {
                    sender: pending.sender,
                    late_at: Some(pending.late_at),
                })
            };
            if let Some(rescued) = rescued {
                st.rescued.insert(slot, rescued);
            }
            st.tried[slot as usize].insert(sender);
            st.sliced.remove(&slot);
            st.claims.insert(slot, (peer, session_gen));
            let grant = grants.entry(peer).or_insert(PlannedPull {
                session_gen,
                requested: WantBitmap::EMPTY,
                arrival,
            });
            grant.requested.set(slot);
            if arrival.at > grant.arrival.at {
                grant.arrival = arrival;
            }
        }
    }
}

/// One peer's grant while [`BlockTable`] plans a stripe.
struct PlannedPull {
    /// The session of the peer that the grant goes to.
    session_gen: u64,
    requested: WantBitmap,
    /// Arrival estimate of the last part granted to this peer.
    arrival: Arrival,
}

/// Result of one [`BlockTable::step`] transition.
#[derive(Clone, Debug, Default)]
pub struct BlockStep {
    /// Effects for IO to execute.
    pub outputs: Vec<BlockOutput>,
    /// Typed events for traces, metrics, and tests.
    pub events: Vec<BlockEvent>,
    /// One peer insert can complete part of a transaction before stripe decode.
    pub(crate) stream_source: Option<(block::Hash, usize, Arc<[u8]>)>,
}

#[derive(Clone, Debug)]
struct AdmittingEntry {
    work_id: WorkId,
    envelope: Box<MetaEnvelope>,
    /// When `HeaderMeta` first arrived.
    arrived_at: Instant,
    from_peer: NodeId,
    session_gen: u64,
    /// The copies other sessions sent while this entry waited.
    later: LaterCopies,
    height: Option<u32>,
    /// The header's parent, once headerchain admits the header.
    parent_hash: Option<block::Hash>,
    stage: AdmittingStage,
    /// When the entry first parked, if a wake retries it. A retried entry
    /// already passed the unknown-parent checks, and it keeps its first
    /// deadline if it parks again.
    parked_at: Option<Instant>,
    /// [`BlockTable::best_moves`] when the entry's header admission started.
    best_moves: u64,
}

impl AdmittingEntry {
    /// Bytes this entry holds against the admitting budget.
    fn charged_bytes(&self) -> usize {
        self.envelope.estimated_bytes() + self.later.alternate_bytes()
    }
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum AdmittingStage {
    WaitingHeader,
    WaitingCommitment,
}

/// The parts a started stripe job cloned, which it holds until its
/// `StripeJobDone`.
#[derive(Clone, Copy, Debug)]
struct StripeJobInputs {
    block_id: block::Hash,
    /// The part buffer charges of the cloned parts.
    charge: u64,
    /// Whether the job's block retired. A retired block's buffers no longer
    /// carry the charge, so the job does.
    retired: bool,
}

#[derive(Clone, Debug)]
struct PendingMetaEntry {
    envelope: Box<MetaEnvelope>,
    /// When `HeaderMeta` first arrived.
    arrived_at: Instant,
    from_peer: NodeId,
    session_gen: u64,
    /// The copies other sessions sent while this entry waited.
    later: LaterCopies,
    parent_hash: block::Hash,
    received_at: Instant,
    /// The unknown-parent checks' work while they run. The entry holds
    /// pending budget during them, so metadata with an unknown parent never
    /// takes admission budget from viable metadata (`bpv1-75`).
    checking: Option<WorkId>,
    /// [`BlockTable::best_moves`] when the entry's header admission started.
    best_moves: u64,
}

impl PendingMetaEntry {
    /// Bytes this entry holds against the pending budget.
    fn charged_bytes(&self) -> usize {
        self.envelope.estimated_bytes() + self.later.alternate_bytes()
    }
}

/// The copies of one block's `HeaderMeta` that sessions other than the first
/// sender sent while the table admitted it. Each session holds a received
/// marker until the table rejects or admits the block.
///
/// The block id hashes only the header, so a later copy may carry another
/// binding, coding, or part root. The table keeps each differing copy as an
/// alternate envelope, in arrival order, while it fits the budget of the
/// stage that holds the entry. Alternates use only room that no first copy
/// needs. If the entry's envelope fails its commitment check, the oldest
/// alternate gets its own check before the table answers its senders
/// (bpv1-61). So invalid copies displace an honest relay's copy only by
/// filling that room.
#[derive(Clone, Debug, Default)]
struct LaterCopies {
    /// Sessions whose copy equals the entry's envelope.
    same: Vec<(NodeId, u64)>,
    /// The alternate envelopes, oldest first, each with the sessions whose
    /// copy equals it.
    alternates: VecDeque<(Box<MetaEnvelope>, Vec<(NodeId, u64)>)>,
    /// Sessions whose copy matched no kept envelope. The table did not keep
    /// their copies, so it cannot check them.
    unkept: Vec<(NodeId, u64)>,
}

impl LaterCopies {
    /// Records `sender`'s `copy` beside the entry's `envelope`. A new
    /// differing copy becomes an alternate if it fits in `room` bytes.
    /// Returns the bytes the new alternate charges.
    fn record(
        &mut self,
        envelope: &MetaEnvelope,
        copy: Box<MetaEnvelope>,
        sender: (NodeId, u64),
        room: usize,
    ) -> usize {
        if *copy == *envelope {
            self.same.push(sender);
            return 0;
        }
        if let Some((_, senders)) = self.alternates.iter_mut().find(|(alt, _)| **alt == *copy) {
            senders.push(sender);
            return 0;
        }
        let bytes = copy.estimated_bytes();
        if bytes > room {
            self.unkept.push(sender);
            return 0;
        }
        self.alternates.push_back((copy, vec![sender]));
        bytes
    }

    /// Bytes the alternate envelopes charge.
    fn alternate_bytes(&self) -> usize {
        self.alternates
            .iter()
            .map(|(envelope, _)| envelope.estimated_bytes())
            .sum()
    }

    /// Drops the newest alternates until they charge at most `room` bytes.
    /// Their senders become unkept. Returns the bytes freed.
    fn keep_within(&mut self, room: usize) -> usize {
        let mut freed = 0;
        while self.alternate_bytes() > room {
            let Some(dropped) = self.drop_alternate(self.alternates.len() - 1) else {
                break;
            };
            freed += dropped;
        }
        freed
    }

    /// Drops the alternate at `position`, so its senders become unkept.
    /// Returns the bytes it freed.
    fn drop_alternate(&mut self, position: usize) -> Option<usize> {
        let (envelope, senders) = self.alternates.remove(position)?;
        self.unkept.extend(senders);
        Some(envelope.estimated_bytes())
    }

    /// Forgets `session`, which ended: no answer can reach it. An alternate
    /// that no live session sent goes too. Returns the bytes freed.
    fn forget(&mut self, session: (NodeId, u64)) -> usize {
        self.same.retain(|s| *s != session);
        self.unkept.retain(|s| *s != session);
        let mut freed = 0;
        self.alternates.retain_mut(|(envelope, senders)| {
            senders.retain(|s| *s != session);
            if senders.is_empty() {
                freed += envelope.estimated_bytes();
            }
            !senders.is_empty()
        });
        freed
    }

    /// Every later session, whichever copy it sent.
    fn sessions(&self) -> impl Iterator<Item = (NodeId, u64)> + '_ {
        self.same
            .iter()
            .chain(self.alternates.iter().flat_map(|(_, senders)| senders))
            .chain(&self.unkept)
            .copied()
    }
}

/// Drops alternate envelopes from `entries`, largest first, until `needed`
/// more bytes fit beside `used` under `cap` or none is left. Returns the
/// bytes freed. Alternates use only room that no first copy needs.
fn shed_alternates<E>(
    entries: &mut HashMap<block::Hash, E>,
    later: impl Fn(&mut E) -> &mut LaterCopies,
    used: usize,
    needed: usize,
    cap: usize,
) -> usize {
    if used.saturating_add(needed) <= cap {
        return 0;
    }
    let mut held: Vec<(usize, block::Hash, usize)> = Vec::new();
    for (id, entry) in entries.iter_mut() {
        for (position, (envelope, _)) in later(entry).alternates.iter().enumerate() {
            held.push((envelope.estimated_bytes(), *id, position));
        }
    }
    held.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| (a.1 .0, a.2).cmp(&(b.1 .0, b.2)))
    });
    let mut shed: Vec<(block::Hash, usize)> = Vec::new();
    let mut freed = 0;
    for (bytes, id, position) in held {
        if used.saturating_sub(freed).saturating_add(needed) <= cap {
            break;
        }
        freed += bytes;
        shed.push((id, position));
    }
    // Later positions first, so each removal leaves the earlier ones valid.
    shed.sort_by_key(|&(id, position)| std::cmp::Reverse((id.0, position)));
    for (id, position) in shed {
        if let Some(entry) = entries.get_mut(&id) {
            later(entry).drop_alternate(position);
        }
    }
    freed
}

/// A per-peer pseudorandom rank from `seed`. The holder push rotation seeds
/// it with this node's id, so a peer's first stripe differs from holder to
/// holder but stays the same from block to block.
pub(super) fn peer_tiebreak(seed: u64, peer: &NodeId) -> u64 {
    let bytes = peer.as_bytes();
    let mut word = [0u8; 8];
    word.copy_from_slice(&bytes[..8]);
    // SplitMix64's finalizer.
    let mut z = seed ^ u64::from_le_bytes(word);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Whether `peer`'s measured RTT is at most `nearby`. An unmeasured peer,
/// or any peer when `nearby` is zero, is not nearby.
fn is_nearby(paths: &PeerPaths, peer: &NodeId, nearby: Duration) -> bool {
    !nearby.is_zero()
        && paths
            .get(peer)
            .and_then(|path| path.min_rtt)
            .is_some_and(|rtt| rtt <= nearby)
}

/// Whether `peer`'s measured RTT exceeds [`MAX_NEARBY_BACKUP_PULL_RTT`].
fn is_distant(paths: &PeerPaths, peer: &NodeId) -> bool {
    paths
        .get(peer)
        .and_then(|path| path.min_rtt)
        .is_some_and(|rtt| rtt > MAX_NEARBY_BACKUP_PULL_RTT)
}

/// Arrival estimates within this interval of each other tie.
const TIE_BUCKET: Duration = Duration::from_millis(2);

/// How a pull planner ranks one supplier for one slot: arrival in
/// `TIE_BUCKET` steps, healthy before degraded, less owed first, then
/// this node's random order for the block. The arrival of parity has the
/// `decode` time on top. Lexicographic `NodeId` order
/// would send every nearby receiver to the same supplier.
#[derive(Copy, Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct SupplierRank {
    bucket: u128,
    degraded: bool,
    ahead: u64,
    tiebreak: u64,
}

impl SupplierRank {
    fn new(
        paths: &PeerPaths,
        part_bytes: u64,
        arrival: &Arrival,
        ahead: u64,
        peer: &NodeId,
        seed: u64,
        decode: Duration,
    ) -> Self {
        let network = paths.ranked_duration(peer, arrival, ahead.saturating_add(part_bytes));
        Self {
            bucket: (network + decode).as_nanos() / TIE_BUCKET.as_nanos(),
            degraded: paths.is_degraded(peer),
            ahead,
            tiebreak: peer_tiebreak(seed, peer),
        }
    }
}

#[cfg(test)]
#[test]
fn parity_ranks_by_when_the_stripe_can_use_it() {
    let now = Instant::now();
    let paths = PeerPaths::new();
    let peer = NodeId::from_bytes(&[1; 32]);
    let decode = Duration::from_micros(4_200);
    // The ranks of a source, and of parity whose bytes come `lead` earlier.
    let bucket = |lead: u64, decode| {
        let mut arrival = paths.pull_arrival(&peer, 0, 65_536, now);
        arrival.rtt = Duration::from_millis(40 - lead);
        SupplierRank::new(&paths, 65_536, &arrival, 0, &peer, 0, decode).bucket
    };
    let source = bucket(0, Duration::ZERO);
    assert!(bucket(2, Duration::ZERO) < source);
    assert!(bucket(2, decode) > source, "the source wins");
    assert!(bucket(8, decode) < source, "parity wins");
}

/// Picks a block's `Have` initial group (decision-26). With the nearby
/// rescue on, the nearby peers take the ranked slots first, nearest first,
/// so a peer in the same region hears of each part at once. Every
/// [`ADVERT_RANDOM_INTERVAL`]th slot stays random, as in main's rule
/// ([`ranked_group`]), so nearby peers never fill the whole group.
fn have_group(
    paths: &PeerPaths,
    peers: &[NodeId],
    part_bytes: u64,
    window: usize,
    rng_seed: u64,
    nearby: Duration,
) -> Vec<NodeId> {
    // Healthy peers first, then RTT in `TIE_BUCKET` steps, then this
    // node's random order, so nearby receivers spread over equally near
    // peers instead of all choosing the lowest ids.
    let mut near: Vec<((bool, u128, u64), NodeId)> = peers
        .iter()
        .filter(|peer| is_nearby(paths, peer, nearby))
        .filter_map(|&peer| {
            let rtt = paths.get(&peer)?.min_rtt?;
            let key = (
                paths.is_degraded(&peer),
                rtt.as_nanos() / TIE_BUCKET.as_nanos(),
                peer_tiebreak(rng_seed, &peer),
            );
            Some((key, peer))
        })
        .collect();
    near.sort_by_key(|&(key, _)| key);
    let near: Vec<NodeId> = near.into_iter().map(|(_, peer)| peer).collect();
    ranked_group(paths, peers, &near, part_bytes, window, rng_seed)
}

/// Picks `window` of `peers` the way main's block gossip picks its
/// advertisement group (`peer/block_gossip.rs` `select_peers`,
/// decision-26). Peers rank by the send-direction arrival of one part,
/// earliest first, with ties in random order, after the remaining peers of
/// `first` in their order. Every [`ADVERT_RANDOM_INTERVAL`]th slot takes a
/// random remaining peer, so the group never depends only on the estimate.
fn ranked_group(
    paths: &PeerPaths,
    peers: &[NodeId],
    first: &[NodeId],
    part_bytes: u64,
    window: usize,
    rng_seed: u64,
) -> Vec<NodeId> {
    use rand_10::{rngs::StdRng, seq::SliceRandom, RngExt, SeedableRng};
    let mut rng = StdRng::seed_from_u64(rng_seed);
    let mut ranked: Vec<(Duration, NodeId)> = peers
        .iter()
        .map(|&peer| (paths.seed_time(&peer, part_bytes), peer))
        .collect();
    ranked.shuffle(&mut rng);
    ranked.sort_by_key(|(arrival, _)| *arrival);
    let mut first = first.iter();
    let mut group = Vec::with_capacity(window.min(ranked.len()));
    for position in 1..=window.min(ranked.len()) {
        let index = if position % ADVERT_RANDOM_INTERVAL == 0 {
            rng.random_range(0..ranked.len())
        } else {
            first
                .by_ref()
                .find_map(|peer| ranked.iter().position(|(_, p)| p == peer))
                .unwrap_or(0)
        };
        group.push(ranked.remove(index).1);
    }
    group
}

#[derive(Clone, Debug)]
struct StripeState {
    /// Held verified parts indexed by stripe-relative slot (`0..n`).
    held: Vec<Option<VerifiedPart>>,
    /// Source slots at or above this one hold only padding (decision-18).
    /// They count as held from admission but have no part in `held`.
    padding_from: u32,
    /// Number of held parts (`0..=n`), padding included.
    held_count: u32,
    /// Number of held source parts (`0..=k`).
    source_held_count: u32,
    /// Active pull claim owner per stripe-relative slot: the peer and the
    /// generation of the session that took the grant.
    claims: HashMap<u32, (NodeId, u64)>,
    /// The bytes of each claimed slot that comes as slices. An entry without
    /// its claim means nothing.
    sliced: HashMap<u32, u64>,
    /// Slots whose slices did not make the part. They come whole.
    whole: HashSet<u32>,
    /// The peers that were asked for slices of each slot from their pools.
    pool_asked: HashMap<u32, Vec<NodeId>>,
    /// The slots that such a pool may fill, with the session that has the claim.
    pool_claims: HashMap<u32, (NodeId, u64)>,
    /// Slots a peer sends unasked and has not delivered yet, with the sender:
    /// the proposer's flagged seeds (decision-19) or a holder's flagged
    /// pushes (decision-24). The first peer keeps the slot, and only a live
    /// session of that peer takes it over (`expect_incoming`). They count as
    /// pending, apart from `claims`, so a neighbour seeded beyond `k` keeps
    /// `held + claims <= k` for pulls.
    incoming: HashMap<u32, Incoming>,
    /// Slots the nearby rescue took from a distant push or `Want`, with that
    /// supplier. The rescue does not wait for it, but its deadline still
    /// counts, so a slow distant supplier still takes its miss. Its copy
    /// arriving, its session ending, or its `Want` failing drops the entry.
    rescued: HashMap<u32, Rescued>,
    // The private experiment spends this allowance once, even across repair rounds.
    raced_parity: bool,
    /// Slots the proposer flagged for relay: this node's pushed seeds
    /// (decision-24).
    pushed: HashSet<u32>,
    /// Slots whose claim has already been released once via `WantLate` (`bpv1-64`).
    /// Never cleared, so the late rule holds once per block across repair rounds.
    late_released: HashSet<u32>,
    /// Announcers known to hold each stripe-relative slot.
    announcers: Vec<HashSet<NodeId>>,
    /// Peers that were late on or failed each slot. The planner never grants a
    /// slot to a peer in its `tried` set. Repair rounds clear it.
    tried: Vec<HashSet<NodeId>>,
    /// Announcers the last plan could not ask for lack of pull room, while
    /// the stripe still needed parts. Room freed on one of them plans the
    /// stripe again (`plan_freed`).
    waits_for_room: HashSet<NodeId>,
    // A refusal reopens a slot before its alternative suppliers have been ranked.
    recheck_sources: bool,
    awaiting_compact: bool,
    /// Active decode or check worker job, if any.
    job: Option<(WorkId, StripeJob)>,
    /// The part buffer charges of the peer parts in `held`.
    stored_charge: u64,
    /// True once all `k` source parts are held (directly or after decode).
    assemblable: bool,
    /// The stripe's own stall clock: its last stored part, or its last
    /// repair-round start. `None` until either happens, when the stripe
    /// counts from the block's admission, so parts of another stripe never
    /// defer its first repair.
    last_part_at: Option<Instant>,
    /// Repair rounds this stripe stalled into. Its stall interval doubles
    /// per round, so another stripe's stall never stretches it.
    repair_round: u8,
    /// Copies of each slot that arrived and wait for their proof, from any
    /// peer: the block's `part_charges` by slot. The planner asks for no
    /// second copy of a slot while one verifies.
    verifying: HashMap<u32, u32>,
}

impl StripeState {
    fn decoding(&self) -> bool {
        matches!(self.job, Some((_, StripeJob::Decode)))
    }

    /// Whether the stripe still collects parts: it is neither assemblable
    /// nor decoding.
    fn collecting(&self) -> bool {
        !self.assemblable && !self.decoding()
    }

    /// A stripe with no part held but its padding (decision-18).
    fn new(coding: &Coding, stripe: u32) -> Self {
        let len = coding.n as usize;
        let padding_from = (0..coding.k)
            .find(|&slot| {
                coding
                    .wire_index(stripe, slot)
                    .is_some_and(|index| coding.is_padding(index))
            })
            .unwrap_or(coding.k);
        let padding = coding.k - padding_from;
        Self {
            held: vec![None; len],
            padding_from,
            held_count: padding,
            source_held_count: padding,
            claims: HashMap::new(),
            sliced: HashMap::new(),
            whole: HashSet::new(),
            pool_asked: HashMap::new(),
            pool_claims: HashMap::new(),
            incoming: HashMap::new(),
            rescued: HashMap::new(),
            raced_parity: false,
            pushed: HashSet::new(),
            late_released: HashSet::new(),
            announcers: (0..len).map(|_| HashSet::new()).collect(),
            tried: (0..len).map(|_| HashSet::new()).collect(),
            waits_for_room: HashSet::new(),
            recheck_sources: false,
            awaiting_compact: false,
            job: None,
            stored_charge: 0,
            assemblable: false,
            last_part_at: None,
            repair_round: 0,
            verifying: HashMap::new(),
        }
    }

    /// Whether `slot` holds only padding (decision-18).
    fn is_padding(&self, slot: u32, k: u32) -> bool {
        (self.padding_from..k).contains(&slot)
    }

    /// Whether `slot` is held: a stored part, or padding.
    fn has(&self, slot: u32, k: u32) -> bool {
        self.is_padding(slot, k) || self.held[slot as usize].is_some()
    }

    /// Stores `part` at `slot` unless the slot is already held. Returns
    /// whether the part was stored.
    fn store(&mut self, slot: u32, k: u32, part: VerifiedPart) -> bool {
        if self.has(slot, k) {
            return false;
        }
        self.held[slot as usize] = Some(part);
        self.incoming.remove(&slot);
        self.held_count += 1;
        if slot < k {
            self.source_held_count += 1;
        }
        true
    }

    // Cold 11 has 62 stripes. Restrict the trial to at most 64 extra pulls per block.
    fn last_parity(&self, coding: &Coding, paths: &PeerPaths) -> Option<(u32, (NodeId, u64))> {
        if option_env!("ZAKURA_PRIVATE_BLOCK_MB") != Some("256")
            || option_env!("ZAKURA_LAST_PART") != Some("1")
            || coding.stripes > 64
            || self.raced_parity
            || self.held_count + 1 != coding.k
            || self.claims.len() != 1
        {
            return None;
        }
        let (&slot, &owner) = self.claims.iter().next()?;
        (slot >= coding.k && is_distant(paths, &owner.0)).then_some((slot, owner))
    }

    /// Whether a copy of `slot` arrived and waits for its proof.
    fn verifying(&self, slot: u32) -> bool {
        self.verifying.contains_key(&slot)
    }

    /// Whether `peer` was asked for slices of `slot` before it had the part.
    fn asked_pool(&self, slot: u32, peer: &NodeId) -> bool {
        let asked = self.pool_asked.get(&slot);
        asked.is_some_and(|asked| asked.contains(peer))
    }

    /// Whether a plan may ask a peer for `slot`: the slot is not held,
    /// claimed, pending from a seed or push, or verifying.
    fn open(&self, slot: u32, k: u32) -> bool {
        !self.has(slot, k)
            && !self.claims.contains_key(&slot)
            && !self.incoming.contains_key(&slot)
            && !self.verifying(slot)
    }

    /// Unheld slots that a pull claim, a pending seed or push, or a copy
    /// awaiting its proof covers.
    fn pending_count(&self) -> u32 {
        let incoming_only = self
            .incoming
            .keys()
            .filter(|slot| !self.claims.contains_key(slot))
            .count();
        let verifying_only = self
            .verifying
            .keys()
            .filter(|slot| {
                self.held.get(**slot as usize).is_some_and(Option::is_none)
                    && !self.claims.contains_key(slot)
                    && !self.incoming.contains_key(slot)
            })
            .count();
        // A stripe has at most `MAX_N` slots, so the count fits u32.
        (self.claims.len() + incoming_only + verifying_only) as u32
    }

    /// The parts that this node pulls from `peer`.
    fn claimed_from(&self, peer: &NodeId) -> u32 {
        // A stripe has at most `MAX_N` claims, so the count fits a u32.
        self.claims
            .values()
            .filter(|(from, _)| from == peer)
            .count() as u32
    }

    fn clear_buffers(&mut self) {
        self.held.clear();
        self.claims.clear();
        self.incoming.clear();
        self.rescued.clear();
        self.announcers.clear();
        self.tried.clear();
        self.waits_for_room.clear();
        self.job = None;
        self.stored_charge = 0;
        self.verifying.clear();
    }
}

/// Fast zero-dependency hasher for 32-byte cryptographic [`NodeId`] keys and
/// `(NodeId, u64)` session pairs inside per-step lookup maps (`PullRoom`,
/// `owed_by_session`). Neither map is ever iterated for ordering decisions.
#[derive(Copy, Clone, Default)]
struct FastNodeHashBuilder;

#[derive(Default)]
struct FastNodeHasher(u64);

impl std::hash::Hasher for FastNodeHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        if bytes.len() >= 8 {
            let mut word = [0u8; 8];
            word.copy_from_slice(&bytes[..8]);
            self.0 = self.0.rotate_left(5) ^ u64::from_le_bytes(word);
        } else {
            for &b in bytes {
                self.0 = self.0.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ u64::from(b);
            }
        }
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.0 = self.0.rotate_left(13) ^ i.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    }
}

impl std::hash::BuildHasher for FastNodeHashBuilder {
    type Hasher = FastNodeHasher;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        FastNodeHasher(0)
    }
}

/// Each pullable peer's working `(ahead bytes, window, session_gen, split)`,
/// with the window in [`PART_SHARES`], which the pull planner updates as it
/// grants.
type PullRoom = HashMap<NodeId, (u64, u32, u64, bool), FastNodeHashBuilder>;

/// The shares of the pull window that one whole part takes. Slices take the
/// shares that their bytes fill, so every form of repair spends one budget.
pub(super) const PART_SHARES: u32 = 64;

/// About how long one stripe takes to decode: 4.4 ms for 4 MiB on the measured
/// host.
fn decode_time(coding: &Coding) -> Duration {
    Duration::from_nanos(u64::from(coding.k) * u64::from(coding.part_bytes))
}

/// The shares of the pull window for `bytes`, of parts of `part_bytes`.
pub(super) fn shares(bytes: u64, part_bytes: u64) -> u32 {
    let shares = bytes
        .saturating_mul(u64::from(PART_SHARES))
        .div_ceil(part_bytes.max(1));
    // The clamp bounds the value by `PART_SHARES`.
    shares.clamp(1, u64::from(PART_SHARES)) as u32
}

/// The parts one peer session owes this node, by the table's records.
#[derive(Copy, Clone, Debug, Default)]
struct Owed {
    /// Slots claimed for the session's pulls.
    claimed_shares: u32,
    /// Bytes of those slots.
    claimed_bytes: u64,
    /// Bytes of the slots the session flagged and has not delivered.
    incoming_bytes: u64,
}

/// A slot a peer sends unasked (decision-19, decision-24).
#[derive(Copy, Clone, Debug)]
struct Incoming {
    /// The peer and the generation of the session that carries the part.
    sender: (NodeId, u64),
    /// When the slot turns late: `SLOW_X` × the estimated arrival of the
    /// batch that listed or flagged it (bpv1-64). No later batch moves it
    /// later, including one from another session of the same peer.
    late_at: Instant,
}

/// A distant supplier the nearby rescue raced or took a slot from.
#[derive(Clone, Copy, Debug)]
struct Rescued {
    /// The peer and the generation of the session that owes the slot.
    sender: (NodeId, u64),
    /// The taken push's late time. `None` for a raced `Want`, whose session
    /// reports it late.
    late_at: Option<Instant>,
}

#[derive(Clone, Debug)]
struct ActiveBlock {
    route: Option<super::relay::Route>,
    compact_work: Option<WorkId>,
    /// The metadata pieces that arrived, until all are here.
    pieces: Option<super::split::Pieces>,
    /// Keep the joined bytes charged and private until their tree checks out.
    hint_check: Option<(WorkId, super::compact::Compact)>,
    /// The part tree that the block's hints describe. Its root is the admitted
    /// part root.
    part_tree: Option<Arc<PartTree>>,
    /// Where its transactions lie, once a peer asked for slices.
    layout: OnceCell<Arc<Layout>>,
    /// What the pool holds of the pieces that were looked up on their own, until
    /// the lookup of the whole block takes them.
    piece_hits: Vec<Arc<PieceHits>>,
    /// The source slots per stripe that carry a gap of those pieces.
    early_lacks: BTreeMap<u32, BTreeSet<u32>>,
    /// This node's interest in parts without a known supplier.
    asks: Asks,
    /// How many nodes demanded each part of this node's own block.
    demanded: BTreeMap<u32, u8>,
    /// The source parts that the compact job can't rebuild, in order, once its
    /// lookup found what the pool holds of the body.
    rebuild_lacks: Option<Vec<usize>>,
    /// What the pool holds of the body, until its submission. Only a collecting
    /// block waits for the parts that carry the rest.
    pool_body: Option<PoolBody>,
    /// What this node pulls slices with, until the block needs no more parts.
    local_body: Option<Arc<LocalBody>>,
    /// The slices of parts that still have gaps, by wire index.
    fragments: BTreeMap<u32, Vec<Arc<Fragment>>>,
    /// Whether the proposer serves slices whatever the block lacks.
    slice_proposer: bool,
    /// The admitted `HeaderMeta`, stored once. Retirement drops its byte fields.
    meta: Box<MetaEnvelope>,
    height: u32,
    as_proposer: bool,
    stream_parts: bool,
    /// `encoding_id(meta.coding)`, cached for part proofs.
    enc_id: [u8; 32],
    stripes: Vec<StripeState>,
    phase: BlockPhase,
    /// Recovery ladder (`bpv1-57`): 0 while collecting normally, then repair
    /// round `1..` until the reconstruction deadline. It only grows, and
    /// resets to 0 when the block falls back.
    repair_round: u8,
    // A stripe repair advances its own timer. Only new parts advance this clock.
    last_progress: Option<Instant>,
    /// Monotonic reconstruction deadline; NEVER moved after admission (`bpv1-57`).
    reconstruction_deadline: Instant,
    /// Peers that sent `BlockDone`, which repair may ask for any part (decision-20).
    done_peers: HashSet<NodeId>,
    /// Repair clears slot attempts but cannot restore a retired supplier.
    retired_sessions: HashSet<(NodeId, u64)>,
    /// Work id of the submission in flight. `None` while `Verifying` means a
    /// retryable verdict parked the assembled block until its parent commits
    /// (`bpv1-84`). A block that is still `Collecting` has one only while the
    /// verifier holds the block that the pool gave.
    verify_work_id: Option<WorkId>,
    /// Whether the submission in flight is the pool's block, not one assembled
    /// from the parts. Its failure says nothing about the parts, which then
    /// decide.
    from_pool: bool,
    /// Monotonic verification deadline, set at the first submission
    /// (`bpv1-82`).
    verify_deadline: Option<Instant>,
    /// The header's parent. `None` for a local solved block.
    parent_hash: Option<block::Hash>,
    /// Whether this block currently holds a body claim in `BlockFallback`.
    body_claimed: bool,
    /// True once `BlockDone` has been announced to routines.
    block_done_notified: bool,
    /// Peer part bytes charged before proof and not yet stored or released,
    /// keyed by `(index, peer, session generation)`. Each charge belongs to
    /// the session that accepted the part, so a replaced session's stale
    /// completion never releases its replacement's charge (bpv1-63).
    part_charges: HashMap<(u32, NodeId, u64), u64>,
    /// Sum of pending proof charges when the experiment enables caching.
    pending_bytes_cache: Option<u64>,
    /// Charged bytes of stored peer parts, held until retirement.
    stored_charge: u64,
    /// Bytes of the parts this node's stripe jobs regenerated, held until
    /// retirement. The table retains them, but the part buffer budget
    /// bounds only peer parts (`bpv1-52`).
    regenerated_bytes: u64,
    /// When `HeaderMeta` arrived, or when the proposer admitted the block.
    meta_arrived_at: Instant,
    /// When the first peer part was charged, before proof.
    first_part_at: Option<Instant>,
    /// True once the first peer part was stored.
    first_part_stored: bool,
    /// Peers that hear of each verified part at once (decision-26).
    have_group: Vec<NodeId>,
    /// When every other peer may hear of parts (decision-26).
    have_deadline: Option<Instant>,
    /// Parts received again after they were held.
    duplicates: u32,
    /// This node's random seed for the block, which breaks ties between
    /// equally good suppliers so receivers spread their pulls.
    tiebreak_seed: u64,
}

impl ActiveBlock {
    /// A freshly admitted block in `Collecting` with empty stripes.
    fn from_envelope(
        env: Box<MetaEnvelope>,
        height: u32,
        now: Instant,
        meta_arrived_at: Instant,
        as_proposer: bool,
    ) -> Self {
        let coding = env.coding;
        Self {
            route: if as_proposer || env.is_compact() {
                None
            } else {
                super::relay::Route::configured(&coding, env.proposer_node, now)
            },
            compact_work: None,
            hint_check: None,
            part_tree: None,
            layout: OnceCell::new(),
            pieces: match (&env.compact, &env.manifest) {
                (None, Some(manifest)) => super::split::Pieces::new(manifest.clone(), &coding),
                _ => None,
            },
            piece_hits: Vec::new(),
            early_lacks: BTreeMap::new(),
            asks: Asks::default(),
            demanded: BTreeMap::new(),
            rebuild_lacks: None,
            pool_body: None,
            local_body: None,
            fragments: BTreeMap::new(),
            slice_proposer: false,
            meta: env,
            height,
            as_proposer,
            stream_parts: !as_proposer
                && super::compact::private_switch("WAVE_STREAM_VERIFY")
                && super::compact::private_switch("WAVE_STREAM_PARTS"),
            enc_id: encoding_id(&coding),
            stripes: (0..coding.stripes)
                .map(|stripe| StripeState::new(&coding, stripe))
                .collect(),
            phase: BlockPhase::Collecting,
            repair_round: 0,
            last_progress: None,
            reconstruction_deadline: now + RECONSTRUCTION_DEADLINE,
            done_peers: HashSet::new(),
            retired_sessions: HashSet::new(),
            verify_work_id: None,
            from_pool: false,
            verify_deadline: None,
            parent_hash: None,
            body_claimed: false,
            block_done_notified: false,
            part_charges: HashMap::new(),
            pending_bytes_cache: super::compact::private_switch("WAVE_CHARGE_CACHE").then_some(0),
            stored_charge: 0,
            regenerated_bytes: 0,
            meta_arrived_at,
            first_part_at: None,
            first_part_stored: false,
            have_group: Vec::new(),
            have_deadline: None,
            duplicates: 0,
            tiebreak_seed: 0,
        }
    }

    /// Charges `bytes` for a copy of part `index` from a session before
    /// its proof, and counts the copy as verifying.
    fn add_charge(&mut self, charge: (u32, NodeId, u64), bytes: u64) {
        let old = self.part_charges.insert(charge, bytes);
        if let Some(total) = &mut self.pending_bytes_cache {
            *total = *total - old.unwrap_or(0) + bytes;
        }
        if old.is_some() {
            return;
        }
        if let Some((stripe, slot)) = self.meta.coding.split_index(charge.0) {
            if let Some(st) = self.stripes.get_mut(stripe as usize) {
                *st.verifying.entry(slot).or_default() += 1;
                // The copy crossed the link. Proof queue time belongs to us.
                if st
                    .incoming
                    .get(&slot)
                    .is_some_and(|p| p.sender == (charge.1, charge.2))
                {
                    st.incoming.remove(&slot);
                }
                if st
                    .rescued
                    .get(&slot)
                    .is_some_and(|r| r.sender == (charge.1, charge.2))
                {
                    st.rescued.remove(&slot);
                }
            }
        }
    }

    /// Releases a copy's charge. Returns its bytes and whether it was the
    /// slot's last verifying copy, if the copy was charged.
    fn take_charge(&mut self, charge: (u32, NodeId, u64)) -> Option<(u64, bool)> {
        let bytes = self.part_charges.remove(&charge)?;
        if let Some(total) = &mut self.pending_bytes_cache {
            *total -= bytes;
        }
        let mut last = false;
        if let Some((stripe, slot)) = self.meta.coding.split_index(charge.0) {
            if let Some(st) = self.stripes.get_mut(stripe as usize) {
                if let Some(count) = st.verifying.get_mut(&slot) {
                    *count -= 1;
                    if *count == 0 {
                        st.verifying.remove(&slot);
                        last = true;
                    }
                }
            }
        }
        Some((bytes, last))
    }

    /// Peer part bytes this block holds against the part buffer budget.
    fn charged_bytes(&self) -> u64 {
        self.pending_bytes_cache
            .unwrap_or_else(|| self.part_charges.values().sum::<u64>())
            + self.stored_charge
    }

    /// The descriptor that `PublishAdmitted` and session rejoin send to peers.
    fn admitted(&self) -> AdmittedBlock {
        AdmittedBlock {
            block_id: self.meta.block_id,
            coding: self.meta.coding,
            proposer_node: self.meta.proposer_node,
            header_meta: self.meta.header_meta(),
            as_proposer: self.as_proposer,
            have_group: self.have_group.clone(),
            have_deadline: self.have_deadline,
        }
    }

    /// Announces `BlockDone` once, after canonical assembly or commit.
    fn notify_done(&mut self, now: Instant, step: &mut BlockStep) {
        if !self.block_done_notified {
            self.block_done_notified = true;
            step.outputs.push(BlockOutput::NotifyBlockDone {
                block_id: self.meta.block_id,
            });
            step.events.push(BlockEvent::Assembled {
                block_id: self.meta.block_id,
                since_meta: now.saturating_duration_since(self.meta_arrived_at),
            });
        }
    }

    /// Whether peers still need to hear of each part and stripe that gets ready. Any peer of a
    /// compact block pulls every part from a node that sent `BlockDone`.
    fn announces_parts(&self) -> bool {
        !self.block_done_notified || !self.meta.is_compact()
    }

    /// Drops what this node pulls slices with.
    fn drop_slices(&mut self) {
        self.local_body = None;
        self.fragments = BTreeMap::new();
    }

    /// Drops the parts, charges, and header bytes a retired block no longer
    /// needs. It keeps its identity and coding.
    fn drop_buffers(&mut self) {
        for st in &mut self.stripes {
            st.clear_buffers();
        }
        self.part_charges.clear();
        if let Some(total) = &mut self.pending_bytes_cache {
            *total = 0;
        }
        self.stored_charge = 0;
        self.regenerated_bytes = 0;
        self.meta.header_bytes = Vec::new();
        self.meta.compact = None;
        self.meta.manifest = None;
        self.pieces = None;
        self.hint_check = None;
        self.part_tree = None;
        self.layout = OnceCell::new();
        self.piece_hits = Vec::new();
        self.early_lacks = BTreeMap::new();
        self.compact_work = None;
        self.rebuild_lacks = None;
        self.pool_body = None;
        self.drop_slices();
        self.retired_sessions.clear();
        self.meta.binding.coinbase = Vec::new();
        self.meta.binding.txid_siblings = Vec::new();
        self.meta.binding.auth_siblings = Vec::new();
    }

    fn all_stripes_assemblable(&self) -> bool {
        self.stripes.iter().all(|s| s.assemblable)
    }

    /// When the block was admitted: the reconstruction deadline never moves
    /// (`bpv1-57`).
    fn admitted_at(&self) -> Instant {
        self.reconstruction_deadline
            .checked_sub(RECONSTRUCTION_DEADLINE)
            .unwrap_or(self.reconstruction_deadline)
    }

    /// When `st` stalls: `base × 2^r` after the stripe's own clock, where
    /// `r` counts the repair rounds the stripe itself stalled into, or after
    /// [`Self::parts_expected_at`] before the stripe stored a part or repaired.
    /// Parts and stalls of another stripe never move a stripe's clock or
    /// interval.
    fn stripe_stall_at(&self, st: &StripeState, base: Duration) -> Instant {
        let shift = u32::from(st.repair_round);
        let mult = 1u32.checked_shl(shift.min(16)).unwrap_or(u32::MAX);
        let expected = self.parts_expected_at();
        let clock = st.last_part_at.map_or(expected, |last| last.max(expected));
        clock + base.saturating_mul(mult)
    }

    /// The tree gives pushes a head start. The release tick replans every
    /// collecting stripe, including offers that arrived during that time.
    fn defers_pulls(&self, now: Instant) -> bool {
        self.route.as_ref().is_some_and(|route| route.waiting(now))
    }

    /// Start the stall clock after the compact rebuild and any tree push
    /// interval. The reconstruction deadline still runs from admission.
    fn parts_expected_at(&self) -> Instant {
        let rebuild = self
            .meta
            .is_compact()
            .then(|| rebuild_time(&self.meta.coding));
        let expected = self.admitted_at() + rebuild.unwrap_or_default();
        self.route
            .as_ref()
            .map_or(expected, |route| expected.max(route.release_at()))
    }

    /// The source slots of `stripe` that the running compact job can't fill.
    /// `None` when no job is known to fill the others: its lookup has not
    /// ended, it is done, or the stripe stalled and no longer trusts it.
    fn rebuild_lacks_in(&self, stripe: u32) -> Option<Vec<u32>> {
        self.compact_work?;
        // Widening u32 to usize is lossless on supported targets.
        if self.stripes.get(stripe as usize)?.repair_round > 0 {
            return None;
        }
        let coding = self.meta.coding;
        let lacks = self.rebuild_lacks.as_ref()?.iter();
        Some(
            lacks
                .map(|part| coding.source_slot(*part))
                .filter_map(|(s, slot)| (s == stripe as usize).then_some(slot as u32))
                .collect(),
        )
    }

    /// Whether this node may ask the proposer for any part it lacks, before a
    /// repair. Every receiver can lack the same parts, because their
    /// transactions went into the block before the network had seen them. So a
    /// receiver asks for at most two parts per stripe: one transaction can
    /// span two, and `n` receivers then ask for no more than two coded copies
    /// of the block. With more to fetch it waits for its peers and the
    /// proposer's seeds. Slices count by their bytes.
    fn asks_proposer(&self) -> bool {
        if self.slice_proposer && self.local_body.is_some() {
            return true;
        }
        let k = self.meta.coding.k;
        let mut lacks = 0;
        for (stripe, st) in (0..).zip(&self.stripes) {
            if st.collecting() {
                lacks += match self.rebuild_lacks_in(stripe) {
                    Some(slots) => slots.iter().filter(|&&slot| !st.has(slot, k)).count(),
                    // Widening u32 to usize is lossless on supported targets.
                    None => k.saturating_sub(st.held_count) as usize,
                };
            }
        }
        let allowed = self.stripes.len().saturating_mul(2);
        match &self.local_body {
            Some(local) => {
                // Widening usize to u64 is lossless on supported targets.
                (lacks as u64).saturating_mul(local.mean_gap())
                    <= (allowed as u64).saturating_mul(u64::from(self.meta.coding.part_bytes))
            }
            None => lacks <= allowed,
        }
    }

    /// When the next repair round starts: the earliest stall among the
    /// stripes that still collect, or `None` once every stripe is decoding or
    /// assemblable.
    fn stall_at(&self, base: Duration) -> Option<Instant> {
        self.stripes
            .iter()
            .filter(|st| st.collecting())
            .map(|st| self.stripe_stall_at(st, base))
            .min()
    }

    fn retained_part_count(&self) -> usize {
        self.stripes
            .iter()
            .map(|s| s.held.iter().filter(|p| p.is_some()).count())
            .sum()
    }
}

/// Releases the body claim that metadata took when it entered admission
/// (06 §6). Every admitting entry holds one, until it becomes an admitted
/// block or leaves admission.
fn release_admission_claim(step: &mut BlockStep, block_id: block::Hash, reason: ClaimRelease) {
    step.outputs
        .push(BlockOutput::ReleaseBodyClaim { block_id, reason });
}

/// Tells the peer that delivered `block_id`'s `HeaderMeta` that it was
/// rejected or expired without fault.
fn reject_meta(step: &mut BlockStep, block_id: block::Hash, peer: NodeId, session_gen: u64) {
    step.outputs.push(BlockOutput::MetaRejected {
        block_id,
        peer,
        session_gen,
    });
}

/// Rejects the metadata for every session in `later`.
fn reject_later(step: &mut BlockStep, block_id: block::Hash, later: &LaterCopies) {
    for (peer, session_gen) in later.sessions() {
        reject_meta(step, block_id, peer, session_gen);
    }
}

/// Closes with row 4 the first sender `from` of a failed envelope and every
/// later session whose copy equals it, and takes the oldest alternate
/// envelope with its senders out of `later`; the other alternates wait
/// behind it in arrival order. Rejects the unkept senders when the entry
/// kept no alternate.
fn close_failed_copies(
    block_id: block::Hash,
    from: (NodeId, u64),
    later: &mut LaterCopies,
    step: &mut BlockStep,
) -> Option<(Box<MetaEnvelope>, Vec<(NodeId, u64)>)> {
    for (peer, session_gen) in std::iter::once(from).chain(later.same.drain(..)) {
        step.outputs.push(BlockOutput::ClosePeer {
            peer,
            session_gen,
            row: Bpv1CloseRow::Row4BadMetaOrCommitment,
        });
    }
    let alternate = later.alternates.pop_front();
    if alternate.is_none() {
        for &(peer, session_gen) in &later.unkept {
            reject_meta(step, block_id, peer, session_gen);
        }
    }
    alternate
}

/// Splits an alternate's `senders` into the first sender, who now owns the
/// entry, and the sessions whose copy equals it.
fn promote_alternate(senders: Vec<(NodeId, u64)>, later: &mut LaterCopies) -> (NodeId, u64) {
    let mut senders = senders.into_iter();
    let first = senders
        .next()
        .expect("an alternate envelope keeps at least one live sender");
    later.same = senders.collect();
    first
}

/// Whether metadata that would wait for its parent retries header admission
/// instead: the best header moved since its admission started, so header
/// sync may have admitted the parent or the header itself, and no wake
/// reached the entry. A retry starts only after a move and before the
/// entry's deadline, so retries stay bounded.
fn retries_admission(
    started_at_moves: u64,
    best_moves: u64,
    parked_at: Instant,
    now: Instant,
) -> bool {
    started_at_moves != best_moves && now.saturating_duration_since(parked_at) < PENDING_META_AGE
}

/// Returns the next work identity from `counter`, skipping zero.
fn alloc_work_id(counter: &mut u64) -> WorkId {
    let id = WorkId(*counter);
    *counter = counter.wrapping_add(1).max(1);
    id
}

// A retained source part owns its padded bytes and one hash per proof level.
fn local_part_charge(coding: &Coding) -> u64 {
    // A validated tree has at most W2_MAX_PROOF_DEPTH levels.
    u64::from(coding.part_bytes) + 32 * coding.tree_depth() as u64
}

enum Delivery {
    Peer {
        from_peer: NodeId,
        session_gen: u64,
        auth: PartAuth,
    },
    Local {
        charge: u64,
    },
}

/// Pure node-wide BPv1 block coordinator.
#[derive(Clone, Debug)]
pub struct BlockTable {
    config: BlockConfig,
    next_work_id: u64,
    // A separate scratch budget prevents a stalled job from starving network parts.
    // Keep its charge until completion even if the block retires first.
    compact_jobs: HashMap<WorkId, (block::Hash, u64)>,
    top: u32,
    /// Height of the verified tip. Metadata more than `PROPAGATION_DEPTH` above it belongs to
    /// block sync (`bpv1-76`).
    verified: u32,
    /// Hash of the verified tip. A block whose parent it is commits next
    /// (`bpv1-83`, `bpv1-84`).
    verified_hash: Option<block::Hash>,
    paths: PeerPaths,
    /// Metadata currently in `HeaderAdmission` or `VerifyCommitment`.
    admitting: HashMap<block::Hash, AdmittingEntry>,
    /// The envelope bytes of entries that left `admitting` while their
    /// commitment check ran, by the check's work. The check holds a copy of
    /// the envelope, so the bytes stay charged until its verdict.
    admitting_checks: HashMap<WorkId, usize>,
    /// Index from `WorkId` to `block_id` for O(1) stale-work filtering.
    work_to_block: HashMap<WorkId, block::Hash>,
    /// Metadata whose parent header is missing, while its unknown-parent
    /// checks run and then while it waits for the parent (`bpv1-11`).
    pending: HashMap<block::Hash, PendingMetaEntry>,
    /// Current byte charge of `pending`, plus the bytes in `pending_checks`.
    pending_bytes: usize,
    /// The envelope bytes of entries that left `pending` while their
    /// unknown-parent checks ran, by the checks' work. The checks hold a copy
    /// of the envelope, so the bytes stay charged until their verdict.
    pending_checks: HashMap<WorkId, usize>,
    /// Admitted (and retired-in-window) blocks.
    blocks: HashMap<block::Hash, ActiveBlock>,
    /// The parts that peers wait for from this node.
    subscribers: Subscribers,
    /// The inputs of each stripe job that has not reported, by work.
    stripe_jobs: HashMap<WorkId, StripeJobInputs>,
    /// Verifier work of retired blocks whose verdict has not arrived. Each
    /// still holds an assembled block's lease, so it keeps a slot from peer
    /// blocks until its verdict (mem-5).
    owed_verdicts: HashSet<WorkId>,
    /// Count of best-header moves (`ParentAdmitted`). A move during an
    /// entry's admission or checks wakes nothing for it, so the entry retries
    /// admission instead of parking.
    best_moves: u64,
    /// The window [`Self::take_window_change`] last returned.
    published_window: Option<Bpv1Window>,
}

/// Effects that adjacent inserts can plan together before the next driver barrier.
#[derive(Default)]
pub(super) struct InsertPlans {
    pub count: usize,
    peers: Vec<NodeId>,
    stripes: Vec<(block::Hash, u32)>,
}

impl BlockTable {
    /// Creates a fresh empty block table.
    pub fn new(config: BlockConfig) -> Self {
        Self {
            config,
            next_work_id: 1,
            compact_jobs: HashMap::default(),
            top: 0,
            verified: 0,
            verified_hash: None,
            paths: PeerPaths::new().with_max_loss_ppm(config.holder_max_loss_ppm),
            admitting: HashMap::new(),
            admitting_checks: HashMap::new(),
            work_to_block: HashMap::new(),
            pending: HashMap::new(),
            pending_bytes: 0,
            pending_checks: HashMap::new(),
            blocks: HashMap::new(),
            subscribers: Subscribers::default(),
            stripe_jobs: HashMap::new(),
            owed_verdicts: HashSet::new(),
            best_moves: 0,
            published_window: None,
        }
    }

    /// The heights whose bodies BPv1 may fetch, and how long native block
    /// sync reserves a body there for BPv1's metadata.
    pub fn window(&self) -> Bpv1Window {
        Bpv1Window {
            // bpv1-7: strictly above `top - PROPAGATION_DEPTH`.
            low_exclusive: self.top.saturating_sub(PROPAGATION_DEPTH),
            // bpv1-76: at most `PROPAGATION_DEPTH` above the verified tip.
            high_inclusive: self.verified.saturating_add(PROPAGATION_DEPTH),
            grace: self
                .paths
                .median_rtt()
                .saturating_mul(2)
                .saturating_add(META_GRACE_FLOOR)
                .min(META_GRACE_MAX),
        }
    }

    /// Returns [`Self::window`] if it changed since the last call. The IO
    /// shell publishes it to native block sync before it runs the step's
    /// outputs.
    pub fn take_window_change(&mut self) -> Option<Bpv1Window> {
        let window = self.window();
        (self.published_window != Some(window)).then(|| {
            self.published_window = Some(window);
            window
        })
    }

    /// Current known chain tip height.
    pub fn top(&self) -> u32 {
        self.top
    }

    /// Shared read-only view of [`PeerPaths`].
    pub fn paths(&self) -> &PeerPaths {
        &self.paths
    }

    /// Number of pending metadata entries waiting on missing parents.
    pub fn pending_meta_len(&self) -> usize {
        self.pending.len()
    }

    /// Number of metadata entries waiting on header or commitment admission.
    pub fn admitting_meta_len(&self) -> usize {
        self.admitting.len()
    }

    /// Current lifecycle phase of `block_id`, if admitted or retired.
    pub fn block_phase(&self, block_id: &block::Hash) -> Option<BlockPhase> {
        self.blocks.get(block_id).map(|b| b.phase)
    }

    /// The admitted [`Coding`] of `block_id`, if admitted or retired.
    #[cfg(any(test, zakura_sim))]
    pub fn block_coding(&self, block_id: &block::Hash) -> Option<Coding> {
        self.blocks.get(block_id).map(|b| b.meta.coding)
    }

    /// Returns the held [`VerifiedPart`] for `(block_id, index)`, if present.
    pub fn get_part(&self, block_id: &block::Hash, index: u32) -> Option<&VerifiedPart> {
        let block = self.blocks.get(block_id)?;
        if block.phase == BlockPhase::Retired {
            return None;
        }
        let (stripe, slot) = block.meta.coding.split_index(index)?;
        block
            .stripes
            .get(stripe as usize)?
            .held
            .get(slot as usize)?
            .as_ref()
    }

    /// Returns the immutable admitted `(Coding, part_root)` descriptor for an active
    /// (non-retired) block.
    ///
    /// Peer verification workers obtain their verification root strictly from this
    /// descriptor so an unadmitted or competing `HeaderMeta` can never substitute a root.
    pub fn admitted_descriptor(&self, block_id: &block::Hash) -> Option<(Coding, [u8; 32])> {
        let block = self.blocks.get(block_id)?;
        if block.phase == BlockPhase::Retired {
            return None;
        }
        Some((block.meta.coding, block.meta.part_root))
    }

    /// A same-group push in the private 62-stripe tree can compete for this writer.
    pub(super) fn local_tree_height(&self, id: &block::Hash, peer: &NodeId) -> Option<u32> {
        let active = self.blocks.get(id)?;
        (active.phase != BlockPhase::Retired
            && active.meta.coding.stripes == 62
            && active.route.as_ref()?.local_destination(peer))
        .then_some(active.height)
    }

    /// Snapshot of currently active (non-retired) admitted blocks so a newly joined
    /// or reconnected peer session learns active descriptors.
    pub fn active_admitted_blocks(&self) -> Vec<(AdmittedBlock, Vec<u32>)> {
        self.blocks
            .values()
            .filter(|b| b.phase != BlockPhase::Retired)
            .map(|b| {
                let mut ready = Vec::new();
                for (s, st) in b.stripes.iter().enumerate() {
                    for (slot, part) in st.held.iter().enumerate() {
                        if part.is_some() {
                            if let Some(idx) = b.meta.coding.wire_index(s as u32, slot as u32) {
                                ready.push(idx);
                            }
                        }
                    }
                }
                (b.admitted(), ready)
            })
            .collect()
    }

    /// The manifest that checks metadata piece `piece` of `block_id`, if the
    /// block still needs the piece.
    pub(super) fn wants_hints(
        &self,
        block_id: &block::Hash,
        piece: usize,
    ) -> Option<super::split::Manifest> {
        let pieces = self.blocks.get(block_id)?.pieces.as_ref()?;
        pieces.wants(piece).cloned()
    }

    /// What a peer needs to get the metadata pieces of `block_id` from this
    /// node, once it holds all of them.
    pub(super) fn split_hints(
        &self,
        block_id: &block::Hash,
    ) -> Option<(super::split::Manifest, super::compact::Compact)> {
        let meta = &self.blocks.get(block_id)?.meta;
        meta.manifest.clone().zip(meta.compact.clone())
    }

    /// The node that an admitted block's coinbase names as its proposer.
    pub(super) fn proposer_of(&self, block_id: &block::Hash) -> Option<NodeId> {
        Some(self.blocks.get(block_id)?.meta.proposer_node)
    }

    #[cfg(all(test, not(zakura_sim)))]
    pub(super) fn envelope(&self, block_id: &block::Hash) -> Option<MetaEnvelope> {
        Some(*self.blocks.get(block_id)?.meta.clone())
    }

    /// The layout of an admitted block, to serve slices of its parts. The block
    /// keeps it for the next request.
    pub(super) fn layout(&self, block_id: &block::Hash) -> Option<Arc<Layout>> {
        let block = self.blocks.get(block_id)?;
        if block.layout.get().is_none() {
            let layout = Layout::new(&block.meta.coding, block.meta.compact.as_ref()?)?;
            let _ = block.layout.set(Arc::new(layout));
        }
        block.layout.get().cloned()
    }

    /// What this node's pool held of a block, if peers may ask for it.
    pub(super) fn pool_body(&self, block_id: &block::Hash) -> Option<Arc<LocalBody>> {
        let block = self.blocks.get(block_id);
        block
            .filter(|_| self.config.pool_slices)?
            .local_body
            .clone()
    }

    /// The metadata pieces of `block_id` that this node relays so far.
    pub(super) fn held_hints(&self, block_id: &block::Hash) -> Vec<PieceFrame> {
        if let Some((manifest, compact)) = self.split_hints(block_id) {
            return manifest.frames(*block_id, &compact);
        }
        if self.config.hint_mode != HintMode::Forward {
            return Vec::new();
        }
        let Some(block) = self.blocks.get(block_id) else {
            return Vec::new();
        };
        match (&block.pieces, &block.hint_check, &block.meta.manifest) {
            (Some(pieces), ..) => pieces.frames(*block_id),
            // Each piece is verified. Only their joined table is not.
            (None, Some((_, compact)), Some(manifest)) => manifest.frames(*block_id, compact),
            _ => Vec::new(),
        }
    }

    /// Charges `bytes` of a peer part frame, plus the zeros that pad its
    /// payload to `S`, against the part buffer budget before
    /// proof and returns the block's [`PartProofKey`] to verify the part
    /// against.
    ///
    /// The IO shell calls this when it accepts a part prefix, because it needs
    /// the answer before it starts proof work. A later `InsertPart` stores the
    /// part under the charge or releases it; `ReleasePartCharge` releases it
    /// after a failed proof; retirement releases every charge of the block. A
    /// repeated charge for the same `(index, from_peer, session_gen)` replaces
    /// the earlier one.
    pub fn charge_part(
        &mut self,
        now: Instant,
        block_id: &block::Hash,
        index: u32,
        from_peer: NodeId,
        session_gen: u64,
        bytes: u64,
    ) -> Result<PartProofKey, PartRefusal> {
        let charged = self.part_buffer_bytes();
        let budget = self.config.part_buffer_bytes;
        let block = self
            .blocks
            .get_mut(block_id)
            .filter(|b| b.phase != BlockPhase::Retired)
            .ok_or(PartRefusal::NotAdmitted)?;
        // 03 §4: the charge covers the part padded to `S`, not only its wire bytes.
        let padding = block
            .meta
            .coding
            .wire_len(index)
            .map_or(0, |len| block.meta.coding.part_bytes.saturating_sub(len));
        let bytes = bytes.saturating_add(u64::from(padding));
        let charge = (index, from_peer, session_gen);
        let replaced = block.part_charges.get(&charge).copied().unwrap_or(0);
        if charged - replaced + bytes > budget {
            return Err(PartRefusal::LocalCapacity);
        }
        block.add_charge(charge, bytes);
        block.first_part_at.get_or_insert(now);
        Ok(PartProofKey {
            coding: block.meta.coding,
            part_root: block.meta.part_root,
            enc_id: block.enc_id,
        })
    }

    /// Peer part bytes charged against the part buffer budget: in flight,
    /// stored, or held by a retired block's stripe job.
    pub fn part_buffer_bytes(&self) -> u64 {
        self.blocks
            .values()
            .map(ActiveBlock::charged_bytes)
            .sum::<u64>()
            .saturating_add(self.retired_job_bytes())
    }

    /// The part charges that stripe jobs of retired blocks hold.
    fn retired_job_bytes(&self) -> u64 {
        self.stripe_jobs
            .values()
            .filter(|job| job.retired)
            .map(|job| job.charge)
            .sum()
    }

    /// Bytes the table retains: part charges, including the parts that a
    /// retired block's stripe jobs hold, pending and admitting metadata
    /// with their alternates, the envelopes that running checks hold after
    /// their entries left, each admitted block's `HeaderMeta`, the parts
    /// of blocks this node proposed, which it stores without a charge, and
    /// the parts its stripe jobs regenerated.
    pub fn retained_bytes(&self) -> u64 {
        let blocks = self
            .blocks
            .values()
            .filter(|block| block.phase != BlockPhase::Retired)
            .map(|block| {
                // Widening usize to u64 is lossless on supported targets.
                let pieces = block.pieces.as_ref().map_or(0, |pieces| pieces.len());
                let checking = block
                    .hint_check
                    .as_ref()
                    .map_or(0, |(_, compact)| compact.0.len());
                let meta = (block.meta.estimated_bytes() + pieces + checking) as u64;
                let tree = block
                    .part_tree
                    .as_ref()
                    .map_or(0, |_| PartTree::max_bytes(&block.meta.coding));
                // Widening usize to u64 is lossless on supported targets.
                let layout = block.layout.get().map_or(0, |layout| layout.bytes()) as u64;
                let local = if block.as_proposer {
                    block.meta.coding.encoded_bytes()
                } else {
                    // Fragments fill parts that no job regenerated yet, so both
                    // stay within one encoding.
                    let fragments = block.fragments.values().flatten();
                    let bytes: usize = fragments.map(|held| held.len()).sum();
                    block.regenerated_bytes.saturating_add(bytes as u64)
                };
                block
                    .charged_bytes()
                    .saturating_add(meta)
                    .saturating_add(tree)
                    .saturating_add(layout)
                    .saturating_add(local)
            })
            .fold(self.retired_job_bytes(), u64::saturating_add);
        // Widening usize to u64 is lossless on supported targets.
        blocks.saturating_add(self.pending_bytes.saturating_add(self.admitting_bytes()) as u64)
    }

    /// The most blocks that hold an assembled block while their verdict is
    /// owed: up to `max_concurrent_blocks` live blocks, plus each block above
    /// the next height that a next block displaces (`bpv1-83`).
    ///
    /// A peer block takes a slot only while live and owed blocks together
    /// stay below `max_concurrent_blocks`, so at most that many blocks sit
    /// above the next height to be displaced, each at most once. A local
    /// solve assembles nothing.
    pub fn max_owed_verdicts(config: &BlockConfig) -> usize {
        config.max_concurrent_blocks.saturating_mul(2)
    }

    /// The most bytes [`Self::retained_bytes`] reaches under `config`: the part
    /// buffer budget, the pending and admitting metadata budgets, and, for
    /// every concurrent block, a largest `HeaderMeta`, the part tree if this
    /// node keeps it, and a largest encoding. That encoding holds this node's own block's parts, or the
    /// parts a peer block's stripe jobs regenerated, which never exceed the
    /// block's encoded bytes.
    pub fn retained_bound(config: &BlockConfig) -> u64 {
        let coding = config.profile.max_coding();
        // The part tree, and the layout that serves slices of the parts.
        let tree = match config.tree_use {
            TreeUse::Check => 0,
            TreeUse::Keep | TreeUse::Pull => {
                PartTree::max_bytes(&coding).saturating_add(Layout::MAX_BYTES)
            }
        };
        // Widening usize to u64 is lossless on supported targets.
        let per_block = (MetaEnvelope::MAX_ESTIMATED_BYTES as u64)
            .saturating_add(tree)
            .saturating_add(coding.encoded_bytes());
        config
            .part_buffer_bytes
            .saturating_add(MAX_PENDING_META_BYTES as u64)
            .saturating_add(MAX_ADMITTING_META_BYTES as u64)
            .saturating_add((config.max_concurrent_blocks as u64).saturating_mul(per_block))
    }

    /// The `Propagation` lease that covers [`Self::retained_bytes`]: the
    /// retained bytes rounded up to a whole largest block's parts, so the IO
    /// shell resizes its lease a few times per block, not once per part, and
    /// never past [`Self::retained_bound`].
    pub fn lease_bytes(&self) -> u64 {
        let step = self.config.profile.max_coding().encoded_bytes().max(1);
        self.retained_bytes()
            .div_ceil(step)
            .saturating_mul(step)
            .min(Self::retained_bound(&self.config))
    }

    /// Returns the number of retained parts across all non-retired blocks.
    pub fn retained_part_count(&self) -> usize {
        self.blocks
            .values()
            .map(ActiveBlock::retained_part_count)
            .sum()
    }

    /// Returns the earliest timer deadline across pending metadata and active blocks.
    pub fn next_deadline(&self) -> Option<Instant> {
        let pending = self
            .pending
            .values()
            .map(|entry| entry.received_at + PENDING_META_AGE);
        let verifying = self
            .blocks
            .values()
            .filter(|b| b.phase == BlockPhase::Verifying)
            .filter_map(|b| b.verify_deadline);
        let blocks = self
            .blocks
            .values()
            .filter(|b| b.phase == BlockPhase::Collecting)
            .flat_map(|b| {
                [
                    Some(b.reconstruction_deadline),
                    b.route.as_ref().and_then(|r| r.next_release()),
                    b.stall_at(stall_base(&self.paths, &b.meta.coding)),
                    b.asks.next_deadline(),
                    b.stripes
                        .iter()
                        .flat_map(|st| st.incoming.values().map(|p| p.late_at))
                        .min(),
                ]
                .into_iter()
                .flatten()
            });
        let rescued = self
            .blocks
            .values()
            .filter(|b| matches!(b.phase, BlockPhase::Collecting | BlockPhase::Verifying))
            .flat_map(|b| &b.stripes)
            .flat_map(|st| st.rescued.values().filter_map(|r| r.late_at));
        pending.chain(verifying).chain(blocks).chain(rescued).min()
    }

    /// Executes one synchronous state transition.
    pub fn step(&mut self, now: Instant, input: BlockInput) -> BlockStep {
        let mut step = BlockStep::default();
        self.paths.tick(now);
        self.step_input(now, input, &mut step, None);
        step
    }

    fn record_misses(&mut self, now: Instant, step: &BlockStep) {
        // A late pull or push demotes its supplier at once. One
        // deadline is one miss: the slots of one late `Want` or push batch,
        // and the batch's `PushLate`, count once per peer.
        let mut late: Vec<NodeId> = step
            .events
            .iter()
            .filter_map(|event| match event {
                BlockEvent::PullLate { peer, .. } | BlockEvent::PushLate { peer, .. } => {
                    Some(*peer)
                }
                _ => None,
            })
            .collect();
        late.sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        late.dedup();
        for peer in late {
            self.paths.record_miss(peer, now);
        }
    }

    pub(super) fn defer_insert(
        &mut self,
        now: Instant,
        input: BlockInput,
        plans: &mut InsertPlans,
    ) -> BlockStep {
        debug_assert!(matches!(input, BlockInput::InsertPart { .. }));
        let mut step = BlockStep::default();
        self.paths.tick(now);
        self.step_input(now, input, &mut step, Some(plans));
        step
    }

    fn step_input(
        &mut self,
        now: Instant,
        input: BlockInput,
        step: &mut BlockStep,
        defer: Option<&mut InsertPlans>,
    ) {
        match input {
            BlockInput::TipHeight { height, hash } => {
                self.verified = height;
                self.verified_hash = Some(hash);
                self.raise_top(height, step);
                self.resubmit_parked(now, step);
            }
            BlockInput::ParentAdmitted { hash, height } => {
                self.best_moves = self.best_moves.wrapping_add(1);
                self.raise_top(height, step);
                self.wake_pending(now, hash, step);
            }
            BlockInput::MetaReceived {
                envelope,
                from_peer,
                session_gen,
            } => {
                self.handle_meta_received(now, envelope, from_peer, session_gen, step);
            }
            BlockInput::HeaderAdmitted { work_id, result } => {
                self.handle_header_admitted(now, work_id, result, step);
            }
            BlockInput::UnknownParentChecked { work_id, verdict } => {
                self.handle_unknown_parent_checked(now, work_id, verdict, step);
            }
            BlockInput::CommitmentChecked {
                work_id,
                ok,
                tree,
                peers,
                rng_seed,
            } => {
                let tree = ok.then_some(tree);
                self.handle_commitment_checked(now, work_id, tree, &peers, rng_seed, step);
            }
            BlockInput::BlockAdmittedLocal {
                height,
                envelope,
                parts,
            } => {
                self.handle_block_admitted_local(now, height, envelope, parts, step);
            }
            BlockInput::PushFlagged {
                peer,
                session_gen,
                block_id,
                indices,
                relay,
                live,
            } => {
                self.handle_push_flagged(peer, block_id, &indices, relay, step);
                // A session that is no longer live can't deliver, so its
                // flag expects nothing and never takes a slot (bpv1-89).
                if live {
                    self.expect_incoming(now, (peer, session_gen), block_id, &indices);
                }
            }
            BlockInput::PathsObservedBatch { estimates } => self.paths.observe_batch(estimates),
            BlockInput::RateSample { peer, sample } => {
                self.paths.record_sample(peer, sample);
            }
            BlockInput::MetaSessionEnded { peer, session_gen } => {
                self.forget_meta_session((peer, session_gen));
            }
            BlockInput::SessionEnded {
                peer,
                session_gen,
                peer_states,
            } => {
                let own = self.handle_session_ended(now, (peer, session_gen), &peer_states);
                self.plan_freed(now, peer, &own, &peer_states, step);
            }
            BlockInput::PeerBlockDone {
                peer,
                block_id,
                peer_states,
            } => {
                self.handle_peer_block_done(now, peer, block_id, &peer_states, step);
            }
            BlockInput::Interest {
                session,
                interest,
                peer_states,
            } => self.handle_interest(now, session, interest, &peer_states, step),
            BlockInput::PeerAnnounced {
                peer,
                block_id,
                indices,
                peer_states,
            } => {
                self.handle_peer_announced(now, peer, block_id, &indices, &peer_states, step);
            }
            BlockInput::PlanPulls {
                peer,
                block_id,
                stripe,
                peer_states,
            } => {
                self.plan_freed(now, peer, &[(block_id, stripe)], &peer_states, step);
            }
            BlockInput::ReleaseClaims {
                peer,
                session_gen,
                block_id,
                stripe,
                slots,
                reason,
                peer_states,
            } => {
                if reason == ReleaseReason::Retired
                    && peer_states
                        .iter()
                        .any(|ps| ps.peer == peer && ps.session_gen == session_gen)
                {
                    if let Some(block) = self.blocks.get_mut(&block_id) {
                        block.retired_sessions.insert((peer, session_gen));
                    }
                }
                // A release frees the session's room even when the table
                // already dropped the claim, as a repair round does.
                let released = self.handle_release_claims(
                    (peer, session_gen),
                    block_id,
                    stripe,
                    &slots,
                    reason,
                    step,
                );
                // A local refusal frees no transport capacity. The same snapshot
                // could grant the same slots forever. Retry on a tick or new room.
                if reason == ReleaseReason::Refused
                    && peer_states
                        .iter()
                        .any(|ps| ps.peer == peer && ps.session_gen == session_gen)
                {
                    return;
                }
                if reason == ReleaseReason::Late {
                    self.record_misses(now, step);
                }
                let own: &[(block::Hash, u32)] = if released { &[(block_id, stripe)] } else { &[] };
                self.plan_freed(now, peer, own, &peer_states, step);
            }
            BlockInput::PartUnjoined {
                peer,
                session_gen,
                block_id,
                index,
                fragment,
                peer_states,
            } => {
                let session = (peer, session_gen);
                let own = self.handle_part_unjoined(session, block_id, index, fragment);
                self.plan_freed(now, peer, own.as_slice(), &peer_states, step);
            }
            BlockInput::HintsVerified { block_id, frame } => {
                self.handle_hints_verified(block_id, frame, step);
            }
            BlockInput::HintsRefused {
                block_id,
                peer_states,
            } => {
                self.finish_hints(now, block_id, &peer_states, step);
            }
            BlockInput::HintsChecked {
                block_id,
                work_id,
                tree,
                peer_states,
            } => {
                let Some(block) = self.blocks.get_mut(&block_id) else {
                    return;
                };
                if block.hint_check.as_ref().map(|(id, _)| *id) != Some(work_id) {
                    return;
                }
                let tree_use = self.config.tree_use;
                let checked = block.hint_check.take().map(|(_, compact)| compact);
                if let Some(tree) = tree {
                    block.meta.compact = checked;
                    block.part_tree = (tree_use != TreeUse::Check).then_some(tree);
                }
                self.finish_hints(now, block_id, &peer_states, step);
            }
            BlockInput::HintsLookedUp {
                block_id,
                hits,
                peer_states,
            } => {
                self.handle_hints_looked_up(now, block_id, hits, &peer_states, step);
            }
            BlockInput::PoolBodyFound {
                work_id,
                body,
                peer_states,
            } => {
                self.handle_pool_body(now, work_id, body, &peer_states, step);
            }
            BlockInput::CompactDone {
                work_id,
                parts,
                peer_states,
            } => {
                self.install_compact(now, work_id, parts, &peer_states, step);
            }
            BlockInput::InsertPart {
                block_id,
                part,
                from_peer,
                session_gen,
                auth,
                peer_states,
            } => {
                // A part frees its session's room whether or not it is stored.
                let own = self
                    .handle_insert_part(
                        now,
                        block_id,
                        part,
                        Delivery::Peer {
                            from_peer,
                            session_gen,
                            auth,
                        },
                        step,
                    )
                    .map(|stripe| (block_id, stripe));
                // The insert has stored the part and started any relay or decode.
                // Skip the next session snapshot and credit scan only if no
                // competing block can spend the freed room.
                if self
                    .blocks
                    .get(&block_id)
                    .is_some_and(|b| b.defers_pulls(now))
                    && !self
                        .blocks
                        .values()
                        .any(|b| b.phase == BlockPhase::Collecting && !b.defers_pulls(now))
                {
                    return;
                }
                if let Some(plans) = defer {
                    plans.count += 1;
                    if !plans.peers.contains(&from_peer) {
                        plans.peers.push(from_peer);
                    }
                    if let Some(key) = own {
                        if !plans.stripes.contains(&key) {
                            plans.stripes.push(key);
                        }
                    }
                    return;
                }
                #[cfg(test)]
                let start = Instant::now();
                #[cfg(test)]
                let counts = super::service::session_replay::probe().map(|p| p.totals());
                self.plan_freed(now, from_peer, own.as_slice(), &peer_states, step);
                #[cfg(test)]
                if let Some(p) = super::service::session_replay::probe() {
                    let (a, b) = counts.unwrap();
                    let (x, y) = p.totals();
                    p.plans
                        .fetch_add(x - a, std::sync::atomic::Ordering::Relaxed);
                    p.rooms
                        .fetch_add(y - b, std::sync::atomic::Ordering::Relaxed);
                    p.sample("insert_plan", start.elapsed());
                }
            }
            BlockInput::ReleasePartCharge {
                block_id,
                index,
                from_peer,
                session_gen,
                peer_states,
            } => {
                // A failed proof of a slot's last verifying copy reopens the
                // slot, so plan its stripe again at once.
                let reopened = self.blocks.get_mut(&block_id).and_then(|block| {
                    let (_, last) = block.take_charge((index, from_peer, session_gen))?;
                    let (stripe, _) = block.meta.coding.split_index(index)?;
                    last.then_some(stripe)
                });
                if let Some(stripe) = reopened {
                    self.plan_stripes(now, block_id, &[stripe], &peer_states, step);
                }
            }
            BlockInput::StripeJobDone {
                work_id,
                block_id,
                stripe,
                result,
            } => {
                self.handle_stripe_checked(now, work_id, block_id, stripe, result, step);
            }
            BlockInput::BlockAssembled { work_id, block_id } => {
                self.handle_block_assembled(now, work_id, block_id, step);
            }
            BlockInput::VerifierVerdict {
                work_id,
                block_id,
                verdict,
            } => {
                self.handle_verifier_verdict(now, work_id, block_id, verdict, step);
            }
            BlockInput::FallbackDone { block_id } => {
                self.handle_fallback_done(block_id, step);
            }
            BlockInput::ProposedCommitFailed { block_id } => {
                self.handle_proposed_commit_failed(block_id, step);
            }
            BlockInput::Tick { peer_states } => {
                self.handle_tick(now, &peer_states, step);
            }
        }
    }

    /// Raises `top` to `height`, tells every session how far it rose, and
    /// retires the blocks that leave the window.
    fn raise_top(&mut self, height: u32, step: &mut BlockStep) {
        if height > self.top {
            step.outputs.push(BlockOutput::PublishTopRaised {
                heights: height - self.top,
            });
            self.top = height;
            self.retire_out_of_window(step);
        }
    }

    fn in_propagation_window(&self, height: u32) -> bool {
        // bpv1-7: strictly above `top - PROPAGATION_DEPTH` (excludes equality).
        height.saturating_add(PROPAGATION_DEPTH) > self.top
    }

    /// Whether BPv1 may admit a block at `height`: inside the propagation window
    /// (`bpv1-7`) and at most `PROPAGATION_DEPTH` above the verified tip (`bpv1-76`).
    ///
    /// While a node catches up, header sync runs near the network tip and raises
    /// `top` far above the verified tip. A block that high cannot commit until block
    /// sync delivers its ancestors, so block sync owns it, as legacy gossip's
    /// verified-tip lookahead does.
    fn admissible_height(&self, height: u32) -> bool {
        self.in_propagation_window(height)
            && height <= self.verified.saturating_add(PROPAGATION_DEPTH)
    }

    /// [`Self::admissible_height`], for tests that check it against
    /// [`Self::window`].
    #[cfg(test)]
    pub(super) fn would_admit_height(&self, height: u32) -> bool {
        self.admissible_height(height)
    }

    fn handle_meta_received(
        &mut self,
        arrived_at: Instant,
        envelope: Box<MetaEnvelope>,
        from_peer: NodeId,
        session_gen: u64,
        step: &mut BlockStep,
    ) {
        let block_id = envelope.block_id;
        // bpv1-10: validate the canonical coding tuple of every copy against
        // the local profile BEFORE scheduling any headerchain admission work.
        if self
            .config
            .profile
            .validate_coding(
                &envelope.coding,
                envelope.header_bytes.len(),
                envelope.binding.coinbase.len(),
            )
            .is_err()
        {
            step.outputs.push(BlockOutput::ClosePeer {
                peer: from_peer,
                session_gen,
                row: Bpv1CloseRow::Row4BadMetaOrCommitment,
            });
            return;
        }
        // An admitted block's admission reaches every session, which clears
        // its received marker, and the table never uses this copy. A session
        // that opened after the block retired never hears of it, so its copy
        // is rejected: the session then drops the peer's later data for the
        // block instead of holding it, or closing once the block is evicted.
        // The copy's coding passed the check above, so the part count the
        // session drops against stays within the profile's largest layout.
        if let Some(block) = self.blocks.get(&block_id) {
            if block.phase == BlockPhase::Retired {
                reject_meta(step, block_id, from_peer, session_gen);
            }
            return;
        }
        // A block still admitting or pending records this sender, so
        // whatever ends the entry also answers this session.
        let sender = (from_peer, session_gen);
        let admitting_room = MAX_ADMITTING_META_BYTES.saturating_sub(self.admitting_bytes());
        if let Some(entry) = self.admitting.get_mut(&block_id) {
            entry
                .later
                .record(&entry.envelope, envelope, sender, admitting_room);
            return;
        }
        let pending_room = MAX_PENDING_META_BYTES.saturating_sub(self.pending_bytes);
        if let Some(entry) = self.pending.get_mut(&block_id) {
            let charged = entry
                .later
                .record(&entry.envelope, envelope, sender, pending_room);
            step.outputs.push(BlockOutput::MetaNeedsParent {
                block_id,
                peer: from_peer,
                session_gen,
            });
            self.pending_bytes += charged;
            return;
        }
        self.start_admission(
            arrived_at,
            arrived_at,
            envelope,
            sender,
            LaterCopies::default(),
            None,
            step,
        );
    }

    /// Forgets `session` in every later-copy record of metadata in admission
    /// or pending. A first sender stays: its envelope can still admit the
    /// block for every other session.
    fn forget_meta_session(&mut self, session: (NodeId, u64)) {
        for entry in self.admitting.values_mut() {
            entry.later.forget(session);
        }
        for entry in self.pending.values_mut() {
            self.pending_bytes -= entry.later.forget(session);
        }
    }

    /// Claims the body of `envelope`, which `from` sent first, and queues
    /// headerchain admission for it, with the copies `later` that other
    /// sessions sent. `parked_at` is when a woken pending entry first parked.
    #[allow(clippy::too_many_arguments)]
    fn start_admission(
        &mut self,
        now: Instant,
        arrived_at: Instant,
        envelope: Box<MetaEnvelope>,
        from: (NodeId, u64),
        mut later: LaterCopies,
        parked_at: Option<Instant>,
        step: &mut BlockStep,
    ) {
        let block_id = envelope.block_id;
        let (from_peer, session_gen) = from;
        // A block admitted meanwhile already answered every sender.
        if self.blocks.contains_key(&block_id) {
            return;
        }
        // Bound admitting count and bytes before queueing headerchain
        // admission. Pending metadata has its own budget, so headers with
        // unknown parents never take space from viable metadata (bpv1-75).
        // First copies compete only with first copies: alternate envelopes
        // give way once the table admits this one.
        let needed = envelope.estimated_bytes();
        let used = self.admitting_bytes();
        let alternates: usize = self
            .admitting
            .values()
            .map(|e| e.later.alternate_bytes())
            .sum();
        if self.admitting.len() >= MAX_ADMITTING_META_COUNT
            || (used - alternates).saturating_add(needed) > MAX_ADMITTING_META_BYTES
        {
            reject_meta(step, block_id, from_peer, session_gen);
            reject_later(step, block_id, &later);
            return;
        }
        let used = used
            - shed_alternates(
                &mut self.admitting,
                |e| &mut e.later,
                used,
                needed,
                MAX_ADMITTING_META_BYTES,
            );
        later.keep_within(MAX_ADMITTING_META_BYTES.saturating_sub(used.saturating_add(needed)));
        let work_id = alloc_work_id(&mut self.next_work_id);
        let header_bytes = envelope.header_bytes.clone();
        self.admitting.insert(
            block_id,
            AdmittingEntry {
                work_id,
                envelope,
                arrived_at,
                from_peer,
                session_gen,
                later,
                height: None,
                parent_hash: None,
                stage: AdmittingStage::WaitingHeader,
                parked_at,
                best_moves: self.best_moves,
            },
        );
        self.work_to_block.insert(work_id, block_id);
        // 06 §6: claim the body before headerchain sees the header. Native
        // block sync requests the bodies of the headers headerchain
        // publishes, so a claim installed after admission loses that race.
        // The shell runs outputs in order. The claim lasts at most the
        // reconstruction deadline, so a stalled admission cannot pin the
        // body.
        step.outputs.push(BlockOutput::ClaimBody {
            block_id,
            deadline: now + RECONSTRUCTION_DEADLINE,
        });
        step.outputs.push(BlockOutput::AdmitHeader {
            work_id,
            block_id,
            header_bytes,
            from_peer,
            session_gen,
        });
    }

    fn handle_header_admitted(
        &mut self,
        now: Instant,
        work_id: WorkId,
        result: HeaderAdmissionResult,
        step: &mut BlockStep,
    ) {
        let Some(block_id) = self.work_to_block.remove(&work_id) else {
            return;
        };
        let Some(entry) = self.admitting.get(&block_id) else {
            return;
        };
        if entry.work_id != work_id || entry.stage != AdmittingStage::WaitingHeader {
            return;
        }

        match result {
            HeaderAdmissionResult::Admitted {
                height,
                parent_hash,
            } => {
                // An admitted header need not be selected: headerchain also
                // retains forks and future-dated headers. Only the verified tip,
                // the best header-valid height, and local solved blocks raise `top`.
                if !self.admissible_height(height) {
                    if let Some(removed) = self.admitting.remove(&block_id) {
                        release_admission_claim(step, block_id, ClaimRelease::Fallback);
                        reject_meta(step, block_id, removed.from_peer, removed.session_gen);
                        reject_later(step, block_id, &removed.later);
                    }
                    return;
                }
                let next_work = alloc_work_id(&mut self.next_work_id);
                let entry = self
                    .admitting
                    .get_mut(&block_id)
                    .expect("admitting entry verified present");
                entry.height = Some(height);
                entry.parent_hash = Some(parent_hash);
                entry.work_id = next_work;
                entry.stage = AdmittingStage::WaitingCommitment;
                let envelope = entry.envelope.clone();
                self.work_to_block.insert(next_work, block_id);

                // bpv1-1: commitment verification starts ONLY after HeaderAdmitted.
                step.outputs.push(BlockOutput::VerifyCommitment {
                    work_id: next_work,
                    block_id,
                    height,
                    envelope,
                });
            }
            HeaderAdmissionResult::MissingParent { parent_hash } => {
                // Headerchain lacks the parent, so native block sync cannot
                // fetch this body either. Metadata the table keeps waiting
                // releases the claim as `Parked`, and its retry claims the
                // body again. Metadata it refuses hands the body over.
                if let Some(parked_at) = entry.parked_at {
                    let entry = self
                        .admitting
                        .remove(&block_id)
                        .expect("admitting entry verified present");
                    self.park(now, block_id, entry, parent_hash, parked_at, step);
                    return;
                }
                // Headerchain checked nothing but the parent's hash, so the
                // header's own checks run before it waits. They run under the
                // pending budget (`bpv1-75`).
                let entry = self
                    .admitting
                    .remove(&block_id)
                    .expect("admitting entry verified present");
                let work_id = alloc_work_id(&mut self.next_work_id);
                let held = self.insert_pending(
                    block_id,
                    PendingMetaEntry {
                        envelope: entry.envelope,
                        arrived_at: entry.arrived_at,
                        from_peer: entry.from_peer,
                        session_gen: entry.session_gen,
                        later: entry.later,
                        parent_hash,
                        received_at: now,
                        checking: Some(work_id),
                        best_moves: entry.best_moves,
                    },
                    step,
                );
                let reason = if held {
                    ClaimRelease::Parked
                } else {
                    ClaimRelease::Fallback
                };
                release_admission_claim(step, block_id, reason);
                if held {
                    self.work_to_block.insert(work_id, block_id);
                    step.outputs.push(BlockOutput::CheckUnknownParent {
                        work_id,
                        block_id,
                        envelope: self.pending[&block_id].envelope.clone(),
                        top: self.top,
                    });
                }
            }
            HeaderAdmissionResult::PeerInvalid => {
                let entry = self
                    .admitting
                    .remove(&block_id)
                    .expect("admitting entry verified present");
                release_admission_claim(step, block_id, ClaimRelease::Retired);
                // `block_id` is the hash of the header bytes, so every later
                // session sent this same invalid header, whatever its binding.
                for (peer, session_gen) in std::iter::once((entry.from_peer, entry.session_gen))
                    .chain(entry.later.sessions())
                {
                    step.outputs.push(BlockOutput::ClosePeer {
                        peer,
                        session_gen,
                        row: Bpv1CloseRow::Row3InvalidHeader,
                    });
                }
            }
            HeaderAdmissionResult::LocalError => {
                if let Some(removed) = self.admitting.remove(&block_id) {
                    release_admission_claim(step, block_id, ClaimRelease::Fallback);
                    reject_meta(step, block_id, removed.from_peer, removed.session_gen);
                    reject_later(step, block_id, &removed.later);
                }
            }
        }
    }

    /// Parks, drops, or closes metadata whose parent header is unknown, as its
    /// checks decided.
    fn handle_unknown_parent_checked(
        &mut self,
        now: Instant,
        work_id: WorkId,
        verdict: UnknownParentVerdict,
        step: &mut BlockStep,
    ) {
        // The checks dropped their copy before the verdict. An entry that
        // left first kept its envelope's bytes charged until now.
        if let Some(bytes) = self.pending_checks.remove(&work_id) {
            self.pending_bytes -= bytes;
        }
        let Some(block_id) = self.work_to_block.remove(&work_id) else {
            return;
        };
        let Some(entry) = self
            .pending
            .get_mut(&block_id)
            .filter(|entry| entry.checking == Some(work_id))
        else {
            return;
        };
        // The checks hold no copy now, so removing the entry frees its bytes.
        entry.checking = None;
        if verdict == UnknownParentVerdict::Park {
            if retries_admission(entry.best_moves, self.best_moves, entry.received_at, now) {
                let entry = self
                    .remove_pending(block_id)
                    .expect("pending entry verified present");
                self.start_admission(
                    now,
                    entry.arrived_at,
                    entry.envelope,
                    (entry.from_peer, entry.session_gen),
                    entry.later,
                    Some(entry.received_at),
                    step,
                );
            }
            return;
        }
        let entry = self
            .remove_pending(block_id)
            .expect("pending entry verified present");
        match verdict {
            UnknownParentVerdict::Park => {}
            // Block sync owns the block, and no sender is at fault.
            UnknownParentVerdict::Drop => {
                reject_meta(step, block_id, entry.from_peer, entry.session_gen);
                reject_later(step, block_id, &entry.later);
            }
            // `block_id` is the hash of the header bytes, so every later
            // session sent this same invalid header.
            UnknownParentVerdict::Invalid(row @ Bpv1CloseRow::Row3InvalidHeader) => {
                for (peer, session_gen) in std::iter::once((entry.from_peer, entry.session_gen))
                    .chain(entry.later.sessions())
                {
                    step.outputs.push(BlockOutput::ClosePeer {
                        peer,
                        session_gen,
                        row,
                    });
                }
            }
            // Another sender's binding may differ under the same hash, so
            // the alternate gets its own check.
            UnknownParentVerdict::Invalid(_) => {
                self.handle_unknown_parent_binding_failed(block_id, entry, step)
            }
        }
    }

    /// Parks `entry`, a retried entry whose parent `parent_hash` headerchain
    /// still lacks, until a new best header wakes it, or retries it again
    /// ([`retries_admission`]). `parked_at` keeps its first deadline, and the
    /// entry skips the checks it passed.
    fn park(
        &mut self,
        now: Instant,
        block_id: block::Hash,
        entry: AdmittingEntry,
        parent_hash: block::Hash,
        parked_at: Instant,
        step: &mut BlockStep,
    ) {
        if retries_admission(entry.best_moves, self.best_moves, parked_at, now) {
            // The retry claims the body again after this release.
            release_admission_claim(step, block_id, ClaimRelease::Parked);
            self.start_admission(
                now,
                entry.arrived_at,
                entry.envelope,
                (entry.from_peer, entry.session_gen),
                entry.later,
                Some(parked_at),
                step,
            );
            return;
        }
        let held = self.insert_pending(
            block_id,
            PendingMetaEntry {
                envelope: entry.envelope,
                arrived_at: entry.arrived_at,
                from_peer: entry.from_peer,
                session_gen: entry.session_gen,
                later: entry.later,
                parent_hash,
                received_at: parked_at,
                checking: None,
                best_moves: entry.best_moves,
            },
            step,
        );
        let reason = if held {
            ClaimRelease::Parked
        } else {
            ClaimRelease::Fallback
        };
        release_admission_claim(step, block_id, reason);
    }

    /// Bytes held in metadata in header admission, its unknown-parent checks,
    /// or the commitment check, including envelopes in `admitting_checks`.
    fn admitting_bytes(&self) -> usize {
        self.admitting
            .values()
            .map(AdmittingEntry::charged_bytes)
            .chain(self.admitting_checks.values().copied())
            .sum()
    }

    /// Pending entries and bytes that `peer` holds.
    fn pending_held_by(&self, peer: NodeId) -> (usize, usize) {
        self.pending
            .values()
            .filter(|e| e.from_peer == peer)
            .fold((0, 0), |(count, bytes), e| {
                (count + 1, bytes + e.envelope.estimated_bytes())
            })
    }

    /// Parks metadata whose parent header is unknown (`bpv1-11`).
    ///
    /// A peer keeps at most [`MAX_PENDING_META_PER_PEER`] entries waiting. When
    /// the node-wide budget is full, the peer holding the most pending entries,
    /// then bytes, loses its oldest entry; if no other peer holds more than the
    /// sender would, the new entry is refused instead. So a peer flooding
    /// headers with unknown parents displaces only its own entries, and every
    /// dropped entry falls back to header sync and block sync.
    fn insert_pending(
        &mut self,
        block_id: block::Hash,
        mut entry: PendingMetaEntry,
        step: &mut BlockStep,
    ) -> bool {
        let bytes = entry.envelope.estimated_bytes();
        let (held, _) = self.pending_held_by(entry.from_peer);
        let mut admit = held < MAX_PENDING_META_PER_PEER;
        // First copies compete only with first copies: alternate envelopes
        // give way once the table admits this one.
        let first_copy_bytes = |table: &Self| {
            let alternates: usize = table
                .pending
                .values()
                .map(|e| e.later.alternate_bytes())
                .sum();
            table.pending_bytes - alternates
        };
        while admit
            && (self.pending.len() >= MAX_PENDING_META_COUNT
                || first_copy_bytes(self).saturating_add(bytes) > MAX_PENDING_META_BYTES)
        {
            let (own_count, own_bytes) = self.pending_held_by(entry.from_peer);
            let after_insert = (own_count + 1, own_bytes.saturating_add(bytes));
            let heaviest = self
                .pending
                .values()
                .map(|e| e.from_peer)
                .filter(|&peer| peer != entry.from_peer)
                .map(|peer| (self.pending_held_by(peer), peer))
                .max();
            match heaviest {
                Some((weight, peer)) if weight > after_insert => {
                    let oldest = self
                        .pending
                        .iter()
                        .filter(|(_, e)| e.from_peer == peer)
                        .min_by_key(|(id, e)| (e.received_at, id.0))
                        .map(|(id, _)| *id)
                        .expect("the heaviest peer holds at least one pending entry");
                    self.drop_pending(oldest, step);
                }
                _ => admit = false,
            }
        }
        if !admit {
            step.events
                .push(BlockEvent::MetaPendingDropped { block_id });
            reject_meta(step, block_id, entry.from_peer, entry.session_gen);
            reject_later(step, block_id, &entry.later);
            return false;
        }
        self.pending_bytes -= shed_alternates(
            &mut self.pending,
            |e| &mut e.later,
            self.pending_bytes,
            bytes,
            MAX_PENDING_META_BYTES,
        );
        entry.later.keep_within(
            MAX_PENDING_META_BYTES.saturating_sub(self.pending_bytes.saturating_add(bytes)),
        );
        self.pending_bytes = self.pending_bytes.saturating_add(entry.charged_bytes());
        for (peer, session_gen) in
            std::iter::once((entry.from_peer, entry.session_gen)).chain(entry.later.sessions())
        {
            step.outputs.push(BlockOutput::MetaNeedsParent {
                block_id,
                peer,
                session_gen,
            });
        }
        self.pending.insert(block_id, entry);
        true
    }

    /// Removes a pending entry, its byte charge, and its check's work index.
    /// While the entry's checks run, they hold a copy of its envelope, so the
    /// envelope's bytes stay charged in `pending_checks` until their verdict.
    fn remove_pending(&mut self, block_id: block::Hash) -> Option<PendingMetaEntry> {
        let entry = self.pending.remove(&block_id)?;
        let mut freed = entry.charged_bytes();
        if let Some(work_id) = entry.checking {
            self.work_to_block.remove(&work_id);
            let copy = entry.envelope.estimated_bytes();
            self.pending_checks.insert(work_id, copy);
            freed -= copy;
        }
        self.pending_bytes = self.pending_bytes.saturating_sub(freed);
        Some(entry)
    }

    /// Drops a pending entry for the pending budget and rejects it for each
    /// session that sent it.
    fn drop_pending(&mut self, block_id: block::Hash, step: &mut BlockStep) {
        if let Some(entry) = self.remove_pending(block_id) {
            step.events
                .push(BlockEvent::MetaPendingDropped { block_id });
            reject_meta(step, block_id, entry.from_peer, entry.session_gen);
            reject_later(step, block_id, &entry.later);
        }
    }

    /// Retries header admission for the pending entries that the new best
    /// header `best` may resolve: those whose parent is `best`, and the entry
    /// for `best` itself.
    ///
    /// Header sync usually fetches a missing parent together with the waiting
    /// child, so the best header can move straight past the parent to the
    /// child. The child's own entry then wakes, and its admission reports it
    /// already known.
    fn wake_pending(&mut self, now: Instant, best: block::Hash, step: &mut BlockStep) {
        let ready: Vec<block::Hash> = self
            .pending
            .iter()
            // An entry whose checks still run retries when they pass.
            .filter(|(id, e)| e.checking.is_none() && (e.parent_hash == best || **id == best))
            .map(|(id, _)| *id)
            .collect();
        for block_id in ready {
            if let Some(pending) = self.remove_pending(block_id) {
                self.start_admission(
                    now,
                    pending.arrived_at,
                    pending.envelope,
                    (pending.from_peer, pending.session_gen),
                    pending.later,
                    Some(pending.received_at),
                    step,
                );
            }
        }
    }

    fn handle_commitment_checked(
        &mut self,
        now: Instant,
        work_id: WorkId,
        checked: Option<Option<Arc<PartTree>>>,
        peers: &[NodeId],
        rng_seed: u64,
        step: &mut BlockStep,
    ) {
        // The check dropped its copy before the verdict. An entry that left
        // first kept its envelope's bytes charged until now.
        self.admitting_checks.remove(&work_id);
        let Some(block_id) = self.work_to_block.remove(&work_id) else {
            return;
        };
        let Some(entry) = self.admitting.get(&block_id) else {
            return;
        };
        if entry.work_id != work_id || entry.stage != AdmittingStage::WaitingCommitment {
            return;
        }
        let entry = self
            .admitting
            .remove(&block_id)
            .expect("admitting entry verified present");

        let Some(tree) = checked else {
            self.handle_commitment_failed(block_id, entry, step);
            return;
        };
        // This node admitted the block itself while the check ran: its miner
        // solved the block that a peer's copy also carries. That admission
        // published the block to every session, so this copy ends here.
        // Admitting it again would replace the solved block's entry.
        if self.blocks.contains_key(&block_id) {
            release_admission_claim(step, block_id, ClaimRelease::Committed);
            return;
        }

        let height = entry.height.unwrap_or(self.top);
        // Recheck the window after async commitment work
        // in case `top` advanced while commitment verification was running.
        if !self.admissible_height(height) {
            release_admission_claim(step, block_id, ClaimRelease::Fallback);
            reject_meta(step, block_id, entry.from_peer, entry.session_gen);
            reject_later(step, block_id, &entry.later);
            return;
        }
        // Block sync committed the block while its metadata was in admission,
        // so no `FallbackDone` reaches it (bpv1-57). It goes straight to a
        // retired record: every session then drops its later parts instead of
        // holding them as early data, and no later copy admits it.
        if self.verified_hash == Some(block_id) {
            release_admission_claim(step, block_id, ClaimRelease::Committed);
            let mut block =
                ActiveBlock::from_envelope(entry.envelope, height, now, entry.arrived_at, false);
            block.phase = BlockPhase::Retired;
            block.drop_buffers();
            let Coding { stripes, n, .. } = block.meta.coding;
            self.blocks.insert(block_id, block);
            step.events.push(BlockEvent::Retired { block_id });
            step.outputs.push(BlockOutput::PublishRetire {
                block_id,
                stripes,
                n,
            });
            return;
        }
        // All concurrent slots actively collecting: drop cleanly without faulting the peer.
        let next = self.is_next_block(height, entry.parent_hash);
        if !self.evict_for_slot(false, step)
            && !(next && self.displace_for_next_block(height, step))
        {
            release_admission_claim(step, block_id, ClaimRelease::Fallback);
            reject_meta(step, block_id, entry.from_peer, entry.session_gen);
            reject_later(step, block_id, &entry.later);
            return;
        }

        let deadline = now + RECONSTRUCTION_DEADLINE;
        let mut active =
            ActiveBlock::from_envelope(entry.envelope, height, now, entry.arrived_at, false);
        active.body_claimed = true;
        active.parent_hash = entry.parent_hash;
        active.part_tree = tree.filter(|_| self.config.tree_use != TreeUse::Check);
        // decision-26: pick the `Have` initial group once, at admission.
        let pacing = self.config.have_pacing;
        let window = pacing.window(active.meta.coding.body_bytes);
        let candidates: Vec<NodeId> = peers
            .iter()
            .copied()
            .filter(|peer| *peer != active.meta.proposer_node)
            .collect();
        active.tiebreak_seed = rng_seed;
        active.have_group = have_group(
            &self.paths,
            &candidates,
            u64::from(active.meta.coding.part_bytes),
            window,
            rng_seed,
            self.config.nearby_backup_pull_rtt,
        );
        active.have_deadline = Some(now + pacing.delay);
        let admitted = active.admitted();
        self.blocks.insert(block_id, active);

        step.events
            .push(BlockEvent::CommitmentVerified { block_id });
        step.events.push(BlockEvent::BlockAdmitted { block_id });
        // 06 §6: the claim from `start_admission` now runs to the
        // reconstruction deadline, before any peer sees `BlockAdmitted`. If
        // it expired during admission, it stays gone: native block sync may
        // already own the body.
        step.outputs
            .push(BlockOutput::ExtendBodyClaim { block_id, deadline });
        step.outputs.push(BlockOutput::PublishAdmitted { admitted });
        self.start_compact(block_id, step);
        // An empty body has no stripes, so the block assembles from
        // `HeaderMeta` alone and no part crosses the wire for it.
        self.maybe_assemble_and_verify(now, block_id, step);
    }

    /// Closes every session that sent `entry`'s failed envelope with row 4,
    /// then checks the oldest alternate envelope, if the entry kept one
    /// (bpv1-61). The other alternates wait behind it in arrival order.
    ///
    /// The commitment check is a pure function of the envelope and the
    /// admitted height, so each session whose copy equals the failed envelope
    /// sent the failed commitment. A session whose copy differs is not
    /// faulted for it: the block id hashes only the header. An honest relay
    /// forwards only admitted metadata, so its copy passes.
    fn handle_commitment_failed(
        &mut self,
        block_id: block::Hash,
        entry: AdmittingEntry,
        step: &mut BlockStep,
    ) {
        let height = entry
            .height
            .expect("an entry that waits for its commitment has its admitted height");
        let mut later = entry.later;
        let Some((envelope, senders)) = close_failed_copies(
            block_id,
            (entry.from_peer, entry.session_gen),
            &mut later,
            step,
        ) else {
            // No copy is left to check, so block sync fetches the body. A
            // later copy can carry another bad binding, so it claims nothing.
            // An alternate keeps the claim while its own check runs.
            release_admission_claim(step, block_id, ClaimRelease::FailedCommitment);
            return;
        };
        let (from_peer, session_gen) = promote_alternate(senders, &mut later);
        let work_id = alloc_work_id(&mut self.next_work_id);
        self.work_to_block.insert(work_id, block_id);
        step.outputs.push(BlockOutput::VerifyCommitment {
            work_id,
            block_id,
            height,
            envelope: envelope.clone(),
        });
        self.admitting.insert(
            block_id,
            AdmittingEntry {
                work_id,
                envelope,
                from_peer,
                session_gen,
                later,
                ..entry
            },
        );
    }

    /// Closes every session that sent the pending `entry`'s failed binding
    /// with row 4, then runs the unknown-parent checks on the oldest
    /// alternate envelope, if the entry kept one (bpv1-61). The other
    /// alternates wait behind it in arrival order.
    ///
    /// The binding check is a pure function of the envelope, so each session
    /// whose copy equals the failed envelope sent the failed binding. The
    /// alternate keeps the entry's place in the pending budget, its deadline
    /// and its best-header count. Its new owner is the first of its senders
    /// below [`MAX_PENDING_META_PER_PEER`] (`bpv1-11`). An alternate whose
    /// senders are all at that cap is rejected without fault, and the next
    /// one takes its place.
    fn handle_unknown_parent_binding_failed(
        &mut self,
        block_id: block::Hash,
        entry: PendingMetaEntry,
        step: &mut BlockStep,
    ) {
        let mut later = entry.later;
        let mut next = close_failed_copies(
            block_id,
            (entry.from_peer, entry.session_gen),
            &mut later,
            step,
        );
        let (envelope, from_peer, session_gen) = loop {
            let Some((envelope, mut senders)) = next else {
                return;
            };
            let below_cap = senders
                .iter()
                .position(|&(peer, _)| self.pending_held_by(peer).0 < MAX_PENDING_META_PER_PEER);
            if let Some(index) = below_cap {
                let owner = senders.remove(index);
                senders.insert(0, owner);
                let (from_peer, session_gen) = promote_alternate(senders, &mut later);
                break (envelope, from_peer, session_gen);
            }
            for (peer, session_gen) in senders {
                reject_meta(step, block_id, peer, session_gen);
            }
            next = later.alternates.pop_front();
            if next.is_none() {
                for &(peer, session_gen) in &later.unkept {
                    reject_meta(step, block_id, peer, session_gen);
                }
            }
        };
        let work_id = alloc_work_id(&mut self.next_work_id);
        self.work_to_block.insert(work_id, block_id);
        step.outputs.push(BlockOutput::CheckUnknownParent {
            work_id,
            block_id,
            envelope: envelope.clone(),
            top: self.top,
        });
        let entry = PendingMetaEntry {
            envelope,
            from_peer,
            session_gen,
            later,
            checking: Some(work_id),
            ..entry
        };
        // The failed entry's charge covered the alternate, so it still fits.
        self.pending_bytes = self.pending_bytes.saturating_add(entry.charged_bytes());
        self.pending.insert(block_id, entry);
    }

    /// Frees a concurrent-block slot if every slot is taken.
    ///
    /// Prefer fallback entries and completed blocks other than the verified tip.
    /// Retire a competing collector at or below the tip before dropping the
    /// tip that peers may still need. With `force`, retire the lowest
    /// non-retired block as a last resort. Returns whether a slot is free.
    ///
    /// A peer block may assemble, so its slots also count each owed verdict,
    /// which holds an assembled block's lease (mem-5). A `force` admission is
    /// a local solve, which assembles nothing, so it counts only live blocks.
    fn evict_for_slot(&mut self, force: bool, step: &mut BlockStep) -> bool {
        loop {
            let lowest = |phases: &[BlockPhase]| {
                self.blocks
                    .values()
                    .filter(|b| phases.contains(&b.phase))
                    .min_by_key(|b| b.height)
                    .map(|b| b.meta.block_id)
            };
            let active = self
                .blocks
                .values()
                .filter(|b| b.phase != BlockPhase::Retired)
                .count();
            let owed = if force { 0 } else { self.owed_verdicts.len() };
            if active.saturating_add(owed) < self.config.max_concurrent_blocks {
                return true;
            }
            let victim = lowest(&[BlockPhase::Fallback])
                .or_else(|| {
                    self.blocks
                        .values()
                        .filter(|b| {
                            b.phase == BlockPhase::Done
                                && Some(b.meta.block_id) != self.verified_hash
                        })
                        .min_by_key(|b| b.height)
                        .map(|b| b.meta.block_id)
                })
                .or_else(|| {
                    let tip = self.verified_hash?;
                    self.blocks
                        .get(&tip)
                        .filter(|b| b.phase == BlockPhase::Done)?;
                    self.blocks
                        .values()
                        .filter(|b| b.phase == BlockPhase::Collecting && b.height <= self.verified)
                        .min_by_key(|b| b.height)
                        .map(|b| b.meta.block_id)
                        .or(Some(tip))
                })
                .or_else(|| {
                    force
                        .then(|| lowest(&[BlockPhase::Collecting, BlockPhase::Verifying]))
                        .flatten()
                });
            // Retiring a block whose verdict is owed frees no slot for a peer
            // block, so the loop retires the next one.
            match victim {
                Some(id) => self.retire_block(id, step),
                None => return false,
            }
        }
    }

    /// Whether a block at `height` with `parent_hash` extends the verified tip,
    /// so it is the next block the chain can commit (`bpv1-83`, `bpv1-84`).
    ///
    /// Headerchain also admits retained forks, so the height alone does not
    /// show that the parent is committed.
    fn is_next_block(&self, height: u32, parent_hash: Option<block::Hash>) -> bool {
        height == self.verified.saturating_add(1)
            && parent_hash.is_some()
            && parent_hash == self.verified_hash
    }

    /// Frees a slot for the next block, the one whose parent is the verified
    /// tip (`bpv1-83`).
    ///
    /// Every block above that height waits on it. When every slot is busy, it
    /// retires the highest block above it, and block sync fetches that one
    /// instead. Returns whether a slot is free.
    fn displace_for_next_block(&mut self, height: u32, step: &mut BlockStep) -> bool {
        let victim = self
            .blocks
            .values()
            .filter(|b| {
                matches!(b.phase, BlockPhase::Collecting | BlockPhase::Verifying)
                    && b.height > height
            })
            .max_by_key(|b| b.height)
            .map(|b| b.meta.block_id);
        match victim {
            Some(id) => {
                self.retire_block(id, step);
                true
            }
            None => false,
        }
    }

    /// Resubmits each parked block whose parent is now the verified tip
    /// (`bpv1-84`).
    ///
    /// A parked block whose height the verified tip reached on another branch
    /// is no longer the next block, so it falls back to block sync.
    fn resubmit_parked(&mut self, now: Instant, step: &mut BlockStep) {
        let mut ready = Vec::new();
        let mut passed = Vec::new();
        for b in self.blocks.values() {
            if b.phase != BlockPhase::Verifying
                || b.verify_work_id.is_some()
                || !b.verify_deadline.is_some_and(|deadline| now < deadline)
            {
                continue;
            }
            if self.is_next_block(b.height, b.parent_hash) {
                ready.push(b.meta.block_id);
            } else if b.height <= self.verified.saturating_add(1) {
                passed.push(b.meta.block_id);
            }
        }
        for block_id in ready {
            self.submit_assembled(block_id, step);
        }
        for block_id in passed {
            self.enter_fallback(block_id, FallbackReason::LocalCapacity, step);
        }
    }

    fn handle_block_admitted_local(
        &mut self,
        now: Instant,
        height: u32,
        envelope: Box<MetaEnvelope>,
        parts: Vec<VerifiedPart>,
        step: &mut BlockStep,
    ) {
        let block_id = envelope.block_id;
        // Make local solved-block admission idempotent by hash. A stock peer's
        // copy cannot come first: only this node's prepared template publishes
        // metadata naming it as proposer, after this admission. A modified peer
        // that gets the body early can build that metadata itself, and this
        // return then leaves the block unseeded (#2753).
        if self.blocks.contains_key(&block_id) {
            return;
        }
        self.raise_top(height, step);
        // A solved block always takes a slot, evicting the lowest block if needed.
        self.evict_for_slot(true, step);
        let coding = envelope.coding;
        let mut active = ActiveBlock::from_envelope(envelope, height, now, now, true);
        active.phase = BlockPhase::Done;
        active.block_done_notified = true;
        for part in parts {
            if let Some((s, slot)) = coding.split_index(part.index()) {
                active.stripes[s as usize].store(slot, coding.k, part);
            }
        }
        for st in &mut active.stripes {
            st.assemblable = st.source_held_count == coding.k;
        }
        let admitted = active.admitted();
        self.blocks.insert(block_id, active);
        // A peer's copy still in admission ends here, with its body claim.
        // This node holds the body, so block sync needs no wake. The copy's
        // pending work then finds no entry and does nothing (bpv1-50).
        if let Some(copy) = self.admitting.remove(&block_id) {
            self.work_to_block.remove(&copy.work_id);
            // A running commitment check holds a copy of the envelope, so its
            // bytes stay charged until the check's verdict.
            if copy.stage == AdmittingStage::WaitingCommitment {
                self.admitting_checks
                    .insert(copy.work_id, copy.envelope.estimated_bytes());
            }
            release_admission_claim(step, block_id, ClaimRelease::Committed);
        }
        step.events.push(BlockEvent::BlockAdmitted { block_id });
        step.outputs.push(BlockOutput::PublishAdmitted { admitted });
        self.send_hints(block_id, step);
        // decision-20: the proposer announces nothing. Its `BlockDone` tells
        // repair that it holds every part.
    }

    /// Records that `peer` holds every part of `block_id` (decision-20). A
    /// block already in repair re-plans its stripes at once.
    fn handle_peer_block_done(
        &mut self,
        now: Instant,
        peer: NodeId,
        block_id: block::Hash,
        peer_states: &[PullPeerState],
        step: &mut BlockStep,
    ) {
        let Some(block) = self
            .blocks
            .get_mut(&block_id)
            .filter(|b| b.phase == BlockPhase::Collecting)
        else {
            return;
        };
        if !block.done_peers.insert(peer) {
            return;
        }
        // A nearby `BlockDone` peer serves source slots before repair, and any
        // `BlockDone` peer serves what the pool lacks of a compact block.
        let rescues = block.meta.is_compact()
            || peer != block.meta.proposer_node
                && is_nearby(&self.paths, &peer, self.config.nearby_backup_pull_rtt);
        let stripes: Vec<u32> = (0..block.meta.coding.stripes)
            .filter(|&stripe| rescues || block.stripes[stripe as usize].repair_round > 0)
            .collect();
        self.plan_stripes(now, block_id, &stripes, peer_states, step);
    }

    /// Handles `peer`'s push flags. `expect_incoming` records a live
    /// session's flagged pushes as pending claims held by that session and
    /// arms their late timer (decision-24, bpv1-64). The planner
    /// skips a slot while its push is pending, and the session refuses a
    /// grant for a part its peer is pushing (bpv1-69). Neither marks `peer`
    /// tried: only a late push or a failed pull does, because a push that
    /// ends with its session says nothing about the node. Relay-flagged
    /// indices, which only the proposer sends, become this node's pushed
    /// seeds: it pushes each onward once it holds it, and one already held
    /// goes out now (bpv1-71).
    fn handle_push_flagged(
        &mut self,
        peer: NodeId,
        block_id: block::Hash,
        indices: &[u32],
        relay: bool,
        step: &mut BlockStep,
    ) {
        // A relay flag can reach the table after the block's other parts
        // made it assemblable through another session. The
        // block still holds its parts, and this holder still owes its relay
        // seeds, so the flag counts in every phase that keeps parts.
        let Some(block) = self.blocks.get_mut(&block_id).filter(|b| {
            matches!(
                b.phase,
                BlockPhase::Collecting | BlockPhase::Verifying | BlockPhase::Done
            )
        }) else {
            return;
        };
        let mut held: Vec<u32> = Vec::new();
        for &index in indices {
            if let Some((stripe, slot)) = block.meta.coding.split_index(index) {
                let st = &mut block.stripes[stripe as usize];
                if relay && peer == block.meta.proposer_node {
                    st.pushed.insert(slot);
                    if st.held[slot as usize].is_some() {
                        held.push(index);
                    }
                }
            }
        }
        if block.route.is_none() && !held.is_empty() {
            step.outputs.push(BlockOutput::PartReady {
                block_id,
                indices: held,
                push: true,
            });
        }
    }

    /// Marks each of `indices` that the block lacks and that no claim or
    /// other peer's push covers as pending from session `session_gen` of
    /// `peer`. They turn late at `SLOW_X` × the estimated arrival of this
    /// batch, or for a holder's push at least twice its RTT plus
    /// [`HOLDER_PUSH_LATE_GRACE`]. A later batch from the same session keeps its own late time,
    /// so it never delays this one (bpv1-64). A slot pending from another
    /// session of `peer` moves to this live session, so the other session's
    /// end can't drop the live push (bpv1-89). It keeps the earlier of its
    /// two late times, so a reconnect never delays it either.
    fn expect_incoming(
        &mut self,
        now: Instant,
        (peer, session_gen): (NodeId, u64),
        block_id: block::Hash,
        indices: &[u32],
    ) {
        let Some(block) = self
            .blocks
            .get(&block_id)
            .filter(|b| b.phase == BlockPhase::Collecting)
        else {
            return;
        };
        let coding = block.meta.coding;
        let mut bytes = 0u64;
        let mut batch: Vec<(u32, u32)> = Vec::new();
        for &index in indices {
            let (Some((stripe, slot)), Some(wire_len)) =
                (coding.split_index(index), coding.wire_len(index))
            else {
                continue;
            };
            let st = &block.stripes[stripe as usize];
            let pending = st.incoming.get(&slot);
            let pending_elsewhere = pending
                .is_some_and(|pending| pending.sender.0 != peer || pending.sender.1 == session_gen);
            // A copy already in its proof crossed the link. The flag can
            // reach the table after it, because a flag that doesn't relay
            // waits on the driver's normal lane and the copy charges at once.
            if st.assemblable
                || st.decoding()
                || st.has(slot, coding.k)
                || st.verifying(slot)
                || st.claims.contains_key(&slot)
                || pending_elsewhere
            {
                continue;
            }
            batch.push((stripe, slot));
            bytes = bytes.saturating_add(u64::from(wire_len));
        }
        if batch.is_empty() {
            return;
        }
        // Only a new pending push needs an estimate. Earlier batches
        // from this session consume its upload before this one.
        let ahead = self.ahead_for_push(peer, session_gen);
        let block = self.blocks.get_mut(&block_id).expect("checked above");
        let arrival = self.paths.pull_arrival(&peer, ahead, bytes, now);
        let estimate = arrival
            .at
            .saturating_duration_since(now)
            .max(Duration::from_millis(1));
        let mut late = estimate.saturating_mul(SLOW_X);
        if peer != block.meta.proposer_node {
            // A holder sends a copy to each node in its push group.
            late = late.max(arrival.rtt.saturating_mul(2) + HOLDER_PUSH_LATE_GRACE);
        }
        let late_at = now + late;
        for (stripe, slot) in batch {
            let incoming = &mut block.stripes[stripe as usize].incoming;
            // Only another session of `peer` can hold a slot in the batch.
            let late_at = incoming
                .get(&slot)
                .map_or(late_at, |moved| moved.late_at.min(late_at));
            incoming.insert(
                slot,
                Incoming {
                    sender: (peer, session_gen),
                    late_at,
                },
            );
        }
    }

    /// Drops the ended session's claims and pending pushes. Returns the
    /// stripes that lost one, to plan again.
    fn handle_session_ended(
        &mut self,
        now: Instant,
        (peer, session_gen): (NodeId, u64),
        peer_states: &[PullPeerState],
    ) -> Vec<(block::Hash, u32)> {
        // bpv1-89: another live session of `peer` keeps the node's path,
        // announcements, and `BlockDone`. The table never relies on
        // generation order, so only identity counts.
        let reconnected = peer_states
            .iter()
            .any(|ps| ps.peer == peer && ps.session_gen != session_gen);
        // bpv1-65: drop path entry with connection.
        if !reconnected {
            self.paths.remove(&peer);
        }
        // Every session's end reaches the table, so each end releases only
        // its own session's claims and pending pushes.
        let ended = |owner: (NodeId, u64)| owner == (peer, session_gen);

        self.subscribers.end_session((peer, session_gen));
        let mut replan: Vec<(block::Hash, u32)> = Vec::new();
        for (&block_id, block) in &mut self.blocks {
            let refused = block.asks.refuse(now, Some((peer, session_gen)));
            replan.extend(refused.into_iter().map(|stripe| (block_id, stripe)));
            block.retired_sessions.remove(&(peer, session_gen));
            if block.phase == BlockPhase::Verifying {
                for stripe in &mut block.stripes {
                    stripe.rescued.retain(|_, rescued| !ended(rescued.sender));
                }
            }
            if block.phase != BlockPhase::Collecting {
                continue;
            }
            if !reconnected {
                block.done_peers.remove(&peer);
            }
            // A session's claims and pending seeds and pushes end with it.
            for (s_idx, stripe) in block.stripes.iter_mut().enumerate() {
                if !reconnected {
                    for set in &mut stripe.announcers {
                        set.remove(&peer);
                    }
                }
                let before = stripe.pending_count();
                stripe.claims.retain(|_, &mut owner| !ended(owner));
                stripe.incoming.retain(|_, pending| !ended(pending.sender));
                stripe.rescued.retain(|_, rescued| !ended(rescued.sender));
                if stripe.pending_count() < before {
                    replan.push((block_id, s_idx as u32));
                }
            }
        }
        replan
    }

    fn handle_peer_announced(
        &mut self,
        now: Instant,
        peer: NodeId,
        block_id: block::Hash,
        indices: &[u32],
        peer_states: &[PullPeerState],
        step: &mut BlockStep,
    ) {
        self.plan_offers(now, block_id, [(peer, indices)], peer_states, step);
    }

    /// Answers a peer's interest from the parts that this node holds, or takes the
    /// peer's answer. An insert takes the same `&mut self`, so no part can arrive
    /// between the check and the subscription.
    fn handle_interest(
        &mut self,
        now: Instant,
        session: (NodeId, u64),
        interest: Interest,
        peer_states: &[PullPeerState],
        step: &mut BlockStep,
    ) {
        let Interest {
            block_id,
            stripe,
            op,
        } = interest;
        let block = self
            .blocks
            .get_mut(&block_id)
            .filter(|b| !matches!(b.phase, BlockPhase::Retired | BlockPhase::Fallback))
            .filter(|b| stripe < b.meta.coding.stripes && op.all_below(b.meta.coding.n));
        let Some(block) = block else {
            if let InterestOp::Ask(slots) = op {
                step.outputs.push(BlockOutput::Interest {
                    session,
                    interest: Interest {
                        op: InterestOp::decline(slots),
                        ..interest
                    },
                });
            }
            return;
        };
        let coding = block.meta.coding;
        // The range check above bounds the index by the block's parts.
        let index = |slot| stripe * coding.n + slot;
        match op {
            InterestOp::Cancel(slots) => {
                for slot in slots.iter() {
                    self.subscribers.cancel(session, &block_id, index(slot));
                }
            }
            InterestOp::Ask(slots) => {
                let [mut held, mut pending, mut declined] = [WantBitmap::EMPTY; 3];
                let mut order: Vec<u32> = slots.iter().collect();
                let own = block.as_proposer;
                if own {
                    // Each demander gets other parts first. They then hold different
                    // parts for the rest.
                    let copies = |slot: &u32| block.demanded.get(&index(*slot)).copied();
                    order.sort_by_key(|slot| copies(slot).unwrap_or(0));
                } else {
                    self.subscribers.make_room(now, &session, order.len());
                }
                for slot in order {
                    let stored = block.stripes[stripe as usize].held[slot as usize].is_some();
                    let set = if own {
                        let copies = block.demanded.entry(index(slot)).or_default();
                        let room = u32::from(pending.count()) < coding.n.saturating_sub(coding.k);
                        if stored && room && *copies < DEMAND_COPIES {
                            *copies += 1;
                            step.outputs.push(BlockOutput::ForwardPart {
                                peer: session.0,
                                block_id,
                                index: index(slot),
                            });
                            &mut pending
                        } else {
                            &mut declined
                        }
                    } else if stored {
                        &mut held
                    } else if self.subscribers.add(now, session, &block_id, index(slot)) {
                        &mut pending
                    } else {
                        &mut declined
                    };
                    set.set(slot);
                }
                tracing::debug!(
                    %block_id,
                    stripe,
                    own,
                    held = held.count(),
                    pending = pending.count(),
                    declined = declined.count(),
                    "interest_answered"
                );
                step.outputs.push(BlockOutput::Interest {
                    session,
                    interest: Interest {
                        op: InterestOp::Reply {
                            held,
                            pending,
                            declined,
                        },
                        ..interest
                    },
                });
            }
            InterestOp::Reply {
                held,
                pending,
                declined,
            } => {
                let mut offers = Vec::new();
                for slot in held.iter() {
                    if block.asks.answer((stripe, slot), session, false) {
                        offers.push(index(slot));
                    }
                }
                for slot in pending.iter() {
                    block.asks.answer((stripe, slot), session, true);
                }
                for slot in declined.iter() {
                    block.asks.answer((stripe, slot), session, false);
                }
                if offers.is_empty() {
                    self.plan_stripes(now, block_id, &[stripe], peer_states, step);
                } else {
                    self.plan_offers(now, block_id, [(session.0, &offers[..])], peer_states, step);
                }
            }
        }
    }

    fn plan_offers<'a>(
        &mut self,
        now: Instant,
        block_id: block::Hash,
        offers: impl IntoIterator<Item = (NodeId, &'a [u32])>,
        peer_states: &[PullPeerState],
        step: &mut BlockStep,
    ) {
        let mut touched_stripes: Vec<u32> = Vec::new();
        {
            let Some(block) = self.blocks.get_mut(&block_id) else {
                return;
            };
            if block.phase != BlockPhase::Collecting {
                return;
            }
            for (peer, indices) in offers {
                for &idx in indices {
                    let Some((s, slot)) = block.meta.coding.split_index(idx) else {
                        continue;
                    };
                    // Stripe and slot indices fit usize on supported targets.
                    if let Some(st) = block.stripes.get_mut(s as usize) {
                        if let Some(ann) = st.announcers.get_mut(slot as usize) {
                            ann.insert(peer);
                        }
                        if touched_stripes.last() != Some(&s) {
                            touched_stripes.push(s);
                        }
                    }
                }
            }
        }
        touched_stripes.sort_unstable();
        touched_stripes.dedup();
        self.plan_stripes(now, block_id, &touched_stripes, peer_states, step);
    }

    /// Plan one contiguous group of already validated offers against shared credit.
    pub(super) fn step_offers(
        &mut self,
        now: Instant,
        block_id: block::Hash,
        offers: &[(NodeId, &[u32])],
        peer_states: &[PullPeerState],
    ) -> BlockStep {
        self.paths.tick(now);
        let mut step = BlockStep::default();
        self.plan_offers(
            now,
            block_id,
            offers.iter().copied(),
            peer_states,
            &mut step,
        );
        step
    }

    /// Plans `stripes` of `block_id` against one room. The room is built
    /// only when one of them can grant a pull, so a burst of `Have`s for
    /// stripes whose parts are all held or on the way costs no room or
    /// plan.
    fn plan_stripes(
        &mut self,
        now: Instant,
        block_id: block::Hash,
        stripes: &[u32],
        peer_states: &[PullPeerState],
        step: &mut BlockStep,
    ) {
        let plannable: Vec<u32> = stripes
            .iter()
            .copied()
            .filter(|&stripe| self.stripe_can_grant(now, block_id, stripe))
            .collect();
        if plannable.is_empty() {
            return;
        }
        let mut room = self.pull_room(peer_states);
        for stripe in plannable {
            self.plan_stripe(now, block_id, stripe, &mut room, step);
        }
    }

    /// Releases the session's claims on `slots`. Returns whether it released
    /// any.
    fn handle_release_claims(
        &mut self,
        (peer, session_gen): (NodeId, u64),
        block_id: block::Hash,
        stripe: u32,
        slots: &[u32],
        reason: ReleaseReason,
        step: &mut BlockStep,
    ) -> bool {
        let mut released_any = false;
        {
            let Some(block) = self.blocks.get_mut(&block_id) else {
                return false;
            };
            if block.phase != BlockPhase::Collecting {
                return false;
            }
            let Some(st) = block.stripes.get_mut(stripe as usize) else {
                return false;
            };
            for &slot in slots {
                // bpv1-63: only the session that holds the claim releases it.
                if st.claims.get(&slot) != Some(&(peer, session_gen)) {
                    // A `Want` the nearby rescue raced ends here. Late, it
                    // counts as it would have unraced.
                    let raced = st
                        .rescued
                        .get(&slot)
                        .is_some_and(|r| r.sender == (peer, session_gen) && r.late_at.is_none());
                    if raced {
                        st.rescued.remove(&slot);
                        if reason == ReleaseReason::Late {
                            step.events.push(BlockEvent::PullLate {
                                peer,
                                block_id,
                                stripe,
                                slot,
                            });
                        }
                    }
                    continue;
                }
                if reason == ReleaseReason::Late {
                    // bpv1-64: late release happens at most ONCE per index per block.
                    if !st.late_released.insert(slot) {
                        continue;
                    }
                    step.events.push(BlockEvent::PullLate {
                        peer,
                        block_id,
                        stripe,
                        slot,
                    });
                }
                st.claims.remove(&slot);
                let from_pool = st.pool_claims.remove(&slot) == Some((peer, session_gen));
                match reason {
                    ReleaseReason::Refused => {
                        // The session sent no request.
                        if let Some(asked) = st.pool_asked.get_mut(&slot).filter(|_| from_pool) {
                            asked.retain(|asked| *asked != peer);
                        }
                        st.recheck_sources = true;
                        st.waits_for_room.insert(peer);
                    }
                    ReleaseReason::Retired => {}
                    // Its pool lacks the transactions. It can still get the
                    // part and serve it.
                    ReleaseReason::Failed if from_pool => {}
                    ReleaseReason::Late | ReleaseReason::Failed => {
                        st.tried[slot as usize].insert(peer);
                    }
                }
                released_any = true;
            }
        }
        released_any
    }

    /// Frees a slot whose slices did not make the part, and returns its stripe
    /// to plan. Slices that only left gaps stay for the next supplier. Others
    /// may come from a wrong transaction of the pool, so the part comes whole.
    fn handle_part_unjoined(
        &mut self,
        session: (NodeId, u64),
        block_id: block::Hash,
        index: u32,
        fragment: Option<Fragment>,
    ) -> Option<(block::Hash, u32)> {
        let block = self.blocks.get_mut(&block_id)?;
        let (stripe, slot) = block.meta.coding.split_index(index)?;
        // Widening u32 to usize is lossless on supported targets.
        let st = block.stripes.get_mut(stripe as usize)?;
        if block.phase != BlockPhase::Collecting || !st.collecting() {
            return None;
        }
        metrics::counter!("zakura.p2p.bpv1.slices.unjoined",
            "gaps" => if fragment.is_some() { "true" } else { "false" })
        .increment(1);
        if st.claims.get(&slot) == Some(&session) {
            st.claims.remove(&slot);
        }
        // Another copy of the part came first.
        if st.held[slot as usize].is_some() {
            return Some((block_id, stripe));
        }
        let held = block.fragments.entry(index).or_default();
        match fragment {
            Some(fragment) if held.iter().all(|held| held.disjoint(&fragment)) => {
                held.push(Arc::new(fragment));
                // Two answers to one request can fill the gap between them. No
                // join checked them together, so the part comes whole.
                let bytes: usize = held.iter().map(|held| held.len()).sum();
                let gap = block.local_body.as_ref().and_then(|local| local.gap(index));
                // Widening u32 to usize is lossless on supported targets.
                if gap.is_none_or(|gap| bytes >= gap.bytes as usize) {
                    st.whole.insert(slot);
                    block.fragments.remove(&index);
                }
            }
            // Another peer's slices came first.
            Some(_) => {}
            None => {
                st.whole.insert(slot);
                block.fragments.remove(&index);
            }
        }
        Some((block_id, stripe))
    }

    /// Plans `own`, then every collecting stripe that waits for `peer`'s
    /// room, against one room. A part, a release, or a session's end frees
    /// room on `peer`, and a stripe of any block may wait for it. Only
    /// waiting stripes plan, so the work stays within the active blocks'
    /// stripes.
    fn plan_freed(
        &mut self,
        now: Instant,
        peer: NodeId,
        own: &[(block::Hash, u32)],
        peer_states: &[PullPeerState],
        step: &mut BlockStep,
    ) {
        self.plan_suppliers(now, &[peer], own, peer_states, step);
    }

    pub(super) fn flush_inserts(
        &mut self,
        now: Instant,
        plans: &mut InsertPlans,
        peer_states: &[PullPeerState],
    ) -> BlockStep {
        let mut step = BlockStep::default();
        self.paths.tick(now);
        #[cfg(test)]
        let start = Instant::now();
        #[cfg(test)]
        let counts = super::service::session_replay::probe().map(|p| p.totals());
        self.plan_suppliers(now, &plans.peers, &plans.stripes, peer_states, &mut step);
        #[cfg(test)]
        if let Some(p) = super::service::session_replay::probe() {
            let (a, b) = counts.unwrap();
            let (x, y) = p.totals();
            p.plans
                .fetch_add(x - a, std::sync::atomic::Ordering::Relaxed);
            p.rooms
                .fetch_add(y - b, std::sync::atomic::Ordering::Relaxed);
            p.sample("insert_plan", start.elapsed());
        }
        plans.peers.clear();
        plans.stripes.clear();
        plans.count = 0;
        step
    }

    fn plan_suppliers(
        &mut self,
        now: Instant,
        peers: &[NodeId],
        own: &[(block::Hash, u32)],
        peer_states: &[PullPeerState],
        step: &mut BlockStep,
    ) {
        let waiting = self.waiting_for_suppliers(Some(peers));
        let own: Vec<(block::Hash, u32)> = own
            .iter()
            .copied()
            .filter(|&(block_id, stripe)| self.stripe_can_grant(now, block_id, stripe))
            .collect();
        if own.is_empty() && waiting.is_empty() {
            return;
        }
        let mut room = self.pull_room(peer_states);
        for &(block_id, stripe) in &own {
            self.plan_stripe(now, block_id, stripe, &mut room, step);
        }
        if !peers
            .iter()
            .any(|p| room.get(p).is_some_and(|&(_, window, ..)| window > 0))
        {
            return;
        }
        for (block_id, stripe) in waiting {
            if own.contains(&(block_id, stripe)) {
                continue;
            }
            // Earlier grants can exhaust a supplier's byte allowance even when
            // it still has request slots. Keep its waiters for the next release.
            if option_env!("ZAKURA_PRIVATE_BLOCK_MB") == Some("256") {
                let block = &self.blocks[&block_id];
                let st = &block.stripes[stripe as usize];
                let bytes = u64::from(block.meta.coding.part_bytes);
                let can_send = |p: &NodeId| {
                    room.get(p).is_some_and(|&(ahead, window, ..)| {
                        window > 0 && self.paths.arrival_with_room(p, ahead, bytes, now).is_some()
                    })
                };
                // Recheck the full search for a rescue, a refused grant, or
                // a new source that finished since we last ranked the stripe.
                if st.held_count.saturating_add(NEARBY_RESCUE_TAIL_PARTS) < block.meta.coding.k
                    && !st
                        .waits_for_room
                        .iter()
                        .chain(block.done_peers.iter().filter(|peer| {
                            st.repair_round > 0
                                || (block.meta.is_compact()
                                    && (**peer != block.meta.proposer_node
                                        || block.asks_proposer()))
                        }))
                        .any(can_send)
                    && !st.recheck_sources
                {
                    continue;
                }
            }
            self.plan_stripe(now, block_id, stripe, &mut room, step);
        }
    }

    /// The collecting stripes that wait for `peer`'s room, or for any
    /// peer's room when `peer` is `None`, in block and stripe order.
    fn waiting_for_room(&self, peer: Option<NodeId>) -> Vec<(block::Hash, u32)> {
        self.waiting_for_suppliers(peer.as_ref().map(std::slice::from_ref))
    }

    fn waiting_for_suppliers(&self, peer: Option<&[NodeId]>) -> Vec<(block::Hash, u32)> {
        let mut waiting: Vec<(block::Hash, u32)> = self
            .blocks
            .iter()
            .filter(|(_, block)| block.phase == BlockPhase::Collecting)
            .flat_map(|(&block_id, block)| {
                block
                    .stripes
                    .iter()
                    .enumerate()
                    .filter(move |(_, st)| match peer {
                        Some(peers) => peers.iter().any(|p| st.waits_for_room.contains(p)),
                        None => st.awaiting_compact || !st.waits_for_room.is_empty(),
                    })
                    // A stripe has at most `MAX_N` slots, so the index fits u32.
                    .map(move |(s_idx, _)| (block_id, s_idx as u32))
            })
            .collect();
        waiting.sort_by_key(|&(block_id, stripe)| (block_id.0, stripe));
        waiting
    }

    /// Compute the same byte total as `owed_by_session` for a single
    /// sender. A push needs no credit table for the other sessions.
    fn ahead_for_push(&self, peer: NodeId, session_gen: u64) -> u64 {
        let session = (peer, session_gen);
        let pipelined = self.config.pipeline_pulls && !self.proof_backed_up();
        let mut bytes = 0_u64;
        for block in self.blocks.values() {
            let coding = block.meta.coding;
            let size = u64::from(coding.part_bytes);
            for (stripe, st) in block.stripes.iter().enumerate() {
                for (&slot, &owner) in &st.claims {
                    if owner != session {
                        continue;
                    }
                    // The coding bounds the stripe count to a u32.
                    if pipelined
                        && coding.wire_index(stripe as u32, slot).is_some_and(|i| {
                            block.part_charges.contains_key(&(i, peer, session_gen))
                        })
                    {
                        continue;
                    }
                    let size = st.sliced.get(&slot).copied().unwrap_or(size);
                    bytes = bytes.saturating_add(size);
                }
                for pending in st.incoming.values() {
                    if pending.sender == session {
                        bytes = bytes.saturating_add(size);
                    }
                }
            }
        }
        bytes
    }

    /// The parts each peer session owes this node, by the table's own
    /// records: the slots it claimed for the session's pulls, and the slots
    /// the session flagged and has not delivered. With pipelined pulls
    /// (`pipeline_pulls`), a claimed part that arrived and
    /// waits for its proof is no longer owed: its bytes crossed the link.
    /// A proof backlog keeps such parts owed, so the pull window holds back
    /// the node's own requests until its verifiers catch up.
    fn owed_by_session(
        &self,
        capacity_hint: usize,
    ) -> HashMap<(NodeId, u64), Owed, FastNodeHashBuilder> {
        let pipelined = self.config.pipeline_pulls && !self.proof_backed_up();
        let mut owed: HashMap<(NodeId, u64), Owed, FastNodeHashBuilder> =
            HashMap::with_capacity_and_hasher(capacity_hint, FastNodeHashBuilder);
        for block in self.blocks.values() {
            let coding = block.meta.coding;
            let part_bytes = u64::from(coding.part_bytes);
            for (s_idx, st) in block.stripes.iter().enumerate() {
                // A stripe index fits u32.
                let stripe = s_idx as u32;
                for (&slot, owner) in &st.claims {
                    let arrived = pipelined
                        && coding.wire_index(stripe, slot).is_some_and(|index| {
                            block.part_charges.contains_key(&(index, owner.0, owner.1))
                        });
                    if arrived {
                        continue;
                    }
                    let entry = owed.entry(*owner).or_default();
                    let bytes = st.sliced.get(&slot).copied().unwrap_or(part_bytes);
                    let shares = shares(bytes, part_bytes);
                    entry.claimed_shares = entry.claimed_shares.saturating_add(shares);
                    entry.claimed_bytes = entry.claimed_bytes.saturating_add(bytes);
                }
                for pending in st.incoming.values() {
                    let entry = owed.entry(pending.sender).or_default();
                    entry.incoming_bytes = entry.incoming_bytes.saturating_add(part_bytes);
                }
            }
        }
        owed
    }

    /// Whether this node's unverified peer parts reach four times its
    /// concurrent proof limit. A healthy node verifies a part in well under
    /// a millisecond and stays far below it.
    fn proof_backed_up(&self) -> bool {
        let pending_proofs: usize = self.blocks.values().map(|b| b.part_charges.len()).sum();
        pending_proofs >= self.config.verify_concurrency.max(1).saturating_mul(4)
    }

    /// The pull room of each pullable peer for one input's plans.
    ///
    /// A session's snapshot lags the table: the session counts a grant only
    /// once it takes the `GrantPull`. The table's claims on the session are
    /// grants it already made, so `ahead` is at least their bytes and the
    /// window at most `PULL_WINDOW` less their parts. The peer writes the
    /// parts it flagged ahead of any later pull on the same data stream, so
    /// those parts add to `ahead`. The input's plans share the room, so each
    /// plan sees the grants of the plans before it. Each input builds it
    /// after it drops claims and pushes, so it counts only what peers still
    /// owe.
    fn pull_room(&self, peer_states: &[PullPeerState]) -> PullRoom {
        #[cfg(test)]
        if let Some(p) = super::service::session_replay::probe() {
            p.allrooms
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        let owed = self.owed_by_session(peer_states.len());
        let mut room = HashMap::with_capacity_and_hasher(peer_states.len(), FastNodeHashBuilder);
        for ps in peer_states {
            if !ps.can_pull {
                continue;
            }
            let owed = owed
                .get(&(ps.peer, ps.session_gen))
                .copied()
                .unwrap_or_default();
            let window = ps
                .window_remaining
                .saturating_mul(PART_SHARES)
                .min((PULL_WINDOW * PART_SHARES).saturating_sub(owed.claimed_shares));
            if window > 0 {
                let ahead = ps
                    .ahead_bytes
                    .max(owed.claimed_bytes)
                    .saturating_add(owed.incoming_bytes);
                room.insert(ps.peer, (ahead, window, ps.session_gen, ps.split));
            }
        }
        room
    }

    /// Whether a plan of `stripe` of `block_id` could grant a pull: the
    /// stripe still collects and lacks `k` held or pending parts, or its
    /// tail has a distant push the nearby rescue may take over. A stripe
    /// that can't is settled here as [`Self::plan_stripe`] would leave it:
    /// waiting for no peer's room.
    fn stripe_can_grant(&mut self, now: Instant, block_id: block::Hash, stripe: u32) -> bool {
        let nearby = self.config.nearby_backup_pull_rtt;
        let proof_backed_up = self.proof_backed_up();
        let paths = &self.paths;
        let Some(block) = self
            .blocks
            .get_mut(&block_id)
            .filter(|block| block.phase == BlockPhase::Collecting)
        else {
            return false;
        };
        if block.defers_pulls(now) {
            return false;
        }
        let k = block.meta.coding.k;
        // Widening u32 to usize is lossless on supported targets.
        let Some(st) = block.stripes.get_mut(stripe as usize) else {
            return false;
        };
        if st.collecting() {
            if st.held_count.saturating_add(st.pending_count()) < k {
                return true;
            }
            let distant_tail = !nearby.is_zero()
                && (!proof_backed_up || st.repair_round > 0)
                && st.held_count.saturating_add(NEARBY_RESCUE_TAIL_PARTS) >= k
                && st
                    .incoming
                    .iter()
                    .map(|(&slot, pending)| (slot, pending.sender.0))
                    .chain(st.claims.iter().map(|(&slot, &(peer, _))| (slot, peer)))
                    .any(|(slot, peer)| {
                        slot < k && !st.verifying(slot) && is_distant(paths, &peer)
                    });
            if distant_tail
                || (!nearby.is_zero() && st.last_parity(&block.meta.coding, paths).is_some())
            {
                return true;
            }
        }
        st.waits_for_room.clear();
        false
    }

    /// Arrival-ordered pull planner (`decision-12`).
    ///
    /// Fills `k - held - pending` one part at a time:
    /// - Picks the announcer with the earliest `arrival(P, ahead + part_bytes)`
    ///   among announcers with room under the 1-RTT transfer cap.
    /// - Prefers source slots (`0..k`) when arrival times tie (encouraging the
    ///   all-systematic fast path, `decision-10`).
    /// - Leaves parts unclaimed if no announcer has room.
    ///
    /// Each grant spends its peer's `room`.
    fn plan_stripe(
        &mut self,
        now: Instant,
        block_id: block::Hash,
        stripe: u32,
        room: &mut PullRoom,
        step: &mut BlockStep,
    ) {
        #[cfg(test)]
        if let Some(p) = super::service::session_replay::probe() {
            p.allplans
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        let proof_backed_up = self.proof_backed_up();
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return;
        };
        // Ticks also plan expired pushes directly, outside stripe_can_grant.
        if block.phase != BlockPhase::Collecting || block.defers_pulls(now) {
            return;
        }
        let coding = block.meta.coding;
        let part_bytes = u64::from(coding.part_bytes);
        let nearby = self.config.nearby_backup_pull_rtt;
        // Until the hints are here and the compact job's lookup ends, nobody
        // knows which parts to pull. The first tick past the rebuild's time
        // pulls them even if a hint is lost or the worker stalls.
        let looking = block.compact_work.is_some() && block.rebuild_lacks.is_none();
        let defer = (looking || block.pieces.is_some() || block.hint_check.is_some())
            && now < block.parts_expected_at();
        // The gaps of the pieces that were looked up need no more waiting.
        let early = defer
            .then(|| block.early_lacks.get(&stripe))
            .flatten()
            .map(|slots| slots.iter().copied().collect());
        let waits = defer && early.is_none();
        let lacks = early.or_else(|| block.rebuild_lacks_in(stripe));
        // The rebuild's gaps stay gaps once it ends, so a node keeps asking for
        // them until a repair round asks everyone.
        let rebuilt = block.meta.is_compact() && block.compact_work.is_none();
        let gaps_known = lacks.is_some() || rebuilt;
        let asks_proposer = block.meta.is_compact() && block.asks_proposer();
        let local = block
            .local_body
            .clone()
            .zip(block.part_tree.clone())
            .filter(|_| self.config.slices != SliceUse::Never);
        let rescue = NearbyRescue::new(&self.paths, block, nearby, proof_backed_up);
        let seed = block.tiebreak_seed;
        let Some(st) = block.stripes.get_mut(stripe as usize) else {
            return;
        };
        st.waits_for_room.clear();
        st.recheck_sources = false;
        st.awaiting_compact = defer && st.collecting();
        if waits || st.assemblable || st.decoding() {
            return;
        }
        // decision-20: a repair round may also ask any `BlockDone` peer. So
        // may a plan of a compact block, whose proposer seeds only the peers
        // that can't rebuild it.
        let mut done_peers: Vec<NodeId> = if st.repair_round > 0 {
            block.done_peers.iter().copied().collect()
        } else if block.meta.is_compact() {
            let proposer = block.meta.proposer_node;
            let done = block.done_peers.iter().copied();
            done.filter(|peer| asks_proposer || *peer != proposer)
                .collect()
        } else {
            Vec::new()
        };
        done_peers.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        let mut grants: HashMap<NodeId, PlannedPull> = HashMap::new();
        rescue.take_distant_tail(
            now,
            &self.paths,
            st,
            &coding,
            room,
            &mut grants,
            &block.retired_sessions,
        );
        if let Some((peer, grant)) =
            rescue.race_last_parity(now, &self.paths, st, &coding, room, &block.retired_sessions)
        {
            tracing::debug!(%block_id, stripe, ?peer, requested = ?grant.requested, "last_part_granted");
            grants.insert(peer, grant);
        }
        let already = st.held_count.saturating_add(st.pending_count());
        let mut needed = coding.k.saturating_sub(already);
        // The slots to pull: every slot, or while the compact job rebuilds the
        // others, the source slots that it can't.
        // Only the winning slot changes availability during this plan.
        let mut slots: Vec<u32> = lacks.unwrap_or_else(|| (0..coding.n).collect());
        slots.retain(|&slot| st.open(slot, coding.k));
        // The coding bounds the slot count to a u32.
        needed = needed.min(slots.len() as u32);

        // The bytes of each source that comes as slices.
        let slice_bytes = |slot: u32| {
            let (local, _) = local.as_ref()?;
            let index = coding.wire_index(stripe, slot)?;
            let held = block.fragments.get(&index).into_iter().flatten();
            let held: usize = held.map(|held| held.len()).sum();
            // Widening usize to u64 is lossless on supported targets.
            let bytes = u64::from(local.gap(index)?.bytes).saturating_sub(held as u64);
            let shorter = bytes.saturating_add(SLICE_OVERHEAD) < part_bytes;
            (shorter || self.config.slices == SliceUse::Always).then_some(bytes)
        };
        let sliced: BTreeMap<u32, u64> = slots
            .iter()
            .filter(|&&slot| slot < coding.k && !st.whole.contains(&slot))
            .filter_map(|&slot| slice_bytes(slot).map(|bytes| (slot, bytes)))
            .collect();
        let mask_bytes = |slot: u32| {
            let gap = local.as_ref()?.0.gap(coding.wire_index(stripe, slot)?)?;
            Some(gap.mask_bytes())
        };
        // One request per supplier carries the masks of all its slices.
        let mut masks: HashMap<NodeId, usize> = HashMap::new();
        // Widening usize to u64 is lossless on supported targets.
        let slice_mean = sliced.values().sum::<u64>() / (sliced.len() as u64).max(1);
        // Parity can stand in for a source, once the stripe decodes.
        if gaps_known && self.config.slices == SliceUse::Shorter && !sliced.is_empty() {
            slots.extend((coding.k..coding.n).filter(|&slot| st.open(slot, coding.k)));
            slots.sort_unstable();
            slots.dedup();
        }

        // The peers whose pools may fill a gap before any peer holds its part.
        let pools: Vec<NodeId> = if self.config.pool_slices {
            let proposer = block.meta.proposer_node;
            let split = room.iter().filter(|(_, room)| room.3);
            let peers = split.map(|(peer, _)| *peer);
            peers.filter(|peer| *peer != proposer).collect()
        } else {
            Vec::new()
        };

        // A stripe has at most `MAX_N` claims, so the count fits a u32.
        let share = (st.claims.len() as u32 + needed).div_ceil(2);

        // Only the winner spends room. Keep other suppliers' estimates
        // across slots and grants in this plan, including full windows.
        let mut ranks = HashMap::new();
        while needed > 0 && !room.is_empty() {
            // Find the best `(slot, peer)` pair across all open slots:
            // earliest arrival bucket, then source before parity
            // (`decision-10`), then supplier rank, then slot.
            /// The key, the time until the stripe can use the part, the slot,
            /// its supplier, its bytes, and whether they are slices.
            type Pull = (
                (u128, bool, SupplierRank, u32),
                Duration,
                u32,
                NodeId,
                u64,
                bool,
            );
            let mut best: Option<Pull> = None;
            // The best pair whose supplier has less than half of the pulls.
            let mut other: Option<Pull> = None;

            for &slot in &slots {
                let tried = &st.tried[slot as usize];
                let announcers = &st.announcers[slot as usize];
                let sources = announcers
                    .iter()
                    .chain(done_peers.iter().filter(|peer| !announcers.contains(*peer)))
                    .chain(rescue.done_sources(slot, coding.k, announcers));
                let open = |peer: &&NodeId| !tried.contains(*peer);
                let mut holders = sources.filter(open).peekable();
                let held = holders.peek().is_some();
                let index = coding.wire_index(stripe, slot);
                let asks = st.pool_asked.get(&slot).map_or(0, Vec::len);
                let gaps = index.is_some_and(|index| block.fragments.contains_key(&index));
                let may_ask = !held && sliced.contains_key(&slot) && asks < 2;
                let gap = local.as_ref().zip(index).filter(|_| may_ask);
                let gap = gap.and_then(|((local, _), index)| local.gap(index));
                let unasked = |peer: &&NodeId| !st.asked_pool(slot, peer);
                let likely = |peer: &NodeId| gap.is_some_and(|gap| gap.likely.contains(peer));
                // Any pool may do if relay named none that is left.
                let named = pools.iter().filter(open).filter(unasked).any(likely);
                // A second pool is worth a round trip only if the first had
                // some, or if relay named it.
                let ask_pool = may_ask && (asks == 0 || gaps || named);
                let from_pools = pools
                    .iter()
                    .filter(|_| ask_pool)
                    .filter(open)
                    .filter(unasked)
                    .filter(|peer| !named || likely(peer));
                for &peer in holders.chain(from_pools) {
                    // An older session gets the part whole. So does one whose
                    // request has no room for another mask.
                    let split = room.get(&peer).is_some_and(|room| room.3);
                    let asked = masks.get(&peer).copied().unwrap_or(0);
                    let mask_fits =
                        || mask_bytes(slot).is_some_and(|mask| asked + mask <= MAX_MASK_BYTES);
                    let bytes = sliced.get(&slot).filter(|_| split && mask_fits());
                    let slices = bytes.is_some();
                    // A pool has no whole part to send.
                    if !held && !slices {
                        continue;
                    }
                    // One estimate serves all slices of the stripe.
                    let bytes = bytes.copied().unwrap_or(part_bytes);
                    let decodes = slot >= coding.k && !sliced.is_empty();
                    let decode = if decodes {
                        decode_time(&coding)
                    } else {
                        Duration::ZERO
                    };
                    let form = (peer, slices, decodes);
                    let Some((arrival, rank)) = *ranks.entry(form).or_insert_with(|| {
                        let bytes = if slices { slice_mean } else { part_bytes };
                        let &(ahead, _, session, _) = room.get(&peer)?;
                        if block.retired_sessions.contains(&(peer, session)) {
                            return None;
                        }
                        let arrival = self.paths.pull_arrival(&peer, ahead, bytes, now);
                        let rank = SupplierRank::new(
                            &self.paths,
                            bytes,
                            &arrival,
                            ahead,
                            &peer,
                            seed,
                            decode,
                        );
                        Some((arrival, rank))
                    }) else {
                        continue;
                    };
                    // The estimate used the mean, but the gap itself must fit
                    // both the window and the path.
                    let fits = |&(ahead, window, _, _): &(u64, u32, _, _)| {
                        window >= shares(bytes, part_bytes)
                            && arrival.has_room(ahead, bytes, part_bytes)
                    };
                    if !room.get(&peer).is_some_and(fits) {
                        continue;
                    }
                    let usable = arrival.at.saturating_duration_since(now) + decode;
                    let key = (rank.bucket, slot >= coding.k, rank, slot);
                    if best.as_ref().is_none_or(|(b_key, ..)| key < *b_key) {
                        best = Some((key, usable, slot, peer, bytes, slices));
                    }
                    if self.config.two_suppliers
                        && other.as_ref().is_none_or(|(b_key, ..)| key < *b_key)
                        && st.claimed_from(&peer) < share
                    {
                        other = Some((key, usable, slot, peer, bytes, slices));
                    }
                }
            }
            // It takes this pull unless its part would come late.
            if let (Some((_, first, ..)), Some((_, second, ..))) = (&best, &other) {
                if *second <= first.saturating_mul(SLOW_X) {
                    best = other;
                }
            }

            let Some((_, _, slot, peer, bytes, slices)) = best else {
                break;
            };

            slots.retain(|&open| open != slot);
            ranks.retain(|&(other, ..), _| other != peer);
            let Some((ahead, window, session_gen, _)) = room.get_mut(&peer) else {
                break;
            };
            // The deadline is the network's alone, for this gap's own bytes.
            let arrival = self.paths.pull_arrival(&peer, *ahead, bytes, now);
            *ahead = ahead.saturating_add(bytes);
            *window = window.saturating_sub(shares(bytes, part_bytes));
            let session_gen = *session_gen;
            if slices {
                *masks.entry(peer).or_default() += mask_bytes(slot).unwrap_or(0);
                st.sliced.insert(slot, bytes);
            } else {
                st.sliced.remove(&slot);
            }
            // A supplier that neither announced the part nor finished the block
            // answers from its pool.
            let announcers = &st.announcers[slot as usize];
            let mut holders = announcers
                .iter()
                .chain(done_peers.iter())
                .chain(rescue.done_sources(slot, coding.k, announcers));
            if holders.any(|holder| *holder == peer) {
                st.pool_claims.remove(&slot);
            } else {
                st.pool_asked.entry(slot).or_default().push(peer);
                st.pool_claims.insert(slot, (peer, session_gen));
            }
            st.claims.insert(slot, (peer, session_gen));
            let grant = grants.entry(peer).or_insert(PlannedPull {
                session_gen,
                requested: WantBitmap::EMPTY,
                arrival,
            });
            grant.requested.set(slot);
            if arrival.at > grant.arrival.at {
                grant.arrival = arrival;
            }
            needed -= 1;
        }

        // Short of `k`, every untried source of a free slot lacked room, or
        // the loop would have granted it one. The stripe waits for them.
        if needed > 0 {
            for &slot in &slots {
                let tried = &st.tried[slot as usize];
                let announcers = &st.announcers[slot as usize];
                st.waits_for_room.extend(
                    announcers
                        .iter()
                        .chain(done_peers.iter())
                        .chain(rescue.done_sources(slot, coding.k, announcers))
                        .filter(|peer| {
                            !tried.contains(*peer)
                                && !room.get(*peer).is_some_and(|&(_, _, session, _)| {
                                    block.retired_sessions.contains(&(**peer, session))
                                })
                        }),
                );
            }
        }

        if self.config.late_suppliers && needed > 0 && gaps_known && st.repair_round == 0 {
            let asks = &mut block.asks;
            let proposer = block.meta.proposer_node;
            // The peers that may get the parts first, nearest first.
            let mut near: Vec<_> = room
                .iter()
                .filter(|&(peer, &(_, _, session, _))| {
                    *peer != proposer && !block.retired_sessions.contains(&(*peer, session))
                })
                .map(|(peer, &(_, _, session, _))| (self.paths.pull_rtt(peer), *peer, session))
                .collect();
            near.sort_by_key(|&(rtt, peer, _)| (rtt, peer_tiebreak(seed, &peer)));
            let peers: Vec<_> = near.iter().map(|&(_, peer, _)| peer).collect();
            let mut messages: BTreeMap<usize, WantBitmap> = BTreeMap::new();
            let mut demand = WantBitmap::EMPTY;
            for &slot in slots.iter().filter(|&&slot| slot < coding.k) {
                let tried = &st.tried[slot as usize];
                let mut known = st.announcers[slot as usize].iter().chain(&done_peers);
                if known.any(|peer| !tried.contains(peer)) {
                    continue;
                }
                let at = (stripe, slot);
                let next = asks.next(at, &peers);
                if next.peer {
                    let free = |peer: &NodeId| !asks.asked_of(at, peer);
                    if let Some(to) = peers.iter().position(free) {
                        messages.entry(to).or_insert(WantBitmap::EMPTY).set(slot);
                        let (rtt, peer, session) = near[to];
                        asks.ask(at, (peer, session), now + rtt.saturating_mul(SLOW_X));
                    }
                }
                if next.proposer && room.contains_key(&proposer) {
                    asks.demand(at);
                    demand.set(slot);
                }
            }
            let mut send = |session, slots: WantBitmap| {
                step.outputs.push(BlockOutput::Interest {
                    session,
                    interest: Interest {
                        block_id,
                        stripe,
                        op: InterestOp::Ask(slots),
                    },
                });
            };
            for (to, slots) in messages {
                let (_, peer, session) = near[to];
                send((peer, session), slots);
            }
            if !demand.is_empty() {
                send((proposer, room[&proposer].2), demand);
            }
        }
        // Only a peer much nearer than the supplier could still win with a part
        // that it has yet to get. Any other subscription ends.
        for grant in grants.values() {
            for slot in grant.requested.iter() {
                let at = (stripe, slot);
                let wait = grant.arrival.at.saturating_duration_since(now);
                let subscribed = block.asks.subscribed(at);
                if subscribed.is_some_and(|(peer, _)| self.paths.pull_rtt(&peer) * 2 > wait) {
                    cancel_ask(&mut block.asks, block_id, at, step);
                }
            }
        }

        // Emit grants in deterministic peer order.
        let mut grant_list: Vec<(NodeId, PlannedPull)> = grants.into_iter().collect();
        grant_list.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));

        let pulls = self.config.tree_use == TreeUse::Pull;
        let whole = match block.part_tree.as_ref().filter(|_| pulls) {
            Some(tree) => PartCheck::Tree(Arc::clone(tree)),
            None => PartCheck::Proof,
        };
        for (peer, grant) in grant_list {
            let [mut parts, mut proven, mut slices] = [WantBitmap::EMPTY; 3];
            for slot in grant.requested.iter() {
                if st.sliced.contains_key(&slot) {
                    slices.set(slot);
                } else if st.whole.contains(&slot) {
                    proven.set(slot);
                } else {
                    parts.set(slot);
                }
            }
            let ask = local
                .as_ref()
                .filter(|_| !slices.is_empty())
                .map(|(local, tree)| {
                    let held = slices
                        .iter()
                        .filter_map(|slot| coding.wire_index(stripe, slot))
                        .filter_map(|index| Some((index, block.fragments.get(&index)?.clone())));
                    SliceAsk::new(Arc::clone(local), Arc::clone(tree), held.collect())
                });
            let ask = ask.filter(|ask| ask.masks(stripe, &slices).is_some());
            if ask.is_none() {
                for slot in slices.iter() {
                    st.sliced.remove(&slot);
                    parts.set(slot);
                }
            }
            let ask = ask.map(|ask| (slices, PartCheck::Slices(Arc::new(ask))));
            let parts = (!parts.is_empty()).then(|| (parts, whole.clone()));
            // A part whose slices failed comes with its proof.
            let proven = (!proven.is_empty()).then_some((proven, PartCheck::Proof));
            for (requested, check) in ask.into_iter().chain(parts).chain(proven) {
                step.outputs.push(BlockOutput::GrantPull {
                    peer,
                    session_gen: grant.session_gen,
                    block_id,
                    stripe,
                    requested,
                    arrival: grant.arrival,
                    check,
                });
            }
        }
    }

    /// Sends an admitted block's metadata pieces, once it holds all of them.
    fn send_hints(&self, block_id: block::Hash, step: &mut BlockStep) {
        if let Some((manifest, compact)) = self.split_hints(&block_id) {
            step.outputs.push(BlockOutput::HintsReady {
                block_id,
                manifest,
                compact,
            });
        }
    }

    /// Stores a verified metadata piece. The last one starts the pool lookup
    /// and the relay of every piece.
    fn handle_hints_verified(
        &mut self,
        block_id: block::Hash,
        frame: PieceFrame,
        step: &mut BlockStep,
    ) {
        let mode = self.config.hint_mode;
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return;
        };
        let coding = block.meta.coding;
        let collecting = block.phase == BlockPhase::Collecting;
        let Some(pieces) = &mut block.pieces else {
            return;
        };
        if pieces.wants(frame.piece()).is_none() {
            return;
        }
        let stored = pieces.store(frame.piece(), frame.body());
        if stored == Stored::Misfit {
            // The proposer committed to it, so no peer has a better copy.
            block.pieces = None;
            step.outputs.push(BlockOutput::HintsRefused { block_id });
            return;
        }
        let complete = stored == Stored::Last;
        if !complete && collecting && mode >= HintMode::Lookup {
            if let Some(run) = pieces.hints(frame.piece(), frame.body()) {
                step.outputs.push(BlockOutput::LookupHints {
                    block_id,
                    coding,
                    run,
                });
            }
        }
        if mode == HintMode::Forward {
            step.outputs
                .push(BlockOutput::ForwardHints { block_id, frame });
        }
        if !complete {
            return;
        }
        if let Some(compact) = block.pieces.take().and_then(|pieces| pieces.join(&coding)) {
            let work_id = alloc_work_id(&mut self.next_work_id);
            block.hint_check = Some((work_id, compact.clone()));
            step.outputs.push(BlockOutput::CheckHints {
                block_id,
                work_id,
                coding,
                part_root: block.meta.part_root,
                compact,
            });
        } else {
            step.outputs.push(BlockOutput::HintsRefused { block_id });
        }
    }

    fn finish_hints(
        &mut self,
        now: Instant,
        block_id: block::Hash,
        peer_states: &[PullPeerState],
        step: &mut BlockStep,
    ) {
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return;
        };
        let coding = block.meta.coding;
        let collecting = block.phase == BlockPhase::Collecting;
        let mode = self.config.hint_mode;
        // The proposer's hints may contradict each other. The parts still
        // decide, and the pieces go no further.
        if block.meta.compact.is_none() {
            block.piece_hits.clear();
            block.early_lacks.clear();
            tracing::debug!(%block_id, "hints do not describe their block");
        }
        if mode != HintMode::Forward {
            self.send_hints(block_id, step);
        }
        if collecting {
            self.start_compact(block_id, step);
        }
        // Without a lookup, the stripes stop waiting for its result.
        if self.blocks[&block_id].compact_work.is_none() {
            let stripes: Vec<_> = (0..coding.stripes).collect();
            self.plan_stripes(now, block_id, &stripes, peer_states, step);
        }
    }

    /// Asks peers for the gaps of one piece, while other pieces are on the way or
    /// the whole block's lookup runs. That lookup decides again on every hint.
    fn handle_hints_looked_up(
        &mut self,
        now: Instant,
        block_id: block::Hash,
        hits: Arc<PieceHits>,
        peer_states: &[PullPeerState],
        step: &mut BlockStep,
    ) {
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return;
        };
        let looking = block.compact_work.is_some() && block.rebuild_lacks.is_none();
        if block.phase != BlockPhase::Collecting
            || !(looking || block.pieces.is_some() || block.hint_check.is_some())
        {
            return;
        }
        let mut stripes = Vec::new();
        for &part in &hits.missing_parts {
            let (stripe, slot) = block.meta.coding.source_slot(part);
            // A block has fewer than 2^32 parts.
            let (stripe, slot) = (stripe as u32, slot as u32);
            if block.early_lacks.entry(stripe).or_default().insert(slot) {
                stripes.push(stripe);
            }
        }
        if block.pieces.is_some() || block.hint_check.is_some() {
            block.piece_hits.push(hits);
        }
        stripes.sort_unstable();
        stripes.dedup();
        self.plan_stripes(now, block_id, &stripes, peer_states, step);
    }

    fn start_compact(&mut self, block_id: block::Hash, step: &mut BlockStep) {
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return;
        };
        let Some(compact) = block.meta.compact.as_ref() else {
            return;
        };
        let coding = block.meta.coding;
        let charge = local_part_charge(&coding)
            .saturating_mul(u64::from(coding.k))
            .saturating_mul(u64::from(coding.stripes));
        let used: u64 = self.compact_jobs.values().map(|(_, bytes)| bytes).sum();
        if self.compact_jobs.len() >= self.config.max_concurrent_blocks
            || charge > self.config.part_buffer_bytes.saturating_sub(used)
        {
            return;
        }
        let work_id = alloc_work_id(&mut self.next_work_id);
        self.compact_jobs.insert(work_id, (block_id, charge));
        block.compact_work = Some(work_id);
        let known = std::mem::take(&mut block.piece_hits);
        step.outputs.push(BlockOutput::StartCompact {
            known,
            work_id,
            block_id,
            coding,
            part_root: block.meta.part_root,
            compact: compact.clone(),
            tree: block.part_tree.clone(),
        });
    }

    fn install_compact(
        &mut self,
        now: Instant,
        work_id: WorkId,
        parts: Vec<VerifiedPart>,
        peer_states: &[PullPeerState],
        step: &mut BlockStep,
    ) {
        let Some((block_id, _)) = self.compact_jobs.remove(&work_id) else {
            return;
        };
        tracing::info!(%block_id, verified = parts.len(), "compact_reconstruction");
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return;
        };
        if block.compact_work != Some(work_id) {
            return;
        }
        block.compact_work = None;
        block.rebuild_lacks = None;
        // A block that committed from the pool still needs its parts for peers.
        if !matches!(block.phase, BlockPhase::Collecting | BlockPhase::Done) {
            return;
        }
        let coding = block.meta.coding;
        let charge = local_part_charge(&coding);
        let mut room = self
            .config
            .part_buffer_bytes
            .saturating_sub(self.part_buffer_bytes());
        let before = room;
        for part in parts {
            if room < charge {
                break;
            }
            let Some((stripe, slot)) = coding.split_index(part.index()) else {
                continue;
            };
            let block = &self.blocks[&block_id];
            // A network winner or an in-flight decode already covers this slot.
            let st = &block.stripes[stripe as usize];
            if !matches!(block.phase, BlockPhase::Collecting | BlockPhase::Done)
                || part.part_root() != block.meta.part_root
                || slot >= coding.k
                || !st.collecting()
                || st.has(slot, coding.k)
            {
                continue;
            }
            room -= charge;
            self.store_part(now, block_id, part, Delivery::Local { charge }, step);
        }
        // Start the jobs only now, so a stripe whose sources are all here needs no decode for
        // the parity parts that peers pushed in the meantime.
        for stripe in 0..coding.stripes {
            self.start_stripe_job(now, block_id, stripe, step);
        }
        self.maybe_assemble_and_verify(now, block_id, step);
        if !self.blocks[&block_id].announces_parts() {
            step.outputs.retain(|output| {
                !matches!(
                    output,
                    BlockOutput::PartReady { block_id: ready, push: false, .. }
                        | BlockOutput::NotifyStripeDone { block_id: ready, .. }
                        if *ready == block_id
                )
            });
        }
        tracing::info!(%block_id, installed = (before - room) / charge, stripes = coding.stripes, "compact_install");
        // A complete miss still needs to restart every deferred stripe.
        let stripes: Vec<_> = (0..coding.stripes).collect();
        self.plan_stripes(now, block_id, &stripes, peer_states, step);
    }

    /// Stores a delivered part and goes on with its block. Returns the part's
    /// stripe when it still needs parts, to plan again.
    fn handle_insert_part(
        &mut self,
        now: Instant,
        block_id: block::Hash,
        part: VerifiedPart,
        delivery: Delivery,
        step: &mut BlockStep,
    ) -> Option<u32> {
        let stripe = self.store_part(now, block_id, part, delivery, step)?;
        self.start_stripe_job(now, block_id, stripe, step);
        // Check if every stripe is now assemblable (e.g., all-systematic fast path).
        self.maybe_assemble_and_verify(now, block_id, step);
        let block = self.blocks.get(&block_id)?;
        (block.stripes[stripe as usize].held_count < block.meta.coding.k).then_some(stripe)
    }

    /// Stores a delivered part. Returns its stripe unless the stripe already
    /// holds the part or the block takes no parts.
    fn store_part(
        &mut self,
        now: Instant,
        block_id: block::Hash,
        part: VerifiedPart,
        delivery: Delivery,
        step: &mut BlockStep,
    ) -> Option<u32> {
        let index = part.index();
        let block = self.blocks.get_mut(&block_id)?;
        // 03 §4: every peer part is charged before proof. Removing the charge
        // here releases it on every early return; storing the part keeps it.
        let charge = match delivery {
            Delivery::Peer {
                from_peer,
                session_gen,
                ..
            } => block.take_charge((index, from_peer, session_gen))?.0,
            Delivery::Local { charge } => charge,
        };
        if matches!(block.phase, BlockPhase::Retired | BlockPhase::Fallback) {
            return None;
        }
        // Defense-in-depth check that the part was verified
        // against this block's admitted `part_root`.
        if part.part_root() != block.meta.part_root {
            return None;
        }
        let coding = block.meta.coding;
        let (stripe, slot) = coding.split_index(index)?;
        let st = &mut block.stripes[stripe as usize];
        let first = st.store(slot, coding.k, part);
        if let Delivery::Peer {
            from_peer, auth, ..
        } = delivery
        {
            let source = match auth {
                PartAuth::Seed if st.pushed.contains(&slot) => PartSource::Seed,
                PartAuth::Seed => PartSource::Direct,
                PartAuth::Push => PartSource::Push,
                PartAuth::Want(_) if st.repair_round > 0 => PartSource::Repair,
                PartAuth::Want(_) => PartSource::Pull,
            };
            step.events.push(BlockEvent::PartInserted {
                block_id,
                index,
                first,
                from_peer,
                source,
            });
        } else if first {
            step.events.push(BlockEvent::CompactInstalled);
        }
        if !first {
            // bpv1-22: first valid copy wins; duplicate drops cleanly.
            block.duplicates = block.duplicates.saturating_add(1);
            return None;
        }
        // Only a peer insert carries a single source. Compact batches and
        // regenerated parts reach the verifier through StripeSourcesReady.
        if block.stream_parts && slot < coding.k && matches!(delivery, Delivery::Peer { .. }) {
            let source = st.held[slot as usize].as_ref().expect("just stored");
            let ordinal = stripe as usize * coding.k as usize + slot as usize;
            step.stream_source = Some((block_id, ordinal, source.payload_arc()));
        }
        block.fragments.remove(&index);
        for peer in self.subscribers.take(now, &block_id, index) {
            step.outputs.push(BlockOutput::ForwardPart {
                peer,
                block_id,
                index,
            });
        }
        if let Delivery::Peer {
            from_peer,
            session_gen,
            ..
        } = delivery
        {
            // The peer that delivers a subscribed part already ended its own
            // subscription.
            if block.asks.subscribed((stripe, slot)) == Some((from_peer, session_gen)) {
                block.asks.cancel((stripe, slot));
            }
        }
        cancel_ask(&mut block.asks, block_id, (stripe, slot), step);
        st.claims.remove(&slot);
        // A part outside the stripe's claims (a seed, or a part that a
        // released claim still delivered) can leave more claims than the
        // stripe needs. Drop the excess, highest slot first, so held +
        // claims stays within `k` (bpv1-28). Their `Want`s stay live, and
        // any part they deliver is still stored.
        // A stripe has at most `MAX_N` slots, so the count fits u32.
        while st.held_count.saturating_add(st.claims.len() as u32) > coding.k {
            let Some(&excess) = st.claims.keys().max() else {
                break;
            };
            st.claims.remove(&excess);
        }
        // Progress resets the stall timers, NEVER reconstruction_deadline (bpv1-57).
        st.last_part_at = Some(now);
        block.last_progress = Some(now);
        st.stored_charge += charge;
        block.stored_charge += charge;
        if matches!(delivery, Delivery::Peer { .. })
            && !std::mem::replace(&mut block.first_part_stored, true)
        {
            let first_part_at = block.first_part_at.unwrap_or(now);
            step.events.push(BlockEvent::FirstPartStored {
                block_id,
                meta_to_first_part: first_part_at.saturating_duration_since(block.meta_arrived_at),
                first_part_to_stored: now.saturating_duration_since(first_part_at),
            });
        }

        if let Some(route) = &block.route {
            route.forward(&coding, index, |peer| {
                step.outputs.push(BlockOutput::ForwardPart {
                    peer,
                    block_id,
                    index,
                });
            });
            if !route.released {
                return Some(stripe);
            }
        }
        // bpv1-71: a pushed seed goes on from whichever source delivered
        // it first; no other part ever does.
        let push = block.route.is_none() && st.pushed.contains(&slot);
        match step.outputs.last_mut() {
            Some(BlockOutput::PartReady {
                block_id: previous,
                indices,
                push: previous_push,
            }) if *previous == block_id && *previous_push == push => indices.push(index),
            _ => step.outputs.push(BlockOutput::PartReady {
                block_id,
                indices: vec![index],
                push,
            }),
        }
        Some(stripe)
    }

    /// Starts the decode or check of a stripe that holds enough parts, unless
    /// one started before.
    fn start_stripe_job(
        &mut self,
        now: Instant,
        block_id: block::Hash,
        stripe: u32,
        step: &mut BlockStep,
    ) {
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return;
        };
        let coding = block.meta.coding;
        let st = &mut block.stripes[stripe as usize];
        if st.held_count < coding.k || st.job.is_some() || st.assemblable {
            return;
        }
        st.claims.clear();
        st.incoming.clear();
        // The stripe needs no more parts, so the replies and the standing
        // requests for its open gaps end here.
        block
            .fragments
            .retain(|&index, _| index / coding.n != stripe);
        cancel_asks(&mut block.asks, block_id, stripe, 0..coding.n, step);
        // After StripeDone we discard even on-time copies before
        // charging them. Only deadlines already due can count.
        st.rescued
            .retain(|_, rescued| rescued.late_at.is_some_and(|at| at <= now));
        step.events
            .push(BlockEvent::StripeReachedK { block_id, stripe });
        step.outputs
            .push(BlockOutput::NotifyStripeDone { block_id, stripe });

        // decision-10: with all `k` source parts the stripe is assemblable
        // now and only needs a low-priority re-encode check.
        let was_assemblable = st.assemblable;
        let kind = if st.source_held_count == coding.k {
            st.assemblable = true;
            StripeJob::Check
        } else {
            StripeJob::Decode
        };
        if !was_assemblable
            && st.assemblable
            && !block.as_proposer
            && !block.from_pool
            && super::compact::private_switch("WAVE_STREAM_VERIFY")
        {
            if let Some(sources) = collect_stripe_sources(st, coding) {
                step.outputs.push(BlockOutput::StripeSourcesReady {
                    block_id,
                    stripe,
                    sources,
                });
            }
        }
        let work_id = alloc_work_id(&mut self.next_work_id);
        st.job = Some((work_id, kind));
        self.stripe_jobs.insert(
            work_id,
            StripeJobInputs {
                block_id,
                charge: st.stored_charge,
                retired: false,
            },
        );
        step.outputs.push(BlockOutput::StartStripeJob {
            deadline: block.reconstruction_deadline,
            work_id,
            kind,
            block_id,
            stripe,
            coding,
            enc_id: block.enc_id,
            held: st.held.clone(),
        });
    }

    fn handle_stripe_checked(
        &mut self,
        now: Instant,
        work_id: WorkId,
        block_id: block::Hash,
        stripe: u32,
        result: Result<Vec<VerifiedPart>, ()>,
        step: &mut BlockStep,
    ) {
        // The job dropped its inputs before it reported.
        self.stripe_jobs.remove(&work_id);
        let mut should_fallback = false;
        {
            let Some(block) = self.blocks.get_mut(&block_id) else {
                return;
            };
            if matches!(block.phase, BlockPhase::Retired | BlockPhase::Fallback) {
                return;
            }
            let coding = block.meta.coding;
            let Some(st) = block.stripes.get_mut(stripe as usize) else {
                return;
            };
            // bpv1-63: ignore stale completions.
            if st.job.map(|(id, _)| id) != Some(work_id) {
                return;
            }
            st.job = None;

            match result {
                Ok(all_parts) => {
                    let was_assemblable = st.assemblable;
                    st.assemblable = true;

                    // Regenerated parts become servable ONLY after check passes
                    // (bpv1-41). A regenerated pushed seed goes on (bpv1-71).
                    let mut newly_ready = Vec::new();
                    let mut newly_pushed = Vec::new();
                    let mut regenerated = 0u64;
                    for part in all_parts {
                        let index = part.index();
                        // Widening usize to u64 is lossless on supported targets.
                        let bytes = (part.payload().len() + 32 * part.siblings().len()) as u64;
                        if let Some((s, slot)) = coding.split_index(index) {
                            if s == stripe && st.store(slot, coding.k, part) {
                                block.fragments.remove(&index);
                                regenerated = regenerated.saturating_add(bytes);
                                for peer in self.subscribers.take(now, &block_id, index) {
                                    step.outputs.push(BlockOutput::ForwardPart {
                                        peer,
                                        block_id,
                                        index,
                                    });
                                }
                                if let Some(route) = &block.route {
                                    route.forward(&coding, index, |peer| {
                                        step.outputs.push(BlockOutput::ForwardPart {
                                            peer,
                                            block_id,
                                            index,
                                        });
                                    });
                                    if route.released {
                                        newly_ready.push(index);
                                    }
                                } else if st.pushed.contains(&slot) {
                                    newly_pushed.push(index);
                                } else {
                                    newly_ready.push(index);
                                }
                            }
                        }
                    }
                    if !was_assemblable
                        && !block.as_proposer
                        && !block.from_pool
                        && super::compact::private_switch("WAVE_STREAM_VERIFY")
                    {
                        if let Some(sources) = collect_stripe_sources(st, coding) {
                            step.outputs.push(BlockOutput::StripeSourcesReady {
                                block_id,
                                stripe,
                                sources,
                            });
                        }
                    }
                    if !block.announces_parts() {
                        newly_ready.clear();
                    }
                    for (indices, push) in [(newly_ready, false), (newly_pushed, true)] {
                        if !indices.is_empty() {
                            step.outputs.push(BlockOutput::PartReady {
                                block_id,
                                indices,
                                push,
                            });
                        }
                    }
                    // This node's own block counts its whole encoding as
                    // retained already.
                    if !block.as_proposer {
                        block.regenerated_bytes =
                            block.regenerated_bytes.saturating_add(regenerated);
                    }
                }
                Err(()) => {
                    should_fallback = true;
                }
            }
        }

        if should_fallback {
            // bpv1-41: a re-encode failure stops coded propagation. Before commit
            // the block falls back, which retires it. A committed block needs no
            // fallback, but its encoding is retired too, so its parts stop
            // circulating.
            self.enter_fallback(block_id, FallbackReason::ReencodeFailed, step);
            self.retire_block(block_id, step);
        } else {
            self.maybe_assemble_and_verify(now, block_id, step);
        }
    }

    fn handle_block_assembled(
        &mut self,
        now: Instant,
        work_id: WorkId,
        block_id: block::Hash,
        step: &mut BlockStep,
    ) {
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return;
        };
        if block.verify_work_id != Some(work_id)
            || matches!(block.phase, BlockPhase::Fallback | BlockPhase::Retired)
        {
            return;
        }
        block.notify_done(now, step);
    }

    fn maybe_assemble_and_verify(
        &mut self,
        now: Instant,
        block_id: block::Hash,
        step: &mut BlockStep,
    ) {
        self.submit_pool_body(block_id, step);
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return;
        };
        if !block.all_stripes_assemblable() {
            return;
        }
        block.drop_slices();
        // A block that committed from the pool can serve every part from now on.
        if block.phase == BlockPhase::Done {
            block.notify_done(now, step);
            return;
        }
        // bpv1-44: `Verifying` and every later phase are past collection. The
        // pool's block has the same body, so while the verifier holds it, the
        // parts need no second verification.
        if block.phase != BlockPhase::Collecting
            || (block.verify_work_id.is_none() && !self.submit_assembled(block_id, step))
        {
            return;
        }
        let block = self
            .blocks
            .get_mut(&block_id)
            .expect("the block exists because it was just submitted");
        let deadline = now + VERIFY_DEADLINE;
        block.phase = BlockPhase::Verifying;
        // The parts came before the last hints, so no lookup takes these.
        block.piece_hits = Vec::new();
        block.verify_deadline = Some(deadline);
        // bpv1-44: the body claim covers verification, so block sync fetches no
        // second copy while the verifier holds this one. The verification
        // deadline bounds it, as the reconstruction deadline bounds collection.
        if block.body_claimed {
            step.outputs
                .push(BlockOutput::ExtendBodyClaim { block_id, deadline });
        }
        step.events.push(BlockEvent::Handoff { block_id });
    }

    /// Submits an assembled block's body to the verifier, and returns whether
    /// it held every source part.
    ///
    /// `BlockTable` keeps every source part of an assembled block, so a parked
    /// block resubmits without fetching anything (`bpv1-84`).
    fn submit_assembled(&mut self, block_id: block::Hash, step: &mut BlockStep) -> bool {
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return false;
        };
        let coding = block.meta.coding;
        let mut stripe_sources = Vec::with_capacity(block.stripes.len());
        let mut zeros: Option<Arc<[u8]>> = None;
        for st in &block.stripes {
            let mut sources = Vec::with_capacity(coding.k as usize);
            for slot in 0..coding.k {
                let payload = match &st.held[slot as usize] {
                    Some(part) => part.payload_arc(),
                    None if st.is_padding(slot, coding.k) => zeros
                        .get_or_insert_with(|| vec![0u8; coding.part_bytes as usize].into())
                        .clone(),
                    None => return false,
                };
                sources.push(payload);
            }
            stripe_sources.push(sources);
        }

        let work_id = alloc_work_id(&mut self.next_work_id);
        block.verify_work_id = Some(work_id);
        block.from_pool = false;

        // `NotifyBlockDone` waits for `BlockAssembled` or a committed verdict.
        step.outputs.push(BlockOutput::SubmitVerifier {
            work_id,
            block_id,
            header_bytes: block.meta.header_bytes.clone(),
            coinbase_bytes: block.meta.binding.coinbase.clone(),
            coding,
            layout: block.meta.compact.clone(),
            stripe_sources,
        });
        true
    }
}

/// Collects all `k` padded source payloads for one completed stripe, zero-filling
/// any known trailing padding slots.
/// Ends the subscription to one slot, if a peer still has it.
fn cancel_ask(asks: &mut Asks, block_id: block::Hash, at: (u32, u32), step: &mut BlockStep) {
    cancel_asks(asks, block_id, at.0, [at.1], step);
}

/// Ends this node's standing requests for `slots`, with one message per peer.
fn cancel_asks(
    asks: &mut Asks,
    block_id: block::Hash,
    stripe: u32,
    slots: impl IntoIterator<Item = u32>,
    step: &mut BlockStep,
) {
    let mut ended: Vec<((NodeId, u64), WantBitmap)> = Vec::new();
    for slot in slots {
        let Some(session) = asks.cancel((stripe, slot)) else {
            continue;
        };
        match ended.iter_mut().find(|(other, _)| *other == session) {
            Some((_, slots)) => {
                slots.set(slot);
            }
            None => {
                let mut slots = WantBitmap::EMPTY;
                slots.set(slot);
                ended.push((session, slots));
            }
        }
    }
    for (session, slots) in ended {
        step.outputs.push(BlockOutput::Interest {
            session,
            interest: Interest {
                block_id,
                stripe,
                op: InterestOp::Cancel(slots),
            },
        });
    }
}

fn collect_stripe_sources(st: &StripeState, coding: Coding) -> Option<Vec<Arc<[u8]>>> {
    let mut sources = Vec::with_capacity(coding.k as usize);
    let mut zeros: Option<Arc<[u8]>> = None;
    for slot in 0..coding.k {
        let payload = match &st.held[slot as usize] {
            Some(part) => part.payload_arc(),
            None if st.is_padding(slot, coding.k) => zeros
                .get_or_insert_with(|| vec![0u8; coding.part_bytes as usize].into())
                .clone(),
            None => return None,
        };
        sources.push(payload);
    }
    Some(sources)
}

impl BlockTable {
    /// Keeps what the compact job `job` found in the pool, unless the block's
    /// parts arrived first, and pulls the parts that the pool can't rebuild.
    fn handle_pool_body(
        &mut self,
        now: Instant,
        job: WorkId,
        body: PoolBody,
        peer_states: &[PullPeerState],
        step: &mut BlockStep,
    ) {
        let Some(&(block_id, _)) = self.compact_jobs.get(&job) else {
            return;
        };
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return;
        };
        if block.compact_work == Some(job)
            && block.phase == BlockPhase::Collecting
            && block.verify_work_id.is_none()
        {
            let coding = block.meta.coding;
            if super::compact::private_switch("WAVE_COMPACT_AUDIT") {
                let matched = body
                    .transactions
                    .iter()
                    .filter(|(_, tx)| tx.is_some())
                    .count();
                tracing::info!(%block_id, matched, total = body.transactions.len(),
                    missing_parts = body.missing_parts.len(), "compact_overlap");
            }
            let mut stripes: Vec<u32> = body
                .missing_parts
                .iter()
                // A block has fewer than 2^32 stripes.
                .map(|part| coding.source_slot(*part).0 as u32)
                .collect();
            stripes.sort_unstable();
            stripes.dedup();
            block.early_lacks.clear();
            block.rebuild_lacks = Some(body.missing_parts.clone());
            block.local_body = body.slices.clone();
            let proposer = block.meta.proposer_node;
            block.slice_proposer = self.config.slice_proposer
                && peer_states.iter().any(|ps| ps.peer == proposer && ps.split);
            // Replay only. Stop unsolicited pushes when sparse requests can
            // recover the block with at most a quarter of its body bytes.
            #[cfg(test)]
            let cancel_sparse = body.slices.is_some()
                && std::env::var_os("REPLAY_CANCEL_SPARSE").is_some()
                && body
                    .transactions
                    .iter()
                    .filter_map(|(len, tx)| tx.is_none().then_some(*len))
                    .sum::<usize>()
                    <= coding.body_bytes as usize / 4;
            block.pool_body = Some(body);
            self.submit_pool_body(block_id, step);
            let cancel =
                stripes.is_empty() && (cfg!(test) || std::env::var_os("WAVE_NO_PUSH").is_some());
            #[cfg(test)]
            let cancel = cancel || cancel_sparse;
            if cancel {
                step.outputs.push(BlockOutput::NotifyNoPush { block_id });
            }
            self.plan_stripes(now, block_id, &stripes, peer_states, step);
        }
    }

    /// Submits a collecting block to the verifier once the pool and the parts
    /// that are here hold every transaction between them.
    fn submit_pool_body(&mut self, block_id: block::Hash, step: &mut BlockStep) {
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return;
        };
        let Some(body) = &block.pool_body else {
            return;
        };
        let coding = block.meta.coding;
        let parts: Option<Vec<_>> = body
            .missing_parts
            .iter()
            .map(|part| {
                let (stripe, slot) = coding.source_slot(*part);
                let held = &block.stripes.get(stripe)?.held;
                Some(held.get(slot)?.as_ref()?.payload_arc())
            })
            .collect();
        let Some(parts) = parts else {
            return;
        };
        let body = block
            .pool_body
            .take()
            .expect("the body is here because the parts were found for it");
        let work_id = alloc_work_id(&mut self.next_work_id);
        block.verify_work_id = Some(work_id);
        block.from_pool = true;
        step.outputs.push(BlockOutput::VerifyPoolBody {
            work_id,
            block_id,
            header_bytes: block.meta.header_bytes.clone(),
            coinbase_bytes: block.meta.binding.coinbase.clone(),
            coding,
            body,
            parts,
        });
    }

    fn handle_verifier_verdict(
        &mut self,
        now: Instant,
        work_id: WorkId,
        block_id: block::Hash,
        verdict: VerifierVerdict,
        step: &mut BlockStep,
    ) {
        // The block retired before its verdict, which now frees its slot.
        if self.owed_verdicts.remove(&work_id) {
            return;
        }
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return;
        };
        if block.verify_work_id != Some(work_id) {
            // bpv1-63: ignore stale verdict.
            return;
        }
        block.verify_work_id = None;
        if block.phase == BlockPhase::Retired {
            return;
        }
        let from_pool = std::mem::take(&mut block.from_pool);
        // `BlockDone` tells peers that this node serves every part. A block
        // that committed from the pool sends it once its parts are rebuilt.
        if matches!(verdict, VerifierVerdict::Valid | VerifierVerdict::Duplicate)
            && block.all_stripes_assemblable()
        {
            block.notify_done(now, step);
        }
        step.events.push(BlockEvent::Verdict { block_id, verdict });
        match verdict {
            VerifierVerdict::Valid | VerifierVerdict::Duplicate => {
                if block.phase == BlockPhase::Collecting {
                    // The block needs no more parts for itself.
                    for st in &mut block.stripes {
                        st.claims.clear();
                        st.incoming.clear();
                        st.rescued.clear();
                    }
                }
                block.phase = BlockPhase::Done;
                let outcome = if block.repair_round > 0 {
                    BlockOutcome::Repair
                } else {
                    BlockOutcome::Normal
                };
                step.events.push(BlockEvent::Outcome { block_id, outcome });
                if std::mem::take(&mut block.body_claimed) {
                    step.outputs.push(BlockOutput::ReleaseBodyClaim {
                        block_id,
                        reason: ClaimRelease::Committed,
                    });
                }
            }
            // The pool's block failed for a reason that says nothing about the
            // parts: the hints named another body than the header, or the
            // parent or the verifier was not ready. The parts decide. A block
            // that is still collecting submits them once it holds them all.
            VerifierVerdict::RootMismatch | VerifierVerdict::LocalCapacity if from_pool => {
                if block.phase == BlockPhase::Verifying {
                    self.submit_assembled(block_id, step);
                }
            }
            // decision-8 / bpv1-43: fallback; NEVER mark the header invalid.
            VerifierVerdict::RootMismatch => {
                self.enter_fallback(block_id, FallbackReason::RootMismatch, step);
            }
            // bpv1-84: a retryable verdict says nothing about the body. While the
            // parent is not committed, the block cannot commit through any path,
            // so it keeps its body and claim and resubmits once the parent
            // commits. With the parent committed, it falls back.
            VerifierVerdict::LocalCapacity if block.height > self.verified.saturating_add(1) => {
                step.events.push(BlockEvent::Parked { block_id });
            }
            VerifierVerdict::LocalCapacity => {
                self.enter_fallback(block_id, FallbackReason::LocalCapacity, step);
            }
            // bpv1-45: consensus-invalid with matching roots -> retire and stop serving.
            VerifierVerdict::Invalid => self.retire_block(block_id, step),
        }
    }

    fn enter_fallback(
        &mut self,
        block_id: block::Hash,
        reason: FallbackReason,
        step: &mut BlockStep,
    ) {
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return;
        };
        // bpv1-57: fallback starts at most once per block, and never after commit.
        if !matches!(block.phase, BlockPhase::Collecting | BlockPhase::Verifying) {
            return;
        }
        block.repair_round = 0;
        block.phase = BlockPhase::Fallback;
        block.pool_body = None;
        block.drop_slices();
        block.hint_check = None;
        block.part_tree = None;
        block.piece_hits = Vec::new();
        // bpv1-63: fallback ends the submission, so a later verdict is stale.
        // The verifier still holds the assembled block's lease until that
        // verdict, so the verdict is owed and keeps a slot (mem-5).
        if let Some(work_id) = block.verify_work_id.take() {
            self.owed_verdicts.insert(work_id);
        }
        // A block in fallback pulls nothing and owes nothing, so its pending
        // pushes no longer hold their senders' pull room.
        for st in &mut block.stripes {
            st.claims.clear();
            st.incoming.clear();
            st.rescued.clear();
            st.job = None;
        }
        step.events
            .push(BlockEvent::FallbackStarted { block_id, reason });
        step.events.push(BlockEvent::Outcome {
            block_id,
            outcome: BlockOutcome::Fallback,
        });
        if std::mem::take(&mut block.body_claimed) {
            step.outputs.push(BlockOutput::ReleaseBodyClaim {
                block_id,
                reason: ClaimRelease::Fallback,
            });
        }
        // A bad encoding retires at once, so `get_part` stops serving it.
        if matches!(
            reason,
            FallbackReason::ReencodeFailed | FallbackReason::RootMismatch
        ) {
            self.retire_block(block_id, step);
        }
    }

    /// Native block sync committed `block_id` (`bpv1-57`). A `Fallback` or
    /// `Collecting` block holds no complete body to relay, so it retires at
    /// once: its pulls stop and its slot frees. Block sync delivered a
    /// collecting block, so its outcome is `Fallback`.
    fn handle_fallback_done(&mut self, block_id: block::Hash, step: &mut BlockStep) {
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return;
        };
        match block.phase {
            BlockPhase::Fallback => {}
            // The pool's block can be the one that committed. Its verdict ends
            // collection.
            BlockPhase::Collecting if block.verify_work_id.is_some() => return,
            BlockPhase::Collecting => {
                step.events.push(BlockEvent::Outcome {
                    block_id,
                    outcome: BlockOutcome::Fallback,
                });
                if std::mem::take(&mut block.body_claimed) {
                    step.outputs.push(BlockOutput::ReleaseBodyClaim {
                        block_id,
                        reason: ClaimRelease::Committed,
                    });
                }
            }
            _ => return,
        }
        self.retire_block(block_id, step);
    }

    fn handle_proposed_commit_failed(&mut self, block_id: block::Hash, step: &mut BlockStep) {
        // Only the proposer's own copy: a peer's copy of the same block has
        // its own verdict.
        if self
            .blocks
            .get(&block_id)
            .is_some_and(|block| block.as_proposer)
        {
            self.retire_block(block_id, step);
        }
    }

    fn handle_tick(&mut self, now: Instant, peer_states: &[PullPeerState], step: &mut BlockStep) {
        // Each release rechecks every stripe, including an empty stripe
        // whose owner has gone silent. A late tick skips the nearby snapshot.
        let mut released = Vec::new();
        for (&block_id, block) in &mut self.blocks {
            if block.phase != BlockPhase::Collecting || now >= block.reconstruction_deadline {
                continue;
            }
            let Some(route) = &mut block.route else {
                continue;
            };
            if !route.next_release().is_some_and(|due| now >= due) {
                continue;
            }
            let coding = &block.meta.coding;
            let indices: Vec<_> = block
                .stripes
                .iter()
                .flat_map(|s| &s.held)
                .flatten()
                .map(VerifiedPart::index)
                .filter(|&i| !coding.is_padding(i))
                .collect();
            if now < route.broadcast_at() {
                route.near_sent = true;
                // Cold 21 placed most same-datacenter paths below 4 ms.
                // Unknown paths and later inserts join the full snapshot.
                let mut peers = 0usize;
                for state in peer_states {
                    if !indices.is_empty()
                        && is_nearby(&self.paths, &state.peer, Duration::from_millis(4))
                    {
                        step.outputs.push(BlockOutput::OfferParts {
                            peer: state.peer,
                            block_id,
                            indices: indices.clone(),
                        });
                        peers += 1;
                    }
                }
                tracing::info!(%block_id, held=indices.len(), peers, "tree_near");
            } else {
                route.released = true;
                tracing::info!(%block_id, held=indices.len(), "tree_release");
                if !indices.is_empty() {
                    step.outputs.push(BlockOutput::PartReady {
                        block_id,
                        indices,
                        push: false,
                    });
                }
            }
            released.push((block_id, coding.stripes));
        }

        // 1. Age out expired pending metadata (bpv1-11).
        let max_age = PENDING_META_AGE;
        let aged: Vec<block::Hash> = self
            .pending
            .iter()
            .filter(|(_, e)| now.saturating_duration_since(e.received_at) >= max_age)
            .map(|(id, _)| *id)
            .collect();
        for id in aged {
            if let Some(entry) = self.remove_pending(id) {
                step.events
                    .push(BlockEvent::MetaPendingAged { block_id: id });
                reject_meta(step, id, entry.from_peer, entry.session_gen);
                reject_later(step, id, &entry.later);
            }
        }

        // 2. Late seeds and pushes go to other announcers once, like a late
        //    `Want` (bpv1-64).
        let mut late_seeds: Vec<(block::Hash, u32)> = Vec::new();
        for (&block_id, block) in &mut self.blocks {
            if block.phase != BlockPhase::Collecting {
                continue;
            }
            // Each slot turns late at its own time (bpv1-64).
            let mut late: Vec<(NodeId, u64)> = block
                .stripes
                .iter()
                .flat_map(|st| st.incoming.values())
                .filter(|pending| now >= pending.late_at)
                .map(|pending| pending.sender)
                .collect();
            late.sort_by(|a, b| (a.0.as_bytes(), a.1).cmp(&(b.0.as_bytes(), b.1)));
            late.dedup();
            for sender in late {
                let peer = sender.0;
                let mut released = false;
                for (s_idx, st) in block.stripes.iter_mut().enumerate() {
                    let mut slots: Vec<u32> = st
                        .incoming
                        .iter()
                        .filter(|(_, p)| p.sender == sender && now >= p.late_at)
                        .map(|(&slot, _)| slot)
                        .collect();
                    if slots.is_empty() {
                        continue;
                    }
                    slots.sort_unstable();
                    // A stripe has at most `MAX_N` slots, so the index fits u32.
                    let stripe = s_idx as u32;
                    for slot in slots {
                        st.incoming.remove(&slot);
                        if st.late_released.insert(slot) {
                            step.events.push(BlockEvent::PullLate {
                                peer,
                                block_id,
                                stripe,
                                slot,
                            });
                        }
                        st.tried[slot as usize].insert(peer);
                    }
                    released = true;
                    late_seeds.push((block_id, stripe));
                }
                if released && peer != block.meta.proposer_node {
                    step.events.push(BlockEvent::PushLate { peer, block_id });
                }
            }
        }
        // A push the nearby rescue took turns late at its own time too, but
        // releases nothing: the rescue already pulls the slot.
        for (&block_id, block) in &mut self.blocks {
            if !matches!(block.phase, BlockPhase::Collecting | BlockPhase::Verifying) {
                continue;
            }
            let mut late: Vec<NodeId> = Vec::new();
            for (s_idx, st) in block.stripes.iter_mut().enumerate() {
                let mut slots: Vec<(u32, NodeId)> = st
                    .rescued
                    .iter()
                    .filter(|(_, r)| r.late_at.is_some_and(|at| now >= at))
                    .map(|(&slot, r)| (slot, r.sender.0))
                    .collect();
                slots.sort_unstable_by_key(|&(slot, _)| slot);
                for (slot, peer) in slots {
                    st.rescued.remove(&slot);
                    step.events.push(BlockEvent::PullLate {
                        peer,
                        block_id,
                        // A stripe index fits u32.
                        stripe: s_idx as u32,
                        slot,
                    });
                    late.push(peer);
                }
            }
            late.sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
            late.dedup();
            for peer in late {
                if peer != block.meta.proposer_node {
                    step.events.push(BlockEvent::PushLate { peer, block_id });
                }
            }
        }
        self.record_misses(now, step);
        // 3. Repair rounds repeat on stall; the monotonic deadline alone ends them (bpv1-57, decision-17).
        let mut to_fallback: Vec<block::Hash> = Vec::new();
        let mut to_repair: Vec<(block::Hash, u32)> = Vec::new();

        let mut verify_expired: Vec<block::Hash> = Vec::new();

        for (&block_id, block) in &mut self.blocks {
            // bpv1-82: verification ends by its deadline, verdict or not.
            if block.phase == BlockPhase::Verifying
                && block
                    .verify_deadline
                    .is_some_and(|deadline| now >= deadline)
            {
                verify_expired.push(block_id);
                continue;
            }
            if block.phase != BlockPhase::Collecting {
                continue;
            }
            if now >= block.reconstruction_deadline {
                to_fallback.push(block_id);
                continue;
            }
            let refused = block.asks.refuse(now, None);
            to_repair.extend(refused.into_iter().map(|stripe| (block_id, stripe)));
            let base = stall_base(&self.paths, &block.meta.coding);
            if block.stall_at(base).is_some_and(|at| now >= at) {
                // Only the stalled stripes repair. A stripe that still gets
                // parts keeps its claims and its clock.
                let stalled: Vec<bool> = block
                    .stripes
                    .iter()
                    .map(|st| st.collecting() && now >= block.stripe_stall_at(st, base))
                    .collect();
                let round = block.repair_round.saturating_add(1);
                block.repair_round = round;
                step.events
                    .push(BlockEvent::RepairRound { block_id, round });
                // Repair a slow stripe immediately. Race a full download only
                // after the whole block stops making progress. The absolute
                // reconstruction deadline still bounds a trickle of parts.
                let progressing = option_env!("ZAKURA_PRIVATE_BLOCK_MB") == Some("256")
                    && block
                        .last_progress
                        .is_some_and(|last| now.saturating_duration_since(last) < base);
                if !progressing && std::mem::take(&mut block.body_claimed) {
                    step.outputs.push(BlockOutput::ReleaseBodyClaim {
                        block_id,
                        reason: ClaimRelease::Repair,
                    });
                }
                // Release stalled claims on stalled stripes so repair can re-plan.
                for (s_idx, st) in block.stripes.iter_mut().enumerate() {
                    if stalled[s_idx] {
                        st.last_part_at = Some(now);
                        st.repair_round = st.repair_round.saturating_add(1);
                        st.claims.clear();
                        st.incoming.clear();
                        for tried in &mut st.tried {
                            tried.clear();
                        }
                        to_repair.push((block_id, s_idx as u32));
                    }
                }
            }
        }

        for block_id in to_fallback {
            self.enter_fallback(block_id, FallbackReason::Deadline, step);
        }
        for block_id in verify_expired {
            self.enter_fallback(block_id, FallbackReason::VerifyDeadline, step);
        }

        // 4. Plan once every claim and push this tick drops is gone, so the
        //    room counts only what peers still owe and no plan erases a
        //    grant of this tick. The late and repaired stripes plan, and so
        //    does every stripe that waits for room the drops may have freed.
        //    One room serves every plan, so each sees the grants before it.
        let mut to_plan = self.waiting_for_room(None);
        to_plan.extend(late_seeds);
        to_plan.extend(to_repair);
        for (id, count) in released {
            to_plan.extend((0..count).map(|s| (id, s)));
        }
        to_plan.sort_by_key(|&(block_id, stripe)| (block_id.0, stripe));
        to_plan.dedup();
        if !to_plan.is_empty() {
            let mut room = self.pull_room(peer_states);
            for (block_id, stripe) in to_plan {
                self.plan_stripe(now, block_id, stripe, &mut room, step);
            }
        }

        // 5. Retire blocks whose height left the retention window.
        self.retire_out_of_window(step);
    }

    fn retire_out_of_window(&mut self, step: &mut BlockStep) {
        // bpv1-7: retire exactly the heights the propagation window refuses.
        // The verified-tip bound (bpv1-76) gates admission only.
        let to_retire: Vec<block::Hash> = self
            .blocks
            .values()
            .filter(|b| b.phase != BlockPhase::Retired && !self.in_propagation_window(b.height))
            .map(|b| b.meta.block_id)
            .collect();
        for id in to_retire {
            self.retire_block(id, step);
        }
        // Drop retired tombstones once well past the retention window and notify
        // peer routines (`EvictRetired`) so long-lived sessions drain.
        let purge_below = self.top.saturating_sub(PROPAGATION_DEPTH.saturating_mul(2));
        let to_evict: Vec<block::Hash> = self
            .blocks
            .values()
            .filter(|b| b.phase == BlockPhase::Retired && b.height < purge_below)
            .map(|b| b.meta.block_id)
            .collect();
        for block_id in to_evict {
            self.blocks.remove(&block_id);
            step.outputs
                .push(BlockOutput::PublishEvictRetired { block_id });
        }
    }

    fn retire_block(&mut self, block_id: block::Hash, step: &mut BlockStep) {
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return;
        };
        if block.phase == BlockPhase::Retired {
            return;
        }
        block.phase = BlockPhase::Retired;
        block.asks = Asks::default();
        self.subscribers.retire(&block_id);
        let stripes = block.meta.coding.stripes;
        let n = block.meta.coding.n;
        let release_claim = std::mem::take(&mut block.body_claimed);
        if let Some(work_id) = block.verify_work_id.take() {
            self.owed_verdicts.insert(work_id);
        }
        if !block.as_proposer {
            step.events.push(BlockEvent::Uploaded {
                block_id,
                body_bytes: block.meta.coding.body_bytes,
            });
            step.events.push(BlockEvent::PartDuplicates {
                block_id,
                count: block.duplicates,
            });
        }
        block.drop_buffers();
        // The block's stripe jobs still hold the parts they cloned, so those
        // parts stay charged until each job reports.
        for job in self.stripe_jobs.values_mut() {
            if job.block_id == block_id {
                job.retired = true;
            }
        }

        step.events.push(BlockEvent::Retired { block_id });
        if release_claim {
            step.outputs.push(BlockOutput::ReleaseBodyClaim {
                block_id,
                reason: ClaimRelease::Retired,
            });
        }
        step.outputs.push(BlockOutput::PublishRetire {
            block_id,
            stripes,
            n,
        });
    }
}

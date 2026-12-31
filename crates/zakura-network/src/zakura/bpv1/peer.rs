//! Pure per-session `PeerState` state machine (stack-2).
//!
//! `PeerState` holds values only — no channels, locks, tasks, timers, or
//! runtime handles. Every transition is `step(&mut self, now, input) -> PeerStep`,
//! returning outputs for IO to execute and typed [`PeerEvent`]s for tracing,
//! metrics, and property tests.

use std::{collections::VecDeque, sync::Arc, time::Duration};

use zakura_chain::block;
use zakura_quic::NodeId;
use zakura_rt::{collections::HashMap, time::Instant};

use super::{
    blocks::{
        shares, ReleaseReason, DEFAULT_MAX_CONCURRENT_BLOCKS, MAX_PENDING_META_COUNT, PART_SHARES,
    },
    close::{Bpv1CloseCause, Bpv1CloseRow},
    interest::{Interest, InterestOp},
    paths::{Arrival, RateSample},
    profile::{Coding, Profile, W2_MAX_HAVE_INDICES},
    slices::{Fragment, Joined, SliceAsk},
    split::{PieceFrame, MAX_PIECES},
    tree::{PartTree, VerifiedPart},
    wire::{
        bare_part_payload_len, part_payload_len, Bpv1Message, HaveFlags, HaveForm, PartForm,
        WantBitmap, WantEndReason, BPV1_CONTROL_KIND, BPV1_DATA_KIND, HAVE_FLUSH_INTERVAL,
        MAX_WANTS_INFLIGHT, PART_RULE, SLICES_HEAD_BYTES,
    },
};

#[cfg(any(test, feature = "p2p-fuzz"))]
mod fuzz;
#[cfg(any(test, feature = "p2p-fuzz"))]
mod invariants;

#[cfg(any(test, feature = "p2p-fuzz"))]
pub use fuzz::{replay_bpv1_peer_bytes, PeerReplaySummary};

/// Per-peer pull window ceiling: the most parts outstanding from one
/// neighbour.
pub const PULL_WINDOW: u32 = 64;

/// Base request deadline (`8 s`, decision-3).
pub const REQUEST_BASE_TIMEOUT: Duration = Duration::from_secs(8);

/// Minimum transfer rate for deadline sizing (`100 KB/s`, decision-3).
pub const REQUEST_MIN_RATE_BPS: u64 = 100_000;

/// Buffered `Have` indices that trigger an immediate flush (opt-11).
pub const HAVE_FLUSH_COUNT: usize = 32;

/// Default early-record age limit (`10 s`).
pub const DEFAULT_EARLY_AGE: Duration = Duration::from_secs(10);

/// Default per-peer data early-record byte cap: two maximum W2 `Part`
/// frames.
pub const DEFAULT_EARLY_PEER_BYTES_CAP: usize = 2 * PART_RULE.payload.max();

/// Control-stream early-record entry cap. At the cap the oldest
/// `StripeDone` leaves first, and a `BlockDone` leaves only for a newer one.
pub const EARLY_CONTROL_CAP: usize = 64;

/// Bytes the control early records of one session hold at their cap.
// Widening usize to u64 is lossless on supported targets.
pub const EARLY_CONTROL_BYTES: u64 =
    (EARLY_CONTROL_CAP * std::mem::size_of::<EarlyControlEntry>()) as u64;

/// Largest blocks of `Part`s and `Have` indices that a peer may send behind
/// all the `HeaderMeta`s this session dropped, shared across those blocks
/// (bpv1-21). An honest peer sends traffic only for its unretired blocks, at
/// most its concurrent-block bound. Each height the table's `top` rises adds
/// one largest block back, up to this bound. A node catching up retires
/// nothing while it drops every tip block's metadata, but its `top` still
/// follows the header tip, so it keeps its peers.
// The default concurrent-block bound is 4, which fits in a `u32`.
pub const DROPPED_META_ALLOWANCE_BLOCKS: u32 = DEFAULT_MAX_CONCURRENT_BLOCKS as u32;

/// Session park cooldown on first stall (`30 s`, bpv1-58).
pub const LIVENESS_COOLDOWN: Duration = Duration::from_secs(30);

/// Fixed late-pull multiplier (`SLOW_X = 2`, decision-12).
pub const SLOW_X: u32 = 2;

/// The grace a granted pull gets past one RTT before it turns late, so a
/// short pull on a near link is not asked again within a few milliseconds.
pub const PULL_LATE_GRACE: Duration = Duration::from_millis(50);

/// Direct copies the proposer releases to an idle data writer at once
/// (decision-19). The session writes each copy behind its own one-index
/// flagged `Have`. Small, so the recheck before each batch sees the peer's
/// latest `Have`s and `StripeDone`s.
pub const COPY_BATCH: usize = 8;

/// Compact growable bitset allocated strictly from admitted layout dimensions.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct BitSet {
    words: Vec<u64>,
    bits: usize,
}

impl BitSet {
    /// Allocates a zeroed bitset of `bits` bits.
    pub fn with_bits(bits: usize) -> Self {
        Self {
            words: vec![0u64; bits.div_ceil(64)],
            bits,
        }
    }

    /// Returns whether bit `index` is set (`false` if out of bounds).
    pub fn get(&self, index: usize) -> bool {
        if index >= self.bits {
            return false;
        }
        (self.words[index / 64] & (1u64 << (index % 64))) != 0
    }

    /// Sets bit `index`, returning `true` if it transitioned from 0 to 1.
    pub fn set(&mut self, index: usize) -> bool {
        if index >= self.bits {
            return false;
        }
        let word = &mut self.words[index / 64];
        let mask = 1u64 << (index % 64);
        let was_set = (*word & mask) != 0;
        *word |= mask;
        !was_set
    }

    /// How many bits the set has room for.
    pub(super) fn len(&self) -> usize {
        self.bits
    }

    /// Total set bits.
    pub fn count_ones(&self) -> u32 {
        self.words.iter().map(|w| w.count_ones()).sum()
    }
}

/// Configuration for one [`PeerState`] session machine.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct PeerConfig {
    /// Coding profile (`W2` in production, `TINY` in tests).
    pub profile: Profile,
    /// Per-peer data early-record byte cap.
    pub early_peer_bytes_cap: usize,
    /// Age after which unresolved early entries expire (`Drop`, never close).
    pub early_age: Duration,
    /// Whether the session negotiated split announcements. A `HeaderAnnounce`
    /// then crosses on the control stream, so it can arrive after its block's
    /// data.
    pub split: bool,
}

/// The most traffic a session accepts behind the `HeaderMeta`s it dropped,
/// in parts and in announced indices (bpv1-21).
fn dropped_allowance_cap(profile: Profile) -> u32 {
    DROPPED_META_ALLOWANCE_BLOCKS.saturating_mul(profile.max_total_parts())
}

impl PeerConfig {
    /// Production defaults for `profile`.
    pub const fn for_profile(profile: Profile) -> Self {
        Self {
            profile,
            early_peer_bytes_cap: DEFAULT_EARLY_PEER_BYTES_CAP,
            early_age: DEFAULT_EARLY_AGE,
            split: false,
        }
    }
}

/// Completion token binding a verify worker job to its exact session generation
/// and part (bpv1-63).
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash)]
pub struct PartToken {
    /// Session generation that accepted the part prefix.
    pub session_gen: u64,
    /// Block consensus hash.
    pub block_id: block::Hash,
    /// Wire part index.
    pub index: u32,
    /// Monotonic attempt counter within this session.
    pub attempt: u64,
}

/// How an incoming `Part` prefix was authorized.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum PartAuth {
    /// Authorized by a push flag on the connection authenticated as the
    /// block's `proposer_node`: a proposer seed (bpv1-16).
    Seed,
    /// Authorized by a push slot the peer opened with a flagged `Have`
    /// (decision-24, bpv1-69).
    Push,
    /// Authorized by live outgoing `Want` with `want_id` (bpv1-13).
    Want(u32),
}

/// Exhaustive drop reasons for a part.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum DropReason {
    /// Arrived after our `StripeDone` or `BlockDone`, still authorized (bpv1-20).
    AfterStop,
    /// Arrived for a retired block within the peer's retired counter (bpv1-21).
    RetiredLate,
    /// Early-replayed part whose authorization no longer holds.
    Unwanted,
    /// Aged out of the early record before block admission (bpv1-14, -48).
    EarlyAged,
    /// Refused because the early record had no room beside held entries (bpv1-48).
    EarlyFull,
    /// Refused because the frame alone exceeds the early record's cap (bpv1-48).
    EarlyOversize,
    /// Refused before proof because the block table's part buffer was full (bpv1-52).
    LocalCapacity,
    /// Refused before proof because the block table no longer holds the block.
    NotAdmitted,
    /// Arrived for a block whose `HeaderMeta` crossed but whose state this
    /// session dropped: the table rejected the peer's copy, or evicted the
    /// retired block (bpv1-14).
    MetaDropped,
}

/// Block admitted locally in `BlockTable`; triggers `HeaderMeta` send (unless
/// it already crossed this connection) and replays held early entries.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BlockAdmitted {
    /// Consensus block hash.
    pub block_id: block::Hash,
    /// Admitted coding tuple.
    pub coding: Coding,
    /// Committed proposer transport identity.
    pub proposer_node: NodeId,
    /// Full `HeaderMeta` message, which the session forwards unless the
    /// metadata already crossed its connection. A new session of the peer
    /// that sent it first still gets it. Every admitted block carries it,
    /// so the metadata crosses each connection before any block traffic
    /// (bpv1-8, bpv1-14). Outside the block's `Have` initial group it waits
    /// for `have_held_until`, for the block's first traffic, or for good if
    /// the peer finishes the block first.
    pub header_meta: Box<Bpv1Message>,
    /// Whether this local node is the block's proposer (queues `BlockDone` right after `HeaderMeta`, bpv1-9).
    pub as_proposer: bool,
    /// Outside the block's `Have` initial group: when the peer may first
    /// hear of parts, admission plus the advertisement delay. `None` in the
    /// group (decision-26).
    pub have_held_until: Option<Instant>,
}

/// Inbound `Part` prefix `(block_id, index)` read before proof/payload (bpv1-13).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecvPartPrefix {
    /// Block consensus hash.
    pub block_id: block::Hash,
    /// Wire part index.
    pub index: u32,
    /// Whole `Part` frame payload. Its length is the frame's
    /// early-record charge.
    pub payload: Vec<u8>,
    /// Whether the frame has a proof.
    pub form: PartForm,
}

/// How a pulled part comes, and what this node checks it with.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum PartCheck {
    /// With its proof, against the admitted part root.
    #[default]
    Proof,
    /// Without its proof, against the block's checked part tree.
    Tree(Arc<PartTree>),
    /// As the transactions that this node lacks of it.
    Slices(Arc<SliceAsk>),
}

impl PartCheck {
    fn form(&self) -> PartForm {
        match self {
            Self::Proof => PartForm::Proven,
            Self::Tree(_) => PartForm::Payload,
            Self::Slices(_) => PartForm::Slices,
        }
    }
}

/// What the check of a received part found.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PartResult {
    /// The part is the block's.
    Verified(VerifiedPart),
    /// The peer sent a wrong part.
    Invalid,
    /// The slices did not make the part, which says nothing about the peer.
    /// Carries them if they only left gaps.
    Unjoined(Option<Fragment>),
}

impl From<Joined> for PartResult {
    fn from(joined: Joined) -> Self {
        match joined {
            Joined::Part(part) => Self::Verified(part),
            Joined::Gaps(fragment) => Self::Unjoined(Some(fragment)),
            Joined::Unfit => Self::Unjoined(None),
        }
    }
}

/// Inbound `CompactHints` decoded on the data stream.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecvHints {
    /// Block consensus hash.
    pub block_id: block::Hash,
    /// The piece's index.
    pub piece: usize,
    /// The bytes that the block's manifest commits to.
    pub bytes: Vec<u8>,
}

/// Inbound `Have` decoded on the data stream.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecvHave {
    /// Block consensus hash.
    pub block_id: block::Hash,
    /// Push and relay flags (decision-24).
    pub flags: HaveFlags,
    /// The form the indices arrived in. A bitmap's length must fit the
    /// admitted geometry (decision-33, close-16).
    pub form: HaveForm,
    /// Strictly increasing wire indices.
    pub indices: Vec<u32>,
    /// Encoded frame bytes (for early-record accounting).
    pub frame_bytes: usize,
}

/// `BlockTable` granted a pull plan for this peer.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PullGranted {
    /// Block consensus hash.
    pub block_id: block::Hash,
    /// Stripe index.
    pub stripe: u32,
    /// Exact stripe-relative indices to request.
    pub requested: WantBitmap,
    /// `PeerPaths`' arrival estimate for the last requested part (decision-12).
    pub arrival: Arrival,
    /// How the parts come.
    pub check: PartCheck,
}

/// One proposer seed for this peer (decision-19).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Seed {
    /// Verified part to push.
    pub part: VerifiedPart,
    /// Whether the peer pushes the part onward as its holder: a deal-1
    /// pushed seed (decision-24).
    pub relay: bool,
}

/// Proposer queues seeds of its own block to this peer (decision-19).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Seeds {
    /// Block consensus hash.
    pub block_id: block::Hash,
    /// deal-1 and deal-2 seeds, in queue order.
    pub seeds: Vec<Seed>,
    /// deal-3 direct copies, in release order. They wait until the data
    /// writer is idle ([`PeerInput::DataIdle`]), so they follow the seeds.
    pub copies: Vec<VerifiedPart>,
    /// How long the session keeps both back. Then it sends only what the peer
    /// may still want, and nothing if the peer finished the block.
    pub hold: Duration,
}

#[derive(Clone, Debug)]
struct SeedBatch {
    until: Instant,
    seeds: Vec<Seed>,
    copies: Vec<VerifiedPart>,
}

/// Pace only the eight Singapore–Bangalore seed queues. The split route
/// sends 18 relay seeds per full stripe over those queues. Check the
/// actual batch too, so a fallback plan still sends immediately.
fn crossing_lane(
    block: &PeerBlockState,
    peer: NodeId,
    now: Instant,
    seeds: &[Seed],
) -> Option<usize> {
    if !super::compact::private_switch("WAVE_CROSS_PACE")
        || !super::compact::private_switch("WAVE_STRIPE_ORDER")
        || !matches!(seeds.len(), 137 | 138)
    {
        return None;
    }
    let route = super::relay::Route::configured(&block.coding, block.proposer_node, now)?;
    let lane = route.crossing_lane(peer)?;
    crossing_plan(lane, seeds).then_some(lane)
}

fn crossing_plan(lane: usize, seeds: &[Seed]) -> bool {
    let expected = (0..61).flat_map(|stripe| {
        (0..18).filter_map(move |rank| {
            ((stripe * 74 + rank) % 8 == lane).then_some(stripe * 86 + rank)
        })
    });
    seeds.iter().all(|seed| seed.relay)
        && expected.eq(seeds.iter().map(|seed| seed.part.index() as usize))
}

/// Two stripes per release keep the local queues busy while the eight
/// crossing peers share a fixed interval. Absolute deadlines prevent timer drift.
fn crossing_batches(
    start: Instant,
    lane: usize,
    seeds: Vec<Seed>,
    fast: bool,
) -> VecDeque<SeedBatch> {
    // At 7,800 Mbps, scale the 350 ms interval by 6,600 / 7,800.
    // Round up to 300 ms to keep the crossing traffic spread out.
    let interval_us = if fast { 300_000 } else { 350_000 };
    let mut batches: VecDeque<SeedBatch> = VecDeque::with_capacity(31);
    for seed in seeds {
        let stripe = seed.part.index() / 86;
        let first = stripe / 2 * 2;
        // The roster restricts lane to 0..8.
        let us = interval_us * (u64::from(first) * 8 + lane as u64) / (61 * 8);
        let until = start + Duration::from_micros(us);
        if let Some(last) = batches.back_mut() {
            if last.until == until {
                last.seeds.push(seed);
                continue;
            }
        }
        batches.push_back(SeedBatch {
            until,
            seeds: vec![seed],
            copies: Vec::new(),
        });
    }
    batches
}

/// Inbound `Want` decoded on the control stream (server role).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecvWant {
    /// Request id (`!= 0`).
    pub want_id: u32,
    /// Block consensus hash.
    pub block_id: block::Hash,
    /// Stripe index.
    pub stripe: u32,
    /// Exact requested indices.
    pub requested: WantBitmap,
    /// How the parts go.
    pub form: PartForm,
    /// The masks of a `WantSlices`, or empty.
    pub masks: Vec<u8>,
}

/// Server queued a part in answer to an admitted `RecvWant`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServePartQueued {
    /// Request id.
    pub want_id: u32,
    /// Block consensus hash.
    pub block_id: block::Hash,
    /// Wire part index.
    pub index: u32,
}

/// Server finished producing parts for `want_id` and queues `WantEnd`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServeDone {
    /// Request id.
    pub want_id: u32,
    /// Total parts sent for this `Want`.
    pub sent: u16,
    /// End reason.
    pub reason: WantEndReason,
}

/// Inbound `WantEnd` decoded on the data stream (requester role).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecvWantEnd {
    /// Request id.
    pub want_id: u32,
    /// Number of parts server reports sending.
    pub sent: u16,
    /// Why the server ended the `Want`.
    pub reason: WantEndReason,
}

/// Local `BlockTable` retired `block_id`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Retire {
    /// Block consensus hash.
    pub block_id: block::Hash,
    /// Layout stripes (used if peer had no active record for `block_id`).
    pub stripes: u32,
    /// Layout `n`.
    pub n: u32,
}

/// Inputs accepted by [`PeerState::step`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PeerInput {
    /// Block admitted locally in `BlockTable`; triggers `HeaderMeta` send (unless
    /// the peer already sent it) and replays held early entries.
    BlockAdmitted(BlockAdmitted),
    /// Inbound `HeaderMeta` decoded on the data stream.
    RecvHeaderMeta {
        /// Consensus hash of the header carried in `HeaderMeta`.
        block_id: block::Hash,
        /// Decoded `HeaderMeta` message.
        message: Box<Bpv1Message>,
    },
    /// This node holds these metadata pieces of an admitted block.
    HintsReady {
        /// Block consensus hash.
        block_id: block::Hash,
        /// One encoded frame per piece, shared by every session.
        frames: Arc<[PieceFrame]>,
        /// When the peer may get them. `None` follows the block's `Have`
        /// pacing.
        start: Option<Instant>,
    },
    /// Inbound `CompactHints` decoded on the data stream.
    RecvHints(RecvHints),
    /// A metadata piece of `block_id` does not match the admitted manifest.
    HintsFailed {
        /// Block consensus hash.
        block_id: block::Hash,
    },
    /// Inbound `Part` prefix `(block_id, index)` read before proof/payload (bpv1-13).
    RecvPartPrefix(RecvPartPrefix),
    /// Proof verification worker succeeded for `token`.
    PartVerified {
        /// Completion token.
        token: PartToken,
        /// Verified part.
        part: VerifiedPart,
    },
    /// Proof verification worker failed for `token`.
    PartFailed {
        /// Completion token.
        token: PartToken,
    },
    /// The slices for `token` did not make their part. The peer did nothing
    /// that this node can call wrong.
    PartUnjoined {
        /// Completion token.
        token: PartToken,
        /// The slices, if they only left gaps.
        fragment: Option<Fragment>,
    },
    /// The block table refused the part for `token` before proof. The peer
    /// did nothing wrong.
    PartRefused {
        /// Completion token.
        token: PartToken,
        /// [`DropReason::LocalCapacity`] or [`DropReason::NotAdmitted`].
        reason: DropReason,
    },
    /// Local `BlockTable` has verified/checked parts ready to announce to this peer.
    Ready {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Verified part indices now held locally.
        indices: Vec<u32>,
        /// Whether `indices` are this node's pushed seeds, which it pushes
        /// to every peer but the proposer (decision-24, bpv1-71).
        push: bool,
    },
    /// Ordinary announcements share one batch across sessions.
    SharedReady {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Verified part indices in insertion order.
        indices: std::sync::Arc<[u32]>,
    },
    /// Inbound `Have` decoded on the data stream.
    RecvHave(RecvHave),
    /// `BlockTable` granted a pull plan for this peer.
    PullGranted(PullGranted),
    /// Proposer queues seeds of its own block to this peer (decision-19).
    Seeds(Seeds),
    /// Inbound `Want` decoded on the control stream (server role).
    RecvWant(RecvWant),
    /// Server queued a part in answer to an admitted `RecvWant`.
    ServePartQueued(ServePartQueued),
    /// Server finished producing parts for `want_id` and queues `WantEnd`.
    ServeDone(ServeDone),
    /// The data writer handed one queued `WantEnd` to the transport.
    WantEndWritten,
    /// Inbound `WantEnd` decoded on the data stream (requester role).
    RecvWantEnd(RecvWantEnd),
    /// Local node reached `k` verified parts for `(block_id, stripe)`.
    LocalStripeDone {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Completed stripe index.
        stripe: u32,
    },
    /// Local node assembled `block_id`.
    LocalBlockDone {
        /// Block consensus hash.
        block_id: block::Hash,
    },
    /// The local pool holds every transaction of `block_id`.
    LocalNoPush {
        /// Block consensus hash.
        block_id: block::Hash,
    },
    /// Inbound `StripeDone` on the control stream.
    RecvStripeDone {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Completed stripe index.
        stripe: u32,
    },
    /// Inbound `BlockDone` on the control stream.
    RecvBlockDone {
        /// Block consensus hash.
        block_id: block::Hash,
    },
    /// Inbound `NoPush` on the control stream.
    RecvNoPush {
        /// Block consensus hash.
        block_id: block::Hash,
    },
    /// The local table's interest message for this peer.
    SendInterest(Interest),
    /// Inbound `Interest` on the control stream.
    RecvInterest(Interest),
    /// Local `BlockTable` retired `block_id`.
    Retire(Retire),
    /// The parent header may arrive on this session's data stream.
    MetaNeedsParent {
        /// Block whose parent is missing.
        block_id: block::Hash,
    },
    /// Local `BlockTable` neutrally dropped or expired a pending `HeaderMeta`
    /// without admitting it, clearing `meta_received_pending`.
    MetaRejected {
        /// Block consensus hash.
        block_id: block::Hash,
    },
    /// Block left the `PROPAGATION_DEPTH` window; drop retired counters.
    EvictRetired {
        /// Block consensus hash.
        block_id: block::Hash,
    },
    /// Local `BlockTable` raised its `top` by `heights`: each height adds one
    /// largest block back to the dropped-metadata allowance (bpv1-21).
    TopRaised {
        /// How many heights `top` rose.
        heights: u32,
    },
    /// Periodic timer tick driving early expiry, late pulls, deadlines, liveness, and `Have` flush.
    Tick,
    /// The data writer has nothing queued or in flight, and
    /// [`PeerState::has_copies`] holds: release the next batch of direct
    /// copies (decision-19).
    DataIdle,
    /// The control frame in flight has waited [`stall_timeout`] for its bytes:
    /// the peer stopped reading the control stream (bpv1-58).
    ControlStalled,
    /// Session ended; drain all per-peer state.
    SessionEnd,
}

/// Outputs emitted by [`PeerState::step`] for IO to execute.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PeerOutput {
    /// Enqueue a control-stream message (`Want`, `StripeDone`, `BlockDone`).
    SendControl(Box<Bpv1Message>),
    /// Enqueue a `HeaderMeta` on the data stream ahead of every queued item
    /// but earlier `HeaderMeta`s, so it precedes its block's traffic (bpv1-8).
    /// A `HeaderAnnounce` goes to the control stream instead.
    SendHeaderMeta(Box<Bpv1Message>),
    /// The peer's interest message, for the local table.
    InterestHeard(Interest),
    /// Enqueue a metadata piece on the data stream ahead of queued parts.
    SendHints {
        /// Block consensus hash.
        block_id: block::Hash,
        /// The encoded piece.
        frame: PieceFrame,
    },
    /// Cancel the queued unsent metadata piece that the peer sent meanwhile.
    CancelQueuedHints {
        /// Block consensus hash.
        block_id: block::Hash,
        /// The piece's index.
        piece: usize,
    },
    /// Check a metadata piece against the admitted manifest, if the table
    /// still needs the piece.
    VerifyHints(RecvHints),
    /// Enqueue a data-stream `Have` message behind queued data. A flagged
    /// `Have` precedes the [`PeerOutput::PushPart`]s it flags (bpv1-72).
    SendHave {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Push and relay flags (decision-24).
        flags: HaveFlags,
        /// The smaller index form for the block's geometry (decision-33).
        form: HaveForm,
        /// Strictly increasing wire indices.
        indices: Vec<u32>,
    },
    /// Enqueue held part `index` on the data stream behind its flagged
    /// `Have` (decision-24).
    PushPart {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Wire part index.
        index: u32,
    },
    /// Enqueue a proposer seed `Part` on the data stream behind its flagged
    /// `Have` (decision-19).
    SendSeedPart {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Verified part to write.
        part: VerifiedPart,
    },
    /// The peer flagged `indices` for push; `BlockTable` counts them as
    /// pending claims held by the peer (decision-24, bpv1-69).
    PushFlagged {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Flagged wire indices.
        indices: Vec<u32>,
        /// Whether the proposer flagged them for relay: this node pushes
        /// them onward as their holder (decision-24).
        relay: bool,
    },
    /// Enqueue a reserved `WantEnd` on the data stream behind its parts.
    SendWantEnd {
        /// Request id.
        want_id: u32,
        /// Parts written for this `Want`.
        sent: u16,
        /// End reason.
        reason: WantEndReason,
        /// How the `Want` asked for its parts.
        form: PartForm,
    },
    /// Forward a decoded `HeaderMeta` to `BlockTable` for headerchain admission.
    SubmitHeaderMeta {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Decoded `HeaderMeta`.
        message: Box<Bpv1Message>,
    },
    /// Read proof+payload and verify part `(block_id, index)` under `token`.
    VerifyPart {
        /// Completion token.
        token: PartToken,
        /// Whole frame payload to parse and verify.
        payload: Vec<u8>,
        /// What it is checked with.
        check: PartCheck,
    },
    /// Report slices that did not make their part to `BlockTable`.
    PartUnjoined {
        /// Block hash.
        block_id: block::Hash,
        /// Wire part index.
        index: u32,
        /// The slices, if they only left gaps.
        fragment: Option<Fragment>,
    },
    /// Hand a verified part to `BlockTable`.
    InsertPart {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Verified part.
        part: VerifiedPart,
        /// Generation of the session that accepted the part, which owns its
        /// charge.
        session_gen: u64,
        /// How the part was authorized.
        auth: PartAuth,
    },
    /// Notify `BlockTable` that this peer announced `indices` for `block_id`.
    PeerHas {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Newly announced wire indices.
        indices: Vec<u32>,
    },
    /// The peer sent `BlockDone`: it holds every part, so repair may ask it
    /// (decision-20).
    PeerBlockDone {
        /// Block consensus hash.
        block_id: block::Hash,
    },
    /// Dispatch an admitted inbound `Want` to `Serve` for the requested parts
    /// that have not already been sent to this peer (bpv1-17).
    ServeWant {
        /// Request id.
        want_id: u32,
        /// Block consensus hash.
        block_id: block::Hash,
        /// Stripe index.
        stripe: u32,
        /// Eligible stripe-relative slots (filtered for send-once & peer view).
        eligible_slots: Vec<u32>,
        /// How the parts go.
        form: PartForm,
        /// Every requested slot. A `WantSlices` has one mask for each.
        requested: WantBitmap,
        /// The masks of a `WantSlices`, or empty.
        masks: Vec<u8>,
    },
    /// Cancel the queued unsent push of part `index` of `block_id`: the peer
    /// announced or sent the part meanwhile.
    CancelQueuedPush {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Wire part index.
        index: u32,
    },
    /// Cancel queued unsent parts of `(block_id, stripe)` in the data writer (bpv1-38).
    CancelQueuedStripe {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Stripe index.
        stripe: u32,
    },
    /// Purge queued unsent parts (and optionally `Have`s) of `block_id` (bpv1-38, -46).
    PurgeQueuedBlock {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Whether to also purge queued `Have`s (true on retirement).
        include_haves: bool,
    },
    /// Release this session's pull claims for undelivered indices (late pull, deadline, or refused grant).
    ReleaseClaims {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Stripe index.
        stripe: u32,
        /// Stripe-relative slots whose node-wide claims are released.
        slots: Vec<u32>,
        /// Why the claims are released.
        reason: ReleaseReason,
    },
    /// A delivery-rate sample from a `Want` that received parts (decision-21).
    RateSample(RateSample),
    /// Notify `BlockTable` that an outgoing `Want` ended so remaining unreceived
    /// slots can be re-planned.
    WantCompleted {
        /// Request id.
        want_id: u32,
        /// Block consensus hash.
        block_id: block::Hash,
        /// Stripe index.
        stripe: u32,
        /// The server’s reason for ending the request.
        reason: WantEndReason,
        /// Requested slots that never arrived before `WantEnd`.
        unreceived_slots: Vec<u32>,
    },
    /// Pause reading this peer's data stream while the early record lacks room
    /// for one largest `Part` (bpv1-48).
    PauseDataReads,
    /// Resume reading this peer's data stream once the early record has that room.
    ResumeDataReads,
    /// Close the connection due to an unambiguous protocol violation (bpv1-61).
    CloseProtocol(Bpv1CloseCause),
    /// Close the connection neutrally after a repeat liveness stall (bpv1-58).
    CloseNeutralStall,
}

/// A [`PeerOutput::SendHave`] of `indices` in the smaller form for `coding`
/// (decision-33).
fn send_have(
    block_id: block::Hash,
    coding: &Coding,
    flags: HaveFlags,
    indices: Vec<u32>,
) -> PeerOutput {
    PeerOutput::SendHave {
        block_id,
        flags,
        form: HaveForm::smaller(coding.total_parts().unwrap_or(0), indices.len()),
        indices,
    }
}

/// How long a transfer of `bytes` may make no progress before the session
/// stalls: `4 × (REQUEST_BASE_TIMEOUT + bytes / REQUEST_MIN_RATE_BPS)`
/// (decision-3, bpv1-58).
pub fn stall_timeout(bytes: u64) -> Duration {
    let transfer_ms = bytes.saturating_mul(1000).div_ceil(REQUEST_MIN_RATE_BPS);
    REQUEST_BASE_TIMEOUT
        .saturating_add(Duration::from_millis(transfer_ms))
        .saturating_mul(4)
}

/// Typed events emitted beside [`PeerOutput`]s.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PeerEvent {
    /// `HeaderMeta` received from this peer.
    MetaReceived(block::Hash),
    /// The peer opened `count` push slots with a flagged `Have` (decision-24).
    PushFlagged {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Flagged indices.
        count: usize,
    },
    /// This node queued an unflagged `Have` of `count` indices (decision-26).
    HaveSent {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Announced indices.
        count: usize,
        /// Whether the peer is outside the block's initial group.
        delayed: bool,
    },
    /// This node announced `count` verified indices to the block's proposer
    /// (decision-32).
    HaveSentToProposer {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Announced indices.
        count: usize,
    },
    /// This node proposed the block, and a neighbour announced `indices`
    /// (decision-32). The proposer's trace records when each neighbour got
    /// each part.
    ProposerHeardHave {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Announced indices.
        indices: Vec<u32>,
    },
    /// The advertisement deadline dropped `count` held indices that the
    /// skip rules no longer allow (decision-26).
    HaveSkippedAtDeadline {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Dropped indices.
        count: usize,
    },
    /// The proposer released a batch of direct copies behind their flagged
    /// `Have` (decision-19).
    CopiesQueued {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Copies released.
        count: usize,
        /// Their payload bytes.
        bytes: u64,
    },
    /// The session released or cancelled a held seed batch.
    HeldSeedsEnded {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Seeds the peer may still want, which the session queued.
        sent: usize,
        /// Seeds the peer has no use for.
        dropped: usize,
    },
    /// `Part` prefix authorized.
    PartPrefix {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Wire part index.
        index: u32,
        /// Attribution source.
        auth: PartAuth,
    },
    /// `Part` dropped without faulting the peer.
    PartDropped {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Wire part index.
        index: u32,
        /// Exhaustive reason.
        reason: DropReason,
    },
    /// Early entry buffered awaiting block admission or `HeaderMeta` exchange.
    EarlyHeld {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Bytes held.
        bytes: usize,
    },
    /// Early entry aged out (`Drop`).
    EarlyAged {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Bytes freed.
        bytes: usize,
    },
    /// Outgoing `Want` ended by `WantEnd`.
    WantEnded {
        /// Block consensus hash.
        block_id: block::Hash,
        /// Request id.
        want_id: u32,
        /// Parts server reported sending.
        sent: u16,
        /// Parts receiver attributed to this `Want`.
        attributed: u16,
        /// Why the server ended the `Want`.
        reason: WantEndReason,
    },
    /// Outgoing `Want` exceeded `SLOW_X * estimated_time` (bpv1-64).
    WantLate {
        /// Request id.
        want_id: u32,
        /// Released slot count.
        released: usize,
    },
    /// Outgoing `Want` passed its hard request deadline (bpv1-31).
    WantDeadline {
        /// Request id.
        want_id: u32,
        /// Released slot count.
        released: usize,
    },
    /// Session parked after first liveness timeout (bpv1-58).
    Parked,
    /// Session unparked after cooldown.
    Unparked,
}

/// Result of one synchronous [`PeerState::step`] transition.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PeerStep {
    /// Effects for IO to execute in order.
    pub outputs: Vec<PeerOutput>,
    /// Typed observability events.
    pub events: Vec<PeerEvent>,
}

#[derive(Clone, Debug)]
struct PeerBlockState {
    coding: Coding,
    proposer_node: NodeId,
    /// This node proposed the block: it admitted the block from its own
    /// solved template (bpv1-9). The miner picks `proposer_node`, so a block
    /// can name a node that never proposed it; only this flag says a node did.
    as_proposer: bool,
    /// Push slots the peer opened with flagged `Have`s (decision-24). A slot
    /// stays set after its part arrives, so it also counts toward the
    /// per-stripe bound (bpv1-69).
    peer_flagged: BitSet,
    /// Check one-index push flags against their own stripe.
    fast_flags: bool,
    /// The proposer's relay flags on this connection: this node's pushed
    /// seeds (decision-24).
    peer_relayed: BitSet,
    /// The early record dropped a flagged `Have` of the peer before
    /// admission. A part that nothing else authorizes then opens a push slot
    /// itself while its stripe has fewer than the connection's push bound,
    /// and no `Want` goes to the peer for such a stripe (bpv1-60, bpv1-69).
    flags_lost: bool,
    /// Indices this node flagged and pushed to the peer: its pushed seeds,
    /// or as the proposer, its seeds (bpv1-71).
    local_flagged: BitSet,
    /// As the proposer: direct copies waiting for an idle data writer, in
    /// release order (decision-19).
    copies: VecDeque<VerifiedPart>,
    /// The proposer's pending batches in release order.
    held_seeds: VecDeque<SeedBatch>,
    /// This session wrote the block's `HeaderMeta`. A repeated
    /// `BlockAdmitted` never writes it twice (bpv1-4).
    meta_sent: bool,
    /// The peer sent the block's `HeaderMeta` on this connection. Before any
    /// block traffic leaves, `meta_sent` or this is set, so the metadata
    /// crossed first (bpv1-8, bpv1-14).
    meta_received: bool,
    send_mark: BitSet,
    /// Per stripe: source slots whose slices went to the peer, and those whose
    /// slices came from it. Each happens once, apart from the part.
    slices_sent: Vec<WantBitmap>,
    slices_got: Vec<WantBitmap>,
    recv_record: BitSet,
    /// Parts that the peer asked for with an `Interest`.
    interest_heard: BitSet,
    peer_have: BitSet,
    local_have_sent: BitSet,
    /// This session's copy of verified availability for the private replay.
    /// Pending pulls and unverified copies never set these bits.
    local_ready: Option<BitSet>,
    peer_stripe_done: BitSet,
    local_stripe_done_sent: BitSet,
    peer_block_done: bool,
    /// The peer sent `NoPush`: it gets nothing that it does not ask for.
    peer_no_push: bool,
    local_block_done_sent: bool,
    /// Indices waiting for the next plain `Have`.
    pending_have: Vec<u32>,
    pending_have_since: Option<Instant>,
    /// Outside the initial group: the pending batch waits until this
    /// deadline (decision-26). `None` once it has gone out, or in the group.
    have_held_until: Option<Instant>,
    /// Whether the peer is outside the block's initial group.
    have_delayed: bool,
    /// Outside the initial group: the block's `HeaderMeta`, which waits for
    /// `have_held_until`. It goes sooner if this session has other traffic
    /// for the block, and never if the peer sends it or finishes the block
    /// first. Most peers get it from the proposer, so sending it to all of
    /// them at once would only repeat it.
    held_meta: Option<Box<Bpv1Message>>,
    /// The metadata pieces the peer sent on this connection. Empty for a block
    /// without a manifest.
    hints_received: BitSet,
    /// The pieces to send once the peer may hear of the block.
    held_hints: Vec<PieceFrame>,
    /// When [`Self::held_hints`] go, whatever `have_held_until` says. `None`
    /// follows `have_held_until`.
    hints_start: Option<Instant>,
    /// The pieces this session queued. It sends each at most once, so
    /// `MAX_PIECES` bounds what one block queues to one peer.
    hints_sent: BitSet,
}

impl PeerBlockState {
    fn new(coding: Coding, proposer_node: NodeId, as_proposer: bool, pieces: usize) -> Self {
        let total = coding.total_parts().unwrap_or(0) as usize;
        let stripes = coding.stripes as usize;
        Self {
            coding,
            proposer_node,
            as_proposer,
            peer_flagged: BitSet::with_bits(total),
            fast_flags: super::compact::private_switch("WAVE_FAST_FLAGS"),
            peer_relayed: BitSet::with_bits(total),
            flags_lost: false,
            local_flagged: BitSet::with_bits(total),
            copies: VecDeque::new(),
            held_seeds: VecDeque::new(),
            meta_sent: false,
            meta_received: false,
            send_mark: BitSet::with_bits(total),
            slices_sent: vec![WantBitmap::EMPTY; stripes],
            slices_got: vec![WantBitmap::EMPTY; stripes],
            recv_record: BitSet::with_bits(total),
            peer_have: BitSet::with_bits(total),
            interest_heard: BitSet::with_bits(total),
            local_have_sent: BitSet::with_bits(total),
            local_ready: super::compact::private_switch("WAVE_PEER_PREPARE")
                .then(|| BitSet::with_bits(total)),
            peer_stripe_done: BitSet::with_bits(stripes),
            local_stripe_done_sent: BitSet::with_bits(stripes),
            peer_block_done: false,
            peer_no_push: false,
            local_block_done_sent: false,
            pending_have: Vec::new(),
            pending_have_since: None,
            have_held_until: None,
            have_delayed: false,
            held_meta: None,
            hints_received: BitSet::with_bits(pieces),
            held_hints: Vec::new(),
            hints_start: None,
            hints_sent: BitSet::with_bits(pieces),
        }
    }

    /// Sends the waiting metadata pieces that the peer has not sent, as soon
    /// as the peer may hear of the block. The proposer has them all.
    fn send_held_hints(
        &mut self,
        now: Instant,
        block_id: block::Hash,
        remote: NodeId,
        step: &mut PeerStep,
    ) {
        match self.hints_start {
            Some(start) if now < start => return,
            None if self.have_held_until.is_some() => return,
            _ => {}
        }
        let frames = std::mem::take(&mut self.held_hints);
        if self.push_ended() || remote == self.proposer_node {
            return;
        }
        for frame in frames {
            let piece = frame.piece();
            if !self.hints_received.get(piece) && self.hints_sent.set(piece) {
                // A scheduled start can precede the announcement's turn.
                self.send_held_meta(step);
                step.outputs.push(PeerOutput::SendHints { block_id, frame });
            }
        }
    }

    /// Sends the block's `HeaderMeta` if it still waits. Every output that
    /// puts other traffic of the block on the data stream needs this first
    /// (bpv1-8).
    fn send_held_meta(&mut self, step: &mut PeerStep) {
        if let Some(header_meta) = self.held_meta.take() {
            self.meta_sent = true;
            step.outputs.push(PeerOutput::SendHeaderMeta(header_meta));
        }
    }

    /// Whether the peer takes no more parts, `Have`s, or metadata of the block
    /// that it does not ask for.
    fn push_ended(&self) -> bool {
        self.peer_block_done || self.peer_no_push
    }

    /// Set bits of `set` in `stripe`.
    fn stripe_count(&self, set: &BitSet, stripe: u32) -> u32 {
        // Widening u32 to usize is lossless on supported targets.
        let n = self.coding.n as usize;
        let start = stripe as usize * n;
        // A stripe has at most `MAX_N` slots, so the count fits u32.
        (start..start + n).filter(|&i| set.get(i)).count() as u32
    }

    /// The most indices of one stripe that a sender may flag for push on
    /// this connection (bpv1-69): `n` from the block's proposer, whose
    /// seeds carry its proof of work and which flags each index once
    /// (bpv1-25), and `n − k` from anyone else.
    fn push_bound(&self, from: NodeId) -> u32 {
        if from == self.proposer_node {
            self.coding.n
        } else {
            self.relay_bound()
        }
    }

    /// The most indices of one stripe that the proposer may flag for relay
    /// on one connection, and that a holder pushes: `n − k` (bpv1-69).
    fn relay_bound(&self) -> u32 {
        self.coding.n.saturating_sub(self.coding.k)
    }

    /// Whether a part of `stripe` from `remote` may still be a push whose
    /// flag the early record dropped (bpv1-60).
    fn lost_push_open(&self, stripe: u32, remote: NodeId) -> bool {
        self.flags_lost && self.stripe_count(&self.peer_flagged, stripe) < self.push_bound(remote)
    }

    /// Whether a plain `Have` may still announce verified `index` on this
    /// connection. The block's proposer hears of every part that it did not
    /// send here (decision-32). Any other peer hears of what it may still
    /// want (bpv1-73).
    fn may_announce(&self, index: u32, to_proposer: bool) -> bool {
        // Widening u32 to usize is lossless on supported targets.
        let i = index as usize;
        if to_proposer {
            !self.recv_record.get(i) && !self.local_have_sent.get(i)
        } else {
            !self.push_ended() && self.peer_may_want(index, true)
        }
    }

    /// Whether the peer may still want `index`: the index is in range, the
    /// peer has not finished its stripe, announced it, or sent it, and this
    /// node has not announced it. With `or_decodable`, a stripe the peer can
    /// already decode also counts as finished.
    fn peer_may_want(&self, index: u32, or_decodable: bool) -> bool {
        let Some((stripe, _)) = self.coding.split_index(index) else {
            return false;
        };
        // Widening u32 to usize is lossless on supported targets.
        let i = index as usize;
        !self.peer_stripe_done.get(stripe as usize)
            && !self.peer_have.get(i)
            && !self.recv_record.get(i)
            && !self.local_have_sent.get(i)
            && !(or_decodable && self.peer_can_decode(stripe))
    }

    /// Records that this node flagged `index` in a `Have` and queued its part.
    fn mark_flagged(&mut self, index: u32) {
        // Widening u32 to usize is lossless on supported targets.
        let i = index as usize;
        self.local_flagged.set(i);
        self.local_have_sent.set(i);
        self.send_mark.set(i);
    }

    /// Whether the peer already holds or has been sent at least `k` distinct parts of `stripe` (opt-7).
    ///
    /// Counts the union of `peer_have` and `send_mark` so an index that appears in
    /// both (due to crossed `Have` and part write) is never double-counted.
    fn peer_can_decode(&self, stripe: u32) -> bool {
        let s = stripe as usize;
        let n = self.coding.n as usize;
        let start = s * n;
        let end = start + n;
        let distinct = (start..end)
            .filter(|&i| self.peer_have.get(i) || self.send_mark.get(i))
            .count() as u32;
        distinct >= self.coding.k
    }
}

/// The late `Part`s and `Have` indices that this session still accepts, and
/// drops, without per-block state to check them against (bpv1-21). Spending
/// past either counter closes with row 15.
#[derive(Copy, Clone, Debug)]
struct LateAllowance {
    part_remaining: u32,
    have_remaining: u32,
}

impl LateAllowance {
    /// An allowance of `parts` parts and `parts` announced indices.
    const fn new(parts: u32) -> Self {
        Self {
            part_remaining: parts,
            have_remaining: parts,
        }
    }

    /// Adds `parts` to both counters, keeping each at most `cap`.
    fn refill(&mut self, parts: u32, cap: u32) {
        self.part_remaining = self.part_remaining.saturating_add(parts).min(cap);
        self.have_remaining = self.have_remaining.saturating_add(parts).min(cap);
    }

    /// Spends one part. Returns `false` if none remained.
    fn spend_part(&mut self) -> bool {
        let Some(remaining) = self.part_remaining.checked_sub(1) else {
            return false;
        };
        self.part_remaining = remaining;
        true
    }

    /// Spends `count` announced indices. Returns `false` if fewer remained.
    fn spend_have(&mut self, count: usize) -> bool {
        let count = u32::try_from(count).unwrap_or(u32::MAX);
        let Some(remaining) = self.have_remaining.checked_sub(count) else {
            return false;
        };
        self.have_remaining = remaining;
        true
    }
}

/// What a session keeps for a retired block (bpv1-21).
#[derive(Copy, Clone, Debug)]
struct RetiredCounters {
    /// The metadata pieces not yet received from the peer.
    pieces_remaining: usize,
    /// The parts not yet received from the peer, and the indices it has not
    /// yet announced.
    late: LateAllowance,
    /// Whether the peer sent the block's `HeaderMeta` on this connection, so
    /// a repeat closes with row 5 while the block stays retired (bpv1-4).
    meta_received: bool,
    /// Whether this session wrote the block's `HeaderMeta`, so the peer may
    /// send the block's traffic without sending the metadata back (bpv1-4).
    meta_sent: bool,
}

impl RetiredCounters {
    /// Whether the block's `HeaderMeta` crossed this connection in either
    /// direction, so the peer may still send the block's traffic.
    fn meta_crossed(&self) -> bool {
        self.meta_received || self.meta_sent
    }
}

#[derive(Clone, Debug)]
struct OutgoingWant {
    block_id: block::Hash,
    stripe: u32,
    requested: WantBitmap,
    /// What the parts are checked with, held until the `Want` ends.
    check: PartCheck,
    /// The bytes that a request for slices still waits for, and the shares of
    /// the pull window that they take.
    slice_bytes: u64,
    slice_shares: u32,
    /// Requested slots delivered under this `Want`. Its count is the parts
    /// attributed to the `Want`.
    received: WantBitmap,
    /// When this node queued the `Want`, and the first and last attributed
    /// arrivals with their bytes, for the delivery-rate sample (decision-21).
    sent_at: Instant,
    arrived: Option<(Instant, Instant)>,
    arrived_bytes: u64,
    late_at: Instant,
    deadline_at: Instant,
    late_fired: bool,
    deadline_fired: bool,
}

impl OutgoingWant {
    /// Whether the peer still owes `slot` of `stripe` under this `Want`.
    fn owes(&self, block_id: &block::Hash, stripe: u32, slot: u32) -> bool {
        self.block_id == *block_id
            && self.stripe == stripe
            && self.requested.contains(slot)
            && !self.received.contains(slot)
    }

    /// The bytes that the peer still owes, for parts of `part_bytes` bytes.
    fn owed_bytes(&self, part_bytes: u64) -> u64 {
        match self.check {
            PartCheck::Slices(_) => self.slice_bytes,
            _ => u64::from(self.requested.count().saturating_sub(self.received.count()))
                .saturating_mul(part_bytes),
        }
    }

    /// Requested slots not yet delivered.
    fn unreceived_slots(&self) -> Vec<u32> {
        self.requested
            .iter()
            .filter(|&slot| !self.received.contains(slot))
            .collect()
    }
}

#[derive(Clone, Debug)]
struct IncomingWant {
    block_id: block::Hash,
    stripe: u32,
    requested: WantBitmap,
    form: PartForm,
}

#[derive(Clone, Debug)]
enum EarlyDataKind {
    Part(RecvPartPrefix),
    Have(RecvHave),
    Hints(RecvHints),
}

impl EarlyDataKind {
    fn block_id(&self) -> block::Hash {
        match self {
            Self::Part(prefix) => prefix.block_id,
            Self::Have(have) => have.block_id,
            Self::Hints(hints) => hints.block_id,
        }
    }

    /// Bytes charged to the early record: a part's payload, or a `Have`'s
    /// frame or its block id plus decoded indices, whichever is larger. A
    /// bitmap byte decodes to up to eight `u32` indices (decision-33), so the
    /// frame alone undercounts what the record holds.
    fn held_bytes(&self) -> usize {
        match self {
            Self::Part(prefix) => prefix.payload.len(),
            Self::Hints(hints) => hints
                .bytes
                .len()
                .saturating_add(std::mem::size_of::<RecvHints>()),
            Self::Have(have) => have.frame_bytes.max(
                have.indices
                    .len()
                    .saturating_mul(std::mem::size_of::<u32>())
                    .saturating_add(std::mem::size_of::<block::Hash>()),
            ),
        }
    }
}

#[derive(Clone, Debug)]
struct EarlyDataEntry {
    received_at: Instant,
    kind: EarlyDataKind,
}

#[derive(Clone, Debug)]
enum EarlyControlKind {
    StripeDone(u32),
    NoPush,
    BlockDone,
}

#[derive(Clone, Debug)]
struct EarlyControlEntry {
    block_id: block::Hash,
    kind: EarlyControlKind,
}

#[derive(Copy, Clone, Debug)]
struct InflightVerify {
    block_id: block::Hash,
    index: u32,
    auth: PartAuth,
}

/// Pure per-connection BPv1 session machine.
#[derive(Debug)]
pub struct PeerState {
    config: PeerConfig,
    remote_node: NodeId,
    session_gen: u64,
    next_want_id: u32,
    next_attempt: u64,

    blocks: HashMap<block::Hash, PeerBlockState>,
    /// Pending headers from this peer and whether admission needs a parent header.
    meta_received_pending: HashMap<block::Hash, bool>,
    /// Blocks whose `HeaderMeta` crossed this connection but whose state this
    /// session no longer keeps: the table rejected the peer's copy, or
    /// evicted the retired block. Their parts and `Have`s spend
    /// `dropped_allowance` and drop (bpv1-14, bpv1-21). Holds at most
    /// `MAX_PENDING_META_COUNT`, oldest first. An honest peer sends traffic
    /// only for blocks in its propagation window, far fewer.
    meta_dropped: VecDeque<block::Hash>,
    /// The traffic that every block in `meta_dropped` shares, so a peer that
    /// gets many `HeaderMeta`s dropped gains no more (bpv1-21).
    dropped_allowance: LateAllowance,
    /// Retired block counters kept while inside `PROPAGATION_DEPTH` (bpv1-21).
    retired: HashMap<block::Hash, RetiredCounters>,

    wants_out: HashMap<u32, OutgoingWant>,
    wants_in: HashMap<u32, IncomingWant>,
    /// `WantEnd`s emitted but not yet written to the data stream, oldest
    /// first, with the `Want` each ends. Each `Want` is still live at the
    /// peer, which cannot have received its end (bpv1-28, bpv1-49).
    unwritten_ends: VecDeque<(u32, IncomingWant)>,
    inflight_verify: HashMap<u64, InflightVerify>,

    early_data: VecDeque<EarlyDataEntry>,
    early_data_bytes: usize,
    early_control: VecDeque<EarlyControlEntry>,
    early_record_blocked: bool,
    /// Unadmitted blocks whose flagged `Have` from this peer the early record
    /// dropped, oldest first. Holds at most `MAX_PENDING_META_COUNT`, like
    /// pending metadata (bpv1-60).
    flags_lost: VecDeque<block::Hash>,

    /// Last instant a `Part` or `WantEnd` arrived while `wants_out` was non-empty.
    last_progress: Option<Instant>,
    /// Whether this connection already stalled once and parked (bpv1-58).
    stalled_once: bool,
    /// When parked on first stall, stays parked until this instant.
    parked_until: Option<Instant>,
    /// How the session closed, if it did.
    closed: Option<SessionClose>,
}

/// How a [`PeerState`] session closed.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum SessionClose {
    /// Protocol violation with its cited close row.
    Protocol(Bpv1CloseCause),
    /// Neutral close on a repeat liveness stall (bpv1-58).
    NeutralStall,
}

impl PeerState {
    /// Creates a clean session machine for one authenticated peer connection.
    pub fn new(config: PeerConfig, remote_node: NodeId, session_gen: u64) -> Self {
        Self {
            config,
            remote_node,
            session_gen,
            next_want_id: 1,
            next_attempt: 1,
            blocks: HashMap::new(),
            meta_received_pending: HashMap::new(),
            meta_dropped: VecDeque::new(),
            dropped_allowance: LateAllowance::new(dropped_allowance_cap(config.profile)),
            retired: HashMap::new(),
            wants_out: HashMap::new(),
            wants_in: HashMap::new(),
            unwritten_ends: VecDeque::new(),
            inflight_verify: HashMap::new(),
            early_data: VecDeque::new(),
            early_data_bytes: 0,
            early_control: VecDeque::new(),
            early_record_blocked: false,
            flags_lost: VecDeque::new(),
            last_progress: None,
            stalled_once: false,
            parked_until: None,
            closed: None,
        }
    }

    /// Session generation identifier.
    pub fn session_gen(&self) -> u64 {
        self.session_gen
    }

    /// The block of the peer's `Want` `want_id` whose `WantEnd` waits to be
    /// written.
    pub fn unwritten_end_block(&self, want_id: u32) -> Option<block::Hash> {
        self.unwritten_ends
            .iter()
            .find(|(id, _)| *id == want_id)
            .map(|(_, want)| want.block_id)
    }

    /// Remote peer's authenticated node identity.
    pub fn remote_node(&self) -> NodeId {
        self.remote_node
    }

    /// Whether the session has been closed for a protocol violation or neutral stall.
    pub fn is_closed(&self) -> bool {
        self.closed.is_some()
    }

    /// Cited protocol close cause, if closed for a protocol violation.
    pub fn close_cause(&self) -> Option<Bpv1CloseCause> {
        match self.closed? {
            SessionClose::Protocol(cause) => Some(cause),
            SessionClose::NeutralStall => None,
        }
    }

    /// Whether the session was closed neutrally on a repeat stall.
    pub fn is_closed_neutral(&self) -> bool {
        self.closed == Some(SessionClose::NeutralStall)
    }

    /// Whether the session is currently parked for liveness cooldown.
    pub fn is_parked(&self, now: Instant) -> bool {
        self.parked_until.is_some_and(|until| now < until)
    }

    /// Whether data-stream reads are paused due to a full early record.
    pub fn is_data_paused(&self) -> bool {
        self.early_record_blocked
            && !self
                .meta_received_pending
                .values()
                .any(|needs_parent| *needs_parent)
    }

    /// Parts a new grant may still request from this peer: [`PULL_WINDOW`]
    /// minus the parts outstanding on live outgoing `Want`s.
    pub fn window_remaining(&self) -> u32 {
        self.remaining_shares() / PART_SHARES
    }

    /// [`Self::window_remaining`] in shares of a part.
    fn remaining_shares(&self) -> u32 {
        (PULL_WINDOW * PART_SHARES).saturating_sub(self.outstanding_shares())
    }

    /// Whether the peer answers requests for slices.
    pub(super) fn reads_slices(&self) -> bool {
        self.config.split
    }

    /// Number of live outgoing `Want` reservations.
    pub fn live_wants_out(&self) -> usize {
        self.wants_out.len()
    }

    /// Number of live incoming `Want` commitments being served.
    pub fn live_wants_in(&self) -> usize {
        self.wants_in.len()
    }

    /// Requested parts not yet received across all live outgoing `Want`s,
    /// including late ones whose wire reservation is still live, in shares of
    /// a part. Slices take the shares that their bytes fill.
    fn outstanding_shares(&self) -> u32 {
        self.wants_out
            .values()
            .map(|w| match w.check {
                PartCheck::Slices(_) => w.slice_shares,
                _ => {
                    u32::from(w.requested.count().saturating_sub(w.received.count())) * PART_SHARES
                }
            })
            .sum()
    }

    /// Whether the peer proposed `block_id`.
    pub(super) fn is_proposer_of(&self, block_id: &block::Hash) -> bool {
        let block = self.blocks.get(block_id);
        block.is_some_and(|block| block.proposer_node == self.remote_node)
    }

    /// Part size `S` of `block_id`, or the profile's `S_MAX` once the block
    /// is no longer tracked.
    pub fn part_bytes_of(&self, block_id: &block::Hash) -> u64 {
        u64::from(
            self.blocks
                .get(block_id)
                .map_or(self.config.profile.s_max, |b| b.coding.part_bytes),
        )
    }

    /// Total outstanding expected bytes across all live outgoing `Want`s
    /// (including late ones whose wire reservation is still live).
    pub fn outstanding_bytes(&self) -> u64 {
        self.wants_out
            .values()
            .map(|w| w.owed_bytes(self.part_bytes_of(&w.block_id)))
            .sum()
    }

    /// Whether `token`'s part, in verification, is a proposer seed.
    pub fn verifying_seed(&self, token: &PartToken) -> bool {
        token.session_gen == self.session_gen
            && self
                .inflight_verify
                .get(&token.attempt)
                .is_some_and(|inflight| inflight.auth == PartAuth::Seed)
    }

    /// Whether `token`'s part, whose proof is running, arrived under a
    /// live `Want` of this session.
    pub fn verifying_pulled_part(&self, token: &PartToken) -> bool {
        token.session_gen == self.session_gen
            && self
                .inflight_verify
                .get(&token.attempt)
                .is_some_and(|inflight| matches!(inflight.auth, PartAuth::Want(_)))
    }

    /// Bytes currently held in the per-peer data early record.
    pub fn early_data_bytes(&self) -> usize {
        self.early_data_bytes
    }

    /// Whether any live outgoing `Want` overlaps `requested` on `(block_id, stripe)`.
    fn has_overlapping_want_out(
        &self,
        block_id: &block::Hash,
        stripe: u32,
        requested: &WantBitmap,
        form: PartForm,
    ) -> bool {
        self.wants_out.values().any(|w| {
            w.check.form().names_request() == form.names_request()
                && w.block_id == *block_id
                && w.stripe == stripe
                && w.requested.intersects(requested)
        })
    }

    /// Whether this session is currently eligible to send a new `Want`.
    pub fn can_pull(&self, now: Instant) -> bool {
        !self.is_closed()
            && !self.is_parked(now)
            && (self.wants_out.len() as u32) < MAX_WANTS_INFLIGHT
    }

    /// Current liveness stall timeout for the bytes this session waits for.
    fn liveness_timeout(&self) -> Duration {
        stall_timeout(self.outstanding_bytes())
    }

    /// Earliest future timer deadline for this session (`Tick` wakeup).
    pub fn next_deadline(&self) -> Option<Instant> {
        let mut next: Option<Instant> = None;
        let mut consider = |t: Instant| {
            next = Some(match next {
                Some(cur) => cur.min(t),
                None => t,
            });
        };
        if let Some(until) = self.parked_until {
            consider(until);
        }
        if let Some(front) = self.early_data.front() {
            consider(front.received_at + self.config.early_age);
        }
        for b in self.blocks.values() {
            match (b.have_held_until, b.pending_have_since) {
                (Some(until), _) => consider(until),
                (None, Some(since)) if !b.pending_have.is_empty() => {
                    consider(since + HAVE_FLUSH_INTERVAL)
                }
                _ => {}
            }
            if let Some(batch) = b.held_seeds.front() {
                consider(batch.until);
            }
            if let Some(start) = b.hints_start.filter(|_| !b.held_hints.is_empty()) {
                consider(start);
            }
        }
        for w in self.wants_out.values() {
            if !w.late_fired {
                consider(w.late_at);
            }
            if !w.deadline_fired {
                consider(w.deadline_at);
            }
        }
        if !self.wants_out.is_empty() {
            if let Some(last) = self.last_progress {
                consider(last + self.liveness_timeout());
            }
        }
        next
    }

    /// Executes one synchronous state transition.
    pub fn step(&mut self, now: Instant, input: PeerInput) -> PeerStep {
        let mut step = PeerStep::default();
        if matches!(input, PeerInput::SessionEnd) {
            self.handle_session_end();
            return step;
        }
        if self.is_closed() {
            return step;
        }

        let was_paused = self.is_data_paused();
        match input {
            PeerInput::BlockAdmitted(admitted) => {
                self.handle_block_admitted(now, admitted, &mut step);
            }
            PeerInput::RecvHeaderMeta { block_id, message } => {
                self.handle_recv_header_meta(now, block_id, message, &mut step);
            }
            PeerInput::HintsReady {
                block_id,
                frames,
                start,
            } => {
                let remote = self.remote_node;
                if let Some(block) = self.blocks.get_mut(&block_id) {
                    // A later piece never delays the ones that wait.
                    block.hints_start = match (block.hints_start, start) {
                        (Some(held), Some(new)) if !block.held_hints.is_empty() => {
                            Some(held.min(new))
                        }
                        _ => start,
                    };
                    block.held_hints.extend(frames.iter().cloned());
                    block.send_held_hints(now, block_id, remote, &mut step);
                }
            }
            PeerInput::RecvHints(hints) => self.handle_recv_hints(now, hints, &mut step),
            PeerInput::HintsFailed { block_id } => {
                if self.blocks.contains_key(&block_id) {
                    self.close_protocol(
                        BPV1_DATA_KIND,
                        Bpv1CloseRow::Row4BadMetaOrCommitment,
                        &mut step,
                    );
                }
            }
            PeerInput::RecvPartPrefix(prefix) => {
                self.handle_recv_part_prefix(now, prefix, false, &mut step);
            }
            PeerInput::PartVerified { token, part } => {
                self.handle_part_verified(token, part, &mut step);
            }
            PeerInput::PartFailed { token } => self.handle_part_failed(token, &mut step),
            PeerInput::PartUnjoined { token, fragment } => {
                self.handle_part_unjoined(token, fragment, &mut step)
            }
            PeerInput::PartRefused { token, reason } => {
                self.handle_part_refused(token, reason, &mut step);
            }
            PeerInput::SharedReady { block_id, indices } => {
                self.mark_ready(block_id, &indices);
                self.handle_ready(now, block_id, &indices, &mut step);
            }
            PeerInput::Ready {
                block_id,
                indices,
                push,
            } => {
                self.mark_ready(block_id, &indices);
                // decision-32: the proposer gets a plain `Have` for a pushed seed too.
                let to_proposer = self
                    .blocks
                    .get(&block_id)
                    .is_some_and(|block| self.remote_node == block.proposer_node);
                if push && !to_proposer {
                    self.push_seeds(block_id, indices, &mut step);
                } else {
                    self.handle_ready(now, block_id, &indices, &mut step);
                }
            }
            PeerInput::RecvHave(have) => self.handle_recv_have(now, have, &mut step),
            PeerInput::PullGranted(grant) => self.handle_pull_granted(now, grant, &mut step),
            PeerInput::Seeds(seeds) => self.handle_seeds(now, seeds, &mut step),
            PeerInput::RecvWant(want) => self.handle_recv_want(want, &mut step),
            PeerInput::ServePartQueued(queued) => self.handle_serve_part_queued(queued),
            PeerInput::ServeDone(done) => self.handle_serve_done(done, &mut step),
            // The data writer writes in FIFO order and never drops a `WantEnd`,
            // so the oldest unwritten end is the one written.
            PeerInput::WantEndWritten => {
                self.unwritten_ends.pop_front();
            }
            PeerInput::RecvWantEnd(end) => self.handle_recv_want_end(now, end, &mut step),
            PeerInput::LocalStripeDone { block_id, stripe } => {
                self.handle_local_stripe_done(block_id, stripe, &mut step);
            }
            PeerInput::LocalBlockDone { block_id } => {
                self.handle_local_block_done(block_id, &mut step);
            }
            PeerInput::RecvStripeDone { block_id, stripe } => {
                self.handle_recv_stripe_done(block_id, stripe, &mut step);
            }
            PeerInput::LocalNoPush { block_id } => {
                self.handle_local_no_push(block_id, &mut step);
            }
            PeerInput::RecvBlockDone { block_id } => {
                self.handle_recv_block_done(block_id, &mut step);
            }
            PeerInput::RecvNoPush { block_id } => {
                self.handle_recv_no_push(block_id, &mut step);
            }
            PeerInput::SendInterest(interest) => self.handle_send_interest(interest, &mut step),
            PeerInput::RecvInterest(interest) => self.handle_recv_interest(interest, &mut step),
            PeerInput::Retire(retire) => self.handle_retire(retire, &mut step),
            PeerInput::TopRaised { heights } => {
                let profile = self.config.profile;
                self.dropped_allowance.refill(
                    heights.saturating_mul(profile.max_total_parts()),
                    dropped_allowance_cap(profile),
                );
            }
            PeerInput::MetaNeedsParent { block_id } => {
                if let Some(needs_parent) = self.meta_received_pending.get_mut(&block_id) {
                    *needs_parent = true;
                }
            }
            PeerInput::MetaRejected { block_id } => {
                if self.meta_received_pending.remove(&block_id).is_some() {
                    self.note_meta_dropped(block_id);
                }
                // Another peer's copy can still admit the block, so its held
                // `StripeDone`s and `BlockDone` stay.
                self.drop_early_data_behind_dropped_meta(block_id, &mut step);
            }
            PeerInput::EvictRetired { block_id } => {
                // Traffic for a block whose metadata never crossed this
                // connection still closes 21 once the counters leave.
                if self
                    .retired
                    .remove(&block_id)
                    .is_some_and(|retired| retired.meta_crossed())
                {
                    self.note_meta_dropped(block_id);
                }
                if self.meta_received_pending.remove(&block_id).is_some() {
                    // The peer's metadata crossed, so its later data drops.
                    self.note_meta_dropped(block_id);
                    self.early_control.retain(|e| e.block_id != block_id);
                    self.drop_early_data_behind_dropped_meta(block_id, &mut step);
                }
                self.flags_lost.retain(|b| *b != block_id);
            }
            PeerInput::Tick => self.handle_tick(now, &mut step),
            PeerInput::DataIdle => self.handle_data_idle(&mut step),
            PeerInput::ControlStalled => {
                // A peer that never reads control gets the repeat-stall close:
                // nothing it sent is a protocol violation.
                self.closed = Some(SessionClose::NeutralStall);
                step.outputs.push(PeerOutput::CloseNeutralStall);
            }
            PeerInput::SessionEnd => unreachable!("handled above"),
        }
        let paused = self.is_data_paused();
        if paused != was_paused {
            step.outputs.push(if paused {
                PeerOutput::PauseDataReads
            } else {
                PeerOutput::ResumeDataReads
            });
        }
        step
    }

    /// Queues the `WantEnd` of the peer's `Want` `want_id`. The `Want` stays
    /// live until the data writer writes its end.
    fn end_want(
        &mut self,
        want_id: u32,
        want: IncomingWant,
        sent: u16,
        reason: WantEndReason,
        step: &mut PeerStep,
    ) {
        let form = want.form;
        self.unwritten_ends.push_back((want_id, want));
        step.outputs.push(PeerOutput::SendWantEnd {
            want_id,
            sent,
            reason,
            form,
        });
    }

    /// The peer's live `Want`s: those being served and those whose end is
    /// not yet written.
    fn live_wants_in_iter(&self) -> impl Iterator<Item = (u32, &IncomingWant)> {
        self.wants_in
            .iter()
            .map(|(&id, want)| (id, want))
            .chain(self.unwritten_ends.iter().map(|(id, want)| (*id, want)))
    }

    /// Closes for `row`, read on the stream of `stream_kind`.
    fn close_protocol(&mut self, stream_kind: u16, row: Bpv1CloseRow, step: &mut PeerStep) {
        if self.closed.is_some() {
            return;
        }
        let cause = row.cause(stream_kind);
        self.closed = Some(SessionClose::Protocol(cause));
        step.outputs.push(PeerOutput::CloseProtocol(cause));
    }

    fn handle_block_admitted(
        &mut self,
        now: Instant,
        admitted: BlockAdmitted,
        step: &mut PeerStep,
    ) {
        let BlockAdmitted {
            block_id,
            coding,
            proposer_node,
            header_meta,
            as_proposer,
            have_held_until,
        } = admitted;
        if self.retired.contains_key(&block_id) {
            return;
        }
        let pieces = match &*header_meta {
            // The peer cannot read the block's commitment. It gets the block
            // from block sync.
            Bpv1Message::HeaderAnnounce { .. } if !self.config.split => return,
            Bpv1Message::HeaderAnnounce { manifest, .. } => manifest.pieces(),
            _ => 0,
        };
        let received = self.meta_received_pending.remove(&block_id).is_some();
        self.meta_dropped.retain(|b| *b != block_id);
        let flags_lost = self.take_flags_lost(block_id);
        let first = !self.blocks.contains_key(&block_id);
        let state = self
            .blocks
            .entry(block_id)
            .or_insert_with(|| PeerBlockState::new(coding, proposer_node, as_proposer, pieces));
        // decision-26: the first admission fixes the pacing; a repeat changes
        // nothing. The proposer's `Have`s are unpaced (decision-32).
        if first && !as_proposer && self.remote_node != proposer_node {
            state.have_held_until = have_held_until;
            state.have_delayed = have_held_until.is_some();
        }
        state.flags_lost |= flags_lost;
        if received {
            state.meta_received = true;
        }

        // bpv1-4: send HeaderMeta at most once per connection, and never back
        // on a connection that sent it. The session's own record decides,
        // because a peer's later session never received this copy.
        if !state.meta_received && !state.meta_sent {
            state.held_meta = Some(header_meta);
            // The proposer sends metadata on every session. Keep our copy for
            // a request that crosses its announcement in the cold experiment.
            let defer_echo = !as_proposer
                && self.remote_node == proposer_node
                && super::proposer::cold_mesh(&coding)
                && super::compact::private_switch("WAVE_DEFER_ECHO");
            if !defer_echo && state.have_held_until.is_none() {
                state.send_held_meta(step);
            }
        }

        // bpv1-9: proposer queues BlockDone right after HeaderMeta so no peer
        // pushes or announces parts back.
        if as_proposer && !state.local_block_done_sent {
            state.local_block_done_sent = true;
            step.outputs
                .push(PeerOutput::SendControl(Box::new(Bpv1Message::BlockDone {
                    block_id,
                })));
        }

        // Replay held control and data early entries for this block.
        self.replay_early_for_block(now, block_id, step);
    }

    fn handle_recv_header_meta(
        &mut self,
        now: Instant,
        block_id: block::Hash,
        message: Box<Bpv1Message>,
        step: &mut PeerStep,
    ) {
        // bpv1-4 / close-5: a second HeaderMeta for one block on one connection
        // closes 5 while this node keeps the block pending, admitted, or retired.
        let duplicate = self.meta_received_pending.contains_key(&block_id)
            || self.blocks.get(&block_id).is_some_and(|b| b.meta_received)
            || self.retired.get(&block_id).is_some_and(|r| r.meta_received);
        if duplicate {
            let stream = match &*message {
                Bpv1Message::HeaderAnnounce { .. } => BPV1_CONTROL_KIND,
                _ => BPV1_DATA_KIND,
            };
            self.close_protocol(stream, Bpv1CloseRow::Row5DuplicateHeaderMeta, step);
            return;
        }
        // A dropped mark stays until admission.
        if let Some(block) = self.blocks.get_mut(&block_id) {
            block.meta_received = true;
            block.held_meta = None;
            // Parts that waited for this `HeaderMeta` (bpv1-14) can now be accepted.
            self.replay_early_for_block(now, block_id, step);
        } else if let Some(retired) = self.retired.get_mut(&block_id) {
            retired.meta_received = true;
        } else {
            self.meta_received_pending.insert(block_id, false);
        }
        step.events.push(PeerEvent::MetaReceived(block_id));
        if !self.retired.contains_key(&block_id) {
            step.outputs
                .push(PeerOutput::SubmitHeaderMeta { block_id, message });
        }
    }

    /// Takes each metadata piece once per connection. The session checks it
    /// against the admitted manifest, because this machine never hashes.
    fn handle_recv_hints(&mut self, now: Instant, hints: RecvHints, step: &mut PeerStep) {
        let RecvHints {
            block_id, piece, ..
        } = hints;
        if let Some(retired) = self.retired.get_mut(&block_id) {
            match retired.pieces_remaining.checked_sub(1) {
                Some(remaining) => retired.pieces_remaining = remaining,
                None => self.close_protocol(
                    BPV1_DATA_KIND,
                    Bpv1CloseRow::Row15RetiredCounterExhausted,
                    step,
                ),
            }
            return;
        }
        let Some(block) = self.blocks.get_mut(&block_id) else {
            self.recv_unadmitted(now, EarlyDataKind::Hints(hints), step);
            return;
        };
        if piece >= block.hints_received.len() {
            self.close_protocol(BPV1_DATA_KIND, Bpv1CloseRow::Row4BadMetaOrCommitment, step);
            return;
        }
        if !block.hints_received.set(piece) {
            self.close_protocol(BPV1_DATA_KIND, Bpv1CloseRow::Row5DuplicateHeaderMeta, step);
            return;
        }
        if block.hints_sent.get(piece) {
            step.outputs
                .push(PeerOutput::CancelQueuedHints { block_id, piece });
        }
        step.outputs.push(PeerOutput::VerifyHints(hints));
    }

    fn handle_recv_part_prefix(
        &mut self,
        now: Instant,
        prefix: RecvPartPrefix,
        is_replay: bool,
        step: &mut PeerStep,
    ) {
        let block_id = prefix.block_id;
        let index = prefix.index;
        // 1. Retired block -> spend retired part counter without allocating/verifying (bpv1-21).
        if let Some(retired) = self.retired.get_mut(&block_id) {
            if !retired.late.spend_part() {
                self.close_protocol(
                    BPV1_DATA_KIND,
                    Bpv1CloseRow::Row15RetiredCounterExhausted,
                    step,
                );
            } else {
                step.events.push(PeerEvent::PartDropped {
                    block_id,
                    index,
                    reason: DropReason::RetiredLate,
                });
            }
            return;
        }

        // 2. Unadmitted block -> hold, drop, or close 21 (bpv1-14).
        let Some(block) = self.blocks.get(&block_id) else {
            if prefix.form != PartForm::Proven {
                // Only a `Want` for an admitted block asks for it.
                self.close_protocol(
                    BPV1_DATA_KIND,
                    Bpv1CloseRow::Row21DataBeforeHeaderMeta,
                    step,
                );
                return;
            }
            self.recv_unadmitted(now, EarlyDataKind::Part(prefix), step);
            return;
        };

        // 3. Range and exact-length check -> close 13 (bpv1-66). The frame
        //    length fixes the payload length before any payload byte is read.
        let Some((stripe, slot)) = block.coding.split_index(index) else {
            self.close_protocol(BPV1_DATA_KIND, Bpv1CloseRow::Row13BadPartIndexOrProof, step);
            return;
        };
        if prefix.form == PartForm::Slices {
            self.recv_slices(now, prefix, (stripe, slot), step);
            return;
        }
        let expected = match prefix.form {
            PartForm::Proven => part_payload_len(&block.coding, index),
            _ => bare_part_payload_len(&block.coding, index),
        };
        if expected != Some(prefix.payload.len()) {
            self.close_protocol(BPV1_DATA_KIND, Bpv1CloseRow::Row13BadPartIndexOrProof, step);
            return;
        }

        // 4. Receive-once check -> close 14 (bpv1-18).
        if block.recv_record.get(index as usize) {
            self.close_protocol(
                BPV1_DATA_KIND,
                Bpv1CloseRow::Row14UnwantedOrDuplicatePart,
                step,
            );
            return;
        }

        // 5. Attribution: a push slot first (bpv1-69), a seed when the
        //    proposer opened it (bpv1-16), then live Want (bpv1-13).
        // Widening u32 to usize is lossless on supported targets.
        let flagged = block.peer_flagged.get(index as usize);
        // A part whose flag the early record dropped opens its push slot on
        // arrival (bpv1-60). No `Want` names such a stripe, so the part
        // cannot be a `Want`'s.
        let lost_push = !flagged && block.lost_push_open(stripe, self.remote_node);
        let mut check = PartCheck::Proof;
        let auth = if prefix.form == PartForm::Payload {
            // Only a `Want` that holds the tree asks for a part without proof.
            let want = self
                .wants_out
                .iter()
                .find(|(_, w)| w.owes(&block_id, stripe, slot));
            check = want.map_or(PartCheck::Proof, |(_, w)| w.check.clone());
            want.filter(|_| check.form() == PartForm::Payload)
                .map(|(&want_id, _)| PartAuth::Want(want_id))
        } else if flagged || lost_push {
            Some(if self.remote_node == block.proposer_node {
                PartAuth::Seed
            } else {
                PartAuth::Push
            })
        } else {
            self.wants_out
                .iter()
                .find(|(_, w)| {
                    w.check.form() != PartForm::Slices && w.owes(&block_id, stripe, slot)
                })
                .map(|(&want_id, _)| PartAuth::Want(want_id))
        };

        let Some(auth) = auth else {
            if is_replay {
                // Early replay whose authorization disappeared returns Drop, never close.
                step.events.push(PeerEvent::PartDropped {
                    block_id,
                    index,
                    reason: DropReason::Unwanted,
                });
            } else {
                self.close_protocol(
                    BPV1_DATA_KIND,
                    Bpv1CloseRow::Row14UnwantedOrDuplicatePart,
                    step,
                );
            }
            return;
        };

        // Record receipt & update Want attribution.
        let block = self.blocks.get_mut(&block_id).expect("block checked above");
        block.recv_record.set(index as usize);
        if lost_push {
            block.peer_flagged.set(index as usize);
        }
        // The peer sent a part this node pushes to it: skip the write if it
        // is still queued (03 §5.4).
        if block.local_flagged.get(index as usize) {
            step.outputs
                .push(PeerOutput::CancelQueuedPush { block_id, index });
        }
        let after_stop =
            block.local_block_done_sent || block.local_stripe_done_sent.get(stripe as usize);

        if let PartAuth::Want(want_id) = auth {
            if let Some(want) = self.wants_out.get_mut(&want_id) {
                want.received.set(slot);
                let first = want.arrived.map_or(now, |(first, _)| first);
                want.arrived = Some((first, now));
                // Widening usize to u64 is lossless on supported targets.
                want.arrived_bytes = want
                    .arrived_bytes
                    .saturating_add(prefix.payload.len() as u64);
            }
            // A part delivered under a live `Want` counts as progress for
            // liveness (bpv1-58); a pushed part does not.
            if !self.wants_out.is_empty() {
                self.last_progress = Some(now);
            }
        }

        step.events.push(PeerEvent::PartPrefix {
            block_id,
            index,
            auth,
        });

        // bpv1-20: authorized part arriving after our StripeDone/BlockDone is
        // dropped as surplus without verify work and never closes.
        if after_stop {
            step.events.push(PeerEvent::PartDropped {
                block_id,
                index,
                reason: DropReason::AfterStop,
            });
            return;
        }

        self.verify_part(block_id, index, auth, prefix.payload, check, step);
    }

    /// Hands a part that a live `Want` or push slot covers to its check.
    fn verify_part(
        &mut self,
        block_id: block::Hash,
        index: u32,
        auth: PartAuth,
        payload: Vec<u8>,
        check: PartCheck,
        step: &mut PeerStep,
    ) {
        let attempt = self.next_attempt;
        self.next_attempt = self.next_attempt.wrapping_add(1);
        let token = PartToken {
            session_gen: self.session_gen,
            block_id,
            index,
            attempt,
        };
        self.inflight_verify.insert(
            attempt,
            InflightVerify {
                block_id,
                index,
                auth,
            },
        );
        step.outputs.push(PeerOutput::VerifyPart {
            token,
            payload,
            check,
        });
    }

    /// Takes the slices of one part. They count as this peer's one answer for
    /// the slot, apart from the whole part, which it may still send.
    fn recv_slices(
        &mut self,
        now: Instant,
        prefix: RecvPartPrefix,
        (stripe, slot): (u32, u32),
        step: &mut PeerStep,
    ) {
        let RecvPartPrefix {
            block_id,
            index,
            payload,
            ..
        } = prefix;
        let want_id = payload
            .first_chunk()
            .map_or(0, |id: &[u8; 4]| u32::from_le_bytes(*id));
        let part_bytes = self.part_bytes_of(&block_id);
        let want = self.wants_out.get_mut(&want_id);
        let Some((want, ask)) = want
            .filter(|want| want.owes(&block_id, stripe, slot))
            .and_then(|want| match &want.check {
                PartCheck::Slices(ask) => Some(Arc::clone(ask)).map(|ask| (want, ask)),
                _ => None,
            })
        else {
            self.close_protocol(
                BPV1_DATA_KIND,
                Bpv1CloseRow::Row14UnwantedOrDuplicatePart,
                step,
            );
            return;
        };
        // Both ends know the length of every transaction, so an honest answer
        // has exactly the bytes that its mask names.
        if !ask.accepts(index, payload.get(SLICES_HEAD_BYTES..).unwrap_or_default()) {
            self.close_protocol(BPV1_DATA_KIND, Bpv1CloseRow::Row13BadPartIndexOrProof, step);
            return;
        }
        want.received.set(slot);
        want.slice_bytes = want.slice_bytes.saturating_sub(ask.bytes(index));
        let freed = shares(ask.bytes(index), part_bytes);
        want.slice_shares = want.slice_shares.saturating_sub(freed);
        let first = want.arrived.map_or(now, |(first, _)| first);
        want.arrived = Some((first, now));
        // Widening usize to u64 is lossless on supported targets.
        want.arrived_bytes = want.arrived_bytes.saturating_add(payload.len() as u64);
        self.last_progress = Some(now);
        if let Some(block) = self.blocks.get_mut(&block_id) {
            // The part's stripe is one of the block's.
            block.slices_got[stripe as usize].set(slot);
        }
        let auth = PartAuth::Want(want_id);
        step.events.push(PeerEvent::PartPrefix {
            block_id,
            index,
            auth,
        });
        let block = self.blocks.get(&block_id);
        // bpv1-20: a late answer is surplus.
        if block.is_none_or(|block| {
            block.local_block_done_sent || block.local_stripe_done_sent.get(stripe as usize)
        }) {
            step.events.push(PeerEvent::PartDropped {
                block_id,
                index,
                reason: DropReason::AfterStop,
            });
            return;
        }
        self.verify_part(block_id, index, auth, payload, PartCheck::Slices(ask), step);
    }

    /// Removes `token`'s in-flight verification if `token` is from this
    /// session and names the part that verification started for.
    fn take_inflight(&mut self, token: &PartToken) -> Option<InflightVerify> {
        if token.session_gen != self.session_gen {
            return None;
        }
        self.inflight_verify
            .remove(&token.attempt)
            .filter(|inflight| inflight.block_id == token.block_id && inflight.index == token.index)
    }

    fn handle_part_verified(&mut self, token: PartToken, part: VerifiedPart, step: &mut PeerStep) {
        let Some(inflight) = self.take_inflight(&token) else {
            return;
        };
        if part.index() != token.index || !self.blocks.contains_key(&token.block_id) {
            return;
        }
        step.outputs.push(PeerOutput::InsertPart {
            block_id: token.block_id,
            part,
            session_gen: token.session_gen,
            auth: inflight.auth,
        });
    }

    fn handle_part_failed(&mut self, token: PartToken, step: &mut PeerStep) {
        // A stale failure after retirement is a no-op (`bpv1-63`).
        if self.take_inflight(&token).is_none() || !self.blocks.contains_key(&token.block_id) {
            return;
        }
        // bpv1-12 / bpv1-22 / close-13: invalid proof closes only this sender.
        self.close_protocol(BPV1_DATA_KIND, Bpv1CloseRow::Row13BadPartIndexOrProof, step);
    }

    /// The slices of a part did not make it. The table decides who sends the
    /// rest, or the whole part.
    fn handle_part_unjoined(
        &mut self,
        token: PartToken,
        fragment: Option<Fragment>,
        step: &mut PeerStep,
    ) {
        if self.take_inflight(&token).is_some() && self.blocks.contains_key(&token.block_id) {
            step.outputs.push(PeerOutput::PartUnjoined {
                block_id: token.block_id,
                index: token.index,
                fragment,
            });
        }
    }

    fn handle_part_refused(&mut self, token: PartToken, reason: DropReason, step: &mut PeerStep) {
        if self.take_inflight(&token).is_some() {
            step.events.push(PeerEvent::PartDropped {
                block_id: token.block_id,
                index: token.index,
                reason,
            });
        }
    }

    #[cfg(test)]
    pub(super) fn flush_compact_batch(&mut self, block_id: block::Hash) -> PeerStep {
        let mut step = PeerStep::default();
        self.flush_block_have(block_id, &mut step);
        step
    }

    fn mark_ready(&mut self, block_id: block::Hash, indices: &[u32]) {
        if let Some(ready) = self
            .blocks
            .get_mut(&block_id)
            .and_then(|b| b.local_ready.as_mut())
        {
            for &i in indices {
                // A wire index fits usize on supported targets.
                ready.set(i as usize);
            }
        }
    }

    fn handle_ready(
        &mut self,
        now: Instant,
        block_id: block::Hash,
        indices: &[u32],
        step: &mut PeerStep,
    ) {
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return;
        };
        // bpv1-9 / decision-20: the proposer never announces its own block.
        if block.as_proposer {
            return;
        }
        // decision-32: the proposer hears of every part this node verifies,
        // except the parts it sent here, outside decision-26's pacing. The
        // indices batch like any other `Have` (`HAVE_FLUSH_COUNT`,
        // `HAVE_FLUSH_INTERVAL`). The proposer holds every part, so it never
        // asks for one, and its `BlockDone` drops nothing.
        let to_proposer = self.remote_node == block.proposer_node;
        if block.push_ended() && !to_proposer {
            return;
        }

        for &index in indices {
            if !block.may_announce(index, to_proposer) {
                continue;
            }
            if let Err(position) = block.pending_have.binary_search(&index) {
                block.pending_have.insert(position, index);
                block.pending_have_since.get_or_insert(now);
            }
        }

        // bpv1-73: outside the initial group, the batch waits for the deadline.
        match block.have_held_until {
            Some(until) if now >= until => self.release_held_haves(now, block_id, step),
            None if block.pending_have.len() >= HAVE_FLUSH_COUNT => {
                self.flush_block_have(block_id, step)
            }
            _ => {}
        }
    }

    /// At the advertisement deadline, sends the held `HeaderMeta`, then the
    /// held indices that the skip rules still allow in one batch (decision-26,
    /// bpv1-73).
    fn release_held_haves(&mut self, now: Instant, block_id: block::Hash, step: &mut PeerStep) {
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return;
        };
        block.have_held_until = None;
        // A peer that sent `NoPush` holds the metadata. It crosses only ahead
        // of an answer to a `Want`.
        if !block.push_ended() {
            block.send_held_meta(step);
        }
        block.send_held_hints(now, block_id, self.remote_node, step);
        let held_count = block.pending_have.len();
        if held_count == 0 {
            return;
        }
        let before = block.local_have_sent.count_ones();
        self.flush_block_have(block_id, step);
        let Some(block) = self.blocks.get(&block_id) else {
            return;
        };
        // The flush announced only held indices, so the rest were skipped.
        // Widening u32 to usize is lossless on supported targets.
        let sent = (block.local_have_sent.count_ones() - before) as usize;
        if sent < held_count {
            step.events.push(PeerEvent::HaveSkippedAtDeadline {
                block_id,
                count: held_count - sent,
            });
        }
    }

    /// Pushes this node's verified pushed seeds `indices` to the peer
    /// (decision-24, bpv1-71). One flagged `Have` output per
    /// `W2_MAX_HAVE_INDICES` goes first, then each of its parts. The session
    /// writes each part behind its own one-index flagged `Have` (bpv1-72).
    /// The proposer, a peer that
    /// announced or sent a part, and a peer that finished its stripe or the
    /// block get nothing. The flagged `Have` is the only `Have` for those
    /// indices on this connection.
    fn push_seeds(&mut self, block_id: block::Hash, indices: Vec<u32>, step: &mut PeerStep) {
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return;
        };
        if block.push_ended() || self.remote_node == block.proposer_node {
            return;
        }
        let bound = if block.as_proposer {
            block.coding.n
        } else {
            block.relay_bound()
        };
        let mut flagged: Vec<u32> = Vec::new();
        for index in indices {
            // The proposer sends seeds of its own. It pushes only what the peer
            // demanded. Widening u32 to usize is lossless on supported targets.
            if block.as_proposer && !block.interest_heard.get(index as usize)
                || !block.peer_may_want(index, true)
                || block.send_mark.get(index as usize)
                || block.stripe_count(&block.local_flagged, index / block.coding.n) >= bound
            {
                continue;
            }
            block.mark_flagged(index);
            flagged.push(index);
        }
        if flagged.is_empty() {
            return;
        }
        block.send_held_meta(step);
        // The flagged `Have` is the only `Have` for these indices (bpv1-72).
        block
            .pending_have
            .retain(|&i| !block.local_flagged.get(i as usize));
        flagged.sort_unstable();
        // A `Have` lists at most `W2_MAX_HAVE_INDICES`. The session writes
        // each part behind its own one-index flagged `Have`, so the chunks
        // only bound each output's index list.
        for chunk in flagged.chunks(W2_MAX_HAVE_INDICES) {
            step.outputs.push(send_have(
                block_id,
                &block.coding,
                HaveFlags::Push,
                chunk.to_vec(),
            ));
            for &index in chunk {
                step.outputs.push(PeerOutput::PushPart { block_id, index });
            }
        }
    }

    fn flush_block_have(&mut self, block_id: block::Hash, step: &mut PeerStep) {
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return;
        };
        if block.pending_have.is_empty() {
            return;
        }
        let mut batch = std::mem::take(&mut block.pending_have);
        block.pending_have_since = None;

        // Rerun the skip rules of `handle_ready`: the peer may have announced,
        // sent, or finished meanwhile (bpv1-73).
        let to_proposer = self.remote_node == block.proposer_node;
        batch.retain(|&idx| block.may_announce(idx, to_proposer));
        for &idx in &batch {
            block.local_have_sent.set(idx as usize);
        }
        let delayed = block.have_delayed;
        for chunk in batch.chunks(W2_MAX_HAVE_INDICES) {
            if !chunk.is_empty() {
                step.events.push(if to_proposer {
                    PeerEvent::HaveSentToProposer {
                        block_id,
                        count: chunk.len(),
                    }
                } else {
                    PeerEvent::HaveSent {
                        block_id,
                        count: chunk.len(),
                        delayed,
                    }
                });
                step.outputs.push(send_have(
                    block_id,
                    &block.coding,
                    HaveFlags::Plain,
                    chunk.to_vec(),
                ));
            }
        }
    }

    fn handle_recv_have(&mut self, now: Instant, have: RecvHave, step: &mut PeerStep) {
        let block_id = have.block_id;
        if let Some(retired) = self.retired.get_mut(&block_id) {
            if !retired.late.spend_have(have.indices.len()) {
                self.close_protocol(
                    BPV1_DATA_KIND,
                    Bpv1CloseRow::Row15RetiredCounterExhausted,
                    step,
                );
            }
            return;
        }

        let Some(block) = self.blocks.get_mut(&block_id) else {
            self.recv_unadmitted(now, EarlyDataKind::Have(have), step);
            return;
        };
        let indices = have.indices;

        let total = block.coding.total_parts().unwrap_or(0);
        // Validate the form and every index before mutating peer_have
        // (bpv1-25, close-16). A bitmap sized for another geometry, or a
        // padding bit, which names an index at or past `total`, closes. The
        // decoder already rejected indices that are not strictly increasing.
        if !have.form.fits(total)
            || indices
                .iter()
                .any(|&idx| idx >= total || block.peer_have.get(idx as usize))
        {
            self.close_protocol(BPV1_DATA_KIND, Bpv1CloseRow::Row16BadHaveIndex, step);
            return;
        }
        // bpv1-69 / close-20: per stripe, a peer flags at most its push
        // bound, and only the proposer flags relay, on at most `n − k`.
        let flags = have.flags;
        if flags.push() {
            let from_proposer = self.remote_node == block.proposer_node;
            let push_bound = block.push_bound(self.remote_node);
            let relay_bound = block.relay_bound();
            // Each accepted flag and lost-flag replacement already met its
            // stripe's bound. A single new index can change only one stripe.
            let stripes = match indices.as_slice() {
                [index] if block.fast_flags => {
                    // The range check above establishes a valid stripe.
                    let stripe = *index / block.coding.n;
                    stripe..stripe + 1
                }
                _ => 0..block.coding.stripes,
            };
            let over = stripes.into_iter().any(|stripe| {
                let added = indices
                    .iter()
                    .filter(|&&idx| block.coding.split_index(idx).map(|(s, _)| s) == Some(stripe))
                    .count();
                // A `Have` lists at most 4,096 indices, so the count fits u32.
                let added = added as u32;
                block.stripe_count(&block.peer_flagged, stripe) + added > push_bound
                    || (flags.relay()
                        && block.stripe_count(&block.peer_relayed, stripe) + added > relay_bound)
            });
            if over || (flags.relay() && !from_proposer) {
                self.close_protocol(BPV1_DATA_KIND, Bpv1CloseRow::Row20BadPushFlags, step);
                return;
            }
        }
        for &idx in &indices {
            block.peer_have.set(idx as usize);
            if flags.push() {
                block.peer_flagged.set(idx as usize);
            }
            if flags.relay() {
                block.peer_relayed.set(idx as usize);
            }
            // The peer holds a part this node pushes to it: skip the write
            // if it is still queued (03 §5.4).
            if block.local_flagged.get(idx as usize) {
                step.outputs.push(PeerOutput::CancelQueuedPush {
                    block_id,
                    index: idx,
                });
            }
        }
        if indices.is_empty() {
            return;
        }
        if flags.push() {
            step.events.push(PeerEvent::PushFlagged {
                block_id,
                count: indices.len(),
            });
            step.outputs.push(PeerOutput::PushFlagged {
                block_id,
                indices,
                relay: flags.relay(),
            });
        } else if block.as_proposer {
            step.events
                .push(PeerEvent::ProposerHeardHave { block_id, indices });
        } else {
            step.outputs.push(PeerOutput::PeerHas { block_id, indices });
        }
    }

    /// Keep the wire record intact. Only filter the planner's copy after
    /// the session has processed validation and cancellation.
    pub(super) fn prepare_offer(&self, id: &block::Hash, indices: &mut Vec<u32>) {
        let Some(block) = self.blocks.get(id) else {
            return;
        };
        if let Some(ready) = &block.local_ready {
            // The wire index and its stripe fit usize on supported targets.
            indices.retain(|&i| {
                !ready.get(i as usize)
                    && !block
                        .local_stripe_done_sent
                        .get((i / block.coding.n) as usize)
            });
        }
    }

    fn handle_pull_granted(&mut self, now: Instant, grant: PullGranted, step: &mut PeerStep) {
        // A peer sends the slices of a part once, and then only the whole part.
        // The rest of the grant still comes as slices.
        let got = self.blocks.get(&grant.block_id);
        let got = got.and_then(|block| block.slices_got.get(grant.stripe as usize));
        if let (PartCheck::Slices(_), Some(got)) = (&grant.check, got) {
            let [mut fresh, mut again] = [WantBitmap::EMPTY; 2];
            for slot in grant.requested.iter() {
                if got.contains(slot) {
                    again.set(slot);
                } else {
                    fresh.set(slot);
                }
            }
            if !again.is_empty() {
                let check = PartCheck::Proof;
                let whole = PullGranted {
                    requested: again,
                    check,
                    ..grant.clone()
                };
                self.handle_pull_granted(now, whole, step);
                if fresh.is_empty() {
                    return;
                }
                let fresh = PullGranted {
                    requested: fresh,
                    ..grant
                };
                return self.handle_pull_granted(now, fresh, step);
            }
        }
        let PullGranted {
            block_id,
            stripe,
            requested,
            arrival,
            check,
        } = grant;
        let reject_with = |step: &mut PeerStep, reason: ReleaseReason| {
            let slots: Vec<u32> = requested.iter().collect();
            if !slots.is_empty() {
                step.outputs.push(PeerOutput::ReleaseClaims {
                    block_id,
                    stripe,
                    slots,
                    reason,
                });
            }
        };
        let reject = |step: &mut PeerStep| reject_with(step, ReleaseReason::Refused);
        if self.is_parked(now) || requested.is_empty() {
            reject(step);
            return;
        }
        // `PULL_WINDOW` bounds the parts outstanding from this peer. What slices
        // take of it shows below.
        let whole_cost = u32::from(requested.count()) * PART_SHARES;
        let sliced = matches!(check, PartCheck::Slices(_));
        if (!sliced && whole_cost > self.remaining_shares())
            || self.wants_out.len() >= MAX_WANTS_INFLIGHT as usize
        {
            reject(step);
            return;
        }
        let Some(block) = self.blocks.get(&block_id) else {
            reject(step);
            return;
        };
        if stripe >= block.coding.stripes || !requested.all_below(block.coding.n) {
            reject(step);
            return;
        }
        if block.local_block_done_sent || block.local_stripe_done_sent.get(stripe as usize) {
            reject(step);
            return;
        }
        // bpv1-69: never ask the peer for a part it is pushing, or for a
        // stripe where a push whose flag the early record dropped may still
        // come (bpv1-60). A failed grant marks the peer tried for those slots.
        let pushing = block.lost_push_open(stripe, self.remote_node)
            || requested.iter().any(|slot| {
                block.coding.wire_index(stripe, slot).is_some_and(|index| {
                    block.peer_flagged.get(index as usize) && !block.recv_record.get(index as usize)
                })
            });
        if pushing {
            reject_with(step, ReleaseReason::Failed);
            return;
        }
        let part_bytes = u64::from(block.coding.part_bytes);
        // An older peer sends proofs.
        let check = match check {
            _ if !self.config.split => PartCheck::Proof,
            check => check,
        };
        let slices = match &check {
            PartCheck::Slices(ask) => ask.masks(stripe, &requested).map(|masks| {
                let indices = requested
                    .iter()
                    .filter_map(|slot| block.coding.wire_index(stripe, slot));
                let sizes = indices.map(|index| ask.bytes(index));
                let (bytes, cost) = sizes.fold((0, 0), |(bytes, cost), size| {
                    (bytes + size, cost + shares(size, part_bytes))
                });
                (masks, bytes, cost)
            }),
            _ => None,
        };
        // The planner counts the same shares.
        let cost = slices.as_ref().map_or(whole_cost, |(.., cost)| *cost);
        if cost > self.remaining_shares() {
            reject(step);
            return;
        }
        // bpv1-28: live Wants on one connection must have disjoint requested sets per (block, stripe).
        // A part whose slices failed comes whole before that request ends.
        if self.has_overlapping_want_out(&block_id, stripe, &requested, check.form()) {
            // The peer already owes an overlapping slot on a live `Want`.
            reject_with(step, ReleaseReason::Failed);
            return;
        }

        let want_id = self.alloc_want_id();
        let parts = requested.count();
        let slice_bytes = slices.as_ref().map(|(_, bytes, _)| *bytes);
        let expected_bytes =
            slice_bytes.unwrap_or_else(|| u64::from(parts).saturating_mul(part_bytes));
        let total_outstanding = self.outstanding_bytes().saturating_add(expected_bytes);

        // decision-3: deadline = 8s + outstanding bytes / 100 KB/s.
        let transfer_ms = total_outstanding
            .saturating_mul(1000)
            .div_ceil(REQUEST_MIN_RATE_BPS);
        let deadline_dur = REQUEST_BASE_TIMEOUT.saturating_add(Duration::from_millis(transfer_ms));
        let deadline_at = now + deadline_dur;

        // decision-12: late = SLOW_X * estimated_time (clamped below by 1 ms),
        // at least one RTT plus [`PULL_LATE_GRACE`].
        let est_dur = arrival
            .at
            .saturating_duration_since(now)
            .max(Duration::from_millis(1));
        let late = est_dur
            .saturating_mul(SLOW_X)
            .max(arrival.rtt + PULL_LATE_GRACE);
        let late_at = now + late;

        if self.wants_out.is_empty() {
            self.last_progress = Some(now);
        }

        if let Some(block) = self.blocks.get_mut(&block_id) {
            block.send_held_meta(step);
        }
        let form = check.form();
        // bpv1-27: create reservation BEFORE emitting the Want control write.
        self.wants_out.insert(
            want_id,
            OutgoingWant {
                block_id,
                stripe,
                requested,
                check,
                slice_bytes: slice_bytes.unwrap_or(0),
                slice_shares: if slice_bytes.is_some() { cost } else { 0 },
                received: WantBitmap::EMPTY,
                sent_at: now,
                arrived: None,
                arrived_bytes: 0,
                late_at,
                deadline_at,
                late_fired: false,
                deadline_fired: false,
            },
        );

        let message = match slices {
            Some((masks, ..)) => Bpv1Message::WantSlices {
                want_id,
                block_id,
                stripe,
                requested,
                masks,
            },
            None => Bpv1Message::Want {
                want_id,
                block_id,
                stripe,
                requested,
                form,
            },
        };
        step.outputs
            .push(PeerOutput::SendControl(Box::new(message)));
    }

    /// Queues the proposer's `seeds` of its own block to the peer
    /// (decision-19, decision-24). The relay seeds go first: one flagged
    /// `Have` output with push and relay per `W2_MAX_HAVE_INDICES`, then its
    /// parts. The session writes each part behind its own one-index flagged
    /// `Have`. The other seeds follow the same way with push only. A seed the peer
    /// announced, sent, or no longer needs, or one already flagged or
    /// announced on this connection, is skipped, so no index is announced
    /// twice (bpv1-25).
    ///
    /// Seeds with a `hold` wait for it first. See [`Self::release_held_seeds`].
    fn handle_seeds(&mut self, now: Instant, seeds: Seeds, step: &mut PeerStep) {
        let Seeds {
            block_id,
            seeds,
            copies,
            hold,
        } = seeds;
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return;
        };
        // bpv1-9: only the proposer seeds.
        if block.push_ended() || !block.as_proposer {
            return;
        }
        if !hold.is_zero() {
            block.held_seeds = VecDeque::from([SeedBatch {
                until: now + hold,
                seeds,
                copies,
            }]);
            return;
        }
        if copies.is_empty() {
            if let Some(lane) = crossing_lane(block, self.remote_node, now, &seeds) {
                let fast = super::compact::private_switch("WAVE_PROPOSER_PACE")
                    && super::compact::private_switch("WAVE_CROSS_FAST");
                block.held_seeds = crossing_batches(now, lane, seeds, fast);
                self.release_held_seeds(now, step);
                return;
            }
        }
        self.send_seeds(block_id, seeds, copies, step);
    }

    /// Sends the seeds whose hold ended by `now`, as far as the peer may still
    /// want them.
    fn release_held_seeds(&mut self, now: Instant, step: &mut PeerStep) {
        let mut due = Vec::new();
        for (&block_id, block) in &mut self.blocks {
            while block.held_seeds.front().is_some_and(|b| b.until <= now) {
                let batch = block
                    .held_seeds
                    .pop_front()
                    .expect("checked the first batch");
                due.push((block_id, batch));
            }
        }
        for (block_id, batch) in due {
            let held = batch.seeds.len();
            let sent = self.send_seeds(block_id, batch.seeds, batch.copies, step);
            step.events.push(PeerEvent::HeldSeedsEnded {
                block_id,
                sent,
                dropped: held.saturating_sub(sent),
            });
        }
    }

    /// Queues `seeds` and `copies`. Returns how many seeds the peer may still
    /// want.
    fn send_seeds(
        &mut self,
        block_id: block::Hash,
        seeds: Vec<Seed>,
        copies: Vec<VerifiedPart>,
        step: &mut PeerStep,
    ) -> usize {
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return 0;
        };
        let preserve_order = super::proposer::cold_mesh(&block.coding)
            && super::compact::private_switch("WAVE_STRIPE_ORDER");
        let mut sent = 0usize;
        if preserve_order {
            let mut runs: Vec<(HaveFlags, Vec<VerifiedPart>)> = Vec::new();
            for seed in seeds {
                let index = seed.part.index();
                // bpv1-17 / bpv1-25: each index is flagged and sent once.
                // Widening u32 to usize is lossless on supported targets.
                if !block.peer_may_want(index, false) || block.send_mark.get(index as usize) {
                    continue;
                }
                block.mark_flagged(index);
                sent += 1;
                let flags = if seed.relay {
                    HaveFlags::Relay
                } else {
                    HaveFlags::Push
                };
                if let Some((last_flags, parts)) = runs.last_mut() {
                    if *last_flags == flags && parts.len() < W2_MAX_HAVE_INDICES {
                        parts.push(seed.part);
                        continue;
                    }
                }
                runs.push((flags, vec![seed.part]));
            }
            for (flags, parts) in runs {
                let mut indices: Vec<u32> = parts.iter().map(VerifiedPart::index).collect();
                indices.sort_unstable();
                step.outputs
                    .push(send_have(block_id, &block.coding, flags, indices));
                for part in parts {
                    step.outputs
                        .push(PeerOutput::SendSeedPart { block_id, part });
                }
            }
        } else {
            let mut relay: Vec<VerifiedPart> = Vec::new();
            let mut other: Vec<VerifiedPart> = Vec::new();
            for seed in seeds {
                let index = seed.part.index();
                // bpv1-17 / bpv1-25: each index is flagged and sent once.
                // Widening u32 to usize is lossless on supported targets.
                if !block.peer_may_want(index, false) || block.send_mark.get(index as usize) {
                    continue;
                }
                block.mark_flagged(index);
                if seed.relay {
                    relay.push(seed.part);
                } else {
                    other.push(seed.part);
                }
            }
            sent = relay.len().saturating_add(other.len());
            for (flags, parts) in [(HaveFlags::Relay, relay), (HaveFlags::Push, other)] {
                for chunk in parts.chunks(W2_MAX_HAVE_INDICES) {
                    let mut indices: Vec<u32> = chunk.iter().map(VerifiedPart::index).collect();
                    indices.sort_unstable();
                    step.outputs
                        .push(send_have(block_id, &block.coding, flags, indices));
                    for part in chunk {
                        step.outputs.push(PeerOutput::SendSeedPart {
                            block_id,
                            part: part.clone(),
                        });
                    }
                }
            }
        }
        block.copies.extend(copies);
        sent
    }

    /// Whether direct copies wait for an idle data writer
    /// ([`PeerInput::DataIdle`]).
    pub fn has_copies(&self) -> bool {
        self.blocks.values().any(|block| !block.copies.is_empty())
    }

    /// Releases up to [`COPY_BATCH`] direct copies of one block behind one
    /// push-flagged `Have`. A copy the peer no longer needs drops here: it
    /// announced, sent, or was sent the part, finished its stripe or the
    /// block, or holds or was sent `k` parts of the stripe (decision-19).
    fn handle_data_idle(&mut self, step: &mut PeerStep) {
        let Some((&block_id, block)) = self
            .blocks
            .iter_mut()
            .filter(|(_, block)| !block.copies.is_empty())
            .min_by_key(|(block_id, _)| block_id.0)
        else {
            return;
        };
        let mut batch: Vec<VerifiedPart> = Vec::new();
        while batch.len() < COPY_BATCH {
            let Some(part) = block.copies.pop_front() else {
                break;
            };
            let index = part.index();
            // Widening u32 to usize is lossless on supported targets.
            if block.push_ended()
                || !block.peer_may_want(index, true)
                || block.send_mark.get(index as usize)
            {
                continue;
            }
            block.mark_flagged(index);
            batch.push(part);
        }
        if batch.is_empty() {
            return;
        }
        let mut indices: Vec<u32> = batch.iter().map(VerifiedPart::index).collect();
        indices.sort_unstable();
        step.events.push(PeerEvent::CopiesQueued {
            block_id,
            count: batch.len(),
            bytes: batch
                .iter()
                // Widening usize to u64 is lossless on supported targets.
                .map(|part| part.wire_payload().len() as u64)
                .sum(),
        });
        step.outputs
            .push(send_have(block_id, &block.coding, HaveFlags::Push, indices));
        for part in batch {
            step.outputs
                .push(PeerOutput::SendSeedPart { block_id, part });
        }
    }

    fn handle_recv_want(&mut self, want: RecvWant, step: &mut PeerStep) {
        let RecvWant {
            want_id,
            block_id,
            stripe,
            requested,
            form,
            masks,
        } = want;
        // The decoder already rejected a zero `want_id` and an empty bitmap.
        // bpv1-28 / close-9: reused live want_id. A `Want` whose end this
        // node has not yet written is still live at the peer.
        if self.live_wants_in_iter().any(|(id, _)| id == want_id) {
            self.close_protocol(
                BPV1_CONTROL_KIND,
                Bpv1CloseRow::Row9WantReservationViolation,
                step,
            );
            return;
        }
        // bpv1-49 / close-9: close only above 2 × MAX_WANTS_INFLIGHT. An
        // unwritten `WantEnd` still holds its `Want`'s place, so a peer that
        // stops reading data cannot grow this node's data queue.
        let hard_limit = MAX_WANTS_INFLIGHT.saturating_mul(2) as usize;
        if self.wants_in.len() + self.unwritten_ends.len() >= hard_limit {
            self.close_protocol(
                BPV1_CONTROL_KIND,
                Bpv1CloseRow::Row9WantReservationViolation,
                step,
            );
            return;
        }
        // bpv1-28 / close-9: overlapping live requested set for same (block, stripe).
        // Slices and whole parts answer apart, so each has its own set.
        let overlaps = self.live_wants_in_iter().any(|(_, w)| {
            w.form.names_request() == form.names_request()
                && w.block_id == block_id
                && w.stripe == stripe
                && w.requested.intersects(&requested)
        });
        if overlaps {
            self.close_protocol(
                BPV1_CONTROL_KIND,
                Bpv1CloseRow::Row9WantReservationViolation,
                step,
            );
            return;
        }

        let want = IncomingWant {
            block_id,
            stripe,
            requested,
            form,
        };
        // Reservation messages never enter early record: unknown or retired blocks
        // end immediately with sent = 0 (bpv1-29).
        if self.retired.contains_key(&block_id) {
            self.end_want(want_id, want, 0, WantEndReason::Retired, step);
            return;
        }
        let Some(block) = self.blocks.get_mut(&block_id) else {
            self.end_want(want_id, want, 0, WantEndReason::UnknownBlock, step);
            return;
        };

        // close-8: stripe or requested bit out of range for admitted layout.
        if stripe >= block.coding.stripes || !requested.all_below(block.coding.n) {
            self.close_protocol(BPV1_CONTROL_KIND, Bpv1CloseRow::Row8BadWantRange, step);
            return;
        }

        // If the peer already sent BlockDone/StripeDone, serve 0 parts and
        // end cleanly.
        if block.peer_block_done || block.peer_stripe_done.get(stripe as usize) {
            self.end_want(want_id, want, 0, WantEndReason::Served, step);
            return;
        }

        // Filter requested slots by send-once, never-send-back, and source-before-parity order.
        let mut eligible_slots = Vec::new();
        for slot in requested.iter() {
            let Some(idx) = block.coding.wire_index(stripe, slot) else {
                continue;
            };
            if block.send_mark.get(idx as usize)
                || (form == PartForm::Slices && block.slices_sent[stripe as usize].contains(slot))
                || block.recv_record.get(idx as usize)
                || block.peer_have.get(idx as usize)
            {
                continue;
            }
            eligible_slots.push(slot);
        }

        block.send_held_meta(step);
        self.wants_in.insert(want_id, want);
        step.outputs.push(PeerOutput::ServeWant {
            want_id,
            block_id,
            stripe,
            eligible_slots,
            form,
            requested,
            masks,
        });
    }

    fn handle_serve_part_queued(&mut self, queued: ServePartQueued) {
        let ServePartQueued {
            want_id,
            block_id,
            index,
        } = queued;
        let Some(want) = self.wants_in.get(&want_id) else {
            return;
        };
        if want.block_id != block_id {
            return;
        }
        if let Some(block) = self.blocks.get_mut(&block_id) {
            match block.coding.split_index(index) {
                Some((stripe, slot)) if want.form == PartForm::Slices => {
                    block.slices_sent[stripe as usize].set(slot);
                }
                Some(_) => {
                    block.send_mark.set(index as usize);
                }
                None => {}
            }
        }
    }

    fn handle_serve_done(&mut self, done: ServeDone, step: &mut PeerStep) {
        let ServeDone {
            want_id,
            sent,
            reason,
        } = done;
        let Some(want) = self.wants_in.remove(&want_id) else {
            return;
        };
        let capped_sent = sent.min(want.requested.count());
        self.end_want(want_id, want, capped_sent, reason, step);
    }

    fn handle_recv_want_end(&mut self, now: Instant, end: RecvWantEnd, step: &mut PeerStep) {
        let RecvWantEnd {
            want_id,
            sent,
            reason,
        } = end;
        // bpv1-29 / bpv1-30 / close-18: must match live Want, sent <= popcount, sent >= attributed.
        let Some(want) = self.wants_out.remove(&want_id) else {
            self.close_protocol(BPV1_DATA_KIND, Bpv1CloseRow::Row18BadWantEnd, step);
            return;
        };
        let popcount = want.requested.count();
        let attributed = want.received.count();
        if sent > popcount || sent < attributed {
            self.close_protocol(BPV1_DATA_KIND, Bpv1CloseRow::Row18BadWantEnd, step);
            return;
        }

        if self.wants_out.is_empty() {
            self.last_progress = None;
        } else {
            self.last_progress = Some(now);
        }

        let unreceived_slots = want.unreceived_slots();

        step.events.push(PeerEvent::WantEnded {
            block_id: want.block_id,
            want_id,
            sent,
            attributed,
            reason,
        });
        // decision-21: a `Want` that received parts yields one rate sample,
        // ahead of the re-plan its end triggers.
        if let Some((first_at, last_at)) = want.arrived {
            step.outputs.push(PeerOutput::RateSample(RateSample {
                bytes: want.arrived_bytes,
                sent_at: want.sent_at,
                first_at,
                last_at,
            }));
        }
        step.outputs.push(PeerOutput::WantCompleted {
            want_id,
            block_id: want.block_id,
            stripe: want.stripe,
            reason,
            unreceived_slots,
        });
    }

    fn handle_local_stripe_done(
        &mut self,
        block_id: block::Hash,
        stripe: u32,
        step: &mut PeerStep,
    ) {
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return;
        };
        if stripe >= block.coding.stripes {
            return;
        }
        // bpv1-39: announce StripeDone at most once per (block, stripe) per connection.
        if block.local_stripe_done_sent.set(stripe as usize) {
            step.outputs
                .push(PeerOutput::SendControl(Box::new(Bpv1Message::StripeDone {
                    block_id,
                    stripe,
                })));
        }
    }

    fn handle_local_block_done(&mut self, block_id: block::Hash, step: &mut PeerStep) {
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return;
        };
        // bpv1-39: announce BlockDone at most once per block per connection.
        if !block.local_block_done_sent {
            block.local_block_done_sent = true;
            step.outputs
                .push(PeerOutput::SendControl(Box::new(Bpv1Message::BlockDone {
                    block_id,
                })));
        }
    }

    /// Tells the peer to push nothing more of a block whose transactions the
    /// local pool holds. `BlockDone` says so too, but it promises to serve
    /// every part, so it waits until this node has rebuilt them.
    fn handle_local_no_push(&mut self, block_id: block::Hash, step: &mut PeerStep) {
        let Some(block) = self.blocks.get(&block_id) else {
            return;
        };
        if !block.local_block_done_sent {
            step.outputs
                .push(PeerOutput::SendControl(Box::new(Bpv1Message::NoPush {
                    block_id,
                })));
        }
    }

    /// Sends the table's `interest`. A peer that can't answer an `Ask` declines
    /// it at once.
    fn handle_send_interest(&mut self, interest: Interest, step: &mut PeerStep) {
        if self.config.split && self.blocks.contains_key(&interest.block_id) {
            step.outputs
                .push(PeerOutput::SendControl(Box::new(Bpv1Message::Interest(
                    interest,
                ))));
        } else if let InterestOp::Ask(slots) = interest.op {
            step.outputs.push(PeerOutput::InterestHeard(Interest {
                op: InterestOp::decline(slots),
                ..interest
            }));
        }
    }

    /// Passes the peer's `interest` to the table. An `Ask` for a part that went
    /// either way on this connection is declined here. The peer asks for each
    /// slot once, so a repeated slot gets no answer.
    fn handle_recv_interest(&mut self, interest: Interest, step: &mut PeerStep) {
        let Interest {
            block_id,
            stripe,
            op,
        } = interest;
        let mut decline = |slots: WantBitmap| {
            if !slots.is_empty() {
                let reply = Bpv1Message::Interest(Interest {
                    op: InterestOp::decline(slots),
                    ..interest
                });
                step.outputs.push(PeerOutput::SendControl(Box::new(reply)));
            }
        };
        let Some(block) = self.blocks.get_mut(&block_id) else {
            if let InterestOp::Ask(slots) = op {
                decline(slots);
            }
            return;
        };
        if stripe >= block.coding.stripes || !op.all_below(block.coding.n) {
            self.close_protocol(BPV1_CONTROL_KIND, Bpv1CloseRow::Row8BadWantRange, step);
            return;
        }
        let InterestOp::Ask(slots) = op else {
            step.outputs.push(PeerOutput::InterestHeard(interest));
            return;
        };
        let ended = block.peer_block_done || block.peer_stripe_done.get(stripe as usize);
        let (mut asked, mut declined) = (WantBitmap::EMPTY, WantBitmap::EMPTY);
        for slot in slots.iter() {
            // The range checks above bound the index by the block's parts.
            let index = (stripe * block.coding.n + slot) as usize;
            if !block.interest_heard.set(index) {
                continue;
            }
            let crossed = block.send_mark.get(index)
                || block.recv_record.get(index)
                || block.peer_have.get(index);
            if ended || crossed {
                declined.set(slot);
            } else {
                asked.set(slot);
            }
        }
        decline(declined);
        if !asked.is_empty() {
            step.outputs.push(PeerOutput::InterestHeard(Interest {
                op: InterestOp::Ask(asked),
                ..interest
            }));
        }
    }

    fn handle_recv_stripe_done(&mut self, block_id: block::Hash, stripe: u32, step: &mut PeerStep) {
        if self.retired.contains_key(&block_id) {
            return;
        }
        let Some(block) = self.blocks.get_mut(&block_id) else {
            self.buffer_early_control(block_id, EarlyControlKind::StripeDone(stripe));
            return;
        };
        // close-10: out-of-range stripe or repeat.
        if stripe >= block.coding.stripes || !block.peer_stripe_done.set(stripe as usize) {
            self.close_protocol(BPV1_CONTROL_KIND, Bpv1CloseRow::Row10BadStripeDone, step);
            return;
        }
        // bpv1-38: cancel queued unsent parts of stripe; send marks stay set.
        step.outputs
            .push(PeerOutput::CancelQueuedStripe { block_id, stripe });
    }

    fn handle_recv_block_done(&mut self, block_id: block::Hash, step: &mut PeerStep) {
        if self.retired.contains_key(&block_id) {
            return;
        }
        let Some(block) = self.blocks.get_mut(&block_id) else {
            self.buffer_early_control(block_id, EarlyControlKind::BlockDone);
            return;
        };
        // close-11: repeat BlockDone.
        if block.peer_block_done {
            self.close_protocol(
                BPV1_CONTROL_KIND,
                Bpv1CloseRow::Row11DuplicateBlockDone,
                step,
            );
            return;
        }
        block.peer_block_done = true;
        block.held_meta = None;
        self.end_push(block_id, step);
        step.outputs.push(PeerOutput::PeerBlockDone { block_id });
    }

    /// Stops what this session would send without a `Want`. The peer's `Want`s
    /// still get their parts, because its pool can turn out to be wrong. A
    /// repeat changes nothing.
    fn handle_recv_no_push(&mut self, block_id: block::Hash, step: &mut PeerStep) {
        if self.retired.contains_key(&block_id) {
            return;
        }
        let Some(block) = self.blocks.get_mut(&block_id) else {
            self.buffer_early_control(block_id, EarlyControlKind::NoPush);
            return;
        };
        if block.push_ended() {
            return;
        }
        block.peer_no_push = true;
        self.end_push(block_id, step);
    }

    /// Drops the block's traffic that waits for the peer, once it needs none.
    fn end_push(&mut self, block_id: block::Hash, step: &mut PeerStep) {
        let Some(block) = self.blocks.get_mut(&block_id) else {
            return;
        };
        // A held batch stays, so the deadline counts it as skipped. The
        // proposer's `BlockDone` means it holds every part, which it always
        // does, so its batch stays too (decision-32).
        if block.have_held_until.is_none() && self.remote_node != block.proposer_node {
            block.pending_have.clear();
            block.pending_have_since = None;
        }
        block.copies.clear();
        block.held_hints.clear();
        if !block.held_seeds.is_empty() {
            let dropped = block.held_seeds.drain(..).map(|b| b.seeds.len()).sum();
            step.events.push(PeerEvent::HeldSeedsEnded {
                block_id,
                sent: 0,
                dropped,
            });
        }
        step.outputs.push(PeerOutput::PurgeQueuedBlock {
            block_id,
            include_haves: false,
        });
    }

    fn handle_retire(&mut self, retire: Retire, step: &mut PeerStep) {
        let Retire {
            block_id,
            stripes,
            n,
        } = retire;
        let meta_pending = self.meta_received_pending.remove(&block_id).is_some();
        self.inflight_verify.retain(|_, v| v.block_id != block_id);
        let total = stripes.saturating_mul(n);

        // Replace per-block state with two bounded retired counters (bpv1-21).
        let counters = if let Some(block) = self.blocks.remove(&block_id) {
            let total_parts = block.coding.total_parts().unwrap_or(total);
            // Both counts fit: `MAX_PIECES` bounds the bits.
            let received = block.hints_received.count_ones() as usize;
            RetiredCounters {
                pieces_remaining: block.hints_received.len() - received,
                late: LateAllowance {
                    part_remaining: total_parts.saturating_sub(block.recv_record.count_ones()),
                    have_remaining: total_parts.saturating_sub(block.peer_have.count_ones()),
                },
                meta_received: block.meta_received || meta_pending,
                meta_sent: block.meta_sent,
            }
        } else {
            RetiredCounters {
                pieces_remaining: if self.config.split { MAX_PIECES } else { 0 },
                late: LateAllowance::new(total),
                meta_received: meta_pending,
                meta_sent: false,
            }
        };
        self.retired.insert(block_id, counters);

        // Drop any held early entries for this retired block. Its retired
        // counters bound every later part, so lost flags no longer matter.
        self.drop_early_for_block(block_id);
        self.flags_lost.retain(|b| *b != block_id);

        // Purge queued parts & Haves for this block (bpv1-46).
        step.outputs.push(PeerOutput::PurgeQueuedBlock {
            block_id,
            include_haves: true,
        });

        // End every live incoming Want for this block with `Retired` (bpv1-29, -46).
        let ending_wants: Vec<u32> = self
            .wants_in
            .iter()
            .filter(|(_, w)| w.block_id == block_id)
            .map(|(&id, _)| id)
            .collect();
        for want_id in ending_wants {
            if let Some(want) = self.wants_in.remove(&want_id) {
                self.end_want(want_id, want, 0, WantEndReason::Retired, step);
            }
        }
    }

    fn handle_tick(&mut self, now: Instant, step: &mut PeerStep) {
        // 1. Age out unresolved early entries (bpv1-14, -48).
        let early_age = self.config.early_age;
        let (aged, kept): (VecDeque<_>, _) = std::mem::take(&mut self.early_data)
            .into_iter()
            .partition(|e| now.saturating_duration_since(e.received_at) >= early_age);
        self.early_data = kept;
        self.release_early(aged.iter().map(|e| e.kind.held_bytes()).sum());
        for entry in &aged {
            let block_id = entry.kind.block_id();
            if self.config.split
                && !self.meta_received_pending.contains_key(&block_id)
                && !self.spend_dropped_allowance(&entry.kind)
            {
                self.close_protocol(
                    BPV1_DATA_KIND,
                    Bpv1CloseRow::Row21DataBeforeHeaderMeta,
                    step,
                );
                return;
            }
            self.note_dropped_early(&entry.kind);
            step.events.push(PeerEvent::EarlyAged {
                block_id: entry.kind.block_id(),
                bytes: entry.kind.held_bytes(),
            });
        }

        // 2. Unpark after cooldown expires.
        if let Some(until) = self.parked_until {
            if now >= until {
                self.parked_until = None;
                step.events.push(PeerEvent::Unparked);
                if !self.wants_out.is_empty() {
                    self.last_progress = Some(now);
                }
            }
        }

        // 3. Flush batched Haves that reached `have_flush_interval`.
        let flush_interval = HAVE_FLUSH_INTERVAL;
        let due_haves: Vec<block::Hash> = self
            .blocks
            .iter()
            .filter(|(_, b)| {
                b.have_held_until.is_none()
                    && !b.pending_have.is_empty()
                    && b.pending_have_since
                        .is_some_and(|since| now.saturating_duration_since(since) >= flush_interval)
            })
            .map(|(id, _)| *id)
            .collect();
        for id in due_haves {
            self.flush_block_have(id, step);
        }
        // bpv1-73: release held metadata and indices at each block's
        // advertisement deadline.
        let deadlines: Vec<block::Hash> = self
            .blocks
            .iter()
            .filter(|(_, b)| b.have_held_until.is_some_and(|until| now >= until))
            .map(|(id, _)| *id)
            .collect();
        for id in deadlines {
            self.release_held_haves(now, id, step);
        }
        for (id, block) in &mut self.blocks {
            if block.hints_start.is_some_and(|start| now >= start) {
                block.send_held_hints(now, *id, self.remote_node, step);
            }
        }
        self.release_held_seeds(now, step);

        // 4. Fire late pulls (bpv1-64) and hard deadlines (bpv1-31) on outgoing Wants.
        let want_ids: Vec<u32> = self.wants_out.keys().copied().collect();
        for want_id in want_ids {
            let Some(want) = self.wants_out.get_mut(&want_id) else {
                continue;
            };
            // Late pull at SLOW_X * estimated arrival time: release claims once,
            // keep wire reservation, and never punish (bpv1-64).
            if !want.late_fired && !want.deadline_fired && now >= want.late_at {
                want.late_fired = true;
                let slots = want.unreceived_slots();
                if !slots.is_empty() {
                    step.events.push(PeerEvent::WantLate {
                        want_id,
                        released: slots.len(),
                    });
                    step.outputs.push(PeerOutput::ReleaseClaims {
                        block_id: want.block_id,
                        stripe: want.stripe,
                        slots,
                        reason: ReleaseReason::Late,
                    });
                }
            }

            // Hard deadline (8 s + outstanding bytes at 100 KB/s): release node-wide
            // claims and keep the wire reservation live (bpv1-31). The parts
            // stay outstanding, so they keep counting against `PULL_WINDOW`.
            if !want.deadline_fired && now >= want.deadline_at {
                want.deadline_fired = true;
                let slots = want.unreceived_slots();
                step.events.push(PeerEvent::WantDeadline {
                    want_id,
                    released: slots.len(),
                });
                if !slots.is_empty() {
                    step.outputs.push(PeerOutput::ReleaseClaims {
                        block_id: want.block_id,
                        stripe: want.stripe,
                        slots,
                        reason: ReleaseReason::Failed,
                    });
                }
            }
        }

        // 5. Liveness stall check (decision-3, bpv1-58):
        //    4 × request_timeout (including transfer time of outstanding bytes)
        //    with no Part and no WantEnd while wants_out is non-empty.
        if !self.wants_out.is_empty() && !self.is_parked(now) {
            if let Some(last) = self.last_progress {
                if now.saturating_duration_since(last) >= self.liveness_timeout() {
                    if !self.stalled_once {
                        // First stall: park session without retiring (keeps WriterFence happy).
                        self.stalled_once = true;
                        self.parked_until = Some(now + LIVENESS_COOLDOWN);
                        self.last_progress = Some(now);
                        step.events.push(PeerEvent::Parked);
                    } else {
                        // Repeat stall: close connection neutrally.
                        self.closed = Some(SessionClose::NeutralStall);
                        step.outputs.push(PeerOutput::CloseNeutralStall);
                    }
                }
            }
        }
    }

    /// Clears every per-session record. The table's `SessionEnded` releases
    /// this session's pull claims and pending pushes (bpv1-62), including
    /// grants that never reached the session, so the end emits nothing.
    fn handle_session_end(&mut self) {
        self.blocks.clear();
        self.meta_received_pending.clear();
        self.meta_dropped.clear();
        self.retired.clear();
        self.wants_out.clear();
        self.wants_in.clear();
        self.unwritten_ends.clear();
        self.inflight_verify.clear();
        self.early_data.clear();
        self.early_data_bytes = 0;
        self.early_control.clear();
        self.early_record_blocked = false;
        self.flags_lost.clear();
        self.last_progress = None;
        self.parked_until = None;
    }

    /// Holds a `StripeDone`, `NoPush` or `BlockDone` for a block this session has not
    /// admitted. It never pauses control (bpv1-54). The peer's `HeaderMeta`
    /// for the block is ahead of its traffic on the data stream, which can
    /// lag the control stream by any backlog, so the entry waits without an
    /// age limit. It leaves when the block admits, when the block retires,
    /// when the cap pushes it out, or when the session ends.
    ///
    /// A `BlockDone` stops everything its block's other entries stop, so it
    /// replaces them. At the cap the oldest other entry leaves, because its
    /// loss costs only parts the peer does not need, while a lost `BlockDone`
    /// loses a completed holder. With only `BlockDone`s held, another new entry
    /// drops and a new `BlockDone` replaces the oldest.
    fn buffer_early_control(&mut self, block_id: block::Hash, kind: EarlyControlKind) {
        let is_block_done = matches!(kind, EarlyControlKind::BlockDone);
        if is_block_done {
            self.early_control.retain(|e| {
                e.block_id != block_id || matches!(e.kind, EarlyControlKind::BlockDone)
            });
        }
        if self.early_control.len() >= EARLY_CONTROL_CAP {
            let oldest_other = self
                .early_control
                .iter()
                .position(|e| !matches!(e.kind, EarlyControlKind::BlockDone));
            match oldest_other {
                Some(index) => {
                    self.early_control.remove(index);
                }
                None if is_block_done => {
                    self.early_control.pop_front();
                }
                None => return,
            }
        }
        self.early_control
            .push_back(EarlyControlEntry { block_id, kind });
    }

    /// Handles a `Part` or `Have` for a block this session has not admitted
    /// (bpv1-14). The peer's `HeaderMeta` precedes the block's traffic on the
    /// data stream (bpv1-8), so the metadata crossed unless the peer broke
    /// that order. Data behind metadata under local admission waits in the
    /// early record (bpv1-48). Data behind metadata that this session dropped
    /// spends the session's shared dropped-metadata allowance and drops
    /// (bpv1-21). Data whose metadata never crossed closes 21, except on a
    /// session with split announcements: the other stream may still carry the
    /// announcement, so the data waits, and spends the same allowance if it
    /// waits in vain.
    fn recv_unadmitted(&mut self, now: Instant, kind: EarlyDataKind, step: &mut PeerStep) {
        let block_id = kind.block_id();
        if self.meta_received_pending.contains_key(&block_id)
            || self.config.split && !self.meta_dropped.contains(&block_id)
        {
            self.buffer_early_data(now, kind, step);
        } else if self.meta_dropped.contains(&block_id) {
            if !self.spend_dropped_allowance(&kind) {
                self.close_protocol(
                    BPV1_DATA_KIND,
                    Bpv1CloseRow::Row15RetiredCounterExhausted,
                    step,
                );
                return;
            }
            // A later admission still opens the push slots of a dropped
            // flagged `Have` (bpv1-60).
            self.note_dropped_early(&kind);
            if let EarlyDataKind::Part(prefix) = kind {
                step.events.push(PeerEvent::PartDropped {
                    block_id,
                    index: prefix.index,
                    reason: DropReason::MetaDropped,
                });
            }
        } else {
            self.close_protocol(
                BPV1_DATA_KIND,
                Bpv1CloseRow::Row21DataBeforeHeaderMeta,
                step,
            );
        }
    }

    /// Remembers that this session dropped the state of `block_id` after its
    /// `HeaderMeta` crossed. The oldest mark leaves when the set is full.
    fn note_meta_dropped(&mut self, block_id: block::Hash) {
        if self.meta_dropped.contains(&block_id) {
            return;
        }
        if self.meta_dropped.len() >= MAX_PENDING_META_COUNT {
            self.meta_dropped.pop_front();
        }
        self.meta_dropped.push_back(block_id);
    }

    fn buffer_early_data(&mut self, now: Instant, kind: EarlyDataKind, step: &mut PeerStep) {
        let block_id = kind.block_id();
        let bytes = kind.held_bytes();
        // A single frame larger than the entire per-peer early cap can never fit:
        // drop it explicitly without pausing an empty queue.
        let refused = if bytes > self.config.early_peer_bytes_cap {
            Some(DropReason::EarlyOversize)
        } else if self.early_data_bytes.saturating_add(bytes) > self.config.early_peer_bytes_cap {
            self.early_record_blocked = true;
            Some(DropReason::EarlyFull)
        } else {
            None
        };
        if let Some(reason) = refused {
            self.note_dropped_early(&kind);
            if let EarlyDataKind::Part(prefix) = kind {
                step.events.push(PeerEvent::PartDropped {
                    block_id,
                    index: prefix.index,
                    reason,
                });
            }
            return;
        }
        self.early_data_bytes += bytes;
        self.early_data.push_back(EarlyDataEntry {
            received_at: now,
            kind,
        });
        step.events.push(PeerEvent::EarlyHeld { block_id, bytes });
        if self.early_record_full() {
            self.early_record_blocked = true;
        }
    }

    /// Whether the early record lacks room for the next data frame, so the
    /// session pauses data reads.
    ///
    /// Small caps pause when full. Larger caps reserve room for a maximum-size part.
    fn early_record_full(&self) -> bool {
        let cap = self.config.early_peer_bytes_cap;
        let max_part = self.config.profile.max_part_payload_bytes();
        if cap < max_part {
            self.early_data_bytes >= cap
        } else {
            cap - self.early_data_bytes < max_part
        }
    }

    /// Frees `freed` early-record bytes and resumes data reads once the record
    /// has room for one largest `Part` again.
    fn release_early(&mut self, freed: usize) {
        self.early_data_bytes = self.early_data_bytes.saturating_sub(freed);
        if freed > 0 && self.early_record_blocked && !self.early_record_full() {
            self.early_record_blocked = false;
        }
    }

    /// Removes and returns the early entries held for `block_id`.
    fn take_early_for_block(
        &mut self,
        block_id: block::Hash,
    ) -> (VecDeque<EarlyControlEntry>, VecDeque<EarlyDataEntry>) {
        let (control, kept) = std::mem::take(&mut self.early_control)
            .into_iter()
            .partition(|e| e.block_id == block_id);
        self.early_control = kept;
        let (data, kept): (VecDeque<_>, _) = std::mem::take(&mut self.early_data)
            .into_iter()
            .partition(|e| e.kind.block_id() == block_id);
        self.early_data = kept;
        self.release_early(data.iter().map(|e| e.kind.held_bytes()).sum());
        (control, data)
    }

    fn replay_early_for_block(&mut self, now: Instant, block_id: block::Hash, step: &mut PeerStep) {
        let (control, data) = self.take_early_for_block(block_id);
        for entry in control {
            if self.is_closed() {
                return;
            }
            match entry.kind {
                EarlyControlKind::StripeDone(stripe) => {
                    self.handle_recv_stripe_done(block_id, stripe, step);
                }
                EarlyControlKind::NoPush => self.handle_recv_no_push(block_id, step),
                EarlyControlKind::BlockDone => self.handle_recv_block_done(block_id, step),
            }
        }
        for entry in data {
            if self.is_closed() {
                return;
            }
            match entry.kind {
                EarlyDataKind::Part(prefix) => {
                    self.handle_recv_part_prefix(now, prefix, true, step);
                }
                EarlyDataKind::Have(have) => self.handle_recv_have(now, have, step),
                EarlyDataKind::Hints(hints) => self.handle_recv_hints(now, hints, step),
            }
        }
    }

    fn drop_early_for_block(&mut self, block_id: block::Hash) {
        self.early_control.retain(|e| e.block_id != block_id);
        self.take_early_data_for_block(block_id);
    }

    /// Drops the held data of `block_id`, whose `HeaderMeta` this session
    /// dropped. The data spends the dropped-metadata allowance, as data that
    /// arrives after the drop does (bpv1-21), so a peer that resends rejected
    /// metadata never sends free traffic behind it. Spending past the
    /// allowance closes with row 15.
    fn drop_early_data_behind_dropped_meta(&mut self, block_id: block::Hash, step: &mut PeerStep) {
        let data = self.take_early_data_for_block(block_id);
        if !data
            .iter()
            .all(|entry| self.spend_dropped_allowance(&entry.kind))
        {
            self.close_protocol(
                BPV1_DATA_KIND,
                Bpv1CloseRow::Row15RetiredCounterExhausted,
                step,
            );
        }
    }

    /// Removes the held data of `block_id`, frees its bytes, remembers its
    /// lost push flags, and returns it.
    fn take_early_data_for_block(&mut self, block_id: block::Hash) -> VecDeque<EarlyDataEntry> {
        let (data, kept): (VecDeque<_>, _) = std::mem::take(&mut self.early_data)
            .into_iter()
            .partition(|e| e.kind.block_id() == block_id);
        self.early_data = kept;
        self.release_early(data.iter().map(|e| e.kind.held_bytes()).sum());
        for entry in &data {
            self.note_dropped_early(&entry.kind);
        }
        data
    }

    /// Spends the dropped-metadata allowance for `kind`. Returns `false` if
    /// too little remained.
    fn spend_dropped_allowance(&mut self, kind: &EarlyDataKind) -> bool {
        match kind {
            // A piece is never larger than a part.
            EarlyDataKind::Part(_) | EarlyDataKind::Hints(_) => self.dropped_allowance.spend_part(),
            EarlyDataKind::Have(have) => self.dropped_allowance.spend_have(have.indices.len()),
        }
    }

    /// Remembers a flagged `Have` that the early record dropped, so the
    /// parts behind it never close the peer after admission (bpv1-60). The
    /// oldest mark leaves when the set is full.
    fn note_dropped_early(&mut self, kind: &EarlyDataKind) {
        let EarlyDataKind::Have(have) = kind else {
            return;
        };
        if !have.flags.push() || self.flags_lost.contains(&have.block_id) {
            return;
        }
        if self.flags_lost.len() >= MAX_PENDING_META_COUNT {
            self.flags_lost.pop_front();
        }
        self.flags_lost.push_back(have.block_id);
    }

    /// Removes the lost-flag mark of `block_id`, returning whether it was set.
    fn take_flags_lost(&mut self, block_id: block::Hash) -> bool {
        let before = self.flags_lost.len();
        self.flags_lost.retain(|b| *b != block_id);
        self.flags_lost.len() < before
    }

    fn alloc_want_id(&mut self) -> u32 {
        loop {
            let id = self.next_want_id;
            self.next_want_id = self.next_want_id.wrapping_add(1);
            if self.next_want_id == 0 {
                self.next_want_id = 1;
            }
            if id != 0 && !self.wants_out.contains_key(&id) {
                return id;
            }
        }
    }
}

#[cfg(test)]
mod cross_pace_tests {
    use super::super::{codec::encode_body, peer_tests::proposing, test_support::node_id};
    use super::*;

    // Keep the fleet stripe geometry with 32-byte payloads.
    fn fixture() -> (PeerState, block::Hash, Vec<Vec<Seed>>) {
        let profile = Profile {
            stripe_k: 64,
            max_stripes: 62,
            max_block_bytes: 131_072,
            ..Profile::TINY
        };
        let encoded = encode_body(&profile, &vec![1; 3907 * 32], 2).unwrap();
        assert_eq!((encoded.coding.n, encoded.coding.stripes), (86, 62));
        let block_id = block::Hash([0x35; 32]);
        let mut peer = PeerState::new(PeerConfig::for_profile(profile), node_id(2), 1);
        peer.step(Instant::now(), proposing(block_id, encoded.coding));
        let mut lanes = vec![Vec::new(); 8];
        for stripe in 0..61 {
            for slot in 0..18 {
                lanes[(stripe * 74 + slot) % 8].push(Seed {
                    part: encoded.parts[stripe * 86 + slot].clone(),
                    relay: true,
                });
            }
        }
        (peer, block_id, lanes)
    }

    #[test]
    fn crossing_pace_preserves_all_seeds_and_rejects_fallback_batches() {
        let (_, _, lanes) = fixture();
        let start = Instant::now();
        for (lane, mut seeds) in lanes.into_iter().enumerate() {
            assert!(crossing_plan(lane, &seeds));
            assert!(!crossing_plan((lane + 1) % 8, &seeds));
            assert!(!crossing_plan(lane, &seeds[1..]));
            seeds[0].relay = false;
            assert!(!crossing_plan(lane, &seeds));
            seeds[0].relay = true;
            let batches = crossing_batches(start, lane, seeds.clone(), false);
            assert_eq!(batches.len(), 31);
            for (i, batch) in batches.iter().enumerate() {
                let us = 350_000 * (16 * i + lane) / 488;
                assert_eq!(batch.until, start + Duration::from_micros(us as u64));
                assert!(batch
                    .seeds
                    .iter()
                    .all(|seed| seed.part.index() as usize / 172 == i));
            }
            assert!(batches.into_iter().flat_map(|b| b.seeds).eq(seeds));
        }
    }

    #[test]
    fn faster_crossing_preserves_seeds_and_deadlines() {
        let (_, _, lanes) = fixture();
        let start = Instant::now();
        let mut count = 0;
        for (lane, seeds) in lanes.into_iter().enumerate() {
            let batches = crossing_batches(start, lane, seeds.clone(), true);
            assert_eq!(batches.len(), 31);
            for (i, batch) in batches.iter().enumerate() {
                let us = 300_000 * (16 * i + lane) / 488;
                assert_eq!(batch.until, start + Duration::from_micros(us as u64));
                assert!(us < 300_000);
                count += batch.seeds.len();
            }
            assert!(batches.into_iter().flat_map(|b| b.seeds).eq(seeds));
        }
        assert_eq!(count, 61 * 18);
    }

    #[test]
    fn crossing_pace_drains_late_ticks_and_honors_cancellation() {
        let (mut peer, block_id, mut lanes) = fixture();
        let start = Instant::now();
        let seeds = lanes.remove(0);
        peer.blocks.get_mut(&block_id).unwrap().held_seeds =
            crossing_batches(start, 0, seeds.clone(), false);
        assert_eq!(peer.next_deadline(), Some(start));
        peer.step(
            start,
            PeerInput::RecvStripeDone {
                block_id,
                stripe: 2,
            },
        );
        let now = start + Duration::from_millis(24);
        let step = peer.step(now, PeerInput::Tick);
        let sent: Vec<_> = step
            .outputs
            .iter()
            .filter_map(|out| match out {
                PeerOutput::SendSeedPart { part, .. } => Some(part.index()),
                _ => None,
            })
            .collect();
        let wanted: Vec<_> = seeds
            .iter()
            .map(|seed| seed.part.index())
            .filter(|i| *i / 86 < 6 && *i / 86 != 2)
            .collect();
        assert_eq!(sent, wanted);
        assert!(matches!(
            step.outputs.first(),
            Some(PeerOutput::SendHave {
                flags: HaveFlags::Relay,
                ..
            })
        ));
        assert_eq!(
            peer.next_deadline(),
            Some(start + Duration::from_micros(34_426))
        );
        assert!(peer.step(now, PeerInput::Tick).outputs.is_empty());
        for stop in [
            PeerInput::RecvNoPush { block_id },
            PeerInput::RecvBlockDone { block_id },
            PeerInput::Retire(Retire {
                block_id,
                stripes: 62,
                n: 86,
            }),
            PeerInput::SessionEnd,
        ] {
            let mut session = PeerState::new(peer.config, peer.remote_node, 1);
            session
                .blocks
                .insert(block_id, peer.blocks[&block_id].clone());
            session.step(now, stop);
            assert_eq!(session.next_deadline(), None);
            assert!(session
                .step(start + Duration::from_millis(400), PeerInput::Tick)
                .outputs
                .is_empty());
        }
    }
}

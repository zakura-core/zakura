//! The syncer downloads and verifies large numbers of blocks from peers to Zebra.
//!
//! It is used when Zebra is a long way behind the current chain tip.

use std::{
    cmp::max,
    collections::{HashMap, HashSet},
    convert,
    future::Future,
    pin::Pin,
    sync::Arc,
    task::Poll,
    time::{Duration, Instant},
};

use eyre::{eyre, Report};
use futures::{
    future::OptionFuture,
    stream::{FuturesUnordered, StreamExt},
};
use indexmap::IndexSet;
use serde::{Deserialize, Serialize};
use tokio::{
    sync::watch,
    task::JoinError,
    time::{sleep, sleep_until, timeout},
};
use tower::{
    builder::ServiceBuilder, hedge::Hedge, limit::ConcurrencyLimit, timeout::Timeout, Service,
    ServiceExt,
};

use zakura_chain::{
    block::{self, Height, HeightDiff},
    chain_tip::ChainTip,
    parameters::{Network, NetworkUpgrade, POST_BLOSSOM_POW_TARGET_SPACING},
};
use zakura_consensus::{error::TransactionError, RouterError, VerifyBlockError};
use zakura_network as zn;
use zakura_node_services::block_memory::HeaderHandle;
use zakura_state as zs;

use crate::{
    components::sync::downloads::BlockDownloadVerifyError, config::ZakuradConfig, BoxError,
};

mod downloads;
pub mod end_of_support;
mod gossip;
mod legacy_trace;
mod progress;
mod recent_sync_lengths;
mod status;

#[cfg(test)]
mod tests;

use downloads::{AlwaysHedge, Downloads, NotFoundKind, ParentWait};
use legacy_trace::{peer_addr_label, LegacySyncTrace};

pub use downloads::VERIFICATION_PIPELINE_SCALING_MULTIPLIER;
pub use gossip::{gossip_best_tip_block_hashes, BlockGossipError};
pub use progress::show_block_chain_progress;
pub use recent_sync_lengths::RecentSyncLengths;
pub use status::SyncStatus;

/// Controls the number of peers used for each ObtainTips and ExtendTips request.
const FANOUT: usize = 3;

/// Maximum peer requests issued by one block download queue attempt.
///
/// The hedge service issues the original request and at most one concurrent hedge. Failure-specific
/// retries belong to the sync queue, which prevents a generic service retry from multiplying this
/// bound.
const MAX_BLOCK_PEER_REQUESTS_PER_QUEUE_ATTEMPT: usize = 2;

/// Successful requests required before the block download service starts hedging.
const BLOCK_DOWNLOAD_HEDGE_MIN_DATA_POINTS: u64 = 20;

fn block_error_peer_label(error: &BlockDownloadVerifyError, expose_peer_addresses: bool) -> String {
    error
        .advertiser_addr()
        .map(|addr| peer_addr_label(addr, expose_peer_addresses))
        .unwrap_or_else(|| "unattributed".to_string())
}

/// Controls how many times the syncer requeues a required block hash after a peer responds
/// `notfound` (`NotFoundKind::Response`), before giving up on the round and obtaining fresh tips.
///
/// This retry happens at the sync queue level, so it can run after other peer requests finish and
/// newly ready peers become available. Each requeue routes to a different peer (the peer set marks
/// the responding peer as missing the hash), so the retries are peer-diverse and normally converge
/// to either a successful download or a `NotFoundKind::Registry` miss (no current peer has it).
///
/// The retries keep the in-flight download/verify pipeline alive — only an exhausted budget or a
/// registry-wide miss restarts the round. The budget is mainly a safety bound against a peer that
/// repeatedly advertises a hash via `FindBlocks` and then `notfound`s the download; peer
/// accountability in `zakura-network` disconnects such peers so this bound is rarely reached.
const MISSING_BLOCK_DOWNLOAD_RETRY_LIMIT: usize = 8;

/// Controls how many times the syncer requeues a required block hash after a transient peer or
/// transport failure.
///
/// A connection closing does not invalidate the selected chain or any other block already in the
/// checkpoint verifier. Requeueing only the affected hash preserves that work. The bound still
/// lets a persistently failing block restart the round and obtain fresh tips and peers. One initial
/// attempt plus these three retries, with at most two peer requests per attempt, creates a hard
/// ceiling of eight peer requests for each transient hash in one sync round.
const TRANSIENT_BLOCK_DOWNLOAD_RETRY_LIMIT: usize = 3;

/// Maximum requeues of one block after a transient verification timeout in a sync round.
const BLOCK_VERIFY_TIMEOUT_RETRY_LIMIT: usize = 3;

/// Bounds a download task's wait for the parent of a block whose authorizing data binding was
/// unconfirmed, including state readiness. The state's own limit only covers the request.
const UNCONFIRMED_BINDING_PARENT_WAIT: Duration = zs::constants::AWAIT_BLOCK_INFO_TIMEOUT;

/// Returns a [`ParentWait`] that asks `state` to wait for a block to commit, bounded by
/// [`UNCONFIRMED_BINDING_PARENT_WAIT`].
fn state_parent_wait<ZS>(state: ZS) -> ParentWait
where
    ZS: Service<zs::Request, Response = zs::Response, Error = BoxError>
        + Send
        + Sync
        + Clone
        + 'static,
    ZS::Future: Send + 'static,
{
    ParentWait(Arc::new(move |parent| {
        let state = state.clone();
        // Boxing lets rustc prove this future is `Send` for spawned callers.
        futures::FutureExt::boxed(async move {
            matches!(
                timeout(
                    UNCONFIRMED_BINDING_PARENT_WAIT,
                    state.oneshot(zs::Request::AwaitBlockInfo(parent)),
                )
                .await,
                Ok(Ok(zs::Response::BlockInfo(Some(_))))
            )
        })
    }))
}

/// Minimum UTXO lookup timeouts without a verified block before the syncer restarts.
const MIN_UTXO_RACE_DROPS_BEFORE_RESTART: usize = 4;

const MAX_TRANSIENT_BLOCK_PEER_REQUESTS_PER_SYNC_ROUND: usize =
    (TRANSIENT_BLOCK_DOWNLOAD_RETRY_LIMIT + 1) * MAX_BLOCK_PEER_REQUESTS_PER_QUEUE_ATTEMPT;

/// Controls how many times the syncer immediately requeues a required block after a peer supplies
/// a body whose coinbase height contradicts our own tip
/// ([`BlockDownloadVerifyError::TipChildHeightMismatch`]).
///
/// A poisoned body satisfies the network request without delivering a usable block, so the hash
/// must be requeued rather than left for the next discovery round — otherwise a peer can keep the
/// node, and any mining backend it feeds, off the newest block. Each rejected body also scores its
/// supplier for a ban; this budget bounds the loop while that ban is still batched.
const POISONED_BLOCK_RETRY_LIMIT: usize = MISSING_BLOCK_DOWNLOAD_RETRY_LIMIT;

/// Controls how many times the syncer retries a required block that the peer set reports as missing
/// from *all* current peers (`NotFoundKind::Registry`) before giving up on the round.
///
/// Unlike a single-peer `notfound`, a registry-wide miss can't be resolved by routing to another
/// currently-connected peer — it needs the peer crawler to find a peer that has the block, or the
/// inventory marks to expire. So we retry with a backoff (keeping the in-flight pipeline and its
/// already-downloaded blocks alive) for up to roughly [`REGISTRY_MISS_RETRY_BACKOFF`] ×
/// this many attempts, rather than discarding the whole round every time the head-of-line block is
/// temporarily unavailable. Only a genuinely stuck block (e.g. a bad tip) exhausts this and restarts.
const MISSING_BLOCK_REGISTRY_RETRY_LIMIT: usize = 60;

/// Backoff between retries of a block missing from all current peers (`NotFoundKind::Registry`).
///
/// Long enough to avoid hot-looping on the synchronous `NotFoundRegistry` routing error and to let
/// the peer crawler connect new peers / inventory marks expire, short enough that the pipeline
/// resumes promptly once a peer that has the block appears.
const REGISTRY_MISS_RETRY_BACKOFF: Duration = Duration::from_secs(2);

/// A lower bound on the user-specified checkpoint verification concurrency limit.
///
/// Set to the maximum checkpoint interval, so the pipeline holds around a checkpoint's
/// worth of blocks.
///
/// ## Security
///
/// If a malicious node is chosen for an ObtainTips or ExtendTips request, it can
/// provide up to 500 malicious block hashes. These block hashes will be
/// distributed across all available peers. Assuming there are around 50 connected
/// peers, the malicious node will receive approximately 10 of those block requests.
///
/// Malicious deserialized blocks can take up a large amount of RAM, see
/// [`super::inbound::downloads::MAX_INBOUND_CONCURRENCY`] and #1880 for details.
/// So we want to keep the lookahead limit reasonably small.
///
/// The configured limits count blocks, so the syncer multiplies them by
/// [`LookaheadScale`] to keep the same time window at shorter target spacings.
/// After NU7, the in-flight bound and its RAM bound are three times the
/// configured value, and 3.75 times after NU7.1. ZIP 218 and ZIP 223 scale
/// `BLOCK_DOWNLOAD_WINDOW` and `MAX_BLOCKS_IN_TRANSIT_PER_PEER` by the same factors:
/// <https://zips.z.cash/zip-0218#block-count-based-constants>
///
/// Once these malicious blocks start failing validation, the syncer will cancel all
/// the pending download and verify tasks, drop all the blocks, and start a new
/// ObtainTips with a new set of peers.
pub const MIN_CHECKPOINT_CONCURRENCY_LIMIT: usize = zakura_consensus::MAX_CHECKPOINT_HEIGHT_GAP;

/// The default for the user-specified lookahead limit.
///
/// Set to a few checkpoints' worth of blocks so the download pipeline can stay full while the
/// checkpoint verifier drains completed ranges, keeping the equihash-bound verifier continuously fed.
///
/// See [`MIN_CHECKPOINT_CONCURRENCY_LIMIT`] for details.
pub const DEFAULT_CHECKPOINT_CONCURRENCY_LIMIT: usize = MAX_TIPS_RESPONSE_HASH_COUNT * 2;

/// Default combined concurrency for Zakura block-body applies.
///
/// Zakura block sync can download checkpoint and full-verification bodies through
/// separate class limits. This cap bounds their combined apply queue so the
/// state/verifier backend controls the download window by finishing applies,
/// rather than accumulating a large backlog.
pub const DEFAULT_ZAKURA_BLOCK_APPLY_CONCURRENCY_LIMIT: usize = 32;

/// A lower bound on the user-specified concurrency limit.
///
/// If the concurrency limit is 0, Zebra can't download or verify any blocks.
pub const MIN_CONCURRENCY_LIMIT: usize = 1;

/// How much the block-count lookahead limits grow at a target spacing, so they
/// cover the same time window as at the post-Blossom 75 second spacing.
///
/// Existing 150 and 75 second eras keep the configured limits. 25 seconds
/// triples them, and 20 seconds multiplies them by 3.75, rounding up.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) struct LookaheadScale {
    /// The target spacing, at most the post-Blossom spacing.
    spacing_seconds: usize,
}

impl LookaheadScale {
    /// The scale that keeps the configured limits.
    pub(crate) const UNSCALED: Self = Self {
        // The post-Blossom spacing is 75, so the cast can't truncate.
        spacing_seconds: POST_BLOSSOM_POW_TARGET_SPACING as usize,
    };

    /// Returns the scale at the target spacing for `height` on `network`.
    pub(crate) fn at(network: &Network, height: Height) -> Self {
        let spacing = NetworkUpgrade::target_spacing_for_height(network, height).num_seconds();
        let spacing_seconds = usize::try_from(spacing).expect("target spacings are positive");
        Self {
            spacing_seconds: spacing_seconds.min(Self::UNSCALED.spacing_seconds),
        }
    }

    /// Returns the largest scale any upgrade on `network` uses.
    pub(crate) fn widest(network: &Network) -> Self {
        network
            .activation_list()
            .into_keys()
            .map(|height| Self::at(network, height))
            .min_by_key(|scale| scale.spacing_seconds)
            .unwrap_or(Self::UNSCALED)
    }

    /// Returns `blocks` scaled to the same time window, rounded up, or `None`
    /// if it overflows.
    pub(crate) fn checked_scale(self, blocks: usize) -> Option<usize> {
        Some(
            blocks
                .checked_mul(Self::UNSCALED.spacing_seconds)?
                .div_ceil(self.spacing_seconds),
        )
    }

    /// Returns `blocks` scaled to the same time window, rounded up.
    ///
    /// [`Config::backend_verification_total`] bounds every configured limit at
    /// startup, so the product fits.
    pub(crate) fn scale(self, blocks: usize) -> usize {
        self.checked_scale(blocks)
            .expect("startup bounds the scaled lookahead limits")
    }
}

/// The expected maximum number of hashes in an ObtainTips or ExtendTips response.
///
/// This is used to allow block heights that are slightly beyond the lookahead limit,
/// but still limit the number of blocks in the pipeline between the downloader and
/// the state.
///
/// See [`MIN_CHECKPOINT_CONCURRENCY_LIMIT`] for details.
pub const MAX_TIPS_RESPONSE_HASH_COUNT: usize = 500;

/// Returns true if a `FindBlocks` hash list has the protocol maximum number of
/// block hashes or fewer.
///
/// Callers that discard zcashd's extra trailing hash must apply this check to
/// the hashes that remain after stripping. That way a 501-hash zcashd response
/// (500 chain hashes plus one appended hash) is accepted as 500 usable hashes,
/// while larger responses are still rejected before they can inflate the
/// syncer's discovered-hash reserve.
fn has_valid_tips_response_hash_count(hashes: &[block::Hash]) -> bool {
    hashes.len() <= MAX_TIPS_RESPONSE_HASH_COUNT
}

/// Start asking peers for more block hashes before we run out of hashes to download.
///
/// The syncer keeps a list of block hashes it has learned from `FindBlocks`
/// responses but has not yet requested as full blocks. When that list drops
/// below one typical `FindBlocks` response, start one background extension
/// request so downloads can continue without waiting for another peer round trip.
const MIN_UNREQUESTED_HASHES_BEFORE_EXTEND: usize = MAX_TIPS_RESPONSE_HASH_COUNT;

/// Controls how long we wait for a tips response to return.
///
/// ## Correctness
///
/// If this timeout is removed (or set too high), the syncer will sometimes hang.
///
/// If this timeout is set too low, the syncer will sometimes get stuck in a
/// failure loop.
pub const TIPS_RESPONSE_TIMEOUT: Duration = Duration::from_secs(6);

/// Controls how long we wait for a block download request to complete.
///
/// This timeout makes sure that the syncer doesn't hang when:
///   - the lookahead queue is full, and
///   - we are waiting for a request that is stuck.
///
/// See [`BLOCK_VERIFY_TIMEOUT`] for details.
///
/// ## Correctness
///
/// If this timeout is removed (or set too high), the syncer will sometimes hang.
///
/// If this timeout is set too low, the syncer will sometimes get stuck in a
/// failure loop.
///
/// We set the timeout so that it requires under 1 Mbps bandwidth for a full 2 MB block.
pub(super) const BLOCK_DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(20);

/// Controls how long we wait for a block verify request to complete.
///
/// This timeout makes sure that the syncer doesn't hang when:
///  - the lookahead queue is full, and
///  - all pending verifications:
///    - are waiting on a missing download request,
///    - are waiting on a download or verify request that has failed, but we have
///      deliberately ignored the error,
///    - are for blocks a long way ahead of the current tip, or
///    - are for invalid blocks which will never verify, because they depend on
///      missing blocks or transactions.
///
/// These conditions can happen during normal operation - they are not bugs.
///
/// This timeout also mitigates or hides the following kinds of bugs:
///  - all pending verifications:
///    - are waiting on a download or verify request that has failed, but we have
///      accidentally dropped the error,
///    - are waiting on a download request that has hung inside Zebra,
///    - are on tokio threads that are waiting for blocked operations.
///
/// ## Correctness
///
/// If this timeout is removed (or set too high), the syncer will sometimes hang.
///
/// If this timeout is set too low, the syncer will sometimes get stuck in a
/// failure loop.
///
/// We've observed spurious 15 minute timeouts when a lot of blocks are being committed to
/// the state. But there are also some blocks that seem to hang entirely, and never return.
///
/// So we allow about half the spurious timeout, which might cause some re-downloads.
pub(super) const BLOCK_VERIFY_TIMEOUT: Duration = Duration::from_secs(8 * 60);

/// A shorter timeout used for the first few blocks after the final checkpoint.
///
/// This is a workaround for bug #5125, where the first fully validated blocks
/// after the final checkpoint fail with a timeout, due to a UTXO race condition.
const FINAL_CHECKPOINT_BLOCK_VERIFY_TIMEOUT: Duration = Duration::from_secs(2 * 60);

/// The number of blocks after the final checkpoint that get the shorter timeout.
///
/// We've only seen this error on the first few blocks after the final checkpoint.
const FINAL_CHECKPOINT_BLOCK_VERIFY_TIMEOUT_LIMIT: HeightDiff = 100;

/// Controls how long we wait for sync restart operations, including obtaining
/// tips and retrying the genesis block.
///
/// This should be long enough for peers to respond to tip requests on a thin or
/// flaky peer set. Shorter values can cause Zebra to loop on `obtain_tips`
/// timeouts without making progress.
const SYNC_RESTART_DELAY: Duration = Duration::from_secs(45);

/// Controls how long the syncer sleeps between sync runs before obtaining new
/// tips and restarting downloads.
///
/// This fork keeps the post-round idle short enough to recover quickly without
/// immediately hammering the same weak peer set after a failed sync round.
const SYNC_RESTART_SLEEP: Duration = Duration::from_secs(10);

/// In regtest, use a much shorter restart delay so that downstream nodes pick up
/// newly-mined blocks quickly (e.g. after `generate(N)` in integration tests).
/// The default restart sleep matches the typical fast-retry cadence for this fork.
const REGTEST_SYNC_RESTART_DELAY: Duration = Duration::from_secs(2);

/// How long to wait for in-flight blocks to finish before refreshing an exhausted tip set.
///
/// When there are no hashes left to discover but blocks are still in flight, those blocks can be
/// waiting on hashes we haven't discovered yet: the checkpoint verifier holds every block in a
/// range until the whole range up to the next checkpoint has arrived, and the trailing hash of
/// each `FindBlocks` response is discarded on the promise that a later fanout re-discovers it. So
/// waiting for the downloads to drain would wait forever. This interval bounds how often the
/// syncer re-runs [`ChainSync::obtain_tips`] while it waits.
const TIP_REFRESH_INTERVAL: Duration = Duration::from_secs(10);

/// Controls how long we wait to retry a failed attempt to download
/// and verify the genesis block.
///
/// This timeout gives the crawler time to find better peers.
///
/// ## Security
///
/// If this timeout is removed (or set too low), Zebra will immediately retry
/// to download and verify the genesis block from its peers. This can cause
/// a denial of service on those peers.
///
/// If this timeout is too short, old or buggy nodes will keep making useless
/// network requests. If there are a lot of them, it could overwhelm the network.
const GENESIS_TIMEOUT_RETRY: Duration = Duration::from_secs(10);

/// How long the Zakura block-sync replacement waits for the verified tip to
/// advance before falling back to the legacy `ChainSync` body downloader.
///
/// When `v2_p2p` is enabled, the legacy syncer only bootstraps genesis and then
/// hands body sync to native Zakura sync (see [`ChainSync::bootstrap_genesis_then_pause`]).
/// If Zakura never makes progress — for example the node's only reachable peers
/// are legacy-only and do not advertise `NODE_P2P_V2`, or Zakura body sync has no
/// usable peers — parking the legacy syncer forever would leave the node
/// connected but stuck at genesis (an eclipse with non-upgrading peers can hold a
/// node there indefinitely). After this much time with no verified-tip progress,
/// the legacy syncer resumes as a fallback so legacy peers can drive body sync.
///
/// This is generous on purpose: a healthy node advancing its tip (mainnet
/// produces a block roughly every 75 seconds) resets the timer and never falls
/// back. Falling back when a node is genuinely caught up is harmless — the legacy
/// syncer simply finds no new blocks and idles.
const ZAKURA_BODY_SYNC_STALL_TIMEOUT: Duration = Duration::from_secs(10 * 60);

/// How often [`ChainSync::bootstrap_genesis_then_pause`] polls the verified tip
/// while watching for Zakura body-sync progress.
const ZAKURA_BODY_SYNC_STALL_POLL: Duration = Duration::from_secs(10);

/// Gap (in blocks, best-header tip − verified tip) at or below which the node
/// checks whether legacy peers have moved beyond its native header frontier.
const ZAKURA_NEAR_TIP_GAP: HeightDiff = 2;

/// Consecutive polls the verified tip must stay frozen before
/// [`ChainSync::bootstrap_genesis_then_pause`] runs its legacy-informed
/// cross-check probe. Bounds how often the watchdog issues a `FindHeaders`
/// fanout — only a genuinely stuck node pays for it. ~30s is long enough that a
/// working bulk sync, which advances the verified tip every poll, never trips it.
const ZAKURA_LEGACY_PROBE_STALL_POLLS: u64 = 3;

/// How far ahead of the verified tip the legacy peer set must report — in block
/// headers offered beyond our locator — for the legacy-informed watchdog to treat
/// the node as materially behind the network and fall back if the response
/// starts from an older anchor.
///
/// This is the "much higher height" signal for the fleet-restart failure mode:
/// when every Zakura node restarts together it freezes at a common height with
/// `header_tip == verified_tip`, so the gap to its own frontier is zero and the
/// node looks caught up forever. The legacy peers' advertised hashes do not
/// depend on (the also-stalled) Zakura header sync, so they still expose the
/// real network tip.
const ZAKURA_LEGACY_BEHIND_THRESHOLD: HeightDiff = 64;

/// Cross-poll bookkeeping for [`ChainSync::bootstrap_genesis_then_pause`]'s Zakura
/// body-sync stall watchdog. See [`zakura_block_sync_stalled`].
#[derive(Clone, Copy, Debug)]
struct ZakuraStallTracker {
    /// Verified tip at the last poll.
    last_verified_height: Option<Height>,

    /// Consecutive idle polls without credited progress.
    idle_polls: u64,
}

impl ZakuraStallTracker {
    fn new(verified_height: Option<Height>) -> Self {
        Self {
            last_verified_height: verified_height,
            idle_polls: 0,
        }
    }
}

/// Cross-poll state for the legacy-informed half of the Zakura body-sync
/// watchdog. See [`ZakuraLegacyProbe::should_probe`] and
/// [`ChainSync::bootstrap_genesis_then_pause`].
#[derive(Clone, Copy, Debug)]
struct ZakuraLegacyProbe {
    /// Verified tip at the last poll, used to detect a frozen tip.
    last_verified_height: Option<Height>,

    /// Consecutive polls the verified tip has not advanced.
    frozen_polls: u64,
}

impl ZakuraLegacyProbe {
    fn new(verified_height: Option<Height>) -> Self {
        Self {
            last_verified_height: verified_height,
            frozen_polls: 0,
        }
    }

    /// Records this poll's verified tip and decides whether the legacy
    /// cross-check probe should run now.
    ///
    /// The probe runs only when the node *looks* caught up to its own header
    /// frontier (`looks_caught_up`), yet the verified tip has been frozen for
    /// `min_frozen_polls` consecutive polls. Any advance of the verified tip
    /// resets the freeze counter: a node still making progress, however slow,
    /// is never cross-checked.
    ///
    /// This deliberately covers only the "looks caught up but frozen" blind
    /// spot: a fleet that restarts in lockstep and freezes at a common height
    /// with a zero header gap. When the header gap is large,
    /// `looks_caught_up` is false and the probe stays off.
    fn should_probe(
        &mut self,
        verified_height: Option<Height>,
        looks_caught_up: bool,
        min_frozen_polls: u64,
    ) -> bool {
        let advanced = verified_height > self.last_verified_height;
        self.last_verified_height = verified_height;
        if advanced {
            self.frozen_polls = 0;
            return false;
        }
        self.frozen_polls += 1;
        looks_caught_up && self.frozen_polls >= min_frozen_polls
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ZakuraWatchdogAction {
    ContinueWaiting,
    WarnOnly,
    ProbeLegacyPeers,
    FallbackToLegacy,
}

/// Classifies one Zakura watchdog poll into the next action the async loop should take.
///
/// Updates the supplied stall trackers from the latest verified and header tips. This helper only
/// decides whether to wait, warn, probe legacy peers, or fall back; callers perform any logging,
/// network probes, token cancellation, and sync hand-off.
fn zakura_watchdog_action(
    tracker: &mut ZakuraStallTracker,
    legacy_probe: &mut ZakuraLegacyProbe,
    verified_height: Option<Height>,
    header_tip_height: Option<Height>,
    max_idle_polls: u64,
    legacy_fallback: bool,
) -> ZakuraWatchdogAction {
    if zakura_block_sync_stalled(tracker, verified_height, max_idle_polls) {
        if legacy_fallback {
            return ZakuraWatchdogAction::FallbackToLegacy;
        }

        // Zakura-only nodes keep waiting. Warn once per stall window rather than on every poll.
        return if tracker.idle_polls.is_multiple_of(max_idle_polls) {
            ZakuraWatchdogAction::WarnOnly
        } else {
            ZakuraWatchdogAction::ContinueWaiting
        };
    }

    // The legacy-informed cross-check only exists to trigger the fallback and
    // issues a `FindHeaders` fanout when it probes, so skip it on Zakura-only nodes.
    if !legacy_fallback {
        return ZakuraWatchdogAction::ContinueWaiting;
    }

    let looks_caught_up = match (header_tip_height, verified_height) {
        (Some(header), Some(verified)) => header - verified <= ZAKURA_NEAR_TIP_GAP,
        // No frontier known yet: our local view cannot tell us we are behind.
        _ => true,
    };

    if legacy_probe.should_probe(
        verified_height,
        looks_caught_up,
        ZAKURA_LEGACY_PROBE_STALL_POLLS,
    ) {
        ZakuraWatchdogAction::ProbeLegacyPeers
    } else {
        ZakuraWatchdogAction::ContinueWaiting
    }
}

#[derive(Default)]
struct LegacyProbeResult {
    blocks_ahead: Option<HeightDiff>,
    extends_verified_tip: bool,
}

impl LegacyProbeResult {
    fn supports_fallback(&self) -> bool {
        self.extends_verified_tip || self.blocks_ahead >= Some(ZAKURA_LEGACY_BEHIND_THRESHOLD)
    }
}

/// Require two proof-of-work headers that extend the exact verified tip before
/// engaging early recovery. One header can be a single block still in flight.
/// The legacy downloader fully verifies the blocks before committing them.
fn legacy_headers_extend_tip(
    network: &Network,
    tip_height: Height,
    [first, second]: [HeaderHandle; 2],
) -> bool {
    let Some((first_height, second_height)) = (tip_height + 1).zip(tip_height + 2) else {
        return false;
    };
    let first_hash = first.hash();
    if second.previous_block_hash != first_hash {
        return false;
    }
    zakura_consensus::proof_of_work_is_valid(&first, network, &first_height, &first_hash)
        && zakura_consensus::proof_of_work_is_valid(
            &second,
            network,
            &second_height,
            &second.hash(),
        )
}

/// Converts Zakura's local body/header gap into the legacy sync-status
/// "recent length" signal used by mempool and RPC readiness.
///
/// When Zakura owns body sync, the legacy [`ChainSync`] loop is paused, so
/// `recent_syncs` would otherwise stay empty or stale. A zero or small local
/// header/body gap means the node is close enough to the tip for the existing
/// [`SyncStatus`] heuristic; a large gap keeps mempool disabled.
fn zakura_sync_status_length(
    verified_height: Option<Height>,
    header_tip_height: Option<Height>,
) -> Option<usize> {
    let (Some(verified_height), Some(header_tip_height)) = (verified_height, header_tip_height)
    else {
        return None;
    };

    let gap = header_tip_height - verified_height;

    if gap <= 0 {
        Some(0)
    } else {
        Some(usize::try_from(gap).unwrap_or(usize::MAX))
    }
}

/// Decides whether Zakura block sync should be considered stalled — so the
/// legacy [`ChainSync::sync`] body downloader resumes as a fallback — from the
/// latest verified body tip. Returns `true` once `max_idle_polls` consecutive
/// polls pass without the verified tip advancing.
fn zakura_block_sync_stalled(
    tracker: &mut ZakuraStallTracker,
    verified_height: Option<Height>,
    max_idle_polls: u64,
) -> bool {
    let made_progress = verified_height > tracker.last_verified_height;
    tracker.last_verified_height = verified_height;

    if made_progress {
        tracker.idle_polls = 0;
        false
    } else {
        tracker.idle_polls += 1;
        tracker.idle_polls >= max_idle_polls
    }
}

/// Queries the read-state service for the best-header (network frontier) tip height,
/// returning `None` if the service is unavailable or has no header tip yet.
async fn best_header_tip_height<RS>(read_state: &mut RS) -> Option<Height>
where
    RS: Service<zs::ReadRequest, Response = zs::ReadResponse, Error = BoxError>,
{
    let ready = read_state.ready().await.ok()?;
    match ready.call(zs::ReadRequest::BestHeaderTip).await {
        Ok(zs::ReadResponse::BestHeaderTip(tip)) => tip.map(|(height, _hash)| height),
        _ => None,
    }
}

/// Records that legacy [`ChainSync::sync`] is resuming as the body-sync driver
/// while the Zakura reactors stay alive.
///
/// The Zakura header- and block-sync reactors are deliberately not cancelled:
/// the fallback node might be the only peer with working legacy ingest, so it
/// must keep advertising frontiers and serving headers/bodies to Zakura peers.
async fn engage_legacy_fallback_alongside_zakura(
    block_sync_handoff: &std::sync::Arc<crate::commands::start::zakura::SyncCoordinator>,
) -> Result<
    crate::commands::start::zakura::LegacyFallbackLease,
    crate::commands::start::zakura::LegacyFallbackError,
> {
    let lease = block_sync_handoff
        .acquire_legacy_fallback(std::time::Duration::from_secs(60))
        .await?;
    metrics::counter!("sync.zakura.legacy_fallback.engaged").increment(1);
    Ok(lease)
}

fn handle_legacy_fallback_acquisition(
    acquisition: Result<
        crate::commands::start::zakura::LegacyFallbackLease,
        crate::commands::start::zakura::LegacyFallbackError,
    >,
) -> Result<Option<crate::commands::start::zakura::LegacyFallbackLease>, Report> {
    match acquisition {
        Ok(lease) => Ok(Some(lease)),
        Err(
            error @ crate::commands::start::zakura::LegacyFallbackError::ApplyDrainTimedOut {
                ..
            },
        ) => Err(eyre!(error)),
        Err(error) => {
            warn!(?error, "could not acquire the legacy fallback apply lease");
            Ok(None)
        }
    }
}

/// Sync configuration section.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields, default)]
pub struct Config {
    /// The number of parallel block download requests.
    ///
    /// This is set to a low value by default, to avoid task and
    /// network contention. Increasing this value may improve
    /// performance on machines with a fast network connection.
    #[serde(alias = "max_concurrent_block_requests")]
    pub download_concurrency_limit: usize,

    /// The number of blocks submitted in parallel to the checkpoint verifier.
    ///
    /// Increasing this limit increases the buffer size, so it reduces
    /// the impact of an individual block request failing. However, it
    /// also increases memory and CPU usage if block validation stalls,
    /// or there are some large blocks in the pipeline.
    ///
    /// The block size limit is 2MB, so in theory, this could represent multiple
    /// gigabytes of data, if we downloaded arbitrary blocks. However,
    /// because we randomly load balance outbound requests, and separate
    /// block download from obtaining block hashes, an adversary would
    /// have to control a significant fraction of our peers to lead us
    /// astray.
    ///
    /// For reliable checkpoint syncing, Zebra enforces a
    /// [`MIN_CHECKPOINT_CONCURRENCY_LIMIT`].
    ///
    /// This is set to a high value by default, to avoid verification pipeline stalls.
    /// Decreasing this value reduces RAM usage.
    #[serde(alias = "lookahead_limit")]
    pub checkpoint_verify_concurrency_limit: usize,

    /// The number of blocks submitted in parallel to the full verifier.
    ///
    /// This is set to a low value by default, to avoid verification timeouts on large blocks.
    /// Increasing this value may improve performance on machines with many cores.
    pub full_verify_concurrency_limit: usize,

    /// The combined number of Zakura block-sync bodies submitted in parallel.
    ///
    /// This bounds the sum of checkpoint and full-verification block applies
    /// driven by Zakura block sync. The per-class limits still apply, but this
    /// cap keeps checkpoint sync from building a deep apply backlog and lets
    /// block-sync downloads self-throttle through the byte budget.
    pub zakura_block_apply_concurrency_limit: usize,

    /// The number of threads used to verify signatures, proofs, and other CPU-intensive code.
    ///
    /// If the number of threads is not configured or zero, Zebra uses the number of logical cores.
    /// If the number of logical cores can't be detected, Zebra uses one thread.
    /// For details, see [the `rayon` documentation](https://docs.rs/rayon/latest/rayon/struct.ThreadPoolBuilder.html#method.num_threads).
    pub parallel_cpu_threads: usize,

    /// Skip the Regtest direct genesis self-seed at startup, forcing this node to
    /// obtain the genesis block from peers like a Mainnet/Testnet node.
    ///
    /// On Regtest, zakurad normally commits the genesis block directly at startup
    /// (the genesis block is a known constant and there may be no peer to download
    /// it from). When this is `true`, that shortcut is skipped and genesis must be
    /// downloaded and verified from a peer instead. This exercises the production
    /// genesis-bootstrap path — in particular a Zakura-only node
    /// (`p2p_stack = "zakura"`) that must fetch genesis over Zakura before native
    /// header/body sync can advance from an empty state.
    ///
    /// Defaults to `false`, so standalone Regtest nodes keep self-seeding genesis.
    ///
    /// Skipped when serializing so `zakurad generate` output (and the stored config
    /// compatibility snapshot) stays stable; it is only ever set by hand in
    /// test/bootstrap configs.
    #[serde(skip_serializing)]
    pub debug_skip_regtest_genesis_self_seed: bool,

    /// Debug-only Zakura block-sync throughput probe target height.
    ///
    /// When set, `zakurad start` keeps normal Zakura networking, peer discovery,
    /// header sync, and block-body downloads, but block-body apply only checks
    /// contiguous height/hash metadata and advances an in-memory synthetic body
    /// frontier. Bodies are discarded without consensus verification or state
    /// commit, and Zebra exits successfully when the synthetic verified body tip
    /// reaches this height.
    ///
    /// This mode requires the Zakura P2P v2 stack (`network.p2p_stack` set to
    /// `"zakura"` or `"dual"`), is intentionally hidden from generated configs, and is
    /// only for throughput debugging.
    #[serde(skip_serializing)]
    pub debug_blocksync_throughput_target_height: Option<u32>,
}

/// The most block verifications that every sync and gossip path can submit together.
///
/// The verifier router has no admission of its own, so its callers hold the shared bound
/// as a static partition. This allowance keeps a configured limit from turning the
/// partition into an unbounded backlog.
pub const MAX_BACKEND_BLOCK_VERIFICATIONS: usize = 100_000;

/// Why configured verification limits do not fit the node's shared allowance.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum BackendExecutionError {
    /// The limits overflow when the partition scales or adds them.
    #[error("block verification concurrency limits overflow")]
    Overflow,
    /// The sum of the limits exceeds [`MAX_BACKEND_BLOCK_VERIFICATIONS`].
    #[error(
        "block verification concurrency limits total {total}, \
         above the {MAX_BACKEND_BLOCK_VERIFICATIONS} node allowance"
    )]
    AboveAllowance {
        /// Configured sum.
        total: usize,
    },
}

impl Config {
    /// Returns how many blocks below `max_checkpoint_height` the state keeps queued
    /// outputs available to full verification.
    ///
    /// A checkpoint block stays in flight until the state writes it, so every
    /// unwritten block is within the syncer's lookahead of the newest request.
    /// The window must cover that scaled checkpoint lookahead, which only exceeds
    /// the unscaled `3 * checkpoint_verify_concurrency_limit` at 20 second spacing.
    /// [`Self::backend_verification_total`] bounds it at startup.
    pub fn checkpoint_output_lookahead(
        &self,
        network: &Network,
        max_checkpoint_height: Height,
    ) -> usize {
        let unscaled = self.checkpoint_verify_concurrency_limit
            * (VERIFICATION_PIPELINE_SCALING_MULTIPLIER + 1);
        let lookahead = LookaheadScale::at(network, max_checkpoint_height)
            .scale(self.checkpoint_verify_concurrency_limit);
        unscaled.max(lookahead)
    }

    /// Check that the sync and gossip paths fit one verifier allowance, then return
    /// the block verifications they can hold together on `network`.
    ///
    /// The verifier router is one backend. Legacy sync, native block sync, and gossip each
    /// hold their own limit. Each term is the effective limit at runtime: the configured
    /// limit raised to its minimum, then scaled by the largest lookahead multiplier of any
    /// network upgrade.
    pub fn backend_verification_total(
        &self,
        network: &Network,
    ) -> Result<usize, BackendExecutionError> {
        let scale = LookaheadScale::widest(network);
        let checkpoint = self
            .checkpoint_verify_concurrency_limit
            .max(MIN_CHECKPOINT_CONCURRENCY_LIMIT);
        let legacy_checkpoint = scale
            .checked_scale(checkpoint)
            .and_then(|limit| limit.checked_mul(VERIFICATION_PIPELINE_SCALING_MULTIPLIER + 1))
            .ok_or(BackendExecutionError::Overflow)?;
        let legacy_full = scale
            .checked_scale(
                self.full_verify_concurrency_limit
                    .max(MIN_CONCURRENCY_LIMIT),
            )
            .ok_or(BackendExecutionError::Overflow)?;
        // The native driver keeps room for two complete checkpoint ranges.
        let native_applies = self
            .zakura_block_apply_concurrency_limit
            .max(MIN_CONCURRENCY_LIMIT)
            .max(
                2 * self.checkpoint_verify_concurrency_limit.clamp(
                    MIN_CHECKPOINT_CONCURRENCY_LIMIT,
                    zakura_consensus::MAX_CHECKPOINT_HEIGHT_GAP,
                ),
            );
        let total = [
            // Legacy sync's checkpoint verifications, including its pipeline scaling.
            legacy_checkpoint,
            // Legacy sync's full verifications.
            legacy_full,
            // Native block sync's combined applies.
            native_applies,
            // Gossiped block downloads that can reach verification.
            crate::components::inbound::downloads::MAX_INBOUND_CONCURRENCY,
        ]
        .into_iter()
        .try_fold(0usize, usize::checked_add)
        .ok_or(BackendExecutionError::Overflow)?;
        if total > MAX_BACKEND_BLOCK_VERIFICATIONS {
            return Err(BackendExecutionError::AboveAllowance { total });
        }
        Ok(total)
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            // 1/3 of the default outbound peer limit.
            download_concurrency_limit: 100,

            // A few max-length checkpoints.
            checkpoint_verify_concurrency_limit: DEFAULT_CHECKPOINT_CONCURRENCY_LIMIT,

            // This default is deliberately very low, so Zebra can verify a few large blocks in under 60 seconds,
            // even on machines with only a few cores.
            //
            // This lets users see the committed block height changing in every progress log,
            // and avoids hangs due to out-of-order verifications flooding the CPUs.
            //
            // TODO:
            // - limit full verification concurrency based on block transaction counts?
            // - move more disk work to blocking tokio threads,
            //   and CPU work to the rayon thread pool inside blocking tokio threads
            full_verify_concurrency_limit: 20,

            zakura_block_apply_concurrency_limit: DEFAULT_ZAKURA_BLOCK_APPLY_CONCURRENCY_LIMIT,

            // Use one thread per CPU.
            //
            // If this causes tokio executor starvation, move CPU-intensive tasks to rayon threads,
            // or reserve a few cores for tokio threads, based on `num_cpus()`.
            parallel_cpu_threads: 0,

            // Standalone Regtest nodes self-seed genesis; only opt-in test/bootstrap
            // setups download it from peers.
            debug_skip_regtest_genesis_self_seed: false,

            debug_blocksync_throughput_target_height: None,
        }
    }
}

/// Helps work around defects in the bitcoin protocol by checking whether
/// the returned hashes actually extend a chain tip.
#[derive(Copy, Clone, Debug, Hash, PartialEq, Eq)]
struct CheckedTip {
    tip: block::Hash,
    expected_next: block::Hash,
}

fn checkpoint_bootstrap_hash_limit(
    state_tip: Option<Height>,
    max_checkpoint_height: Height,
    pending_checkpoint_work: usize,
) -> usize {
    let state_tip = state_tip.unwrap_or(Height(0));
    let remaining = max_checkpoint_height.0.saturating_sub(state_tip.0);
    usize::try_from(remaining)
        .expect("block height difference fits in usize")
        .saturating_sub(pending_checkpoint_work)
}

/// Removes pending hashes, then limits new compatibility downloads to the final checkpoint.
fn cap_checkpoint_bootstrap_hashes(
    hashes: &mut IndexSet<block::Hash>,
    state_tip: Option<Height>,
    max_checkpoint_height: Height,
    pending: &HashMap<block::Hash, Option<Height>>,
) -> bool {
    let state_tip = state_tip.unwrap_or(Height(0));
    let raw_hashes = hashes.len();
    let overlapping_pending = hashes
        .iter()
        .filter(|hash| pending.contains_key(hash))
        .count();
    let overlapping_unknown_pending = hashes
        .iter()
        .filter(|hash| pending.get(hash).is_some_and(Option::is_none))
        .count();
    let known_pending_checkpoint_work = pending
        .values()
        .filter(|height| {
            height.is_some_and(|height| height > state_tip && height <= max_checkpoint_height)
        })
        .count();
    let known_pending_reaches_checkpoint = pending
        .values()
        .any(|height| height.is_some_and(|height| height >= max_checkpoint_height));
    let pending_checkpoint_work = pending
        .values()
        .filter(|height| match height {
            Some(height) => *height > state_tip && *height <= max_checkpoint_height,
            None => true,
        })
        .count();

    // A refreshed locator response repeats blocks parked in the checkpoint verifier.
    // Remove those hashes before truncating the response.
    // This order prevents repeated hashes from consuming both budgets.
    hashes.retain(|hash| !pending.contains_key(hash));

    let limit = checkpoint_bootstrap_hash_limit(
        Some(state_tip),
        max_checkpoint_height,
        pending_checkpoint_work,
    );
    // Unknown tasks reserve download capacity.
    // Only an overlapping hash gives a task a position in this ordered response.
    // Do not treat unrelated work as boundary evidence.
    let evidenced_limit = checkpoint_bootstrap_hash_limit(
        Some(state_tip),
        max_checkpoint_height,
        known_pending_checkpoint_work.saturating_add(overlapping_unknown_pending),
    );
    let response_reaches_checkpoint = evidenced_limit > 0 && hashes.len() >= evidenced_limit;
    let reaches_checkpoint = state_tip >= max_checkpoint_height
        || known_pending_reaches_checkpoint
        || response_reaches_checkpoint;
    hashes.truncate(limit);

    debug!(
        raw_hashes,
        overlapping_pending,
        pending_checkpoint_work,
        known_pending_checkpoint_work,
        overlapping_unknown_pending,
        new_hash_limit = limit,
        retained_new_hashes = hashes.len(),
        ?state_tip,
        ?max_checkpoint_height,
        "capped checkpoint bootstrap hashes",
    );

    reaches_checkpoint
}

pub struct ChainSync<ZN, ZS, ZV, ZSTip>
where
    ZN: Service<zn::Request, Response = zn::Response, Error = BoxError>
        + Send
        + Sync
        + Clone
        + 'static,
    ZN::Future: Send,
    ZS: Service<zs::Request, Response = zs::Response, Error = BoxError>
        + Send
        + Sync
        + Clone
        + 'static,
    ZS::Future: Send + 'static,
    ZV: Service<zakura_consensus::Request, Response = block::Hash, Error = BoxError>
        + Send
        + Sync
        + Clone
        + 'static,
    ZV::Future: Send,
    ZSTip: ChainTip + Clone + Send + 'static,
{
    // Configuration
    //
    /// The genesis hash for the configured network
    genesis_hash: block::Hash,

    /// The configured network, which sets the target spacing for the lookahead limits.
    network: Network,

    /// The largest block height for the checkpoint verifier, based on the current config.
    max_checkpoint_height: Height,

    /// The configured checkpoint verification concurrency limit, after applying the minimum limit.
    checkpoint_verify_concurrency_limit: usize,

    /// The configured full verification concurrency limit, after applying the minimum limit.
    full_verify_concurrency_limit: usize,

    /// Whether the node is running on regtest. Used to apply a shorter sync restart delay.
    is_regtest: bool,

    /// Whether connected legacy peer address labels in logs are unredacted.
    expose_peer_addresses: bool,

    // Services
    //
    /// A network service which is used to perform ObtainTips and ExtendTips
    /// requests.
    ///
    /// Has no retry logic, because failover is handled using fanout.
    tip_network: Timeout<ZN>,

    /// A service which downloads and verifies blocks, using the provided
    /// network and verifier services.
    downloads:
        Pin<Box<Downloads<Hedge<ConcurrencyLimit<Timeout<ZN>>, AlwaysHedge>, Timeout<ZV>, ZSTip>>>,

    /// The cached block chain state.
    state: ZS,

    /// Allows efficient access to the best tip of the blockchain.
    latest_chain_tip: ZSTip,

    // Internal sync state
    //
    /// The tips that the syncer is currently following.
    prospective_tips: HashSet<CheckedTip>,

    /// The lengths of recent sync responses.
    recent_syncs: RecentSyncLengths,

    /// Queue-level retry counts for block hashes whose download failed with a single-peer
    /// `notfound` ([`NotFoundKind::Response`]). Bounded by [`MISSING_BLOCK_DOWNLOAD_RETRY_LIMIT`].
    missing_block_retry_counts: HashMap<block::Hash, usize>,

    /// Per-hash retry counts for transient peer and transport download failures.
    transient_block_retry_counts: HashMap<block::Hash, usize>,

    /// Per-hash verification timeout retries in this sync round.
    verify_timeout_retry_counts: HashMap<block::Hash, usize>,

    /// UTXO lookup timeouts since the last verified block.
    utxo_race_drops: usize,

    /// Queue-level retry counts for required blocks whose body claimed a coinbase height that
    /// contradicts our own tip. Bounded by [`POISONED_BLOCK_RETRY_LIMIT`].
    poisoned_block_retry_counts: HashMap<block::Hash, usize>,

    /// Queue-level retry counts for block hashes missing from *all* current peers
    /// ([`NotFoundKind::Registry`]). Kept separate from [`Self::missing_block_retry_counts`] so the
    /// larger registry budget ([`MISSING_BLOCK_REGISTRY_RETRY_LIMIT`]) isn't defeated by an
    /// occasional single-peer `notfound` for the same hash sharing the smaller budget's count.
    registry_miss_retry_counts: HashMap<block::Hash, usize>,

    /// Required blocks that registry-missed and are waiting for their backoff to elapse before being
    /// retried, keyed by hash with the [`tokio::time::Instant`] each backoff expires.
    ///
    /// While this is non-empty, new speculative downloads are gated in [`Self::sync_round`] so the
    /// in-flight pipeline drains and frees ready-peer slots for the critical head-of-line block.
    /// The retries themselves are never gated: they fire from the `select!` timer arm so draining
    /// and tip extension continue concurrently during the backoff. A map so that a second block missing while the first is still
    /// backing off isn't dropped: every registry-missed required block stays scheduled.
    registry_miss_retry: HashMap<block::Hash, tokio::time::Instant>,

    /// Receiver that is `true` when the downloader is past the lookahead limit.
    /// This is based on the downloaded block height and the state tip height.
    past_lookahead_limit_receiver: zs::WatchReceiver<bool>,

    /// Scores peers that served invalid blocks, and bans them at the ban threshold.
    misbehavior: zn::MisbehaviorReporter,

    /// Structured diagnostics for the legacy sync pipeline.
    trace: LegacySyncTrace,
}

/// Polls the network to determine whether further blocks are available and
/// downloads them.
///
/// This component is used for initial block sync, but the `Inbound` service is
/// responsible for participating in the gossip protocols used for block
/// diffusion.
impl<ZN, ZS, ZV, ZSTip> ChainSync<ZN, ZS, ZV, ZSTip>
where
    ZN: Service<zn::Request, Response = zn::Response, Error = BoxError>
        + Send
        + Sync
        + Clone
        + 'static,
    ZN::Future: Send,
    ZS: Service<zs::Request, Response = zs::Response, Error = BoxError>
        + Send
        + Sync
        + Clone
        + 'static,
    ZS::Future: Send + 'static,
    ZV: Service<zakura_consensus::Request, Response = block::Hash, Error = BoxError>
        + Send
        + Sync
        + Clone
        + 'static,
    ZV::Future: Send,
    ZSTip: ChainTip + Clone + Send + 'static,
{
    /// Returns a new syncer instance, using:
    ///  - chain: the zakura-chain `Network` to download (Mainnet or Testnet)
    ///  - peers: the zakura-network peers to contact for downloads
    ///  - verifier: the zakura-consensus verifier that checks the chain
    ///  - state: the zakura-state that stores the chain
    ///  - latest_chain_tip: the latest chain tip from `state`
    ///
    /// Also returns a [`SyncStatus`] to check if the syncer has likely reached the chain tip.
    pub fn new(
        config: &ZakuradConfig,
        max_checkpoint_height: Height,
        peers: ZN,
        verifier: ZV,
        state: ZS,
        latest_chain_tip: ZSTip,
        misbehavior: zn::MisbehaviorReporter,
    ) -> (Self, SyncStatus) {
        let mut download_concurrency_limit = config.sync.download_concurrency_limit;
        let mut checkpoint_verify_concurrency_limit =
            config.sync.checkpoint_verify_concurrency_limit;
        let mut full_verify_concurrency_limit = config.sync.full_verify_concurrency_limit;

        if download_concurrency_limit < MIN_CONCURRENCY_LIMIT {
            warn!(
                "configured download concurrency limit {} too low, increasing to {}",
                config.sync.download_concurrency_limit, MIN_CONCURRENCY_LIMIT,
            );

            download_concurrency_limit = MIN_CONCURRENCY_LIMIT;
        }

        if checkpoint_verify_concurrency_limit < MIN_CHECKPOINT_CONCURRENCY_LIMIT {
            warn!(
                "configured checkpoint verify concurrency limit {} too low, increasing to {}",
                config.sync.checkpoint_verify_concurrency_limit, MIN_CHECKPOINT_CONCURRENCY_LIMIT,
            );

            checkpoint_verify_concurrency_limit = MIN_CHECKPOINT_CONCURRENCY_LIMIT;
        }

        if full_verify_concurrency_limit < MIN_CONCURRENCY_LIMIT {
            warn!(
                "configured full verify concurrency limit {} too low, increasing to {}",
                config.sync.full_verify_concurrency_limit, MIN_CONCURRENCY_LIMIT,
            );

            full_verify_concurrency_limit = MIN_CONCURRENCY_LIMIT;
        }

        let tip_network = Timeout::new(peers.clone(), TIPS_RESPONSE_TIMEOUT);

        // The hedge middleware issues at most two peer requests for each queue attempt: the
        // original request and one hedge. The sync queue owns failure-specific retry policy.
        let block_network = Hedge::new(
            ServiceBuilder::new()
                .concurrency_limit(download_concurrency_limit)
                .timeout(BLOCK_DOWNLOAD_TIMEOUT)
                .service(peers),
            AlwaysHedge,
            BLOCK_DOWNLOAD_HEDGE_MIN_DATA_POINTS,
            0.95,
            2 * SYNC_RESTART_DELAY,
        );

        // We apply a timeout to the verifier to avoid hangs due to missing earlier blocks.
        let verifier = Timeout::new(verifier, BLOCK_VERIFY_TIMEOUT);

        let (sync_status, recent_syncs) = SyncStatus::new_for_network(&config.network.network);

        let (past_lookahead_limit_sender, past_lookahead_limit_receiver) = watch::channel(false);
        let past_lookahead_limit_receiver = zs::WatchReceiver::new(past_lookahead_limit_receiver);
        let expose_peer_addresses = config.network.expose_peer_addresses;
        let trace = LegacySyncTrace::new(
            config.network.zakura.trace_dir.clone(),
            expose_peer_addresses,
        );

        let parent_wait = state_parent_wait(state.clone());

        let downloads = Box::pin(Downloads::new(
            block_network,
            verifier,
            latest_chain_tip.clone(),
            parent_wait,
            past_lookahead_limit_sender,
            max(
                checkpoint_verify_concurrency_limit,
                full_verify_concurrency_limit,
            ),
            config.network.network.clone(),
            max_checkpoint_height,
            trace.clone(),
        ));

        let new_syncer = Self {
            genesis_hash: config.network.network.genesis_hash(),
            network: config.network.network.clone(),
            max_checkpoint_height,
            checkpoint_verify_concurrency_limit,
            full_verify_concurrency_limit,
            is_regtest: config.network.network.is_regtest(),
            expose_peer_addresses,
            tip_network,
            downloads,
            state,
            latest_chain_tip,
            prospective_tips: HashSet::new(),
            recent_syncs,
            missing_block_retry_counts: HashMap::new(),
            transient_block_retry_counts: HashMap::new(),
            verify_timeout_retry_counts: HashMap::new(),
            utxo_race_drops: 0,
            poisoned_block_retry_counts: HashMap::new(),
            registry_miss_retry_counts: HashMap::new(),
            registry_miss_retry: HashMap::new(),
            past_lookahead_limit_receiver,
            misbehavior,
            trace,
        };

        (new_syncer, sync_status)
    }

    /// Runs the syncer to synchronize the chain and keep it synchronized.
    #[instrument(skip(self))]
    pub async fn sync(mut self) -> Result<(), Report> {
        // We can't download the genesis block using our normal algorithm,
        // due to protocol limitations
        self.request_genesis().await?;

        loop {
            if self.try_to_sync(None).await.is_err() {
                self.downloads.cancel_all();
            }

            self.update_metrics();

            let restart_delay = if self.is_regtest {
                REGTEST_SYNC_RESTART_DELAY
            } else {
                SYNC_RESTART_SLEEP
            };
            info!(
                timeout = ?restart_delay,
                state_tip = ?self.latest_chain_tip.best_tip_height(),
                "waiting to restart sync"
            );
            sleep(restart_delay).await;
        }
    }

    /// Download and verify genesis.
    /// Hand body sync to native Zakura and watch for progress.
    /// On a dual-stack node, optionally run a legacy recovery round after a stall.
    ///
    /// The legacy downloader fetches only genesis, from legacy TCP peers.
    /// A zakura-only node commits genesis from its native peers before this runs,
    /// so the legacy downloader finds genesis in state and asks no peer.
    /// The genesis commit publishes the durable header runtime.
    /// Native Zakura owns every body apply from height 1 onward.
    ///
    /// Native Zakura normally drives body downloads after genesis.
    /// A dual-stack node can lack usable Zakura peers when all reachable peers are legacy-only.
    /// An eclipse by non-upgrading peers can cause the same condition.
    ///
    /// `legacy_fallback` controls the recovery path when the node runs both stacks.
    /// A true value runs one legacy body-sync recovery round after a Zakura stall.
    /// Zakura continues serving peers and following local commits during that round.
    /// The recovery round then returns apply ownership to Zakura.
    /// A false value keeps a Zakura-only node on native sync because it has no legacy peers.
    /// The watchdog parks and logs one warning per stall window.
    ///
    /// `read_state` answers
    /// [`ReadRequest::BestHeaderTip`](zs::ReadRequest::BestHeaderTip)
    /// for the legacy-informed cross-check, which only probes legacy peers when
    /// the verified tip is frozen and the node looks caught up to its own header
    /// frontier.
    #[instrument(skip(
        self,
        read_state,
        committed_snapshots,
        header_runtime_status,
        block_sync_handoff
    ))]
    pub(crate) async fn bootstrap_genesis_then_pause<RS>(
        mut self,
        mut read_state: RS,
        committed_snapshots: watch::Receiver<Option<zakura_header_chain::EngineSnapshot>>,
        mut header_runtime_status: watch::Receiver<
            zakura_node_services::sync_lifecycle::HeaderRuntimeStatus,
        >,
        legacy_fallback: bool,
        block_sync_handoff: std::sync::Arc<crate::commands::start::zakura::SyncCoordinator>,
    ) -> Result<(), Report>
    where
        RS: Service<zs::ReadRequest, Response = zs::ReadResponse, Error = BoxError>
            + Send
            + 'static,
        RS::Future: Send,
    {
        self.request_genesis().await?;

        loop {
            let runtime_status = header_runtime_status.borrow().clone();
            block_sync_handoff
                .observe_header_runtime(&runtime_status)
                .map_err(|error| eyre!("coordinator rejected header runtime status: {error}"))?;
            if runtime_status.is_ready() {
                break;
            }
            if let zakura_node_services::sync_lifecycle::HeaderRuntimeStatus::Failed {
                error, ..
            } = runtime_status
            {
                return Err(eyre!("header runtime attachment failed: {error}"));
            }
            let wait = if self.is_regtest {
                REGTEST_SYNC_RESTART_DELAY
            } else {
                SYNC_RESTART_DELAY
            };
            match tokio::time::timeout(wait, header_runtime_status.changed()).await {
                Err(_) => info!(
                    timeout = ?wait,
                    state_tip = ?self.latest_chain_tip.best_tip_height(),
                    "waiting for the durable header runtime after genesis commit"
                ),
                Ok(Ok(())) => {}
                Ok(Err(_)) => {
                    return Err(eyre!(
                        "header runtime status channel closed before genesis handoff"
                    ));
                }
            }
        }

        let handoff_state_tip = committed_snapshots
            .borrow()
            .as_ref()
            .expect("runtime readiness is published only after its committed snapshot")
            .frontiers
            .verified_best
            .height;
        self.trace
            .checkpoint_handoff(Some(handoff_state_tip), Height(0));
        block_sync_handoff
            .finish_legacy_bootstrap_if_pending()
            .map_err(|error| eyre!("genesis apply handoff failed: {error}"))?;
        info!(
            "Zakura block sync replacement completed genesis bootstrap; \
             monitoring for Zakura body-sync progress"
        );

        // Number of consecutive idle polls (no credited progress) that trip the
        // fallback. `as_secs` is non-zero for both constants, so this is >= 1.
        let max_idle_polls = (ZAKURA_BODY_SYNC_STALL_TIMEOUT.as_secs()
            / ZAKURA_BODY_SYNC_STALL_POLL.as_secs())
        .max(1);

        let initial_tip = self.latest_chain_tip.best_tip_height();
        let mut tracker = ZakuraStallTracker::new(initial_tip);
        let mut legacy_probe = ZakuraLegacyProbe::new(initial_tip);
        loop {
            sleep(ZAKURA_BODY_SYNC_STALL_POLL).await;

            let verified_tip = self.latest_chain_tip.best_tip_height_and_hash();
            let verified_height = verified_tip.map(|(height, _)| height);
            let header_tip_height = best_header_tip_height(&mut read_state).await;
            if let Some(sync_length) = zakura_sync_status_length(verified_height, header_tip_height)
            {
                self.recent_syncs.push_extend_tips_length(sync_length);
            }

            match zakura_watchdog_action(
                &mut tracker,
                &mut legacy_probe,
                verified_height,
                header_tip_height,
                max_idle_polls,
                legacy_fallback,
            ) {
                ZakuraWatchdogAction::ContinueWaiting => continue,
                ZakuraWatchdogAction::WarnOnly => {
                    warn!(
                        verified_tip = ?verified_height,
                        header_tip = ?header_tip_height,
                        stall = ?ZAKURA_BODY_SYNC_STALL_TIMEOUT,
                        "Zakura body sync is not closing the gap to the network tip; legacy \
                         fallback disabled (legacy_p2p is off), continuing to wait for Zakura"
                    );
                    continue;
                }
                ZakuraWatchdogAction::FallbackToLegacy => {
                    warn!(
                        verified_tip = ?verified_height,
                        header_tip = ?header_tip_height,
                        stall = ?ZAKURA_BODY_SYNC_STALL_TIMEOUT,
                        "Zakura body sync is not closing the gap to the network tip; resuming \
                         legacy ChainSync as the body-sync driver while Zakura keeps serving \
                         peers and following local commits"
                    );
                    self.run_legacy_fallback_round(&block_sync_handoff, None)
                        .await?;
                    let resumed_tip = self.latest_chain_tip.best_tip_height();
                    tracker = ZakuraStallTracker::new(resumed_tip);
                    legacy_probe = ZakuraLegacyProbe::new(resumed_tip);
                }
                ZakuraWatchdogAction::ProbeLegacyPeers => {
                    let probe = self.legacy_peers_blocks_ahead(verified_tip).await;
                    info!(
                        verified_tip = ?verified_height,
                        blocks_ahead = ?probe.blocks_ahead,
                        extends_verified_tip = probe.extends_verified_tip,
                        "Zakura watchdog probed legacy peers for connected blocks ahead"
                    );
                    if probe.supports_fallback()
                        && self.latest_chain_tip.best_tip_height_and_hash() == verified_tip
                    {
                        warn!(
                            verified_tip = ?verified_height,
                            header_tip = ?header_tip_height,
                            blocks_ahead = ?probe.blocks_ahead,
                            extends_verified_tip = probe.extends_verified_tip,
                            "Zakura body sync is frozen while legacy peers have blocks ahead; \
                             resuming legacy ChainSync as the body-sync driver \
                             while Zakura keeps serving peers and following local commits"
                        );
                        let recover_to = probe
                            .extends_verified_tip
                            .then(|| verified_height.and_then(|height| height + 2))
                            .flatten();
                        self.run_legacy_fallback_round(&block_sync_handoff, recover_to)
                            .await?;
                        let resumed_tip = self.latest_chain_tip.best_tip_height();
                        tracker = ZakuraStallTracker::new(resumed_tip);
                        legacy_probe = ZakuraLegacyProbe::new(resumed_tip);
                    }
                }
            }
        }
    }

    /// Runs one fully drained legacy recovery round, then returns apply ownership to Zakura.
    ///
    /// `recover_to` is the height of the second header behind a near-tip trigger.
    /// `obtain_tips` drops the last hash of a two-hash `FindBlocks` reply, so the
    /// first pass can stop one block short. A second pass under the same lease
    /// fetches it, because a single-hash reply is kept.
    async fn run_legacy_fallback_round(
        &mut self,
        block_sync_handoff: &std::sync::Arc<crate::commands::start::zakura::SyncCoordinator>,
        recover_to: Option<Height>,
    ) -> Result<(), Report> {
        let Some(lease) = handle_legacy_fallback_acquisition(
            engage_legacy_fallback_alongside_zakura(block_sync_handoff).await,
        )?
        else {
            return Ok(());
        };
        for _ in 0..2 {
            let before = self.latest_chain_tip.best_tip_height();
            // Gossip can commit a queued block mid-pass, which fails the pass
            // after progress was made, so check progress either way.
            if self.try_to_sync(None).await.is_err() {
                self.downloads.cancel_all();
            }
            let after = self.latest_chain_tip.best_tip_height();
            if after <= before || recover_to.is_none_or(|target| after >= Some(target)) {
                break;
            }
        }
        self.update_metrics();
        drop(lease);
        info!(
            verified_tip = ?self.latest_chain_tip.best_tip_height(),
            "legacy fallback recovery round finished; returned body-sync ownership to Zakura"
        );
        Ok(())
    }

    /// Probes legacy peers for headers ahead of our chain. A valid two-header
    /// extension of the verified tip can trigger recovery before the full stall
    /// timeout. Responses that begin at an older anchor need a longer run.
    ///
    /// This is the watchdog's network-truth cross-check. It deliberately uses the
    /// legacy `FindHeaders` path rather than the Zakura header frontier: a fleet
    /// that restarts in lockstep stalls every node's header sync at the same
    /// height, so the Zakura frontier collapses to the common stuck tip and can no
    /// longer reveal that the network has moved on. The legacy peers' advertised
    /// headers are independent of that, so they still expose the true tip.
    ///
    /// Headers (not bare hashes) are required so connectivity can be verified: a
    /// legacy peer on a foreign fork (for example a canonical-network node peered
    /// with a fork fleet through public seeders) answers with hashes that are all
    /// unknown to us but do not extend our chain. Counting those as "blocks
    /// ahead" made the watchdog kill Zakura sync on nodes that were exactly at
    /// their network's tip. Only headers whose parent chain anchors in our state
    /// count; a response that never links to our chain counts as zero.
    ///
    /// Read-only: unlike [`Self::obtain_tips`] it touches none of the syncer's
    /// download bookkeeping, so it is safe to call from the watchdog loop.
    async fn legacy_peers_blocks_ahead(
        &mut self,
        verified_tip: Option<(Height, block::Hash)>,
    ) -> LegacyProbeResult {
        let mut probe = LegacyProbeResult::default();
        let Ok(zakura_state::Response::BlockLocator(block_locator)) = self
            .state
            .clone()
            .oneshot(zakura_state::Request::BlockLocator)
            .await
        else {
            return probe;
        };

        let mut requests = FuturesUnordered::new();
        for attempt in 0..FANOUT {
            if attempt > 0 {
                // Let other tasks run, so we're more likely to choose a different peer.
                tokio::task::yield_now().await;
            }
            let Ok(ready_tip_network) = self.tip_network.ready().await else {
                return probe;
            };
            requests.push(tokio::spawn(ready_tip_network.call(
                zn::Request::FindHeaders {
                    known_blocks: block_locator.clone(),
                    stop: None,
                },
            )));
        }

        while let Some(res) = requests.next().await {
            let headers = match res {
                Ok(Ok(zn::Response::BlockHeaders(headers))) => headers,
                // Best-effort: ignore failed/cancelled fanout requests and any
                // unexpected response, exactly like the obtain_tips fanout does.
                _ => continue,
            };

            if let Some((tip_height, tip_hash)) = verified_tip {
                // A response can start below the verified tip. Check only the
                // first two headers that follow it.
                if let Some(pair) = headers
                    .windows(2)
                    .find(|pair| pair[0].previous_block_hash == tip_hash)
                {
                    let pair = [pair[0].clone(), pair[1].clone()];
                    let network = self.network.clone();
                    if tokio::task::spawn_blocking(move || {
                        legacy_headers_extend_tip(&network, tip_height, pair)
                    })
                    .await
                    .unwrap_or(false)
                    {
                        return LegacyProbeResult {
                            blocks_ahead: Some(probe.blocks_ahead.unwrap_or(0).max(2)),
                            extends_verified_tip: true,
                        };
                    }
                }
            }

            // Count the run of offered headers that extends our own chain: skip
            // any prefix we already have, then require the first unknown header
            // to anchor at a block in our state and every later one to link to
            // its predecessor in the response. A foreign-fork response never
            // anchors and counts zero. Stop at the threshold so a far-behind
            // node never pays for the whole (up to 160-header) response.
            let mut ahead: HeightDiff = 0;
            let mut run_parent: Option<block::Hash> = None;
            for counted in headers {
                let hash = counted.hash();
                // `state_contains` errs only if the state service is gone; treat
                // an error as "known" so a failing probe never forces a fallback.
                if self.state_contains(hash).await.unwrap_or(true) {
                    ahead = 0;
                    run_parent = Some(hash);
                    continue;
                }
                let parent = counted.previous_block_hash;
                let anchored = match run_parent {
                    Some(run_parent) => parent == run_parent,
                    None => self.state_contains(parent).await.unwrap_or(false),
                };
                if !anchored {
                    // Unknown header that does not extend our chain: foreign fork
                    // or a gapped response; nothing here is "ahead" of us.
                    ahead = 0;
                    break;
                }
                ahead += 1;
                run_parent = Some(hash);
                if ahead >= ZAKURA_LEGACY_BEHIND_THRESHOLD {
                    probe.blocks_ahead = Some(ahead);
                    return probe;
                }
            }
            probe.blocks_ahead = Some(probe.blocks_ahead.unwrap_or(0).max(ahead));
        }

        probe
    }

    /// Tries to synchronize the chain as far as it can.
    ///
    /// Obtains some prospective tips and iteratively tries to extend them and download the missing
    /// blocks.
    ///
    /// Returns `Ok` if it was able to synchronize as much of the chain as it could, and then ran
    /// out of prospective tips. This happens when synchronization finishes or if Zebra ended up
    /// following a fork. Either way, Zebra should attempt to obtain some more tips.
    ///
    /// Returns `Err` if there was an unrecoverable error and restarting the synchronization is
    /// necessary. This includes outer timeouts, where an entire syncing step takes an extremely
    /// long time. (These usually indicate hangs.)
    #[instrument(skip(self))]
    async fn try_to_sync(
        &mut self,
        header_runtime_status: Option<
            &mut watch::Receiver<zakura_node_services::sync_lifecycle::HeaderRuntimeStatus>,
        >,
    ) -> Result<(), Report> {
        self.prospective_tips = HashSet::new();
        self.missing_block_retry_counts.clear();
        self.transient_block_retry_counts.clear();
        self.verify_timeout_retry_counts.clear();
        self.utxo_race_drops = 0;
        self.poisoned_block_retry_counts.clear();
        self.registry_miss_retry_counts.clear();
        self.registry_miss_retry.clear();
        let state_tip = self.latest_chain_tip.best_tip_height();
        self.trace.round_start(state_tip);

        if header_runtime_status
            .as_ref()
            .is_some_and(|status| status.borrow().is_ready())
        {
            return Ok(());
        }

        info!(?state_tip, "starting sync, obtaining new tips");
        let checkpoint_bootstrap = header_runtime_status.is_some();
        let extra_hashes = timeout(SYNC_RESTART_DELAY, self.obtain_tips(checkpoint_bootstrap))
            .await
            .map_err(Into::into)
            // TODO: replace with flatten() when it stabilises (#70142)
            .and_then(convert::identity)
            .map_err(|e| {
                info!("temporary error obtaining tips: {:#}", e);
                e
            });
        let extra_hashes = match extra_hashes {
            Ok(extra_hashes) => extra_hashes,
            Err(error) => {
                self.trace
                    .round_finish("obtain_tips_error", state_tip, Some(&error));
                return Err(error);
            }
        };
        self.update_metrics();
        self.trace
            .tips_obtained(extra_hashes.len(), self.prospective_tips.len());

        if let Err(error) = self.sync_round(extra_hashes, header_runtime_status).await {
            self.trace_sync_snapshot("round_error_snapshot", 0);
            self.trace.round_finish(
                "sync_error",
                self.latest_chain_tip.best_tip_height(),
                Some(&error),
            );
            return Err(error);
        }

        info!("exhausted prospective tip set");
        self.trace
            .round_finish("exhausted", self.latest_chain_tip.best_tip_height(), None);

        Ok(())
    }

    /// Drives one sync round to completion: dispatches downloads, drains completed blocks, and
    /// continuously refills the hash reserve by extending tips *concurrently* with draining and
    /// dispatch.
    ///
    /// `reserve` is the set of discovered-but-not-yet-dispatched block hashes (initially the
    /// leftovers from `obtain_tips`).
    ///
    /// Returns `Ok(())` once the round is exhausted: nothing in flight, nothing queued, and no tips
    /// left to extend. Returns `Err` if an unrecoverable error means the sync should restart.
    #[instrument(skip(self, reserve))]
    async fn sync_round(
        &mut self,
        mut reserve: IndexSet<block::Hash>,
        header_runtime_status: Option<
            &mut watch::Receiver<zakura_node_services::sync_lifecycle::HeaderRuntimeStatus>,
        >,
    ) -> Result<(), Report> {
        let checkpoint_bootstrap = header_runtime_status.is_some();

        // The type of the in-flight tip-extension future.
        type ExtendOutput = Result<(IndexSet<block::Hash>, HashSet<CheckedTip>, usize), Report>;

        // The currently running request for more block hashes, if any.
        //
        // This future only asks peers for hashes. It does not request or verify
        // full blocks. We keep at most one extension request in flight so the
        // syncer cannot build up an unbounded backlog of undispatched hashes.
        let mut extend: Option<Pin<Box<dyn Future<Output = ExtendOutput> + Send>>> = None;

        // The last time this sync round made observable progress.
        //
        // Progress means a block finished verification, a background hash
        // extension finished, or more full-block downloads were queued. If none
        // of those happen for `BLOCK_VERIFY_TIMEOUT`, restart the round.
        let mut last_progress = Instant::now();

        'sync_round: loop {
            if header_runtime_status
                .as_ref()
                .is_some_and(|status| status.borrow().is_ready())
            {
                reserve.clear();
                self.prospective_tips.clear();
                self.registry_miss_retry.clear();

                while let Some(response) = self.downloads.next().await {
                    if let Err(error) = response {
                        debug!(
                            ?error,
                            "legacy bootstrap download finished with an error while draining at \
                             the checkpoint handoff"
                        );
                    }
                }
                break;
            }

            // Opportunistically handle any block tasks that are already finished, without blocking.
            while let Poll::Ready(Some(rsp)) = futures::poll!(self.downloads.next()) {
                // Handle completed block tasks. Missing blocks may be requeued; duplicate,
                // cancelled, behind-tip, above-lookahead, and no-height blocks are treated as
                // non-fatal. Other download or verification errors restart this sync round.
                let result = self.handle_block_response_with_missing_retry(rsp).await;
                if header_runtime_status
                    .as_ref()
                    .is_some_and(|status| status.borrow().is_ready())
                {
                    if let Err(error) = result {
                        debug!(
                            ?error,
                            "legacy bootstrap download finished with an error at the checkpoint \
                             handoff"
                        );
                    }
                    continue 'sync_round;
                }
                result?;
                last_progress = Instant::now();
            }
            metrics::gauge!("sync.reserve.depth").set(reserve.len() as f64);
            self.update_metrics();

            // Ask for more block hashes while we still have some left to download.
            //
            // Waiting until the undispatched hash list is empty would leave the
            // downloader idle while peers respond to `FindBlocks`. Starting the
            // next extension early lets downloads keep running during that round
            // trip.
            if extend.is_none()
                && reserve.len() < MIN_UNREQUESTED_HASHES_BEFORE_EXTEND
                && !self.prospective_tips.is_empty()
            {
                debug!(
                    tips.len = self.prospective_tips.len(),
                    in_flight = self.downloads.in_flight(),
                    reserve = reserve.len(),
                    "prefetching more tip hashes",
                );

                let tip_network = self.tip_network.clone();
                let state = self.state.clone();
                let tips = std::mem::take(&mut self.prospective_tips);
                extend = Some(Box::pin(Self::build_extend(tip_network, state, tips)));
            }

            // Dispatch from the reserve while we're below the lookahead limit.
            //
            // We pause new downloads once the syncer or downloader are past their lookahead limits.
            // To avoid a deadlock or long waits for blocks to expire, we ignore the lookahead limit
            // when there are only a small number of blocks waiting.
            let lookahead_limit = self.lookahead_limit(reserve.len());
            let past_lookahead = self.downloads.in_flight() >= lookahead_limit
                || (self.downloads.in_flight() >= lookahead_limit / 2
                    && self.past_lookahead_limit_receiver.cloned_watch_data());

            // Head-of-line priority: while a required block is missing from all current peers and
            // waiting on its registry-miss backoff, pause *new* speculative dispatch so in-flight
            // downloads drain and free up ready-peer slots. Otherwise lookahead work can keep every
            // peer busy and starve the critical retry. This is inert in healthy sync.
            let head_of_line_starved = !self.registry_miss_retry.is_empty();

            if !past_lookahead && !head_of_line_starved && !reserve.is_empty() {
                debug!(
                    tips.len = self.prospective_tips.len(),
                    in_flight = self.downloads.in_flight(),
                    reserve = reserve.len(),
                    lookahead_limit,
                    state_tip = ?self.latest_chain_tip.best_tip_height(),
                    "requesting more blocks",
                );

                let response = timeout(
                    BLOCK_VERIFY_TIMEOUT,
                    self.request_blocks(std::mem::take(&mut reserve)),
                )
                .await
                .map_err(Report::from)?;
                reserve = Self::handle_hash_response(response, self.expose_peer_addresses)?;
                last_progress = Instant::now();
                continue;
            }

            // There's nothing left to discover, but blocks are still in flight. Those blocks can be
            // waiting on hashes we haven't discovered yet: the checkpoint verifier can't verify any
            // block in a range until the whole range up to the next checkpoint has arrived. So
            // waiting for them to drain can wait forever, and the only way out is to keep looking
            // for the rest of the range. Refresh the tip set so a peer can supply it.
            if reserve.is_empty()
                && extend.is_none()
                && self.prospective_tips.is_empty()
                && self.registry_miss_retry.is_empty()
                && self.downloads.in_flight() > 0
            {
                // Give the in-flight blocks a chance to finish on their own first, so a healthy
                // sync doesn't re-run the fanout.
                let completed = timeout(TIP_REFRESH_INTERVAL, self.downloads.next()).await;

                match completed {
                    Ok(Some(rsp)) => {
                        let result = self.handle_block_response_with_missing_retry(rsp).await;
                        if header_runtime_status
                            .as_ref()
                            .is_some_and(|status| status.borrow().is_ready())
                        {
                            if let Err(error) = result {
                                debug!(
                                    ?error,
                                    "legacy bootstrap download finished with an error at the \
                                     checkpoint handoff"
                                );
                            }
                            continue 'sync_round;
                        }
                        result?;
                        last_progress = Instant::now();
                        self.update_metrics();
                    }
                    // `downloads` only yields `None` when nothing is in flight, which we just ruled
                    // out. Loop around and re-check rather than relying on that.
                    Ok(None) => {}
                    Err(_) => {
                        if last_progress.elapsed() >= BLOCK_VERIFY_TIMEOUT {
                            return Err(eyre!(
                                "sync round stalled: no block completed or tips extended within timeout"
                            ));
                        }

                        info!(
                            in_flight = self.downloads.in_flight(),
                            state_tip = ?self.latest_chain_tip.best_tip_height(),
                            "refreshing tips: in-flight blocks are waiting on undiscovered hashes",
                        );
                        metrics::counter!("sync.tip.refresh").increment(1);

                        let refreshed =
                            timeout(SYNC_RESTART_DELAY, self.obtain_tips(checkpoint_bootstrap))
                                .await;

                        // A refresh is not progress, even when it returns hashes.
                        //
                        // Peers will happily keep returning hashes for blocks we already hold: an
                        // incomplete checkpoint range is parked in the verifier, not committed to
                        // the state, so `obtain_tips` rediscovers those same blocks every time and
                        // `request_blocks` drops them as duplicates. Treating that as progress would
                        // hold off the stall detector forever, so a range that can never complete
                        // would refresh every `TIP_REFRESH_INTERVAL` instead of restarting the round
                        // and re-downloading. Only a completed block or a finished extension counts,
                        // which is what the arms below record.
                        match refreshed {
                            Ok(hashes) => reserve.extend(hashes?),
                            Err(_) => info!(
                                "tip refresh timed out while blocks remain in flight; retrying"
                            ),
                        }
                        self.update_metrics();
                    }
                }

                continue;
            }

            // The round is exhausted once there's nothing in flight, nothing queued, nothing left to
            // discover, and no critical block waiting to be retried after a registry-miss backoff.
            if self.downloads.in_flight() == 0
                && reserve.is_empty()
                && extend.is_none()
                && self.prospective_tips.is_empty()
                && self.registry_miss_retry.is_empty()
            {
                break;
            }

            // Wait for the next bit of progress: a completed block, a finished tip extension, or a
            // due registry-miss retry. At least one arm is enabled here: if nothing is in flight,
            // then either an extension is running or a registry-miss retry is pending. A stall
            // restarts the round.
            let has_inflight = self.downloads.in_flight() > 0;
            // Copy the earliest backoff deadline out so the timer future doesn't borrow `self`
            // across the `select!` while other arms borrow `self.downloads`.
            let registry_retry_at = self.registry_miss_retry.values().min().copied();
            let step = timeout(BLOCK_VERIFY_TIMEOUT, async {
                tokio::select! {
                    biased;

                    // Retry required blocks that registry-missed once their backoff elapses. This
                    // is not gated by speculative lookahead dispatch, so the head-of-line block gets
                    // another chance after the in-flight downloads have had time to drain.
                    _ = OptionFuture::from(registry_retry_at.map(sleep_until)),
                        if registry_retry_at.is_some() =>
                    {
                        let now = tokio::time::Instant::now();
                        let due: Vec<block::Hash> = self
                            .registry_miss_retry
                            .iter()
                            .filter(|(_, deadline)| **deadline <= now)
                            .map(|(hash, _)| *hash)
                            .collect();

                        for hash in due {
                            self.registry_miss_retry.remove(&hash);

                            match self.downloads.download_and_verify(hash).await {
                                Ok(())
                                | Err(BlockDownloadVerifyError::DuplicateBlockQueuedForDownload {
                                    ..
                                }) => {}
                                Err(error) => self.handle_block_response(Err(error))?,
                            }
                        }

                        last_progress = Instant::now();
                    }

                    rsp = self.downloads.next(), if has_inflight => {
                        let rsp = rsp.expect("downloads is nonempty");
                        let result = self.handle_block_response_with_missing_retry(rsp).await;
                        if header_runtime_status
                            .as_ref()
                            .is_some_and(|status| status.borrow().is_ready())
                        {
                            if let Err(error) = result {
                                debug!(
                                    ?error,
                                    "legacy bootstrap download finished with an error at the \
                                     checkpoint handoff"
                                );
                            }
                            return Ok(());
                        }
                        result?;
                        last_progress = Instant::now();
                        self.update_metrics();
                    }

                    extended = OptionFuture::from(extend.as_mut()), if extend.is_some() => {
                        let (mut download_set, mut new_tips, _discovered) =
                            extended.expect("only polled while an extension is in flight")?;
                        let reached_checkpoint = self.cap_checkpoint_bootstrap_downloads(
                            &mut download_set,
                            checkpoint_bootstrap,
                        );
                        if reached_checkpoint {
                            new_tips.clear();
                        }
                        let discovered = download_set.len();
                        self.trace.tips_extended(discovered, new_tips.len());
                        self.prospective_tips = new_tips;
                        // security: use the actual number of new downloads from all peers, so the
                        // last peer to respond can't toggle our mempool.
                        self.recent_syncs.push_extend_tips_length(discovered);
                        reserve.extend(download_set);
                        extend = None;
                        last_progress = Instant::now();
                    }
                }

                Ok::<(), Report>(())
            })
            .await;

            match step {
                Ok(result) => result?,
                Err(_elapsed) => {
                    if last_progress.elapsed() >= BLOCK_VERIFY_TIMEOUT {
                        self.trace_sync_snapshot("round_stalled", reserve.len());
                        return Err(eyre!(
                            "sync round stalled: no block completed or tips extended within timeout"
                        ));
                    }
                }
            }
        }

        Ok(())
    }

    async fn first_unknown_in_find_blocks_response(
        &mut self,
        hashes: &[block::Hash],
    ) -> Result<Option<usize>, Report> {
        let mut seen = HashSet::new();
        let mut first_unknown = None;

        for (index, &hash) in hashes.iter().enumerate() {
            if !seen.insert(hash) {
                debug!(?hash, "discarding FindBlocks response with duplicate hash");
                return Ok(None);
            }

            if first_unknown.is_none() {
                if !self.state_contains(hash).await? {
                    first_unknown = Some(index);
                }
                continue;
            }

            if self.state_contains(hash).await? {
                debug!(
                    ?hash,
                    "discarding FindBlocks response with known hash in advertised suffix"
                );
                return Ok(None);
            }
        }

        Ok(first_unknown)
    }

    async fn validate_extend_find_blocks_response<'a>(
        state: &mut ZS,
        hashes: &'a [block::Hash],
        locator: block::Hash,
        expected_next: block::Hash,
    ) -> Result<Option<&'a [block::Hash]>, Report> {
        let matched_hashes = match hashes {
            [expected_hash, _rest @ ..] if *expected_hash == expected_next => hashes,
            [first_hash, expected_hash, _rest @ ..] if *expected_hash == expected_next => {
                debug!(?first_hash, ?expected_next, ?locator, "unexpected first hash, but the second matches: using the hashes after the match");
                &hashes[1..]
            }
            [] => return Ok(None),
            [single_hash] => {
                debug!(
                    ?single_hash,
                    ?expected_next,
                    ?locator,
                    "discarding response containing a single unexpected hash"
                );
                return Ok(None);
            }
            [first_hash, second_hash, rest @ ..] => {
                debug!(?first_hash, ?second_hash, rest_len = ?rest.len(), ?expected_next, ?locator, "discarding response that starts with two unexpected hashes");
                return Ok(None);
            }
        };

        // We use the last hash for the tip, and we want to avoid bad tips.
        // Discard it unless that would also discard the only unknown hash.
        let matched_hashes = match matched_hashes {
            [] => unreachable!("matched FindBlocks response contains the expected hash"),
            [expected_hash, _only_unknown] if *expected_hash == expected_next => matched_hashes,
            [rest @ .., _last] => rest,
        };

        let unknown_hashes = match matched_hashes {
            [expected_hash, rest @ ..] if *expected_hash == expected_next => rest,
            [] => return Ok(Some(&[])),
            _ => unreachable!("matched FindBlocks response starts with the expected hash"),
        };

        // Apply the count guard before scanning peer-controlled hashes or
        // querying state, so oversized responses cannot amplify state work.
        if !has_valid_tips_response_hash_count(unknown_hashes) {
            debug!(
                hashes.len = unknown_hashes.len(),
                max_hashes = MAX_TIPS_RESPONSE_HASH_COUNT,
                "discarding oversized FindBlocks response"
            );
            return Ok(None);
        }

        let mut seen = HashSet::new();
        if matched_hashes.iter().any(|hash| !seen.insert(*hash)) {
            debug!(
                ?matched_hashes,
                "discarding FindBlocks extension response with duplicate hash"
            );
            return Ok(None);
        }

        if unknown_hashes.contains(&locator) {
            debug!(
                ?locator,
                "discarding FindBlocks extension response with locator hash in advertised suffix"
            );
            return Ok(None);
        }

        for &hash in unknown_hashes {
            if Self::state_contains_service(state, hash).await? {
                debug!(
                    ?hash,
                    "discarding FindBlocks extension response with known hash in advertised suffix"
                );
                return Ok(None);
            }
        }

        Ok(Some(unknown_hashes))
    }

    /// Given a block_locator list fan out request for subsequent hashes to
    /// multiple peers
    #[instrument(skip(self))]
    async fn obtain_tips(
        &mut self,
        checkpoint_bootstrap: bool,
    ) -> Result<IndexSet<block::Hash>, Report> {
        let stage_start = std::time::Instant::now();

        let block_locator = self
            .state
            .ready()
            .await
            .map_err(|e| eyre!(e))?
            .call(zakura_state::Request::BlockLocator)
            .await
            .map(|response| match response {
                zakura_state::Response::BlockLocator(block_locator) => block_locator,
                _ => unreachable!(
                    "GetBlockLocator request can only result in Response::BlockLocator"
                ),
            })
            .map_err(|e| eyre!(e))?;

        debug!(
            tip = ?block_locator.first().expect("we have at least one block locator object"),
            ?block_locator,
            "got block locator and trying to obtain new chain tips"
        );

        let mut requests = FuturesUnordered::new();
        for attempt in 0..FANOUT {
            if attempt > 0 {
                // Let other tasks run, so we're more likely to choose a different peer.
                //
                // TODO: move fanouts into the PeerSet, so we always choose different peers (#2214)
                tokio::task::yield_now().await;
            }

            let ready_tip_network = self.tip_network.ready().await;
            requests.push(tokio::spawn(ready_tip_network.map_err(|e| eyre!(e))?.call(
                zn::Request::FindBlocks {
                    known_blocks: block_locator.clone(),
                    stop: None,
                },
            )));
        }

        let mut download_set = IndexSet::new();
        while let Some(res) = requests.next().await {
            match res
                .unwrap_or_else(|e @ JoinError { .. }| {
                    if e.is_panic() {
                        panic!("panic in obtain tips task: {e:?}");
                    } else {
                        info!(
                            "task error during obtain tips task: {e:?},\
                     is Zakura shutting down?"
                        );
                        Err(e.into())
                    }
                })
                .map_err::<Report, _>(|e| eyre!(e))
            {
                Ok(zn::Response::BlockHashes(hashes)) => {
                    trace!(?hashes);

                    // zcashd sometimes appends an unrelated hash at the start
                    // or end of its response.
                    //
                    // We can't discard the first hash, because it might be a
                    // block we want to download. So we just accept any
                    // out-of-order first hashes.

                    // We use the last hash for the tip, and we want to avoid bad
                    // tips from zcashd's quirk of appending an unrelated hash.
                    // So we discard the last hash on mainnet/testnet, unless it
                    // is the response's only hash and therefore might be the
                    // next block we need to download.
                    // (We don't need to worry about missed downloads, because we
                    // will pick them up again in ExtendTips.)
                    //
                    // In regtest we only connect to Zebra nodes, not zcashd,
                    // so we trust all hashes in the response and keep them all.
                    let hashes = if self.is_regtest {
                        hashes.as_slice()
                    } else {
                        match hashes.as_slice() {
                            [] => continue,
                            [_only_unknown] => hashes.as_slice(),
                            [rest @ .., _last] => rest,
                        }
                    };
                    if hashes.is_empty() {
                        continue;
                    }

                    // Apply the count guard after stripping zcashd's trailing
                    // hash so a full 500-hash chain plus one appended hash is
                    // still usable.
                    if !has_valid_tips_response_hash_count(hashes) {
                        debug!(
                            hashes.len = hashes.len(),
                            max_hashes = MAX_TIPS_RESPONSE_HASH_COUNT,
                            "discarding oversized FindBlocks response"
                        );
                        continue;
                    }

                    let first_unknown = self.first_unknown_in_find_blocks_response(hashes).await?;

                    debug!(hashes.len = ?hashes.len(), ?first_unknown);

                    let unknown_hashes = if let Some(index) = first_unknown {
                        &hashes[index..]
                    } else {
                        continue;
                    };

                    trace!(?unknown_hashes);

                    if let Some(end) = unknown_hashes.rchunks_exact(2).next() {
                        let new_tip = CheckedTip {
                            tip: end[0],
                            expected_next: end[1],
                        };

                        // Make sure we get the same tips, regardless of the
                        // order of peer responses
                        if !download_set.contains(&new_tip.expected_next) {
                            debug!(?new_tip,
                                            "adding new prospective tip, and removing existing tips in the new block hash list");
                            self.prospective_tips
                                .retain(|t| !unknown_hashes.contains(&t.expected_next));
                            self.prospective_tips.insert(new_tip);
                        } else {
                            debug!(
                                ?new_tip,
                                "discarding prospective tip: already in download set"
                            );
                        }
                    } else {
                        debug!("downloading response that extends only one block");
                    }

                    // security: the first response determines our download order
                    //
                    // TODO: can we make the download order independent of response order?
                    let prev_download_len = download_set.len();
                    download_set.extend(unknown_hashes);
                    let new_download_len = download_set.len();
                    let new_hashes = new_download_len - prev_download_len;
                    debug!(new_hashes, "added hashes to download set");
                    metrics::histogram!("sync.obtain.response.hash.count")
                        .record(new_hashes as f64);
                }
                Ok(_) => unreachable!("network returned wrong response"),
                // We ignore this error because we made multiple fanout requests.
                Err(e) => debug!(?e),
            }
        }

        let reached_checkpoint =
            self.cap_checkpoint_bootstrap_downloads(&mut download_set, checkpoint_bootstrap);
        if reached_checkpoint {
            self.prospective_tips.clear();
        }

        debug!(?self.prospective_tips);

        // Check that the new tips we got are actually unknown.
        for hash in &download_set {
            debug!(?hash, "checking if state contains hash");
            if self.state_contains(*hash).await? {
                return Err(eyre!("queued download of hash behind our chain tip"));
            }
        }

        let new_downloads = download_set.len();
        debug!(new_downloads, "queueing new downloads");
        metrics::gauge!("sync.obtain.queued.hash.count").set(new_downloads as f64);

        // security: use the actual number of new downloads from all peers,
        // so the last peer to respond can't toggle our mempool
        self.recent_syncs.push_obtain_tips_length(new_downloads);

        let response = self.request_blocks(download_set).await;

        metrics::histogram!("sync.stage.duration_seconds", "stage" => "obtain_tips")
            .record(stage_start.elapsed().as_secs_f64());

        Self::handle_hash_response(response, self.expose_peer_addresses).map_err(Into::into)
    }

    /// Limit compatibility downloads to the final checkpoint during initial block-apply ownership.
    /// Native Zakura block sync handles hashes above that boundary after ownership transfer.
    fn cap_checkpoint_bootstrap_downloads(
        &self,
        hashes: &mut IndexSet<block::Hash>,
        checkpoint_bootstrap: bool,
    ) -> bool {
        if !checkpoint_bootstrap {
            return false;
        }

        let pending = self.downloads.pending_hash_heights();
        cap_checkpoint_bootstrap_hashes(
            hashes,
            self.latest_chain_tip.best_tip_height(),
            self.max_checkpoint_height,
            &pending,
        )
    }

    /// Asks peers to extend the given prospective `tips`, returning the newly discovered block
    /// hashes in download order (the `download_set`), the new prospective tip set, and the count of
    /// discovered hashes — *without* dispatching anything or touching `self`.
    ///
    /// Self-contained (owns a clone of the tip network and the taken tips) so the caller can poll it
    /// concurrently with draining completed downloads and dispatching new ones, overlapping the
    /// FindBlocks round-trip with the still-draining download buffer instead of stalling the
    /// pipeline once the reserve empties.
    #[instrument(skip_all)]
    async fn build_extend(
        mut tip_network: Timeout<ZN>,
        mut state: ZS,
        tips: HashSet<CheckedTip>,
    ) -> Result<(IndexSet<block::Hash>, HashSet<CheckedTip>, usize), Report> {
        let stage_start = std::time::Instant::now();

        let mut prospective_tips: HashSet<CheckedTip> = HashSet::new();
        let mut download_set = IndexSet::new();
        debug!(tips = ?tips.len(), "trying to extend chain tips");
        for tip in tips {
            debug!(?tip, "asking peers to extend chain tip");
            let mut responses = FuturesUnordered::new();
            for attempt in 0..FANOUT {
                if attempt > 0 {
                    // Let other tasks run, so we're more likely to choose a different peer.
                    //
                    // TODO: move fanouts into the PeerSet, so we always choose different peers (#2214)
                    tokio::task::yield_now().await;
                }

                let ready_tip_network = tip_network.ready().await;
                responses.push(tokio::spawn(ready_tip_network.map_err(|e| eyre!(e))?.call(
                    zn::Request::FindBlocks {
                        known_blocks: vec![tip.tip],
                        stop: None,
                    },
                )));
            }
            while let Some(res) = responses.next().await {
                match res
                    .expect("panic in spawned extend tips request")
                    .map_err::<Report, _>(|e| eyre!(e))
                {
                    Ok(zn::Response::BlockHashes(hashes)) => {
                        debug!(first = ?hashes.first(), len = ?hashes.len());
                        trace!(?hashes);

                        // zcashd sometimes appends an unrelated hash at the
                        // start or end of its response. Check the first hash
                        // against the previous response, and discard mismatches.
                        let Some(unknown_hashes) = Self::validate_extend_find_blocks_response(
                            &mut state,
                            hashes.as_slice(),
                            tip.tip,
                            tip.expected_next,
                        )
                        .await?
                        else {
                            continue;
                        };

                        if unknown_hashes.is_empty() {
                            debug!(
                                ?tip.tip,
                                "response contained no new hashes after the expected overlap"
                            );
                            continue;
                        }

                        trace!(?unknown_hashes);

                        if let Some(end) = unknown_hashes.rchunks_exact(2).next() {
                            let new_tip = CheckedTip {
                                tip: end[0],
                                expected_next: end[1],
                            };

                            // Make sure we get the same tips, regardless of the
                            // order of peer responses
                            if !download_set.contains(&new_tip.expected_next) {
                                debug!(?new_tip,
                                                "adding new prospective tip, and removing any existing tips in the new block hash list");
                                prospective_tips
                                    .retain(|t| !unknown_hashes.contains(&t.expected_next));
                                prospective_tips.insert(new_tip);
                            } else {
                                debug!(
                                    ?new_tip,
                                    "discarding prospective tip: already in download set"
                                );
                            }
                        } else {
                            debug!("downloading response that extends only one block");
                        }

                        // security: the first response determines our download order
                        //
                        // TODO: can we make the download order independent of response order?
                        let prev_download_len = download_set.len();
                        download_set.extend(unknown_hashes);
                        let new_download_len = download_set.len();
                        let new_hashes = new_download_len - prev_download_len;
                        debug!(new_hashes, "added hashes to download set");
                        metrics::histogram!("sync.extend.response.hash.count")
                            .record(new_hashes as f64);
                    }
                    Ok(_) => unreachable!("network returned wrong response"),
                    // We ignore this error because we made multiple fanout requests.
                    Err(e) => debug!(?e),
                }
            }
        }

        let new_downloads = download_set.len();
        debug!(new_downloads, "discovered new hashes to download");
        metrics::gauge!("sync.extend.queued.hash.count").set(new_downloads as f64);

        metrics::histogram!("sync.stage.duration_seconds", "stage" => "extend_tips")
            .record(stage_start.elapsed().as_secs_f64());

        // The caller records `new_downloads` via `recent_syncs.push_extend_tips_length` on
        // write-back, preserving the "last peer can't toggle our mempool" security property.
        Ok((download_set, prospective_tips, new_downloads))
    }

    /// Download and verify the genesis block, if it isn't currently known to
    /// our node.
    async fn request_genesis(&mut self) -> Result<(), Report> {
        // Due to Bitcoin protocol limitations, we can't request the genesis
        // block using our standard tip-following algorithm:
        //  - getblocks requires at least one hash
        //  - responses start with the block *after* the requested block, and
        //  - the genesis hash is used as a placeholder for "no matches".
        //
        // So we just download and verify the genesis block here.
        while !self.state_contains(self.genesis_hash).await? {
            info!("starting genesis block download and verify");

            let response = timeout(SYNC_RESTART_DELAY, self.request_genesis_once())
                .await
                .map_err(Into::into);

            // 3 layers of results is not ideal, but we need the timeout on the outside.
            match response {
                Ok(Ok(Ok(response))) => self
                    .handle_block_response(Ok(response))
                    .expect("never returns Err for Ok"),
                // Handle fatal errors
                Ok(Err(fatal_error)) => Err(fatal_error)?,
                // Handle timeouts and block errors
                Err(error) | Ok(Ok(Err(error))) => {
                    let peer = block_error_peer_label(&error, self.expose_peer_addresses);

                    if self.is_duplicate_finalized_genesis_error(&error) {
                        info!(
                            ?error,
                            %peer,
                            "genesis block is already finalized, continuing sync"
                        );
                        return Ok(());
                    }

                    // TODO: exit syncer on permanent service errors (NetworkError, VerifierError)
                    if Self::should_restart_sync(&error, self.expose_peer_addresses) {
                        warn!(
                            ?error,
                            %peer,
                            "could not download or verify genesis block, retrying"
                        );
                    } else {
                        info!(
                            ?error,
                            %peer,
                            "temporary error downloading or verifying genesis block, retrying"
                        );
                    }

                    tokio::time::sleep(GENESIS_TIMEOUT_RETRY).await;
                }
            }
        }

        Ok(())
    }

    fn is_duplicate_finalized_genesis_error(&self, error: &BlockDownloadVerifyError) -> bool {
        match error {
            BlockDownloadVerifyError::Invalid {
                error,
                height,
                hash,
                ..
            } => {
                *height == Height(0)
                    && *hash == self.genesis_hash
                    && Self::is_duplicate_finalized_error(error)
            }
            _ => false,
        }
    }

    fn is_duplicate_finalized_error(error: &zakura_consensus::RouterError) -> bool {
        error.duplicate_location() == Some(&zs::KnownBlock::Finalized)
    }

    /// Try to download and verify the genesis block once.
    ///
    /// Fatal errors are returned in the outer result, temporary errors in the inner one.
    async fn request_genesis_once(
        &mut self,
    ) -> Result<Result<(Height, block::Hash), BlockDownloadVerifyError>, Report> {
        let response = self.downloads.download_and_verify(self.genesis_hash).await;
        Self::handle_response(response, self.expose_peer_addresses).map_err(|e| eyre!(e))?;

        let response = self.downloads.next().await.expect("downloads is nonempty");

        Ok(response)
    }

    /// Queue download and verify tasks for each block that isn't currently known to our node.
    ///
    /// TODO: turn obtain and extend tips into a separate task, which sends hashes via a channel?
    async fn request_blocks(
        &mut self,
        mut hashes: IndexSet<block::Hash>,
    ) -> Result<IndexSet<block::Hash>, BlockDownloadVerifyError> {
        let lookahead_limit = self.lookahead_limit(hashes.len());

        debug!(
            hashes.len = hashes.len(),
            ?lookahead_limit,
            "requesting blocks",
        );

        let extra_hashes = if hashes.len() > lookahead_limit {
            hashes.split_off(lookahead_limit)
        } else {
            IndexSet::new()
        };

        // Dispatch blocks with duplicate-tolerant error handling.
        // DuplicateBlockQueuedForDownload is caught and skipped instead of
        // propagating — this prevents dropping unprocessed hashes from the
        // batch, which would create frontier gaps and stalls (#5709).
        for hash in hashes.into_iter() {
            match self.downloads.download_and_verify(hash).await {
                Ok(()) => {}
                Err(BlockDownloadVerifyError::DuplicateBlockQueuedForDownload { .. }) => {
                    debug!("block request was already queued, continuing");
                }
                Err(error) => return Err(error),
            }
        }

        Ok(extra_hashes)
    }

    /// The configured lookahead limit, based on the currently verified height,
    /// and the number of hashes we haven't queued yet.
    ///
    /// The configured limits scale with [`LookaheadScale`] at the verified height.
    fn lookahead_limit(&self, new_hashes: usize) -> usize {
        let max_checkpoint_height: usize = self
            .max_checkpoint_height
            .0
            .try_into()
            .expect("fits in usize");

        // When the state is empty, we want to verify using checkpoints
        let verified_height = self.latest_chain_tip.best_tip_height().unwrap_or(Height(0));
        let scale = LookaheadScale::at(&self.network, verified_height);
        let verified_height: usize = verified_height.0.try_into().expect("fits in usize");

        if verified_height >= max_checkpoint_height {
            scale.scale(self.full_verify_concurrency_limit)
        } else if (verified_height + new_hashes) >= max_checkpoint_height {
            // If we're just about to start full verification, allow enough for the remaining checkpoint,
            // and also enough for a separate full verification lookahead.
            let checkpoint_hashes = verified_height + new_hashes - max_checkpoint_height;

            scale.scale(self.full_verify_concurrency_limit) + checkpoint_hashes
        } else {
            scale.scale(self.checkpoint_verify_concurrency_limit)
        }
    }

    /// Handles a response for a requested block.
    ///
    /// See [`Self::handle_response`] for more details.
    #[allow(unknown_lints)]
    fn handle_block_response(
        &mut self,
        response: Result<(Height, block::Hash), BlockDownloadVerifyError>,
    ) -> Result<(), BlockDownloadVerifyError> {
        match response {
            Ok((height, hash)) => {
                trace!(?height, ?hash, "verified and committed block to state");
                self.verify_timeout_retry_counts.remove(&hash);
                self.utxo_race_drops = 0;
                return Ok(());
            }

            Err(BlockDownloadVerifyError::Invalid {
                ref error,
                advertiser_addr: Some(advertiser_addr),
                ..
            }) if error.misbehavior_score() != 0 => {
                self.misbehavior
                    .report(advertiser_addr, error.misbehavior_score());
            }

            // Unlike `AboveLookaheadHeightLimit` below, this one *is* scored. The
            // claimed height is checked against our own committed tip, so the body
            // is provably malformed, and the peer being scored is the one that
            // served that body — not a peer that merely supplied a hash. There is
            // no misattribution to avoid here.
            Err(BlockDownloadVerifyError::TipChildHeightMismatch {
                advertiser_addr: Some(advertiser_addr),
                ..
            }) => {
                self.misbehavior
                    .report(advertiser_addr, zn::constants::MAX_PEER_MISBEHAVIOR_SCORE);
            }

            Err(BlockDownloadVerifyError::InvalidHeight {
                advertiser_addr: Some(advertiser_addr),
                ..
            }) => {
                self.misbehavior.report(advertiser_addr, 100);
            }

            // `AboveLookaheadHeightLimit` is deliberately unscored. Its
            // `advertiser_addr` is the peer that served a block this node
            // requested, but the height came from whichever peer supplied the
            // hash in a `FindBlocks` response. Those are usually different
            // peers, and `Response::BlockHashes` carries no address, so the
            // responsible peer is unknown here. The download task has already
            // discarded the block without verifying it; scoring the server as
            // well would ban a peer for honestly answering our own request.
            Err(_) => {}
        };

        Self::handle_response(response, self.expose_peer_addresses)
    }

    /// Handles a downloaded block response and requeues a required hash when retrying one block can
    /// preserve the rest of the round.
    ///
    /// A [`BlockDownloadVerifyError::TipChildHeightMismatch`] means a peer returned a body under
    /// the correct block hash but with a rewritten coinbase height. That satisfies the network
    /// request without delivering a usable block, so the supplier is scored for a ban and the hash
    /// is requeued immediately, bounded by [`POISONED_BLOCK_RETRY_LIMIT`]. Without the requeue the
    /// newest block would wait for the next discovery round, which is exactly the delay the attack
    /// is trying to cause.
    /// Coinbase expiry-height mismatches and transaction Merkle-root mismatches use this budget.
    ///
    /// The block download service may hedge each `BlocksByHash` request to another peer. If a peer
    /// still responds `notfound` ([`NotFoundKind::Response`]), the syncer
    /// requeues the required hash — which routes to a different peer, since the peer set now marks
    /// the responding peer as missing it — and keeps the in-flight download/verify pipeline alive,
    /// rather than discarding the whole round. The requeues are bounded by
    /// [`MISSING_BLOCK_DOWNLOAD_RETRY_LIMIT`].
    ///
    /// A transient peer or transport error also affects only one requested hash. The syncer
    /// requeues that hash. The requeues are bounded by [`TRANSIENT_BLOCK_DOWNLOAD_RETRY_LIMIT`].
    ///
    /// A UTXO lookup timeout or short post-checkpoint verification timeout requeues only the
    /// affected hash, bounded by [`BLOCK_VERIFY_TIMEOUT_RETRY_LIMIT`]. The syncer restarts if
    /// a full verification wave times out on UTXO lookups without a successful verification.
    /// A duplicate with a pending commit uses the same per-hash retry budget.
    /// If the UTXO lookup timed out because the block's parent is neither committed nor in flight,
    /// the block cannot verify in this round. The syncer drops that block without a restart.
    /// A block whose authorizing data binding is still unconfirmed after the download task waited
    /// for its parent is dropped the same way, without scoring its supplier.
    ///
    /// A [`NotFoundKind::Registry`] miss means the peer set found that *every* ready peer is marked
    /// missing the block, so it can't be served right now. Rather than blocking the loop on an inline
    /// `sleep`, the hash is recorded in [`Self::registry_miss_retry`] with a backoff deadline; while
    /// any such retry is pending, [`Self::sync_round`] gives it head-of-line priority by pausing new
    /// speculative dispatch and re-dispatching the hash from its `select!` timer arm once the backoff
    /// elapses. Bounded by [`MISSING_BLOCK_REGISTRY_RETRY_LIMIT`]; only a block that stays missing
    /// for the whole budget (e.g. a bad tip) falls through to [`Self::handle_block_response`] and
    /// restarts the round to obtain fresh tips and peers.
    async fn handle_block_response_with_missing_retry(
        &mut self,
        response: Result<(Height, block::Hash), BlockDownloadVerifyError>,
    ) -> Result<(), Report> {
        let response = match response {
            Err(BlockDownloadVerifyError::Invalid {
                ref error,
                height,
                hash,
                ..
            }) if matches!(
                error.duplicate_location(),
                Some(
                    zs::KnownBlock::Finalized
                        | zs::KnownBlock::BestChain
                        | zs::KnownBlock::SideChain
                )
            ) =>
            {
                Ok((height, hash))
            }
            response => response,
        };
        if let Ok((_height, hash)) = response.as_ref() {
            self.missing_block_retry_counts.remove(hash);
            self.transient_block_retry_counts.remove(hash);
            self.poisoned_block_retry_counts.remove(hash);
            self.registry_miss_retry_counts.remove(hash);
            self.registry_miss_retry.remove(hash);
        }

        // The download task already waited for the parent and verified the body again.
        if let Some((hash, parent)) = response.as_ref().err().and_then(Self::unconfirmed_binding) {
            debug!(
                ?hash,
                ?parent,
                "block parent did not commit in time to confirm its binding, dropping block"
            );
            return Ok(());
        }

        let unavailable_parent = response.as_ref().err().and_then(Self::unavailable_parent);
        if let Some((hash, parent)) = unavailable_parent {
            // The parent may have committed after the verifier's state read.
            let parent_can_arrive = self.downloads.contains(&parent)
                || self.registry_miss_retry.contains_key(&parent)
                || matches!(
                    // Boxing lets rustc prove this future is `Send` for spawned callers.
                    futures::FutureExt::boxed(
                        self.state.clone().oneshot(zs::Request::KnownBlock(parent))
                    )
                    .await
                    .map_err(|e| eyre!(e))?,
                    zs::Response::KnownBlock(Some(_))
                );
            if !parent_can_arrive {
                debug!(
                    ?hash,
                    ?parent,
                    "block parent is neither committed nor in flight, dropping block"
                );
                self.verify_timeout_retry_counts.remove(&hash);
                return Ok(());
            }
        }

        if let Some(error) = response.as_ref().err().filter(|error| {
            Self::is_utxo_lookup_timeout(error)
                || Self::is_post_checkpoint_verify_timeout(error)
                || Self::is_pending_commit(error)
        }) {
            let hash = match error {
                BlockDownloadVerifyError::Invalid { hash, .. }
                | BlockDownloadVerifyError::ValidationRequestError { hash, .. } => *hash,
                _ => unreachable!("verification timeouts carry a block hash"),
            };

            if Self::is_utxo_lookup_timeout(error) {
                self.utxo_race_drops = self.utxo_race_drops.saturating_add(1);
                if self.utxo_race_drops
                    >= self
                        .full_verify_concurrency_limit
                        .max(MIN_UTXO_RACE_DROPS_BEFORE_RESTART)
                {
                    warn!(drops = self.utxo_race_drops, "no block verified across a full wave of UTXO lookup timeouts, restarting sync");
                    return response.map(|_| ()).map_err(Report::from);
                }
            }

            let retry_count = self.verify_timeout_retry_counts.entry(hash).or_default();
            if *retry_count >= BLOCK_VERIFY_TIMEOUT_RETRY_LIMIT {
                warn!(
                    ?hash,
                    retry_limit = BLOCK_VERIFY_TIMEOUT_RETRY_LIMIT,
                    "block verification timeout retry budget exhausted, restarting sync"
                );
                return response.map(|_| ()).map_err(Report::from);
            }
            *retry_count += 1;
            debug!(
                ?hash,
                retry_attempt = *retry_count,
                "block verification has no completed result, retrying required block"
            );
            match self.downloads.download_and_verify(hash).await {
                Ok(()) | Err(BlockDownloadVerifyError::DuplicateBlockQueuedForDownload { .. }) => {}
                Err(error) => self.handle_block_response(Err(error))?,
            }
            return Ok(());
        }

        if let Some((hash, advertiser_addr)) = response.as_ref().err().and_then(|error| match error
        {
            BlockDownloadVerifyError::TipChildHeightMismatch {
                hash,
                advertiser_addr,
                ..
            } => Some((*hash, *advertiser_addr)),
            BlockDownloadVerifyError::Invalid {
                error,
                hash,
                advertiser_addr,
                ..
            } if Self::is_poisoned_body(error) => Some((*hash, *advertiser_addr)),
            // The state dropped this block because its ancestor's body was forged. The peer
            // that served this block is not at fault, so requeue it without scoring.
            BlockDownloadVerifyError::Invalid { error, hash, .. }
                if error.is_descendant_of_auth_commitment_mismatch() =>
            {
                Some((*hash, None))
            }
            _ => None,
        }) {
            let retry_count = self.poisoned_block_retry_counts.entry(hash).or_default();

            if *retry_count < POISONED_BLOCK_RETRY_LIMIT {
                *retry_count += 1;

                // Ban the supplier before requeueing, so the replacement request is less likely
                // to route back to it. The report bans the IP at once, but the peer set drops its
                // connection on its next maintenance pass, so the replacement can still reach it;
                // the retry budget bounds the loop if it does.
                if let Some(advertiser_addr) = advertiser_addr {
                    self.misbehavior
                        .report(advertiser_addr, zn::constants::MAX_PEER_MISBEHAVIOR_SCORE);
                }

                info!(
                    ?hash,
                    retry_attempt = *retry_count,
                    retry_limit = POISONED_BLOCK_RETRY_LIMIT,
                    "sync block body failed a header commitment check, or descends from one that \
                     did, retrying required block"
                );
                metrics::counter!("sync.poisoned.block.requeued.count").increment(1);

                match self.downloads.download_and_verify(hash).await {
                    Ok(())
                    | Err(BlockDownloadVerifyError::DuplicateBlockQueuedForDownload { .. }) => {
                        return Ok(())
                    }
                    Err(error) => self.handle_block_response(Err(error))?,
                }

                return Ok(());
            }

            self.poisoned_block_retry_counts.remove(&hash);

            warn!(
                ?hash,
                retry_limit = POISONED_BLOCK_RETRY_LIMIT,
                "poisoned sync block retry budget exhausted, restarting sync"
            );
            metrics::counter!("sync.poisoned.block.retry.limit.count").increment(1);
        }

        if let Some((hash, kind)) = response
            .as_ref()
            .err()
            .and_then(BlockDownloadVerifyError::not_found_download)
        {
            match kind {
                // A single peer didn't have the block, but others may. Requeue (routing to a
                // different peer) and keep the rest of the pipeline running. Only an exhausted
                // budget restarts the round.
                NotFoundKind::Response => {
                    let retry_count = self.missing_block_retry_counts.entry(hash).or_default();

                    if *retry_count < MISSING_BLOCK_DOWNLOAD_RETRY_LIMIT {
                        *retry_count += 1;

                        info!(
                            ?hash,
                            retry_attempt = *retry_count,
                            retry_limit = MISSING_BLOCK_DOWNLOAD_RETRY_LIMIT,
                            "missing sync block download failed, retrying required block"
                        );
                        metrics::counter!("sync.missing.block.requeued.count").increment(1);

                        match self.downloads.download_and_verify(hash).await {
                            Ok(()) => return Ok(()),
                            Err(BlockDownloadVerifyError::DuplicateBlockQueuedForDownload {
                                ..
                            }) => {
                                return Ok(());
                            }
                            Err(error) => self.handle_block_response(Err(error))?,
                        }

                        return Ok(());
                    }

                    self.missing_block_retry_counts.remove(&hash);

                    warn!(
                        ?hash,
                        retry_limit = MISSING_BLOCK_DOWNLOAD_RETRY_LIMIT,
                        "missing sync block retry budget exhausted, restarting sync"
                    );
                    metrics::counter!("sync.missing.block.retry.limit.count").increment(1);
                }

                // No currently-connected peer has the block. Routing to another connected peer
                // won't help, but discarding the whole round (and its already-downloaded blocks)
                // every time the head-of-line block is briefly unavailable is wasteful — it just
                // re-downloads the same range once the peer crawler finds a peer that has it.
                //
                // Instead, keep the in-flight pipeline alive and retry the block after a backoff,
                // giving the crawler time to connect new peers / inventory marks time to expire.
                // Only a block that stays missing for the whole budget (e.g. a bad tip) restarts.
                NotFoundKind::Registry => {
                    metrics::counter!("sync.missing.block.registry.miss.count").increment(1);

                    let retry_count = self.registry_miss_retry_counts.entry(hash).or_default();

                    if *retry_count < MISSING_BLOCK_REGISTRY_RETRY_LIMIT {
                        *retry_count += 1;

                        debug!(
                            ?hash,
                            retry_attempt = *retry_count,
                            retry_limit = MISSING_BLOCK_REGISTRY_RETRY_LIMIT,
                            "required sync block is missing from all current peers, retrying after backoff"
                        );
                        metrics::counter!("sync.missing.block.registry.retry.count").increment(1);

                        // Schedule the retry instead of blocking the loop on an inline `sleep`. While
                        // it's pending, `sync_round` gates new speculative dispatch (head-of-line
                        // priority) and keeps draining, so peers free up before the timer fires and
                        // the block can finally reach one that has it.
                        self.registry_miss_retry.insert(
                            hash,
                            tokio::time::Instant::now() + REGISTRY_MISS_RETRY_BACKOFF,
                        );

                        return Ok(());
                    }

                    self.registry_miss_retry_counts.remove(&hash);
                    self.registry_miss_retry.remove(&hash);

                    warn!(
                        ?hash,
                        retry_limit = MISSING_BLOCK_REGISTRY_RETRY_LIMIT,
                        "required sync block missing from all peers past retry budget, restarting sync"
                    );
                }
            }
        }

        if let Some(hash) = response.as_ref().err().and_then(|error| match error {
            BlockDownloadVerifyError::DownloadFailed { hash, .. }
                if error.not_found_download().is_none() =>
            {
                Some(*hash)
            }
            _ => None,
        }) {
            let retry_count = self.transient_block_retry_counts.entry(hash).or_default();

            if *retry_count < TRANSIENT_BLOCK_DOWNLOAD_RETRY_LIMIT {
                *retry_count += 1;

                info!(
                    ?hash,
                    retry_attempt = *retry_count,
                    retry_limit = TRANSIENT_BLOCK_DOWNLOAD_RETRY_LIMIT,
                    "transient sync block download failed, retrying required block"
                );
                metrics::counter!("sync.transient.block.requeued.count").increment(1);

                match self.downloads.download_and_verify(hash).await {
                    Ok(())
                    | Err(BlockDownloadVerifyError::DuplicateBlockQueuedForDownload { .. }) => {
                        return Ok(())
                    }
                    Err(error) => self.handle_block_response(Err(error))?,
                }

                return Ok(());
            }

            self.transient_block_retry_counts.remove(&hash);

            warn!(
                ?hash,
                retry_limit = TRANSIENT_BLOCK_DOWNLOAD_RETRY_LIMIT,
                peer_request_ceiling = MAX_TRANSIENT_BLOCK_PEER_REQUESTS_PER_SYNC_ROUND,
                "transient sync block download retry budget exhausted, restarting sync"
            );
            metrics::counter!("sync.transient.block.retry.limit.count").increment(1);
        }

        self.handle_block_response(response)?;

        Ok(())
    }

    /// Handles a response to block hash submission, passing through any extra hashes.
    ///
    /// See [`Self::handle_response`] for more details.
    #[allow(unknown_lints)]
    fn handle_hash_response(
        response: Result<IndexSet<block::Hash>, BlockDownloadVerifyError>,
        expose_peer_addresses: bool,
    ) -> Result<IndexSet<block::Hash>, BlockDownloadVerifyError> {
        match response {
            Ok(extra_hashes) => Ok(extra_hashes),
            Err(_) => {
                Self::handle_response(response, expose_peer_addresses).map(|()| IndexSet::new())
            }
        }
    }

    /// Handles a response to a syncer request.
    ///
    /// Returns `Ok` if the request was successful, or if an expected error occurred,
    /// so that the synchronization can continue normally.
    ///
    /// Returns `Err` if an unexpected error occurred, to force the synchronizer to restart.
    #[allow(unknown_lints)]
    fn handle_response<T>(
        response: Result<T, BlockDownloadVerifyError>,
        expose_peer_addresses: bool,
    ) -> Result<(), BlockDownloadVerifyError> {
        match response {
            Ok(_t) => Ok(()),
            Err(error) => {
                // TODO: exit syncer on permanent service errors (NetworkError, VerifierError)
                if Self::should_restart_sync(&error, expose_peer_addresses) {
                    Err(error)
                } else {
                    Ok(())
                }
            }
        }
    }

    /// Returns `true` if the hash is present in the state, and `false`
    /// if the hash is not present in the state.
    pub(crate) async fn state_contains(&mut self, hash: block::Hash) -> Result<bool, Report> {
        Self::state_contains_service(&mut self.state, hash).await
    }

    async fn state_contains_service(state: &mut ZS, hash: block::Hash) -> Result<bool, Report> {
        match state
            .ready()
            .await
            .map_err(|e| eyre!(e))?
            .call(zakura_state::Request::KnownBlock(hash))
            .await
            .map_err(|e| eyre!(e))?
        {
            zs::Response::KnownBlock(loc) => Ok(loc.is_some()),
            _ => unreachable!("wrong response to known block request"),
        }
    }

    fn update_metrics(&mut self) {
        metrics::gauge!("sync.prospective_tips.len",).set(self.prospective_tips.len() as f64);
        metrics::gauge!("sync.downloads.in_flight",).set(self.downloads.in_flight() as f64);
        let phase_counts = self.downloads.phase_counts();
        for (phase, metric) in [
            ("waiting_network", "sync.downloads.waiting_network"),
            ("downloading", "sync.downloads.downloading"),
            ("response_received", "sync.downloads.response_received"),
            ("waiting_verifier", "sync.downloads.waiting_verifier"),
            ("verifying", "sync.downloads.verifying"),
        ] {
            let count = u32::try_from(phase_counts.get(phase).copied().unwrap_or_default())
                .unwrap_or(u32::MAX);
            metrics::gauge!(metric).set(f64::from(count));
        }
    }

    fn trace_sync_snapshot(&self, event: &'static str, reserve: usize) {
        self.downloads.as_ref().get_ref().emit_diagnostic_snapshot(
            event,
            self.latest_chain_tip.best_tip_height(),
            reserve,
            self.prospective_tips.len(),
            self.registry_miss_retry.len(),
        );
    }

    /// Identifies a body that disagrees with its transaction or authorizing data commitments.
    fn is_poisoned_body(error: &RouterError) -> bool {
        use zakura_header_chain::{BodyCommitmentKind, BodyVerificationClass};

        matches!(
            error.body_verification_class(),
            BodyVerificationClass::PayloadMismatch(BodyCommitmentKind::TransactionMerkleRoot)
        ) || matches!(error, RouterError::Block { source }
                if matches!(**source, VerifyBlockError::Transaction(TransactionError::CoinbaseExpiryBlockHeight { .. })))
            || error.is_auth_commitment_mismatch()
    }

    /// Identifies a duplicate whose original commit has no known outcome yet.
    fn is_pending_commit(error: &BlockDownloadVerifyError) -> bool {
        matches!(error, BlockDownloadVerifyError::Invalid { error, .. }
            if matches!(error.duplicate_location(), Some(zs::KnownBlock::Queue | zs::KnownBlock::WriteChannel)))
    }

    /// Identifies the state service's `AwaitUtxo` timeout.
    fn is_utxo_lookup_timeout(error: &BlockDownloadVerifyError) -> bool {
        matches!(
            error,
            BlockDownloadVerifyError::Invalid {
                error: RouterError::Block { source },
                ..
            } if matches!(
                **source,
                VerifyBlockError::Transaction(TransactionError::TransparentInputNotFound)
                    | VerifyBlockError::ParentUnavailable { .. }
            )
        )
    }

    /// Returns the block and parent hashes of a verification failure whose authorizing data
    /// binding is still unconfirmed after the download task waited for the parent.
    fn unconfirmed_binding(error: &BlockDownloadVerifyError) -> Option<(block::Hash, block::Hash)> {
        match error {
            BlockDownloadVerifyError::Invalid {
                error: RouterError::Block { source },
                hash,
                ..
            } => match **source {
                VerifyBlockError::AuthDataUnconfirmed { parent, .. } => Some((*hash, parent)),
                _ => None,
            },
            _ => None,
        }
    }

    /// Returns the block and parent hashes of a UTXO lookup timeout whose parent is not in a
    /// chain that can accept the block.
    fn unavailable_parent(error: &BlockDownloadVerifyError) -> Option<(block::Hash, block::Hash)> {
        match error {
            BlockDownloadVerifyError::Invalid {
                error: RouterError::Block { source },
                hash,
                ..
            } => match **source {
                VerifyBlockError::ParentUnavailable { parent } => Some((*hash, parent)),
                _ => None,
            },
            _ => None,
        }
    }

    /// Identifies the short Tokio timeout; the eight-minute Tower timeout has a different type.
    fn is_post_checkpoint_verify_timeout(error: &BlockDownloadVerifyError) -> bool {
        matches!(
            error,
            BlockDownloadVerifyError::ValidationRequestError { error, .. }
                if error.is::<tokio::time::error::Elapsed>()
        )
    }

    /// Return if the sync should be restarted based on the given error
    /// from the block downloader and verifier stream.
    fn should_restart_sync(e: &BlockDownloadVerifyError, expose_peer_addresses: bool) -> bool {
        let peer = block_error_peer_label(e, expose_peer_addresses);

        match e {
            // The handler drops the block without restarting the round.
            e if Self::unconfirmed_binding(e).is_some() => {
                debug!(error = ?e, %peer, "block binding stays unconfirmed, continuing sync");
                false
            }
            // The retry handler bounds these races without cancelling the parent's commit.
            e if Self::is_utxo_lookup_timeout(e)
                || Self::is_post_checkpoint_verify_timeout(e)
                || Self::is_pending_commit(e) =>
            {
                debug!(error = ?e, %peer, "block verification remains incomplete, continuing sync");
                false
            }
            // Structural matches: downcasts
            BlockDownloadVerifyError::Invalid { error, .. } if error.is_duplicate_request() => {
                debug!(error = ?e, %peer, "block was already verified or committed, possibly from a previous sync run, continuing");
                false
            }
            BlockDownloadVerifyError::Invalid { error, .. }
                if Self::is_duplicate_finalized_error(error) =>
            {
                debug!(
                    error = ?e,
                    %peer,
                    "block was already finalized, possibly from a previous sync run, continuing"
                );
                false
            }

            // Structural matches: direct
            BlockDownloadVerifyError::CancelledDuringDownload { .. }
            | BlockDownloadVerifyError::CancelledDuringVerification { .. } => {
                debug!(error = ?e, %peer, "block verification was cancelled, continuing");
                false
            }
            BlockDownloadVerifyError::BehindTipHeightLimit { .. } => {
                debug!(
                    error = ?e,
                    %peer,
                    "block height is behind the current state tip, \
                     assuming the syncer will eventually catch up to the state, continuing"
                );
                false
            }
            BlockDownloadVerifyError::BelowMinimumWork { .. } => {
                debug!(
                    error = ?e,
                    %peer,
                    "block target is easier than the Mainnet admission floor, continuing sync"
                );
                false
            }
            BlockDownloadVerifyError::AboveLookaheadHeightLimit { .. } => {
                debug!(
                    error = ?e,
                    %peer,
                    "block height is above the lookahead limit, \
                     dropping the block and continuing sync"
                );
                false
            }
            BlockDownloadVerifyError::InvalidHeight { .. } => {
                debug!(
                    error = ?e,
                    %peer,
                    "block has no valid height, \
                     dropping the block and continuing sync"
                );
                false
            }
            BlockDownloadVerifyError::TipChildHeightMismatch { .. } => {
                // Only reached once the requeue budget is exhausted: the required hash still
                // hasn't produced a usable body, so restart to get fresh tips and peers rather
                // than leaving the newest block unresolved.
                warn!(
                    error = ?e,
                    %peer,
                    "peers kept supplying a poisoned body for our tip child, restarting sync"
                );
                true
            }
            BlockDownloadVerifyError::DuplicateBlockQueuedForDownload { .. } => {
                debug!(
                    error = ?e,
                    %peer,
                    "queued duplicate block hash for download, \
                     assuming the syncer will eventually resolve duplicates, continuing"
                );
                false
            }

            BlockDownloadVerifyError::DownloadFailed { .. }
                if e.not_found_download_hash().is_some() =>
            {
                warn!(
                    error = ?e,
                    %peer,
                    "required sync block was not found after retries, restarting sync"
                );
                true
            }

            _ => {
                // download_and_verify downcasts errors from the block verifier
                // into VerifyChainError, and puts the result inside one of the
                // BlockDownloadVerifyError enumerations. This downcast could
                // become incorrect e.g. after some refactoring, and it is difficult
                // to write a test to check it. The test below is a best-effort
                // attempt to catch if that happens and log it.
                //
                // TODO: add a proper test and remove this
                // https://github.com/ZcashFoundation/zebra/issues/2909
                let err_str = format!("{e:?}");
                if err_str.contains("NotFound") {
                    error!(?e, %peer,
                        "a BlockDownloadVerifyError that should have been filtered out was detected, \
                        which possibly indicates a programming error in the downcast inside \
                        zakurad::components::sync::downloads::Downloads::download_and_verify"
                    )
                }

                warn!(?e, %peer, "error downloading and verifying block");
                true
            }
        }
    }
}

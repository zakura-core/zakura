//! A download stream that handles gossiped blocks from peers.

use std::{
    collections::HashMap,
    future::Future,
    net::IpAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use futures::{
    future::{BoxFuture, FutureExt, TryFutureExt},
    ready,
    stream::{FuturesUnordered, Stream},
};
use pin_project::pin_project;
use tokio::{
    sync::{mpsc, oneshot, Mutex, Notify},
    task::JoinHandle,
};
use tower::{Service, ServiceExt};
use tracing::Instrument;

use zakura_chain::{
    block::{self, HeightDiff},
    chain_tip::ChainTip,
    parameters::Network,
};
use zakura_jsonl_trace::{saturating_micros, JsonlDisplay, JsonlEventEmitter};
use zakura_network::{self as zn, PeerSocketAddr};
use zakura_node_services::block_memory::BlockHandle;
use zakura_rpc::{PendingBlockRegistry, PendingBlockResolution};
use zakura_state as zs;

use crate::components::{
    auth_download_height::tip_child_mismatch,
    download_work::has_sufficient_work,
    sync::{lookahead_limit_multiplier, MIN_CONCURRENCY_LIMIT},
};

type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// The longest an announcement waits for local verification before seeking download admission.
///
/// Verifying the local body normally takes well under a second. If it takes longer than this,
/// downloading and verifying a peer's copy in parallel is the safer way to get the block.
const LOCAL_SUBMISSION_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// Bounds local-submission waiters, including those waiting for download admission.
const MAX_LOCAL_SUBMISSION_WAITS: usize = 16;

/// Waits up to [`LOCAL_SUBMISSION_WAIT`] for this node's own submission of a block to be
/// verified, and returns whether it committed. A submission that fails, is abandoned, or is
/// still being verified returns false, so the caller downloads the block.
async fn local_submission_committed(
    hash: block::Hash,
    resolution: PendingBlockResolution,
    trace: &JsonlEventEmitter,
) -> bool {
    let started = tokio::time::Instant::now();
    let verdict = tokio::time::timeout(LOCAL_SUBMISSION_WAIT, resolution.committed()).await;
    let elapsed = started.elapsed();
    let outcome = match verdict {
        Ok(true) => "committed",
        Ok(false) => "failed",
        Err(_) => "unresolved",
    };
    metrics::counter!("gossip.local_submission.waited", "outcome" => outcome).increment(1);
    metrics::histogram!("gossip.local_submission.wait.duration_seconds", "outcome" => outcome)
        .record(elapsed.as_secs_f64());
    trace.emit_event(|| LocalSubmissionWait {
        event: "local_submission_wait_finished",
        hash: JsonlDisplay(&hash),
        elapsed_us: saturating_micros(elapsed),
        outcome,
    });
    verdict == Ok(true)
}

/// A completed gossip wait for a local submission, joined to download traces by block hash.
#[derive(serde::Serialize)]
struct LocalSubmissionWait<'a> {
    event: &'static str,
    hash: JsonlDisplay<'a, block::Hash>,
    elapsed_us: u64,
    outcome: &'static str,
}

zakura_jsonl_trace::impl_jsonl_trace_event!(
    LocalSubmissionWait<'_>,
    zn::zakura::COMMIT_STATE_TABLE
);

/// A gossiped block claims our best tip as its parent, but its coinbase height is not one
/// above the tip height.
///
/// V5+ coinbase `scriptSig`s are not covered by the mined transaction ID, the transaction
/// merkle root, or the block hash, so a peer can rewrite the claimed height of an otherwise
/// canonical body without changing the advertised hash. A tip child's real height is known
/// from our own committed tip, so a mismatch is definitively a poisoned body.
///
/// This is a distinct type rather than a string error so [`super::Inbound`] can score the
/// supplying peer for it.
#[derive(Copy, Clone, Debug, thiserror::Error)]
#[error("gossiped tip child claimed height {height:?} instead of {expected_height:?}: {hash:?}")]
pub struct GossipedTipChildHeightMismatch {
    pub height: block::Height,
    pub expected_height: block::Height,
    pub hash: block::Hash,

    /// Whether the body answered a parent recovery rather than an advertised download.
    ///
    /// A failed recovery is left to the syncer, so it stays within [`MAX_PARENT_RECOVERIES`].
    pub parent_recovery: bool,
}

/// The height claimed by this body is outside the local gossip admission window.
#[derive(Debug, thiserror::Error)]
enum GossipHeightWindowError {
    #[error("gossiped block height too far ahead")]
    Ahead,
    #[error("gossiped block height behind the finalized tip")]
    Behind,
}

/// Source key used for inbound block download ordering.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum AdvertiserSource {
    /// Legacy TCP peers are ordered per IP address, preserving existing source attribution.
    LegacyIp(IpAddr),

    /// Zakura peers are ordered per authenticated peer id.
    Zakura(zn::zakura::ZakuraPeerId),
}

impl From<zn::PeerSource> for AdvertiserSource {
    fn from(source: zn::PeerSource) -> Self {
        match source {
            zn::PeerSource::LegacySocket(addr) => Self::LegacyIp(addr.ip()),
            zn::PeerSource::Zakura(peer_id) => Self::Zakura(peer_id),
        }
    }
}

impl AdvertiserSource {
    fn max_in_flight(&self, global_limit: usize) -> usize {
        match self {
            Self::LegacyIp(_) => 1,
            // Authenticated Zakura peers get a per-peer slice of the global queue
            // rather than the whole thing, so one peer cannot monopolize inbound
            // block gossip admission. Never exceed the global limit on small queues.
            Self::Zakura(_) => MAX_INBOUND_BLOCK_CONCURRENCY_PER_PEER.min(global_limit),
        }
    }
}

fn peer_source_log_label(source: &zn::PeerSource, expose_peer_addresses: bool) -> String {
    match source {
        zn::PeerSource::LegacySocket(addr) if expose_peer_addresses => {
            format!("legacy:{}", addr.remove_socket_addr_privacy())
        }
        zn::PeerSource::LegacySocket(_) => "legacy:redacted".to_string(),
        zn::PeerSource::Zakura(peer_id) => format!("zakura:{peer_id:?}"),
    }
}

/// The handle of a spawned download and verify task.
type DownloadHandle =
    JoinHandle<Result<block::Hash, (BoxError, block::Hash, Option<PeerSocketAddr>)>>;

/// Why a block is being downloaded.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum DownloadKind {
    /// A peer advertised the block, or a poisoned advertised block is being re-requested.
    Advertised,

    /// An advertised child revealed that this block, its parent, is missing.
    ///
    /// A recovered parent never recovers its own parent: one hop closes the gap between a new
    /// tip and its child, and deeper gaps belong to the syncer.
    ParentRecovery,
}

#[derive(Clone, Debug)]
struct DownloadTask {
    hash: block::Hash,
    download_source: Option<zn::PeerSource>,
    advertiser: Option<AdvertiserSource>,
    kind: DownloadKind,
    /// The block's body, if the source pushed it. The task then skips the download.
    pushed: Option<BlockHandle>,
}

/// What happened when an advertised child revealed that its parent is missing.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum ParentRecovery {
    /// The downloads stream has shut down.
    Closed,

    /// The parent already has an inbound download, which the child now waits on.
    Attached,

    /// A recovery download for the parent was started.
    Requested,

    /// [`MAX_PARENT_RECOVERIES`] recoveries are already in flight.
    TooManyRecoveries,

    /// A recovery charged to the child's advertiser is already in flight.
    SourceRecoveryInFlight,

    /// The inbound queue is at capacity.
    FullQueue,

    /// The child's header fails the proof of work checks, so it did not start a recovery.
    InvalidProofOfWork,
}

impl ParentRecovery {
    fn metric_label(self) -> &'static str {
        match self {
            Self::Closed => "closed",
            Self::Attached => "attached",
            Self::Requested => "requested",
            Self::TooManyRecoveries => "too_many_recoveries",
            Self::SourceRecoveryInFlight => "source_recovery_in_flight",
            Self::FullQueue => "full_queue",
            Self::InvalidProofOfWork => "invalid_proof_of_work",
        }
    }
}

/// The maximum number of concurrent inbound download and verify tasks.
/// Also used as the maximum lookahead limit, before block verification.
///
/// We expect the syncer to download and verify checkpoints, so this bound
/// can be small.
///
/// ## Security
///
/// The maximum block size is 2 million bytes. A deserialized malicious
/// block with ~225_000 transparent outputs can take up 9MB of RAM.
/// The total queue bound is `MAX_INBOUND_CONCURRENCY * 9 MB`. Admission is
/// bounded globally by [`Downloads::full_verify_concurrency_limit`], deduped by
/// block hash, and bounded per advertiser source. Legacy TCP sources keep the
/// historical one-in-flight per-IP bound; authenticated Zakura sources are bounded
/// per peer id by [`MAX_INBOUND_BLOCK_CONCURRENCY_PER_PEER`], so a single Zakura
/// peer cannot fill the global queue with distinct gossiped hashes and deny
/// admission to honest peers (the block-gossip analogue of the mempool fix for
/// `GHSA-4fc2-h7jh-287c`). Admitted same-source downloads fetch block bodies promptly, then
/// wait on a fair source-local gate before verification. This preserves
/// source-local commit order without needing a later inbound request to drain a
/// passive queue.
/// (See #1880 for more details.)
///
/// Malicious blocks will eventually timeout or fail contextual validation.
/// Once validation fails, the block is dropped, and its memory is deallocated.
pub const MAX_INBOUND_CONCURRENCY: usize = 200;

/// The maximum number of concurrent inbound block download tasks attributable to
/// a single authenticated Zakura advertiser.
///
/// Caps how many slots of [`MAX_INBOUND_CONCURRENCY`] (or the configured
/// `full_verify_concurrency_limit`) one Zakura peer's gossiped block hashes can
/// occupy, so a single peer cannot saturate the global queue with distinct hashes
/// and deny gossip-path block admission to honest peers. This mirrors the mempool
/// per-peer cap added for `GHSA-4fc2-h7jh-287c`. Legacy TCP sources keep their
/// historical one-in-flight per-IP bound; crawler/sync-driven downloads have no
/// advertiser source and are not counted against this cap.
pub const MAX_INBOUND_BLOCK_CONCURRENCY_PER_PEER: usize = 5;

/// The maximum number of times a gossiped block hash is re-requested after a peer supplies a
/// body whose coinbase height contradicts our own tip.
///
/// A poisoned response satisfies the gossip request without delivering a usable block, and it
/// occupies the per-hash dedupe slot while it is outstanding — so honest peers' `inv`s for the
/// same hash were already dropped as [`DownloadAction::AlreadyQueued`]. Without a re-request the
/// block waits for the syncer's next round, which is the delay this attack aims to cause.
///
/// The re-request is bounded because it can be poisoned in turn: the supplying peer's ban is
/// queued rather than applied immediately, so a replacement request can still route back to it.
pub const POISONED_GOSSIP_BLOCK_RETRY_LIMIT: usize = 3;

/// Returns the highest gossiped block height accepted above `tip_height`.
///
/// The configured limit counts blocks, so this height window scales with the
/// target spacing at the tip, like the syncer's lookahead limit. The queue
/// capacity stays unscaled, because [`MAX_INBOUND_CONCURRENCY`] bounds its RAM.
pub(crate) fn max_lookahead_height(
    network: &Network,
    tip_height: Option<block::Height>,
    full_verify_concurrency_limit: usize,
) -> block::Height {
    if let Some(tip_height) = tip_height {
        let lookahead = HeightDiff::try_from(
            full_verify_concurrency_limit * lookahead_limit_multiplier(network, tip_height),
        )
        .expect("fits in HeightDiff");
        (tip_height + lookahead).expect("tip is much lower than Height::MAX")
    } else {
        let genesis_lookahead =
            u32::try_from(full_verify_concurrency_limit - 1).expect("fits in u32");
        block::Height(genesis_lookahead)
    }
}

/// The action taken in response to a peer's gossiped block hash.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum DownloadAction {
    /// The block hash was accepted for a local-submission wait or download and verification.
    AddedToQueue,

    /// The block hash is already queued. During a push, one other peer's announcement is
    /// retained for a replacement download if the pushed body fails.
    ///
    /// Another peer has already gossiped the same hash to us.
    AlreadyQueued,

    /// The queue is at capacity, so this request was ignored.
    ///
    /// The sync service should discover this block later, when we are closer
    /// to the tip. The queue's capacity is [`Downloads::full_verify_concurrency_limit`].
    FullQueue,

    /// The advertiser already has its maximum downloads in flight, so the hash waits until one
    /// of them finishes, replacing any hash that advertiser already had waiting.
    ///
    /// A peer often announces a block while its previous block still verifies. Dropping that
    /// announcement left the block to the syncer's next round. Keeping only the newest hash
    /// costs no queue capacity, and a skipped block in between is the newest block's missing
    /// parent, which its download recovers.
    Deferred,
}

/// Per-hash re-request budgets for gossiped blocks rejected as poisoned, scoped to one tip.
///
/// The counts and the tip they belong to are paired here because neither is meaningful alone:
/// a count only bounds anything while it is read against the tip it was recorded under.
///
/// # Lifetime
///
/// An exhausted budget is *not* released on exhaustion. Doing so would re-arm it, letting a peer
/// buy a fresh set of re-requests by poisoning the same hash again. Budgets are released in
/// exactly two places:
///
/// - [`Self::release`], when the block is finally downloaded — the only outcome that means the
///   budget did its job.
/// - [`Self::consume`], for *every* hash, on the first call after the tip moves.
///
/// The second is what actually bounds the map, because gossip usually is not the path that
/// resolves the block: exhaustion explicitly leaves it to the syncer, whose downloads never
/// reach [`Self::release`]. It is sound because this check only ever fires for children of the
/// current tip, so an entry recorded under an older tip could never be read again.
///
/// That is also why a tip change cannot re-arm an exhausted budget: once the tip moves, the
/// exhausted hash is no longer a tip child and can never produce a mismatch, so its fresh budget
/// is unreachable. The one exception is a reorg back to the original tip, which costs the
/// attacker further bannable addresses to exploit.
///
/// The clear is lazy — it happens on the next rejection, not when the tip moves — so a node whose
/// attacker has stopped keeps one tip's worth of entries until the next rejection or process exit.
#[derive(Debug, Default)]
struct PoisonedRetryBudgets {
    /// Re-requests already spent, keyed by block hash.
    counts: HashMap<block::Hash, usize>,

    /// The tip [`Self::counts`] is scoped to.
    tip: Option<block::Hash>,
}

impl PoisonedRetryBudgets {
    /// Spends one re-request from `hash`'s budget under `tip_hash`, returning the attempt number.
    ///
    /// Returns `None` when the budget is exhausted, leaving the block to the syncer. Discards
    /// every budget first if `tip_hash` differs from the one they were recorded under.
    fn consume(&mut self, hash: block::Hash, tip_hash: Option<block::Hash>) -> Option<usize> {
        if self.tip != tip_hash {
            self.counts.clear();
            self.tip = tip_hash;
        }

        let spent = self.counts.entry(hash).or_default();

        if *spent >= POISONED_GOSSIP_BLOCK_RETRY_LIMIT {
            return None;
        }

        *spent += 1;

        Some(*spent)
    }

    /// Releases `hash`'s budget, because the block was downloaded.
    fn release(&mut self, hash: &block::Hash) {
        self.counts.remove(hash);
    }
}

/// The maximum number of parent recovery downloads in flight at once.
///
/// A child of the newest tip normally reveals at most one missing parent, and a short fork race
/// a couple more. Each recovery also takes an inbound queue slot, and each advertiser can have
/// only one recovery charged to it, so children with unavailable parents cannot turn into
/// unbounded requests.
pub const MAX_PARENT_RECOVERIES: usize = 4;

/// The farthest above the tip an advertised child can be while still recovering its parent.
///
/// A child two blocks above the tip is missing exactly one block, its parent. Larger gaps need
/// more than one hop, which is the syncer's job.
const MAX_PARENT_RECOVERY_CHILD_HEIGHT_ABOVE_TIP: HeightDiff = 2;

/// Admission bookkeeping, shared by the [`Downloads`] stream and its download tasks.
///
/// Tasks need it because a downloaded child is the first point where a missing parent becomes
/// known, and the parent's download must be deduplicated against every other inbound download.
#[derive(Debug, Default)]
struct Admission {
    /// The downloads stream has shut down and accepts no further recoveries.
    closed: bool,

    /// Local submissions being awaited without reserving download or per-source capacity, with
    /// the source each one would download from.
    local_waits: HashMap<block::Hash, (oneshot::Sender<()>, Arc<()>, Option<AdvertiserSource>)>,

    /// Wakes resolved local waiters when a download releases capacity.
    capacity_changed: Arc<Notify>,

    /// Cancellation handles for admitted tasks, keyed by block hash. The optional source is
    /// recorded so completion can clear [`Self::source_counts`] and [`Self::source_locks`].
    ///
    /// Every admitted task has exactly one entry, so this is the inbound queue.
    cancel_handles: HashMap<block::Hash, (oneshot::Sender<()>, Option<AdvertiserSource>)>,

    /// One deferred announcement per in-flight push. A failed push transfers its slot to
    /// this download, so an untrusted body cannot consume another peer's announcement.
    pushes: HashMap<block::Hash, PendingPush>,

    /// One sender per in-flight download. It hands the download the first body that a peer
    /// pushes for the same hash, so the push is verified instead of dropped.
    pushed_copies: HashMap<block::Hash, oneshot::Sender<PushedCopy>>,

    /// Fair source-local verification gates for admitted downloads.
    ///
    /// Tasks are spawned immediately, but same-source tasks must acquire this gate
    /// before committing a downloaded block to the verifier.
    source_locks: HashMap<AdvertiserSource, Arc<Mutex<()>>>,

    /// Number of admitted tasks, active or waiting, per source.
    source_counts: HashMap<AdvertiserSource, usize>,

    /// The newest hash each source announced at its in-flight limit, with the peer to fetch it
    /// from. See [`DownloadAction::Deferred`].
    deferred: HashMap<AdvertiserSource, (block::Hash, Option<zn::PeerSource>)>,

    /// Parent recovery downloads in flight, keyed by parent hash, with the advertiser of the
    /// child that requested each one.
    ///
    /// Recoveries are not counted in [`Self::source_counts`] and do not take a source lock: the
    /// waiting child already holds its advertiser's slot and lock, so charging the parent to
    /// them would refuse or deadlock the very download the child is waiting for.
    parent_recoveries: HashMap<block::Hash, Option<AdvertiserSource>>,
}

#[derive(Debug)]
struct PendingPush {
    source: Option<zn::PeerSource>,
    /// The outer option records whether another peer announced the hash; the inner option
    /// selects that peer, or inventory routing when its source is unavailable.
    announcement: Option<Option<zn::PeerSource>>,
}

impl Admission {
    fn queue_len(&self) -> usize {
        self.cancel_handles.len()
    }

    /// Releases everything held by the task for `hash`.
    ///
    /// The task calls this as it finishes. The stream only runs when the next inbound request
    /// polls it, and until then a stale entry would misdirect other tasks' parent recoveries.
    fn release(&mut self, hash: &block::Hash) {
        self.parent_recoveries.remove(hash);
        self.pushes.remove(hash);
        self.pushed_copies.remove(hash);

        if let Some((_, Some(source))) = self.cancel_handles.remove(hash) {
            let source_count = self
                .source_counts
                .get_mut(&source)
                .expect("source count is inserted when a download task is admitted");
            *source_count = source_count
                .checked_sub(1)
                .expect("source count is positive while a download task is admitted");

            if *source_count == 0 {
                self.source_counts.remove(&source);
                self.source_locks.remove(&source);
            }
        }
        self.capacity_changed.notify_waiters();
    }
}

/// Spawns download and verify tasks, and admits the parent recoveries they ask for.
///
/// Each task holds a clone, so a downloaded child can start its parent's download through the
/// same admission and spawn path as an advertised block, without waiting for the stream to be
/// polled.
#[derive(Debug)]
struct TaskSpawner<ZN, ZV, ZS> {
    /// The configured full verification concurrency limit, after applying the minimum limit.
    full_verify_concurrency_limit: usize,

    /// A service that forwards requests to connected peers, and returns their
    /// responses.
    network: ZN,

    /// A service that verifies downloaded blocks.
    verifier: ZV,

    /// A service that manages cached blockchain state.
    state: ZS,

    /// Allows efficient access to the best tip of the blockchain.
    latest_chain_tip: zs::LatestChainTip,

    /// The network whose target spacing scales the gossip lookahead window.
    chain_network: Network,

    admission: Arc<std::sync::Mutex<Admission>>,

    /// Hands handles of tasks spawned by other tasks to the stream, which collects their
    /// results.
    spawned_sender: mpsc::UnboundedSender<DownloadHandle>,

    /// Whether an advertised block can also be requested from a second announcer expected to
    /// deliver it sooner.
    second_block_request: bool,
    misbehavior: zn::MisbehaviorReporter,
    /// Blocks this node is verifying from its own submissions, before they commit.
    pending_blocks: PendingBlockRegistry,

    /// Completed local-submission waits, using the node's existing bounded trace writer.
    trace: JsonlEventEmitter,
}

impl<ZN: Clone, ZV: Clone, ZS: Clone> Clone for TaskSpawner<ZN, ZV, ZS> {
    fn clone(&self) -> Self {
        Self {
            full_verify_concurrency_limit: self.full_verify_concurrency_limit,
            network: self.network.clone(),
            verifier: self.verifier.clone(),
            state: self.state.clone(),
            latest_chain_tip: self.latest_chain_tip.clone(),
            chain_network: self.chain_network.clone(),
            admission: self.admission.clone(),
            spawned_sender: self.spawned_sender.clone(),
            second_block_request: self.second_block_request,
            misbehavior: self.misbehavior.clone(),
            pending_blocks: self.pending_blocks.clone(),
            trace: self.trace.clone(),
        }
    }
}

/// Manages download and verification of blocks gossiped to this peer.
#[pin_project(PinnedDrop)]
#[derive(Debug)]
pub struct Downloads<ZN, ZV, ZS>
where
    ZN: Service<zn::Request, Response = zn::Response, Error = BoxError> + Send + Clone + 'static,
    ZN::Future: Send,
    ZV: Service<zakura_consensus::Request, Response = block::Hash, Error = BoxError>
        + Send
        + Clone
        + 'static,
    ZV::Future: Send,
    ZS: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    ZS::Future: Send,
{
    /// Whether legacy peer address labels in logs are unredacted.
    expose_peer_addresses: bool,

    /// Admits and spawns download tasks.
    spawner: TaskSpawner<ZN, ZV, ZS>,

    /// Local-submission waiters and active block download and verify tasks.
    #[pin]
    pending: FuturesUnordered<DownloadHandle>,

    /// Tasks spawned by other tasks, waiting to be moved into [`Self::pending`].
    spawned_receiver: mpsc::UnboundedReceiver<DownloadHandle>,

    /// Re-request budgets for gossiped hashes whose body was rejected as poisoned.
    poisoned_retries: PoisonedRetryBudgets,
}

#[pin_project::pinned_drop]
impl<ZN, ZV, ZS> PinnedDrop for Downloads<ZN, ZV, ZS>
where
    ZN: Service<zn::Request, Response = zn::Response, Error = BoxError> + Send + Clone + 'static,
    ZN::Future: Send,
    ZV: Service<zakura_consensus::Request, Response = block::Hash, Error = BoxError>
        + Send
        + Clone
        + 'static,
    ZV::Future: Send,
    ZS: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    ZS::Future: Send,
{
    fn drop(self: Pin<&mut Self>) {
        let mut admission = self.spawner.admission();
        // Tasks retain the admission state, so the stream must cancel them explicitly.
        admission.closed = true;
        admission.cancel_handles.clear();
        admission.local_waits.clear();
        admission.deferred.clear();
        admission.capacity_changed.notify_waiters();
    }
}

impl<ZN, ZV, ZS> Stream for Downloads<ZN, ZV, ZS>
where
    ZN: Service<zn::Request, Response = zn::Response, Error = BoxError> + Send + Clone + 'static,
    ZN::Future: Send,
    ZV: Service<zakura_consensus::Request, Response = block::Hash, Error = BoxError>
        + Send
        + Clone
        + 'static,
    ZV::Future: Send,
    ZS: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    ZS::Future: Send,
{
    type Item = Result<block::Hash, (BoxError, Option<PeerSocketAddr>)>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Option<Self::Item>> {
        let mut this = self.project();

        // Collect tasks spawned by other tasks first, so a stream whose own tasks have all
        // finished still yields their results. This also registers a wakeup for later ones.
        while let Poll::Ready(Some(handle)) = this.spawned_receiver.poll_recv(cx) {
            this.pending.push(handle);
        }

        // CORRECTNESS
        //
        // The current task must be scheduled for wakeup every time we return
        // `Poll::Pending`.
        //
        // If no download and verify tasks have exited since the last poll, this
        // task is scheduled for wakeup when the next task becomes ready.
        //
        // TODO: this would be cleaner with poll_map (#2693)
        if let Some(join_result) = ready!(this.pending.as_mut().poll_next(cx)) {
            let result = match join_result.expect("block download and verify tasks must not panic")
            {
                Ok(hash) => {
                    // The block finally arrived, so its poisoned-retry budget is spent.
                    this.poisoned_retries.release(&hash);
                    Ok(hash)
                }
                Err((e, _hash, advertiser_addr)) => Err((e, advertiser_addr)),
            };
            Poll::Ready(Some(result))
        } else {
            Poll::Ready(None)
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.pending.size_hint()
    }
}

impl<ZN, ZV, ZS> Downloads<ZN, ZV, ZS>
where
    ZN: Service<zn::Request, Response = zn::Response, Error = BoxError> + Send + Clone + 'static,
    ZN::Future: Send,
    ZV: Service<zakura_consensus::Request, Response = block::Hash, Error = BoxError>
        + Send
        + Clone
        + 'static,
    ZV::Future: Send,
    ZS: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    ZS::Future: Send,
{
    /// Initialize a new download stream with the provided `network`, `verifier`, and `state` services.
    /// The `latest_chain_tip` must be linked to the provided `state` service.
    ///
    /// The [`Downloads`] stream is agnostic to the network policy, so retry and
    /// timeout limits should be applied to the `network` service passed into
    /// this constructor.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        misbehavior: zn::MisbehaviorReporter,
        full_verify_concurrency_limit: usize,
        expose_peer_addresses: bool,
        network: ZN,
        verifier: ZV,
        state: ZS,
        latest_chain_tip: zs::LatestChainTip,
        chain_network: Network,
    ) -> Self {
        // The syncer already warns about the minimum.
        let full_verify_concurrency_limit =
            full_verify_concurrency_limit.clamp(MIN_CONCURRENCY_LIMIT, MAX_INBOUND_CONCURRENCY);

        let (spawned_sender, spawned_receiver) = mpsc::unbounded_channel();

        Self {
            expose_peer_addresses,
            spawner: TaskSpawner {
                full_verify_concurrency_limit,
                network,
                verifier,
                state,
                latest_chain_tip,
                chain_network,
                admission: Arc::default(),
                spawned_sender,
                second_block_request: false,
                misbehavior,
                pending_blocks: PendingBlockRegistry::default(),
                trace: JsonlEventEmitter::noop(),
            },
            pending: FuturesUnordered::new(),
            spawned_receiver,
            poisoned_retries: PoisonedRetryBudgets::default(),
        }
    }

    /// Lets an advertised block that has not arrived yet also be requested from another peer that
    /// announced it, when the peer set expects that peer to deliver it sooner (see
    /// [`zn::Request::BlockByHashHedge`]). The first eligible copy goes to verification. A
    /// body-specific rejection can use the other dispatched copy. Parent recoveries send one request.
    pub fn with_second_block_request(mut self, enabled: bool) -> Self {
        self.spawner.second_block_request = enabled;
        self
    }

    /// Shares the registry of this node's own submissions that are still being verified, so a
    /// peer's copy of one is only downloaded if the local submission fails.
    pub fn with_pending_blocks(mut self, pending_blocks: PendingBlockRegistry) -> Self {
        self.spawner.pending_blocks = pending_blocks;
        self
    }

    /// Records completed local-submission waits in the existing commit-state trace table.
    pub fn with_trace(mut self, trace: JsonlEventEmitter) -> Self {
        self.spawner.trace = trace;
        self
    }

    /// Re-request a gossiped block whose body was rejected as poisoned, from any peer.
    ///
    /// The replacement is requested without a download source, so it routes through the peer
    /// set's inventory rather than back to the peer that supplied the poisoned body. That peer's
    /// ban is only queued at this point, so the request can still reach it — hence the
    /// [`POISONED_GOSSIP_BLOCK_RETRY_LIMIT`] budget, which is consumed per hash.
    ///
    /// Returns `None` once the budget for `hash` is exhausted, leaving the block to the syncer.
    /// Exhaustion is sticky for as long as the entry lives: a peer cannot buy a fresh set of
    /// re-requests by poisoning the same hash again.
    ///
    /// Budgets are scoped to the tip they were recorded against, and dropped on the first
    /// rejection after the tip moves — the clear is lazy, so if the attack simply stops, one
    /// tip's worth of entries stays resident until the next rejection or process exit. That is
    /// the natural lifetime: this check only ever fires for children of the *current* tip, so an
    /// entry from an older tip could never be consulted again. It also bounds the map without
    /// relying on the gossip path resolving the block, which it usually does not — the syncer
    /// commonly downloads it instead, which is what exhaustion explicitly asks for, and the
    /// syncer's downloads never reach the release point in this stream's `poll_next`.
    ///
    /// Clearing on a tip change is not a way to re-arm an exhausted budget. Once the tip moves,
    /// the exhausted hash is no longer a child of it, so it can never produce a mismatch again
    /// and its fresh budget is unreachable. The one exception is a reorg back to the original
    /// tip, which costs the attacker further bannable addresses to exploit.
    ///
    /// The tip is read here, not when the body was rejected, so the two can disagree — most often
    /// because the syncer committed that very block in between. The consequences are contained:
    /// the entry is filed under a tip the hash is not a child of, where it is dead weight until
    /// the next clear, and the replacement download is dispatched for a block that may already be
    /// committed. The latter is benign only because `download_and_verify` queries the state for
    /// the block before issuing any network request, so it short-circuits without touching a
    /// peer. That ordering is a real dependency of this design.
    ///
    /// Returns the [`DownloadAction`] otherwise. The queue bounds can refuse the replacement, in
    /// which case the budget is spent without dispatching anything; that case is logged here, so
    /// callers do not need to inspect the result.
    pub fn retry_poisoned(&mut self, hash: block::Hash) -> Option<DownloadAction> {
        // The tip is read here, later than the rejection read it, so the two can disagree —
        // usually because the syncer committed the block in between. See the method docs.
        let tip_hash = self.spawner.latest_chain_tip.best_tip_hash();

        let Some(retry_attempt) = self.poisoned_retries.consume(hash, tip_hash) else {
            warn!(
                ?hash,
                retry_limit = POISONED_GOSSIP_BLOCK_RETRY_LIMIT,
                "poisoned gossip block retry budget exhausted, leaving the block to the syncer"
            );
            metrics::counter!("gossip.poisoned.block.retry.limit.count").increment(1);

            return None;
        };

        // Report what actually happened, not what was attempted: the replacement can be refused
        // by the queue bounds, which spends the budget without dispatching anything.
        let action = self.download_and_verify(hash, None);

        match action {
            DownloadAction::AddedToQueue => {
                info!(
                    ?hash,
                    retry_attempt,
                    retry_limit = POISONED_GOSSIP_BLOCK_RETRY_LIMIT,
                    "gossiped block body was poisoned, re-requesting the block from another peer"
                );
                metrics::counter!("gossip.poisoned.block.requeued.count").increment(1);
            }
            DownloadAction::AlreadyQueued
            | DownloadAction::FullQueue
            | DownloadAction::Deferred => {
                warn!(
                    ?hash,
                    ?action,
                    retry_attempt,
                    retry_limit = POISONED_GOSSIP_BLOCK_RETRY_LIMIT,
                    "poisoned gossip block re-request was refused, \
                     spending the retry budget without dispatching"
                );
                metrics::counter!("gossip.poisoned.block.requeue.refused.count").increment(1);
            }
        }

        Some(action)
    }

    /// Wait for a matching local submission, or queue a block for download and verification.
    /// Local waits use a separate bounded set and reserve no download capacity. Once the
    /// verdict fails or times out, they seek admission without waiting for another announcement.
    ///
    /// When `download_source` is `Some`, the block request is directed to that
    /// source. Admission is still controlled by the global queue bound and
    /// per-hash dedupe, so valid consecutive blocks from one source are not
    /// dropped solely because an earlier block is still being verified.
    ///
    /// If the downloaded block's parent is missing, the task recovers it: see
    /// [`TaskSpawner::recover_parent`].
    pub fn download_and_verify(
        &mut self,
        hash: block::Hash,
        download_source: Option<zn::PeerSource>,
    ) -> DownloadAction {
        self.queue(hash, download_source, None)
    }

    /// Queues `block`, which `source` pushed without advertising it, for verification.
    ///
    /// Admission and the checks before verification are those of [`Self::download_and_verify`],
    /// but the task skips the download. A concurrent announcement from another peer is retained
    /// until the push finishes: failure transfers the slot to one ordinary download, and
    /// success discards the announcement. An `inv` from the same known source does not arm recovery.
    pub fn verify_pushed(
        &mut self,
        block: BlockHandle,
        source: Option<zn::PeerSource>,
    ) -> DownloadAction {
        self.queue(block.hash(), source, Some(block))
    }

    /// Queues `hash` for verification, downloading it unless `pushed` holds its body.
    #[instrument(
        skip(self, hash, download_source, pushed),
        fields(hash = %hash, source = tracing::field::Empty)
    )]
    fn queue(
        &mut self,
        hash: block::Hash,
        download_source: Option<zn::PeerSource>,
        pushed: Option<BlockHandle>,
    ) -> DownloadAction {
        let source_label = download_source
            .as_ref()
            .map(|source| peer_source_log_label(source, self.expose_peer_addresses))
            .unwrap_or_else(|| "none".to_string());
        tracing::Span::current().record("source", source_label.as_str());

        let full_verify_concurrency_limit = self.spawner.full_verify_concurrency_limit;
        let mut admission = self.spawner.admission();
        let queue_len = admission.queue_len();

        if admission.cancel_handles.contains_key(&hash) || admission.local_waits.contains_key(&hash)
        {
            let pushed_copy = pushed
                .is_some()
                .then(|| admission.pushed_copies.remove(&hash))
                .flatten();
            if let (Some(block), Some(pushed_copy)) = (pushed, pushed_copy) {
                let pusher_addr = legacy_socket_addr(&download_source);
                if pushed_copy.send((block, pusher_addr)).is_ok() {
                    debug!(
                        ?hash,
                        queue_len, "pushed block joined its in-flight inbound download"
                    );
                    metrics::counter!("gossip.pushed.joined.download.count").increment(1);
                    return DownloadAction::AlreadyQueued;
                }
            }
            if let Some(push) = admission.pushes.get_mut(&hash) {
                if (download_source.is_none() || download_source != push.source)
                    && push.announcement.is_none()
                {
                    push.announcement = Some(download_source);
                }
            }
            debug!(
                ?hash,
                queue_len,
                concurrency_limit = full_verify_concurrency_limit,
                "block hash already queued for inbound download: ignored block",
            );

            metrics::gauge!("gossip.queued.block.count").set(queue_len as f64);
            metrics::counter!("gossip.already.queued.dropped.block.hash.count").increment(1);

            return DownloadAction::AlreadyQueued;
        }

        if pushed.is_none() && admission.local_waits.len() < MAX_LOCAL_SUBMISSION_WAITS {
            if let Some(resolution) = self.spawner.pending_blocks.resolution(hash) {
                let download = DownloadTask {
                    hash,
                    advertiser: download_source.clone().map(AdvertiserSource::from),
                    download_source,
                    kind: DownloadKind::Advertised,
                    pushed: None,
                };
                let task = self
                    .spawner
                    .spawn_local_wait(&mut admission, download, resolution);
                drop(admission);
                self.pending.push(task);
                return DownloadAction::AddedToQueue;
            }
        }

        if queue_len >= full_verify_concurrency_limit {
            debug!(
                ?hash,
                queue_len,
                concurrency_limit = full_verify_concurrency_limit,
                "too many blocks queued for inbound download: ignored block",
            );

            metrics::gauge!("gossip.queued.block.count").set(queue_len as f64);
            metrics::counter!("gossip.full.queue.dropped.block.hash.count").increment(1);

            return DownloadAction::FullQueue;
        }

        let advertiser = download_source.clone().map(AdvertiserSource::from);
        if let Some(source) = &advertiser {
            let source_count = admission
                .source_counts
                .get(source)
                .copied()
                .unwrap_or_default();
            let source_limit = source.max_in_flight(full_verify_concurrency_limit);
            if source_count >= source_limit {
                admission
                    .deferred
                    .insert(source.clone(), (hash, download_source));
                debug!(
                    ?hash,
                    source_count,
                    source_limit,
                    queue_len,
                    concurrency_limit = full_verify_concurrency_limit,
                    "source is at its block download limit: deferred block until one finishes",
                );

                metrics::gauge!("gossip.queued.block.count").set(queue_len as f64);
                metrics::counter!("gossip.source.queue.deferred.block.hash.count").increment(1);

                return DownloadAction::Deferred;
            }
        }

        let download = DownloadTask {
            hash,
            advertiser,
            download_source,
            kind: DownloadKind::Advertised,
            pushed,
        };

        let task = self.spawner.spawn_download_task(&mut admission, download);
        let queue_len = admission.queue_len();
        drop(admission);
        self.pending.push(task);

        debug!(
            ?hash,
            queue_len,
            concurrency_limit = full_verify_concurrency_limit,
            "queued hash for download",
        );
        metrics::gauge!("gossip.queued.block.count").set(queue_len as f64);

        DownloadAction::AddedToQueue
    }
}

impl<ZN, ZV, ZS> TaskSpawner<ZN, ZV, ZS>
where
    ZN: Service<zn::Request, Response = zn::Response, Error = BoxError> + Send + Clone + 'static,
    ZN::Future: Send,
    ZV: Service<zakura_consensus::Request, Response = block::Hash, Error = BoxError>
        + Send
        + Clone
        + 'static,
    ZV::Future: Send,
    ZS: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    ZS::Future: Send,
{
    /// Locks the admission bookkeeping. Callers must not hold the guard across an `await`.
    fn admission(&self) -> std::sync::MutexGuard<'_, Admission> {
        self.admission
            .lock()
            .expect("admission is only mutated by non-panicking bookkeeping code")
    }

    /// Waits for a local verdict outside download admission, then admits one download.
    /// Resolved waiters retain their bounded entry until capacity is available. Download
    /// completion wakes them directly, without requiring another inbound announcement.
    fn spawn_local_wait(
        &self,
        admission: &mut Admission,
        download: DownloadTask,
        resolution: PendingBlockResolution,
    ) -> DownloadHandle {
        let hash = download.hash;
        let advertiser = download.advertiser.clone();
        let (cancel_tx, mut cancel_rx) = oneshot::channel();
        let token = Arc::new(());
        admission
            .local_waits
            .insert(hash, (cancel_tx, token.clone(), advertiser.clone()));
        let changed = admission.capacity_changed.clone();
        let spawner = self.clone();
        let cleanup_spawner = self.clone();
        let wait_token = token.clone();
        tokio::spawn(async move {
            let wait = async move {
                if local_submission_committed(hash, resolution, &spawner.trace).await {
                    return Err(("already present".into(), hash, None));
                }
                loop {
                    // Register before checking capacity so a release cannot be missed.
                    let notified = changed.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    let task = spawner
                        .try_promote_local_wait(&download, &wait_token)
                        .map_err(|error| (error, hash, None))?;
                    if let Some(task) = task {
                        // Admission now owns cancellation of the active download. The wait's
                        // sender was removed, so do not select on its receiver after promotion.
                        return Ok(task);
                    }
                    notified.await;
                }
            };
            let result = tokio::select! {
                biased;
                _ = &mut cancel_rx => Err(("local submission wait cancelled".into(), hash, None)),
                result = wait => result,
            };
            let deferred = {
                let mut admission = cleanup_spawner.admission();
                // A parent recovery can replace this waiter. Never remove a newer waiter
                // for the same hash when cancellation is observed later.
                if admission
                    .local_waits
                    .get(&hash)
                    .is_some_and(|(_, current, _)| Arc::ptr_eq(current, &token))
                {
                    admission.local_waits.remove(&hash);
                }
                advertiser.and_then(|source| cleanup_spawner.admit_deferred(&mut admission, source))
            };
            if let Some(deferred) = deferred {
                let _ = cleanup_spawner.spawned_sender.send(deferred);
            }
            match result {
                Ok(task) => task
                    .await
                    .expect("block download and verify tasks must not panic"),
                Err(error) => Err(error),
            }
        })
    }

    /// Promotes this exact waiter atomically, or leaves it waiting when capacity is full.
    /// Returns an error if the waiter was cancelled, replaced, or the downloader shut down.
    fn try_promote_local_wait(
        &self,
        download: &DownloadTask,
        token: &Arc<()>,
    ) -> Result<Option<DownloadHandle>, BoxError> {
        let mut admission = self.admission();
        let hash = download.hash;
        if admission.closed || admission.cancel_handles.contains_key(&hash) {
            return Err("download closed or already queued".into());
        }
        // Cancellation can arrive after the outer select polled its receiver. Check
        // ownership under the same lock as removal so stale work cannot remove a replacement.
        if !admission
            .local_waits
            .get(&hash)
            .is_some_and(|(_, current, _)| Arc::ptr_eq(current, token))
        {
            return Err("local submission wait cancelled or replaced".into());
        }
        let source_available = download.advertiser.as_ref().is_none_or(|source| {
            admission
                .source_counts
                .get(source)
                .copied()
                .unwrap_or_default()
                < source.max_in_flight(self.full_verify_concurrency_limit)
        });
        if admission.queue_len() < self.full_verify_concurrency_limit && source_available {
            admission.local_waits.remove(&hash);
            Ok(Some(
                self.spawn_download_task(&mut admission, download.clone()),
            ))
        } else {
            Ok(None)
        }
    }

    /// Starts recovering `parent`, which an advertised child at `child_height` revealed to be
    /// missing from the state.
    ///
    /// If `parent` already has an inbound download, the child waits on it. Otherwise one
    /// recovery download is requested with `child_source` as its source. The peer set sends it
    /// to a peer that advertised `parent` if there is one, and otherwise to the child's
    /// advertiser, which has the parent if it validated the child. A child without a source
    /// routes the request through the peer set's inventory.
    ///
    /// A failed recovery is not retried here: the syncer recovers the parent as before.
    ///
    /// # Security
    ///
    /// Recoveries are bounded by [`MAX_PARENT_RECOVERIES`] in total, by one per child
    /// advertiser, by the inbound queue limit, and to a single hop, because recovered parents
    /// never recover their own parents. The caller only calls this for children close enough
    /// to the tip that one hop could connect them, and whose headers carry valid proof of work,
    /// so a peer cannot occupy these slots with blocks that cost nothing to make.
    fn recover_parent(
        &self,
        parent: block::Hash,
        child_source: Option<zn::PeerSource>,
    ) -> ParentRecovery {
        let mut admission = self.admission();

        if admission.closed {
            return ParentRecovery::Closed;
        }

        if admission.cancel_handles.contains_key(&parent) {
            return ParentRecovery::Attached;
        }

        if admission.parent_recoveries.len() >= MAX_PARENT_RECOVERIES {
            return ParentRecovery::TooManyRecoveries;
        }

        let charged_source = child_source.clone().map(AdvertiserSource::from);
        if admission
            .parent_recoveries
            .values()
            .any(|source| *source == charged_source)
        {
            return ParentRecovery::SourceRecoveryInFlight;
        }

        if admission.queue_len() >= self.full_verify_concurrency_limit {
            return ParentRecovery::FullQueue;
        }

        // Parent recovery must fetch promptly, even if a local submission is unresolved.
        admission.local_waits.remove(&parent);

        let download = DownloadTask {
            hash: parent,
            download_source: child_source,
            advertiser: None,
            kind: DownloadKind::ParentRecovery,
            pushed: None,
        };
        let task = self.spawn_download_task(&mut admission, download);
        admission.parent_recoveries.insert(parent, charged_source);
        drop(admission);

        // Dropping the stream closes admission and drops every cancellation sender.
        let _ = self.spawned_sender.send(task);

        ParentRecovery::Requested
    }

    /// Spawns the download of the hash `source` announced at its in-flight limit, once `source`
    /// is below that limit again (see [`DownloadAction::Deferred`]).
    ///
    /// The hash keeps waiting while a local-submission waiter would download from `source`, so
    /// that waiter gets the freed slot first, and the waiter calls this again when it leaves.
    ///
    /// The hash is dropped, as an announcement refused by the global queue bound would be, if
    /// it is already downloading or awaiting a local submission, or if the queue is full.
    fn admit_deferred(
        &self,
        admission: &mut Admission,
        source: AdvertiserSource,
    ) -> Option<DownloadHandle> {
        let in_flight = admission
            .source_counts
            .get(&source)
            .copied()
            .unwrap_or_default();
        if admission.closed
            || in_flight >= source.max_in_flight(self.full_verify_concurrency_limit)
            || admission
                .local_waits
                .values()
                .any(|(_, _, waiter_source)| waiter_source.as_ref() == Some(&source))
        {
            return None;
        }

        let (hash, download_source) = admission.deferred.remove(&source)?;
        if admission.cancel_handles.contains_key(&hash)
            || admission.local_waits.contains_key(&hash)
            || admission.queue_len() >= self.full_verify_concurrency_limit
        {
            return None;
        }

        debug!(?hash, "queued deferred hash for download");
        Some(self.spawn_download_task(
            admission,
            DownloadTask {
                hash,
                download_source,
                advertiser: Some(source),
                kind: DownloadKind::Advertised,
                pushed: None,
            },
        ))
    }

    /// Applies gossip admission and submits one candidate to the verifier. A successful commit
    /// credits the connection that delivered this body.
    async fn verify_candidate(
        self,
        (block, advertiser_addr, block_height): BlockCandidate,
        hash: block::Hash,
        download_source: Option<zn::PeerSource>,
        kind: DownloadKind,
        source_lock: Option<Arc<Mutex<()>>>,
    ) -> Result<(block::Hash, block::Height), DownloadError> {
        let full_verify_concurrency_limit = self.full_verify_concurrency_limit;
        let chain_network = self.chain_network.clone();
        // # Security & Performance
        //
        // Reject blocks that are too far ahead of our tip,
        // and blocks that are behind the finalized tip.
        //
        // Avoids denial of service attacks. Also reduces wasted work on high blocks
        // that will timeout before being verified, and low blocks that can never be finalized.
        let tip_height = self.latest_chain_tip.best_tip_height();

        let max_lookahead_height =
            max_lookahead_height(&chain_network, tip_height, full_verify_concurrency_limit);

        // Get the finalized tip height, assuming we're using the non-finalized state.
        //
        // It doesn't matter if we're a few blocks off here, because blocks this low
        // are part of a fork with much less work. So they would be rejected anyway.
        //
        // And if we're still checkpointing, the checkpointer will reject blocks behind
        // the finalized tip anyway.
        //
        // TODO: get the actual finalized tip height
        let min_accepted_height = tip_height
            .map(|tip_height| {
                block::Height(tip_height.0.saturating_sub(zs::MAX_BLOCK_REORG_HEIGHT))
            })
            .unwrap_or(block::Height(0));

        if block_height > max_lookahead_height {
            debug!(
                ?hash,
                ?block_height,
                ?tip_height,
                ?max_lookahead_height,
                lookahead_limit = full_verify_concurrency_limit,
                "gossiped block height too far ahead of the tip: dropped downloaded block",
            );
            metrics::counter!("gossip.max.height.limit.dropped.block.count").increment(1);

            return Err((GossipHeightWindowError::Ahead.into(), None));
        } else if block_height < min_accepted_height {
            debug!(
                ?hash,
                ?block_height,
                ?tip_height,
                ?min_accepted_height,
                behind_tip_limit = ?zs::MAX_BLOCK_REORG_HEIGHT,
                "gossiped block height behind the finalized tip: dropped downloaded block",
            );
            metrics::counter!("gossip.min.height.limit.dropped.block.count").increment(1);

            return Err((GossipHeightWindowError::Behind.into(), None));
        }

        if !has_sufficient_work(
            &chain_network,
            tip_height,
            block_height,
            block.header().difficulty_threshold,
        ) {
            metrics::counter!("gossip.insufficient_work.dropped.block.count").increment(1);
            return Err((
                "gossiped block target is easier than the Mainnet admission floor".into(),
                advertiser_addr,
            ));
        }

        // The parent is checked after the height policies, so only blocks this node would
        // verify can start a recovery, and before the source lock, so a recovery is not
        // delayed by earlier blocks from the same source.
        if kind == DownloadKind::Advertised {
            let parent = block.header().previous_block_hash;
            let one_hop_from_tip = tip_height
                .and_then(|tip| tip + MAX_PARENT_RECOVERY_CHILD_HEIGHT_ABOVE_TIP)
                .is_some_and(|max_height| block_height <= max_height);

            // A failed read only skips the recovery: the verifier still waits for the
            // parent as before.
            let parent_is_missing = one_hop_from_tip
                && matches!(
                    self.state
                        .clone()
                        .oneshot(zs::Request::KnownBlock(parent))
                        .await,
                    Ok(zs::Response::KnownBlock(None))
                );

            if parent_is_missing {
                let header = *block.header();
                let proof_of_work_is_valid = tokio::task::spawn_blocking(move || {
                    zakura_consensus::proof_of_work_is_valid(
                        &header,
                        &chain_network,
                        &block_height,
                        &hash,
                    )
                })
                .await
                .unwrap_or(false);

                let recovery = if proof_of_work_is_valid {
                    self.recover_parent(parent, download_source)
                } else {
                    ParentRecovery::InvalidProofOfWork
                };
                debug!(
                    ?hash,
                    ?parent,
                    ?block_height,
                    ?recovery,
                    "gossiped block's parent is missing",
                );
                metrics::counter!(
                    "gossip.missing.parent.count",
                    "outcome" => recovery.metric_label(),
                )
                .increment(1);
            }
        }

        let _source_guard = match source_lock {
            Some(source_lock) => Some(source_lock.lock_owned().await),
            None => None,
        };

        self.verifier
            .oneshot(zakura_consensus::Request::Commit(
                block.clone().into_block(),
            ))
            .await
            .map(|hash| {
                block.record_verified();
                (hash, block_height)
            })
            .map_err(|e| (e, advertiser_addr))
    }

    /// Spawns the download and verify task for `download`, and records it in `admission`.
    fn spawn_download_task(
        &self,
        admission: &mut Admission,
        download: DownloadTask,
    ) -> DownloadHandle {
        let DownloadTask {
            hash,
            download_source,
            advertiser,
            kind,
            pushed,
        } = download;

        let pushed_copy = if pushed.is_some() {
            admission.pushes.insert(
                hash,
                PendingPush {
                    source: download_source.clone(),
                    announcement: None,
                },
            );
            None
        } else {
            let (pushed_copy_tx, pushed_copy_rx) = oneshot::channel();
            admission.pushed_copies.insert(hash, pushed_copy_tx);
            Some(pushed_copy_rx)
        };

        let source_lock = advertiser.as_ref().map(|source| {
            *admission.source_counts.entry(source.clone()).or_default() += 1;
            admission
                .source_locks
                .entry(source.clone())
                .or_insert_with(|| Arc::new(Mutex::new(())))
                .clone()
        });

        // This oneshot is used to signal cancellation to the download task.
        let (cancel_tx, mut cancel_rx) = oneshot::channel::<()>();

        let spawner = self.clone();
        let second_request = self.second_block_request && kind == DownloadKind::Advertised;

        // Boxed with an explicit `Send` bound, because this future can spawn another task built
        // by this same function.
        let fut: BoxFuture<'static, _> = async move {
            // A block committed to a chain is not fetched again. The state decides this from
            // its block index, which outlives a pruned body, so a pruned node skips its old
            // finalized blocks too. A header that only header sync knows has no index entry,
            // and a commit that is still pending can fail, so both still need the body.
            match spawner
                .state
                .clone()
                .oneshot(zs::Request::KnownBlock(hash))
                .await
            {
                Ok(zs::Response::KnownBlock(Some(
                    zs::KnownBlock::Finalized
                    | zs::KnownBlock::BestChain
                    | zs::KnownBlock::SideChain,
                ))) => Err("already present".into()),
                Ok(zs::Response::KnownBlock(
                    Some(zs::KnownBlock::WriteChannel | zs::KnownBlock::Queue) | None,
                )) => Ok(()),
                Ok(_) => unreachable!("wrong response"),
                Err(e) => Err(e),
            }
            .map_err(|e| (e, None))?;

            let checks = CandidateChecks {
                tip: spawner.latest_chain_tip.clone(),
                misbehavior: spawner.misbehavior.clone(),
                kind,
            };
            let attempt = (pushed.is_none() && second_request)
                .then(|| zn::BlockHedge::new(tokio::time::Instant::now()));
            let candidates = match pushed {
                Some(block) => {
                    metrics::counter!("gossip.pushed.block.count").increment(1);
                    let pusher_addr = legacy_socket_addr(&download_source);
                    DownloadedCandidates::single(checks.check(block.into(), pusher_addr)?)
                }
                None => {
                    let download = download_block(
                        spawner.network.clone(),
                        hash,
                        download_source.clone(),
                        attempt.clone(),
                        checks.clone(),
                    );
                    let pushed_copy =
                        pushed_copy.expect("every download task has a pushed copy receiver");
                    download_or_pushed_copy(download, pushed_copy, checks).await?
                }
            };

            // At most three copies: a joined push, then the download's first and second replies.
            let mut candidates = candidates;
            loop {
                let first_pushed = candidates.first_pushed;
                let first = candidates.first;
                let Some(other) = candidates.other else {
                    return spawner
                        .verify_candidate(first, hash, download_source, kind, source_lock)
                        .await;
                };
                let winner = first.0.clone();
                let first_result = spawner
                    .clone()
                    .verify_candidate(
                        first,
                        hash,
                        download_source.clone(),
                        kind,
                        source_lock.clone(),
                    )
                    .await;

                match first_result {
                    Ok(accepted) => {
                        // A joined push that verifies satisfies the download too, so the peer
                        // set sends no second request for a block that is already committed.
                        if let Some(attempt) = &attempt {
                            attempt.mark_satisfied();
                        }
                        other.record_verified_copies(winner);
                        return Ok(accepted);
                    }
                    Err((error, source)) if first_pushed || another_copy_can_verify(&error) => {
                        // The header can still have a valid body: a pushed copy's failure says
                        // nothing about it. Use only the copies already requested.
                        candidates = match other.result().await {
                            Ok(next) => next,
                            Err(other_error) => {
                                let (selected, discarded) =
                                    prioritize_race_errors((error, source), other_error);
                                if let Some((addr, score)) =
                                    super::block_misbehavior(discarded.0, discarded.1)
                                {
                                    spawner.misbehavior.report(addr, score);
                                }
                                return Err(selected);
                            }
                        };
                        if let Some((addr, score)) = super::block_misbehavior(error, source) {
                            spawner.misbehavior.report(addr, score);
                        }
                    }
                    Err(error) => {
                        // No body for this header can verify, and `release` is about to free
                        // the slot and source charge that cover the other exchanges.
                        other.abort().await;
                        return Err(error);
                    }
                }
            }
        }
        .map_ok(move |(hash, height)| {
            match kind {
                DownloadKind::Advertised => {
                    info!(?height, "downloaded and verified gossiped block")
                }
                DownloadKind::ParentRecovery => {
                    info!(
                        ?height,
                        "downloaded and verified missing parent of gossiped block"
                    )
                }
            }
            metrics::counter!("gossip.verified.block.count").increment(1);
            hash
        })
        // Tack the hash onto the error so poll_next can look up the cancel
        // handle and advertising IP on failure as well as success.
        .map_err(move |(e, advertiser_addr)| (e, hash, advertiser_addr))
        .in_current_span()
        .boxed();

        let completion_spawner = self.clone();
        let retry_advertiser = advertiser.clone();
        let task = tokio::spawn(async move {
            // Prefer the cancel handle if both are ready.
            let result = tokio::select! {
                biased;
                _ = &mut cancel_rx => {
                    trace!("task cancelled prior to completion");
                    metrics::counter!("gossip.cancelled.count").increment(1);
                    Err(("canceled".into(), hash, None))
                }
                verification = fut => verification,
            };

            // `spawn_download_task` holds this lock until it has recorded the task.
            let mut admission = completion_spawner.admission();
            let announcement = admission
                .pushes
                .remove(&hash)
                .and_then(|push| push.announcement);
            admission.release(&hash);

            if result.is_err() && !admission.closed {
                if let Some(download_source) = announcement {
                    // Transfer the original slot and source charge under the same lock.
                    // The replacement is a normal download: duplicate announcements cannot
                    // arm another replacement, even if this download also fails.
                    let replacement = completion_spawner.spawn_download_task(
                        &mut admission,
                        DownloadTask {
                            hash,
                            download_source,
                            advertiser: retry_advertiser.clone(),
                            kind,
                            pushed: None,
                        },
                    );
                    let _ = completion_spawner.spawned_sender.send(replacement);
                }
            }

            // A source that sent a poisoned body loses its deferred hash, as before deferral,
            // so the slot it freed is left for `Downloads::retry_poisoned`.
            let poisoned = matches!(
                &result,
                Err((error, ..)) if error.is::<GossipedTipChildHeightMismatch>()
            );
            if let Some(source) = retry_advertiser {
                if poisoned {
                    admission.deferred.remove(&source);
                } else if let Some(deferred) =
                    completion_spawner.admit_deferred(&mut admission, source)
                {
                    let _ = completion_spawner.spawned_sender.send(deferred);
                }
            }

            result
        });

        assert!(
            admission
                .cancel_handles
                .insert(hash, (cancel_tx, advertiser))
                .is_none(),
            "blocks are only queued once"
        );

        task
    }
}

type BlockCandidate = (zn::DeliveredBlock, Option<PeerSocketAddr>, block::Height);
type DownloadError = (BoxError, Option<PeerSocketAddr>);

/// A body that a peer pushed while its hash was downloading, and the pusher's address.
type PushedCopy = (BlockHandle, Option<PeerSocketAddr>);

/// Returns the address of a legacy peer, which misbehavior reports need.
fn legacy_socket_addr(source: &Option<zn::PeerSource>) -> Option<PeerSocketAddr> {
    match source {
        Some(zn::PeerSource::LegacySocket(addr)) => Some(*addr),
        _ => None,
    }
}

/// Waits for `download`, unless a peer pushes the same block first.
///
/// A pushed body that passes its checks becomes the first candidate. The download keeps running
/// as the other candidate, with its own second request's copy behind its first, so a pushed
/// body that fails verification cannot cancel an honest download of the same hash.
async fn download_or_pushed_copy(
    download: impl Future<Output = Result<DownloadedCandidates, DownloadError>> + Send + 'static,
    mut pushed_copy: oneshot::Receiver<PushedCopy>,
    checks: CandidateChecks,
) -> Result<DownloadedCandidates, DownloadError> {
    let mut download = download.boxed();
    let pushed = tokio::select! {
        biased;
        downloaded = &mut download => return count_download(downloaded),
        Ok((block, pusher_addr)) = &mut pushed_copy => checks.check(block.into(), pusher_addr),
    };

    match pushed {
        Ok(first) => {
            metrics::counter!("gossip.pushed.block.count").increment(1);
            let other = tokio::spawn(download);
            Ok(DownloadedCandidates {
                first,
                first_pushed: true,
                other: Some(CompetingReply::Pending(other)),
            })
        }
        // `check` has already reported the pusher, so the download proceeds alone.
        Err(_) => count_download(download.await),
    }
}

fn count_download(
    downloaded: Result<DownloadedCandidates, DownloadError>,
) -> Result<DownloadedCandidates, DownloadError> {
    let downloaded = downloaded?;
    metrics::counter!("gossip.downloaded.block.count").increment(1);
    Ok(downloaded)
}

#[derive(Clone)]
struct CandidateChecks {
    tip: zs::LatestChainTip,
    misbehavior: zn::MisbehaviorReporter,
    kind: DownloadKind,
}

impl CandidateChecks {
    /// Check a body's claimed height before selecting it or discarding its competitor.
    fn check(
        &self,
        block: zn::DeliveredBlock,
        source: Option<PeerSocketAddr>,
    ) -> Result<BlockCandidate, DownloadError> {
        let height = block.coinbase_height().ok_or_else(|| {
            metrics::counter!("gossip.no.height.dropped.block.count").increment(1);
            (BoxError::from("gossiped block with no height"), source)
        })?;
        if let Some(expected_height) = tip_child_mismatch(
            block.header().previous_block_hash,
            height,
            self.tip.best_tip_height_and_hash(),
        ) {
            metrics::counter!("gossip.tip.child.height.mismatch.count").increment(1);
            if let Some(addr) = source {
                self.misbehavior
                    .report(addr, zn::constants::MAX_PEER_MISBEHAVIOR_SCORE);
            }
            return Err((
                BoxError::from(GossipedTipChildHeightMismatch {
                    height,
                    expected_height,
                    hash: block.hash(),
                    parent_recovery: self.kind == DownloadKind::ParentRecovery,
                }),
                source,
            ));
        }
        Ok((block, source, height))
    }
}

/// The first usable reply and the other exchange if both requests were dispatched.
#[derive(Debug)]
struct DownloadedCandidates {
    first: BlockCandidate,
    /// Whether `first` is a copy a peer pushed unsolicited. Its failure says nothing about the
    /// header, so it never ends the download it joined.
    first_pushed: bool,
    other: Option<CompetingReply>,
}

/// The other exchange's reply. A download that a pushed copy joined can still hold its own
/// second request's exchange behind its first reply, so its reply is a list of candidates too.
#[derive(Debug)]
enum CompetingReply {
    Pending(JoinHandle<Result<DownloadedCandidates, DownloadError>>),
    Failed(DownloadError),
}

impl CompetingReply {
    async fn result(self) -> Result<DownloadedCandidates, DownloadError> {
        match self {
            Self::Pending(task) => task.await.map_err(|error| (BoxError::from(error), None))?,
            Self::Failed(error) => Err(error),
        }
    }

    /// Lets every exchange still running finish, and records each copy it delivers as a
    /// duplicate of `winner`.
    fn record_verified_copies(self, winner: zn::DeliveredBlock) {
        let Self::Pending(task) = self else {
            return;
        };
        tokio::spawn(async move {
            let mut next = Some(task);
            while let Some(task) = next.take() {
                let Ok(Ok(copies)) = task.await else {
                    break;
                };
                copies.first.0.record_verified_copy(&winner);
                if let Some(Self::Pending(rest)) = copies.other {
                    next = Some(rest);
                }
            }
        });
    }

    /// Stops the exchange, and any exchange it already handed on, and waits for each to stop,
    /// so none outlives `release` freeing the slot and source charge that cover them.
    async fn abort(self) {
        let mut next = Some(self);
        while let Some(Self::Pending(task)) = next.take() {
            task.abort();
            if let Ok(Ok(copies)) = task.await {
                next = copies.other;
            }
        }
    }
}

impl DownloadedCandidates {
    fn single(first: BlockCandidate) -> Self {
        Self {
            first,
            first_pushed: false,
            other: None,
        }
    }

    /// A height rejection can still determine the retry if this candidate fails verification.
    fn after_failure(first: BlockCandidate, error: DownloadError) -> Self {
        let other = error
            .0
            .is::<GossipedTipChildHeightMismatch>()
            .then_some(CompetingReply::Failed(error));
        Self {
            first,
            first_pushed: false,
            other,
        }
    }
}

/// Downloads the block `hash` from `download_source`, or from any peer without a source.
///
/// With a second-request `attempt`, another peer that announced the block may also be asked while
/// the first request is outstanding. Only a reply carrying the requested block wins. An
/// already-sent request can finish even after the other peer delivers the block.
///
/// Returns the block and the address of the peer that sent it. Fails unless the peer sends
/// exactly the block `hash`.
async fn download_block<ZN>(
    network: ZN,
    hash: block::Hash,
    download_source: Option<zn::PeerSource>,
    attempt: Option<zn::BlockHedge>,
    checks: CandidateChecks,
) -> Result<DownloadedCandidates, DownloadError>
where
    ZN: Service<zn::Request, Response = zn::Response, Error = BoxError> + Send + Clone + 'static,
    ZN::Future: Send,
{
    let validate = move |result| {
        let (block, source) = requested_block(hash, result)?;
        checks.check(block, source)
    };
    let Some(attempt) = attempt else {
        let request = zn::Request::block_by_hash(hash, download_source);
        return validate(network.oneshot(request).await).map(DownloadedCandidates::single);
    };

    let primary = zn::Request::BlockByHashPrimary {
        hash,
        source: download_source,
        attempt: attempt.clone(),
    };
    let validate = {
        let attempt = attempt.clone();
        move |result| validate(result).inspect(|_| attempt.mark_satisfied())
    };
    let mut first = network
        .clone()
        .oneshot(primary)
        .map(validate.clone())
        .boxed();
    // Asked once. The peer set holds this request, and sends it when another announcer should
    // deliver the block sooner or the first request stalls. It fails with
    // `NoFasterBlockSource` once the window closes without one.
    let mut second = network
        .oneshot(zn::Request::BlockByHashHedge {
            hash,
            attempt: attempt.clone(),
        })
        .map(validate)
        .boxed();

    tokio::select! {
        biased;
        result = &mut first => {
            // A second request that was not sent can be withdrawn by dropping it. One that
            // was sent can still supply or finish transferring the block.
            if !attempt.close() {
                return result.map(DownloadedCandidates::single);
            }
            match result {
                Ok(first) => Ok(DownloadedCandidates { first, first_pushed: false, other: Some(CompetingReply::Pending(tokio::spawn(second.map_ok(DownloadedCandidates::single)))) }),
                Err(first_error) => match second.await {
                    Ok(block) => {
                        metrics::counter!("gossip.hedge.won.count").increment(1);
                        Ok(DownloadedCandidates::after_failure(block, first_error))
                    }
                    Err(second_error) => Err(prioritize_race_errors(first_error, second_error).0),
                },
            }
        }
        result = &mut second => match result {
            Ok(response) => {
                metrics::counter!("gossip.hedge.won.count").increment(1);
                Ok(DownloadedCandidates { first: response, first_pushed: false, other: Some(CompetingReply::Pending(tokio::spawn(first.map_ok(DownloadedCandidates::single)))) })
            }
            Err(second_error) => match first.await {
                Ok(block) => Ok(DownloadedCandidates::after_failure(block, second_error)),
                Err(first_error) => Err(prioritize_race_errors(first_error, second_error).0),
            }
        },
    }
}

/// Another body for this header can pass the local height window, or correct a commitment
/// mismatch, a duplicate-transaction rejection, or a rejection of data that NU5 transaction IDs
/// do not commit to (ZIP 244): the coinbase input height, or authorizing data whose header
/// binding is unconfirmed.
fn another_copy_can_verify(error: &BoxError) -> bool {
    use zakura_consensus::{RouterError, VerifyBlockError};
    use zakura_header_chain::BodyVerificationClass;
    if error.is::<GossipHeightWindowError>() {
        return true;
    }
    // Matched by variant: its retryable class also covers a missing parent, which no body fixes.
    if matches!(error.downcast_ref::<RouterError>(), Some(RouterError::Block { source })
        if matches!(**source, VerifyBlockError::AuthDataUnconfirmed { .. }))
    {
        return true;
    }

    match crate::commands::start::zakura::block_verify_error_class(error) {
        BodyVerificationClass::PayloadMismatch(_) => true,
        BodyVerificationClass::ConsensusInvalid(rule) => matches!(
            rule.as_str(),
            "block.duplicate_transaction"
                | "checkpoint.duplicate_transaction"
                | "transaction.coinbase_expiry_block_height"
        ),
        BodyVerificationClass::Duplicate | BodyVerificationClass::Retryable(_) => false,
    }
}

/// Return the error for inbound handling first, retaining the other for supplier attribution.
/// A tip-child height error carries the signal for the existing bounded replacement request.
fn prioritize_race_errors(
    first: DownloadError,
    second: DownloadError,
) -> (DownloadError, DownloadError) {
    if second.0.is::<GossipedTipChildHeightMismatch>() {
        (second, first)
    } else {
        (first, second)
    }
}

/// Extracts the one requested block before a response can win the download race. A wrong hash
/// retains the supplying peer's address so the caller can attribute the error.
fn requested_block(
    hash: block::Hash,
    result: Result<zn::Response, BoxError>,
) -> Result<(zn::DeliveredBlock, Option<PeerSocketAddr>), DownloadError> {
    let zn::Response::Blocks(blocks) = result.map_err(|e| (e, None))? else {
        return Err(("wrong response to block request".into(), None));
    };
    let [entry] = blocks.as_slice() else {
        return Err((
            format!(
                "wrong number of blocks in response to a single hash: got {}",
                blocks.len()
            )
            .into(),
            None,
        ));
    };
    let Some((block, advertiser_addr)) = entry.available() else {
        return Err((
            format!("peer reported requested block {hash} missing").into(),
            None,
        ));
    };

    // Bind the delivered block to the hash we requested. A peer that
    // substitutes a different (even valid) block must not be able to
    // corrupt our hash/source accounting: the verifier returns the
    // committed block's hash, and queue cleanup keys on it, so a
    // mismatch would leave the originally requested entry stale.
    if block.hash() != hash {
        return Err((
            format!(
                "peer returned block {} in response to a request for {hash}",
                block.hash()
            )
            .into(),
            advertiser_addr,
        ));
    }
    Ok((block, advertiser_addr))
}

#[cfg(test)]
mod missing_parent_tests;

#[cfg(test)]
mod hedge_tests;

#[cfg(test)]
mod known_block_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt as _;
    use indexmap::IndexSet;
    use std::{collections::HashSet, future, time::Duration};
    use tower::{service_fn, util::BoxCloneService};
    use zakura_chain::{block::Block, parameters::Network, serialization::ZcashDeserializeInto};
    use zakura_network::InventoryResponse::Available;

    use crate::components::auth_download_height::poison_coinbase_height;

    type PendingNetwork = BoxCloneService<zn::Request, zn::Response, BoxError>;
    type PendingVerifier = BoxCloneService<zakura_consensus::Request, block::Hash, BoxError>;
    type PendingState = BoxCloneService<zs::Request, zs::Response, BoxError>;

    fn hash(byte: u8) -> block::Hash {
        block::Hash([byte; 32])
    }

    #[test]
    fn peer_source_log_labels_require_explicit_opt_in() {
        let source = zn::PeerSource::LegacySocket(
            "192.0.2.1:8233".parse().expect("valid test peer address"),
        );

        assert_eq!(peer_source_log_label(&source, false), "legacy:redacted");
        assert_eq!(
            peer_source_log_label(&source, true),
            "legacy:192.0.2.1:8233"
        );
    }

    fn pending_downloads() -> Downloads<PendingNetwork, PendingVerifier, PendingState> {
        let (_tip_sender, latest_chain_tip, _tip_change) =
            zs::ChainTipSender::new(None, &Network::Mainnet);
        pending_downloads_with_tip(latest_chain_tip)
    }

    /// [`pending_downloads`], with a caller-supplied chain tip.
    fn pending_downloads_with_tip(
        latest_chain_tip: zs::LatestChainTip,
    ) -> Downloads<PendingNetwork, PendingVerifier, PendingState> {
        Downloads::new(
            crate::components::test_misbehavior::reporter(),
            MAX_INBOUND_CONCURRENCY,
            false,
            BoxCloneService::new(service_fn(|_request| {
                future::pending::<Result<zn::Response, BoxError>>()
            })),
            BoxCloneService::new(service_fn(|_request| {
                future::pending::<Result<block::Hash, BoxError>>()
            })),
            BoxCloneService::new(service_fn(|_request| {
                future::pending::<Result<zs::Response, BoxError>>()
            })),
            latest_chain_tip,
            Network::Mainnet,
        )
    }

    #[tokio::test]
    async fn source_admission_limits_preserve_legacy_bound_and_allow_zakura_burst() {
        let mut downloads = pending_downloads();
        let legacy_a = zn::PeerSource::LegacySocket(([127, 0, 0, 1], 8233).into());
        let legacy_same_ip = zn::PeerSource::LegacySocket(([127, 0, 0, 1], 18233).into());
        let zakura_a = zn::PeerSource::Zakura(
            zn::zakura::ZakuraPeerId::new(vec![7; 32]).expect("test peer id is within bounds"),
        );
        let zakura_b = zn::PeerSource::Zakura(
            zn::zakura::ZakuraPeerId::new(vec![8; 32]).expect("test peer id is within bounds"),
        );

        assert_eq!(
            downloads.download_and_verify(hash(1), Some(legacy_a)),
            DownloadAction::AddedToQueue
        );
        assert_eq!(downloads.pending.len(), 1);
        assert_eq!(
            downloads.download_and_verify(hash(2), Some(legacy_same_ip)),
            DownloadAction::Deferred
        );
        assert_eq!(downloads.pending.len(), 1);
        assert_eq!(
            downloads.download_and_verify(hash(3), Some(zakura_a.clone())),
            DownloadAction::AddedToQueue
        );
        assert_eq!(downloads.pending.len(), 2);
        assert_eq!(
            downloads.download_and_verify(hash(4), Some(zakura_a.clone())),
            DownloadAction::AddedToQueue
        );
        assert_eq!(downloads.pending.len(), 3);
        assert_eq!(
            downloads.download_and_verify(hash(5), Some(zakura_a)),
            DownloadAction::AddedToQueue
        );
        assert_eq!(downloads.pending.len(), 4);
        assert_eq!(
            downloads.download_and_verify(hash(6), Some(zakura_b)),
            DownloadAction::AddedToQueue
        );
        assert_eq!(downloads.pending.len(), 5);
        assert_eq!(downloads.spawner.admission().queue_len(), 5);
        assert_eq!(
            downloads.download_and_verify(hash(6), None),
            DownloadAction::AlreadyQueued
        );
    }

    #[tokio::test]
    async fn single_zakura_source_cannot_monopolize_inbound_block_queue() {
        let mut downloads = pending_downloads();
        let zakura_a = zn::PeerSource::Zakura(
            zn::zakura::ZakuraPeerId::new(vec![7; 32]).expect("test peer id is within bounds"),
        );
        let zakura_b = zn::PeerSource::Zakura(
            zn::zakura::ZakuraPeerId::new(vec![8; 32]).expect("test peer id is within bounds"),
        );

        // A single Zakura source may occupy at most
        // `MAX_INBOUND_BLOCK_CONCURRENCY_PER_PEER` slots of the global inbound
        // queue, even though the global queue still has plenty of room.
        for index in 0..MAX_INBOUND_BLOCK_CONCURRENCY_PER_PEER {
            let byte = u8::try_from(index).expect("per-peer cap fits in u8");
            assert_eq!(
                downloads.download_and_verify(hash(byte), Some(zakura_a.clone())),
                DownloadAction::AddedToQueue
            );
        }
        assert_eq!(
            downloads.pending.len(),
            MAX_INBOUND_BLOCK_CONCURRENCY_PER_PEER
        );

        // The next distinct hash from the same source waits without taking a slot: one Zakura
        // peer cannot keep advertising until it owns the whole global gossip queue.
        let over_cap = hash(
            u8::try_from(MAX_INBOUND_BLOCK_CONCURRENCY_PER_PEER).expect("per-peer cap fits in u8"),
        );
        assert_eq!(
            downloads.download_and_verify(over_cap, Some(zakura_a)),
            DownloadAction::Deferred
        );
        assert_eq!(
            downloads.pending.len(),
            MAX_INBOUND_BLOCK_CONCURRENCY_PER_PEER
        );

        // A different honest Zakura peer is still admitted while the first is at
        // its cap, so no single peer monopolizes gossip admission.
        assert_eq!(
            downloads.download_and_verify(hash(200), Some(zakura_b)),
            DownloadAction::AddedToQueue
        );
        assert_eq!(
            downloads.pending.len(),
            MAX_INBOUND_BLOCK_CONCURRENCY_PER_PEER + 1
        );
    }

    #[tokio::test]
    async fn global_inbound_download_queue_bounds_admission() {
        let (_tip_sender, latest_chain_tip, _tip_change) =
            zs::ChainTipSender::new(None, &Network::Mainnet);
        let mut downloads = Downloads::new(
            crate::components::test_misbehavior::reporter(),
            MIN_CONCURRENCY_LIMIT,
            false,
            BoxCloneService::new(service_fn(|_request| {
                future::pending::<Result<zn::Response, BoxError>>()
            })),
            BoxCloneService::new(service_fn(|_request| {
                future::pending::<Result<block::Hash, BoxError>>()
            })),
            BoxCloneService::new(service_fn(|_request| {
                future::pending::<Result<zs::Response, BoxError>>()
            })),
            latest_chain_tip,
            Network::Mainnet,
        );

        for index in 0..MIN_CONCURRENCY_LIMIT {
            let byte = u8::try_from(index).expect("minimum concurrency limit fits in u8");
            assert_eq!(
                downloads.download_and_verify(hash(byte), None),
                DownloadAction::AddedToQueue
            );
        }
        let overflow_hash = hash(
            u8::try_from(MIN_CONCURRENCY_LIMIT).expect("minimum concurrency limit fits in u8"),
        );
        assert_eq!(
            downloads.download_and_verify(overflow_hash, None),
            DownloadAction::FullQueue
        );
    }

    #[tokio::test]
    async fn same_source_downloads_fetch_promptly_and_verify_in_order() -> Result<(), BoxError> {
        let block_one: Arc<block::Block> =
            zakura_test::vectors::BLOCK_MAINNET_1_BYTES.zcash_deserialize_into()?;
        let block_two: Arc<block::Block> =
            zakura_test::vectors::BLOCK_MAINNET_2_BYTES.zcash_deserialize_into()?;
        let hash_one = block_one.hash();
        let hash_two = block_two.hash();
        let peer_id =
            zn::zakura::ZakuraPeerId::new(vec![7; 32]).expect("test peer id is within bounds");
        let source = zn::PeerSource::Zakura(peer_id.clone());

        let blocks = Arc::new(HashMap::from([
            (hash_one, block_one.clone()),
            (hash_two, block_two.clone()),
        ]));
        let (network_tx, mut network_rx) = tokio::sync::mpsc::unbounded_channel::<zn::Request>();
        let network = BoxCloneService::new(service_fn(move |request: zn::Request| {
            let blocks = blocks.clone();
            let network_tx = network_tx.clone();

            async move {
                network_tx.send(request.clone())?;

                let zn::Request::BlocksByHashFrom { hashes, .. } = request else {
                    return Err("unexpected network request".into());
                };
                let hash = hashes
                    .iter()
                    .next()
                    .copied()
                    .expect("download requests contain one hash");
                let block = blocks
                    .get(&hash)
                    .cloned()
                    .expect("test network has a block for the requested hash");

                Ok(zn::Response::Blocks(vec![Available((block.into(), None))]))
            }
        }));

        let (commit_tx, mut commit_rx) = tokio::sync::mpsc::unbounded_channel();
        let (release_tx, release_rx) = oneshot::channel();
        let release_rx = Arc::new(Mutex::new(Some(release_rx)));
        let verifier =
            BoxCloneService::new(service_fn(move |request: zakura_consensus::Request| {
                let commit_tx = commit_tx.clone();
                let release_rx = release_rx.clone();

                async move {
                    let zakura_consensus::Request::Commit(block) = request else {
                        return Err("unexpected verifier request".into());
                    };
                    let hash = block.hash();
                    commit_tx.send(hash)?;

                    if hash == hash_one {
                        let release_rx = release_rx
                            .lock()
                            .await
                            .take()
                            .expect("first block verifier is released once");
                        release_rx.await?;
                    }

                    Ok(hash)
                }
            }));

        let (_tip_sender, latest_chain_tip, _tip_change) =
            zs::ChainTipSender::new(None, &Network::Mainnet);
        let mut downloads = Downloads::new(
            crate::components::test_misbehavior::reporter(),
            MAX_INBOUND_CONCURRENCY,
            false,
            network,
            verifier,
            BoxCloneService::new(service_fn(|request| async move {
                match request {
                    zs::Request::KnownBlock(_) => Ok(zs::Response::KnownBlock(None)),
                    request => Err(format!("unexpected state request: {request:?}").into()),
                }
            })),
            latest_chain_tip,
            Network::Mainnet,
        );

        assert_eq!(
            downloads.download_and_verify(hash_one, Some(source.clone())),
            DownloadAction::AddedToQueue
        );
        assert_eq!(
            downloads.download_and_verify(hash_two, Some(source)),
            DownloadAction::AddedToQueue
        );

        let first_request = tokio::time::timeout(Duration::from_secs(1), network_rx.recv())
            .await
            .expect("first same-source download starts")
            .expect("network request channel is open");
        assert_eq!(
            first_request,
            zn::Request::BlocksByHashFrom {
                hashes: IndexSet::from([hash_one]),
                source: zn::PeerSource::Zakura(peer_id.clone()),
            }
        );

        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), commit_rx.recv())
                .await
                .expect("first block reaches verifier"),
            Some(hash_one)
        );

        let second_request = tokio::time::timeout(Duration::from_secs(1), network_rx.recv())
            .await
            .expect("second same-source download starts without waiting for verifier cleanup")
            .expect("network request channel is open");
        assert!(
            tokio::time::timeout(Duration::from_millis(100), commit_rx.recv())
                .await
                .is_err(),
            "second same-source verifier commit must wait until the first verifier finishes",
        );

        release_tx
            .send(())
            .expect("first verifier task is waiting for release");

        assert_eq!(
            second_request,
            zn::Request::BlocksByHashFrom {
                hashes: IndexSet::from([hash_two]),
                source: zn::PeerSource::Zakura(peer_id),
            }
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), commit_rx.recv())
                .await
                .expect("second block reaches verifier after first release"),
            Some(hash_two)
        );

        let first_result = tokio::time::timeout(Duration::from_secs(1), downloads.next())
            .await
            .expect("first completed download is yielded")
            .expect("downloads stream is open")
            .expect("first download succeeds");
        let second_result = tokio::time::timeout(Duration::from_secs(1), downloads.next())
            .await
            .expect("second completed download is yielded")
            .expect("downloads stream is open")
            .expect("second download succeeds");
        assert_eq!(
            HashSet::from([first_result, second_result]),
            HashSet::from([hash_one, hash_two])
        );
        assert_eq!(downloads.spawner.admission().queue_len(), 0);
        let admission = downloads.spawner.admission();
        assert!(admission.source_locks.is_empty());
        assert!(admission.source_counts.is_empty());

        Ok(())
    }

    #[tokio::test]
    async fn zakura_advertiser_source_is_sent_to_network_download_request() {
        let hash = hash(9);
        let peer_id =
            zn::zakura::ZakuraPeerId::new(vec![9; 32]).expect("test peer id is within bounds");
        let (network_tx, mut network_rx) = tokio::sync::mpsc::unbounded_channel();
        let (_tip_sender, latest_chain_tip, _tip_change) =
            zs::ChainTipSender::new(None, &Network::Mainnet);
        let mut downloads = Downloads::new(
            crate::components::test_misbehavior::reporter(),
            MAX_INBOUND_CONCURRENCY,
            false,
            BoxCloneService::new(service_fn(move |request| {
                let network_tx = network_tx.clone();
                async move {
                    network_tx.send(request)?;
                    future::pending::<Result<zn::Response, BoxError>>().await
                }
            })),
            BoxCloneService::new(service_fn(|_request| {
                future::pending::<Result<block::Hash, BoxError>>()
            })),
            BoxCloneService::new(service_fn(|request| async move {
                match request {
                    zs::Request::KnownBlock(_) => Ok(zs::Response::KnownBlock(None)),
                    request => Err(format!("unexpected state request: {request:?}").into()),
                }
            })),
            latest_chain_tip,
            Network::Mainnet,
        );

        assert_eq!(
            downloads.download_and_verify(hash, Some(zn::PeerSource::Zakura(peer_id.clone())),),
            DownloadAction::AddedToQueue
        );
        let poll_task = tokio::spawn(async move {
            let _ = downloads.next().await;
        });
        let request = tokio::time::timeout(Duration::from_secs(1), network_rx.recv())
            .await
            .expect("network request is sent")
            .expect("network request channel is open");
        assert_eq!(
            request,
            zn::Request::BlocksByHashFrom {
                hashes: IndexSet::from([hash]),
                source: zn::PeerSource::Zakura(peer_id),
            }
        );
        poll_task.abort();
    }

    /// Downloads that report each network request on the returned channel, and find no block
    /// in state, with `pending_blocks` as this node's own submissions.
    fn downloads_reporting_requests(
        pending_blocks: zakura_rpc::PendingBlockRegistry,
    ) -> (
        Downloads<PendingNetwork, PendingVerifier, PendingState>,
        tokio::sync::mpsc::UnboundedReceiver<zn::Request>,
    ) {
        let (network_tx, network_rx) = tokio::sync::mpsc::unbounded_channel();
        let (_tip_sender, latest_chain_tip, _tip_change) =
            zs::ChainTipSender::new(None, &Network::Mainnet);
        let downloads = Downloads::new(
            crate::components::test_misbehavior::reporter(),
            MAX_INBOUND_CONCURRENCY,
            false,
            BoxCloneService::new(service_fn(move |request| {
                let network_tx = network_tx.clone();
                async move {
                    network_tx.send(request)?;
                    future::pending::<Result<zn::Response, BoxError>>().await
                }
            })),
            BoxCloneService::new(service_fn(|_request| {
                future::pending::<Result<block::Hash, BoxError>>()
            })),
            BoxCloneService::new(service_fn(|request| async move {
                match request {
                    zs::Request::KnownBlock(_) => Ok(zs::Response::KnownBlock(None)),
                    request => Err(format!("unexpected state request: {request:?}").into()),
                }
            })),
            latest_chain_tip,
            Network::Mainnet,
        )
        .with_pending_blocks(pending_blocks);
        (downloads, network_rx)
    }

    #[tokio::test(start_paused = true)]
    async fn local_wait_leaves_download_capacity_free_and_deduplicates_announcements(
    ) -> Result<(), BoxError> {
        let block: Arc<block::Block> =
            zakura_test::vectors::BLOCK_MAINNET_1_BYTES.zcash_deserialize_into()?;
        let registry = PendingBlockRegistry::default();
        let _registration = registry.insert(block.clone()).expect("registry is empty");
        let (mut downloads, mut requests) = downloads_reporting_requests(registry);
        let peer = zn::PeerSource::LegacySocket(([127, 0, 0, 1], 8233).into());
        assert_eq!(
            downloads.download_and_verify(block.hash(), Some(peer.clone())),
            DownloadAction::AddedToQueue
        );
        {
            let admission = downloads.spawner.admission();
            assert_eq!(admission.queue_len(), 0);
            assert!(admission.source_counts.is_empty());
            assert!(admission.source_locks.is_empty());
            assert_eq!(admission.local_waits.len(), 1);
        }
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(4)).await;
        assert_eq!(
            downloads.download_and_verify(block.hash(), Some(peer.clone())),
            DownloadAction::AlreadyQueued
        );
        assert_eq!(
            downloads.download_and_verify(hash(99), Some(peer.clone())),
            DownloadAction::AddedToQueue
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_millis(1), requests.recv())
                .await?
                .expect("other block starts"),
            zn::Request::BlocksByHashFrom {
                hashes: IndexSet::from([hash(99)]),
                source: peer,
            }
        );
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert!(
            requests.try_recv().is_err(),
            "the resolved waiter respects the source limit"
        );
        {
            let mut admission = downloads.spawner.admission();
            let (replacement, _) = oneshot::channel();
            let (sender, _) = admission
                .cancel_handles
                .get_mut(&hash(99))
                .expect("other download is active");
            let _ = std::mem::replace(sender, replacement).send(());
        }
        let request = tokio::time::timeout(Duration::from_millis(1), requests.recv())
            .await?
            .expect("releasing capacity starts the waiting block without another announcement");
        assert!(
            matches!(request, zn::Request::BlocksByHashFrom { hashes, .. } if hashes == IndexSet::from([block.hash()]))
        );
        assert!(downloads.spawner.admission().local_waits.is_empty());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn failed_local_wait_resumes_when_global_download_capacity_is_released(
    ) -> Result<(), BoxError> {
        let block: Arc<block::Block> =
            zakura_test::vectors::BLOCK_MAINNET_1_BYTES.zcash_deserialize_into()?;
        let registry = PendingBlockRegistry::default();
        let registration = registry.insert(block.clone()).expect("registry is empty");
        let (mut downloads, mut requests) = downloads_reporting_requests(registry);
        // Exercise the same admission boundary with one available slot.
        downloads.spawner.full_verify_concurrency_limit = 1;
        assert_eq!(
            downloads.download_and_verify(hash(99), None),
            DownloadAction::AddedToQueue
        );
        tokio::time::timeout(Duration::from_millis(1), requests.recv())
            .await?
            .expect("first download starts");
        assert_eq!(
            downloads.download_and_verify(block.hash(), None),
            DownloadAction::AddedToQueue
        );
        registration.resolve(Err(()));
        tokio::task::yield_now().await;
        assert!(requests.try_recv().is_err());
        assert_eq!(downloads.spawner.admission().queue_len(), 1);
        {
            let mut admission = downloads.spawner.admission();
            let (replacement, _) = oneshot::channel();
            let (sender, _) = admission
                .cancel_handles
                .get_mut(&hash(99))
                .expect("first download is active");
            let _ = std::mem::replace(sender, replacement).send(());
        }
        assert_eq!(
            tokio::time::timeout(Duration::from_millis(1), requests.recv())
                .await?
                .expect("waiter is promoted"),
            zn::Request::BlocksByHash(IndexSet::from([block.hash()]))
        );
        assert_eq!(downloads.spawner.admission().queue_len(), 1);
        assert!(downloads.spawner.admission().local_waits.is_empty());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_downloads_cancels_local_waits() -> Result<(), BoxError> {
        let block: Arc<block::Block> =
            zakura_test::vectors::BLOCK_MAINNET_1_BYTES.zcash_deserialize_into()?;
        let registry = PendingBlockRegistry::default();
        let _registration = registry.insert(block.clone()).expect("registry is empty");
        let (mut downloads, mut requests) = downloads_reporting_requests(registry);
        downloads.download_and_verify(block.hash(), None);
        let admission = downloads.spawner.admission.clone();
        drop(downloads);
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(6)).await;
        assert!(
            requests.recv().await.is_none(),
            "shutdown never starts a download"
        );
        let admission = admission.lock().expect("test bookkeeping is not poisoned");
        assert!(admission.local_waits.is_empty());
        assert_eq!(admission.queue_len(), 0);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn abandoned_local_submission_starts_a_download() -> Result<(), BoxError> {
        let block: Arc<block::Block> =
            zakura_test::vectors::BLOCK_MAINNET_1_BYTES.zcash_deserialize_into()?;
        let registry = PendingBlockRegistry::default();
        let registration = registry.insert(block.clone()).expect("registry is empty");
        let (mut downloads, mut requests) = downloads_reporting_requests(registry);
        downloads.download_and_verify(block.hash(), None);
        drop(registration);
        assert_eq!(
            tokio::time::timeout(Duration::from_millis(1), requests.recv())
                .await?
                .expect("abandoned submission is downloaded"),
            zn::Request::BlocksByHash(IndexSet::from([block.hash()]))
        );
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn full_local_wait_set_falls_back_to_normal_download_admission() -> Result<(), BoxError> {
        let original: block::Block =
            zakura_test::vectors::BLOCK_MAINNET_1_BYTES.zcash_deserialize_into()?;
        let registry = PendingBlockRegistry::default();
        let (mut downloads, mut requests) = downloads_reporting_requests(registry.clone());
        let peer = zn::PeerSource::LegacySocket(([127, 0, 0, 1], 8233).into());
        downloads.download_and_verify(hash(99), Some(peer.clone()));
        tokio::time::timeout(Duration::from_millis(1), requests.recv())
            .await?
            .expect("occupying download starts");
        for nonce in 0..MAX_LOCAL_SUBMISSION_WAITS {
            let mut block = original.clone();
            let nonce = u8::try_from(nonce).expect("waiter bound fits in u8");
            Arc::make_mut(&mut block.header).nonce = [nonce; 32].into();
            let block = Arc::new(block);
            let registration = registry
                .insert(block.clone())
                .expect("previous entry was resolved");
            assert_eq!(
                downloads.download_and_verify(block.hash(), Some(peer.clone())),
                DownloadAction::AddedToQueue
            );
            registration.resolve(Err(()));
            tokio::task::yield_now().await;
        }
        assert_eq!(
            downloads.spawner.admission().local_waits.len(),
            MAX_LOCAL_SUBMISSION_WAITS
        );
        let mut overflow = original;
        Arc::make_mut(&mut overflow.header).nonce = [u8::MAX; 32].into();
        let overflow = Arc::new(overflow);
        let _registration = registry
            .insert(overflow.clone())
            .expect("registry has capacity");
        assert_eq!(
            downloads.download_and_verify(overflow.hash(), Some(peer)),
            DownloadAction::Deferred
        );
        assert_eq!(
            downloads.spawner.admission().local_waits.len(),
            MAX_LOCAL_SUBMISSION_WAITS
        );
        let other_peer = zn::PeerSource::LegacySocket(([127, 0, 0, 2], 8233).into());
        assert_eq!(
            downloads.download_and_verify(overflow.hash(), Some(other_peer.clone())),
            DownloadAction::AddedToQueue
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_millis(1), requests.recv())
                .await?
                .expect("overflow bypasses local waiting"),
            zn::Request::BlocksByHashFrom {
                hashes: IndexSet::from([overflow.hash()]),
                source: other_peer,
            }
        );
        assert_eq!(
            downloads.spawner.admission().local_waits.len(),
            MAX_LOCAL_SUBMISSION_WAITS
        );
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_local_wait_cannot_promote_after_parent_recovery() -> Result<(), BoxError> {
        let block: Arc<block::Block> =
            zakura_test::vectors::BLOCK_MAINNET_1_BYTES.zcash_deserialize_into()?;
        let hash = block.hash();
        let registry = PendingBlockRegistry::default();
        let registration = registry.insert(block).expect("registry is empty");
        let (mut downloads, mut requests) = downloads_reporting_requests(registry);
        let peer = zn::PeerSource::LegacySocket(([127, 0, 0, 1], 8233).into());
        downloads.download_and_verify(hash, Some(peer.clone()));
        let old_token = downloads.spawner.admission().local_waits[&hash].1.clone();
        let download = DownloadTask {
            hash,
            advertiser: Some(AdvertiserSource::from(peer.clone())),
            download_source: Some(peer.clone()),
            kind: DownloadKind::Advertised,
            pushed: None,
        };

        assert_eq!(
            downloads.spawner.recover_parent(hash, None),
            ParentRecovery::Requested
        );
        let recovery = downloads
            .spawned_receiver
            .try_recv()
            .expect("parent recovery registers its task");
        assert_eq!(
            tokio::time::timeout(Duration::from_millis(1), requests.recv()).await?,
            Some(zn::Request::BlocksByHash(IndexSet::from([hash])))
        );
        {
            let mut admission = downloads.spawner.admission();
            let (replacement, _) = oneshot::channel();
            let (sender, _) = admission
                .cancel_handles
                .get_mut(&hash)
                .expect("parent recovery is active");
            let _ = std::mem::replace(sender, replacement).send(());
        }
        assert!(tokio::time::timeout(Duration::from_millis(1), recovery)
            .await??
            .is_err());
        assert_eq!(downloads.spawner.admission().queue_len(), 0);

        // Exercise the promotion boundary as if the old task resumed after cancellation.
        assert!(downloads
            .spawner
            .try_promote_local_wait(&download, &old_token)
            .is_err());
        assert_eq!(downloads.spawner.admission().queue_len(), 0);
        assert_eq!(
            downloads.download_and_verify(hash, Some(peer.clone())),
            DownloadAction::AddedToQueue
        );
        let current_token = downloads.spawner.admission().local_waits[&hash].1.clone();
        assert!(downloads
            .spawner
            .try_promote_local_wait(&download, &old_token)
            .is_err());
        {
            let admission = downloads.spawner.admission();
            assert!(Arc::ptr_eq(&admission.local_waits[&hash].1, &current_token));
            assert_eq!(admission.queue_len(), 0);
            assert!(admission.source_counts.is_empty());
        }
        assert!(requests.try_recv().is_err(), "stale work sends no request");

        registration.resolve(Err(()));
        let active = downloads
            .spawner
            .try_promote_local_wait(&download, &current_token)?
            .expect("the current waiter can use the free slot");
        assert_eq!(
            tokio::time::timeout(Duration::from_millis(1), requests.recv()).await?,
            Some(zn::Request::BlocksByHashFrom {
                hashes: IndexSet::from([hash]),
                source: peer,
            })
        );
        assert!(downloads.spawner.admission().local_waits.is_empty());
        drop(downloads);
        assert!(tokio::time::timeout(Duration::from_millis(1), active)
            .await??
            .is_err());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn parent_recovery_bypasses_a_local_submission_wait() -> Result<(), BoxError> {
        let block: Arc<block::Block> =
            zakura_test::vectors::BLOCK_MAINNET_1_BYTES.zcash_deserialize_into()?;
        let registry = PendingBlockRegistry::default();
        let _registration = registry.insert(block.clone()).expect("registry is empty");
        let (mut downloads, mut requests) = downloads_reporting_requests(registry);
        downloads.download_and_verify(block.hash(), None);
        assert_eq!(
            downloads.spawner.recover_parent(block.hash(), None),
            ParentRecovery::Requested
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_millis(1), requests.recv())
                .await?
                .expect("parent is requested without waiting"),
            zn::Request::BlocksByHash(IndexSet::from([block.hash()]))
        );
        tokio::task::yield_now().await;
        assert!(downloads.spawner.admission().local_waits.is_empty());
        assert_eq!(downloads.spawner.admission().queue_len(), 1);
        Ok(())
    }

    /// A peer announces a block this node is verifying from its own submission. The download
    /// waits for the local verdict, and a commit means the peer's copy is never requested.
    #[tokio::test]
    async fn local_submission_that_commits_is_not_downloaded() -> Result<(), BoxError> {
        let block: Arc<block::Block> =
            zakura_test::vectors::BLOCK_MAINNET_1_BYTES.zcash_deserialize_into()?;
        let pending_blocks = zakura_rpc::PendingBlockRegistry::default();
        let registration = pending_blocks
            .insert(block.clone())
            .expect("an empty registry accepts the block");
        let (mut downloads, mut network_rx) = downloads_reporting_requests(pending_blocks);
        let (trace, mut trace_rx) = local_submission_wait_trace();
        downloads = downloads.with_trace(trace);
        let peer = zn::PeerSource::LegacySocket(([127, 0, 0, 1], 8233).into());

        assert_eq!(
            downloads.download_and_verify(block.hash(), Some(peer)),
            DownloadAction::AddedToQueue
        );
        let finished = tokio::spawn(async move { downloads.next().await.is_some() });
        assert!(
            tokio::time::timeout(Duration::from_millis(200), network_rx.recv())
                .await
                .is_err(),
            "the block is not requested while the local submission is being verified"
        );

        registration.resolve(Ok(block.clone()));
        assert!(tokio::time::timeout(Duration::from_secs(5), finished).await??);
        assert!(
            network_rx.try_recv().is_err(),
            "a committed local submission is never requested from the peer"
        );
        assert_local_submission_wait_trace(&mut trace_rx, block.hash(), "committed");
        Ok(())
    }

    fn local_submission_wait_trace() -> (
        JsonlEventEmitter,
        mpsc::Receiver<zakura_jsonl_trace::JsonlWriteEvent>,
    ) {
        let (sender, receiver) = mpsc::channel(1);
        (
            JsonlEventEmitter::new(zakura_jsonl_trace::JsonlTracer::new(sender), "test-node"),
            receiver,
        )
    }

    fn assert_local_submission_wait_trace(
        receiver: &mut mpsc::Receiver<zakura_jsonl_trace::JsonlWriteEvent>,
        hash: block::Hash,
        outcome: &str,
    ) -> u64 {
        let event = receiver
            .try_recv()
            .expect("the completed wait emits a trace");
        assert_eq!(event.file_name, "commit_state.jsonl");
        let row: serde_json::Value =
            serde_json::from_slice(&event.line).expect("the trace is valid JSON");
        assert_eq!(row["event"], "local_submission_wait_finished");
        assert_eq!(row["hash"], hash.to_string());
        assert_eq!(row["outcome"], outcome);
        assert_eq!(row["node"], "test-node");
        assert!(row["ts"].is_u64());
        assert!(row["process_trace_id"].is_string());
        assert!(receiver.try_recv().is_err(), "each wait emits one outcome");
        row["elapsed_us"]
            .as_u64()
            .expect("the wait duration is recorded")
    }

    /// An unresolved local submission delays the peer request for at most five seconds.
    #[tokio::test(start_paused = true)]
    async fn unresolved_local_submission_is_downloaded_after_five_seconds() -> Result<(), BoxError>
    {
        let block: Arc<block::Block> =
            zakura_test::vectors::BLOCK_MAINNET_1_BYTES.zcash_deserialize_into()?;
        let pending_blocks = zakura_rpc::PendingBlockRegistry::default();
        let _registration = pending_blocks
            .insert(block.clone())
            .expect("an empty registry accepts the block");
        let (mut downloads, mut network_rx) = downloads_reporting_requests(pending_blocks);
        let (trace, mut trace_rx) = local_submission_wait_trace();
        downloads = downloads.with_trace(trace);
        let peer = zn::PeerSource::LegacySocket(([127, 0, 0, 1], 8233).into());

        assert_eq!(
            downloads.download_and_verify(block.hash(), Some(peer.clone())),
            DownloadAction::AddedToQueue
        );
        let poll_task = tokio::spawn(async move {
            let _ = downloads.next().await;
        });
        tokio::task::yield_now().await;

        tokio::time::advance(Duration::from_secs(4)).await;
        assert!(
            matches!(
                network_rx.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ),
            "the peer request waits while the local submission still has time to finish"
        );

        tokio::time::advance(Duration::from_secs(1)).await;
        let request = tokio::time::timeout(Duration::from_millis(1), network_rx.recv())
            .await?
            .expect("network request channel is open");
        assert_eq!(
            request,
            zn::Request::BlocksByHashFrom {
                hashes: IndexSet::from([block.hash()]),
                source: peer,
            }
        );
        assert_eq!(
            assert_local_submission_wait_trace(&mut trace_rx, block.hash(), "unresolved"),
            5_000_000
        );
        poll_task.abort();
        Ok(())
    }

    /// If this node's own submission of an announced block fails, the peer's copy is
    /// downloaded, so a bad local body cannot hide a good block.
    #[tokio::test]
    async fn local_submission_that_fails_is_downloaded_from_the_peer() -> Result<(), BoxError> {
        let block: Arc<block::Block> =
            zakura_test::vectors::BLOCK_MAINNET_1_BYTES.zcash_deserialize_into()?;
        let pending_blocks = zakura_rpc::PendingBlockRegistry::default();
        let registration = pending_blocks
            .insert(block.clone())
            .expect("an empty registry accepts the block");
        let (mut downloads, mut network_rx) = downloads_reporting_requests(pending_blocks);
        let (trace, mut trace_rx) = local_submission_wait_trace();
        downloads = downloads.with_trace(trace);
        let peer = zn::PeerSource::LegacySocket(([127, 0, 0, 1], 8233).into());

        assert_eq!(
            downloads.download_and_verify(block.hash(), Some(peer.clone())),
            DownloadAction::AddedToQueue
        );
        let poll_task = tokio::spawn(async move {
            let _ = downloads.next().await;
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(200), network_rx.recv())
                .await
                .is_err(),
            "the block is not requested while the local submission is being verified"
        );

        registration.resolve(Err(()));
        let request = tokio::time::timeout(Duration::from_secs(5), network_rx.recv())
            .await?
            .expect("network request channel is open");
        assert_eq!(
            request,
            zn::Request::BlocksByHashFrom {
                hashes: IndexSet::from([block.hash()]),
                source: peer,
            }
        );
        assert_local_submission_wait_trace(&mut trace_rx, block.hash(), "failed");
        poll_task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn substituted_block_response_is_rejected_and_cleans_up_requested_hash(
    ) -> Result<(), BoxError> {
        let requested_block: Arc<block::Block> =
            zakura_test::vectors::BLOCK_MAINNET_1_BYTES.zcash_deserialize_into()?;
        let substitute_block: Arc<block::Block> =
            zakura_test::vectors::BLOCK_MAINNET_2_BYTES.zcash_deserialize_into()?;
        let requested_hash = requested_block.hash();
        assert_ne!(requested_hash, substitute_block.hash());

        let peer_id =
            zn::zakura::ZakuraPeerId::new(vec![7; 32]).expect("test peer id is within bounds");
        let source = zn::PeerSource::Zakura(peer_id);

        // The peer answers a single-hash request with a *different* valid block.
        let substitute = substitute_block.clone();
        let network = BoxCloneService::new(service_fn(move |request: zn::Request| {
            let substitute = substitute.clone();
            async move {
                let (zn::Request::BlocksByHashFrom { .. } | zn::Request::BlocksByHash(_)) = request
                else {
                    return Err("unexpected network request".into());
                };
                Ok(zn::Response::Blocks(vec![Available((
                    substitute.into(),
                    None,
                ))]))
            }
        }));

        // The verifier would happily commit whatever block it is handed.
        let verifier = BoxCloneService::new(service_fn(
            |request: zakura_consensus::Request| async move {
                let zakura_consensus::Request::Commit(block) = request else {
                    return Err("unexpected verifier request".into());
                };
                Ok(block.hash())
            },
        ));

        let (_tip_sender, latest_chain_tip, _tip_change) =
            zs::ChainTipSender::new(None, &Network::Mainnet);
        let mut downloads = Downloads::new(
            crate::components::test_misbehavior::reporter(),
            MAX_INBOUND_CONCURRENCY,
            false,
            network,
            verifier,
            BoxCloneService::new(service_fn(|request| async move {
                match request {
                    zs::Request::KnownBlock(_) => Ok(zs::Response::KnownBlock(None)),
                    request => Err(format!("unexpected state request: {request:?}").into()),
                }
            })),
            latest_chain_tip,
            Network::Mainnet,
        );

        assert_eq!(
            downloads.download_and_verify(requested_hash, Some(source)),
            DownloadAction::AddedToQueue
        );

        // The download must fail rather than accept the substituted block.
        let result = tokio::time::timeout(Duration::from_secs(1), downloads.next())
            .await
            .expect("download completes")
            .expect("downloads stream is open");
        assert!(
            result.is_err(),
            "a substituted block must be rejected, not accepted as {result:?}",
        );

        // Cleanup must key on the requested hash: no stale queue or source-count
        // state may remain under the originally requested hash.
        let admission = downloads.spawner.admission();
        assert!(
            admission.cancel_handles.is_empty(),
            "queue entry under the requested hash must be removed",
        );
        assert!(
            admission.source_counts.is_empty(),
            "source accounting must be decremented for the requested hash",
        );
        assert!(admission.source_locks.is_empty());
        assert_eq!(admission.queue_len(), 0);

        Ok(())
    }

    /// A pushed block is verified without a download, and its `inv` does not queue it again.
    #[tokio::test]
    async fn pushed_block_is_verified_without_download() -> Result<(), BoxError> {
        let block: Arc<block::Block> =
            zakura_test::vectors::BLOCK_MAINNET_1_BYTES.zcash_deserialize_into()?;
        let hash = block.hash();
        let source = zn::PeerSource::LegacySocket("203.0.113.7:8233".parse()?);

        let network = BoxCloneService::new(service_fn(|request: zn::Request| async move {
            Err(format!("a pushed block must not be downloaded: {request:?}").into())
        }));
        let verifier = BoxCloneService::new(service_fn(
            |request: zakura_consensus::Request| async move {
                let zakura_consensus::Request::Commit(block) = request else {
                    return Err("unexpected verifier request".into());
                };
                Ok(block.hash())
            },
        ));
        let (_tip_sender, latest_chain_tip, _tip_change) =
            zs::ChainTipSender::new(None, &Network::Mainnet);
        let mut downloads = Downloads::new(
            crate::components::test_misbehavior::reporter(),
            MAX_INBOUND_CONCURRENCY,
            false,
            network,
            verifier,
            BoxCloneService::new(service_fn(|request| async move {
                match request {
                    zs::Request::KnownBlock(_) => Ok(zs::Response::KnownBlock(None)),
                    request => Err(format!("unexpected state request: {request:?}").into()),
                }
            })),
            latest_chain_tip,
            Network::Mainnet,
        );

        assert_eq!(
            downloads.verify_pushed(block.into(), Some(source.clone())),
            DownloadAction::AddedToQueue
        );
        assert_eq!(
            downloads.download_and_verify(hash, Some(source)),
            DownloadAction::AlreadyQueued,
            "the inv that follows a push does not start a download"
        );
        assert_eq!(
            downloads.download_and_verify(
                hash,
                Some(zn::PeerSource::LegacySocket("203.0.113.8:8233".parse()?,))
            ),
            DownloadAction::AlreadyQueued,
        );

        let verified = tokio::time::timeout(Duration::from_secs(1), downloads.next())
            .await
            .expect("verification completes")
            .expect("downloads stream is open");
        assert_eq!(verified.map_err(|(error, _)| error)?, hash);
        assert_eq!(downloads.spawner.admission().queue_len(), 0);
        assert!(
            downloads.next().await.is_none(),
            "a successful push needs no replacement"
        );

        Ok(())
    }

    /// A legacy peer's block announced while its previous block still verifies is requested
    /// from that peer as soon as the previous block finishes, instead of waiting for the syncer.
    #[tokio::test]
    async fn advert_from_a_busy_source_downloads_when_its_slot_frees() -> Result<(), BoxError> {
        let parent: Arc<block::Block> =
            zakura_test::vectors::BLOCK_MAINNET_1_BYTES.zcash_deserialize_into()?;
        let parent_hash = parent.hash();
        let follower = hash(2);
        let relay = zn::PeerSource::LegacySocket("203.0.113.7:8233".parse()?);

        let (network_tx, mut network_rx) = tokio::sync::mpsc::unbounded_channel();
        let release_verifier = Arc::new(tokio::sync::Notify::new());
        let verifier_gate = release_verifier.clone();
        let (_tip_sender, latest_chain_tip, _tip_change) =
            zs::ChainTipSender::new(None, &Network::Mainnet);
        let mut downloads = Downloads::new(
            crate::components::test_misbehavior::reporter(),
            MAX_INBOUND_CONCURRENCY,
            false,
            BoxCloneService::new(service_fn(move |request| {
                let network_tx = network_tx.clone();
                async move {
                    network_tx.send(request)?;
                    future::pending::<Result<zn::Response, BoxError>>().await
                }
            })),
            BoxCloneService::new(service_fn(move |request: zakura_consensus::Request| {
                let verifier_gate = verifier_gate.clone();
                async move {
                    let zakura_consensus::Request::Commit(block) = request else {
                        return Err("unexpected verifier request".into());
                    };
                    verifier_gate.notified().await;
                    Ok(block.hash())
                }
            })),
            BoxCloneService::new(service_fn(|request| async move {
                match request {
                    zs::Request::KnownBlock(_) => Ok(zs::Response::KnownBlock(None)),
                    request => Err(format!("unexpected state request: {request:?}").into()),
                }
            })),
            latest_chain_tip,
            Network::Mainnet,
        );

        assert_eq!(
            downloads.verify_pushed(parent.into(), Some(relay.clone())),
            DownloadAction::AddedToQueue
        );
        assert_eq!(
            downloads.download_and_verify(follower, Some(relay.clone())),
            DownloadAction::Deferred
        );
        assert!(
            network_rx.try_recv().is_err(),
            "the follower waits for the relay's slot"
        );

        release_verifier.notify_one();
        let verified = tokio::time::timeout(Duration::from_secs(1), downloads.next())
            .await
            .expect("the pushed block verifies")
            .expect("downloads stream is open");
        assert_eq!(verified.map_err(|(error, _)| error)?, parent_hash);

        let request = tokio::time::timeout(Duration::from_secs(1), network_rx.recv())
            .await
            .expect("the follower is requested once the relay's slot frees")
            .expect("network request channel is open");
        assert_eq!(
            request,
            zn::Request::BlocksByHashFrom {
                hashes: IndexSet::from([follower]),
                source: relay,
            }
        );

        Ok(())
    }

    /// A peer's deferred block waits behind a download that was already waiting for that peer's
    /// slot, so the peer cannot hold back this node's own failed submission by announcing others.
    #[tokio::test(start_paused = true)]
    async fn deferred_block_waits_behind_a_local_submission_waiting_for_its_source(
    ) -> Result<(), BoxError> {
        let block: Arc<block::Block> =
            zakura_test::vectors::BLOCK_MAINNET_1_BYTES.zcash_deserialize_into()?;
        let registry = PendingBlockRegistry::default();
        let registration = registry.insert(block.clone()).expect("registry is empty");
        let (mut downloads, mut requests) = downloads_reporting_requests(registry);
        let peer = zn::PeerSource::LegacySocket(([127, 0, 0, 1], 8233).into());

        assert_eq!(
            downloads.download_and_verify(hash(99), Some(peer.clone())),
            DownloadAction::AddedToQueue
        );
        tokio::time::timeout(Duration::from_millis(1), requests.recv())
            .await?
            .expect("the peer's first block starts");
        assert_eq!(
            downloads.download_and_verify(block.hash(), Some(peer.clone())),
            DownloadAction::AddedToQueue
        );
        assert_eq!(
            downloads.download_and_verify(hash(98), Some(peer.clone())),
            DownloadAction::Deferred
        );
        registration.resolve(Err(()));
        tokio::task::yield_now().await;
        assert!(
            requests.try_recv().is_err(),
            "the peer's slot is still busy"
        );

        // The local submission's download takes the first freed slot, and the deferred block
        // takes the next one.
        for (finished, next) in [(hash(99), block.hash()), (block.hash(), hash(98))] {
            {
                let mut admission = downloads.spawner.admission();
                let (replacement, _) = oneshot::channel();
                let (sender, _) = admission
                    .cancel_handles
                    .get_mut(&finished)
                    .expect("the peer's current download is active");
                let _ = std::mem::replace(sender, replacement).send(());
            }

            assert_eq!(
                tokio::time::timeout(Duration::from_millis(1), requests.recv())
                    .await?
                    .expect("the freed slot starts the next block"),
                zn::Request::BlocksByHashFrom {
                    hashes: IndexSet::from([next]),
                    source: peer.clone(),
                }
            );
        }
        Ok(())
    }

    /// A block pushed while its hash downloads is verified without waiting for the download. A
    /// pushed body that fails its checks or verification leaves the download to finish.
    #[tokio::test]
    async fn push_during_download_joins_it() -> Result<(), BoxError> {
        let canonical: Arc<Block> =
            zakura_test::vectors::BLOCK_MAINNET_1_BYTES.zcash_deserialize_into()?;
        let hash = canonical.hash();
        let announcer = zn::PeerSource::LegacySocket("203.0.113.7:8233".parse()?);
        let pusher = zn::PeerSource::LegacySocket("203.0.113.8:8233".parse()?);

        let without_transactions = {
            let mut block = canonical.as_ref().clone();
            block.transactions.clear();
            Arc::new(block)
        };
        let far_ahead = poison_coinbase_height(&canonical, block::Height(999_999));

        for (pushed, pushed_is_valid) in [
            (canonical.clone(), true),
            (without_transactions, false),
            (far_ahead, false),
        ] {
            assert_eq!(pushed.hash(), hash);
            let (requested_tx, mut requested_rx) = mpsc::unbounded_channel();
            let reply = Arc::new(tokio::sync::Semaphore::new(0));
            let network_reply = reply.clone();
            let network_block = canonical.clone();
            let network = BoxCloneService::new(service_fn(move |request: zn::Request| {
                let canonical = network_block.clone();
                let requested_tx = requested_tx.clone();
                let reply = network_reply.clone();
                async move {
                    requested_tx.send(request)?;
                    let _permit = reply.acquire().await?;
                    Ok(zn::Response::Blocks(vec![Available((
                        canonical.into(),
                        None,
                    ))]))
                }
            }));
            let verifier = BoxCloneService::new(service_fn(
                |request: zakura_consensus::Request| async move {
                    let zakura_consensus::Request::Commit(block) = request else {
                        return Err("unexpected verifier request".into());
                    };
                    assert_eq!(block.coinbase_height(), Some(block::Height(1)));
                    Ok(block.hash())
                },
            ));
            let (_tip_sender, latest_chain_tip, _tip_change) =
                zs::ChainTipSender::new(None, &Network::Mainnet);
            let mut downloads = Downloads::new(
                crate::components::test_misbehavior::reporter(),
                MAX_INBOUND_CONCURRENCY,
                false,
                network,
                verifier,
                BoxCloneService::new(service_fn(|request| async move {
                    match request {
                        zs::Request::KnownBlock(_) => Ok(zs::Response::KnownBlock(None)),
                        request => Err(format!("unexpected state request: {request:?}").into()),
                    }
                })),
                latest_chain_tip,
                Network::Mainnet,
            );

            assert_eq!(
                downloads.download_and_verify(hash, Some(announcer.clone())),
                DownloadAction::AddedToQueue
            );
            requested_rx
                .recv()
                .await
                .expect("the download is requested");
            assert_eq!(
                downloads.verify_pushed(pushed.into(), Some(pusher.clone())),
                DownloadAction::AlreadyQueued
            );

            if !pushed_is_valid {
                assert!(
                    tokio::time::timeout(Duration::from_millis(100), downloads.next())
                        .await
                        .is_err(),
                    "an invalid pushed body waits for the download"
                );
                reply.add_permits(1);
            }
            let verified = tokio::time::timeout(Duration::from_secs(1), downloads.next())
                .await
                .expect("verification completes")
                .expect("downloads stream is open");
            assert_eq!(verified.map_err(|(error, _)| error)?, hash);
            assert_eq!(downloads.spawner.admission().queue_len(), 0);
            assert!(
                downloads.spawner.admission().pushed_copies.is_empty(),
                "a finished download releases its pushed copy sender"
            );
        }

        Ok(())
    }

    /// A pushed copy that fails verification, for any reason, leaves the download it joined to
    /// finish under the same queue slot and source charge, so a forged push can't cancel an
    /// honest download.
    #[tokio::test]
    async fn rejected_pushed_copy_falls_back_to_its_download() -> Result<(), BoxError> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let block: Arc<Block> =
            zakura_test::vectors::BLOCK_MAINNET_1_BYTES.zcash_deserialize_into()?;
        let hash = block.hash();
        let announcer = zn::PeerSource::LegacySocket("203.0.113.7:8233".parse()?);
        let pusher = zn::PeerSource::LegacySocket("203.0.113.8:8233".parse()?);

        let (requested_tx, mut requested_rx) = mpsc::unbounded_channel();
        let reply = Arc::new(tokio::sync::Semaphore::new(0));
        let network_reply = reply.clone();
        let network_block = block.clone();
        let network = BoxCloneService::new(service_fn(move |request: zn::Request| {
            let requested_tx = requested_tx.clone();
            let reply = network_reply.clone();
            let block = network_block.clone();
            async move {
                requested_tx.send(request)?;
                let _permit = reply.acquire().await?;
                Ok(zn::Response::Blocks(vec![Available((block.into(), None))]))
            }
        }));
        // Rejects the first body, the pushed copy, with an error no other copy is assumed to
        // fix, and accepts the next.
        let calls = Arc::new(AtomicUsize::new(0));
        let verifier_calls = calls.clone();
        let verifier = BoxCloneService::new(service_fn(move |_: zakura_consensus::Request| {
            let call = verifier_calls.fetch_add(1, Ordering::SeqCst);
            async move {
                if call == 0 {
                    Err::<block::Hash, BoxError>("header rejected".into())
                } else {
                    Ok(hash)
                }
            }
        }));
        let (_tip_sender, latest_chain_tip, _tip_change) =
            zs::ChainTipSender::new(None, &Network::Mainnet);
        let mut downloads = Downloads::new(
            crate::components::test_misbehavior::reporter(),
            MAX_INBOUND_CONCURRENCY,
            false,
            network,
            verifier,
            BoxCloneService::new(service_fn(|request| async move {
                match request {
                    zs::Request::KnownBlock(_) => Ok(zs::Response::KnownBlock(None)),
                    request => Err(format!("unexpected state request: {request:?}").into()),
                }
            })),
            latest_chain_tip,
            Network::Mainnet,
        );

        assert_eq!(
            downloads.download_and_verify(hash, Some(announcer)),
            DownloadAction::AddedToQueue
        );
        requested_rx
            .recv()
            .await
            .expect("the download is requested");
        assert_eq!(
            downloads.verify_pushed(block.into(), Some(pusher)),
            DownloadAction::AlreadyQueued
        );

        tokio::time::timeout(Duration::from_secs(1), async {
            while calls.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the pushed copy is verified");
        assert!(
            tokio::time::timeout(Duration::from_millis(100), downloads.next())
                .await
                .is_err(),
            "the download keeps running after the pushed copy is rejected"
        );
        assert_eq!(downloads.spawner.admission().queue_len(), 1);

        reply.add_permits(1);
        let verified = tokio::time::timeout(Duration::from_secs(1), downloads.next())
            .await
            .expect("verification completes")
            .expect("downloads stream is open");
        assert_eq!(verified.map_err(|(error, _)| error)?, hash);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(downloads.spawner.admission().queue_len(), 0);

        Ok(())
    }

    /// A rejected push must not consume a concurrent honest announcement of the same header.
    #[tokio::test]
    async fn rejected_push_preserves_concurrent_announcement() -> Result<(), BoxError> {
        let canonical: Arc<Block> =
            zakura_test::vectors::BLOCK_MAINNET_1_BYTES.zcash_deserialize_into()?;
        let hash = canonical.hash();
        let pusher = zn::PeerSource::LegacySocket("203.0.113.7:8233".parse()?);
        let honest = zn::PeerSource::LegacySocket("203.0.113.8:8233".parse()?);

        for (empty, honest_push, recovery_fails, other_peer) in [
            (true, false, false, true),
            (false, false, false, true),
            (true, true, false, true),
            (true, false, true, true),
            (true, false, false, false),
        ] {
            let malformed = if empty {
                let mut block = canonical.as_ref().clone();
                block.transactions.clear();
                Arc::new(block)
            } else {
                poison_coinbase_height(&canonical, block::Height(999_999))
            };
            assert_eq!(malformed.hash(), hash);
            let (requested_tx, mut requested_rx) = mpsc::unbounded_channel();
            let network_block = canonical.clone();
            let network = BoxCloneService::new(service_fn(move |request: zn::Request| {
                let canonical = network_block.clone();
                let requested_tx = requested_tx.clone();
                async move {
                    requested_tx.send(request)?;
                    if recovery_fails {
                        return Err("replacement download failed".into());
                    }
                    Ok(zn::Response::Blocks(vec![Available((
                        canonical.into(),
                        None,
                    ))]))
                }
            }));
            let gate = Arc::new(tokio::sync::Semaphore::new(0));
            let state_gate = gate.clone();
            let state = BoxCloneService::new(service_fn(move |request| {
                let gate = state_gate.clone();
                async move {
                    let _permit = gate.acquire().await?;
                    match request {
                        zs::Request::KnownBlock(_) => Ok(zs::Response::KnownBlock(None)),
                        request => Err(format!("unexpected state request: {request:?}").into()),
                    }
                }
            }));
            let verifier = BoxCloneService::new(service_fn(
                |request: zakura_consensus::Request| async move {
                    let zakura_consensus::Request::Commit(block) = request else {
                        return Err("unexpected verifier request".into());
                    };
                    assert_eq!(block.coinbase_height(), Some(block::Height(1)));
                    Ok(block.hash())
                },
            ));
            let (_tip_sender, latest_chain_tip, _tip_change) =
                zs::ChainTipSender::new(None, &Network::Mainnet);
            let mut downloads = Downloads::new(
                crate::components::test_misbehavior::reporter(),
                MAX_INBOUND_CONCURRENCY,
                false,
                network,
                verifier,
                state,
                latest_chain_tip,
                Network::Mainnet,
            );
            assert_eq!(
                downloads.verify_pushed(malformed.into(), Some(pusher.clone())),
                DownloadAction::AddedToQueue
            );
            let announcer = if other_peer {
                honest.clone()
            } else {
                pusher.clone()
            };
            let announcement = if honest_push {
                downloads.verify_pushed(canonical.clone().into(), Some(announcer))
            } else {
                downloads.download_and_verify(hash, Some(announcer))
            };
            assert_eq!(announcement, DownloadAction::AlreadyQueued);
            gate.add_permits(1);
            let mut recovered = false;
            for _ in 0..if other_peer { 2 } else { 1 } {
                match tokio::time::timeout(Duration::from_secs(1), downloads.next())
                    .await?
                    .expect("the failed push and replacement both produce results")
                {
                    Ok(verified) => {
                        assert_eq!(verified, hash);
                        recovered = true;
                    }
                    Err((error, address)) => {
                        if error.to_string() == "gossiped block with no height" {
                            assert_eq!(address, Some("203.0.113.7:8233".parse()?));
                        }
                    }
                }
            }
            assert_eq!(
                recovered,
                other_peer && !recovery_fails,
                "the honest announcement must survive the rejected push"
            );
            if other_peer {
                let request = requested_rx.try_recv().expect("one replacement download");
                assert!(
                    matches!(request, zn::Request::BlocksByHashFrom { hashes, source }
                    if hashes == std::iter::once(hash).collect::<IndexSet<_>>() && source == honest)
                );
            }
            assert!(
                requested_rx.try_recv().is_err(),
                "recovery is bounded to one download"
            );
            assert_eq!(downloads.spawner.admission().queue_len(), 0);
            assert!(downloads.next().await.is_none());
            assert!(downloads.spawner.admission().pushes.is_empty());
            assert!(downloads.spawner.admission().source_counts.is_empty());
        }
        Ok(())
    }

    /// Builds a [`zs::LatestChainTip`] reporting `height` and `hash` as the best tip.
    ///
    /// The tip block's contents are irrelevant to the height check, so an arbitrary block is
    /// reused and its identity fields overridden.
    pub(super) fn chain_tip_at(
        height: block::Height,
        hash: block::Hash,
    ) -> (zs::ChainTipSender, zs::LatestChainTip) {
        let any_block: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_1_BYTES
            .zcash_deserialize_into()
            .expect("test vector deserializes");

        let mut tip_block: zs::ChainTipBlock =
            zs::SemanticallyVerifiedBlock::from(any_block).into();
        tip_block.hash = hash;
        tip_block.height = height;

        let (mut tip_sender, latest_chain_tip, _tip_change) =
            zs::ChainTipSender::new(None, &Network::Mainnet);
        tip_sender.set_finalized_tip(tip_block);

        (tip_sender, latest_chain_tip)
    }

    /// Moves the tip reported by a [`chain_tip_at`] sender.
    pub(super) fn set_tip(
        tip_sender: &mut zs::ChainTipSender,
        height: block::Height,
        hash: block::Hash,
    ) {
        let any_block: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_1_BYTES
            .zcash_deserialize_into()
            .expect("test vector deserializes");

        let mut tip_block: zs::ChainTipBlock =
            zs::SemanticallyVerifiedBlock::from(any_block).into();
        tip_block.hash = hash;
        tip_block.height = height;

        tip_sender.set_finalized_tip(tip_block);
    }

    /// Builds a gossip [`Downloads`] whose network service returns `block` for any request.
    fn downloads_returning(
        block: Arc<Block>,
        advertiser_addr: PeerSocketAddr,
        latest_chain_tip: zs::LatestChainTip,
    ) -> Downloads<PendingNetwork, PendingVerifier, PendingState> {
        Downloads::new(
            crate::components::test_misbehavior::reporter(),
            MAX_INBOUND_CONCURRENCY,
            false,
            BoxCloneService::new(service_fn(move |_request| {
                let block = block.clone();
                async move {
                    Ok(zn::Response::Blocks(vec![Available((
                        block.into(),
                        Some(advertiser_addr),
                    ))]))
                }
            })),
            BoxCloneService::new(service_fn(|_request| {
                future::pending::<Result<block::Hash, BoxError>>()
            })),
            // The download path asks the state whether it already has the block, before any
            // height check runs. Answering `None` lets the download proceed.
            BoxCloneService::new(service_fn(|request| async move {
                match request {
                    zs::Request::KnownBlock(_) => Ok(zs::Response::KnownBlock(None)),
                    request => Err(format!("unexpected state request: {request:?}").into()),
                }
            })),
            latest_chain_tip,
            Network::Mainnet,
        )
    }

    /// The gossip path must reject a tip child whose coinbase height was rewritten, and keep the
    /// advertiser so the peer can be scored.
    ///
    /// This is the path that matters most for miners: an `inv` for the new tip normally arrives
    /// here first, and honest peers' `inv`s for the same hash are dropped as `AlreadyQueued`
    /// while the poisoned download is outstanding.
    #[tokio::test]
    async fn gossiped_tip_child_rejects_poisoned_coinbase_height() {
        let canonical: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_1687107_BYTES
            .zcash_deserialize_into()
            .expect("test vector deserializes");
        let canonical_hash = canonical.hash();
        let parent_hash = canonical.header.previous_block_hash;

        let poisoned = poison_coinbase_height(&canonical, block::Height(1));
        assert_eq!(
            poisoned.hash(),
            canonical_hash,
            "the poisoned body still answers for the advertised hash"
        );

        let advertiser_addr: PeerSocketAddr = "127.0.0.1:8233".parse().expect("valid peer address");
        let (_tip_sender, latest_chain_tip) = chain_tip_at(block::Height(1_687_106), parent_hash);

        let mut downloads = downloads_returning(poisoned, advertiser_addr, latest_chain_tip);

        assert_eq!(
            downloads.download_and_verify(
                canonical_hash,
                Some(zn::PeerSource::LegacySocket(advertiser_addr)),
            ),
            DownloadAction::AddedToQueue
        );

        let (error, addr) = downloads
            .next()
            .await
            .expect("the download task produces a result")
            .expect_err("a poisoned tip child must be rejected");

        assert_eq!(
            addr,
            Some(advertiser_addr),
            "the advertiser must be preserved so Inbound can score the peer"
        );

        let mismatch = error
            .downcast_ref::<GossipedTipChildHeightMismatch>()
            .expect("the error must be the typed mismatch that Inbound scores");

        assert_eq!(mismatch.height, block::Height(1));
        assert_eq!(mismatch.expected_height, block::Height(1_687_107));
        assert_eq!(mismatch.hash, canonical_hash);
    }

    /// Weak-work gossip must fail before parent recovery or semantic verification.
    #[tokio::test]
    async fn mainnet_work_floor_rejects_gossip_before_parent_recovery() {
        use zakura_chain::work::difficulty::ParameterDifficulty as _;

        let floor = crate::components::download_work::MAINNET_WORK_FLOOR_HEIGHT;
        for tip_height in [floor.previous().unwrap(), floor] {
            // An unrelated parent skips tip-child authentication. Neither an old nor a
            // new claimed height can bypass the floor once our tip reaches the fixed height.
            for height in [floor.previous().unwrap(), floor, floor.next().unwrap()] {
                if tip_height < floor && height <= floor {
                    continue;
                }
                let canonical: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_1687107_BYTES
                    .zcash_deserialize_into()
                    .expect("test vector deserializes");
                let mut candidate = poison_coinbase_height(&canonical, height);
                let block = Arc::make_mut(&mut candidate);
                *Arc::make_mut(&mut block.transactions[0]).expiry_height_mut() = height;
                let header = Arc::make_mut(&mut block.header);
                header.previous_block_hash = hash(0x55);
                header.difficulty_threshold =
                    Network::Mainnet.target_difficulty_limit().to_compact();
                header.merkle_root = block.transactions.iter().map(|tx| tx.hash()).collect();
                let candidate_hash = candidate.hash();
                let advertiser_addr = "127.0.0.1:8233".parse().unwrap();
                let (_tip_sender, latest_chain_tip) = chain_tip_at(tip_height, hash(0xAA));
                let mut downloads =
                    downloads_returning(candidate, advertiser_addr, latest_chain_tip);
                downloads.spawner.verifier = BoxCloneService::new(service_fn(|_| async {
                    Err::<block::Hash, BoxError>(
                        "weak-work block reached semantic verification".into(),
                    )
                }));

                assert_eq!(
                    downloads.download_and_verify(
                        candidate_hash,
                        Some(zn::PeerSource::LegacySocket(advertiser_addr)),
                    ),
                    DownloadAction::AddedToQueue
                );
                let (error, addr) = tokio::time::timeout(Duration::from_secs(5), downloads.next())
                    .await
                    .expect("the work floor rejects without waiting on the parent")
                    .unwrap()
                    .unwrap_err();
                assert!(
                    error.to_string().contains("Mainnet admission floor"),
                    "{error}"
                );
                assert_eq!(addr, Some(advertiser_addr));
                assert!(crate::components::inbound::block_misbehavior(error, addr).is_none());
            }
        }
    }

    /// A gossiped block that is not a tip child keeps the existing behind-tip policy, and stays
    /// unattributed as before.
    #[tokio::test]
    async fn gossiped_non_tip_child_keeps_the_behind_tip_policy() {
        let block1: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_1_BYTES
            .zcash_deserialize_into()
            .expect("test vector deserializes");
        let block1_hash = block1.hash();

        let advertiser_addr: PeerSocketAddr = "127.0.0.1:8233".parse().expect("valid peer address");
        // A tip far ahead of block 1, which is not block 1's parent.
        let (_tip_sender, latest_chain_tip) = chain_tip_at(block::Height(1_000_000), hash(0x11));

        let mut downloads = downloads_returning(block1, advertiser_addr, latest_chain_tip);

        assert_eq!(
            downloads.download_and_verify(
                block1_hash,
                Some(zn::PeerSource::LegacySocket(advertiser_addr)),
            ),
            DownloadAction::AddedToQueue
        );

        let (error, addr) = downloads
            .next()
            .await
            .expect("the download task produces a result")
            .expect_err("a block behind the finalized tip is still dropped");

        assert!(
            error
                .downcast_ref::<GossipedTipChildHeightMismatch>()
                .is_none(),
            "a non-tip-child must not be reported as a height mismatch"
        );
        assert_eq!(addr, None, "the behind-tip policy is unchanged");
    }

    /// A peer that sends a poisoned body loses its deferred block, so the slot it frees is left
    /// for the poisoned block's re-request instead of that peer's next announcement.
    #[tokio::test]
    async fn poisoned_download_drops_its_sources_deferred_block() {
        let canonical: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_1687107_BYTES
            .zcash_deserialize_into()
            .expect("test vector deserializes");
        let canonical_hash = canonical.hash();
        let poisoned = poison_coinbase_height(&canonical, block::Height(1));
        let poisoner_addr: PeerSocketAddr = "127.0.0.1:8233".parse().expect("valid peer address");
        let poisoner = zn::PeerSource::LegacySocket(poisoner_addr);
        let other = zn::PeerSource::LegacySocket("127.0.0.2:8233".parse().expect("valid address"));
        let (_tip_sender, latest_chain_tip) = chain_tip_at(
            block::Height(1_687_106),
            canonical.header.previous_block_hash,
        );

        // Only the canonical hash is served, with the poisoned body. Other downloads stay
        // in flight, holding their slots.
        let mut downloads = Downloads::new(
            crate::components::test_misbehavior::reporter(),
            MAX_INBOUND_CONCURRENCY,
            false,
            BoxCloneService::new(service_fn(move |request: zn::Request| {
                let poisoned = poisoned.clone();
                async move {
                    let hashes = match request {
                        zn::Request::BlocksByHashFrom { hashes, .. }
                        | zn::Request::BlocksByHash(hashes) => hashes,
                        request => return Err(format!("unexpected request: {request:?}").into()),
                    };
                    if !hashes.contains(&canonical_hash) {
                        return future::pending::<Result<zn::Response, BoxError>>().await;
                    }
                    Ok(zn::Response::Blocks(vec![Available((
                        poisoned.into(),
                        Some(poisoner_addr),
                    ))]))
                }
            })),
            BoxCloneService::new(service_fn(|_request| {
                future::pending::<Result<block::Hash, BoxError>>()
            })),
            BoxCloneService::new(service_fn(|request| async move {
                match request {
                    zs::Request::KnownBlock(_) => Ok(zs::Response::KnownBlock(None)),
                    request => Err(format!("unexpected state request: {request:?}").into()),
                }
            })),
            latest_chain_tip,
            Network::Mainnet,
        );
        downloads.spawner.full_verify_concurrency_limit = 2;

        assert_eq!(
            downloads.download_and_verify(canonical_hash, Some(poisoner.clone())),
            DownloadAction::AddedToQueue
        );
        assert_eq!(
            downloads.download_and_verify(hash(2), Some(poisoner)),
            DownloadAction::Deferred
        );
        assert_eq!(
            downloads.download_and_verify(hash(99), Some(other)),
            DownloadAction::AddedToQueue,
            "another peer's download takes the last free slot"
        );

        let (error, _) = downloads
            .next()
            .await
            .expect("the poisoned download finishes")
            .expect_err("a poisoned tip child is rejected");
        assert!(error.is::<GossipedTipChildHeightMismatch>());
        assert!(downloads.spawner.admission().deferred.is_empty());
        assert_eq!(
            downloads.retry_poisoned(canonical_hash),
            Some(DownloadAction::AddedToQueue),
            "the re-request takes the slot the poisoned download freed"
        );
    }

    /// The poisoned-body re-request is bounded, so a second attacker cannot keep the gossip
    /// path re-requesting the same hash indefinitely.
    #[tokio::test]
    async fn poisoned_retries_are_bounded_per_hash() {
        let mut downloads = pending_downloads();
        let poisoned_hash = hash(1);

        assert_eq!(
            downloads.retry_poisoned(poisoned_hash),
            Some(DownloadAction::AddedToQueue),
            "the first retry dispatches a replacement download"
        );

        // The replacement is still in flight, so further retries are refused by the per-hash
        // dedupe. They still spend the budget, which is why `retry_poisoned` logs the action
        // rather than claiming the block was re-requested.
        for attempt in 2..=POISONED_GOSSIP_BLOCK_RETRY_LIMIT {
            assert_eq!(
                downloads.retry_poisoned(poisoned_hash),
                Some(DownloadAction::AlreadyQueued),
                "retry {attempt} is within the budget, but is refused while one is in flight"
            );
        }

        assert!(
            downloads.retry_poisoned(poisoned_hash).is_none(),
            "the block is left to the syncer once the budget is exhausted"
        );

        // The budget is per hash, so an unrelated block is unaffected.
        assert!(
            downloads.retry_poisoned(hash(2)).is_some(),
            "a different hash keeps its own budget"
        );

        // Exhaustion is sticky. Clearing the entry here would let a peer buy three more
        // re-requests by poisoning the same hash again.
        for _ in 0..3 {
            assert!(
                downloads.retry_poisoned(poisoned_hash).is_none(),
                "an exhausted budget must not re-arm for the same hash"
            );
        }
    }

    /// Poisoned-retry budgets are dropped when the tip moves.
    ///
    /// The syncer, not gossip, commonly resolves a block whose gossip budget was exhausted —
    /// that is exactly what exhaustion asks for — and the syncer's downloads never reach this
    /// stream's `poll_next`. Without tip scoping those entries would accumulate for the life of
    /// the process.
    #[tokio::test]
    async fn poisoned_retry_budgets_are_scoped_to_the_tip() {
        let (mut tip_sender, latest_chain_tip) = chain_tip_at(block::Height(100), hash(0xAA));
        let mut downloads = pending_downloads_with_tip(latest_chain_tip);
        let poisoned_hash = hash(1);

        for _ in 0..POISONED_GOSSIP_BLOCK_RETRY_LIMIT {
            assert!(downloads.retry_poisoned(poisoned_hash).is_some());
        }
        assert!(
            downloads.retry_poisoned(poisoned_hash).is_none(),
            "the budget is exhausted while the tip is unchanged"
        );
        assert_eq!(downloads.poisoned_retries.counts.len(), 1);

        // The block is resolved by the syncer, so the tip moves without this stream ever seeing
        // a successful download for the hash.
        set_tip(&mut tip_sender, block::Height(101), hash(0xBB));

        assert!(
            downloads.retry_poisoned(hash(2)).is_some(),
            "a child of the new tip gets a fresh budget"
        );
        assert!(
            !downloads
                .poisoned_retries
                .counts
                .contains_key(&poisoned_hash),
            "the stale entry must be dropped when the tip moves, not held for the process life"
        );
        assert_eq!(downloads.poisoned_retries.counts.len(), 1);
    }

    /// A downloaded block releases its budget, so a later poisoning of the same hash starts
    /// fresh.
    ///
    /// This is the one release path the `Downloads`-level tests cannot reach: they use
    /// `pending_downloads`, whose downloads never complete.
    #[test]
    fn a_downloaded_block_releases_its_budget() {
        let mut budgets = PoisonedRetryBudgets::default();
        let tip = Some(hash(0xAA));
        let poisoned_hash = hash(1);

        for _ in 0..POISONED_GOSSIP_BLOCK_RETRY_LIMIT {
            assert!(budgets.consume(poisoned_hash, tip).is_some());
        }
        assert_eq!(budgets.consume(poisoned_hash, tip), None);

        budgets.release(&poisoned_hash);

        assert_eq!(
            budgets.consume(poisoned_hash, tip),
            Some(1),
            "the budget restarts once the block has actually been downloaded"
        );
        assert_eq!(
            budgets.consume(hash(2), tip),
            Some(1),
            "releasing one hash leaves the others alone"
        );
    }
}

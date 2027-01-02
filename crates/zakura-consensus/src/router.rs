//! Top-level semantic block verification for Zebra.
//!
//! Verifies blocks using the [`CheckpointVerifier`] or full [`SemanticBlockVerifier`],
//! depending on the config and block height.
//!
//! # Correctness
//!
//! Block and transaction verification requests should be wrapped in a timeout, because:
//! - checkpoint verification waits for previous blocks, and
//! - full block and transaction verification wait for UTXOs from previous blocks.
//!
//! Otherwise, verification of out-of-order and invalid blocks and transactions can hang
//! indefinitely.

use core::fmt;
use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use futures::{FutureExt, TryFutureExt};
use thiserror::Error;
use tokio::sync::oneshot;
use tower::{buffer::Buffer, util::BoxService, Service, ServiceExt};
use tracing::{instrument, Instrument, Span};

use zakura_chain::{
    block::{self, Height},
    parameters::{checkpoint::list::CheckpointList, Network},
};

use zakura_node_services::mempool;
use zakura_node_services::task::{spawn_buffer, spawn_erased};
use zakura_rt::task::JoinHandle;
use zakura_state as zs;

use crate::{
    block::{AnnouncementClaims, Request, SemanticBlockVerifier, VerifyBlockError},
    checkpoint::{CheckpointVerifier, VerifyCheckpointError},
    error::{BlockError, TransactionError},
    transaction, BoxError, Config,
};

pub mod service_trait;

#[cfg(test)]
mod tests;

/// The bound for the chain verifier buffer.
///
/// We choose the verifier buffer bound based on the maximum number of
/// concurrent verifier users, to avoid contention:
///   - the `ChainSync` block download and verify stream
///   - the `Inbound` block download and verify stream
///   - the `Mempool` transaction download and verify stream
///   - a block miner component, which we might add in future, and
///   - 1 extra slot to avoid contention.
///
/// We deliberately add extra slots, because they only cost a small amount of
/// memory, but missing slots can significantly slow down Zebra.
const VERIFIER_BUFFER_BOUND: usize = 5;

/// The bound for the transaction verifier buffer.
///
/// The block verifier sends every transaction in a block through this buffer, so a large block
/// queues thousands of requests at once. With a few slots, the block verifier and the buffer's
/// worker take turns for each transaction instead of overlapping.
///
/// Queued requests share their transaction and output data with the block that holds them, so a
/// slot adds only its own bookkeeping. The queue is first in, first out, so a mempool request that
/// arrives behind a block's requests waits for their verifier setup, about a microsecond each.
/// Mempool verification has its own concurrency limit, so it doesn't rely on this bound for
/// backpressure.
const TRANSACTION_VERIFIER_BUFFER_BOUND: usize = 4096;

/// The block verifier router routes requests to either the checkpoint verifier or the
/// semantic block verifier, depending on the maximum checkpoint height.
///
/// # Correctness
///
/// Block verification requests should be wrapped in a timeout, so that
/// out-of-order and invalid requests do not hang indefinitely. See the [`router`](`crate::router`)
/// module documentation for details.
struct BlockVerifierRouter<S, V>
where
    S: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    S::Future: Send + 'static,
    V: Service<transaction::Request, Response = transaction::Response, Error = BoxError>
        + Send
        + Clone
        + 'static,
    V::Future: Send + 'static,
{
    /// The checkpointing block verifier.
    ///
    /// Always used for blocks before `Canopy`, optionally used for the entire checkpoint list.
    checkpoint: CheckpointVerifier<S>,

    /// The highest permitted checkpoint block.
    ///
    /// This height must be in the `checkpoint` verifier's checkpoint list.
    max_checkpoint_height: block::Height,

    /// The full semantic block verifier, used for blocks after `max_checkpoint_height`.
    block: SemanticBlockVerifier<S, V>,
}

/// Routes transaction-verifier reads around the serialized read-write state buffer.
///
/// The transaction verifier clones this router for every transaction, and most block
/// transactions never read state through it. The read service is shared, so that clone stays
/// cheap, and copied only for a read request. The mutex makes the shared service `Sync`
/// without requiring it of the service itself; it is held only to copy the service.
#[derive(Debug)]
struct TransactionStateRouter<S, R> {
    state: S,
    read_state: Arc<std::sync::Mutex<R>>,
}

impl<S: Clone, R> Clone for TransactionStateRouter<S, R> {
    fn clone(&self) -> Self {
        Self {
            state: self.state.clone(),
            read_state: Arc::clone(&self.read_state),
        }
    }
}

impl<S, R> TransactionStateRouter<S, R> {
    fn new(state: S, read_state: R) -> Self {
        Self {
            state,
            read_state: Arc::new(std::sync::Mutex::new(read_state)),
        }
    }
}

impl<S, R> Service<zs::Request> for TransactionStateRouter<S, R>
where
    S: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    S::Future: Send + 'static,
    R: Service<zs::ReadRequest, Response = zs::ReadResponse, Error = BoxError>
        + Send
        + Clone
        + 'static,
    R::Future: Send + 'static,
{
    type Response = zs::Response;
    type Error = BoxError;
    type Future =
        Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        // `call` selects the backing service from the request. Each selected service applies its
        // own readiness and backpressure inside the returned future.
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: zs::Request) -> Self::Future {
        let read_request = match request {
            zs::Request::CheckBestChainTipNullifiersAndAnchors(transaction) => {
                zs::ReadRequest::CheckBestChainTipNullifiersAndAnchors(transaction)
            }
            zs::Request::BestChainNextMedianTimePast => {
                zs::ReadRequest::BestChainNextMedianTimePast
            }
            zs::Request::UnspentBestChainUtxo(outpoint) => {
                zs::ReadRequest::UnspentBestChainUtxo(outpoint)
            }
            request => return self.state.clone().oneshot(request).boxed(),
        };

        let read_state = self
            .read_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        async move {
            let response = read_state.oneshot(read_request).await?;
            response.try_into().map_err(BoxError::from)
        }
        .boxed()
    }
}

/// Measures the unloaded latency of a read through the old buffered route and
/// the direct transaction-state route.
///
/// This helper is public only so the `state_read_routing` benchmark can use the
/// production router without exposing its implementation type.
#[cfg(feature = "internal-bench")]
#[doc(hidden)]
pub async fn benchmark_transaction_state_read_routing(
    requests: usize,
    buffered_first: bool,
) -> (std::time::Duration, std::time::Duration) {
    use zakura_chain::serialization::DateTime32;

    assert!(requests > 0, "the benchmark needs at least one request");

    let write_state = tower::service_fn(|request: zs::Request| async move {
        Err::<zs::Response, BoxError>(
            format!("unexpected write-state benchmark request: {request:?}").into(),
        )
    });
    let read_state = tower::service_fn(|request: zs::ReadRequest| async move {
        match request {
            zs::ReadRequest::BestChainNextMedianTimePast => Ok::<_, BoxError>(
                zs::ReadResponse::BestChainNextMedianTimePast(DateTime32::MIN),
            ),
            request => Err(format!("unexpected read-state benchmark request: {request:?}").into()),
        }
    });

    let direct = TransactionStateRouter::new(write_state, read_state);
    let buffered = Buffer::new(BoxService::new(direct.clone()), 1);

    direct
        .clone()
        .oneshot(zs::Request::BestChainNextMedianTimePast)
        .await
        .expect("the direct benchmark warmup succeeds");
    buffered
        .clone()
        .oneshot(zs::Request::BestChainNextMedianTimePast)
        .await
        .expect("the buffered benchmark warmup succeeds");

    async fn measure<S>(mut service: S, requests: usize) -> std::time::Duration
    where
        S: Service<zs::Request, Response = zs::Response, Error = BoxError>,
        S::Future: Send,
    {
        let start = std::time::Instant::now();
        for _ in 0..requests {
            let response = service
                .ready()
                .await
                .expect("the benchmark route becomes ready")
                .call(zs::Request::BestChainNextMedianTimePast)
                .await
                .expect("the benchmark route answers the read request");
            std::hint::black_box(response);
        }
        start.elapsed()
    }

    if buffered_first {
        let buffered_elapsed = measure(buffered, requests).await;
        let direct_elapsed = measure(direct, requests).await;
        (buffered_elapsed, direct_elapsed)
    } else {
        let direct_elapsed = measure(direct, requests).await;
        let buffered_elapsed = measure(buffered, requests).await;
        (buffered_elapsed, direct_elapsed)
    }
}

/// An error while semantically verifying a block.
//
// One or both of these error variants are at least 140 bytes
#[derive(Debug, Error)]
#[allow(missing_docs)]
pub enum RouterError {
    /// Block could not be checkpointed
    Checkpoint { source: Box<VerifyCheckpointError> },
    /// Block could not be full-verified
    Block { source: Box<VerifyBlockError> },
}

impl fmt::Display for RouterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&match self {
            RouterError::Checkpoint { source } => {
                format!("block could not be checkpointed due to: {source}")
            }
            RouterError::Block { source } => {
                format!("block could not be full-verified due to: {source}")
            }
        })
    }
}

impl From<VerifyCheckpointError> for RouterError {
    fn from(err: VerifyCheckpointError) -> Self {
        RouterError::Checkpoint {
            source: Box::new(err),
        }
    }
}

impl From<VerifyBlockError> for RouterError {
    fn from(err: VerifyBlockError) -> Self {
        RouterError::Block {
            source: Box::new(err),
        }
    }
}

impl RouterError {
    /// Whether local service failure or missing state prevented a mined-block verdict.
    /// A bad header can be retryable for body download but still rejects the submitted block.
    pub fn is_verification_unavailable(&self) -> bool {
        use zakura_header_chain::{
            BodyVerificationClass::Retryable,
            TransientBodyFailureKind::{MissingContext, Storage},
        };

        let missing_state = |error: &zs::ValidateContextError| {
            !matches!(error, zs::ValidateContextError::NonSequentialBlock { .. })
                && matches!(
                    error.body_verification_class(),
                    Retryable(MissingContext | Storage)
                )
        };
        let commit_unavailable = |error: &zs::CommitBlockError| match error {
            zs::CommitBlockError::ValidateContextError(error) => missing_state(error),
            _ => matches!(error.body_verification_class(), Retryable(_)),
        };

        let block_error = match self {
            Self::Block { source } => source.as_ref(),
            Self::Checkpoint { source } => match source.as_ref() {
                VerifyCheckpointError::VerifyBlock(error) => error,
                VerifyCheckpointError::CommitCheckpointVerified(source) => {
                    return source
                        .downcast_ref::<zs::CommitCheckpointVerifiedError>()
                        .map(zs::CommitCheckpointVerifiedError::inner)
                        .or_else(|| source.downcast_ref::<zs::CommitBlockError>())
                        .is_none_or(commit_unavailable);
                }
                VerifyCheckpointError::Finished
                | VerifyCheckpointError::Dropped
                | VerifyCheckpointError::Tip(_)
                | VerifyCheckpointError::CheckpointList(_)
                | VerifyCheckpointError::QueuedLimit
                | VerifyCheckpointError::ShuttingDown => return true,
                _ => return false,
            },
        };
        match block_error {
            VerifyBlockError::Depth { .. }
            | VerifyBlockError::StateService { .. }
            | VerifyBlockError::PowPolicy(_)
            | VerifyBlockError::ParentUnavailable { .. } => true,
            // This wrapper retains a verification error for the exact submitted bytes.
            // Only attributing that failure to the header needed more state.
            VerifyBlockError::AuthDataUnconfirmed { .. } => false,
            VerifyBlockError::Commit(error) => commit_unavailable(error),
            VerifyBlockError::Transaction(error)
            | VerifyBlockError::Block {
                source: BlockError::Transaction(error),
            } => match error {
                TransactionError::RecoveryVerifierUnavailable(_)
                | TransactionError::StateUnavailable(_)
                | TransactionError::InternalDowncastError(_)
                | TransactionError::SproutVerifierNotBuilt
                | TransactionError::TransparentInputNotFound => true,
                TransactionError::ValidateContextError(error) => missing_state(error),
                _ => false,
            },
            _ => false,
        }
    }

    /// Classify the concrete verifier failure selected by the routing boundary.
    pub fn body_verification_class(&self) -> zakura_header_chain::BodyVerificationClass {
        match self {
            Self::Checkpoint { source } => source.body_verification_class(),
            Self::Block { source } => source.body_verification_class(),
        }
    }

    /// Returns `true` if this is definitely a duplicate request.
    /// Some duplicate requests might not be detected, and therefore return `false`.
    pub fn is_duplicate_request(&self) -> bool {
        match self {
            RouterError::Checkpoint { source, .. } => source.is_duplicate_request(),
            RouterError::Block { source, .. } => source.is_duplicate_request(),
        }
    }

    /// See [`zs::ValidateContextError::is_auth_commitment_mismatch`].
    pub fn is_auth_commitment_mismatch(&self) -> bool {
        match self {
            RouterError::Checkpoint { source, .. } => source.is_auth_commitment_mismatch(),
            RouterError::Block { source, .. } => source.is_auth_commitment_mismatch(),
        }
    }

    /// See [`zs::ValidateContextError::is_descendant_of_auth_commitment_mismatch`].
    pub fn is_descendant_of_auth_commitment_mismatch(&self) -> bool {
        match self {
            RouterError::Checkpoint { source, .. } => {
                source.is_descendant_of_auth_commitment_mismatch()
            }
            RouterError::Block { source, .. } => source.is_descendant_of_auth_commitment_mismatch(),
        }
    }

    /// Returns the state location for duplicate commit requests.
    pub fn duplicate_location(&self) -> Option<&zs::KnownBlock> {
        match self {
            RouterError::Checkpoint { source, .. } => source.duplicate_location(),
            RouterError::Block { source, .. } => source.duplicate_location(),
        }
    }

    /// Returns a suggested misbehaviour score increment for a certain error.
    pub fn misbehavior_score(&self) -> u32 {
        // TODO: Adjust these values based on zcashd (#9258).
        match self {
            RouterError::Checkpoint { source } => source.misbehavior_score(),
            RouterError::Block { source } => source.misbehavior_score(),
        }
    }
}

impl<S, V> Service<Request> for BlockVerifierRouter<S, V>
where
    S: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    S::Future: Send + 'static,
    V: Service<transaction::Request, Response = transaction::Response, Error = BoxError>
        + Send
        + Clone
        + 'static,
    V::Future: Send + 'static,
{
    type Response = block::Hash;
    type Error = RouterError;
    type Future =
        Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        // CORRECTNESS
        //
        // The current task must be scheduled for wakeup every time we return
        // `Poll::Pending`.
        //
        // If either verifier is unready, this task is scheduled for wakeup when it becomes
        // ready.
        //
        // We acquire checkpoint readiness before block readiness, to avoid an unlikely
        // hang during the checkpoint to block verifier transition. If the checkpoint and
        // block verifiers are contending for the same buffer/batch, we want the checkpoint
        // verifier to win, so that checkpoint verification completes, and block verification
        // can start. (Buffers and batches have multiple slots, so this contention is unlikely.)
        use futures::ready;
        // The chain verifier holds one slot in each verifier, for each concurrent task.
        // Therefore, any shared buffers or batches polled by these verifiers should double
        // their bounds. (For example, the state service buffer.)
        ready!(self.checkpoint.poll_ready(cx))?;
        ready!(self.block.poll_ready(cx))?;
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request) -> Self::Future {
        let block = request.block();

        // V5+ transaction IDs authenticate the expiry height, but not the coinbase input height.
        // Check their agreement before a peer-controlled height selects the checkpoint verifier.
        if let Some(height) = block.coinbase_height() {
            let coinbase = block
                .view()
                .transactions()
                .next()
                .expect("coinbase height requires a transaction");
            if coinbase.version() >= 5 {
                if let Err(error) =
                    transaction::check::coinbase_height_matches_expiry(&height, coinbase)
                {
                    // A rewritten expiry changes the coinbase transaction ID. That body fails
                    // its header commitment, so only the supplier is at fault.
                    let merkle_root: block::merkle::Root =
                        block.view().transactions().map(|tx| tx.hash()).collect();
                    let error = if merkle_root == block.header().merkle_root {
                        VerifyBlockError::Transaction(error)
                    } else {
                        BlockError::BadMerkleRoot {
                            actual: merkle_root,
                            expected: block.header().merkle_root,
                        }
                        .into()
                    };
                    return async { Err(error.into()) }.boxed();
                }
            }
        }

        match block.coinbase_height() {
            // There's currently no known use case for block proposals below the checkpoint height,
            // so it's okay to immediately return an error here.
            Some(height) if height <= self.max_checkpoint_height && request.is_proposal() => {
                async {
                    // TODO: Add a `ValidateProposalError` enum with a `BelowCheckpoint` variant?
                    Err(VerifyBlockError::ValidateProposal(
                        "block proposals must be above checkpoint height".into(),
                    ))?
                }
                .boxed()
            }

            Some(height) if height <= self.max_checkpoint_height => self
                .checkpoint
                .call_with_origin(block, request.origin())
                .map_err(Into::into)
                .boxed(),
            // This also covers blocks with no height, which the block verifier
            // will reject immediately.
            _ => self.block.call(request).map_err(Into::into).boxed(),
        }
    }
}

/// Initialize block and transaction verification services.
///
/// Returns a block verifier, transaction verifier,
/// a [`BackgroundTaskHandles`] with the state checkpoint verify task,
/// and the maximum configured checkpoint verification height.
///
/// The consensus configuration is specified by `config`, and the Zcash network
/// to verify blocks for is specified by `network`.
///
/// The block verification service asynchronously performs semantic verification
/// checks. Blocks that pass semantic verification are submitted to the supplied
/// `state_service` for contextual verification before being committed to the chain.
///
/// The transaction verification service asynchronously performs semantic verification
/// checks. Transactions that pass semantic verification return an `Ok` result to the caller.
///
/// This function should only be called once for a particular state service.
///
/// Dropped requests are cancelled on a best-effort basis, but may continue to be processed.
///
/// # Panics
///
/// If [`Config::shielded_pool_freezes`] rejects the configured shielded pool freeze heights.
/// Callers should check them first, as `zakurad start` does.
///
/// # Correctness
///
/// Block and transaction verification requests should be wrapped in a timeout,
/// so that out-of-order and invalid requests do not hang indefinitely.
/// See the [`router`](`crate::router`) module documentation for details.
#[instrument(skip(
    state_service,
    transaction_state,
    mempool,
    announcement_claims,
    preverified
))]
async fn init_with_transaction_state<S, TransactionState, Mempool>(
    config: Config,
    network: &Network,
    mut state_service: S,
    transaction_state: TransactionState,
    mempool: oneshot::Receiver<Mempool>,
    announcement_claims: Option<(AnnouncementClaims, zs::WatchReceiver<zs::NonFinalizedState>)>,
    preverified: Option<crate::stream_verify::PreverifiedStore>,
) -> (
    Buffer<Request, futures::future::BoxFuture<'static, Result<block::Hash, RouterError>>>,
    Buffer<
        transaction::Request,
        futures::future::BoxFuture<'static, Result<transaction::Response, TransactionError>>,
    >,
    BackgroundTaskHandles,
    Height,
    transaction::MempoolChecked,
)
where
    S: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    S::Future: Send + 'static,
    TransactionState:
        Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    TransactionState::Future: Send + 'static,
    Mempool: Service<mempool::Request, Response = mempool::Response, Error = BoxError>
        + Send
        + Clone
        + 'static,
    Mempool::Future: Send + 'static,
{
    // Keys are built off the async workers; nothing waits for them, so startup is not delayed.
    let _key_preload = crate::primitives::halo2::spawn_key_preload();

    // Give other tasks priority before spawning the checkpoint task.
    tokio::task::yield_now().await;

    // Make sure the state contains the known best chain checkpoints, in a separate thread.

    let checkpoint_state_service = state_service.clone();
    let checkpoint_sync = config.checkpoint_sync;
    let checkpoint_network = network.clone();

    let state_checkpoint_verify_handle = spawn_erased(
        // TODO: move this into an async function?
        async move {
            tracing::info!("starting state checkpoint validation");

            // # Consensus
            //
            // We want to verify all available checkpoints, even if the node is not configured
            // to use them for syncing. Zebra's checkpoints are updated with every release,
            // which makes sure they include the latest settled network upgrade.
            //
            // > A network upgrade is settled on a given network when there is a social
            // > consensus that it has activated with a given activation block hash.
            // > A full validator that potentially risks Mainnet funds or displays Mainnet
            // > transaction information to a user MUST do so only for a block chain that
            // > includes the activation block of the most recent settled network upgrade,
            // > with the corresponding activation block hash. Currently, there is social
            // > consensus that NU5 has activated on the Zcash Mainnet and Testnet with the
            // > activation block hashes given in § 3.12 ‘Mainnet and Testnet’ on p. 20.
            //
            // <https://zips.z.cash/protocol/protocol.pdf#blockchain>
            let full_checkpoints = checkpoint_network.checkpoint_list();
            let mut already_warned = false;

            for (height, checkpoint_hash) in full_checkpoints.iter() {
                let checkpoint_state_service = checkpoint_state_service.clone();
                let request = zakura_state::Request::BestChainBlockHash(*height);

                match checkpoint_state_service.oneshot(request).await {
                    Ok(zakura_state::Response::BlockHash(Some(state_hash))) => assert_eq!(
                        *checkpoint_hash, state_hash,
                        "invalid block in state: a previous Zakura instance followed an \
                         incorrect chain. Delete and re-sync your state to use the best chain"
                    ),

                    Ok(zakura_state::Response::BlockHash(None)) => {
                        if checkpoint_sync {
                            tracing::info!(
                                "state is not fully synced yet, remaining checkpoints will be \
                                 verified during syncing"
                            );
                        } else {
                            tracing::warn!(
                                "state is not fully synced yet, remaining checkpoints will be \
                                 verified next time Zakura starts up. Zakura will be less secure \
                                 until it is restarted. Use consensus.checkpoint_sync = true \
                                 in zakura.toml to make sure you are following a valid chain"
                            );
                        }

                        break;
                    }

                    Ok(response) => {
                        unreachable!("unexpected response type: {response:?} from state request")
                    }
                    Err(e) => {
                        // This error happens a lot in some tests, and it could happen to users.
                        if !already_warned {
                            tracing::warn!(
                                "unexpected error: {e:?} in state request while verifying previous \
                                 state checkpoints. Is Zakura shutting down?"
                            );
                            already_warned = true;
                        }
                    }
                }
            }

            tracing::info!("finished state checkpoint validation");
        }
        .instrument(Span::current()),
    );

    // The transaction verifier applies the shielded pool freeze heights to block and mempool
    // transactions alike.
    let shielded_pool_freezes = config.shielded_pool_freezes(network).expect(
        "zakurad refuses to start with configured shielded pool freeze heights that this release \
         rejects, before it initializes the verifiers",
    );

    // transaction verification

    let transaction = transaction::Verifier::new(network, transaction_state, mempool)
        .with_shielded_pool_freezes(shielded_pool_freezes);
    let mempool_checked = transaction.mempool_checked();
    let transaction = spawn_buffer(
        BoxService::new(transaction),
        TRANSACTION_VERIFIER_BUFFER_BOUND,
    );

    // block verification
    let (list, max_checkpoint_height) = init_checkpoint_list(config, network);

    let tip = match state_service
        .ready()
        .await
        .unwrap()
        .call(zs::Request::Tip)
        .await
        .unwrap()
    {
        zs::Response::Tip(tip) => tip,
        _ => unreachable!("wrong response to Request::Tip"),
    };
    tracing::info!(
        ?tip,
        ?max_checkpoint_height,
        "initializing block verifier router"
    );

    let mut block = SemanticBlockVerifier::new(network, state_service.clone(), transaction.clone())
        .with_mempool_checked(mempool_checked.clone());
    if let Some(store) = preverified {
        block = block.with_preverified(store);
    }
    if let Some((claims, chains)) = announcement_claims {
        block = block.with_announcement_claims(claims, chains);
    }
    let checkpoint = CheckpointVerifier::from_checkpoint_list(
        list,
        network,
        tip,
        max_checkpoint_height,
        state_service,
    );
    let router = BlockVerifierRouter {
        checkpoint,
        max_checkpoint_height,
        block,
    };

    let router = spawn_buffer(BoxService::new(router), VERIFIER_BUFFER_BOUND);

    let task_handles = BackgroundTaskHandles {
        state_checkpoint_verify_handle,
    };

    (
        router,
        transaction,
        task_handles,
        max_checkpoint_height,
        mempool_checked,
    )
}

/// Initializes block and transaction verification with one shared state service.
///
/// Use [`init_with_read_state`] when a separate read service is available.
pub async fn init<S, Mempool>(
    config: Config,
    network: &Network,
    state_service: S,
    mempool: oneshot::Receiver<Mempool>,
) -> (
    Buffer<Request, futures::future::BoxFuture<'static, Result<block::Hash, RouterError>>>,
    Buffer<
        transaction::Request,
        futures::future::BoxFuture<'static, Result<transaction::Response, TransactionError>>,
    >,
    BackgroundTaskHandles,
    Height,
)
where
    S: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    S::Future: Send + 'static,
    Mempool: Service<mempool::Request, Response = mempool::Response, Error = BoxError>
        + Send
        + Clone
        + 'static,
    Mempool::Future: Send + 'static,
{
    let transaction_state = state_service.clone();
    let (router, transaction, task_handles, max_checkpoint_height, _) =
        init_with_transaction_state(
            config,
            network,
            state_service,
            transaction_state,
            mempool,
            None,
            None,
        )
        .await;
    (router, transaction, task_handles, max_checkpoint_height)
}

/// Initializes verification and routes transaction read-only queries through `read_state_service`.
///
/// The block verifier ranks equal-work blocks by the claims in `announcement_claims`. Pass the
/// table that header sync writes to and the committed chains published by the same state service.
pub async fn init_with_read_state<S, R, Mempool>(
    config: Config,
    network: &Network,
    state_service: S,
    read_state_service: R,
    mempool: oneshot::Receiver<Mempool>,
    announcement_claims: AnnouncementClaims,
    committed_chains: zs::WatchReceiver<zs::NonFinalizedState>,
) -> (
    Buffer<Request, futures::future::BoxFuture<'static, Result<block::Hash, RouterError>>>,
    Buffer<
        transaction::Request,
        futures::future::BoxFuture<'static, Result<transaction::Response, TransactionError>>,
    >,
    BackgroundTaskHandles,
    Height,
)
where
    S: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    S::Future: Send + 'static,
    R: Service<zs::ReadRequest, Response = zs::ReadResponse, Error = BoxError>
        + Send
        + Clone
        + 'static,
    R::Future: Send + 'static,
    Mempool: Service<mempool::Request, Response = mempool::Response, Error = BoxError>
        + Send
        + Clone
        + 'static,
    Mempool::Future: Send + 'static,
{
    let transaction_state = TransactionStateRouter::new(state_service.clone(), read_state_service);
    let (router, transaction, task_handles, max_checkpoint_height, _) =
        init_with_transaction_state(
            config,
            network,
            state_service,
            transaction_state,
            mempool,
            Some((announcement_claims, committed_chains)),
            None,
        )
        .await;
    (router, transaction, task_handles, max_checkpoint_height)
}

/// Like [`init_with_read_state`], also returning a [`StreamBlockVerifier`](crate::stream_verify::StreamBlockVerifier)
/// wired to the block verifier's shared per-block pre-verification store.
pub async fn init_with_read_state_and_stream<S, R, Mempool>(
    config: Config,
    network: &Network,
    state_service: S,
    read_state_service: R,
    mempool: oneshot::Receiver<Mempool>,
    announcement_claims: AnnouncementClaims,
    committed_chains: zs::WatchReceiver<zs::NonFinalizedState>,
) -> (
    Buffer<Request, futures::future::BoxFuture<'static, Result<block::Hash, RouterError>>>,
    Buffer<
        transaction::Request,
        futures::future::BoxFuture<'static, Result<transaction::Response, TransactionError>>,
    >,
    BackgroundTaskHandles,
    Height,
    crate::stream_verify::StreamBlockVerifier,
)
where
    S: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    S::Future: Send + 'static,
    R: Service<zs::ReadRequest, Response = zs::ReadResponse, Error = BoxError>
        + Send
        + Sync
        + Clone
        + 'static,
    R::Future: Send + 'static,
    Mempool: Service<mempool::Request, Response = mempool::Response, Error = BoxError>
        + Send
        + Clone
        + 'static,
    Mempool::Future: Send + 'static,
{
    let preverified = crate::stream_verify::PreverifiedStore::new();
    let parent_reader = Arc::new(crate::stream_verify::ReadStateParentAdapter::new(
        read_state_service.clone(),
    ));
    let transaction_state = TransactionStateRouter::new(state_service.clone(), read_state_service);
    let (router, transaction, task_handles, max_checkpoint_height, mempool_checked) =
        init_with_transaction_state(
            config,
            network,
            state_service,
            transaction_state,
            mempool,
            Some((announcement_claims, committed_chains)),
            Some(preverified.clone()),
        )
        .await;
    let stream_verifier = crate::stream_verify::StreamBlockVerifier::new(
        network.clone(),
        mempool_checked,
        preverified,
        parent_reader,
    );
    (
        router,
        transaction,
        task_handles,
        max_checkpoint_height,
        stream_verifier,
    )
}

/// Parses the checkpoint list for `network` and `config`.
/// Returns the checkpoint list and maximum checkpoint height.
pub fn init_checkpoint_list(config: Config, network: &Network) -> (Arc<CheckpointList>, Height) {
    // TODO: Zebra parses the checkpoint list three times at startup.
    //       Instead, cache the checkpoint list for each `network`.
    let list = network.checkpoint_list();

    let max_checkpoint_height = if config.checkpoint_sync {
        list.max_height()
    } else {
        list.min_height_in_range(network.mandatory_checkpoint_height()..)
            .expect("hardcoded checkpoint list extends past canopy activation")
    };

    (list, max_checkpoint_height)
}

/// The background task handles for `zakura-consensus` verifier initialization.
#[derive(Debug)]
pub struct BackgroundTaskHandles {
    /// A handle to the state checkpoint verify task.
    /// Finishes when all the checkpoints are verified, or when the state tip is reached.
    pub state_checkpoint_verify_handle: JoinHandle<()>,
}

/// Calls [`init`] with a closed mempool setup channel for conciseness in tests.
///
/// See [`init`] for more details.
#[cfg(any(test, feature = "proptest-impl"))]
pub async fn init_test<S>(
    config: Config,
    network: &Network,
    state_service: S,
) -> (
    Buffer<Request, futures::future::BoxFuture<'static, Result<block::Hash, RouterError>>>,
    Buffer<
        transaction::Request,
        futures::future::BoxFuture<'static, Result<transaction::Response, TransactionError>>,
    >,
    BackgroundTaskHandles,
    Height,
)
where
    S: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    S::Future: Send + 'static,
{
    init(
        config.clone(),
        network,
        state_service.clone(),
        oneshot::channel::<
            Buffer<
                mempool::Request,
                futures::future::BoxFuture<'static, Result<mempool::Response, BoxError>>,
            >,
        >()
        .1,
    )
    .await
}

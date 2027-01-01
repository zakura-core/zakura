//! Consensus-based block verification.
//!
//! In contrast to checkpoint verification, which only checks hardcoded
//! hashes, block verification checks all Zcash consensus rules.
//!
//! The block verifier performs all of the semantic validation checks.
//! If accepted, the block is sent to the state service for contextual
//! verification, where it may be accepted or rejected.

use std::{
    collections::HashSet,
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    task::{Context, Poll},
};
use zakura_node_services::block_memory::BlockHandle;

use chrono::Utc;
use futures::stream::FuturesUnordered;
use futures_util::FutureExt;
use thiserror::Error;
use tower::{Service, ServiceExt};
use tracing::Instrument;

use zakura_chain::{
    amount::Amount,
    block,
    parameters::{subsidy::SubsidyError, Network},
    transaction, transparent,
    work::equihash,
};
use zakura_state as zs;

use crate::{error::*, primitives, transaction as tx, BoxError};

pub mod check;
mod index;
mod prepared;
mod receipt;
pub mod request;
pub mod subsidy;

pub use receipt::{AnnouncementClaims, PendingClaims};
pub use request::{PreparedCandidateSource, Request};

#[cfg(test)]
mod tests;

/// Bounds the optional read that can prove an input missing at the block's parent.
const PARENT_INPUT_CHECK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Bounds the failure-path read that checks a body's authorizing data binding.
const AUTH_DATA_CHECK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Bounds waiting for another request's pending commit of the same block.
const PENDING_COMMIT_WAIT_LIMIT: std::time::Duration = std::time::Duration::from_secs(120);

/// Asynchronous semantic block verification.
#[derive(Debug)]
pub struct SemanticBlockVerifier<S, V> {
    /// The network to be verified.
    network: Network,
    state_service: S,
    transaction_verifier: V,
    /// Checks the transactions whose inputs `transaction_verifier` checked for the mempool.
    mempool_checked: Option<tx::MempoolChecked>,
    /// Optional per-block speculative verification store populated by BPv1 stripe streaming.
    preverified: Option<crate::stream_verify::PreverifiedStore>,
    prepared_candidates: prepared::PreparedCandidateCache,
    receipt_orders: receipt::ReceiptRegistry,
    committed_chains: Option<zs::WatchReceiver<zs::NonFinalizedState>>,
    /// Number of non-proposal block commits (`Commit` / `CommitMined`) currently
    /// running semantic verification, used to preempt speculative
    /// `ServerTemplate` preparations so they do not stall live blocks on Rayon.
    active_commits: Arc<AtomicUsize>,
}

/// Keeps `active_commits` elevated for the duration of a live block verification.
struct ActiveCommitGuard(Arc<AtomicUsize>);

impl ActiveCommitGuard {
    fn acquire(active_commits: &Arc<AtomicUsize>) -> Self {
        active_commits.fetch_add(1, Ordering::Release);
        Self(Arc::clone(active_commits))
    }
}

impl Drop for ActiveCommitGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

/// Bounds how many transaction verifications a speculative `ServerTemplate`
/// preparation keeps in flight at once. Enough to saturate the Rayon pool when
/// the node is idle, while bounding the FIFO work ahead of an arriving peer
/// block when preempted.
fn server_template_tx_concurrency() -> usize {
    rayon::current_num_threads().clamp(4, 16).saturating_mul(2)
}

fn server_template_preempted_error() -> VerifyBlockError {
    VerifyBlockError::Block {
        source: BlockError::Other(
            "server template preparation preempted by block commit".to_owned(),
        ),
    }
}

/// Block verification errors.
// TODO: dedupe with crate::error::BlockError
#[non_exhaustive]
#[allow(missing_docs)]
#[derive(Debug, Error)]
pub enum VerifyBlockError {
    #[error("unable to verify depth for block {hash} from chain state during block verification")]
    Depth { source: BoxError, hash: block::Hash },

    #[error(transparent)]
    Block {
        #[from]
        source: BlockError,
    },

    #[error(transparent)]
    Equihash {
        #[from]
        source: equihash::Error,
    },

    #[error(transparent)]
    PowPolicy(#[from] zakura_header_chain::PowPolicyError),

    #[error(transparent)]
    Time(zakura_chain::block::BlockTimeError),

    /// Error when attempting to commit a block after semantic verification.
    #[error("unable to commit block after semantic verification: {0}")]
    Commit(#[from] zs::CommitBlockError),

    #[error("unable to validate block proposal: failed semantic verification (proof of work is not checked for proposals): {0}")]
    // TODO: make this into a concrete type (see #5732)
    ValidateProposal(#[source] BoxError),

    #[error("invalid transaction: {0}")]
    Transaction(#[from] TransactionError),

    #[error("invalid block subsidy: {0}")]
    Subsidy(#[from] SubsidyError),

    #[error("transparent input {outpoint:?} is absent from committed parent {parent}")]
    MissingTransparentInput {
        parent: block::Hash,
        outpoint: transparent::OutPoint,
    },

    /// The UTXO wait expired, and no chain that could accept the block contains its parent.
    #[error("parent {parent} is not in a chain that can accept the block")]
    ParentUnavailable { parent: block::Hash },

    /// An NU5 body failed a consensus rule, but the parent's history tree was unavailable to
    /// confirm that the header commits to the body's authorizing data.
    ///
    /// See [`confirm_auth_data_binding`] for why the failure is not yet attributed to the block.
    #[error("{source}; the header's commitment to this body is unconfirmed because parent {parent} is unavailable")]
    AuthDataUnconfirmed {
        parent: block::Hash,
        source: Box<VerifyBlockError>,
    },

    /// Errors originating from the state service, which may arise from general failures in interacting with the state.
    /// This is for errors that are not specifically related to block depth or commit failures.
    #[error("state service error for block {hash}: {source}")]
    StateService { source: BoxError, hash: block::Hash },
}

impl VerifyBlockError {
    /// Returns whether proposal validation proved the candidate invalid.
    /// Local failures and missing proposal context must remain retryable.
    pub fn rejects_template(&self) -> bool {
        use zakura_header_chain::BodyVerificationClass::{ConsensusInvalid, PayloadMismatch};
        let terminal = |class| matches!(class, ConsensusInvalid(_) | PayloadMismatch(_));

        match self {
            Self::Time(_) => true,
            Self::Block {
                source:
                    BlockError::InvalidHeaderEncoding(_)
                    | BlockError::MissingHeight(_)
                    | BlockError::MaxHeight(..)
                    | BlockError::InvalidDifficulty(..)
                    | BlockError::TargetDifficultyLimit(..)
                    | BlockError::DifficultyFilter(..),
            } => true,
            // Header sync retries frozen-pool bodies so a moved freeze can reorganise (see
            // `TransactionError::body_verification_class`), but under this node's freezes the
            // proposal is invalid.
            Self::Transaction(TransactionError::FrozenShieldedPool { .. })
            | Self::Block {
                source: BlockError::Transaction(TransactionError::FrozenShieldedPool { .. }),
            } => true,
            // Header failures cannot condemn a peer's body, but the server must withdraw a
            // template whose default header fails proposal validation.
            Self::ValidateProposal(source) => {
                match source.downcast_ref::<zs::ValidateContextError>() {
                    None => false,
                    Some(
                        zs::ValidateContextError::NonSequentialBlock { .. }
                        | zs::ValidateContextError::TimeTooEarly { .. }
                        | zs::ValidateContextError::TimeTooLate { .. }
                        | zs::ValidateContextError::InvalidDifficultyThreshold { .. },
                    ) => true,
                    Some(error) => terminal(error.body_verification_class()),
                }
            }
            _ => terminal(self.body_verification_class()),
        }
    }

    /// Classify semantic verification without treating local failures as invalid bodies.
    pub fn body_verification_class(&self) -> zakura_header_chain::BodyVerificationClass {
        use zakura_header_chain::{
            BodyCommitmentKind, BodyRuleId, BodyVerificationClass, TransientBodyFailureKind,
        };

        let consensus = |rule| BodyVerificationClass::ConsensusInvalid(BodyRuleId::new(rule));
        match self {
            Self::Depth { .. } => {
                BodyVerificationClass::Retryable(TransientBodyFailureKind::MissingContext)
            }
            Self::Block { source } => match source {
                BlockError::BadMerkleRoot { .. } => BodyVerificationClass::PayloadMismatch(
                    BodyCommitmentKind::TransactionMerkleRoot,
                ),
                BlockError::AlreadyInChain(..) => BodyVerificationClass::Duplicate,
                BlockError::Transaction(error) => error.body_verification_class(),
                BlockError::NoTransactions => consensus("block.no_transactions"),
                BlockError::DuplicateTransaction => consensus("block.duplicate_transaction"),
                BlockError::WrongTransactionConsensusBranchId => {
                    consensus("block.wrong_transaction_consensus_branch_id")
                }
                BlockError::TooManyTransparentSignatureOperations { .. } => {
                    consensus("block.too_many_transparent_signature_operations")
                }
                BlockError::SummingMinerFees { .. } => consensus("block.summing_miner_fees"),
                BlockError::InvalidHeaderEncoding(_)
                | BlockError::MissingHeight(_)
                | BlockError::MaxHeight(_, _, _)
                | BlockError::InvalidDifficulty(_, _)
                | BlockError::TargetDifficultyLimit(_, _, _, _, _)
                | BlockError::DifficultyFilter(_, _, _, _)
                | BlockError::Other(_) => {
                    BodyVerificationClass::Retryable(TransientBodyFailureKind::VerifierUnavailable)
                }
            },
            Self::Equihash { .. } | Self::PowPolicy(_) | Self::Time(_) => {
                BodyVerificationClass::Retryable(TransientBodyFailureKind::VerifierUnavailable)
            }
            Self::Commit(error) => error.body_verification_class(),
            Self::ValidateProposal(_) | Self::StateService { .. } => {
                BodyVerificationClass::Retryable(TransientBodyFailureKind::VerifierUnavailable)
            }
            Self::MissingTransparentInput { .. } => consensus("context.missing_transparent_output"),
            Self::ParentUnavailable { .. } | Self::AuthDataUnconfirmed { .. } => {
                BodyVerificationClass::Retryable(TransientBodyFailureKind::MissingContext)
            }
            Self::Transaction(error) => error.body_verification_class(),
            Self::Subsidy(_) => consensus("block.subsidy"),
        }
    }

    /// Returns `true` if this is definitely a duplicate request.
    /// Some duplicate requests might not be detected, and therefore return `false`.
    pub fn is_duplicate_request(&self) -> bool {
        match self {
            VerifyBlockError::Block { source, .. } => source.is_duplicate_request(),
            VerifyBlockError::Commit(commit_err) => commit_err.is_duplicate_request(),
            _ => false,
        }
    }

    /// See [`zs::ValidateContextError::is_auth_commitment_mismatch`].
    pub fn is_auth_commitment_mismatch(&self) -> bool {
        matches!(self, VerifyBlockError::Commit(error) if error.is_auth_commitment_mismatch())
    }

    /// See [`zs::ValidateContextError::is_descendant_of_auth_commitment_mismatch`].
    pub fn is_descendant_of_auth_commitment_mismatch(&self) -> bool {
        matches!(self, VerifyBlockError::Commit(error)
            if error.is_descendant_of_auth_commitment_mismatch())
    }

    /// Returns the state location for duplicate commit requests.
    pub fn duplicate_location(&self) -> Option<&zs::KnownBlock> {
        match self {
            VerifyBlockError::Block {
                source: BlockError::AlreadyInChain(_, location),
            } => Some(location),
            VerifyBlockError::Commit(commit_err) => commit_err.duplicate_location(),
            _ => None,
        }
    }

    /// Returns a suggested misbehaviour score increment for a certain error.
    pub fn misbehavior_score(&self) -> u32 {
        use VerifyBlockError::*;
        match self {
            Block { source } => source.misbehavior_score(),
            Equihash { .. } | Subsidy(_) | MissingTransparentInput { .. } => 100,
            Transaction(err) => err.mempool_misbehavior_score(),
            Commit(err) => err.misbehavior_score(),
            _other => 0,
        }
    }
}

/// Checks a block's external inputs against the UTXO set at `parent`.
/// A failed or slow read is inconclusive, because only the state can prove an input missing.
async fn check_parent_inputs<S>(
    state_service: S,
    parent: block::Hash,
    outpoints: Arc<[transparent::OutPoint]>,
) -> zs::ParentInputs
where
    S: Service<zs::Request, Response = zs::Response, Error = BoxError>,
{
    let check = state_service.oneshot(zs::Request::CheckParentInputs { parent, outpoints });
    match tokio::time::timeout(PARENT_INPUT_CHECK_TIMEOUT, check).await {
        Ok(Ok(zs::Response::ParentInputs(inputs))) => inputs,
        Ok(Ok(_)) => unreachable!("wrong response to Request::CheckParentInputs"),
        Ok(Err(_)) | Err(_) => zs::ParentInputs::Inconclusive,
    }
}

/// Confirms that a consensus failure found before commit applies to the block, not just to the
/// delivered body.
///
/// From NU5, transaction IDs do not commit to signatures, proofs, or scripts (ZIP 244). The
/// header commits to them only through `hashBlockCommitments`, which state checks at commit. A
/// body can differ in that data under the same block hash, so a failure found earlier
/// is intrinsic only if the header commits to the delivered authorizing data. A mismatch is
/// reported as the commitment failure state would report, and an unknown binding is retryable.
/// A supplied `auth_data_root` must be computed from this block's transactions; `None` asks
/// state to compute it from the delivered body.
///
/// Duplicate spends and nullifiers are kept as they are: transaction IDs commit to outpoints and
/// nullifiers (ZIP 244, and the whole v4 encoding), and the Merkle root was checked before this,
/// so every body for the block repeats them.
async fn confirm_auth_data_binding<S>(
    state_service: S,
    network: &Network,
    block: BlockHandle,
    auth_data_root: Option<block::merkle::AuthDataRoot>,
    error: VerifyBlockError,
) -> VerifyBlockError
where
    S: Service<zs::Request, Response = zs::Response, Error = BoxError> + Clone,
{
    // Commit already checked the binding, and only a deterministic verdict needs it.
    if matches!(
        error,
        VerifyBlockError::Commit(_)
            | VerifyBlockError::Transaction(
                TransactionError::DuplicateTransparentSpend(_)
                    | TransactionError::DuplicateSproutNullifier(_)
                    | TransactionError::DuplicateSaplingNullifier(_)
                    | TransactionError::DuplicateOrchardNullifier(_)
                    | TransactionError::DuplicateIronwoodNullifier(_)
            )
    ) || !matches!(
        error.body_verification_class(),
        zakura_header_chain::BodyVerificationClass::ConsensusInvalid(_)
    ) || !matches!(
        block.commitment(network),
        Ok(block::Commitment::ChainHistoryBlockTxAuthCommitment(_))
    ) {
        return error;
    }

    let parent = block.header().previous_block_hash;
    let unconfirmed = |error| VerifyBlockError::AuthDataUnconfirmed {
        parent,
        source: Box::new(error),
    };
    // This doesn't wait for the parent to commit. A parent that failed semantic verification
    // never reaches state, so a wait would hold this verification slot until it timed out.
    let commitment = zs::BlockCommitmentData {
        block,
        auth_data_root,
    };
    let check = state_service.oneshot(zs::Request::CheckAuthDataCommitment(commitment));
    match tokio::time::timeout(AUTH_DATA_CHECK_TIMEOUT, check).await {
        Ok(Ok(zs::Response::AuthDataCommitment(zs::AuthDataCommitment::Bound))) => error,
        Ok(Ok(zs::Response::AuthDataCommitment(zs::AuthDataCommitment::Mismatch(mismatch)))) => {
            VerifyBlockError::Commit(zs::CommitBlockError::ValidateContextError(Box::new(
                zs::ValidateContextError::InvalidBlockCommitment(mismatch),
            )))
        }
        Ok(Ok(zs::Response::AuthDataCommitment(zs::AuthDataCommitment::Unavailable)))
        | Ok(Err(_))
        | Err(_) => unconfirmed(error),
        Ok(Ok(_)) => unreachable!("wrong response to Request::CheckAuthDataCommitment"),
    }
}

/// Converts an error from a `CommitSemanticallyVerifiedBlock` state request
/// into a [`VerifyBlockError`].
///
/// The state boxes commit errors as [`zs::CommitSemanticallyVerifiedError`], a
/// newtype around [`zs::CommitBlockError`], so the wrapper must be unwrapped
/// here for `is_duplicate_request()` and `misbehavior_score()` to classify
/// duplicate blocks as benign.
fn map_commit_error(source: BoxError, hash: block::Hash) -> VerifyBlockError {
    if let Some(commit_err) = source
        .downcast_ref::<zs::CommitSemanticallyVerifiedError>()
        .map(zs::CommitSemanticallyVerifiedError::inner)
        .or_else(|| source.downcast_ref::<zs::CommitBlockError>())
    {
        return VerifyBlockError::Commit(commit_err.clone());
    }

    VerifyBlockError::StateService { source, hash }
}

/// The maximum number of transparent signature operations allowed in a block.
///
/// # Consensus
///
/// For every block, the sum of legacy and P2SH transparent signature operations across all
/// transactions must not exceed [20_000].
///
/// ## Notes
///
/// This rule is inherited from pre-SegWit Bitcoin, and is not explicitly stated in the Zcash
/// protocol spec. It is covered implicitly in [§7.6], which closes with "Other rules inherited from
/// Bitcoin". The inclusion of this rule is tracked in [`zcash/zips#568`].
///
/// Zebra mirrors `zcashd`'s `ConnectBlock`, which sums `GetLegacySigOpCount()` and
/// `GetP2SHSigOpCount()` per transaction before comparing against this constant.
///
/// [20_000]: <https://github.com/zcash/zcash/blob/bad7f7eadbbb3466bebe3354266c7f69f607fcfd/src/consensus/consensus.h#L30>
/// [`zcash/zips#568`]: <https://github.com/zcash/zips/issues/568>
/// [§7.6]: <https://zips.z.cash/protocol/protocol.pdf#blockheader>
pub const MAX_BLOCK_SIGOPS: u32 = if zakura_chain::block::MAX_BLOCK_BYTES == 256_000_000 {
    // The private workload spends 32,039 inputs per block. Reserve room for the coinbase.
    32_768
} else {
    20_000
};

impl<S, V> SemanticBlockVerifier<S, V>
where
    S: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    S::Future: Send + 'static,
    V: Service<tx::Request, Response = tx::Response, Error = BoxError> + Send + Clone + 'static,
    V::Future: Send + 'static,
{
    /// Creates a new SemanticBlockVerifier.
    ///
    /// It holds no announcement claims, so every block is ranked by the arrival of its body
    /// until [`Self::with_announcement_claims`] supplies the table header sync writes to.
    pub fn new(network: &Network, state_service: S, transaction_verifier: V) -> Self {
        Self {
            network: network.clone(),
            state_service,
            transaction_verifier,
            mempool_checked: None,
            preverified: None,
            prepared_candidates: Default::default(),
            receipt_orders: Default::default(),
            committed_chains: None,
            active_commits: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Checks the transactions that `mempool_checked` has a record of together, instead of
    /// sending each one to the transaction verifier.
    pub fn with_mempool_checked(mut self, mempool_checked: tx::MempoolChecked) -> Self {
        self.mempool_checked = Some(mempool_checked);
        self
    }

    /// Attaches a per-block [`PreverifiedStore`](crate::stream_verify::PreverifiedStore)
    /// populated during incremental BPv1 stripe arrival.
    pub fn with_preverified(mut self, preverified: crate::stream_verify::PreverifiedStore) -> Self {
        self.preverified = Some(preverified);
        self
    }

    /// Ranks blocks by the claims in `claims`, which header sync creates as it admits headers.
    /// The published chains identify blocks already present when a miner submits a body.
    pub fn with_announcement_claims(
        mut self,
        claims: AnnouncementClaims,
        committed_chains: zs::WatchReceiver<zs::NonFinalizedState>,
    ) -> Self {
        self.committed_chains = Some(committed_chains);
        self.receipt_orders = receipt::ReceiptRegistry::new(claims);
        self
    }
}

impl<S, V> Service<Request> for SemanticBlockVerifier<S, V>
where
    S: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    S::Future: Send + 'static,
    V: Service<tx::Request, Response = tx::Response, Error = BoxError> + Send + Clone + 'static,
    V::Future: Send + 'static,
{
    type Response = block::Hash;
    type Error = VerifyBlockError;
    type Future =
        Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        // We use the state for contextual verification, and we expect those
        // queries to be fast. So we don't need to call
        // `state_service.poll_ready()` here.
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request) -> Self::Future {
        let block = request.block();
        let hash = match zakura_header_chain::validate_encoding_version_hash(block.header()) {
            Ok(hash) => hash,
            Err(error) => return async move { Err(BlockError::from(error).into()) }.boxed(),
        };
        // Capture membership at submission. State can finish a peer's write before this
        // request is first polled, even after the peer stopped waiting for it.
        let new_mined_block = self.committed_chains.as_ref().filter(|chains| {
            request.is_mined_commit()
                && !chains.borrow_mapped(|state| state.any_chain_contains(&hash))
        });
        let receipt = (!request.is_proposal()).then(|| self.receipt_orders.register(hash, &block));
        let mined_record = match (new_mined_block, &receipt, block.coinbase_height()) {
            (Some(chains), Some(receipt), Some(height)) => Some((
                self.receipt_orders.mark_mined(hash, height, receipt.order),
                chains.clone(),
            )),
            _ => None,
        };
        let mut state_service = self.state_service.clone();
        let mut transaction_verifier = self.transaction_verifier.clone();
        let mempool_checked = self.mempool_checked.clone();
        let preverified_store = self.preverified.clone();
        let network = self.network.clone();
        let prepared_candidates = self.prepared_candidates.clone();
        let active_commits = self.active_commits.clone();

        // We don't include the block hash, because it's likely already in a parent span
        let span = tracing::debug_span!("block", height = ?block.coinbase_height());

        let receipt_order = receipt.as_ref().map(|receipt| receipt.order);
        async move {
            let mut auth_data_root = None;
            let result: Result<block::Hash, VerifyBlockError> = async {
                // Keep this receipt registered until verification finishes or is cancelled.
                let receipt = receipt;
                // Another delivery of this body may be verifying. Wait for it, so this one
                // finds the block in state instead of verifying it again. A mined submission
                // never waits (see `ReceiptGuard::try_verification_turn`).
                let _turn = match &receipt {
                    Some(receipt) if request.is_mined_commit() => receipt.try_verification_turn(),
                    Some(receipt) => receipt.verification_turn().await,
                    None => None,
                };
                // Preparing a template costs everything below, not just the contextual check at
                // the end. The bound on speculative preparation is set from this measurement, so
                // it must start where the work does.
                let preparation_start = std::time::Instant::now();
            if !request.is_proposal() {
                let utc = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_nanos();
                if let Some(dir) = std::env::var_os("TIP_TRACE") {
                    use std::io::Write as _;
                    let mut file = std::fs::OpenOptions::new().create(true).append(true)
                        .open(std::path::PathBuf::from(dir).join("validation.log")).expect("trace file");
                    writeln!(file, "{} {utc} {}", std::process::id(), hash).expect("trace write");
                }
            }
                let (mined, prepared_source) = match &request {
                    Request::CommitMined { admission, .. } => (Some(admission.clone()), None),
                    Request::Prepare { source, .. } => (None, Some(*source)),
                    Request::Commit(_) | Request::CheckProposal(_) => (None, None),
                };
                let _active_commit = (!request.is_proposal())
                    .then(|| ActiveCommitGuard::acquire(&active_commits));
                let is_server_template =
                    prepared_source == Some(PreparedCandidateSource::ServerTemplate);
                let is_preempted = || {
                    is_server_template && active_commits.load(Ordering::Acquire) > 0
                };
                if is_preempted() {
                    return Err(server_template_preempted_error());
                }
                let mut stages = StageTimer::start();
                // Check that this block is actually a new block.
                tracing::trace!("checking that block is not already in state");
                let pending_commit_deadline =
                    tokio::time::Instant::now() + PENDING_COMMIT_WAIT_LIMIT;
                loop {
                    match state_service
                        .ready()
                        .await
                        .map_err(|source| VerifyBlockError::Depth { source, hash })?
                        .call(zs::Request::KnownBlock(hash))
                        .await
                        .map_err(|source| VerifyBlockError::Depth { source, hash })?
                    {
                        // The previous caller may have timed out after submitting its commit.
                        // Wait for that commit before reporting a duplicate or verifying again.
                        // Some callers have no timeout, so the wait has its own limit.
                        zs::Response::KnownBlock(Some(
                            location @ (zs::KnownBlock::WriteChannel | zs::KnownBlock::Queue),
                        )) => {
                            if tokio::time::Instant::now() >= pending_commit_deadline {
                                return Err(BlockError::AlreadyInChain(hash, location).into());
                            }
                            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                        }
                        zs::Response::KnownBlock(Some(location)) => {
                            return Err(BlockError::AlreadyInChain(hash, location).into())
                        }
                        zs::Response::KnownBlock(None) => break,
                        _ => unreachable!("wrong response to Request::KnownBlock"),
                    }
                }

                stages.finish("known_block");
                tracing::trace!("performing block checks");
                let height = block
                    .coinbase_height()
                    .ok_or(BlockError::MissingHeight(hash))?;

                // Zebra does not support heights greater than
                // [`block::Height::MAX`].
                if height > block::Height::MAX {
                    Err(BlockError::MaxHeight(height, hash, block::Height::MAX))?;
                }

                // > The block data MUST be validated and checked against the server's usual
                // > acceptance rules (excluding the check for a valid proof-of-work).
                // <https://en.bitcoin.it/wiki/BIP_0023#Block_Proposal>
                let pow_policy = zakura_header_chain::PowPolicy::for_network(&network)?;
                if request.is_proposal() || pow_policy.is_authenticated_custom_waiver() {
                    check::difficulty_threshold_is_valid(block.header(), &network, &height, &hash)?;
                } else {
                    // Do the difficulty checks first, to raise the threshold for
                    // attacks that use any other fields.
                    check::difficulty_is_valid(block.header(), &network, &height, &hash)?;
                    check::equihash_solution_is_valid(block.header(), &network)?;
                }

                if let Some(admission) = &mined {
                    let parent = block.header().previous_block_hash;
                    match state_service
                        .ready()
                        .await
                        .map_err(|source| VerifyBlockError::Depth { source, hash })?
                        .call(zs::Request::KnownBlock(parent))
                        .await
                        .map_err(|source| VerifyBlockError::Depth { source, hash })?
                    {
                        zs::Response::KnownBlock(Some(_)) => {}
                        zs::Response::KnownBlock(None) => {
                            return Err(VerifyBlockError::Commit(
                                zs::CommitBlockError::MissingMinedParent,
                            ));
                        }
                        _ => unreachable!("wrong response to Request::KnownBlock"),
                    }

                    if let Some(committed) = try_prepared_fast_path(
                        &prepared_candidates,
                        &mut state_service,
                        &network,
                        block.clone(),
                        hash,
                        (height, receipt_order, request.origin()),
                        admission,
                    )
                    .await?
                    {
                        return Ok(committed);
                    }
                }

                // Reuse server candidates by content; RPC work IDs stay outside consensus.
                // Client proposals still receive a fresh validity verdict, and solved blocks run
                // all time, proof-of-work, and contextual checks on the CommitMined path.
                if prepared_source == Some(PreparedCandidateSource::ServerTemplate)
                    && prepared_candidates.reuse_server_candidate(&block, &network)
                {
                    return Ok(hash);
                }

                // A proposal is local, so it reports a time or body rule failure first. A
                // committed block establishes the transaction Merkle binding first: a time
                // failure is retryable and a body failure is attributed to the header only once
                // the delivered body is known to be the header's, so a peer that tampers with a
                // body still receives a payload-mismatch verdict.
                let time = check::time_is_valid_at(block.header(), Utc::now(), &height, &hash)
                    .map_err(VerifyBlockError::Time);

                // The body index needs only transaction IDs. Authorizing data is hashed after
                // it, so a body that does not match its header, or fails a cheap rule, never
                // has its proofs and signatures hashed.
                if is_preempted() {
                    return Err(server_template_preempted_error());
                }
                stages.finish("header");
                // A block built from the mempool carries the IDs computed from its transactions.
                let transaction_ids = block.transaction_ids();
                let transaction_hashes = match transaction_ids {
                    Some(ids) => ids.iter().map(transaction::UnminedTxId::mined_id).collect(),
                    None => block.view().transaction_hashes(),
                };
                let schedule = preverified_store.as_ref().filter(|_| !request.is_proposal());
                let trace_parent = private_block_workers()
                    && std::env::var_os("WAVE_PARITY_TRACE").as_deref() == Some(std::ffi::OsStr::new("1"));
                let parent_clock = move || trace_parent.then(std::time::Instant::now);
                let (index, coverage) = {
                    let (block, network) = (block.clone(), network.clone());
                    let transaction_hashes = transaction_hashes.clone();
                    let parents = schedule
                        .filter(|_| private_block_workers() && std::env::var_os("WAVE_PARENT_SCAN").as_deref()==Some(std::ffi::OsStr::new("1")))
                        .and_then(|store|store.parent_map(&hash));
                    on_rayon(schedule, move || {
                        let ids = block.transaction_ids();
                        let index = index::BodyIndex::new(&network, height, &block, &transaction_hashes, ids);
                        let coverage = parents.map(|parents| {
                            use rayon::prelude::*;
                            let start = parent_clock();
                            let missing:Vec<_> = index.external_inputs.par_iter().with_min_len(256)
                                .copied().filter(|op|parents.get(op).is_none()).collect();
                            (Arc::downgrade(&parents), missing, start.map(|t| t.elapsed()))
                        });
                        (index,coverage)
                    }).await?
                };
                let index::BodyIndex {
                    rules,
                    binding,
                    unique_spends,
                    auth_data_digests,
                    created,
                    creators,
                    external_inputs,
                } = index;
                let rules = time.and(rules);
                if request.is_proposal() {
                    rules?;
                    binding?;
                } else {
                    binding?;
                    rules?;
                }
                let coinbase_tx = block
                    .view()
                    .transactions()
                    .next()
                    .expect("the body rules accept only a block that starts with its coinbase");
                unique_spends.map_err(|error| {
                    VerifyBlockError::Commit(zs::CommitBlockError::ValidateContextError(Box::new(
                        error,
                    )))
                })?;
                stages.finish("body_index");

                // Hash each transaction's authorizing data once, for the transaction requests
                // and the state's authorizing-data check. Offload onto Rayon when the block
                // carries post-quantum inputs, so hashing up to ~2 MB of PQ unlock scripts
                // never blocks a Tokio worker thread.
                if is_preempted() {
                    return Err(server_template_preempted_error());
                }
                let auth_data_digests = if let Some(digests) = auth_data_digests {
                    digests
                } else if block
                    .view()
                    .transactions()
                    .any(|tx| !tx.pq_inputs().is_empty())
                {
                    let block_for_auth = block.clone();
                    on_rayon(schedule, move || block_for_auth.view().auth_data_digests()).await?
                } else {
                    block.view().auth_data_digests()
                };
                auth_data_root = Some(auth_data_digests.root);
                stages.finish("auth_digests");

                // ZIP 234 derives the block subsidy from the NSM value balance after the parent
                // block, so a block at or above the start height needs its parent's chain
                // value pools. Wait for the parent commit if its verification is still running.
                //
                // Proposals skip proof of work and can name any parent, so they never wait:
                // a proposal whose parent has not committed is rejected immediately.
                let nsm_value_balance =
                    if zakura_chain::parameters::subsidy::is_zip234_active(&network, height) {
                        let parent_hash = block.header().previous_block_hash;
                        let parent_request = if request.is_proposal() {
                            zs::Request::BlockInfo(parent_hash)
                        } else {
                            zs::Request::AwaitBlockInfo(parent_hash)
                        };

                        let zs::Response::BlockInfo(parent_info) = state_service
                            .ready()
                            .await
                            .map_err(|source| VerifyBlockError::Depth { source, hash })?
                            .call(parent_request)
                            .await
                            .map_err(|source| VerifyBlockError::Depth { source, hash })?
                        else {
                            unreachable!("wrong response to a block info request");
                        };

                        let Some(parent_info) = parent_info else {
                            // AwaitBlockInfo only returns after the parent block commits.
                            return Err(VerifyBlockError::ValidateProposal(
                                format!("proposal parent {parent_hash} has not committed").into(),
                            ));
                        };

                        // `nsm_value_balance_is_non_negative` rejects committed blocks that leave
                        // the balance negative from NU7, so a negative parent balance fails here
                        // instead of paying a bonus.
                        Some(zakura_chain::parameters::subsidy::parent_nsm_value_balance(
                            parent_info.value_pools().nsm_value_balance_amount(),
                        )?)
                    } else {
                        None
                    };

                let expected_block_subsidy = zakura_chain::parameters::subsidy::block_subsidy(
                    height,
                    &network,
                    nsm_value_balance,
                )?;

                // See [ZIP-1015](https://zips.z.cash/zip-1015).
                let lockbox = check::subsidy_is_valid(&block, &network, expected_block_subsidy)?;

                // Now do the slower checks

                // Check compatibility with ZIP-212 shielded Sapling and Orchard coinbase output decryption
                tx::check::coinbase_outputs_are_decryptable(coinbase_tx, &network, height)?;

                stages.finish("subsidy");
                // Send transactions to the transaction verifier to be checked
                let mut async_checks = FuturesUnordered::new();

                let known_utxos = Arc::new(created);
                let parent = block.header().previous_block_hash;
                let upgrade = zakura_chain::parameters::NetworkUpgrade::current(&network, height);
                let preverified = (!request.is_proposal())
                    .then(|| preverified_store.as_ref().and_then(|store| store.take(&hash)))
                    .flatten()
                    .filter(|pv| {
                        pv.block_hash == hash
                            && pv.parent_hash == parent
                            && pv.height == height
                            && pv.time == block.header().time
                            && pv.upgrade == upgrade
                    });
                // Kept apart from `known_utxos`, which also becomes the block's `new_outputs`
                // and carries the in-block ordering of each output.
                let mut parent_utxos = Arc::new(zs::ParentUtxos::default());
                if !external_inputs.is_empty() {
                    let mut scan = None;
                    let mut read = None;
                    let mut merge = None;
                    let reused_parent = preverified
                        .as_ref()
                        .and_then(|pv| pv.parent_utxos.as_ref())
                        .cloned();
                    let retained = reused_parent.as_ref().map_or(0, |p| p.len());
                    if let Some(pv_utxos) = reused_parent {
                        // A concurrent eviction or replacement invalidates the scan.
                        // Reuse it only for the exact map the verifier accepted.
                        let missing_from_pv = match coverage {
                            Some((map, missing, elapsed)) if map.ptr_eq(&Arc::downgrade(&pv_utxos)) => {
                                scan = elapsed;
                                missing
                            }
                            _ => {
                                let start = parent_clock();
                                let missing = external_inputs.iter().copied()
                                    .filter(|op| pv_utxos.get(op).is_none()).collect();
                                scan = start.map(|t| t.elapsed());
                                missing
                            }
                        };
                        if missing_from_pv.is_empty() {
                            let parent_ok = matches!(
                                state_service
                                    .clone()
                                    .oneshot(zs::Request::KnownBlock(parent))
                                    .await,
                                Ok(zs::Response::KnownBlock(Some(_)))
                            );
                            if parent_ok {
                                parent_utxos = pv_utxos;
                            } else {
                                let start = parent_clock();
                                let inputs = check_parent_inputs(
                                    state_service.clone(),
                                    parent,
                                    external_inputs.clone(),
                                )
                                .await;
                                read = start.map(|t| t.elapsed());
                                match inputs {
                                    zs::ParentInputs::Missing(outpoint) => {
                                        return Err(VerifyBlockError::MissingTransparentInput {
                                            parent,
                                            outpoint,
                                        });
                                    }
                                    zs::ParentInputs::Unspent(utxos) => parent_utxos = utxos,
                                    zs::ParentInputs::ParentUnavailable
                                    | zs::ParentInputs::Inconclusive => {}
                                }
                            }
                        } else {
                            let start = parent_clock();
                            let inputs = check_parent_inputs(
                                state_service.clone(),
                                parent,
                                missing_from_pv.into(),
                            )
                            .await;
                            read = start.map(|t| t.elapsed());
                            match inputs {
                                zs::ParentInputs::Missing(outpoint) => {
                                    return Err(VerifyBlockError::MissingTransparentInput {
                                        parent,
                                        outpoint,
                                    });
                                }
                                zs::ParentInputs::Unspent(extra) => {
                                    let start = parent_clock();
                                    if let Some(merged) =
                                        zs::ParentUtxos::merge_same_parent(parent, &[pv_utxos, extra])
                                    {
                                        parent_utxos = merged;
                                    }
                                    merge = start.map(|t| t.elapsed());
                                }
                                zs::ParentInputs::ParentUnavailable
                                | zs::ParentInputs::Inconclusive => {}
                            }
                        }
                    } else {
                        let start = parent_clock();
                        let inputs = check_parent_inputs(
                            state_service.clone(),
                            parent,
                            external_inputs.clone(),
                        )
                        .await;
                        read = start.map(|t| t.elapsed());
                        match inputs {
                            zs::ParentInputs::Missing(outpoint) => {
                                return Err(VerifyBlockError::MissingTransparentInput {
                                    parent,
                                    outpoint,
                                });
                            }
                            zs::ParentInputs::Unspent(utxos) => parent_utxos = utxos,
                            zs::ParentInputs::ParentUnavailable | zs::ParentInputs::Inconclusive => {}
                        }
                    }
                    if trace_parent {
                        tracing::debug!(
                            target: "bpv1_stage",
                            block_id = %hash, external = external_inputs.len(), retained,
                            ?scan, ?read, ?merge, "parent_input_stages"
                        );
                    }
                }

                stages.finish("parent_inputs");
                let known_outpoint_hashes: Arc<HashSet<transaction::Hash>> = Arc::new(creators);

                if is_preempted() {
                    return Err(server_template_preempted_error());
                }

                // A block built from the mempool already carries its transactions' IDs.
                let hashed_ids: Option<Vec<_>> = transaction_ids.is_none().then(|| {
                    auth_data_digests
                        .unmined_ids(&transaction_hashes)
                        .collect()
                });
                let (checked, direct_count) = match mempool_checked {
                    Some(checker) => {
                        let context = tx::BlockContext {
                            height,
                            time: block.header().time,
                            known_utxos: known_utxos.clone(),
                            parent_utxos: parent_utxos.clone(),
                        };
                        let block = block.clone();
                        let pv_for_check = preverified.clone();
                        on_rayon(schedule, move || {
                            let ids = block
                                .transaction_ids()
                                .or(hashed_ids.as_deref())
                                .expect("the IDs were computed because the block does not carry them");
                            checker.check_batch_with_preverified(
                                &context,
                                &block,
                                ids,
                                private_block_workers() && !is_server_template,
                                pv_for_check.as_ref().map(|pv| &pv.checked),
                            )
                        })
                        .await?
                        .map_err(VerifyBlockError::Transaction)?
                    }
                    None => (vec![None; transaction_hashes.len()],0),
                };
                // Dispatch shielded transactions first: their proof batches are the longest
                // checks, so starting them before the transparent checks shortens the block's
                // critical path.
                let (shielded, transparent): (Vec<_>, Vec<_>) = auth_data_digests
                    .unmined_ids(&transaction_hashes)
                    .enumerate()
                    .zip(&checked)
                    .filter(|(_, checked)| checked.is_none())
                    .map(|((index, id), _)| {
                        let transaction = block
                            .transaction(index)
                            .expect("the block has a transaction for each of its hashes");
                        (id, transaction)
                    })
                    .partition(|(_, tx)| tx.has_shielded_data());
                stages.finish("mempool_checked");

                // Flush the shielded batches once this block's shielded transactions have queued
                // their items, instead of after every transaction starts. See `primitives::flush`.
                // Keep this guard after `known_outpoint_hashes` so its `Drop` removes the
                // pointer-keyed registration before the `Arc` address can be reused.
                let _block_batch_flush = (!shielded.is_empty()).then(|| {
                    primitives::flush::BlockFlush::register(&known_outpoint_hashes, shielded.len())
                });

                // Returning the first error abandons the checks still running, and abandoning a
                // check does not stop the batch work it already dispatched. A server template's
                // caller reads this response as the signal that the block's verification is over,
                // and bounds its speculative work on that, so this path must not report completion
                // while nested work continues. Every other caller keeps failing fast: they do not
                // account for the compute, and an invalid block should cost as little as possible.
                let account_for_dispatched_work = is_server_template;
                // Keep all shielded transactions inside the initial window so `BlockFlush`
                // flushes their batches immediately rather than waiting on a windowed refill.
                let tx_concurrency_limit = if is_server_template {
                    server_template_tx_concurrency().max(shielded.len())
                } else {
                    usize::MAX
                };
                let mut pending_txs = shielded.into_iter().chain(transparent);
                let mut first_error = None;

                while async_checks.len() < tx_concurrency_limit {
                    if is_preempted() {
                        first_error.get_or_insert_with(server_template_preempted_error);
                        break;
                    }
                    let Some((transaction_id, transaction)) = pending_txs.next() else {
                        break;
                    };
                    // A full block can exhaust Tokio's cooperative budget before we
                    // poll the first response. A full buffer still applies backpressure.
                    let rsp = tokio::task::unconstrained(transaction_verifier.ready())
                        .await
                        .expect("transaction verifier is always ready")
                        .call(tx::Request::Block {
                            transaction_id,
                            transaction,
                            known_outpoint_hashes: known_outpoint_hashes.clone(),
                            known_utxos: known_utxos.clone(),
                            parent_utxos: parent_utxos.clone(),
                            height,
                            time: block.header().time,
                        });
                    async_checks.push(rsp);
                }
                tracing::trace!(len = async_checks.len(), "built async tx checks");
                stages.finish("dispatch");

                // Get the transaction results back from the transaction verifier.

                // Sum up some block totals from the transaction responses.
                let (mut eligible, mut hits, mut executed) = (0usize, 0usize, 0usize);
                let mut sigops: u32 = 0;
                let mut block_transaction_fees = Ok(Amount::zero());
                for transaction in checked.into_iter().flatten() {
                    if transaction.pq_inputs > 0 {
                        eligible += 1;
                        hits += 1;
                    }
                    sigops = sigops.saturating_add(transaction.sigops);
                    block_transaction_fees += transaction.miner_fee;
                }

                if direct_count > 0 {
                    hits -= direct_count;
                    executed += direct_count;
                    tracing::info!(target:"bpv1_stage", block_id=%hash, direct_count, "direct_pq_checks");
                }
                use futures::StreamExt;
                // Collect results outside Tokio's cooperative budget. Each result is a channel
                // receive that spends budget; once it runs out, every other ready result reports
                // pending and wakes itself again, so a block with thousands of transactions
                // re-wakes thousands of futures per poll. The loop does a little bookkeeping per
                // result and still yields whenever no result is ready.
                while let Some(result) = tokio::task::unconstrained(async_checks.next()).await {
                    tracing::trace!(?result, remaining = async_checks.len());
                    if first_error.is_none() {
                        if is_preempted() {
                            first_error = Some(server_template_preempted_error());
                        } else if let Some((transaction_id, transaction)) = pending_txs.next() {
                            let rsp = tokio::task::unconstrained(transaction_verifier.ready())
                                .await
                                .expect("transaction verifier is always ready")
                                .call(tx::Request::Block {
                                    transaction_id,
                                    transaction,
                                    known_outpoint_hashes: known_outpoint_hashes.clone(),
                                    known_utxos: known_utxos.clone(),
                                    parent_utxos: parent_utxos.clone(),
                                    height,
                                    time: block.header().time,
                                });
                            async_checks.push(rsp);
                        }
                    }
                    let response = match result {
                        Ok(response) => response,
                        Err(error) => {
                            let error = match error.into() {
                                // The UTXO wait expired. The parent may have committed during the
                                // wait, so check its context again before reporting an unscored
                                // timeout.
                                TransactionError::TransparentInputNotFound
                                    if !external_inputs.is_empty() =>
                                {
                                    match check_parent_inputs(
                                        state_service.clone(),
                                        parent,
                                        external_inputs.clone(),
                                    )
                                    .await
                                    {
                                        zs::ParentInputs::Missing(outpoint) => {
                                            VerifyBlockError::MissingTransparentInput {
                                                parent,
                                                outpoint,
                                            }
                                        }
                                        zs::ParentInputs::ParentUnavailable => {
                                            VerifyBlockError::ParentUnavailable { parent }
                                        }
                                        zs::ParentInputs::Unspent(_)
                                        | zs::ParentInputs::Inconclusive => {
                                            VerifyBlockError::Transaction(
                                                TransactionError::TransparentInputNotFound,
                                            )
                                        }
                                    }
                                }
                                error => VerifyBlockError::Transaction(error),
                            };
                            if !account_for_dispatched_work {
                                return Err(error);
                            }
                            // Keep draining, so this block's dispatched work is finished before the
                            // error goes back. The first error is the one that is reported.
                            first_error.get_or_insert(error);
                            continue;
                        }
                    };

                    assert!(
                        matches!(response, tx::Response::Block { .. }),
                        "unexpected response from transaction verifier: {response:?}"
                    );

                    if let tx::Response::Block {pq_checks: (count, hit), ..} = &response {
                        if *count > 0 {
                            eligible += 1;
                            hits += usize::from(*hit);
                            if !hit { executed += *count; }
                        }
                    }
                    sigops = sigops.saturating_add(response.sigops());

                    // Sum full non-coinbase fees before applying the aggregate NSM split.
                    if let Some(miner_fee) = response.miner_fee() {
                        block_transaction_fees += miner_fee;
                    }
                }

                if let Some(error) = first_error {
                    return Err(error);
                }
                if is_preempted() {
                    return Err(server_template_preempted_error());
                }

                if eligible > 0 {
                    // Emit one record so concurrent tracing cannot split its fields.
                    let record = format!("PQ_INPUTS hash={hash} eligible={eligible} hits={hits} misses={} executed={executed}\n", eligible-hits);
                    std::io::Write::write_all(&mut std::io::stderr(), record.as_bytes())
                        .expect("write experiment record");
                }

                stages.finish("transactions");
                // Check the summed block totals

                if sigops > MAX_BLOCK_SIGOPS {
                    Err(BlockError::TooManyTransparentSignatureOperations {
                        height,
                        hash,
                        sigops,
                    })?;
                }

                let block_transaction_fees = block_transaction_fees.map_err(|amount_error| {
                    BlockError::SummingMinerFees {
                        height,
                        hash,
                        source: amount_error,
                    }
                })?;

                check::miner_fees_are_valid(
                    coinbase_tx,
                    height,
                    block_transaction_fees,
                    expected_block_subsidy,
                    lockbox,
                    &network,
                )?;

                // Finally, submit the block for contextual verification.
                let transactions = transaction_hashes.len();
                let prepared_block = zs::SemanticallyVerifiedBlock {
                    origin: request.origin(),
                    block,
                    hash,
                    height,
                    new_outputs: known_utxos,
                    transaction_hashes,
                    deferred_pool_balance_change: Some(lockbox.balance_change()),
                    auth_data_root: Some(auth_data_digests.root),
                    receipt_order,
                    // Contextual validation reuses these outputs instead of reading them again.
                    parent_utxos,
                };

                // Return early for proposal requests.
                if request.is_proposal() {
                    return finish_proposal(
                        &prepared_candidates,
                        &mut state_service,
                        &network,
                        prepared_block,
                        hash,
                        prepared_source,
                        preparation_start,
                    )
                    .await;
                }

                let committed =
                    commit_prepared_block(&mut state_service, prepared_block, mined).await;
                stages.finish("commit");
                stages.log(hash, transactions);
                committed
            }
            .await;

            // A duplicate describes this request. A racing peer may have committed the mined body.
            if let Some((mined, chains)) = mined_record {
                let duplicate = result
                    .as_ref()
                    .is_err_and(|error| error.is_duplicate_request());
                if result.is_ok()
                    || (duplicate
                        && committed_mined_body(
                            state_service.clone(),
                            &chains,
                            hash,
                            request.block(),
                        )
                        .await)
                {
                    mined.keep();
                }
            }

            match result {
                // Proposals never become body evidence, so they keep the first failure.
                Err(error) if !request.is_proposal() => Err(confirm_auth_data_binding(
                    state_service,
                    &network,
                    request.block(),
                    auth_data_root,
                    error,
                )
                .await),
                result => result,
            }
        }
        .instrument(span)
        .boxed()
    }
}

/// Runs CPU-heavy `job` on Rayon, off Tokio's workers.
async fn on_rayon<T: Send + 'static>(
    schedule: Option<&crate::stream_verify::PreverifiedStore>,
    job: impl FnOnce() -> T + Send + 'static,
) -> Result<T, VerifyBlockError> {
    let admission = match schedule {
        Some(store) => store.canonical_stage().await,
        None => None,
    };
    primitives::spawn_fifo(move || {
        let _admission = admission;
        if private_block_workers() {
            static POOL: std::sync::OnceLock<rayon::ThreadPool> = std::sync::OnceLock::new();
            let pool = POOL.get_or_init(|| {
                rayon::ThreadPoolBuilder::new()
                    .num_threads(
                        std::thread::available_parallelism()
                            .map_or(4, usize::from)
                            .min(16),
                    )
                    .thread_name(|i| format!("block-check-{i}"))
                    .build()
                    .expect("private block workers")
            });
            pool.install(job)
        } else {
            job()
        }
    })
    .await
    .map_err(|_| VerifyBlockError::Block {
        source: BlockError::Other(
            "threadpool unexpectedly dropped response channel sender. Is Zakura shutting down?"
                .to_owned(),
        ),
    })
}

fn private_block_workers() -> bool {
    zakura_chain::block::MAX_BLOCK_BYTES == 256_000_000
        && std::env::var_os("WAVE_COLD_VERIFY").as_deref() == Some(std::ffi::OsStr::new("1"))
}

/// Records how long each stage of one block's verification takes.
struct StageTimer {
    previous: std::time::Instant,
    finished: Vec<(&'static str, std::time::Duration)>,
}

impl StageTimer {
    fn start() -> Self {
        Self {
            previous: std::time::Instant::now(),
            finished: Vec::new(),
        }
    }

    /// Records the time since the previous stage finished as `stage`.
    fn finish(&mut self, stage: &'static str) {
        let now = std::time::Instant::now();
        let duration = now.duration_since(self.previous);
        metrics::histogram!("consensus.block.stage.duration_seconds", "stage" => stage)
            .record(duration.as_secs_f64());
        self.finished.push((stage, duration));
        self.previous = now;
    }

    /// Logs every stage of the committed block `hash`, so one slow block can be explained.
    fn log(&self, hash: block::Hash, transactions: usize) {
        tracing::debug!(
            target: "bpv1_stage",
            block_id = %hash,
            transactions,
            stages = ?self.finished,
            "verified block"
        );
    }
}

/// Commits a solved block against a candidate this node already verified, if it has one.
///
/// Returns `None` when no source prepared this content, so the caller runs full semantic
/// verification instead. The solved header fields are rechecked here because the cache identity
/// deliberately ignores them.
async fn try_prepared_fast_path<S>(
    prepared_candidates: &prepared::PreparedCandidateCache,
    state_service: &mut S,
    network: &Network,
    block: BlockHandle,
    hash: block::Hash,
    (height, receipt_order, origin): (block::Height, Option<u64>, zs::BlockOrigin),
    admission: &zs::BlockAdmission,
) -> Result<Option<block::Hash>, VerifyBlockError>
where
    S: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    S::Future: Send + 'static,
{
    let solved_header_start = std::time::Instant::now();
    let Some(prepared::CacheHit {
        source,
        prepared: cached_prepared_block,
    }) = prepared_candidates.lookup(&block, network)
    else {
        metrics::histogram!("mining.solved_header_check.duration_seconds")
            .record(solved_header_start.elapsed().as_secs_f64());
        return Ok(None);
    };

    check::time_is_valid_at(block.header(), Utc::now(), &height, &hash)
        .map_err(VerifyBlockError::Time)?;
    for transaction in block.view().transactions() {
        tx::check::lock_time_has_passed(transaction, height, block.header().time)
            .map_err(VerifyBlockError::Transaction)?;
    }
    // No Merkle root check: a hit has the cached candidate's Merkle root and equal transactions,
    // and the cached candidate passed `merkle_root_validity` before it was cached, so the same
    // root, transaction set and branch IDs are already checked.
    // Preparation check:
    // https://github.com/zakura-core/zakura/blob/107634e1793ff0c57ef8dd3a1969c29af9b5598c/crates/zakura-consensus/src/block.rs#L483
    metrics::histogram!("mining.solved_header_check.duration_seconds")
        .record(solved_header_start.elapsed().as_secs_f64());

    let mut prepared_block = cached_prepared_block.as_ref().clone();
    prepared_block.block = block;
    prepared_block.hash = hash;
    prepared_block.height = height;
    prepared_block.receipt_order = receipt_order;
    prepared_block.origin = origin;

    if source == PreparedCandidateSource::ServerTemplate
        && check_prepared_mined_relay_eligibility(state_service, (&prepared_block).into()).await?
            == zs::PreparedMinedRelayEligibility::Authorized
    {
        admission.authorize_optimistic_relay();
    }

    commit_prepared_block(state_service, prepared_block, Some(admission.clone()))
        .await
        .map(Some)
}

/// Asks the state to validate a proposal, and caches the verification when a source owns it.
async fn finish_proposal<S>(
    prepared_candidates: &prepared::PreparedCandidateCache,
    state_service: &mut S,
    network: &Network,
    prepared_block: zs::SemanticallyVerifiedBlock,
    hash: block::Hash,
    prepared_source: Option<PreparedCandidateSource>,
    preparation_start: std::time::Instant,
) -> Result<block::Hash, VerifyBlockError>
where
    S: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    S::Future: Send + 'static,
{
    let cache_copy = prepared_source.map(|_| prepared_block.clone());
    let response = match state_service
        .ready()
        .await
        .map_err(VerifyBlockError::ValidateProposal)?
        .call(zs::Request::CheckBlockProposalValidity(prepared_block))
        .await
        .map_err(VerifyBlockError::ValidateProposal)?
    {
        zs::Response::ValidBlockProposal => Ok(hash),
        _ => unreachable!("wrong response for CheckBlockProposalValidity"),
    };

    if let (Ok(_), Some(source), Some(cache_copy)) = (&response, prepared_source, cache_copy) {
        prepared_candidates.insert(source, cache_copy, network);
        metrics::histogram!("mining.preparation.duration_seconds")
            .record(preparation_start.elapsed().as_secs_f64());
    }

    response
}

async fn check_prepared_mined_relay_eligibility<S>(
    state_service: &mut S,
    block: zs::BlockCommitmentData,
) -> Result<zs::PreparedMinedRelayEligibility, VerifyBlockError>
where
    S: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    S::Future: Send + 'static,
{
    let hash = block.block.hash();
    let preflight_start = std::time::Instant::now();
    let response = async {
        state_service
            .ready()
            .await
            .map_err(|source| VerifyBlockError::StateService { source, hash })?
            .call(zs::Request::CheckPreparedMinedRelayEligibility(block))
            .await
            .map_err(|source| map_commit_error(source, hash))
    }
    .await;
    metrics::histogram!("mining.prepared_relay_preflight.duration_seconds")
        .record(preflight_start.elapsed().as_secs_f64());

    match response? {
        zs::Response::PreparedMinedRelayEligibility(eligibility) => Ok(eligibility),
        _ => unreachable!("wrong response for prepared mined-block relay eligibility"),
    }
}

/// Confirms that state committed the exact locally submitted body. A competing writer can
/// outlive its caller or still be pending when state answers the local request as a duplicate.
async fn committed_mined_body<S>(
    state: S,
    chains: &zs::WatchReceiver<zs::NonFinalizedState>,
    hash: block::Hash,
    submitted: BlockHandle,
) -> bool
where
    S: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    S::Future: Send + 'static,
{
    let confirm = async {
        if !matches!(
            state.oneshot(zs::Request::AwaitBlockInfo(hash)).await,
            Ok(zs::Response::BlockInfo(Some(_)))
        ) {
            return false;
        }
        // Only a block on a retained fork can need equal-work protection. Compare the body
        // outside the snapshot lock so the state writer can continue publishing.
        chains
            .borrow_mapped(|state| state.block_by_hash(hash))
            .is_some_and(|body| body == submitted)
    };
    // Any rival claim older than this submission expires within one body deadline.
    tokio::time::timeout(receipt::CLAIM_BODY_DEADLINE, confirm)
        .await
        .unwrap_or(false)
}

async fn commit_prepared_block<S>(
    state_service: &mut S,
    prepared_block: zs::SemanticallyVerifiedBlock,
    admission: Option<zs::BlockAdmission>,
) -> Result<block::Hash, VerifyBlockError>
where
    S: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    S::Future: Send + 'static,
{
    let hash = prepared_block.hash;
    let is_mined_commit = admission.is_some();
    let commit_start = std::time::Instant::now();
    let ready_start = std::time::Instant::now();
    let ready_state_service = state_service
        .ready()
        .await
        .map_err(|source| VerifyBlockError::StateService { source, hash })?;
    if is_mined_commit {
        metrics::histogram!("state.semantic_commit.ready_wait.duration_seconds")
            .record(ready_start.elapsed().as_secs_f64());
    }

    let request = match admission {
        Some(admission) => zs::Request::CommitSemanticallyVerifiedBlockWithAdmission {
            block: prepared_block,
            admission,
            requested_at: std::time::Instant::now(),
        },
        None => zs::Request::CommitSemanticallyVerifiedBlock(prepared_block),
    };
    let response = ready_state_service.call(request).await;
    if is_mined_commit {
        metrics::histogram!("mining.contextual_commit.duration_seconds")
            .record(commit_start.elapsed().as_secs_f64());
    }

    match response {
        Ok(zs::Response::Committed(committed_hash)) => {
            assert_eq!(committed_hash, hash, "state must commit correct hash");
            Ok(hash)
        }
        Err(source) => Err(map_commit_error(source, hash)),
        _ => unreachable!("wrong response for semantic block commit"),
    }
}

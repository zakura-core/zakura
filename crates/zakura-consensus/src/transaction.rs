//! Asynchronous verification of transactions.

use std::{
    collections::{HashMap, HashSet},
    future::Future,
    pin::Pin,
    sync::{Arc, RwLock},
    task::{Context, Poll},
};

use chrono::{DateTime, Utc};
use futures::{
    stream::{FuturesUnordered, StreamExt},
    FutureExt,
};
use tokio::sync::oneshot;
use tower::{
    timeout::{error::Elapsed, Timeout},
    Service, ServiceExt,
};
use tracing::Instrument;

use zcash_protocol::value::ZatBalance;

use zakura_chain::{
    amount::{Amount, NonNegative},
    block,
    parameters::{Network, NetworkUpgrade, ShieldedPoolFreezes},
    primitives::Groth16Proof,
    serialization::DateTime32,
    transaction::{
        self, v7::ShieldedBundle, HashType, SigHash, Transaction, UnminedTx, UnminedTxId,
        VerifiedUnminedTx,
    },
    transparent,
};

pub use zakura_node_services::block_memory::TransactionHandle;
use zakura_node_services::mempool;
use zakura_script::{CachedFfiTransaction, Sigops};
use zakura_state as zs;

use crate::{
    error::TransactionError,
    primitives::{self, BundleSighashes},
    script, BoxError,
};

use verified_inputs::VerifiedInputs;

pub mod check;
mod mempool_checked;
#[cfg(test)]
mod tests;
mod verified_inputs;
mod zip248;

pub use mempool_checked::MempoolChecked;
pub(crate) use mempool_checked::{BlockContext, CheckedTransaction};

/// A timeout applied to UTXO lookup requests.
///
/// The exact value is non-essential, but this should be long enough to allow
/// out-of-order verification of blocks (UTXOs are not required to be ready
/// immediately) while being short enough to:
///   * prune blocks that are too far in the future to be worth keeping in the
///     queue,
///   * fail blocks that reference invalid UTXOs, and
///   * fail blocks that reference UTXOs from blocks that have temporarily failed
///     to download, because a peer sent Zebra a bad list of block hashes. (The
///     UTXO verification failure will restart the sync, and re-download the
///     chain in the correct order.)
const UTXO_LOOKUP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(6 * 60);

/// Maximum pending state lookups per block transaction, not across the verifier.
///
/// Concurrent lookups start their timeout clocks together. During out-of-order sync,
/// a later input can therefore time out sooner than with serial lookups. The existing
/// sync restart recovers missing ancestors, as described on `UTXO_LOOKUP_TIMEOUT`.
const MAX_CONCURRENT_UTXO_LOOKUPS: usize = 64;

/// A timeout applied to output lookup requests sent to the mempool. This is shorter than the
/// timeout for the state UTXO lookups because a block is likely to be mined every 75 seconds
/// after Blossom is active, changing the best chain tip and requiring re-verification of transactions
/// in the mempool.
///
/// This is how long Zebra will wait for an output to be added to the mempool before verification
/// of the transaction that spends it will fail.
const MEMPOOL_OUTPUT_LOOKUP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// Number of blocks after NU6.3 activation during which a NU6.2 branch ID
/// does not count as peer misbehavior.
const NU6_3_BRANCH_ID_MISBEHAVIOR_GRACE_BLOCKS: i64 = 40;

/// Returns whether a mempool transaction with a NU6.2 branch ID is within the
/// NU6.3 peer-misbehavior grace period.
fn is_nu6_3_branch_id_misbehavior_grace_period(
    tx: &Transaction,
    height: block::Height,
    network: &Network,
) -> bool {
    tx.network_upgrade() == Some(NetworkUpgrade::Nu6_2)
        && NetworkUpgrade::current(network, height) == NetworkUpgrade::Nu6_3
        && NetworkUpgrade::Nu6_3
            .activation_height(network)
            .and_then(|activation_height| {
                activation_height + NU6_3_BRANCH_ID_MISBEHAVIOR_GRACE_BLOCKS
            })
            .is_some_and(|grace_period_end| height < grace_period_end)
}

/// Asynchronous transaction verification.
///
/// # Correctness
///
/// Transaction verification requests should be wrapped in a timeout, so that
/// out-of-order and invalid requests do not hang indefinitely. See the [`router`](`crate::router`)
/// module documentation for details.
pub struct Verifier<ZS, Mempool> {
    network: Network,
    shielded_pool_freezes: ShieldedPoolFreezes,
    state: Timeout<ZS>,
    // TODO: Use an enum so that this can either be Pending(oneshot::Receiver) or Initialized(MempoolService)
    mempool: Option<Timeout<Mempool>>,
    script_verifier: script::Verifier,
    /// The transactions whose input checks passed in mempool verification, so block
    /// verification does not repeat them.
    verified_inputs: Arc<RwLock<VerifiedInputs>>,
    mempool_setup_rx: oneshot::Receiver<Mempool>,
}

impl<ZS, Mempool> Verifier<ZS, Mempool>
where
    ZS: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    ZS::Future: Send + 'static,
    Mempool: Service<mempool::Request, Response = mempool::Response, Error = BoxError>
        + Send
        + Clone
        + 'static,
    Mempool::Future: Send + 'static,
{
    /// Create a new transaction verifier, which applies the shielded pool freeze heights built
    /// into this release for `network`.
    pub fn new(network: &Network, state: ZS, mempool_setup_rx: oneshot::Receiver<Mempool>) -> Self {
        Self {
            network: network.clone(),
            shielded_pool_freezes: ShieldedPoolFreezes::builtin(network),
            state: Timeout::new(state, UTXO_LOOKUP_TIMEOUT),
            mempool: None,
            script_verifier: script::Verifier,
            verified_inputs: Default::default(),
            mempool_setup_rx,
        }
    }
}

impl<ZS, Mempool> Verifier<ZS, Mempool> {
    /// Returns this verifier, applying `shielded_pool_freezes` instead of the built-in freeze
    /// heights.
    pub fn with_shielded_pool_freezes(
        mut self,
        shielded_pool_freezes: ShieldedPoolFreezes,
    ) -> Self {
        self.shielded_pool_freezes = shielded_pool_freezes;
        self
    }

    /// Returns a checker for block transactions whose inputs this verifier checks for the mempool.
    pub fn mempool_checked(&self) -> MempoolChecked {
        MempoolChecked {
            network: self.network.clone(),
            shielded_pool_freezes: self.shielded_pool_freezes,
            verified_inputs: self.verified_inputs.clone(),
        }
    }
}

/// The state service of verifiers built by [`Verifier::new_for_tests`].
///
/// Boxing every test's state service into one type compiles the verifier once for all tests,
/// instead of once per mock service type.
#[cfg(test)]
pub(crate) type TestStateService =
    tower::util::BoxCloneService<zs::Request, zs::Response, BoxError>;

/// Boxes a test's state service as a [`TestStateService`], so tests that pass different mock
/// services share one compiled copy of the verifier they build.
#[cfg(test)]
pub(crate) fn boxed_state<S>(state: S) -> TestStateService
where
    S: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    S::Future: Send + 'static,
{
    TestStateService::new(state)
}

/// Boxes a test's transaction verifier, for the same reason as [`boxed_state`].
#[cfg(test)]
pub(crate) fn boxed_transaction_verifier<V>(
    verifier: V,
) -> tower::util::BoxCloneService<Request, Response, BoxError>
where
    V: Service<Request, Response = Response, Error = BoxError> + Send + Clone + 'static,
    V::Future: Send + 'static,
{
    tower::util::BoxCloneService::new(verifier)
}

#[cfg(test)]
impl
    Verifier<
        TestStateService,
        tower::buffer::Buffer<
            mempool::Request,
            futures::future::BoxFuture<'static, Result<mempool::Response, BoxError>>,
        >,
    >
{
    /// Create a new transaction verifier with a closed channel receiver for mempool setup for tests.
    pub fn new_for_tests<ZS>(network: &Network, state: ZS) -> Self
    where
        ZS: Service<zs::Request, Response = zs::Response, Error = BoxError>
            + Send
            + Clone
            + 'static,
        ZS::Future: Send + 'static,
    {
        Self {
            network: network.clone(),
            shielded_pool_freezes: ShieldedPoolFreezes::builtin(network),
            state: Timeout::new(TestStateService::new(state), UTXO_LOOKUP_TIMEOUT),
            mempool: None,
            script_verifier: script::Verifier,
            verified_inputs: Default::default(),
            mempool_setup_rx: oneshot::channel().1,
        }
    }
}

/// Specifies whether a transaction should be verified as part of a block or as
/// part of the mempool.
///
/// Transaction verification has slightly different consensus rules, depending on
/// whether the transaction is to be included in a block on in the mempool.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Request {
    /// Verify the supplied transaction as part of a block.
    Block {
        /// The unmined ID of `transaction`, which the caller must compute from it.
        ///
        /// It carries both the mined ID and, from v5, the authorizing-data digest, so the
        /// block verifier hashes each transaction's ZIP-244 tree once for both.
        transaction_id: UnminedTxId,
        /// The transaction itself.
        transaction: TransactionHandle,
        /// Set of transaction hashes that create new transparent outputs.
        known_outpoint_hashes: Arc<HashSet<transaction::Hash>>,
        /// Additional UTXOs which are known at the time of verification.
        known_utxos: Arc<HashMap<transparent::OutPoint, transparent::OrderedUtxo>>,
        /// Outputs the block verifier already read as unspent at the block's parent.
        ///
        /// Inputs found here skip the state lookup. Outputs created in the same block stay in
        /// `known_utxos`, which is checked first. See `zakura_state::ParentInputs::Unspent`.
        parent_utxos: Arc<zs::ParentUtxos>,
        /// The height of the block containing this transaction.
        height: block::Height,
        /// The time that the block was mined.
        time: DateTime<Utc>,
    },
    /// Verify the supplied transaction as part of the mempool.
    ///
    /// Mempool transactions do not have any additional UTXOs.
    ///
    /// Note: coinbase transactions are invalid in the mempool
    Mempool {
        /// The transaction itself.
        transaction: UnminedTx,
        /// The height of the next block.
        ///
        /// The next block is the first block that could possibly contain a
        /// mempool transaction.
        height: block::Height,
    },
}

/// The response type for the transaction verifier service.
/// Responses identify the transaction that was verified.
#[derive(Clone, Debug, PartialEq)]
pub enum Response {
    /// A response to a block transaction verification request.
    Block {
        /// The witnessed transaction ID for this transaction.
        ///
        /// [`Response::Block`] responses can be uniquely identified by
        /// [`UnminedTxId::mined_id`], because the block's authorizing data root
        /// will be checked during contextual validation.
        tx_id: UnminedTxId,
        /// The full transaction fee before the block's aggregate NSM fee split.
        ///
        /// `None` for coinbase transactions.
        ///
        /// # Consensus
        ///
        /// > The remaining value in the transparent transaction value pool
        /// > of a coinbase transaction is destroyed.
        ///
        /// <https://zips.z.cash/protocol/protocol.pdf#transactions>
        miner_fee: Option<Amount<NonNegative>>,

        /// The signature operations this transaction adds to the block-wide
        /// `MAX_BLOCK_SIGOPS` total, see [`Response::sigops`].
        sigops: u32,
    },

    /// A response to a mempool transaction verification request.
    Mempool {
        /// The full content of the verified mempool transaction.
        /// Also contains the transaction fee and other associated fields.
        ///
        /// Mempool transactions always have a transaction fee,
        /// because coinbase transactions are rejected from the mempool.
        ///
        /// [`Response::Mempool`] responses are uniquely identified by the
        /// [`UnminedTxId`] variant for their transaction version.
        transaction: VerifiedUnminedTx,

        /// A list of spent [`transparent::OutPoint`]s that were found in
        /// the mempool's list of `created_outputs`.
        ///
        /// Used by the mempool to determine dependencies between transactions
        /// in the mempool and to avoid adding transactions with missing spends
        /// to its verified set.
        spent_mempool_outpoints: Vec<transparent::OutPoint>,
    },
}

#[cfg(any(test, feature = "proptest-impl"))]
impl From<VerifiedUnminedTx> for Response {
    fn from(transaction: VerifiedUnminedTx) -> Self {
        Response::Mempool {
            transaction,
            spent_mempool_outpoints: Vec::new(),
        }
    }
}

impl Request {
    /// The transaction to verify that's in this request.
    pub fn transaction(&self) -> TransactionHandle {
        match self {
            Request::Block { transaction, .. } => transaction.clone(),
            Request::Mempool { transaction, .. } => transaction.transaction().clone().into(),
        }
    }

    /// The unverified mempool transaction, if this is a mempool request.
    pub fn mempool_transaction(&self) -> Option<UnminedTx> {
        match self {
            Request::Block { .. } => None,
            Request::Mempool { transaction, .. } => Some(transaction.clone()),
        }
    }

    /// The unmined transaction ID for the transaction in this request.
    ///
    /// The shielded verification cache keys its entries on this ID, so it must commit to the
    /// transaction carried here, including its proofs and signatures. Keying on a mined ID alone
    /// would let a transaction be answered from the cached verification of a differently-signed
    /// twin.
    ///
    /// A block request reuses the ID its caller supplies, which the block verifier computes from
    /// this same transaction just before building the request. A pre-v5 mined ID already
    /// commits to the whole transaction, signatures included. A mempool request carries the ID
    /// computed when the transaction was received.
    pub fn tx_id(&self) -> UnminedTxId {
        match self {
            Request::Block {
                transaction,
                transaction_id,
                ..
            } => {
                debug_assert_eq!(
                    transaction.unmined_id(),
                    *transaction_id,
                    "block transaction requests carry the ID of their own transaction"
                );
                *transaction_id
            }
            Request::Mempool { transaction, .. } => transaction.id(),
        }
    }

    /// The mined transaction ID for the transaction in this request.
    pub fn tx_mined_id(&self) -> transaction::Hash {
        match self {
            Request::Block { transaction_id, .. } => transaction_id.mined_id(),
            Request::Mempool { transaction, .. } => transaction.id().mined_id(),
        }
    }

    /// The set of additional known unspent transaction outputs that's in this request.
    pub fn known_utxos(&self) -> Arc<HashMap<transparent::OutPoint, transparent::OrderedUtxo>> {
        match self {
            Request::Block { known_utxos, .. } => known_utxos.clone(),
            Request::Mempool { .. } => Arc::default(),
        }
    }

    /// The outputs already read as unspent at the parent of this request's block, if any.
    fn parent_utxos(&self) -> Arc<zs::ParentUtxos> {
        match self {
            Request::Block { parent_utxos, .. } => parent_utxos.clone(),
            Request::Mempool { .. } => Arc::default(),
        }
    }

    /// The set of additional known [`transparent::OutPoint`]s of unspent transaction outputs that's in this request.
    pub fn known_outpoint_hashes(&self) -> Arc<HashSet<transaction::Hash>> {
        match self {
            Request::Block {
                known_outpoint_hashes,
                ..
            } => known_outpoint_hashes.clone(),
            Request::Mempool { .. } => HashSet::new().into(),
        }
    }

    /// The height used to select the consensus rules for verifying this transaction.
    pub fn height(&self) -> block::Height {
        match self {
            Request::Block { height, .. } | Request::Mempool { height, .. } => *height,
        }
    }

    /// The block time used for lock time consensus rules validation.
    pub fn block_time(&self) -> Option<DateTime<Utc>> {
        match self {
            Request::Block { time, .. } => Some(*time),
            Request::Mempool { .. } => None,
        }
    }

    /// The network upgrade to consider for the verification.
    ///
    /// This is based on the block height from the request, and the supplied `network`.
    pub fn upgrade(&self, network: &Network) -> NetworkUpgrade {
        NetworkUpgrade::current(network, self.height())
    }

    /// Returns true if the request is a mempool request.
    pub fn is_mempool(&self) -> bool {
        matches!(self, Request::Mempool { .. })
    }
}

impl Response {
    /// The unmined transaction ID for the transaction in this response.
    pub fn tx_id(&self) -> UnminedTxId {
        match self {
            Response::Block { tx_id, .. } => *tx_id,
            Response::Mempool { transaction, .. } => transaction.transaction.id(),
        }
    }

    /// The full transaction fee before the block's aggregate NSM fee split.
    ///
    /// Coinbase transactions do not have a miner fee,
    /// and they don't need UTXOs to calculate their value balance,
    /// because they don't spend any inputs.
    pub fn miner_fee(&self) -> Option<Amount<NonNegative>> {
        match self {
            Response::Block { miner_fee, .. } => *miner_fee,
            Response::Mempool { transaction, .. } => Some(transaction.miner_fee),
        }
    }

    /// The signature operations this transaction adds to the block-wide `MAX_BLOCK_SIGOPS`
    /// total: the legacy sigops of its scripts, the sigops of the P2SH redeem scripts its
    /// legacy inputs reveal, and the signature checks of its post-quantum (PQ) inputs.
    pub fn sigops(&self) -> u32 {
        match self {
            Response::Block { sigops, .. } => *sigops,
            Response::Mempool { transaction, .. } => transaction.block_sigop_count(),
        }
    }

    /// Returns true if the request is a mempool request.
    pub fn is_mempool(&self) -> bool {
        match self {
            Response::Block { .. } => false,
            Response::Mempool { .. } => true,
        }
    }
}

impl<ZS, Mempool> Service<Request> for Verifier<ZS, Mempool>
where
    ZS: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    ZS::Future: Send + 'static,
    Mempool: Service<mempool::Request, Response = mempool::Response, Error = BoxError>
        + Send
        + Clone
        + 'static,
    Mempool::Future: Send + 'static,
{
    type Response = Response;
    type Error = TransactionError;
    type Future =
        Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        // Note: The block verifier expects the transaction verifier to always be ready.

        if self.mempool.is_none() {
            if let Ok(mempool) = self.mempool_setup_rx.try_recv() {
                self.mempool = Some(Timeout::new(mempool, MEMPOOL_OUTPUT_LOOKUP_TIMEOUT));
            }
        }

        Poll::Ready(Ok(()))
    }

    // TODO: break up each chunk into its own method
    fn call(&mut self, req: Request) -> Self::Future {
        let script_verifier = self.script_verifier;
        let verified_inputs = self.verified_inputs.clone();
        let network = self.network.clone();
        let shielded_pool_freezes = self.shielded_pool_freezes;
        let state = self.state.clone();
        let mempool = self.mempool.clone();

        let tx = req.transaction();
        let tx_id = req.tx_id();
        let wtx_id = match tx_id {
            UnminedTxId::Witnessed(wtx_id) => Some(wtx_id),
            UnminedTxId::Legacy(_) => None,
        };
        let span = tracing::debug_span!("tx", ?tx_id);
        // Taken before the future first runs, so a delayed poll still holds the block's flush.
        let queueing = match &req {
            Request::Block {
                known_outpoint_hashes,
                ..
            } if tx.has_shielded_data() || tx.contains_pq_shielded_bundles() => {
                primitives::flush::Queueing::for_transaction(known_outpoint_hashes)
            }
            Request::Block { .. } | Request::Mempool { .. } => None,
        };

        async move {
            tracing::trace!(?tx_id, ?req, "got tx verify request");

            check_structure(
                &tx,
                req.height(),
                &network,
                &shielded_pool_freezes,
                req.is_mempool(),
            )?;

            tracing::trace!(?tx_id, "passed quick checks");

            if let Some(block_time) = req.block_time() {
                check::lock_time_has_passed(&tx, req.height(), block_time)?;
            } else {
                // Skip the state query if we don't need the time for this check.
                let next_median_time_past = if tx.lock_time_is_time() {
                    // This state query is much faster than loading UTXOs from the database,
                    // so it doesn't need to be executed in parallel
                    let state = state.clone();
                    Some(Self::mempool_best_chain_next_median_time_past(state).await?.to_chrono())
                } else {
                    None
                };

                // This consensus check makes sure Zebra produces valid block templates.
                check::lock_time_has_passed(&tx, req.height(), next_median_time_past)?;
            }

            // "The consensus rules applied to valueBalance, vShieldedOutput, and bindingSig
            // in non-coinbase transactions MUST also be applied to coinbase transactions."
            //
            // This rule is implicitly implemented during Sapling and Orchard verification,
            // because they do not distinguish between coinbase and non-coinbase transactions.
            //
            // Note: this rule originally applied to Sapling, but we assume it also applies to Orchard.
            //
            // https://zips.z.cash/zip-0213#specification

            // Load spent UTXOs from state.
            // The UTXOs are required for almost all the async checks.
            let load_spent_utxos_fut =
                Self::spent_utxos(tx.clone(), req.clone(), state.clone(), mempool.clone(),);
            let (spent_utxos, spent_outputs, spent_pq_outputs, spent_mempool_outpoints) =
                load_spent_utxos_fut.await?;

            let nu = req.upgrade(&network);
            // With the quick ZIP 248 checks, this makes a v7 transaction's stated fee the
            // value it leaves, so it runs before any fee is read.
            zip248::check_spent_outputs(&tx, &spent_outputs, &spent_pq_outputs)?;

            // One task polls every transaction of a block, so inline work on them runs one
            // transaction at a time while the Rayon workers wait for script checks.
            let offload = tx.contains_pq_shielded_bundles() || !req.is_mempool() || has_pq_inputs(tx.as_ref(), &spent_pq_outputs);
            let spent_outputs = Arc::new(spent_outputs);
            let spent_pq_outputs = Arc::new(spent_pq_outputs);

            let (block_utxos, mempool_prechecks, context) = if let Some(unmined_tx) = req.mempool_transaction() {
                Self::check_maturity_height(&network, &req, &spent_utxos)?;

                // Share the spent outputs with the sighash cache. Only block requests
                // need the UTXO map after the prechecks.
                let prechecks = {
                    let spent_outputs = spent_outputs.clone();
                    let spent_pq_outputs = spent_pq_outputs.clone();
                    let unmined_tx = unmined_tx.clone();
                    run_transaction_work(offload, move || {
                        prepare_mempool_prechecks(
                            &unmined_tx,
                            &spent_utxos,
                            &spent_outputs,
                            &spent_pq_outputs,
                        )
                    })
                    .await?
                };

                // Reject unknown anchors and already-spent nullifiers before dispatching
                // cryptographic work to the verifiers shared with block verification.
                let root = if tx.has_shielded_data() || tx.contains_pq_shielded_bundles() {
                    let response = state
                        .clone()
                        .oneshot(zs::Request::CheckBestChainTipNullifiersAndAnchors(
                            unmined_tx,
                        ))
                        .await?;
                    match response {
                        zs::Response::ValidBestChainTipNullifiersAndAnchors => None,
                        zs::Response::SaplingWithdrawalRoot(root) => Some(root),
                        _ => unreachable!("unexpected response to CheckBestChainTipNullifiersAndAnchors"),
                    }
                } else {
                    None
                };
                (None, Some(prechecks), PqShieldedContext::Mempool { replayed_root: root })
            } else {
                (Some(spent_utxos), None, PqShieldedContext::Block)
            };

            let is_block = !req.is_mempool();
            let (cached_ffi_transaction, block_sigops) = {
                let tx = tx.clone();
                let network = network.clone();
                let height = req.height();
                let mined_txid = tx_id.mined_id();
                run_transaction_work(offload, move || {
                    let version = tx.version();
                    let cached = CachedFfiTransaction::new_for_network_with_txid(
                        tx.clone(),
                        Some(mined_txid),
                        spent_outputs,
                        spent_pq_outputs,
                        &network,
                        height,
                    )
                    .map_err(|error| match error {
                        zakura_script::Error::Pq(_) => TransactionError::InvalidRecoveryPayment,
                        _ => TransactionError::UnsupportedByNetworkUpgrade(version, nu),
                    })?;
                    // In block validation, the consensus sigop total must include P2SH
                    // redeem-script and PQ sigops, matching zcashd's `ConnectBlock` which sums
                    // `GetLegacySigOpCount` and `GetP2SHSigOpCount` per transaction before
                    // comparing against `MAX_BLOCK_SIGOPS`. Coinbase inputs contribute zero P2SH
                    // sigops. See
                    // <https://github.com/ZcashFoundation/zebra/security/advisories/GHSA-jv4h-j224-23cc>.
                    //
                    // Computing sigops here alongside transaction preparation avoids a third
                    // Rayon FIFO round-trip after script verification completes.
                    let sigops =
                        is_block.then(|| tx.sigops().saturating_add(cached.p2sh_sigops()));
                    Ok((Arc::new(cached), sigops))
                })
                .await?
            };

            tracing::trace!(?tx_id, "got state UTXOs");

            // On readmission the state lookups and maturity checks above run again.
            // Only reuse the scripts for an identical PQ spend under the same upgrade.
            let pq_only = !tx.pq_inputs().is_empty() && tx.inputs().is_empty() && !tx.has_shielded_data() && !tx.contains_pq_shielded_bundles();
            let input_checks = if !tx.contains_pq_shielded_bundles() && (!req.is_mempool() || pq_only)
                && read_verified_inputs(&verified_inputs).contains(tx_id, nu)
            {
                if req.is_mempool() {
                    metrics::counter!("mempool.verified.input_checks.skipped").increment(1);
                } else {
                    metrics::counter!("zcash.chain.verified.block.input_checks.skipped").increment(1);
                }
                InputChecks::PassedInMempool
            } else {
                InputChecks::Run
            };

            // Built inside the block flush scope, so each batch request takes a flush guard.
            let build_checks = || match tx.as_ref() {
                Transaction::V1 { .. } | Transaction::V2 { .. } | Transaction::V3 { .. } => {
                    unreachable!("the version quick check rejects v1 to v3 transactions before any lookup")
                }
                Transaction::V4 {
                    joinsplit_data,
                    ..
                } => Self::verify_v4_transaction(
                    &req,
                    &network,
                    script_verifier,
                    input_checks,
                    cached_ffi_transaction.clone(),
                    joinsplit_data.as_deref(),
                    tx_id,
                ),
                Transaction::V5 {
                    ..
                } => Self::verify_v5_transaction(
                    &req,
                    &network,
                    script_verifier,
                    input_checks,
                    cached_ffi_transaction.clone(),
                    wtx_id.expect("a v5 transaction has a witnessed transaction ID"),
                ),
                Transaction::V6 {
                    ..
                } => Self::verify_v6_transaction(
                    &req,
                    &network,
                    script_verifier,
                    input_checks,
                    cached_ffi_transaction.clone(),
                    wtx_id.expect("a v6 transaction has a witnessed transaction ID"),
                ),
                Transaction::V7 {
                    ..
                } => Self::verify_v7_transaction(
                    &req,
                    &network,
                    script_verifier,
                    input_checks,
                    cached_ffi_transaction.clone(),
                    wtx_id.expect("a v7 transaction has a witnessed transaction ID"),
                    context,
                ),
            };
            let async_checks = match queueing.as_ref() {
                Some(queueing) => queueing.scope(build_checks),
                None => build_checks(),
            }?;
            drop(queueing);

            tracing::trace!(?tx_id, "awaiting async checks...");

            async_checks.check().await?;

            tracing::trace!(?tx_id, "finished async checks");

            // Every input check of this transaction ran and passed. `tx_id` is the ID of the
            // `UnminedTx` in the request, which computes it from the transaction.
            if req.is_mempool() && !tx.contains_pq_shielded_bundles() {
                verified_inputs
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(tx_id, nu);
            }

            let rsp = match req {
                Request::Block { .. } => {
                    let miner_fee = if tx.is_coinbase() {
                        None
                    } else {
                        Some(miner_fee_for_transaction(
                            tx.as_ref(),
                            &block_utxos.expect("block requests retain spent UTXOs"),
                        )?)
                    };

                    let sigops = block_sigops.expect("block requests compute sigops during prep");

                    Response::Block {
                        tx_id,
                        miner_fee,
                        sigops,
                    }
                }
                Request::Mempool { transaction: tx, .. } => {
                    let (miner_fee, sigops, p2sh_sigops) =
                        mempool_prechecks.expect("mempool requests run prechecks");
                    let spent_outputs = cached_ffi_transaction.all_previous_outputs().clone();
                    let transaction = VerifiedUnminedTx::new(
                        tx,
                        miner_fee,
                        sigops,
                        p2sh_sigops,
                        spent_outputs.into(),
                    )?;

                    Response::Mempool {
                        transaction,
                        spent_mempool_outpoints,
                    }
                }
            };

            Ok(rsp)
        }
            .inspect(move |result| {
                // Hide the transaction data to avoid filling the logs
                tracing::trace!(?tx_id, result = ?result.as_ref().map(|_tx| ()), "got tx verify result");
            })
            .instrument(span)
            .boxed()
    }
}

impl<ZS, Mempool> Verifier<ZS, Mempool>
where
    ZS: Service<zs::Request, Response = zs::Response, Error = BoxError> + Send + Clone + 'static,
    ZS::Future: Send + 'static,
    Mempool: Service<mempool::Request, Response = mempool::Response, Error = BoxError>
        + Send
        + Clone
        + 'static,
    Mempool::Future: Send + 'static,
{
    /// Fetches the median-time-past of the *next* block after the best state tip.
    ///
    /// This is used to verify that the lock times of mempool transactions
    /// can be included in any valid next block.
    async fn mempool_best_chain_next_median_time_past(
        state: Timeout<ZS>,
    ) -> Result<DateTime32, TransactionError> {
        let query = state
            .clone()
            .oneshot(zs::Request::BestChainNextMedianTimePast);

        if let zakura_state::Response::BestChainNextMedianTimePast(median_time_past) =
            query
                .await
                .map_err(|e| TransactionError::ValidateMempoolLockTimeError(e.to_string()))?
        {
            Ok(median_time_past)
        } else {
            unreachable!("Request::BestChainNextMedianTimePast always responds with BestChainNextMedianTimePast")
        }
    }

    /// Wait for the UTXOs that are being spent by the given transaction.
    ///
    /// Looks up UTXOs that are being spent by the given transaction in the state or waits
    /// for them to be added to the mempool for [`Mempool`](Request::Mempool) requests.
    ///
    /// Returns:
    /// - `OutPoint` -> `Utxo` map, legacy and post-quantum (PQ) coins alike,
    /// - vec of `Output`s in the same order as the matching legacy inputs in the `tx`,
    /// - vec of the PQ coins the `tx`'s PQ inputs spend, in PQ input order,
    /// - vec of `Outpoint`s spent by a mempool `tx` that were not found in the best chain's utxo set.
    ///
    /// A legacy input must spend a legacy coin, and a PQ input a PQ coin. An input of a
    /// mempool transaction of either kind may spend a coin in the best chain or an output
    /// of an unmined transaction in the mempool.
    async fn spent_utxos(
        tx: TransactionHandle,
        req: Request,
        state: Timeout<ZS>,
        mempool: Option<Timeout<Mempool>>,
    ) -> Result<
        (
            HashMap<transparent::OutPoint, transparent::Utxo>,
            Vec<transparent::Output>,
            Vec<transparent::PqOutput>,
            Vec<transparent::OutPoint>,
        ),
        TransactionError,
    > {
        let is_mempool = req.is_mempool();
        // Additional UTXOs known at the time of validation,
        // i.e., from previous transactions in the block.
        let known_utxos = req.known_utxos();
        let parent_utxos = req.parent_utxos();
        let pq_state = state.clone();

        let inputs = tx.inputs();
        let mut spent_utxos = HashMap::new();
        // Pre-allocate with None so we can fill each slot by input index, preserving input order
        // even when chain and mempool UTXOs are fetched in separate passes.
        let mut spent_outputs: Vec<Option<transparent::Output>> = vec![None; inputs.len()];
        // Stores (input_idx, outpoint) for UTXOs not found in the best chain (fetched from mempool later).
        let mut spent_mempool_outpoints: Vec<(usize, transparent::OutPoint)> = Vec::new();
        // The PQ inputs' outpoints that were found in the mempool, not the best chain.
        let mut spent_pq_mempool_outpoints: Vec<transparent::OutPoint> = Vec::new();
        let mut block_outpoints_to_lookup = Vec::new();

        for (input_idx, input) in inputs.iter().enumerate() {
            if let transparent::Input::PrevOut { outpoint, .. } = input {
                tracing::trace!("awaiting outpoint lookup");
                let utxo = if let Some(output) = known_utxos.get(outpoint) {
                    tracing::trace!("UXTO in known_utxos, discarding query");
                    output.utxo.clone()
                } else if let Some(utxo) = parent_utxos.get(outpoint) {
                    utxo.clone()
                } else if is_mempool {
                    let query = state
                        .clone()
                        .oneshot(zs::Request::UnspentBestChainUtxo(*outpoint));

                    // A lookup failure other than a timeout, such as a read capacity
                    // refusal, is not a verdict on the transaction.
                    let zakura_state::Response::UnspentBestChainUtxo(utxo) =
                        query.await.map_err(|boxed_error| {
                            match boxed_error.downcast::<Elapsed>() {
                                Ok(_) => TransactionError::TransparentInputNotFound,
                                Err(boxed_error) => {
                                    TransactionError::StateUnavailable(boxed_error.to_string())
                                }
                            }
                        })?
                    else {
                        unreachable!("UnspentBestChainUtxo always responds with Option<Utxo>")
                    };

                    let Some(utxo) = utxo else {
                        spent_mempool_outpoints.push((input_idx, *outpoint));
                        continue;
                    };

                    utxo
                } else {
                    block_outpoints_to_lookup.push((input_idx, *outpoint));
                    continue;
                };
                tracing::trace!(?utxo, "got UTXO");
                spent_outputs[input_idx] = Some(utxo.output.clone());
                spent_utxos.insert(*outpoint, utxo);
            } else {
                continue;
            }
        }

        if !block_outpoints_to_lookup.is_empty() {
            let single_lookup = block_outpoints_to_lookup.len() == 1;
            // The verifier keeps one pending admission wait per transaction and overlaps responses.
            // Queuing 64 readiness waits per transaction delays unrelated state requests.
            #[allow(clippy::async_yields_async)] // Admission and response need separate awaits.
            let lookups =
                futures::stream::iter(block_outpoints_to_lookup)
                    .then(move |(input_idx, outpoint)| {
                        let mut state = state.clone();
                        async move {
                            let response = state
                                .ready()
                                .await
                                .map(|state| state.call(zs::Request::AwaitUtxo(outpoint)));
                            async move {
                                let response = match response {
                                    Ok(response) => response.await,
                                    Err(error) => Err(error),
                                }
                                .map_err(|boxed_error| match boxed_error.downcast::<Elapsed>() {
                                    Ok(_) => TransactionError::TransparentInputNotFound,
                                    Err(boxed_error) => TransactionError::from(boxed_error),
                                })?;

                                let zs::Response::Utxo(utxo) = response else {
                                    unreachable!("AwaitUtxo always responds with Utxo")
                                };
                                Ok::<_, TransactionError>((input_idx, outpoint, utxo))
                            }
                        }
                    })
                    .boxed();
            // A single lookup cannot overlap another lookup, so skip the concurrency queue.
            let lookups = if single_lookup {
                lookups.then(std::convert::identity).left_stream()
            } else {
                lookups
                    .buffer_unordered(MAX_CONCURRENT_UTXO_LOOKUPS)
                    .right_stream()
            };
            futures::pin_mut!(lookups);

            while let Some(result) = lookups.next().await {
                let (input_idx, outpoint, utxo) = result?;
                tracing::trace!(?utxo, "got UTXO");
                spent_outputs[input_idx] = Some(utxo.output.clone());
                spent_utxos.insert(outpoint, utxo);
            }
        }

        for &(input_idx, spent_mempool_outpoint) in &spent_mempool_outpoints {
            let utxo =
                Self::unmined_output(mempool.clone(), spent_mempool_outpoint, req.height()).await?;
            spent_outputs[input_idx] = Some(utxo.output.clone());
            spent_utxos.insert(spent_mempool_outpoint, utxo);
        }

        // A legacy input may spend only a legacy coin. A PQ coin's legacy stand-in output
        // fails every script anyway, but the kind rule names the problem.
        for (input_index, input) in inputs.iter().enumerate() {
            if input
                .outpoint()
                .and_then(|outpoint| spent_utxos.get(&outpoint))
                .is_some_and(transparent::Utxo::is_pq)
            {
                return Err(TransactionError::LegacyInputSpendsPqCoin { input_index });
            }
        }

        let spent_pq_outputs = Self::spent_pq_outputs(
            &tx,
            &req,
            pq_state,
            mempool,
            &known_utxos,
            &parent_utxos,
            &mut spent_utxos,
            &mut spent_pq_mempool_outpoints,
        )
        .await?;

        // Convert back to return types; slots are in input order.
        let spent_outputs: Vec<transparent::Output> = spent_outputs.into_iter().flatten().collect();
        let spent_mempool_outpoints: Vec<transparent::OutPoint> = spent_mempool_outpoints
            .into_iter()
            .map(|(_, op)| op)
            .chain(spent_pq_mempool_outpoints)
            .collect();

        Ok((
            spent_utxos,
            spent_outputs,
            spent_pq_outputs,
            spent_mempool_outpoints,
        ))
    }

    /// Returns the coin that an unmined transaction in `mempool` creates at `outpoint`,
    /// legacy or post-quantum (PQ), waiting for it if the mempool waits for outputs.
    ///
    /// Returns [`TransactionError::TransparentInputNotFound`] if there is no mempool, or it
    /// holds no such output in time.
    async fn unmined_output(
        mempool: Option<Timeout<Mempool>>,
        outpoint: transparent::OutPoint,
        height: block::Height,
    ) -> Result<transparent::Utxo, TransactionError> {
        let Some(mempool) = mempool else {
            return Err(TransactionError::TransparentInputNotFound);
        };
        let output = match mempool
            .oneshot(mempool::Request::AwaitOutput(outpoint))
            .await
        {
            Ok(mempool::Response::UnspentOutput(output)) => output,
            Ok(_) => unreachable!("UnspentOutput always responds with UnspentOutput"),
            Err(err) => {
                // The pool core answers at once that it holds no such
                // output, where today's pool waits until the timeout.
                // Both mean the input is missing.
                if err.is::<mempool::OutputNotInPool>() {
                    return Err(TransactionError::TransparentInputNotFound);
                }
                return match err.downcast::<Elapsed>() {
                    Ok(_) => Err(TransactionError::TransparentInputNotFound),
                    Err(err) => Err(err.into()),
                };
            }
        };

        // Assume the Utxo height will be next height after the best chain tip height
        //
        // # Correctness
        //
        // If the tip height changes while an umined transaction is being verified,
        // the transaction must be re-verified before being added to the mempool.
        Ok(output.into_utxo(height, false))
    }

    /// Loads the post-quantum (PQ) coins that the transaction's PQ inputs spend, in PQ
    /// input order, and adds them to `spent_utxos`.
    ///
    /// Each must be a PQ coin. A mempool transaction's PQ input may spend a coin in the
    /// best chain, or as a legacy input may, an output of an unmined transaction in the
    /// mempool. Such outpoints are added to `spent_mempool_outpoints`, so the mempool
    /// tracks the transaction as that transaction's child.
    #[allow(clippy::too_many_arguments)]
    async fn spent_pq_outputs(
        tx: &TransactionHandle,
        req: &Request,
        state: Timeout<ZS>,
        mempool: Option<Timeout<Mempool>>,
        known_utxos: &HashMap<transparent::OutPoint, transparent::OrderedUtxo>,
        parent_utxos: &zs::ParentUtxos,
        spent_utxos: &mut HashMap<transparent::OutPoint, transparent::Utxo>,
        spent_mempool_outpoints: &mut Vec<transparent::OutPoint>,
    ) -> Result<Vec<transparent::PqOutput>, TransactionError> {
        let mut spent_pq_outputs = Vec::with_capacity(tx.pq_inputs().len());
        for (pq_input_index, input) in tx.pq_inputs().iter().enumerate() {
            let outpoint = input.outpoint;
            let utxo = if let Some(output) = known_utxos.get(&outpoint) {
                output.utxo.clone()
            } else if let Some(utxo) = parent_utxos.get(&outpoint) {
                utxo.clone()
            } else if req.is_mempool() {
                let response = state
                    .clone()
                    .oneshot(zs::Request::UnspentBestChainUtxo(outpoint))
                    .await
                    .map_err(|boxed_error| match boxed_error.downcast::<Elapsed>() {
                        Ok(_) => TransactionError::TransparentInputNotFound,
                        Err(boxed_error) => {
                            TransactionError::StateUnavailable(boxed_error.to_string())
                        }
                    })?;
                let zakura_state::Response::UnspentBestChainUtxo(utxo) = response else {
                    unreachable!("UnspentBestChainUtxo always responds with Option<Utxo>")
                };
                match utxo {
                    Some(utxo) => utxo,
                    None => {
                        let utxo =
                            Self::unmined_output(mempool.clone(), outpoint, req.height()).await?;
                        spent_mempool_outpoints.push(outpoint);
                        utxo
                    }
                }
            } else {
                let response = state
                    .clone()
                    .oneshot(zs::Request::AwaitUtxo(outpoint))
                    .await
                    .map_err(|boxed_error| match boxed_error.downcast::<Elapsed>() {
                        Ok(_) => TransactionError::TransparentInputNotFound,
                        Err(boxed_error) => TransactionError::from(boxed_error),
                    })?;
                let zs::Response::Utxo(utxo) = response else {
                    unreachable!("AwaitUtxo always responds with Utxo")
                };
                utxo
            };
            let pq_output = utxo
                .pq_output()
                .ok_or(TransactionError::PqInputSpendsLegacyCoin { pq_input_index })?;
            spent_pq_outputs.push(pq_output);
            spent_utxos.insert(outpoint, utxo);
        }
        Ok(spent_pq_outputs)
    }

    /// Accepts `request`, a transaction verifier [`&Request`](Request),
    /// and `spent_utxos`, a HashMap of UTXOs in the chain that are spent by this transaction.
    ///
    /// Gets the `transaction`, `height`, and `known_utxos` for the request and checks calls
    /// [`check::tx_transparent_coinbase_spends_maturity`] to verify that every transparent
    /// coinbase output spent by the transaction will have matured by `height`.
    ///
    /// Returns `Ok(())` if every transparent coinbase output spent by the transaction is
    /// mature and valid for the request height, or a [`TransactionError`] if the transaction
    /// spends transparent coinbase outputs that are immature and invalid for the request height.
    pub fn check_maturity_height(
        network: &Network,
        request: &Request,
        spent_utxos: &HashMap<transparent::OutPoint, transparent::Utxo>,
    ) -> Result<(), TransactionError> {
        check::tx_transparent_coinbase_spends_maturity(
            network,
            request.transaction(),
            request.height(),
            request.known_utxos(),
            spent_utxos,
        )
    }

    /// Verify a V4 transaction.
    ///
    /// Returns a set of asynchronous checks that must all succeed for the transaction to be
    /// considered valid. These checks include:
    ///
    /// - transparent transfers
    /// - sprout shielded data
    /// - sapling shielded data
    ///
    /// The parameters of this method are:
    ///
    /// - the `request` to verify (that contains the transaction and other metadata, see [`Request`]
    ///   for more information)
    /// - the `network` to consider when verifying
    /// - the `script_verifier` to use for verifying the transparent transfers
    /// - the prepared `cached_ffi_transaction` used by the script verifier
    /// - the Sprout `joinsplit_data` shielded data in the transaction
    /// - the `sapling_shielded_data` in the transaction
    /// - the transaction's precomputed `tx_id`, used by the Sapling cache
    #[allow(clippy::unwrap_in_result)]
    fn verify_v4_transaction(
        request: &Request,
        network: &Network,
        script_verifier: script::Verifier,
        input_checks: InputChecks,
        cached_ffi_transaction: Arc<CachedFfiTransaction<TransactionHandle>>,
        joinsplit_data: Option<&transaction::JoinSplitData<Groth16Proof>>,
        tx_id: UnminedTxId,
    ) -> Result<AsyncChecks, TransactionError> {
        let tx = request.transaction();
        let nu = request.upgrade(network);

        Self::verify_v4_transaction_network_upgrade(&tx, network, request.height(), nu)?;

        let sapling_bundle = cached_ffi_transaction.sighasher().sapling_bundle();
        if joinsplit_data.is_none() && sapling_bundle.is_none() {
            // Only shielded data signs the transaction-wide sighash, so a transparent-only
            // transaction never needs it; its inputs compute their own sighashes.
            return Self::verify_transparent_inputs_and_outputs(
                request,
                script_verifier,
                input_checks,
                cached_ffi_transaction,
            );
        }

        let sighash = cached_ffi_transaction
            .sighasher()
            .sighash(HashType::ALL, None);

        Ok(Self::verify_transparent_inputs_and_outputs(
            request,
            script_verifier,
            input_checks,
            cached_ffi_transaction,
        )?
        .and(Self::verify_sprout_shielded_data(joinsplit_data, &sighash)?)
        .and(Self::verify_sapling_bundle(sapling_bundle, sighash, tx_id)))
    }

    /// Verifies if a V4 `transaction` is supported by `network_upgrade` at
    /// `height` on `network`.
    fn verify_v4_transaction_network_upgrade(
        transaction: &Transaction,
        network: &Network,
        height: block::Height,
        network_upgrade: NetworkUpgrade,
    ) -> Result<(), TransactionError> {
        // # Consensus
        //
        // > [NU7 onward] The transaction version number MUST be 5 or 6.
        //
        // https://zips.z.cash/zip-2003
        //
        // `activation_height` falls back to the next upgrade's height when this
        // network omits NU7. The only later upgrade is `ZFuture`, which exists
        // only under `cfg(zcash_unstable = "zfuture")`.
        if NetworkUpgrade::Nu7
            .activation_height(network)
            .is_some_and(|nu7_height| height >= nu7_height)
        {
            return Err(TransactionError::UnsupportedByNetworkUpgrade(
                transaction.version(),
                network_upgrade,
            ));
        }

        match network_upgrade {
            // Supports V4 transactions
            //
            // # Consensus
            //
            // > [Sapling to Canopy inclusive, pre-NU5] The transaction version number MUST be 4,
            // > and the version group ID MUST be 0x892F2085.
            //
            // > [NU5 onward] The transaction version number MUST be 4 or 5.
            // > If the transaction version number is 4 then the version group ID MUST be 0x892F2085.
            // > If the transaction version number is 5 then the version group ID MUST be 0x26A7270A.
            //
            // https://zips.z.cash/protocol/protocol.pdf#txnconsensus
            //
            // Note: Here we verify the transaction version number of the above two rules, the group
            // id is checked in zakura-chain crate, in the transaction serialize.
            NetworkUpgrade::Sapling
            | NetworkUpgrade::Blossom
            | NetworkUpgrade::Heartwood
            | NetworkUpgrade::Canopy
            | NetworkUpgrade::Nu5
            | NetworkUpgrade::Nu6
            | NetworkUpgrade::Nu6_1
            | NetworkUpgrade::Nu6_2
            | NetworkUpgrade::Nu6_3
            | NetworkUpgrade::Nu7
            | NetworkUpgrade::Nu8
            | NetworkUpgrade::Nu9 => Ok(()),

            #[cfg(zcash_unstable = "zfuture")]
            NetworkUpgrade::ZFuture => Ok(()),

            // Does not support V4 transactions
            NetworkUpgrade::Genesis
            | NetworkUpgrade::BeforeOverwinter
            | NetworkUpgrade::Overwinter => Err(TransactionError::UnsupportedByNetworkUpgrade(
                transaction.version(),
                network_upgrade,
            )),
        }
    }

    /// Verify a V5 transaction.
    ///
    /// Returns a set of asynchronous checks that must all succeed for the transaction to be
    /// considered valid. These checks include:
    ///
    /// - transaction support by the considered network upgrade (see [`Request::upgrade`])
    /// - transparent transfers
    /// - sapling shielded data (TODO)
    /// - orchard shielded data (TODO)
    ///
    /// The parameters of this method are:
    ///
    /// - the `request` to verify (that contains the transaction and other metadata, see [`Request`]
    ///   for more information)
    /// - the `network` to consider when verifying
    /// - the `script_verifier` to use for verifying the transparent transfers
    /// - the prepared `cached_ffi_transaction` used by the script verifier
    /// - the transaction's precomputed `wtx_id`, used by the Halo2 cache
    #[allow(clippy::unwrap_in_result)]
    fn verify_v5_transaction(
        request: &Request,
        network: &Network,
        script_verifier: script::Verifier,
        input_checks: InputChecks,
        cached_ffi_transaction: Arc<CachedFfiTransaction<TransactionHandle>>,
        wtx_id: transaction::WtxId,
    ) -> Result<AsyncChecks, TransactionError> {
        let transaction = request.transaction();
        let nu = request.upgrade(network);

        Self::verify_v5_transaction_network_upgrade(&transaction, nu)?;

        let sapling_bundle = cached_ffi_transaction.sighasher().sapling_bundle();
        let orchard_bundle = cached_ffi_transaction.sighasher().orchard_bundle();
        if sapling_bundle.is_none() && orchard_bundle.is_none() {
            // See `verify_v4_transaction`: a transparent-only transaction never needs the
            // transaction-wide sighash.
            return Self::verify_transparent_inputs_and_outputs(
                request,
                script_verifier,
                input_checks,
                cached_ffi_transaction,
            );
        }

        let sighash = cached_ffi_transaction
            .sighasher()
            .sighash(HashType::ALL, None);

        Ok(Self::verify_transparent_inputs_and_outputs(
            request,
            script_verifier,
            input_checks,
            cached_ffi_transaction,
        )?
        .and(Self::verify_sapling_bundle(
            sapling_bundle,
            sighash,
            UnminedTxId::Witnessed(wtx_id),
        ))
        .and(Self::verify_orchard_bundle(
            orchard_bundle,
            sighash,
            nu,
            wtx_id,
        )))
    }

    /// Verifies if a V5 `transaction` is supported by `network_upgrade`.
    fn verify_v5_transaction_network_upgrade(
        transaction: &Transaction,
        network_upgrade: NetworkUpgrade,
    ) -> Result<(), TransactionError> {
        match network_upgrade {
            // Supports V5 transactions
            //
            // # Consensus
            //
            // > [NU5 onward] The transaction version number MUST be 4 or 5.
            // > If the transaction version number is 4 then the version group ID MUST be 0x892F2085.
            // > If the transaction version number is 5 then the version group ID MUST be 0x26A7270A.
            //
            // https://zips.z.cash/protocol/protocol.pdf#txnconsensus
            //
            // Note: Here we verify the transaction version number of the above rule, the group
            // id is checked in zakura-chain crate, in the transaction serialize.
            NetworkUpgrade::Nu5
            | NetworkUpgrade::Nu6
            | NetworkUpgrade::Nu6_1
            | NetworkUpgrade::Nu6_2
            | NetworkUpgrade::Nu6_3
            | NetworkUpgrade::Nu7
            | NetworkUpgrade::Nu8
            | NetworkUpgrade::Nu9 => Ok(()),

            #[cfg(zcash_unstable = "zfuture")]
            NetworkUpgrade::ZFuture => Ok(()),

            // Does not support V5 transactions
            NetworkUpgrade::Genesis
            | NetworkUpgrade::BeforeOverwinter
            | NetworkUpgrade::Overwinter
            | NetworkUpgrade::Sapling
            | NetworkUpgrade::Blossom
            | NetworkUpgrade::Heartwood
            | NetworkUpgrade::Canopy => Err(TransactionError::UnsupportedByNetworkUpgrade(
                transaction.version(),
                network_upgrade,
            )),
        }
    }

    /// Verify a V6 transaction.
    fn verify_v6_transaction(
        request: &Request,
        network: &Network,
        script_verifier: script::Verifier,
        input_checks: InputChecks,
        cached_ffi_transaction: Arc<CachedFfiTransaction<TransactionHandle>>,
        wtx_id: transaction::WtxId,
    ) -> Result<AsyncChecks, TransactionError> {
        let transaction = request.transaction();
        let nu = request.upgrade(network);

        Self::verify_v6_transaction_network_upgrade(&transaction, nu)?;

        let sapling_bundle = cached_ffi_transaction.sighasher().sapling_bundle();
        let orchard_bundle = cached_ffi_transaction.sighasher().orchard_bundle();
        let ironwood_bundle = cached_ffi_transaction.sighasher().ironwood_bundle();
        if sapling_bundle.is_none() && orchard_bundle.is_none() && ironwood_bundle.is_none() {
            // See `verify_v4_transaction`: a transparent-only transaction never needs the
            // transaction-wide sighash.
            return Self::verify_transparent_inputs_and_outputs(
                request,
                script_verifier,
                input_checks,
                cached_ffi_transaction,
            );
        }

        let sighash = cached_ffi_transaction
            .sighasher()
            .sighash(HashType::ALL, None);

        Ok(Self::verify_transparent_inputs_and_outputs(
            request,
            script_verifier,
            input_checks,
            cached_ffi_transaction,
        )?
        .and(Self::verify_sapling_bundle(
            sapling_bundle,
            sighash,
            UnminedTxId::Witnessed(wtx_id),
        ))
        .and(Self::verify_orchard_bundle(
            orchard_bundle,
            sighash,
            nu,
            wtx_id,
        ))
        .and(Self::verify_orchard_bundle(
            ironwood_bundle,
            sighash,
            nu,
            wtx_id,
        )))
    }

    /// Verifies if a V6 `transaction` is supported by `network_upgrade`.
    fn verify_v6_transaction_network_upgrade(
        transaction: &Transaction,
        network_upgrade: NetworkUpgrade,
    ) -> Result<(), TransactionError> {
        if network_upgrade < NetworkUpgrade::Nu6_3 {
            return Err(TransactionError::UnsupportedByNetworkUpgrade(
                transaction.version(),
                network_upgrade,
            ));
        }

        Ok(())
    }

    /// Verify a v7 transaction ([ZIP 248]).
    ///
    /// Its transparent and shielded signatures each sign their own digest, so each
    /// shielded bundle is verified against the per-signature digests of that bundle.
    /// PQ shielded proofs are verified against the coins its transparent inputs spend.
    ///
    /// [ZIP 248]: https://zips.z.cash/zip-0248
    fn verify_v7_transaction(
        request: &Request,
        network: &Network,
        script_verifier: script::Verifier,
        input_checks: InputChecks,
        cached_ffi_transaction: Arc<CachedFfiTransaction<TransactionHandle>>,
        wtx_id: transaction::WtxId,
        context: PqShieldedContext,
    ) -> Result<AsyncChecks, TransactionError> {
        let transaction = request.transaction();
        let nu = request.upgrade(network);

        Self::verify_v7_transaction_network_upgrade(&transaction, nu)?;

        let sighasher = cached_ffi_transaction.sighasher();
        let sapling_bundle = sighasher.sapling_bundle();
        let orchard_bundle = sighasher.orchard_bundle();
        let ironwood_bundle = sighasher.ironwood_bundle();
        // A bundle's digests are missing only if the spent outputs do not match the
        // inputs, which loading them prevents. Return an error instead of trusting the
        // invariant with a panic on peer data. The error is classed as a local verifier
        // failure, so a broken invariant cannot mark a valid block invalid.
        let sighashes = |present: bool, bundle| -> Result<_, TransactionError> {
            present
                .then(|| {
                    sighasher
                        .v7_shielded_sighashes(bundle)
                        .map(|sighashes| BundleSighashes::PerSignature(Arc::new(sighashes)))
                        .ok_or(TransactionError::V7ShieldedSighashesUnavailable)
                })
                .transpose()
        };
        let sapling_sighashes = sighashes(sapling_bundle.is_some(), ShieldedBundle::Sapling)?;
        let orchard_sighashes = sighashes(orchard_bundle.is_some(), ShieldedBundle::Orchard)?;
        let ironwood_sighashes = sighashes(ironwood_bundle.is_some(), ShieldedBundle::Ironwood)?;

        let mut checks = Self::verify_transparent_inputs_and_outputs(
            request,
            script_verifier,
            input_checks,
            cached_ffi_transaction.clone(),
        )?;
        // Resolve the authorization variant even when the mempool checked the inputs.
        // A shared authorization needs one script request for the entire bundle.
        let scripts = transaction
            .scripted_pq_inputs()
            .ok_or_else(zip248::unknown_pq_sighash_variant)?;
        let pq_requests = match input_checks {
            InputChecks::Run => scripts,
            InputChecks::PassedInMempool => 0,
        };
        checks = checks.and(
            (0..pq_requests)
                .map(|pq_input_index| {
                    script_verifier.oneshot(script::PqRequest {
                        cached_ffi_transaction: cached_ffi_transaction.clone(),
                        pq_input_index,
                    })
                })
                .collect(),
        );
        if transaction.contains_pq_shielded_bundles() {
            let pin = network.recovery_trees().sapling;
            checks.push(async move {
                run_transaction_work(true, move || {
                    verify_pq_shielded(&transaction, &cached_ffi_transaction, pin, context)
                })
                .await
                .map_err(BoxError::from)
            });
        }
        if let Some((bundle, sighashes)) = sapling_bundle.zip(sapling_sighashes) {
            checks = checks.and(Self::verify_sapling_bundle(
                Some(bundle),
                sighashes,
                UnminedTxId::Witnessed(wtx_id),
            ));
        }
        for (bundle, sighashes) in [
            orchard_bundle.zip(orchard_sighashes),
            ironwood_bundle.zip(ironwood_sighashes),
        ]
        .into_iter()
        .flatten()
        {
            checks = checks.and(Self::verify_orchard_bundle(
                Some(bundle),
                sighashes,
                nu,
                wtx_id,
            ));
        }
        Ok(checks)
    }

    /// Verifies if a V7 `transaction` is supported by `network_upgrade`.
    fn verify_v7_transaction_network_upgrade(
        transaction: &Transaction,
        network_upgrade: NetworkUpgrade,
    ) -> Result<(), TransactionError> {
        if network_upgrade < NetworkUpgrade::Nu8 {
            return Err(TransactionError::UnsupportedByNetworkUpgrade(
                transaction.version(),
                network_upgrade,
            ));
        }

        Ok(())
    }

    /// Counts legacy inputs that need script checks. Before v7, the single
    /// coinbase input carries miner data. A v7 coinbase must have no inputs
    /// of either transparent kind. Check that here before skipping scripts.
    fn legacy_script_input_count(transaction: &Transaction) -> Result<usize, TransactionError> {
        if !transaction.is_coinbase() {
            return Ok(transaction.inputs().len());
        }

        if transaction.v7_coinbase().is_some() && transaction.has_transparent_inputs() {
            return Err(TransactionError::CoinbaseHasTransparentInput);
        }

        Ok(0)
    }

    /// Queues one script check for each legacy transparent spend.
    fn verify_transparent_inputs_and_outputs(
        request: &Request,
        script_verifier: script::Verifier,
        input_checks: InputChecks,
        cached_ffi_transaction: Arc<CachedFfiTransaction<TransactionHandle>>,
    ) -> Result<AsyncChecks, TransactionError> {
        let count = Self::legacy_script_input_count(&request.transaction())?;
        if input_checks == InputChecks::PassedInMempool {
            return Ok(AsyncChecks::new());
        }
        Ok((0..count)
            .map(move |input_index| {
                script_verifier.oneshot(script::Request {
                    cached_ffi_transaction: cached_ffi_transaction.clone(),
                    input_index,
                })
            })
            .collect())
    }

    /// Verifies a transaction's Sprout shielded join split data.
    fn verify_sprout_shielded_data(
        joinsplit_data: Option<&transaction::JoinSplitData<Groth16Proof>>,
        shielded_sighash: &SigHash,
    ) -> Result<AsyncChecks, TransactionError> {
        match joinsplit_data {
            Some(joinsplit_data) => Self::verify_joinsplit_data(joinsplit_data, shielded_sighash),
            None => Ok(AsyncChecks::new()),
        }
    }

    /// Queues the Groth16 proof check for each JoinSplit in `joinsplit_data`, and the
    /// check of its `joinSplitSig` over `shielded_sighash`.
    #[cfg(feature = "sprout")]
    fn verify_joinsplit_data(
        joinsplit_data: &transaction::JoinSplitData<Groth16Proof>,
        shielded_sighash: &SigHash,
    ) -> Result<AsyncChecks, TransactionError> {
        let mut checks = AsyncChecks::new();

        for joinsplit in joinsplit_data.joinsplits() {
            // # Consensus
            //
            // > The proof π_ZKJoinSplit MUST be valid given a
            // > primary input formed from the relevant other fields and h_{Sig}
            //
            // https://zips.z.cash/protocol/protocol.pdf#joinsplitdesc
            //
            // Queue the verification of the Groth16 spend proof
            // for each JoinSplit description while adding the
            // resulting future to our collection of async
            // checks that (at a minimum) must pass for the
            // transaction to verify.
            checks.push(primitives::groth16::JOINSPLIT_VERIFIER.oneshot(
                primitives::groth16::Item::from_joinsplit(joinsplit, &joinsplit_data.pub_key)?,
            ));
        }

        // # Consensus
        //
        // > If effectiveVersion ≥ 2 and nJoinSplit > 0, then:
        // > - joinSplitPubKey MUST be a valid encoding of an Ed25519 validating key
        // > - joinSplitSig MUST represent a valid signature under
        //     joinSplitPubKey of dataToBeSigned, as defined in § 4.11
        //
        // https://zips.z.cash/protocol/protocol.pdf#txnconsensus
        //
        // The `if` part is indirectly enforced, since the `joinsplit_data`
        // is only parsed if those conditions apply in
        // [`Transaction::zcash_deserialize`].
        //
        // The valid encoding is defined in
        //
        // > A valid Ed25519 validating key is defined as a sequence of 32
        // > bytes encoding a point on the Ed25519 curve
        //
        // https://zips.z.cash/protocol/protocol.pdf#concreteed25519
        //
        // which is enforced during signature verification, in both batched
        // and single verification, when decompressing the encoded point.
        //
        // Queue the validation of the JoinSplit signature while
        // adding the resulting future to our collection of
        // async checks that (at a minimum) must pass for the
        // transaction to verify.
        //
        // https://zips.z.cash/protocol/protocol.pdf#sproutnonmalleability
        // https://zips.z.cash/protocol/protocol.pdf#txnencodingandconsensus
        let mut ed25519_verifier = primitives::ed25519::VERIFIER.clone();
        let ed25519_item = (
            ed25519_zebra::VerificationKeyBytes::from(joinsplit_data.pub_key.0),
            ed25519_zebra::Signature::from(joinsplit_data.sig.0),
            shielded_sighash,
        )
            .into();

        let queueing = primitives::flush::Queueing::for_request();
        checks.push(async move {
            let response = ed25519_verifier.ready().await?.call(ed25519_item);
            if let Some(queueing) = queueing {
                queueing.enqueued(primitives::flush::Verifier::Ed25519);
            }
            response.await
        });

        Ok(checks)
    }

    /// Refuses to verify JoinSplit proofs and signatures, because this build has no Sprout
    /// verifier.
    ///
    /// The refusal is a local capability limit, not a consensus verdict: see
    /// [`TransactionError::SproutVerifierNotBuilt`].
    #[cfg(not(feature = "sprout"))]
    fn verify_joinsplit_data(
        _joinsplit_data: &transaction::JoinSplitData<Groth16Proof>,
        _shielded_sighash: &SigHash,
    ) -> Result<AsyncChecks, TransactionError> {
        Err(TransactionError::SproutVerifierNotBuilt)
    }

    /// Verifies a transaction's Sapling shielded data.
    ///
    /// `tx_id` identifies the transaction containing `bundle`; the cache adds it to the key that
    /// lets a mempool verification be reused for the block that mines it.
    fn verify_sapling_bundle(
        bundle: Option<sapling_crypto::Bundle<sapling_crypto::bundle::Authorized, ZatBalance>>,
        sighashes: impl Into<BundleSighashes>,
        tx_id: UnminedTxId,
    ) -> AsyncChecks {
        let mut async_checks = AsyncChecks::new();

        // The Sapling batch verifier checks the following consensus rules:
        //
        // # Consensus
        //
        // > The proof π_ZKSpend MUST be valid given a primary input formed from the other fields
        // > except spendAuthSig.
        //
        // > The spend authorization signature MUST be a valid SpendAuthSig signature over SigHash
        // > using rk as the validating key.
        //
        // > [NU5 onward] As specified in § 5.4.7 ‘RedDSA, RedJubjub, and RedPallas’ on p. 88, the
        // > validation of the 𝑅 component of the signature changes to prohibit non-canonical
        // > encodings.
        //
        // https://zips.z.cash/protocol/protocol.pdf#spenddesc
        //
        // # Consensus
        //
        // > The proof π_ZKOutput MUST be valid given a primary input formed from the other fields
        // > except C^enc and C^out.
        //
        // https://zips.z.cash/protocol/protocol.pdf#outputdesc
        //
        // # Consensus
        //
        // > The Spend transfers and Action transfers of a transaction MUST be consistent with its
        // > vbalanceSapling value as specified in § 4.13 ‘Balance and Binding Signature (Sapling)’.
        //
        // https://zips.z.cash/protocol/protocol.pdf#spendsandoutputs
        //
        // # Consensus
        //
        // > [Sapling onward] If effectiveVersion ≥ 4 and nSpendsSapling + nOutputsSapling > 0,
        // > then:
        // >
        // > – let bvk^{Sapling} and SigHash be as defined in § 4.13;
        // > – bindingSigSapling MUST represent a valid signature under the transaction binding
        // >   validating key bvk Sapling of SigHash — i.e.
        // >   BindingSig^{Sapling}.Validate_{bvk^{Sapling}}(SigHash, bindingSigSapling ) = 1.
        //
        // Note that the `if` part is indirectly enforced, since the `sapling_shielded_data` is only
        // parsed if those conditions apply in [`Transaction::zcash_deserialize`].
        //
        // > [NU5 onward] As specified in § 5.4.7, the validation of the 𝑅 component of the
        // > signature changes to prohibit non-canonical encodings.
        //
        // https://zips.z.cash/protocol/protocol.pdf#txnconsensus
        if let Some(bundle) = bundle {
            // Called now rather than through `oneshot`, so the cache takes its block flush guard
            // while this transaction's checks are built. Its `poll_ready` is always ready.
            async_checks.push(
                primitives::sapling::VERIFIER
                    .clone()
                    .call(primitives::sapling::Item::new(bundle, sighashes, tx_id)),
            );
        }

        async_checks
    }

    /// Verifies a transaction's Orchard shielded data.
    ///
    /// `network_upgrade` is the network upgrade active at the verified transaction's block
    /// height. It selects the Orchard verifier by circuit era: the Orchard Action circuit (and
    /// its verifying key) changed at NU6.2 to fix the variable-base scalar-multiplication bug
    /// (GHSA-jfw5-j458-pfv6), and again at NU6.3 to add the
    /// `disableCrossAddress` constraint. So pre-NU6.2 V5 bundles verify against
    /// the historical key, NU6.2-until-NU6.3 bundles against the fixed key, and
    /// NU6.3-onward bundles against the NU6.3 key. The Orchard cross-address
    /// restriction applies from NU6.3 onward regardless of transaction version
    /// (ZIP 229), so a V5 bundle at NU6.3 uses the NU6.3 circuit, not the fixed
    /// one. A proof from one era does not verify under another era's key.
    /// [`primitives::halo2::verifier_for`] maps the upgrade to
    /// the verifier holding the matching key; the verifiers keep separate
    /// batches, so eras are never mixed.
    ///
    /// `wtx_id` identifies the transaction containing `bundle`; the cache adds
    /// the bundle's value pool to distinguish the Orchard and Ironwood slots in
    /// a v6 transaction.
    fn verify_orchard_bundle(
        bundle: Option<::orchard::bundle::Bundle<::orchard::bundle::Authorized, ZatBalance>>,
        sighashes: impl Into<BundleSighashes>,
        network_upgrade: NetworkUpgrade,
        wtx_id: transaction::WtxId,
    ) -> AsyncChecks {
        let mut async_checks = AsyncChecks::new();

        if let Some(bundle) = bundle {
            // # Consensus
            //
            // > The proof 𝜋 MUST be valid given a primary input (cv, rt^{Orchard},
            // > nf, rk, cm_x, enableSpends, enableOutputs)
            //
            // https://zips.z.cash/protocol/protocol.pdf#actiondesc
            //
            // Unlike Sapling, Orchard shielded transactions have a single
            // aggregated Halo2 proof per transaction, even with multiple
            // Actions in one transaction. So we queue it for verification
            // only once instead of queuing it up for every Action description.
            //
            // Route the bundle to the verifier for its circuit era: pre-NU6.2
            // bundles verify only under the insecure key, NU6.2-until-NU6.3
            // bundles only under the fixed key, and NU6.3-onward bundles only
            // under the NU6.3 key (which enforces the Orchard cross-address
            // restriction even in v5 transactions).
            // Called now rather than through `oneshot`. See `verify_sapling_bundle`.
            async_checks.push(
                primitives::halo2::verifier_for(network_upgrade)
                    .clone()
                    .call(primitives::halo2::Item::new_with_wtx_id(
                        bundle, sighashes, wtx_id,
                    )),
            );
        }

        async_checks
    }
}

/// Checks every rule that needs only the transaction, the height of its block and the network.
///
/// These rules run before any state lookup, proof or signature, so a transaction that breaks
/// one is rejected cheaply.
fn check_structure(
    tx: &Transaction,
    height: block::Height,
    network: &Network,
    shielded_pool_freezes: &ShieldedPoolFreezes,
    is_mempool: bool,
) -> Result<(), TransactionError> {
    check::version_has_a_verifier(tx)?;
    check::has_inputs_and_outputs(tx)?;
    check::has_enough_orchard_flags(tx)?;
    check::has_enough_ironwood_flags(tx)?;
    check::orchard_cross_address_disabled(tx)?;
    match check::consensus_branch_id(tx, height, network) {
        Err(TransactionError::WrongConsensusBranchId)
            if is_mempool && is_nu6_3_branch_id_misbehavior_grace_period(tx, height, network) =>
        {
            return Err(TransactionError::WrongConsensusBranchIdNu6_3GracePeriod);
        }
        Err(error) => return Err(error),
        Ok(()) => {}
    }
    // This is the only check on Sapling `cv` encodings before proof
    // verification: librustzcash keeps `cv` as bytes when it parses, so
    // `to_librustzcash` no longer rejects an invalid one. Keep it here,
    // ahead of every conversion and proof.
    check::sapling_point_encodings_are_valid(tx)?;

    // A transaction whose own shielded counts exceed a per-block ZIP 218
    // limit can never be mined, so reject it on submission. ZIP 218 does
    // not specify this rejection. The error's mempool misbehavior score
    // is 100.
    crate::block::check::shielded_action_limits_are_valid(std::iter::once(tx), height, network)?;

    // Soft fork: temporarily require transactions to not contain Orchard actions.
    //
    // This soft fork was added while NU 6.1 was the active epoch on the Zcash
    // chain, but we apply it uniformly even if NU 6.1 is not active in case it is
    // ported to other chains with a different sequence of NUs.
    //
    // This will be treated as "Rules that apply generally before the next NU"
    // when we add the NU that re-enables Orchard actions.
    if network.is_orchard_temporarily_disabled(height) && tx.orchard_shielded_data().is_some() {
        return Err(TransactionError::Other(
            "transaction has Orchard actions (temporarily disabled)".into(),
        ));
    }

    // Require every Orchard or Ironwood proof to have the canonical length for
    // its number of actions.
    // A proof that is present but not canonically sized can be padded with
    // arbitrary trailing data without affecting its validity, allowing excess
    // bandwidth and storage costs to be imposed while paying only fees sized to a
    // canonical proof.
    //
    // Transaction parsing enforces the same rule. Repeat it here for
    // defense-in-depth and transactions constructed in memory.
    check::shielded_proof_size_is_canonical(tx)?;

    // Validate the coinbase input consensus rules
    if is_mempool && tx.is_coinbase() {
        return Err(TransactionError::CoinbaseInMempool);
    }

    if tx.is_coinbase() {
        check::coinbase_tx_no_prevout_joinsplit_spend(tx)?;
        check::coinbase_has_no_orchard_shielded_data(tx, height, network)?;
        check::coinbase_has_no_sapling_outputs(tx, height, network)?;
    } else if !tx.is_valid_non_coinbase() {
        return Err(TransactionError::NonCoinbaseHasCoinbaseInput);
    } else {
        check::non_coinbase_has_no_null_prevout(tx)?;
    }

    // Validate `nExpiryHeight` consensus rules
    if tx.is_coinbase() {
        check::coinbase_expiry_height(&height, tx, network)?;
    } else {
        check::non_coinbase_expiry_height(&height, tx)?;
    }

    // Consensus rule:
    //
    // > Either v_{pub}^{old} or v_{pub}^{new} MUST be zero.
    //
    // https://zips.z.cash/protocol/protocol.pdf#joinsplitdesc
    check::joinsplit_has_vpub_zero(tx)?;

    // [Canopy onward]: `vpub_old` MUST be zero.
    // https://zips.z.cash/protocol/protocol.pdf#joinsplitdesc
    check::disabled_add_to_sprout_pool(tx, height, network)?;
    // [NU6.3 onward]: `vbalanceOrchard` MUST be non-negative.
    check::disabled_add_to_orchard_pool(tx, height, network)?;
    // [NU8 onward]: `valueBalanceSapling` MUST be non-negative.
    check::disabled_add_to_sapling_pool(tx, height, network)?;

    check::no_orchard_actions_after_recovery_activation(tx, height, network)?;
    check::spend_conflicts(tx)?;

    let nu = NetworkUpgrade::current(network, height);
    if tx.contains_pq_shielded_bundles() {
        if nu != NetworkUpgrade::Nu9 {
            return Err(TransactionError::WrongConsensusBranchId);
        }
        // Refuse a payment before recovery activates here, ahead of the state lookups
        // and the proofs.
        if !network.recovery_active(height) {
            return Err(TransactionError::RecoveryNotActive);
        }
    }
    zip248::check_bundles_and_deltas(tx, nu)?;
    if network.recovery_active(height) {
        if tx.has_standard_sapling_bundle() {
            return Err(TransactionError::SaplingAfterRecoveryActivation);
        }
        if tx.has_standard_ironwood_bundle() {
            return Err(TransactionError::IronwoodAfterRecoveryActivation);
        }
    }

    // Soft fork: a frozen shielded pool can't be used, from its freeze height onward.
    //
    // This comes after the other structural rules, so a transaction that also breaks
    // one of them gets that rule's error and misbehaviour score, and before the state
    // lookups, proofs and signatures, so a transaction in a frozen pool is rejected
    // cheaply.
    check::shielded_pools_not_frozen(tx, height, shielded_pool_freezes)?;
    Ok(())
}

/// Returns `true` if `tx` or `spent_pq_outputs` carries post-quantum (PQ) transparent inputs,
/// whose unlock scripts can reach up to ~2 MB and must be scanned and hashed off the Tokio
/// runtime threads.
fn has_pq_inputs(tx: &Transaction, spent_pq_outputs: &[transparent::PqOutput]) -> bool {
    !spent_pq_outputs.is_empty() || !tx.pq_inputs().is_empty()
}

/// Calculates the fee a non-coinbase transaction pays to the miner.
///
/// A v7 transaction states its fee in its fee bundle (ZIP 2002). The ZIP 248 checks
/// have already established that its deltas balance and that its transparent delta
/// matches its spent outputs, so the stated fee equals the value the transaction
/// leaves. Earlier versions pay what their value balance leaves.
fn miner_fee_for_transaction(
    tx: &Transaction,
    spent_utxos: &HashMap<transparent::OutPoint, transparent::Utxo>,
) -> Result<Amount<NonNegative>, TransactionError> {
    if let Some(fee) = stated_miner_fee(tx) {
        return fee;
    }
    match tx.value_balance(spent_utxos) {
        Ok(value_balance) => value_balance
            .remaining_transaction_value()
            .map_err(|_| TransactionError::IncorrectFee),
        Err(_) => Err(TransactionError::IncorrectFee),
    }
}

/// Returns the fee that a v7 transaction states, which needs no spent coin. Returns `None` for
/// earlier versions. See [`miner_fee_for_transaction`].
fn stated_miner_fee(tx: &Transaction) -> Option<Result<Amount<NonNegative>, TransactionError>> {
    let fee = tx.v7_fee_delta()?;
    Some(
        (-fee)
            .constrain()
            .map_err(|_| TransactionError::IncorrectFee),
    )
}

/// Validates standardness, signature-operation limits, and ZIP-317 fee policy for a mempool
/// transaction, returning `(miner_fee, legacy_sigops, p2sh_and_pq_sigops)` so the response
/// does not re-scan post-quantum scripts on Tokio.
fn prepare_mempool_prechecks(
    unmined_tx: &UnminedTx,
    spent_utxos: &HashMap<transparent::OutPoint, transparent::Utxo>,
    spent_outputs: &[transparent::Output],
    spent_pq_outputs: &[transparent::PqOutput],
) -> Result<(Amount<NonNegative>, u32, u32), TransactionError> {
    let tx = unmined_tx.transaction();

    // Reject non-standard input scripts (oversized or non-push-only scriptSigs,
    // high-sigop P2SH redeem scripts, and non-standard PQ inputs) and transactions
    // above the standard sigop total, which counts legacy, P2SH and PQ signature
    // operations once each, *before* doing expensive script verification, to avoid
    // DoS attacks on the script interpreter.
    check::mempool_standard_input_scripts(tx, spent_outputs)?;
    check::mempool_standard_pq_inputs(tx, spent_pq_outputs)?;

    let (sigops, p2sh_sigops) =
        check::checked_mempool_sigop_counts(tx, spent_outputs, spent_pq_outputs)?;

    // Apply ZIP-317 policy before expensive cryptographic verification.
    // VerifiedUnminedTx::new() repeats this check to preserve its constructor invariant.
    let fee = miner_fee_for_transaction(tx, spent_utxos)?;
    let unpaid_actions = transaction::zip317::unpaid_actions(unmined_tx, fee);
    transaction::zip317::mempool_checks(unpaid_actions, fee, unmined_tx.size())?;

    Ok((fee, sigops, p2sh_sigops))
}

/// Only a mempool request has already checked the best chain. A block may extend a different fork.
enum PqShieldedContext {
    Block,
    Mempool { replayed_root: Option<[u8; 32]> },
}

/// Verify PQ shielded proofs over the spent coins on the transaction worker. Only an unpinned
/// block withdrawal must wait for the block's actual parent to select its root.
fn verify_pq_shielded(
    tx: &Transaction,
    cache: &CachedFfiTransaction<TransactionHandle>,
    pin: Option<zakura_chain::parameters::RecoveryRoot>,
    context: PqShieldedContext,
) -> Result<(), TransactionError> {
    let checked = tx
        .checked_pq_shielded()
        .map_err(|_| TransactionError::InvalidRecoveryPayment)?
        .ok_or(TransactionError::InvalidRecoveryPayment)?;
    let sapling_root = match (checked.operation(), pin, context) {
        (transaction::v7::PqShieldedOperation::SaplingWithdrawal(_), None, context) => {
            match context {
                PqShieldedContext::Block => return Ok(()),
                PqShieldedContext::Mempool { replayed_root } => {
                    Some(replayed_root.ok_or_else(|| {
                        TransactionError::StateUnavailable("missing Sapling withdrawal root".into())
                    })?)
                }
            }
        }
        _ => pin.and_then(|tree| tree.root),
    };
    match checked.operation() {
        transaction::v7::PqShieldedOperation::Payment(_) => {
            let payment = cache
                .prepared_payment()
                .ok_or(TransactionError::InvalidRecoveryPayment)?;
            checked.verify_prepared_payment(payment)
        }
        _ => checked.verify(sapling_root),
    }
    .map_err(TransactionError::RecoveryVerifierUnavailable)?
    .then_some(())
    .ok_or(TransactionError::InvalidRecoveryPayment)
}

/// Whether a transaction's transparent and post-quantum (PQ) input checks have to run.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum InputChecks {
    /// Check every input.
    Run,
    /// Mempool verification checked every input of this transaction under the same network
    /// upgrade. See [`VerifiedInputs`].
    PassedInMempool,
}

/// Reads `verified_inputs`. A panic while it is locked cannot leave a key that no check
/// passed for, so a poisoned lock is still correct.
fn read_verified_inputs(
    verified_inputs: &RwLock<VerifiedInputs>,
) -> std::sync::RwLockReadGuard<'_, VerifiedInputs> {
    verified_inputs
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Runs `f` on Rayon if `offload` is set, and on the calling thread otherwise.
///
/// Block transactions and transactions with PQ inputs are offloaded. A mempool transaction
/// without PQ inputs has its own task and little to hash, so it stays on the calling thread.
async fn run_transaction_work<T, F>(offload: bool, f: F) -> Result<T, TransactionError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, TransactionError> + Send + 'static,
{
    if !offload {
        return f();
    }

    primitives::spawn_fifo(f).await.map_err(|_| {
        BoxError::from(
            "threadpool unexpectedly dropped response channel sender. Is Zakura shutting down?",
        )
    })?
}

/// A set of unordered asynchronous checks that should succeed.
///
/// A wrapper around [`FuturesUnordered`] with some auxiliary methods.
struct AsyncChecks(FuturesUnordered<Pin<Box<dyn Future<Output = Result<(), BoxError>> + Send>>>);

impl AsyncChecks {
    /// Create an empty set of unordered asynchronous checks.
    pub fn new() -> Self {
        AsyncChecks(FuturesUnordered::new())
    }

    /// Push a check into the set.
    pub fn push(&mut self, check: impl Future<Output = Result<(), BoxError>> + Send + 'static) {
        self.0.push(check.boxed());
    }

    /// Push a set of checks into the set.
    ///
    /// This method can be daisy-chained.
    pub fn and(mut self, checks: AsyncChecks) -> Self {
        self.0.extend(checks.0);
        self
    }

    /// Wait until all checks in the set finish.
    ///
    /// Returns the first error, once every check has finished. Dropping a check does not stop the
    /// batch work its request already dispatched, so returning early would report completion
    /// while that work is still running. A caller that bounds its compute on this response reads
    /// completion literally, and the wait costs nothing extra: the batches are already queued, and
    /// the batch verifiers flush them on their own latency bound at the latest.
    async fn check(mut self) -> Result<(), BoxError> {
        let mut first_error = None;
        while let Some(check) = self.0.next().await {
            tracing::trace!(?check, remaining = self.0.len());
            if let Err(error) = check {
                first_error.get_or_insert(error);
            }
        }

        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

impl<F> FromIterator<F> for AsyncChecks
where
    F: Future<Output = Result<(), BoxError>> + Send + 'static,
{
    fn from_iter<I>(iterator: I) -> Self
    where
        I: IntoIterator<Item = F>,
    {
        AsyncChecks(iterator.into_iter().map(FutureExt::boxed).collect())
    }
}

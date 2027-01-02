//! State [`tower::Service`] response types.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};
use zakura_node_services::block_memory::{
    BlockHandle, HeaderHandle, OwnedRawBlock, OwnedRawTransaction, TransactionHandle,
};

use chrono::{DateTime, Utc};

use zakura_chain::{
    amount::{Amount, NonNegative},
    block::{self, ChainHistoryMmrRootHash},
    block_info::BlockInfo,
    diagnostic::task::WaitForPanics,
    ironwood, orchard, sapling,
    serialization::DateTime32,
    subtree::{NoteCommitmentSubtreeData, NoteCommitmentSubtreeIndex},
    transaction::{self},
    transparent,
    value_balance::ValueBalance,
};

use zakura_chain::work::difficulty::{CompactDifficulty, U256};

// Allow *only* these unused imports, so that rustdoc link resolution
// will work with inline links.
#[allow(unused_imports)]
use crate::{ReadRequest, Request};

use crate::{
    service::{
        non_finalized_state::NON_FINALIZED_IN_MEMORY_BODY_DEPTH,
        read::{AddressUtxos, ChainTipInfo, PqKeyUtxos, RecoveryTreeState},
    },
    ContextuallyVerifiedBlock, NonFinalizedState, TransactionLocation, WatchReceiver,
};

#[cfg(test)]
mod tests;

/// State's decision for a prepared mined block's optimistic relay.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PreparedMinedRelayEligibility {
    /// The block proves expected work and extends the selected tip.
    Authorized,
    /// The block proves expected work but does not extend the selected tip.
    CommitFirst,
    /// State cannot prove expected work from the available context.
    Unavailable,
}

/// Whether a block's header commits to the authorizing data in its body.
///
/// From NU5, the block hash commits to authorizing data only through `hashBlockCommitments`
/// (ZIP 244), so a body can match its header's transaction IDs and still carry different
/// signatures, proofs, or scripts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AuthDataCommitment {
    /// The header commits to the body's authorizing data. Before NU5, transaction IDs do.
    Bound,
    /// The body's authorizing data does not match the header's commitment.
    Mismatch(block::CommitmentError),
    /// The parent's history tree is not available, so the binding is unknown.
    Unavailable,
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// A response to a [`StateService`](crate::service::StateService) [`Request`].
pub enum Response {
    /// Response to [`Request::ApplyHeaderChainInsert`].
    HeaderChainInsertApplied(zakura_header_chain::ApplyResult),

    /// Result of persisting one retryable header-chain body-availability result.
    HeaderChainBodyUnavailableRecorded(zakura_header_chain::ApplyResult),

    /// Result of persisting one deterministic header-chain body rejection.
    HeaderChainBodyInvalidRecorded(zakura_header_chain::ApplyResult),

    /// Result of restarting one persistent body-unavailability episode.
    HeaderChainBodyAvailabilityRestarted(zakura_header_chain::ApplyResult),

    /// Result of an authenticated operator body-availability retry.
    HeaderChainBodyAvailabilityRetried(zakura_header_chain::ApplyResult),

    /// Response to [`Request::CommitSemanticallyVerifiedBlock`] and [`Request::CommitCheckpointVerifiedBlock`]
    /// indicating that a block was successfully committed to the state.
    Committed(block::Hash),

    /// Response to [`Request::CheckCheckpointHandoff`] after checking the durable-state
    /// handoff conditions. Any released semantic blocks can still be awaiting commit.
    CheckpointHandoffChecked,

    /// Response to [`Request::InvalidateBlock`] indicating that a block was found and
    /// invalidated in the state.
    Invalidated(block::Hash),

    /// Response to [`Request::ReconsiderBlock`] indicating that a previously invalidated
    /// block was reconsidered and re-committed to the non-finalized state. Contains a list
    /// of block hashes that were reconsidered in the state and successfully re-committed.
    Reconsidered(Vec<block::Hash>),

    /// Response to [`Request::PreciousBlock`] indicating that the state contains the block
    /// and applied the preference where it could.
    Precious,

    /// Response to [`Request::Tip`] with the current best chain tip.
    //
    // TODO: remove this request, and replace it with a call to
    //       `LatestChainTip::best_tip_height_and_hash()`
    Tip(Option<(block::Height, block::Hash)>),

    /// Response to [`Request::BlockLocator`] with a block locator object.
    BlockLocator(Vec<block::Hash>),

    /// Response to [`Request::UnspentBestChainUtxo`] with the UTXO
    UnspentBestChainUtxo(Option<transparent::Utxo>),

    /// Response to [`Request::CheckParentInputs`].
    ParentInputs(ParentInputs),

    /// Response to [`Request::Block`] with the specified block.
    Block(Option<BlockHandle>),

    /// Response to [`Request::AwaitBlockInfo`] and [`Request::BlockInfo`] with the
    /// specified block's chain value pools.
    BlockInfo(Option<BlockInfo>),

    /// The response to a `BlockHeader` request.
    BlockHeader {
        /// The header of the requested block
        header: HeaderHandle,
        /// The hash of the requested block
        hash: block::Hash,
        /// The height of the requested block
        height: block::Height,
        /// The hash of the next block after the requested block
        next_block_hash: Option<block::Hash>,
    },

    /// The response to a `AwaitUtxo` request, from any non-finalized chains, finalized chain,
    /// pending unverified blocks, or blocks received after the request was sent.
    Utxo(transparent::Utxo),

    /// The response to a `FindBlockHashes` request.
    BlockHashes(Vec<block::Hash>),

    /// The response to a `FindBlockHeaders` request.
    BlockHeaders(Vec<zakura_node_services::block_memory::HeaderHandle>),

    /// Response to [`Request::CheckBestChainTipNullifiersAndAnchors`].
    ///
    /// Does not check transparent UTXO inputs
    ValidBestChainTipNullifiersAndAnchors,

    /// Response to [`Request::CheckBestChainTipNullifiersAndAnchors`] for an unpinned
    /// Sapling withdrawal. The anchor and nullifiers passed. The transaction worker
    /// must verify the proof against this root from the same best-chain snapshot.
    SaplingWithdrawalRoot([u8; 32]),

    /// Response to [`Request::CheckPreparedMinedRelayEligibility`].
    PreparedMinedRelayEligibility(PreparedMinedRelayEligibility),

    /// Response to [`Request::CheckAuthDataCommitment`].
    AuthDataCommitment(AuthDataCommitment),

    /// Response to [`Request::BestChainNextMedianTimePast`].
    /// Contains the median-time-past for the *next* block on the best chain.
    BestChainNextMedianTimePast(DateTime32),

    /// Response to [`Request::BestChainBlockHash`] with the specified block hash.
    BlockHash(Option<block::Hash>),

    /// Response to [`Request::KnownBlock`].
    KnownBlock(Option<KnownBlock>),

    /// Response to [`Request::CheckBlockProposalValidity`]
    ValidBlockProposal,
}

/// The result of checking a candidate block's external inputs against its parent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ParentInputs {
    /// Every input is unspent at the parent, with the outputs that fit the retention budget.
    ///
    /// The block verifier hands these outputs to its transaction checks and then to contextual
    /// validation in [`SemanticallyVerifiedBlock::parent_utxos`](crate::SemanticallyVerifiedBlock::parent_utxos),
    /// so they are read once per block when retained. An absent entry must be looked up again,
    /// not treated as missing. The map holds each retained output once until the block is
    /// contextually validated, in addition to the copies the transaction checks make of the
    /// outputs they spend. Its locking scripts are capped per check, see
    /// `MAX_KEPT_PARENT_INPUT_BYTES` in `service::read::block`.
    Unspent(Arc<ParentUtxos>),
    /// The parent is committed, and this input is not unspent in the parent's chain.
    Missing(transparent::OutPoint),
    /// The parent is neither in a non-finalized chain nor the finalized tip,
    /// so no chain can accept the candidate now.
    ParentUnavailable,
    /// The state could not decide, for example because the parent context changed during the read.
    Inconclusive,
}

/// Outputs that the state found unspent in the chain ending at a block's parent.
///
/// Only the state creates these, when it answers [`Request::CheckParentInputs`], so contextual
/// validation can use them without looking the outputs up again. The parent's hash fixes its
/// chain, so the outputs stay unspent at that parent however the chain's finalized and
/// non-finalized parts change later.
///
/// The map can omit spent outputs whose locking scripts did not fit the retention budget. An
/// omitted output must be looked up again, not treated as missing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParentUtxos {
    /// The block whose chain these outputs are unspent in.
    ///
    /// The default value has an all-zero hash and no outputs, so it never answers a lookup.
    parent: block::Hash,
    /// The retained outputs, with the index of the transaction that created each one.
    ///
    /// A committed block that spends exactly these outputs keeps this map.
    utxos: Arc<HashMap<transparent::OutPoint, transparent::OrderedUtxo>>,
}

impl Default for ParentUtxos {
    fn default() -> Self {
        Self::new(block::Hash([0; 32]), HashMap::new())
    }
}

impl ParentUtxos {
    /// Creates the outputs that a parent input check found unspent at `parent`.
    ///
    /// The caller must have read every output in `utxos` as unspent in the chain ending at
    /// `parent`.
    pub(crate) fn new(
        parent: block::Hash,
        utxos: HashMap<transparent::OutPoint, transparent::OrderedUtxo>,
    ) -> Self {
        Self {
            parent,
            utxos: Arc::new(utxos),
        }
    }

    /// Creates outputs for a mocked parent input check.
    #[cfg(any(test, feature = "proptest-impl"))]
    pub fn new_for_test(
        parent: block::Hash,
        utxos: HashMap<transparent::OutPoint, transparent::OrderedUtxo>,
    ) -> Self {
        Self::new(parent, utxos)
    }

    /// Returns the block whose chain these outputs are unspent in.
    pub fn parent(&self) -> block::Hash {
        self.parent
    }

    /// Returns the output at `outpoint`, if it was retained.
    pub fn get(&self, outpoint: &transparent::OutPoint) -> Option<&transparent::Utxo> {
        self.get_ordered(outpoint)
            .map(|ordered_utxo| &ordered_utxo.utxo)
    }

    /// Returns the output at `outpoint` with the index of its transaction, if it was retained.
    pub(crate) fn get_ordered(
        &self,
        outpoint: &transparent::OutPoint,
    ) -> Option<&transparent::OrderedUtxo> {
        self.utxos.get(outpoint)
    }

    /// Returns every retained output, without copying them.
    pub(crate) fn shared(&self) -> &Arc<HashMap<transparent::OutPoint, transparent::OrderedUtxo>> {
        &self.utxos
    }

    /// Returns the number of retained outputs.
    pub fn len(&self) -> usize {
        self.utxos.len()
    }

    /// Returns `true` if no outputs were retained.
    pub fn is_empty(&self) -> bool {
        self.utxos.is_empty()
    }

    /// Combines multiple [`ParentUtxos`] maps that the state verified unspent at the
    /// exact same `parent` hash. Returns `None` if `parts` is empty or any map names a
    /// different parent.
    pub fn merge_same_parent(parent: block::Hash, parts: &[Arc<Self>]) -> Option<Arc<Self>> {
        if parts.is_empty() || parts.iter().any(|p| p.parent != parent) {
            return None;
        }
        let cap: usize = parts.iter().map(|p| p.utxos.len()).sum();
        let mut merged = HashMap::with_capacity(cap);
        for part in parts {
            for (&outpoint, ordered) in part.utxos.iter() {
                merged.insert(outpoint, ordered.clone());
            }
        }
        Some(Arc::new(Self::new(parent, merged)))
    }
}

/// Incremental builder that combines multiple [`ParentUtxos`] maps verified by `zakura-state`
/// against the exact same `parent` hash, avoiding a final-stripe merge spike.
#[derive(Debug)]
pub struct ParentUtxosMerger {
    parent: block::Hash,
    utxos: HashMap<transparent::OutPoint, transparent::OrderedUtxo>,
}

impl ParentUtxosMerger {
    /// Starts an empty merger bound strictly to `parent`.
    pub fn new(parent: block::Hash, capacity: usize) -> Self {
        Self {
            parent,
            utxos: HashMap::with_capacity(capacity),
        }
    }

    /// Absorbs every UTXO from a state-verified `part` if its parent matches `self.parent`.
    pub fn extend_same_parent(&mut self, part: &ParentUtxos) -> bool {
        if part.parent != self.parent {
            return false;
        }
        for (&outpoint, ordered) in part.utxos.iter() {
            self.utxos.insert(outpoint, ordered.clone());
        }
        true
    }

    /// Consumes the merger into a shared [`ParentUtxos`], or `None` if empty.
    pub fn finish(self) -> Option<Arc<ParentUtxos>> {
        (!self.utxos.is_empty()).then(|| Arc::new(ParentUtxos::new(self.parent, self.utxos)))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// An enum of block stores in the state where a block hash could be found.
pub enum KnownBlock {
    /// Block is in the finalized portion of the best chain.
    Finalized,

    /// Block is in the best chain.
    BestChain,

    /// Block is in a side chain.
    SideChain,

    /// Block is in a block write channel
    WriteChannel,

    /// Block is queued to be validated and committed, or rejected and dropped.
    Queue,
}

impl std::fmt::Display for KnownBlock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            KnownBlock::Finalized => write!(f, "finalized state"),
            KnownBlock::BestChain => write!(f, "best chain"),
            KnownBlock::SideChain => write!(f, "side chain"),
            KnownBlock::WriteChannel => write!(f, "block write channel"),
            KnownBlock::Queue => write!(f, "validation/commit queue"),
        }
    }
}

/// Information about a transaction in any chain.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AnyTx {
    /// A transaction in the best chain.
    Mined(MinedTx),
    /// A transaction in a side chain, and the hash of the block it is in.
    Side((TransactionHandle, block::Hash)),
}

impl From<AnyTx> for TransactionHandle {
    fn from(any_tx: AnyTx) -> Self {
        match any_tx {
            AnyTx::Mined(mined_tx) => mined_tx.tx,
            AnyTx::Side((tx, _)) => tx,
        }
    }
}

/// Information about a transaction in the best chain
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MinedTx {
    /// The transaction.
    pub tx: TransactionHandle,

    /// The transaction height.
    pub height: block::Height,

    /// The number of confirmations for this transaction
    /// (1 + depth of block the transaction was found in)
    pub confirmations: u32,

    /// The time of the block where the transaction was mined.
    pub block_time: DateTime<Utc>,
}

impl MinedTx {
    /// Creates a new [`MinedTx`]
    pub fn new(
        tx: TransactionHandle,
        height: block::Height,
        confirmations: u32,
        block_time: DateTime<Utc>,
    ) -> Self {
        Self {
            tx,
            height,
            confirmations,
            block_time,
        }
    }
}

/// How many non-finalized blocks to buffer in [`NonFinalizedBlocksListener`]
/// before blocking sends.
///
/// The chains share the bodies of this many of their newest blocks. The buffer
/// has its own copy of an older body, which was read from disk, so a larger
/// buffer could hold most of a full non-finalized state in memory.
///
/// # Correctness
///
/// If the buffer fills, sends apply backpressure (the sender awaits a free
/// slot) rather than dropping blocks, so the listener still receives every
/// block once the consumer catches up.
// This small constant fits in `usize` on every supported platform.
const NON_FINALIZED_STATE_CHANGE_BUFFER_SIZE: usize = NON_FINALIZED_IN_MEMORY_BODY_DEPTH as usize;

/// A listener for changes in the non-finalized state.
#[derive(Clone, Debug)]
pub struct NonFinalizedBlocksListener(pub Arc<tokio::sync::mpsc::Receiver<NonFinalizedBlock>>);

/// A validated block with its primary verifier's optional receipt order.
#[derive(Clone, Debug)]
pub struct NonFinalizedBlock {
    /// Block hash.
    pub hash: block::Hash,
    /// Complete block.
    pub block: BlockHandle,
    /// Process-local order, absent for restored blocks or older primaries.
    pub receipt_order: Option<u64>,
}

impl NonFinalizedBlocksListener {
    /// Sends the blocks in `non_finalized_state` that satisfy `take_cond` to
    /// `sender`, in ascending height order.
    ///
    /// Walks each chain from its tip downwards, taking blocks while `take_cond`
    /// holds and stopping at the first block that fails it, so it sends the
    /// blocks a listener hasn't been sent yet by stopping at the first block it
    /// already has.
    ///
    /// Returns an error if the receiver has been dropped.
    async fn take_and_send_blocks<'a>(
        sender: &tokio::sync::mpsc::Sender<NonFinalizedBlock>,
        non_finalized_state: &'a NonFinalizedState,
        take_cond: impl Fn(&&ContextuallyVerifiedBlock) -> bool + Copy + 'a,
    ) -> Result<(), tokio::sync::mpsc::error::SendError<NonFinalizedBlock>> {
        let new_blocks = non_finalized_state.chain_iter().flat_map(move |chain| {
            // Take blocks from the chain in reverse height order until we
            // reach a block the listener already has, then restore
            // ascending height order.
            let mut blocks: Vec<_> = chain
                .blocks
                .values()
                .rev()
                .map(Arc::as_ref)
                .take_while(take_cond)
                .collect();
            blocks.reverse();
            blocks
        });

        for cv_block in new_blocks {
            // Reading a spilled body blocks the thread.
            let body = cv_block.body_cell();
            let block = tokio::task::spawn_blocking(move || body.load_block())
                .wait_for_panics()
                .await;
            sender
                .send(NonFinalizedBlock {
                    hash: cv_block.hash,
                    block,
                    receipt_order: cv_block.receipt_order,
                })
                .await?;
        }

        Ok(())
    }

    /// Spawns a task to listen for changes in the non-finalized state and sends
    /// any blocks that the caller has not already received.
    ///
    /// `known_chain_tips` holds the hashes of chain tips the caller already has.
    /// On the first send only, each non-finalized chain is walked from its tip
    /// downwards and blocks are sent until a hash in this set is reached, so any
    /// block at or below a known tip on the same chain is skipped. If it is
    /// empty, every block currently in the non-finalized state is sent. After
    /// the first send, those blocks are already tracked as sent, so later sends
    /// only forward blocks that weren't in the previously seen non-finalized
    /// state.
    ///
    /// Returns a new [`NonFinalizedBlocksListener`] for the caller to receive
    /// new blocks in the non-finalized state.
    pub fn spawn(
        mut non_finalized_state_receiver: WatchReceiver<NonFinalizedState>,
        known_chain_tips: HashSet<block::Hash>,
    ) -> Self {
        let (sender, receiver) = tokio::sync::mpsc::channel(NON_FINALIZED_STATE_CHANGE_BUFFER_SIZE);

        tokio::spawn(async move {
            // `prev_non_finalized_state` starts as the current non-finalized
            // state. The first send below skips blocks at or below the caller's
            // known chain tips; afterwards those blocks are already in
            // `prev_non_finalized_state`, so later sends only need to check it.
            let mut prev_non_finalized_state = non_finalized_state_receiver.cloned_watch_data();

            // Send the blocks the caller is missing relative to its known chain
            // tips. This checks `known_chain_tips` once; from here on those
            // blocks are covered by the state check.
            if Self::take_and_send_blocks(&sender, &prev_non_finalized_state, |b| {
                !known_chain_tips.contains(&b.hash)
            })
            .await
            .is_err()
            {
                tracing::debug!("non-finalized blocks receiver closed, ending task");
                return;
            }

            // # Correctness
            //
            // This loop should check that the non-finalized state receiver has
            // changed sooner than the non-finalized state could possibly have
            // changed to avoid missing updates, so the logic here should be
            // quicker than the contextual verification logic that precedes
            // commits to the non-finalized state.
            //
            // See the `NON_FINALIZED_STATE_CHANGE_BUFFER_SIZE` documentation
            // for more details.
            loop {
                let non_finalized_state = non_finalized_state_receiver.cloned_watch_data();

                // Send blocks that weren't in the last seen copy of the
                // non-finalized state. The caller's known tips are already
                // covered by `prev_non_finalized_state`.
                if Self::take_and_send_blocks(&sender, &non_finalized_state, |b| {
                    !prev_non_finalized_state.any_chain_contains(&b.hash)
                })
                .await
                .is_err()
                {
                    tracing::debug!("non-finalized blocks receiver closed, ending task");
                    return;
                }

                prev_non_finalized_state = non_finalized_state;

                // Wait for the next update to the non-finalized state.
                if let Err(error) = non_finalized_state_receiver.changed().await {
                    warn!(
                        ?error,
                        "non-finalized state receiver closed, is Zakura shutting down?"
                    );
                    break;
                }
            }
        });

        Self(Arc::new(receiver))
    }

    /// Consumes `self`, unwrapping the inner [`Arc`] and returning the non-finalized state change channel receiver.
    ///
    /// # Panics
    ///
    /// If the `Arc` has more than one strong reference, this will panic.
    pub fn unwrap(self) -> tokio::sync::mpsc::Receiver<NonFinalizedBlock> {
        Arc::try_unwrap(self.0).unwrap()
    }
}

impl PartialEq for NonFinalizedBlocksListener {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for NonFinalizedBlocksListener {}

/// Selected-chain body anchor and missing-body metadata for one block-sync query.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BlockSyncBodyMetadata {
    /// Highest full-state block shared with the selected header chain.
    pub anchor: zakura_header_chain::Frontier,
    /// Selected-header bodies that block sync must download after `anchor`.
    pub blocks: Vec<(block::Height, block::Hash, Option<u32>)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// A response to a read-only
/// [`ReadStateService`](crate::service::ReadStateService)'s [`ReadRequest`].
pub enum ReadResponse {
    /// Response to [`ReadRequest::UsageInfo`] with a recent disk space usage estimate.
    UsageInfo(u64),

    /// Response to [`ReadRequest::PruningInfo`] with this node's pruning status.
    PruningInfo {
        /// Whether this node's block data is subject to pruning, because pruned
        /// storage mode is configured or historical data has already been
        /// pruned.
        pruned: bool,

        /// The lowest height at and above which every block body is retained,
        /// or `None` when this node does not prune.
        ///
        /// This is [`Height::MIN`](block::Height::MIN) while a pruning node has
        /// not deleted anything yet. The genesis block is never pruned, so its
        /// body is available even when this is a higher height.
        prune_height: Option<block::Height>,
    },

    /// Response to [`ReadRequest::BlockRoots`] with the per-block commitment roots
    /// this node holds for the requested range, in ascending height order.
    BlockRoots(Vec<zakura_chain::parallel::commitment_aux::BlockCommitmentRoots>),

    /// Response to [`ReadRequest::BlockSizesByHash`]: committed serialized sizes parallel to
    /// the requested hashes, `None` for hashes that are not committed.
    BlockSizesByHash(Vec<Option<u32>>),

    /// Response to [`ReadRequest::Tip`] with the current best chain tip.
    Tip(Option<(block::Height, block::Hash)>),

    /// Response to [`ReadRequest::FinalizedTip`] with the durable finalized chain tip.
    FinalizedTip(Option<(block::Height, block::Hash)>),

    /// Response to [`ReadRequest::TipPoolValues`] with
    /// the current best chain tip and its [`ValueBalance`].
    TipPoolValues {
        /// The current best chain tip height.
        tip_height: block::Height,
        /// The current best chain tip hash.
        tip_hash: block::Hash,
        /// The value pool balance at the current best chain tip.
        value_balance: ValueBalance<NonNegative>,
    },

    /// Response to [`ReadRequest::BlockInfo`] with
    /// the block info after the specified block.
    BlockInfo(Option<BlockInfo>),

    /// Response to [`ReadRequest::Depth`] with the depth of the specified block.
    Depth(Option<u32>),

    /// Response to [`ReadRequest::Block`] with the specified block.
    Block(Option<BlockHandle>),

    /// Response to [`ReadRequest::BlockAndSize`] with the specified block and
    /// serialized size.
    BlockAndSize(Option<(BlockHandle, usize)>),

    /// Response to [`ReadRequest::RawBlock`] with the specified block's
    /// Zcash consensus serialization.
    RawBlock(Option<OwnedRawBlock>),

    /// The response to a `BlockHeader` request.
    BlockHeader {
        /// The header of the requested block
        header: HeaderHandle,
        /// The hash of the requested block
        hash: block::Hash,
        /// The height of the requested block
        height: block::Height,
        /// The hash of the next block after the requested block
        next_block_hash: Option<block::Hash>,
    },

    /// Response to [`ReadRequest::Transaction`] with the specified transaction.
    Transaction(Option<MinedTx>),

    /// Response to [`ReadRequest::AnyChainTransaction`] with the specified
    /// transaction and its Zcash consensus serialization.
    AnyChainTransaction(Option<(AnyTx, OwnedRawTransaction)>),

    /// Response to [`ReadRequest::AnyChainRawTransaction`] with the specified
    /// transaction's Zcash consensus serialization.
    RawTransaction(Option<OwnedRawTransaction>),

    /// Response to [`ReadRequest::TransactionIdsForBlock`],
    /// with an list of transaction hashes in block order,
    /// or `None` if the block was not found.
    TransactionIdsForBlock(Option<Arc<[transaction::Hash]>>),

    /// Response to [`ReadRequest::AnyChainTransactionIdsForBlock`], with an list of
    /// transaction hashes in block order and a flag indicating if the block is
    /// in the best chain, or `None` if the block was not found.
    AnyChainTransactionIdsForBlock(Option<(Arc<[transaction::Hash]>, bool)>),

    /// Response to [`ReadRequest::MinedTransactionIds`], with the requested
    /// transaction IDs that are mined in the best chain.
    MinedTransactionIds(HashSet<transaction::Hash>),

    /// Response to [`ReadRequest::SpendingTransactionId`],
    /// with an list of transaction hashes in block order,
    /// or `None` if the block was not found.
    #[cfg(feature = "indexer")]
    TransactionId(Option<transaction::Hash>),

    /// Response to [`ReadRequest::BlockLocator`] with a block locator object.
    BlockLocator(Vec<block::Hash>),

    /// The response to a `FindBlockHashes` request.
    BlockHashes(Vec<block::Hash>),

    /// The response to a `FindBlockHeaders` request.
    BlockHeaders(Vec<zakura_node_services::block_memory::HeaderHandle>),

    /// Response to [`ReadRequest::HeaderChainSnapshot`], absent before semantic handoff.
    HeaderChainSnapshot(Option<zakura_header_chain::EngineSnapshot>),

    /// Response to [`ReadRequest::HeaderLocator`], absent before semantic handoff.
    HeaderLocator(Option<zakura_header_chain::HeaderLocator>),

    /// Response to [`ReadRequest::HeaderValidationLease`].
    /// State returns `None` before attachment or after it stops retaining the requested parent.
    HeaderValidationLease(Option<zakura_header_chain::ValidationLease>),

    /// State returns the retained frontier and authenticated preparation rules for a known header.
    RetainedHeaderFrontier(
        Option<(
            zakura_header_chain::Frontier,
            zakura_header_chain::HeaderRules,
        )>,
    ),

    /// Response to [`ReadRequest::VctRepairContext`].
    /// State returns `None` when the owner is stale.
    VctRepairContext(Option<zakura_header_chain::VctRepairContext>),

    /// Response to [`ReadRequest::AcquireRetainedHeaderPath`].
    RetainedHeaderPathLease(crate::RetainedPathLeaseOutcome),

    /// Response to [`ReadRequest::ReadRetainedHeaderPath`].
    RetainedHeaderPathPage(crate::RetainedPathReadOutcome),

    /// Response to [`ReadRequest::ReleaseRetainedHeaderPath`].
    RetainedHeaderPathReleased(bool),

    /// Response to [`ReadRequest::SelectedChainMembership`].
    SelectedChainMembership(zakura_node_services::header_chain::SelectedChainMembership),

    /// Response to [`ReadRequest::BestHeaderTip`].
    BestHeaderTip(Option<(block::Height, block::Hash)>),

    /// Response to [`ReadRequest::MissingBlockBodyMetadata`].
    MissingBlockBodyMetadata(BlockSyncBodyMetadata),

    /// Response to [`ReadRequest::BlocksByHeightRange`].
    Blocks(Vec<(block::Height, BlockHandle, usize)>),

    /// Response to [`ReadRequest::RawBlocksByHeightRange`], with each block's
    /// raw Zcash consensus serialization.
    #[cfg(feature = "indexer")]
    RawBlocks(
        Vec<(
            block::Height,
            zakura_node_services::block_memory::OwnedRawBlock,
        )>,
    ),

    /// The response to a `UnspentBestChainUtxo` request, from verified blocks in the
    /// _best_ non-finalized chain, or the finalized chain.
    UnspentBestChainUtxo(Option<transparent::Utxo>),

    /// Response to [`ReadRequest::CheckParentInputs`].
    ParentInputs(ParentInputs),

    /// The response to an `AnyChainUtxo` request, from verified blocks in
    /// _any_ non-finalized chain, or the finalized chain.
    ///
    /// This response is purely informational, there is no guarantee that
    /// the UTXO remains unspent in the best chain.
    AnyChainUtxo(Option<transparent::Utxo>),

    /// Response to [`ReadRequest::SaplingTree`] with the specified Sapling note commitment tree.
    SaplingTree(Option<Arc<sapling::tree::NoteCommitmentTree>>),

    /// Response to [`ReadRequest::OrchardTree`] with the specified Orchard note commitment tree.
    OrchardTree(Option<Arc<orchard::tree::NoteCommitmentTree>>),

    /// Response to [`ReadRequest::IronwoodTree`] with the specified Ironwood note commitment tree.
    IronwoodTree(Option<Arc<ironwood::tree::NoteCommitmentTree>>),

    /// Response to [`ReadRequest::RecoveryTreeState`] with the recovery trees at the end of the
    /// specified block.
    RecoveryTreeState(Option<RecoveryTreeState>),

    /// Response to [`ReadRequest::SaplingSubtrees`] with the specified Sapling note commitment
    /// subtrees.
    SaplingSubtrees(
        BTreeMap<NoteCommitmentSubtreeIndex, NoteCommitmentSubtreeData<sapling_crypto::Node>>,
    ),

    /// Response to [`ReadRequest::OrchardSubtrees`] with the specified Orchard note commitment
    /// subtrees.
    OrchardSubtrees(
        BTreeMap<NoteCommitmentSubtreeIndex, NoteCommitmentSubtreeData<orchard::tree::Node>>,
    ),

    /// Response to [`ReadRequest::IronwoodSubtrees`] with the specified
    /// Ironwood note commitment subtrees.
    IronwoodSubtrees(
        BTreeMap<NoteCommitmentSubtreeIndex, NoteCommitmentSubtreeData<ironwood::tree::Node>>,
    ),

    /// Response to [`ReadRequest::AddressBalance`] with the total balance of the addresses,
    /// and the total received funds, including change.
    AddressBalance {
        /// The total balance of the addresses.
        balance: Amount<NonNegative>,
        /// The total received funds in zatoshis, including change.
        received: u64,
    },

    /// Response to [`ReadRequest::TransactionIdsByAddresses`]
    /// with the obtained transaction ids, in the order they appear in blocks.
    AddressesTransactionIds(BTreeMap<TransactionLocation, transaction::Hash>),

    /// Response to [`ReadRequest::UtxosByAddresses`] with found utxos and transaction data.
    AddressUtxos(AddressUtxos),

    /// Response to [`ReadRequest::UtxosByPqKeys`] with the unspent PQ coins and the IDs of
    /// their transactions.
    PqKeyUtxos(PqKeyUtxos),

    /// Response to [`ReadRequest::PqKeyBalance`] with the total balance of the PQ keys, and
    /// the total received funds, including change.
    PqKeyBalance {
        /// The total balance of the PQ keys.
        balance: Amount<NonNegative>,
        /// The total received funds in zatoshis, including change.
        received: u64,
    },

    /// Response to [`ReadRequest::TransactionIdsByPqKeys`] with the transaction IDs, in the
    /// order they appear in blocks.
    PqKeysTransactionIds(BTreeMap<TransactionLocation, transaction::Hash>),

    /// Response to [`ReadRequest::CheckBestChainTipNullifiersAndAnchors`].
    ///
    /// Does not check transparent UTXO inputs
    ValidBestChainTipNullifiersAndAnchors,

    /// Response to [`ReadRequest::CheckBestChainTipNullifiersAndAnchors`] for an unpinned
    /// Sapling withdrawal. The anchor and nullifiers passed. The transaction worker
    /// must verify the proof against this root from the same best-chain snapshot.
    SaplingWithdrawalRoot([u8; 32]),

    /// Response to [`ReadRequest::CheckRecoverySpend`].
    ValidRecoverySpend,

    /// Response to [`ReadRequest::CheckPreparedMinedRelayEligibility`].
    PreparedMinedRelayEligibility(PreparedMinedRelayEligibility),

    /// Response to [`ReadRequest::CheckAuthDataCommitment`].
    AuthDataCommitment(AuthDataCommitment),

    /// Response to [`ReadRequest::BestChainNextMedianTimePast`].
    /// Contains the median-time-past for the *next* block on the best chain.
    BestChainNextMedianTimePast(DateTime32),

    /// Response to [`ReadRequest::BestChainBlockHash`] with the specified block hash.
    BlockHash(Option<block::Hash>),

    /// Response to [`ReadRequest::ChainInfo`] with the state
    /// information needed by the `getblocktemplate` RPC method.
    ChainInfo(GetBlockTemplateChainInfo),

    /// Response to [`ReadRequest::SolutionRate`]
    SolutionRate(Option<U256>),

    /// Response to [`ReadRequest::CheckBlockProposalValidity`]
    ValidBlockProposal,

    /// Response to [`ReadRequest::TipBlockSize`]
    TipBlockSize(Option<usize>),

    /// Response to [`ReadRequest::ChainTips`] with the tip of every chain this node
    /// currently tracks, in descending height order.
    ChainTips(Vec<ChainTipInfo>),

    /// Response to [`ReadRequest::NonFinalizedBlocksListener`]
    NonFinalizedBlocksListener(NonFinalizedBlocksListener),

    /// Response to [`ReadRequest::IsTransparentOutputSpent`]
    IsTransparentOutputSpent(bool),
}

/// A structure with the information needed from the state to build a `getblocktemplate` RPC response.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GetBlockTemplateChainInfo {
    // Data fetched directly from the state tip.
    //
    /// The current state tip height.
    /// The block template for the candidate block has this hash as the previous block hash.
    pub tip_hash: block::Hash,

    /// The current state tip height.
    /// The block template for the candidate block is the next block after this block.
    /// Depends on the `tip_hash`.
    pub tip_height: block::Height,

    /// The FlyClient chain history root as of the end of the chain tip block.
    /// Depends on the `tip_hash`.
    pub chain_history_root: Option<ChainHistoryMmrRootHash>,

    // Data derived from the state tip and recent blocks, and the current local clock.
    //
    /// The expected difficulty of the candidate block.
    /// Depends on the `tip_hash`, and the local clock on testnet.
    pub expected_difficulty: CompactDifficulty,

    /// The current system time, adjusted to fit within `min_time` and `max_time`.
    /// Always depends on the local clock and the `tip_hash`.
    pub cur_time: DateTime32,

    /// The mininimum time the miner can use in this block.
    /// Depends on the `tip_hash`, and the local clock on testnet.
    pub min_time: DateTime32,

    /// The maximum time the miner can use in this block.
    /// Depends on the `tip_hash`, and the local clock on testnet.
    pub max_time: DateTime32,

    /// The chain value pools as of the end of the chain tip block.
    ///
    /// The candidate block's ZIP 234 subsidy is derived from the money reserve after its
    /// parent, which is this tip. Depends on the `tip_hash`.
    pub value_pools: ValueBalance<NonNegative>,
}

/// Conversion from read-only [`ReadResponse`]s to read-write [`Response`]s.
///
/// Used to return read requests concurrently from the [`StateService`](crate::service::StateService).
impl TryFrom<ReadResponse> for Response {
    type Error = &'static str;

    fn try_from(response: ReadResponse) -> Result<Response, Self::Error> {
        match response {
            ReadResponse::Tip(height_and_hash) => Ok(Response::Tip(height_and_hash)),
            ReadResponse::FinalizedTip(_) => {
                Err("there is no corresponding Response for this ReadResponse")
            }
            ReadResponse::BestChainNextMedianTimePast(median_time_past) => Ok(Response::BestChainNextMedianTimePast(median_time_past)),
            ReadResponse::BlockHash(hash) => Ok(Response::BlockHash(hash)),

            ReadResponse::Block(block) => Ok(Response::Block(block)),
            ReadResponse::BlockAndSize(_) => {
                Err("there is no corresponding Response for this ReadResponse")
            }
            ReadResponse::BlockHeader {
                header,
                hash,
                height,
                next_block_hash
            } => Ok(Response::BlockHeader {
                header,
                hash,
                height,
                next_block_hash
            }),
            ReadResponse::AnyChainTransaction(_) => {
                Err("there is no corresponding Response for this ReadResponse")
            }
            ReadResponse::UnspentBestChainUtxo(utxo) => Ok(Response::UnspentBestChainUtxo(utxo)),
            ReadResponse::ParentInputs(inputs) => Ok(Response::ParentInputs(inputs)),


            ReadResponse::AnyChainUtxo(_) => Err("ReadService does not track pending UTXOs. \
                                                  Manually unwrap the response, and handle pending UTXOs."),

            ReadResponse::BlockLocator(hashes) => Ok(Response::BlockLocator(hashes)),
            ReadResponse::BlockHashes(hashes) => Ok(Response::BlockHashes(hashes)),
            ReadResponse::BlockHeaders(headers) => Ok(Response::BlockHeaders(headers)),

            ReadResponse::ValidBestChainTipNullifiersAndAnchors => Ok(Response::ValidBestChainTipNullifiersAndAnchors),
            ReadResponse::SaplingWithdrawalRoot(root) => Ok(Response::SaplingWithdrawalRoot(root)),
            ReadResponse::PreparedMinedRelayEligibility(eligibility) => {
                Ok(Response::PreparedMinedRelayEligibility(eligibility))
            }
            ReadResponse::AuthDataCommitment(commitment) => {
                Ok(Response::AuthDataCommitment(commitment))
            }

            ReadResponse::BlockInfo(block_info) => Ok(Response::BlockInfo(block_info)),

            ReadResponse::Depth(_)
            | ReadResponse::Transaction(_)
            | ReadResponse::RawBlock(_)
            | ReadResponse::RawTransaction(_)
            | ReadResponse::UsageInfo(_)
            | ReadResponse::PruningInfo { .. }
            | ReadResponse::BlockRoots(_)
            | ReadResponse::BlockSizesByHash(_)
            | ReadResponse::TipPoolValues { .. }
            | ReadResponse::TransactionIdsForBlock(_)
            | ReadResponse::AnyChainTransactionIdsForBlock(_)
            | ReadResponse::MinedTransactionIds(_)
            | ReadResponse::SaplingTree(_)
            | ReadResponse::OrchardTree(_)
            | ReadResponse::IronwoodTree(_)
            | ReadResponse::RecoveryTreeState(_)
            | ReadResponse::ValidRecoverySpend
            | ReadResponse::SaplingSubtrees(_)
            | ReadResponse::OrchardSubtrees(_)
            | ReadResponse::IronwoodSubtrees(_)
            | ReadResponse::AddressBalance { .. }
            | ReadResponse::AddressesTransactionIds(_)
            | ReadResponse::AddressUtxos(_)
            | ReadResponse::PqKeyUtxos(_)
            | ReadResponse::PqKeyBalance { .. }
            | ReadResponse::PqKeysTransactionIds(_)
            | ReadResponse::ChainInfo(_)
            | ReadResponse::HeaderChainSnapshot(_)
            | ReadResponse::HeaderLocator(_)
            | ReadResponse::HeaderValidationLease(_)
            | ReadResponse::RetainedHeaderFrontier(_)
            | ReadResponse::VctRepairContext(_)
            | ReadResponse::RetainedHeaderPathLease(_)
            | ReadResponse::RetainedHeaderPathPage(_)
            | ReadResponse::RetainedHeaderPathReleased(_)
            | ReadResponse::SelectedChainMembership(_)
            | ReadResponse::BestHeaderTip(_)
            | ReadResponse::MissingBlockBodyMetadata(_)
            | ReadResponse::Blocks(_)
            | ReadResponse::NonFinalizedBlocksListener(_)
            | ReadResponse::IsTransparentOutputSpent(_) => {
                Err("there is no corresponding Response for this ReadResponse")
            }

            #[cfg(feature = "indexer")]
            ReadResponse::TransactionId(_) | ReadResponse::RawBlocks(_) => {
                Err("there is no corresponding Response for this ReadResponse")
            }

            ReadResponse::ValidBlockProposal => Ok(Response::ValidBlockProposal),

            ReadResponse::SolutionRate(_)
            | ReadResponse::TipBlockSize(_)
            | ReadResponse::ChainTips(_) => {
                Err("there is no corresponding Response for this ReadResponse")
            }
        }
    }
}

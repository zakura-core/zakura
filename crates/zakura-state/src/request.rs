//! State [`tower::Service`] request types.

use std::{
    collections::{HashMap, HashSet},
    ops::{Add, Deref, RangeInclusive},
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Instant,
};

use tokio::sync::watch;
use zakura_node_services::block_memory::BlockHandle;

use tower::{BoxError, Service, ServiceExt};
use zakura_chain::{
    amount::{DeferredPoolBalanceChange, NegativeAllowed},
    block::{
        self,
        merkle::{AuthDataRoot, AUTH_DIGEST_PLACEHOLDER},
        Block, HeightDiff,
    },
    diagnostic::{
        task::{CheckForPanics, WaitForPanics},
        CodeTimer,
    },
    history_tree::HistoryTree,
    ironwood, orchard,
    parallel::tree::NoteCommitmentTrees,
    parameters::Network,
    sapling,
    serialization::SerializationError,
    sprout,
    subtree::{NoteCommitmentSubtree, NoteCommitmentSubtreeIndex},
    transaction::{self, UnminedTx},
    transparent,
    value_balance::{ValueBalance, ValueBalanceError},
};

/// Allow *only* these unused imports, so that rustdoc link resolution
/// will work with inline links.
#[allow(unused_imports)]
use crate::{
    constants::{MAX_FIND_BLOCK_HASHES_RESULTS, MAX_FIND_BLOCK_HEADERS_RESULTS},
    service::check::recovery::RecoverySpend,
    ReadResponse, Response,
};

/// Notifies a mined-block submitter when state admits and commits its block.
#[derive(Clone, Debug)]
pub struct BlockAdmission(watch::Sender<Admission>);

/// The admission decision state observers wait on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Admission {
    /// State has not decided yet.
    Pending {
        /// Whether consensus authorized optimistic relay for this candidate.
        relay: bool,
    },
    /// State admitted the block to the active non-finalized write queue.
    Admitted {
        /// Whether optimistic relay was still authorized at admission.
        relay: bool,
    },
    /// State committed the block; its committed announcement now owns relay.
    Committed,
    /// State rejected the block before admission.
    Rejected,
}

impl BlockAdmission {
    /// Creates a pending admission notification.
    pub fn pending() -> Self {
        Self(watch::Sender::new(Admission::Pending { relay: false }))
    }

    /// Authorizes optimistic relay if state later admits the prepared mined block.
    ///
    /// Consensus only calls this before the block reaches the write queue, so an admission that
    /// already reached a terminal state ignores it.
    #[doc(hidden)]
    pub fn authorize_optimistic_relay(&self) {
        self.0.send_if_modified(|admission| match admission {
            Admission::Pending { relay: false } => {
                *admission = Admission::Pending { relay: true };
                true
            }
            _ => false,
        });
    }

    /// Returns true when consensus authorized optimistic relay for this admission.
    pub fn optimistic_relay_authorized(&self) -> bool {
        matches!(
            *self.0.borrow(),
            Admission::Pending { relay: true } | Admission::Admitted { relay: true }
        )
    }

    /// Returns true once the writer commits this submission, independently of RPC progress.
    pub fn is_committed(&self) -> bool {
        matches!(*self.0.borrow(), Admission::Committed)
    }

    /// Waits until state commits this submission.
    ///
    /// A rejected submission never commits. Callers must also observe verification failure or
    /// use a timeout, as the early broadcast path does.
    pub async fn wait_for_commit(&self) {
        self.0
            .subscribe()
            .wait_for(|admission| matches!(admission, Admission::Committed))
            .await
            .expect("this admission keeps its sender alive");
    }

    /// Stops further early broadcasts before the writer publishes the committed announcement.
    pub(crate) fn commit(&self) {
        self.0.send_if_modified(|admission| {
            if matches!(admission, Admission::Admitted { .. }) {
                *admission = Admission::Committed;
                true
            } else {
                false
            }
        });
    }

    /// Publishes admission atomically with a nonblocking writer handoff.
    ///
    /// `send` must not await, inspect this admission, or invoke callbacks. Readers cannot see a
    /// pending admission after the writer receives the block; a failed send publishes rejection.
    pub(crate) fn admit_with<T, E>(
        &self,
        optimistic_relay_still_authorized: bool,
        send: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E> {
        let mut result = None;
        self.0.send_if_modified(|admission| {
            let sent = send();
            let changed = if let Admission::Pending { relay } = *admission {
                *admission = if sent.is_ok() {
                    Admission::Admitted {
                        relay: relay && optimistic_relay_still_authorized,
                    }
                } else {
                    Admission::Rejected
                };
                true
            } else {
                false
            };
            result = Some(sent);
            changed
        });
        result.expect("the watch modification always executes the handoff")
    }

    /// Marks the block as admitted to the active write queue.
    #[cfg(any(test, feature = "proptest-impl"))]
    pub(crate) fn admit(&self, optimistic_relay_still_authorized: bool) {
        let _: Result<(), std::convert::Infallible> =
            self.admit_with(optimistic_relay_still_authorized, || Ok(()));
    }

    /// Marks the block as rejected before admission.
    pub(crate) fn reject(&self) {
        self.0.send_if_modified(|admission| match *admission {
            Admission::Pending { .. } => {
                *admission = Admission::Rejected;
                true
            }
            _ => false,
        });
    }

    /// Waits until state admits or rejects the block.
    ///
    /// # Correctness
    ///
    /// This future never resolves when neither `admit` nor `reject` runs. The state rejects
    /// duplicates, queue replacements, and expired blocks, but a verifier error before the state
    /// receives the block leaves the admission pending. Callers must await this future under a
    /// cancellation path, such as a `select!` arm that also awaits verification.
    pub async fn wait(&self) -> bool {
        let mut receiver = self.0.subscribe();
        let admission = receiver
            .wait_for(|admission| !matches!(admission, Admission::Pending { .. }))
            .await
            .expect("the admission holds its own sender");

        matches!(
            *admission,
            Admission::Admitted { .. } | Admission::Committed
        )
    }

    /// Marks the block as admitted in cross-crate lifecycle tests.
    #[cfg(any(test, feature = "proptest-impl"))]
    #[doc(hidden)]
    pub fn admit_for_test(&self) {
        self.admit(true);
    }
}

impl PartialEq for BlockAdmission {
    fn eq(&self, other: &Self) -> bool {
        self.0.same_channel(&other.0)
    }
}

impl Eq for BlockAdmission {}
use crate::{error::LayeredStateError, CommitSemanticallyVerifiedError, ParentUtxos};

/// Identify a spend by a transparent outpoint or revealed nullifier.
///
/// This enum supports [`transparent::OutPoint`], [`sprout::Nullifier`],
/// [`sapling::Nullifier`], [`orchard::Nullifier`], and [`ironwood::Nullifier`] spends.
///
/// This enum implements `From` for [`transparent::OutPoint`], [`sprout::Nullifier`], and
/// [`sapling::Nullifier`].
///
/// Orchard and Ironwood nullifiers share the same concrete type, so callers must construct
/// [`Spend::Orchard`] or [`Spend::Ironwood`] explicitly.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[cfg(feature = "indexer")]
pub enum Spend {
    /// A spend identified by a [`transparent::OutPoint`].
    OutPoint(transparent::OutPoint),
    /// A spend identified by a [`sprout::Nullifier`].
    Sprout(sprout::Nullifier),
    /// A spend identified by a [`sapling::Nullifier`].
    Sapling(sapling::Nullifier),
    /// A spend identified by a [`orchard::Nullifier`].
    Orchard(orchard::Nullifier),
    /// A spend identified by an [`ironwood::Nullifier`].
    Ironwood(ironwood::Nullifier),
}

#[cfg(feature = "indexer")]
impl From<transparent::OutPoint> for Spend {
    fn from(outpoint: transparent::OutPoint) -> Self {
        Self::OutPoint(outpoint)
    }
}

#[cfg(feature = "indexer")]
impl From<sprout::Nullifier> for Spend {
    fn from(sprout_nullifier: sprout::Nullifier) -> Self {
        Self::Sprout(sprout_nullifier)
    }
}

#[cfg(feature = "indexer")]
impl From<sapling::Nullifier> for Spend {
    fn from(sapling_nullifier: sapling::Nullifier) -> Self {
        Self::Sapling(sapling_nullifier)
    }
}

/// Identify a block by hash or height.
///
/// This enum implements `From` for [`block::Hash`] and [`block::Height`],
/// so it can be created using `hash.into()` or `height.into()`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum HashOrHeight {
    /// A block identified by hash.
    Hash(block::Hash),
    /// A block identified by height.
    Height(block::Height),
}

impl HashOrHeight {
    /// Unwrap the inner height or attempt to retrieve the height for a given
    /// hash if one exists.
    pub fn height_or_else<F>(self, op: F) -> Option<block::Height>
    where
        F: FnOnce(block::Hash) -> Option<block::Height>,
    {
        match self {
            HashOrHeight::Hash(hash) => op(hash),
            HashOrHeight::Height(height) => Some(height),
        }
    }

    /// Unwrap the inner hash or attempt to retrieve the hash for a given
    /// height if one exists.
    ///
    /// # Consensus
    ///
    /// In the non-finalized state, a height can have multiple valid hashes.
    /// We typically use the hash that is currently on the best chain.
    pub fn hash_or_else<F>(self, op: F) -> Option<block::Hash>
    where
        F: FnOnce(block::Height) -> Option<block::Hash>,
    {
        match self {
            HashOrHeight::Hash(hash) => Some(hash),
            HashOrHeight::Height(height) => op(height),
        }
    }

    /// Returns the hash if this is a [`HashOrHeight::Hash`].
    pub fn hash(&self) -> Option<block::Hash> {
        if let HashOrHeight::Hash(hash) = self {
            Some(*hash)
        } else {
            None
        }
    }

    /// Returns the height if this is a [`HashOrHeight::Height`].
    pub fn height(&self) -> Option<block::Height> {
        if let HashOrHeight::Height(height) = self {
            Some(*height)
        } else {
            None
        }
    }

    /// Constructs a new [`HashOrHeight`] from a string containing a hash or a positive or negative
    /// height.
    ///
    /// When the provided `hash_or_height` contains a negative height, the `tip_height` parameter
    /// needs to be `Some` since height `-1` points to the tip.
    pub fn new(hash_or_height: &str, tip_height: Option<block::Height>) -> Result<Self, String> {
        hash_or_height
            .parse()
            .map(Self::Hash)
            .or_else(|_| hash_or_height.parse().map(Self::Height))
            .or_else(|_| {
                hash_or_height
                    .parse()
                    .map_err(|_| "could not parse negative height")
                    .and_then(|d: HeightDiff| {
                        if d.is_negative() {
                            {
                                Ok(HashOrHeight::Height(
                                    tip_height
                                        .ok_or("missing tip height")?
                                        .add(d)
                                        .ok_or("underflow when adding negative height to tip")?
                                        .next()
                                        .map_err(|_| "height -1 needs to point to tip")?,
                                ))
                            }
                        } else {
                            Err("height was not negative")
                        }
                    })
            })
            .map_err(|_| {
                "parse error: could not convert the input string to a hash or height".to_string()
            })
    }
}

impl std::fmt::Display for HashOrHeight {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            HashOrHeight::Hash(hash) => write!(f, "{hash}"),
            HashOrHeight::Height(height) => write!(f, "{}", height.0),
        }
    }
}

impl From<block::Hash> for HashOrHeight {
    fn from(hash: block::Hash) -> Self {
        Self::Hash(hash)
    }
}

impl From<block::Height> for HashOrHeight {
    fn from(height: block::Height) -> Self {
        Self::Height(height)
    }
}

impl From<(block::Height, block::Hash)> for HashOrHeight {
    fn from((_height, hash): (block::Height, block::Hash)) -> Self {
        // Hash is more specific than height for the non-finalized state
        hash.into()
    }
}

impl From<(block::Hash, block::Height)> for HashOrHeight {
    fn from((hash, _height): (block::Hash, block::Height)) -> Self {
        hash.into()
    }
}

impl std::str::FromStr for HashOrHeight {
    type Err = SerializationError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        s.parse()
            .map(Self::Hash)
            .or_else(|_| s.parse().map(Self::Height))
            .map_err(|_| {
                SerializationError::Parse("could not convert the input string to a hash or height")
            })
    }
}

/// A block which has undergone semantic validation and has been prepared for
/// contextual validation.
///
/// It is the constructor's responsibility to perform semantic validation and to
/// ensure that all fields are consistent.
///
/// This structure contains data from contextual validation, which is computed in
/// the *service caller*'s task, not inside the service call itself. This allows
/// moving work out of the single-threaded state service.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SemanticallyVerifiedBlock {
    /// Process-local origin of this commit, retained through the write queue.
    pub origin: crate::BlockOrigin,
    /// The block to commit to the state.
    ///
    /// This struct owns the allocations derived from the block, `new_outputs` and
    /// `transaction_hashes`, alongside the block's charge. They have no charge of
    /// their own, because each has a size proportional to the decoded block.
    pub block: BlockHandle,
    /// The hash of the block.
    pub hash: block::Hash,
    /// The height of the block.
    pub height: block::Height,
    /// New transparent outputs created in this block, indexed by
    /// [`OutPoint`](transparent::OutPoint).
    ///
    /// Each output is tagged with its transaction index in the block.
    /// (The outputs of earlier transactions in a block can be spent by later
    /// transactions.)
    ///
    /// Note: although these transparent outputs are newly created, they may not
    /// be unspent, since a later transaction in a block can spend outputs of an
    /// earlier transaction.
    ///
    /// This field can also contain unrelated outputs, which are ignored.
    pub new_outputs: Arc<HashMap<transparent::OutPoint, transparent::OrderedUtxo>>,
    /// A precomputed list of the hashes of the transactions in this block,
    /// in the same order as `block.transactions`.
    pub transaction_hashes: Arc<[transaction::Hash]>,
    /// This block's deferred pool value balance change.
    pub deferred_pool_balance_change: Option<DeferredPoolBalanceChange>,
    /// The precomputed ZIP-244 authorizing-data commitment root for this block,
    /// if it was computed during verification.
    ///
    /// Checkpoint and semantic block verification can compute this before commit.
    /// The root must come from this block's transactions. `None` means the
    /// committer falls back to computing it from those transactions.
    pub auth_data_root: Option<AuthDataRoot>,
    /// Original verifier receipt order, also forwarded by trusted mirrors.
    ///
    /// The verifier draws it when the complete block arrives, or reuses the order reserved when
    /// the block's header was admitted if the body followed within its deadline.
    ///
    /// This is process-local metadata, not serialized block data. Restored
    /// blocks have no order. Orders from different primary sessions cannot be compared.
    pub receipt_order: Option<u64>,
    /// Outputs the state already found unspent at this block's parent, when the block
    /// verifier checked its inputs.
    ///
    /// Contextual validation uses these outputs instead of looking them up again. It ignores
    /// them unless their parent is this block's parent. Any spent output can be missing, and is
    /// then looked up as usual. The default is empty.
    ///
    /// Unlike the fields derived from `block`, this map's locking scripts are not proportional to
    /// the block's size. The state limits retained locking scripts to 4 MiB per block.
    /// The map also holds one key, ordered output and hash table overhead per retained input.
    pub parent_utxos: Arc<ParentUtxos>,
}

/// Data required to check a prepared mined block before optimistic relay.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockCommitmentData {
    /// The block whose header commits to the prepared body and parent history.
    pub block: BlockHandle,
    /// The precomputed authorizing-data commitment root, when available.
    pub auth_data_root: Option<AuthDataRoot>,
}

impl From<&SemanticallyVerifiedBlock> for BlockCommitmentData {
    fn from(block: &SemanticallyVerifiedBlock) -> Self {
        Self {
            block: block.block.clone(),
            auth_data_root: block.auth_data_root,
        }
    }
}

/// A block ready to be committed directly to the finalized state with
/// a small number of checks if compared with a `ContextuallyVerifiedBlock`.
///
/// This is exposed for use in checkpointing.
///
/// Note: The difference between a `CheckpointVerifiedBlock` and a `ContextuallyVerifiedBlock` is
/// that the `CheckpointVerifier` doesn't bind the transaction authorizing data to the
/// `ChainHistoryBlockTxAuthCommitmentHash`, but the `NonFinalizedState` and `FinalizedState` do.
///
/// The wrapped block and any cached authorizing-data root must not be changed independently:
///
/// ```compile_fail
/// use zakura_chain::block::merkle::AuthDataRoot;
/// use zakura_state::CheckpointVerifiedBlock;
///
/// fn replace_cached_root(mut block: CheckpointVerifiedBlock, root: AuthDataRoot) {
///     block.auth_data_root = Some(root);
/// }
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CheckpointVerifiedBlock(pub(crate) SemanticallyVerifiedBlock);

// Some fields are pub(crate), so we can add whatever db-format-dependent
// precomputation we want here without leaking internal details.

/// A contextually verified block, ready to be committed directly to the finalized state with no
/// checks, if it becomes the root of the best non-finalized chain.
///
/// Used by the state service and non-finalized `Chain`.
///
/// Note: The difference between a `CheckpointVerifiedBlock` and a `ContextuallyVerifiedBlock` is
/// that the `CheckpointVerifier` doesn't bind the transaction authorizing data to the
/// `ChainHistoryBlockTxAuthCommitmentHash`, but the `NonFinalizedState` and `FinalizedState` do.
#[derive(Clone, Debug)]
pub struct ContextuallyVerifiedBlock {
    /// The block body: resident in RAM for the top 16 blocks, and witness-stripped to an
    /// append-only flat file (served concurrently via lock-free `pread`) for older blocks.
    pub(crate) body: crate::service::non_finalized_state::StoredBlockBodyCell,

    /// One copy of the block's header, made when the block enters the
    /// non-finalized state. Header-chain records share it, so they neither
    /// pin the block's body nor copy the header on every commit.
    pub(crate) header: Arc<block::Header>,

    /// The hash of the block.
    pub(crate) hash: block::Hash,

    /// The height of the block.
    pub(crate) height: block::Height,

    /// Cached consensus wire size of the block in bytes.
    pub(crate) serialized_size: usize,

    /// Cached counts of transactions with Sapling, Orchard, and Ironwood data.
    pub(crate) shielded_tx_counts: (u64, u64, u64),

    /// Precomputed authorizing data root when supplied by semantic verification.
    pub(crate) auth_data_root: Option<block::merkle::AuthDataRoot>,

    /// Shielded nullifiers revealed by this block, retained in RAM (empty for transparent/PQ
    /// blocks) so chain unwinds and finalizations never need disk I/O on spilled blocks.
    pub(crate) shielded_nullifiers:
        Arc<crate::service::non_finalized_state::BlockShieldedNullifiers>,

    /// New transparent outputs created in this block, indexed by
    /// [`OutPoint`](transparent::OutPoint).
    ///
    /// Note: although these transparent outputs are newly created, they may not
    /// be unspent, since a later transaction in a block can spend outputs of an
    /// earlier transaction.
    ///
    /// This field can also contain unrelated outputs, which are ignored.
    pub(crate) new_outputs: Arc<HashMap<transparent::OutPoint, transparent::OrderedUtxo>>,

    /// The outputs spent by this block, indexed by the [`transparent::Input`]'s
    /// [`OutPoint`](transparent::OutPoint).
    ///
    /// Note: these inputs can come from earlier transactions in this block,
    /// or earlier blocks in the chain.
    ///
    /// This field can also contain unrelated outputs, which are ignored.
    pub(crate) spent_outputs: Arc<HashMap<transparent::OutPoint, transparent::OrderedUtxo>>,

    /// A precomputed list of the hashes of the transactions in this block,
    /// in the same order as `block.transactions`.
    pub(crate) transaction_hashes: Arc<[transaction::Hash]>,

    /// The sum of the chain value pool changes of all transactions in this block.
    pub(crate) chain_value_pool_change: ValueBalance<NegativeAllowed>,
    /// Original verifier receipt order, retained through forks and reconsideration.
    pub(crate) receipt_order: Option<u64>,
}

impl PartialEq for ContextuallyVerifiedBlock {
    fn eq(&self, other: &Self) -> bool {
        self.header == other.header
            && self.hash == other.hash
            && self.height == other.height
            && self.serialized_size == other.serialized_size
            && self.shielded_tx_counts == other.shielded_tx_counts
            && self.shielded_nullifiers == other.shielded_nullifiers
            && self.new_outputs == other.new_outputs
            && self.spent_outputs == other.spent_outputs
            && self.transaction_hashes == other.transaction_hashes
            && self.chain_value_pool_change == other.chain_value_pool_change
            && self.receipt_order == other.receipt_order
    }
}

impl Eq for ContextuallyVerifiedBlock {}

/// Wraps note commitment trees and the history tree together.
///
/// The default instance represents the treestate that corresponds to the genesis block.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Treestate {
    /// Note commitment trees.
    pub note_commitment_trees: NoteCommitmentTrees,
    /// History tree.
    pub history_tree: Arc<HistoryTree>,
}

impl Treestate {
    #[allow(missing_docs)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        sprout: Arc<sprout::tree::NoteCommitmentTree>,
        sapling: Arc<sapling::tree::NoteCommitmentTree>,
        orchard: Arc<orchard::tree::NoteCommitmentTree>,
        ironwood: Arc<ironwood::tree::NoteCommitmentTree>,
        sapling_subtree: Option<NoteCommitmentSubtree<sapling_crypto::Node>>,
        orchard_subtree: Option<NoteCommitmentSubtree<orchard::tree::Node>>,
        ironwood_subtree: Option<NoteCommitmentSubtree<ironwood::tree::Node>>,
        history_tree: Arc<HistoryTree>,
    ) -> Self {
        Self {
            note_commitment_trees: NoteCommitmentTrees {
                sprout,
                sapling,
                sapling_subtree,
                orchard,
                orchard_subtree,
                ironwood,
                ironwood_subtree,
            },
            history_tree,
        }
    }
}

/// Contains a block ready to be committed.
///
/// Zebra's state service passes this `enum` over to the finalized state
/// when committing a block.
#[allow(missing_docs)]
pub enum FinalizableBlock {
    Checkpoint {
        checkpoint_verified: CheckpointVerifiedBlock,
    },
    Contextual {
        contextually_verified: ContextuallyVerifiedBlock,
        treestate: Box<Treestate>,
    },
}

/// Contains a block with all its associated data that the finalized state can commit to its
/// database.
///
/// Note that it's the constructor's responsibility to ensure that all data is valid and verified.
pub struct FinalizedBlock {
    /// The block to commit to the state.
    pub(super) block: BlockHandle,
    /// The hash of the block.
    pub(super) hash: block::Hash,
    /// The height of the block.
    pub(super) height: block::Height,
    /// New transparent outputs created in this block, indexed by
    /// [`OutPoint`](transparent::OutPoint).
    pub(super) new_outputs: HashMap<transparent::OutPoint, transparent::OrderedUtxo>,
    /// A precomputed list of the hashes of the transactions in this block, in the same order as
    /// `block.transactions`.
    pub(super) transaction_hashes: Arc<[transaction::Hash]>,
    /// The tresstate associated with the block.
    pub(super) treestate: Treestate,
    /// This block's deferred pool value balance change.
    pub(super) deferred_pool_balance_change: Option<DeferredPoolBalanceChange>,
    /// The UTXOs spent by this block, if contextual validation already resolved them.
    ///
    /// When present, this contains the UTXO spent by every transparent input in the block, so
    /// the finalized state doesn't read them from the database again. Checkpoint-verified
    /// blocks don't have them, so their spent UTXOs are read from the database.
    pub(super) spent_outputs: Option<Arc<HashMap<transparent::OutPoint, transparent::OrderedUtxo>>>,
}

impl FinalizedBlock {
    /// Constructs [`FinalizedBlock`] from [`CheckpointVerifiedBlock`] and its [`Treestate`].
    pub fn from_checkpoint_verified(block: CheckpointVerifiedBlock, treestate: Treestate) -> Self {
        Self::from_semantically_verified(SemanticallyVerifiedBlock::from(block), treestate, None)
    }

    /// Constructs [`FinalizedBlock`] from [`ContextuallyVerifiedBlock`] and its [`Treestate`].
    pub fn from_contextually_verified(
        block: ContextuallyVerifiedBlock,
        treestate: Treestate,
    ) -> Self {
        let spent_outputs = Arc::clone(&block.spent_outputs);

        Self::from_semantically_verified(
            SemanticallyVerifiedBlock::from(block),
            treestate,
            Some(spent_outputs),
        )
    }

    /// Constructs [`FinalizedBlock`] from [`SemanticallyVerifiedBlock`], its [`Treestate`], and
    /// the UTXOs it spends, if contextual validation already resolved them.
    fn from_semantically_verified(
        block: SemanticallyVerifiedBlock,
        treestate: Treestate,
        spent_outputs: Option<Arc<HashMap<transparent::OutPoint, transparent::OrderedUtxo>>>,
    ) -> Self {
        Self {
            block: block.block,
            hash: block.hash,
            height: block.height,
            new_outputs: Arc::unwrap_or_clone(block.new_outputs),
            transaction_hashes: block.transaction_hashes,
            treestate,
            deferred_pool_balance_change: block.deferred_pool_balance_change,
            spent_outputs,
        }
    }
}

impl FinalizableBlock {
    /// Create a new [`FinalizableBlock`] given a [`ContextuallyVerifiedBlock`].
    pub fn new(contextually_verified: ContextuallyVerifiedBlock, treestate: Treestate) -> Self {
        Self::Contextual {
            contextually_verified,
            treestate: Box::new(treestate),
        }
    }

    #[cfg(test)]
    /// Extract a [`Block`] from a [`FinalizableBlock`] variant.
    pub fn inner_block(&self) -> BlockHandle {
        match self {
            FinalizableBlock::Checkpoint {
                checkpoint_verified,
            } => checkpoint_verified.block.clone(),
            FinalizableBlock::Contextual {
                contextually_verified,
                ..
            } => contextually_verified.load_block(),
        }
    }
}

impl From<CheckpointVerifiedBlock> for FinalizableBlock {
    fn from(checkpoint_verified: CheckpointVerifiedBlock) -> Self {
        Self::Checkpoint {
            checkpoint_verified,
        }
    }
}

impl From<BlockHandle> for FinalizableBlock {
    fn from(block: BlockHandle) -> Self {
        Self::from(CheckpointVerifiedBlock::from(block))
    }
}

impl From<&SemanticallyVerifiedBlock> for SemanticallyVerifiedBlock {
    fn from(semantically_verified: &SemanticallyVerifiedBlock) -> Self {
        semantically_verified.clone()
    }
}

// Doing precomputation in these impls means that it will be done in
// the *service caller*'s task, not inside the service call itself.
// This allows moving work out of the single-threaded state service.

impl ContextuallyVerifiedBlock {
    /// Create a block that's ready for non-finalized `Chain` contextual validation,
    /// using a [`SemanticallyVerifiedBlock`] and the UTXOs it spends.
    ///
    /// `spent_outputs` must contain the [`Utxo`](transparent::Utxo) spent by
    /// every transparent input in this block. This includes UTXOs created by
    /// earlier transactions in the same block.
    ///
    /// Note: a [`ContextuallyVerifiedBlock`] isn't actually contextually valid until
    /// [`Chain::push()`](crate::service::non_finalized_state::Chain::push) returns success.
    ///
    /// # Panics
    ///
    /// This function panics if `spent_outputs` omits a transparent input's UTXO.
    pub fn with_block_and_spent_utxos(
        network: &Network,
        semantically_verified: SemanticallyVerifiedBlock,
        spent_outputs: HashMap<transparent::OutPoint, transparent::OrderedUtxo>,
    ) -> Result<Self, ValueBalanceError> {
        Self::with_block_and_shared_spent_utxos(
            network,
            semantically_verified,
            Arc::new(spent_outputs),
        )
    }

    /// Like [`Self::with_block_and_spent_utxos`], but retains an already shared spent-output
    /// map so proposal validation and the solved block can use the same allocation.
    ///
    /// The same input requirements and panic conditions apply.
    pub(crate) fn with_block_and_shared_spent_utxos(
        network: &Network,
        semantically_verified: SemanticallyVerifiedBlock,
        spent_outputs: Arc<HashMap<transparent::OutPoint, transparent::OrderedUtxo>>,
    ) -> Result<Self, ValueBalanceError> {
        let chain_value_pool_change = semantically_verified
            .block
            .chain_value_pool_change_from_ordered_utxos(
                network,
                &spent_outputs,
                semantically_verified.deferred_pool_balance_change,
            )?;
        Ok(Self::with_chain_value_pool_change(
            semantically_verified,
            spent_outputs,
            chain_value_pool_change,
        ))
    }

    /// Like [`Self::with_block_and_shared_spent_utxos`], for a caller that already worked out
    /// the block's `chain_value_pool_change` from `spent_outputs`.
    pub(crate) fn with_chain_value_pool_change(
        semantically_verified: SemanticallyVerifiedBlock,
        spent_outputs: Arc<HashMap<transparent::OutPoint, transparent::OrderedUtxo>>,
        chain_value_pool_change: ValueBalance<NegativeAllowed>,
    ) -> Self {
        let SemanticallyVerifiedBlock {
            block,
            hash,
            height,
            new_outputs,
            transaction_hashes,
            // Already folded into `chain_value_pool_change`.
            deferred_pool_balance_change: _,
            origin: _,
            auth_data_root,
            receipt_order,
            // Already used by contextual validation to find `spent_outputs`.
            parent_utxos: _,
        } = semantically_verified;

        let (shielded_nullifiers, transactions_size) =
            crate::service::non_finalized_state::BlockShieldedNullifiers::from_block_with_transactions_size(
                block.view(),
            );
        let serialized_size =
            crate::service::finalized_state::serialized_block_size(block.view(), transactions_size);
        let shielded_tx_counts = if shielded_nullifiers.has_shielded_data {
            (
                block.sapling_transactions_count(),
                block.orchard_transactions_count(),
                block.ironwood_transactions_count(),
            )
        } else {
            (0, 0, 0)
        };

        Self {
            header: Arc::new(*block.header()),
            body: crate::service::non_finalized_state::StoredBlockBodyCell::new(block),
            hash,
            height,
            serialized_size,
            shielded_tx_counts,
            auth_data_root,
            shielded_nullifiers: Arc::new(shielded_nullifiers),
            new_outputs,
            spent_outputs,
            transaction_hashes,
            chain_value_pool_change,
            receipt_order,
        }
    }

    /// Returns the full decoded [`BlockHandle`], transparently loading from flat-file spill
    /// via lock-free `pread` if the block has been witness-stripped past depth 16.
    pub(crate) fn load_block(&self) -> BlockHandle {
        self.body.load_block()
    }

    /// Returns the full consensus-serialized block bytes (via direct `pread` without
    /// re-serialization when spilled).
    pub(crate) fn load_raw_block(&self) -> Vec<u8> {
        self.body.load_raw_block()
    }

    /// Returns transaction `tx_index`, using O(1) single-transaction `pread` when spilled.
    pub(crate) fn load_transaction(
        &self,
        tx_index: usize,
    ) -> Option<zakura_node_services::block_memory::TransactionHandle> {
        self.body.load_transaction(tx_index)
    }

    /// Returns a cloned [`BlockHandle`] if currently resident in RAM, or `None` if spilled.
    #[cfg(test)]
    pub(crate) fn in_memory_block(&self) -> Option<BlockHandle> {
        self.body.in_memory()
    }

    /// Returns the shared body cell for off-thread spilling.
    pub(crate) fn body_cell(&self) -> crate::service::non_finalized_state::StoredBlockBodyCell {
        self.body.clone()
    }

    /// Returns the cached consensus serialized size of this block.
    pub(crate) fn serialized_size(&self) -> usize {
        self.serialized_size
    }

    /// Returns `true` if this block's body has been witness-stripped to flat file.
    #[cfg(test)]
    pub(crate) fn is_spilled(&self) -> bool {
        self.body.is_spilled()
    }

    /// The contextual verification of a solved block, taken from the proposal it was mined from.
    ///
    /// A proposal and the block mined from it have the same transactions, so the outputs they
    /// create and spend, their transaction IDs, and their effect on the chain value pools are
    /// the same, and are shared rather than worked out again. Only the block itself, its hash,
    /// and its arrival order come from the solved block.
    ///
    /// Call only with a `proposal` whose transactions equal `solved`'s, which is what
    /// `PreparedProposal::for_solved_block` establishes.
    ///
    /// # Panics
    ///
    /// If the two blocks are at different heights, which equal transactions rule out, because
    /// the height is read from the coinbase transaction.
    pub(crate) fn from_solved_proposal(
        solved: SemanticallyVerifiedBlock,
        proposal: &ContextuallyVerifiedBlock,
    ) -> Self {
        assert_eq!(
            solved.height, proposal.height,
            "a solved block and its proposal share a coinbase transaction, and so a height",
        );

        // Every field of `solved` is named here, with no `..`, so adding one is a compile error
        // until its author decides whether it comes from the solved block or the proposal.
        let SemanticallyVerifiedBlock {
            block,
            hash,
            receipt_order,
            height: _,
            // The proposal created the same outputs from the same transactions, and worked out
            // the same transaction IDs, so those are shared instead of being built again.
            new_outputs: _,
            transaction_hashes: _,
            // Already folded into the proposal's chain value pool change.
            deferred_pool_balance_change: _,
            // Not part of a contextual verification: the commitment check reads the block.
            origin: _,
            auth_data_root,
            // The proposal's contextual verification already found the spent outputs.
            parent_utxos: _,
        } = solved;

        Self {
            header: Arc::new(*block.header()),
            body: crate::service::non_finalized_state::StoredBlockBodyCell::new(block),
            hash,
            height: proposal.height,
            serialized_size: proposal.serialized_size,
            shielded_tx_counts: proposal.shielded_tx_counts,
            auth_data_root: auth_data_root.or(proposal.auth_data_root),
            shielded_nullifiers: Arc::clone(&proposal.shielded_nullifiers),
            new_outputs: Arc::clone(&proposal.new_outputs),
            spent_outputs: Arc::clone(&proposal.spent_outputs),
            transaction_hashes: Arc::clone(&proposal.transaction_hashes),
            chain_value_pool_change: proposal.chain_value_pool_change,
            receipt_order,
        }
    }
}

impl CheckpointVerifiedBlock {
    /// Attach the source of this commit without changing verified block data.
    pub fn with_origin(mut self, origin: crate::BlockOrigin) -> Self {
        self.0.origin = origin;
        self
    }

    /// Creates a [`CheckpointVerifiedBlock`] from [`Block`] with optional deferred balance and
    /// optional pre-computed hash.
    pub fn new(
        block: impl Into<BlockHandle>,
        hash: Option<block::Hash>,
        deferred_pool_balance_change: Option<DeferredPoolBalanceChange>,
    ) -> Self {
        let block = block.into();
        let mut block = Self::with_hash(block.clone(), hash.unwrap_or(block.hash()));
        block.0.deferred_pool_balance_change = deferred_pool_balance_change;
        block
    }
    /// Creates a block that's ready to be committed to the finalized state,
    /// using a precalculated [`block::Hash`].
    ///
    /// Note: a [`CheckpointVerifiedBlock`] isn't actually finalized
    /// until [`Request::CommitCheckpointVerifiedBlock`] returns success.
    pub fn with_hash(block: impl Into<BlockHandle>, hash: block::Hash) -> Self {
        let block = block.into();
        let height = block
            .coinbase_height()
            .expect("checkpoint verified block should have a coinbase height");
        let transaction_hashes: Arc<[_]> =
            block.view().transactions().map(|tx| tx.hash()).collect();
        let new_outputs = Arc::new(transparent::new_ordered_outputs(
            &block,
            &transaction_hashes,
        ));

        Self(SemanticallyVerifiedBlock {
            block,
            hash,
            height,
            new_outputs,
            transaction_hashes,
            deferred_pool_balance_change: None,
            origin: crate::BlockOrigin::Network,
            auth_data_root: None,
            receipt_order: None,
            parent_utxos: Default::default(),
        })
    }

    /// Returns this checkpoint block with an auth-data root computed from its wrapped block.
    ///
    /// Computing the root internally prevents callers from pairing a cached root with a
    /// different block.
    pub fn with_precomputed_auth_data_root(mut self) -> Self {
        self.0.auth_data_root = Some(self.0.block.auth_data_root());
        self
    }

    /// Returns this checkpoint block with its deferred pool balance change.
    pub fn with_deferred_pool_balance_change(
        mut self,
        deferred_pool_balance_change: Option<DeferredPoolBalanceChange>,
    ) -> Self {
        self.0.deferred_pool_balance_change = deferred_pool_balance_change;
        self
    }
}

impl SemanticallyVerifiedBlock {
    /// Creates [`SemanticallyVerifiedBlock`] from [`Block`] and [`block::Hash`].
    pub fn with_hash(block: impl Into<BlockHandle>, hash: block::Hash) -> Self {
        let block = block.into();
        let height = block
            .coinbase_height()
            .expect("semantically verified block should have a coinbase height");
        let (transaction_hashes, auth_data_root) = transaction_hashes_and_auth_data_root(&block);
        let new_outputs = Arc::new(transparent::new_ordered_outputs(
            &block,
            &transaction_hashes,
        ));

        Self {
            block,
            hash,
            height,
            new_outputs,
            transaction_hashes,
            deferred_pool_balance_change: None,
            origin: crate::BlockOrigin::Network,
            auth_data_root: Some(auth_data_root),
            receipt_order: None,
            parent_utxos: Default::default(),
        }
    }

    /// Sets the deferred balance in the block.
    pub fn with_deferred_pool_balance_change(
        mut self,
        deferred_pool_balance_change: Option<DeferredPoolBalanceChange>,
    ) -> Self {
        self.deferred_pool_balance_change = deferred_pool_balance_change;
        self
    }
}

impl From<Arc<Block>> for FinalizableBlock {
    fn from(block: Arc<Block>) -> Self {
        Self::from(BlockHandle::from(block))
    }
}

impl From<Arc<Block>> for CheckpointVerifiedBlock {
    fn from(block: Arc<Block>) -> Self {
        Self::from(BlockHandle::from(block))
    }
}

impl From<Arc<Block>> for SemanticallyVerifiedBlock {
    fn from(block: Arc<Block>) -> Self {
        Self::from(BlockHandle::from(block))
    }
}

impl From<BlockHandle> for CheckpointVerifiedBlock {
    fn from(block: BlockHandle) -> Self {
        CheckpointVerifiedBlock(SemanticallyVerifiedBlock::from(block))
    }
}

impl From<BlockHandle> for SemanticallyVerifiedBlock {
    fn from(block: BlockHandle) -> Self {
        let hash = block.hash();
        let height = block
            .coinbase_height()
            .expect("semantically verified block should have a coinbase height");
        let (transaction_hashes, auth_data_root) = transaction_hashes_and_auth_data_root(&block);
        let new_outputs = Arc::new(transparent::new_ordered_outputs(
            &block,
            &transaction_hashes,
        ));

        Self {
            block,
            hash,
            height,
            new_outputs,
            transaction_hashes,
            deferred_pool_balance_change: None,
            origin: crate::BlockOrigin::Network,
            auth_data_root: Some(auth_data_root),
            receipt_order: None,
            parent_utxos: Default::default(),
        }
    }
}

/// Returns the transaction IDs and ZIP-244 authorizing-data root for `block`.
///
/// Unlike the semantic verifier, which checks the transaction Merkle root before it hashes any
/// authorizing data, these constructors run for a body that is already bound to its header: a
/// block another verifier committed, a block read back from disk, or the tip loaded at start-up.
/// They need both the IDs and the root, so each transaction's shared ZIP-244 decomposition is
/// walked once, in parallel across the block.
fn transaction_hashes_and_auth_data_root(
    block: &block::BlockRef,
) -> (Arc<[transaction::Hash]>, AuthDataRoot) {
    use rayon::prelude::*;

    let (transaction_hashes, auth_digests): (Vec<_>, Vec<_>) = block
        .parallel_transactions()
        .map(|transaction| transaction.txid_and_auth_digest())
        .unzip();

    let auth_data_root = auth_digests
        .into_iter()
        .map(|auth_digest| auth_digest.unwrap_or(AUTH_DIGEST_PLACEHOLDER))
        .collect();

    (transaction_hashes.into(), auth_data_root)
}

#[cfg(test)]
mod tests {
    use super::*;

    use zakura_chain::serialization::ZcashDeserializeInto;

    #[test]
    fn transaction_hashes_and_auth_data_root_matches_separate_computation() {
        let _init_guard = zakura_test::init();

        let block = zakura_test::vectors::BLOCK_MAINNET_1687107_BYTES
            .zcash_deserialize_into::<Block>()
            .expect("NU5 mainnet block deserializes");

        let (transaction_hashes, auth_data_root) = transaction_hashes_and_auth_data_root(&block);
        let expected_transaction_hashes: Vec<_> = block
            .transactions
            .iter()
            .map(|transaction| transaction.hash())
            .collect();

        assert_eq!(transaction_hashes.as_ref(), expected_transaction_hashes);
        assert_eq!(auth_data_root, block.auth_data_root());
    }

    #[test]
    fn contextual_block_clone_shares_immutable_utxo_maps() {
        let _init_guard = zakura_test::init();

        let block = Arc::new(
            zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
                .zcash_deserialize_into::<Block>()
                .expect("the genesis block deserializes"),
        );
        let contextual = ContextuallyVerifiedBlock::with_block_and_spent_utxos(
            &Network::Mainnet,
            SemanticallyVerifiedBlock::from(block),
            HashMap::new(),
        )
        .expect("the test block's value balance can be calculated");
        let cloned = contextual.clone();

        assert!(Arc::ptr_eq(&contextual.new_outputs, &cloned.new_outputs));
        assert!(Arc::ptr_eq(
            &contextual.spent_outputs,
            &cloned.spent_outputs
        ));

        let semantic = SemanticallyVerifiedBlock::from(cloned);
        assert!(Arc::ptr_eq(&semantic.new_outputs, &contextual.new_outputs));

        let unique = ContextuallyVerifiedBlock::with_block_and_spent_utxos(
            &Network::Mainnet,
            SemanticallyVerifiedBlock::from(contextual.load_block()),
            HashMap::new(),
        )
        .expect("the test block's value balance can be calculated");
        assert_eq!(Arc::strong_count(&unique.new_outputs), 1);
        let expected_outputs = unique.new_outputs.as_ref().clone();

        let semantic = SemanticallyVerifiedBlock::from(unique);
        assert_eq!(*semantic.new_outputs, expected_outputs);
    }

    #[test]
    fn checkpoint_precomputed_auth_data_root_matches_its_block() {
        let _init_guard = zakura_test::init();

        let block = Arc::new(
            zakura_test::vectors::BLOCK_MAINNET_1687107_BYTES
                .zcash_deserialize_into::<Block>()
                .expect("NU5 mainnet block deserializes"),
        );
        let checkpoint = CheckpointVerifiedBlock::with_hash(block.clone(), block.hash());

        assert!(checkpoint.auth_data_root.is_none());

        let checkpoint = checkpoint.with_precomputed_auth_data_root();

        assert_eq!(checkpoint.auth_data_root, Some(block.auth_data_root()));
    }

    #[test]
    fn admission_is_visible_when_a_writer_observes_its_handoff() {
        let admission = BlockAdmission::pending();
        admission.authorize_optimistic_relay();
        let reader = admission.clone();
        let (writer_tx, writer_rx) = std::sync::mpsc::channel();
        let (received_tx, received_rx) = std::sync::mpsc::channel();
        let writer = std::thread::spawn(move || {
            writer_rx.recv().unwrap();
            received_tx.send(()).unwrap();
            // The writer already received the block, but the enqueue closure has not returned.
            assert!(matches!(*reader.0.borrow(), Admission::Admitted { .. }));
            assert!(reader.optimistic_relay_authorized());
        });
        admission
            .admit_with(true, || {
                writer_tx.send(())?;
                received_rx
                    .recv_timeout(std::time::Duration::from_secs(5))
                    .unwrap();
                Ok::<_, std::sync::mpsc::SendError<()>>(())
            })
            .unwrap();
        writer.join().unwrap();
    }

    #[tokio::test]
    async fn failed_writer_handoff_rejects_admission_without_optimistic_inventory() {
        let admission = BlockAdmission::pending();
        admission.authorize_optimistic_relay();
        let result = admission.admit_with(true, || Err::<(), _>("writer closed"));
        assert_eq!(result, Err("writer closed"));
        assert!(!admission.optimistic_relay_authorized());
        assert!(!admission.wait().await);
    }

    #[tokio::test]
    async fn block_admission_keeps_its_first_terminal_state() {
        let rejected = BlockAdmission::pending();
        assert!(!rejected.optimistic_relay_authorized());
        rejected.authorize_optimistic_relay();
        assert!(rejected.optimistic_relay_authorized());
        rejected.reject();
        rejected.admit(true);
        assert!(!rejected.wait().await);

        let admitted = BlockAdmission::pending();
        admitted.admit(true);
        admitted.reject();
        assert!(admitted.wait().await);

        let stale = BlockAdmission::pending();
        stale.authorize_optimistic_relay();
        stale.admit(false);
        assert!(stale.wait().await);
        assert!(!stale.optimistic_relay_authorized());
    }

    #[tokio::test]
    async fn committed_admission_stays_accepted_but_disables_early_relay() {
        let admission = BlockAdmission::pending();
        admission.authorize_optimistic_relay();
        admission.admit(true);
        let observer = admission.clone();
        assert!(!observer.is_committed());
        assert!(futures::poll!(Box::pin(observer.wait_for_commit())).is_pending());
        admission.commit();
        assert!(observer.is_committed());
        assert!(observer.wait().await);
        assert!(!observer.optimistic_relay_authorized());
        observer.wait_for_commit().await;
        admission.reject();
        admission.admit(true);
        admission.authorize_optimistic_relay();
        assert!(observer.is_committed());
        assert!(!observer.optimistic_relay_authorized());
    }

    #[tokio::test]
    async fn commit_notification_cannot_accept_a_rejected_submission() {
        let admission = BlockAdmission::pending();
        admission.reject();
        admission.commit();
        assert!(!admission.wait().await);
        assert!(!admission.is_committed());
        assert!(futures::poll!(Box::pin(admission.wait_for_commit())).is_pending());
    }
}

impl From<ContextuallyVerifiedBlock> for SemanticallyVerifiedBlock {
    fn from(valid: ContextuallyVerifiedBlock) -> Self {
        let block = valid.load_block();
        Self {
            block,
            hash: valid.hash,
            height: valid.height,
            new_outputs: valid.new_outputs,
            transaction_hashes: valid.transaction_hashes,
            deferred_pool_balance_change: Some(
                DeferredPoolBalanceChange::new(valid.chain_value_pool_change.deferred_amount())
                    .with_fdldf(valid.chain_value_pool_change.fdldf_amount()),
            ),
            origin: crate::BlockOrigin::Network,
            auth_data_root: valid.auth_data_root,
            receipt_order: valid.receipt_order,
            parent_utxos: Default::default(),
        }
    }
}

impl From<FinalizedBlock> for SemanticallyVerifiedBlock {
    fn from(finalized: FinalizedBlock) -> Self {
        Self {
            block: finalized.block,
            hash: finalized.hash,
            height: finalized.height,
            new_outputs: Arc::new(finalized.new_outputs),
            transaction_hashes: finalized.transaction_hashes,
            deferred_pool_balance_change: finalized.deferred_pool_balance_change,
            origin: crate::BlockOrigin::Network,
            auth_data_root: None,
            receipt_order: None,
            parent_utxos: Default::default(),
        }
    }
}

impl From<CheckpointVerifiedBlock> for SemanticallyVerifiedBlock {
    fn from(checkpoint_verified: CheckpointVerifiedBlock) -> Self {
        checkpoint_verified.0
    }
}

impl Deref for CheckpointVerifiedBlock {
    type Target = SemanticallyVerifiedBlock;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// Helper trait for convenient access to expected response and error types.
pub trait MappedRequest: Sized + Send + 'static {
    /// Expected response type for this state request.
    type MappedResponse;
    /// Expected error type for this state request.
    type Error: std::error::Error + std::fmt::Display + 'static;

    /// Maps the request type to a [`Request`].
    fn map_request(self) -> Request;

    /// Maps the expected [`Response`] variant for this request to the mapped response type.
    fn map_response(response: Response) -> Self::MappedResponse;

    /// Accepts a state service to call, maps this request to a [`Request`], waits for the state to be ready,
    /// calls the state with the mapped request, then maps the success or error response to the expected response
    /// or error type for this request.
    ///
    /// Returns a [`Result<MappedResponse, LayeredServicesError<RequestError>>`].
    #[allow(async_fn_in_trait)]
    async fn mapped_oneshot<State>(
        self,
        state: &mut State,
    ) -> Result<Self::MappedResponse, LayeredStateError<Self::Error>>
    where
        State: Service<Request, Response = Response, Error = BoxError>,
        State::Future: Send,
    {
        let response = state.ready().await?.call(self.map_request()).await?;
        Ok(Self::map_response(response))
    }
}

/// Performs contextual validation of the given semantically verified block,
/// committing it to the state if successful.
///
/// See the [`crate`] documentation and [`Request::CommitSemanticallyVerifiedBlock`] for details.
pub struct CommitSemanticallyVerifiedBlockRequest(pub SemanticallyVerifiedBlock);

impl MappedRequest for CommitSemanticallyVerifiedBlockRequest {
    type MappedResponse = block::Hash;
    type Error = CommitSemanticallyVerifiedError;

    fn map_request(self) -> Request {
        Request::CommitSemanticallyVerifiedBlock(self.0)
    }

    fn map_response(response: Response) -> Self::MappedResponse {
        match response {
            Response::Committed(hash) => hash,
            _ => unreachable!("wrong response variant for request"),
        }
    }
}

/// The verifier or registered scheduler adapter seals one body-evidence event.
/// The serialized state writer then receives the sealed event.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreparedHeaderChainBodyEvidence {
    expected_version: zakura_header_chain::StateVersion,
    event: zakura_header_chain::TransitionEvent,
    staged_authority: zakura_header_chain::EvidenceId,
}

/// One exact completion sealed after the registered-attempt gate accepted it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreparedHeaderChainInsert {
    insert: Box<zakura_header_chain::InsertHeaders>,
    permit: HeaderCompletionPermit,
}

#[derive(Clone, Debug)]
struct HeaderCompletionPermit(Arc<AtomicBool>);

impl HeaderCompletionPermit {
    fn new() -> Self {
        Self(Arc::new(AtomicBool::new(false)))
    }

    fn consume(self) -> bool {
        self.0
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }
}

impl PartialEq for HeaderCompletionPermit {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for HeaderCompletionPermit {}

/// Capability that the full verifier or registered body scheduler uses to seal evidence.
///
/// The ordinary state service does not expose this capability.
/// Node orchestration receives the capability separately.
/// Node orchestration passes it only to the adapter that consumes completion-gated body outcomes.
#[derive(Clone, Debug)]
pub struct HeaderChainBodyEvidenceAuthority {
    _private: (),
}

impl HeaderChainBodyEvidenceAuthority {
    pub(crate) const fn new() -> Self {
        Self { _private: () }
    }

    /// Seal one exact normal or repair completion accepted by the registered-attempt gate.
    pub fn from_registered_header_attempt(
        &self,
        insert: Box<zakura_header_chain::InsertHeaders>,
    ) -> PreparedHeaderChainInsert {
        PreparedHeaderChainInsert {
            insert,
            permit: HeaderCompletionPermit::new(),
        }
    }

    /// Seal retryable evidence derived from one registered body attempt.
    pub fn from_registered_attempt(
        &self,
        expected_version: zakura_header_chain::StateVersion,
        failure: zakura_header_chain::TransientBodyFailure,
    ) -> PreparedHeaderChainBodyEvidence {
        PreparedHeaderChainBodyEvidence {
            expected_version,
            staged_authority: failure.evidence,
            event: zakura_header_chain::TransitionEvent::BodyEvidence(
                zakura_header_chain::BodyEvidence::Transient(failure),
            ),
        }
    }

    /// Seal deterministic evidence produced by the full block verifier.
    pub fn from_full_verifier(
        &self,
        expected_version: zakura_header_chain::StateVersion,
        invalid: zakura_header_chain::ConsensusBodyInvalid,
    ) -> PreparedHeaderChainBodyEvidence {
        PreparedHeaderChainBodyEvidence {
            expected_version,
            staged_authority: invalid.evidence,
            event: zakura_header_chain::TransitionEvent::BodyEvidence(
                zakura_header_chain::BodyEvidence::ConsensusInvalid(invalid),
            ),
        }
    }

    /// Seal a supplier-set change derived from one registered scheduler observation.
    pub fn from_registered_supplier(
        &self,
        expected_version: zakura_header_chain::StateVersion,
        discovery: zakura_header_chain::BodySupplierDiscovered,
    ) -> PreparedHeaderChainBodyEvidence {
        PreparedHeaderChainBodyEvidence {
            expected_version,
            staged_authority: discovery.evidence,
            event: zakura_header_chain::TransitionEvent::BodySupplierDiscovered(discovery),
        }
    }

    /// Seal one exact retry action emitted by the registered block scheduler.
    pub fn from_registered_retry(
        &self,
        expected_version: zakura_header_chain::StateVersion,
        retry: zakura_header_chain::OperatorBodyRetry,
    ) -> PreparedHeaderChainBodyEvidence {
        PreparedHeaderChainBodyEvidence {
            expected_version,
            staged_authority: retry.evidence,
            event: zakura_header_chain::TransitionEvent::OperatorBodyRetry(retry),
        }
    }

    /// Construct a sealing capability for a test-only service adapter.
    #[cfg(any(test, feature = "proptest-impl"))]
    pub const fn new_test() -> Self {
        Self::new()
    }
}

impl PreparedHeaderChainInsert {
    pub(crate) fn into_insert(self) -> Option<Box<zakura_header_chain::InsertHeaders>> {
        self.permit.consume().then_some(self.insert)
    }
}

#[cfg(test)]
mod header_completion_permit_tests {
    use super::HeaderCompletionPermit;

    #[test]
    fn cloned_completion_permit_is_consumed_exactly_once() {
        let first = HeaderCompletionPermit::new();
        let replay = first.clone();
        assert!(first.consume());
        assert!(!replay.consume());
    }
}

impl PreparedHeaderChainBodyEvidence {
    pub(crate) fn into_parts(
        self,
    ) -> (
        zakura_header_chain::TransitionRequest,
        zakura_header_chain::EvidenceId,
    ) {
        (
            zakura_header_chain::TransitionRequest {
                expected_version: self.expected_version,
                event: self.event,
            },
            self.staged_authority,
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// A query about or modification to the chain state, via the
/// [`StateService`](crate::service::StateService).
pub enum Request {
    /// Atomically admit one complete, already prepared header target through the serialized
    /// fork-aware header-chain writer.
    ApplyHeaderChainInsert {
        /// Sealed complete-target insertion.
        /// The type excludes other transition authorities.
        prepared: PreparedHeaderChainInsert,
    },

    /// Persist one retryable body-availability result through the serialized
    /// fork-aware header-chain writer.
    ///
    /// The unavailable-body request accepts only transient evidence.
    /// Only the full verifier boundary can construct deterministic consensus invalidity.
    RecordHeaderChainBodyUnavailable {
        /// One-shot evidence sealed by the registered body-attempt adapter.
        prepared: PreparedHeaderChainBodyEvidence,
    },

    /// Persist one commitment-matching deterministic body rejection through the
    /// serialized fork-aware header-chain writer.
    RecordHeaderChainBodyInvalid {
        /// One-shot deterministic evidence sealed by the full verifier adapter.
        prepared: PreparedHeaderChainBodyEvidence,
    },

    /// Persist authenticated supplier discovery without resetting the alarm episode.
    RestartHeaderChainBodyAvailability {
        /// One-shot supplier evidence sealed by the registered scheduler adapter.
        prepared: PreparedHeaderChainBodyEvidence,
    },

    /// Persist a fresh retry episode after an authenticated operator request.
    RetryHeaderChainBodyAvailability {
        /// One-shot action sealed by the separately held scheduler capability.
        prepared: PreparedHeaderChainBodyEvidence,
    },

    /// Performs contextual validation of the given semantically verified block,
    /// committing it to the state if successful.
    ///
    /// This request can be made out-of-order; the state service will queue it
    /// until its parent is ready.
    ///
    /// Returns [`Response::Committed`] with the hash of the block when it is
    /// committed to the state, or a [`CommitSemanticallyVerifiedError`][0] if
    /// the block fails contextual validation or otherwise could not be committed.
    ///
    /// This request cannot be cancelled once submitted; dropping the response
    /// future will have no effect on whether it is eventually processed. A
    /// request to commit a block which has been queued internally but not yet
    /// committed will fail the older request and replace it with the newer request.
    ///
    /// # Correctness
    ///
    /// Block commit requests should be wrapped in a timeout, so that
    /// out-of-order and invalid requests do not hang indefinitely. See the [`crate`]
    /// documentation for details.
    ///
    /// [0]: (crate::error::CommitSemanticallyVerifiedError)
    CommitSemanticallyVerifiedBlock(SemanticallyVerifiedBlock),

    /// Commits a mined block and reports when state admits it to the active write queue.
    CommitSemanticallyVerifiedBlockWithAdmission {
        /// The semantically verified mined block.
        block: SemanticallyVerifiedBlock,
        /// The admission notification.
        admission: BlockAdmission,
        /// When consensus submitted this request to the buffered state service.
        requested_at: Instant,
    },

    /// Commit a checkpointed block to the state, skipping most but not all
    /// contextual validation.
    ///
    /// This is exposed for use in checkpointing, which produces checkpoint vefified
    /// blocks. This request can be made out-of-order; the state service will queue
    /// it until its parent is ready.
    ///
    /// Returns [`Response::Committed`] with the hash of the newly committed
    /// block, or a [`CommitCheckpointVerifiedError`][0] if the block could not be
    /// committed to the state.
    ///
    /// This request cannot be cancelled once submitted; dropping the response
    /// future will have no effect on whether it is eventually processed.
    /// Duplicate requests will replace the older duplicate, and return an error
    /// in its response future.
    ///
    /// # Note
    ///
    /// [`SemanticallyVerifiedBlock`], [`ContextuallyVerifiedBlock`] and
    /// [`CheckpointVerifiedBlock`] are an internal Zebra implementation detail.
    /// There is no difference between these blocks on the Zcash network, or in Zebra's
    /// network or syncer implementations.
    ///
    /// # Consensus
    ///
    /// Checkpointing is allowed under the Zcash "social consensus" rules.
    /// Zebra checkpoints both settled network upgrades, and blocks past the rollback limit.
    /// (By the time Zebra release is tagged, its final checkpoint is typically hours or days old.)
    ///
    /// > A network upgrade is settled on a given network when there is a social consensus
    /// > that it has activated with a given activation block hash. A full validator that
    /// > potentially risks Mainnet funds or displays Mainnet transaction information to a user
    /// > MUST do so only for a block chain that includes the activation block of the most
    /// > recent settled network upgrade, with the corresponding activation block hash.
    /// > ...
    /// > A full validator MAY impose a limit on the number of blocks it will “roll back”
    /// > when switching from one best valid block chain to another that is not a descendent.
    /// > For `zcashd` and `zebra` this limit is 100 blocks.
    ///
    /// <https://zips.z.cash/protocol/protocol.pdf#blockchain>
    ///
    /// Note: Zakura's local rollback window
    /// ([`MAX_BLOCK_REORG_HEIGHT`](crate::MAX_BLOCK_REORG_HEIGHT)) is now 1000 blocks, larger
    /// than the 100 quoted from the protocol specification above.
    ///
    /// # Correctness
    ///
    /// Block commit requests should be wrapped in a timeout, so that
    /// out-of-order and invalid requests do not hang indefinitely. See the [`crate`]
    /// documentation for details.
    ///
    /// [0]: (crate::error::CommitCheckpointVerifiedError)
    CommitCheckpointVerifiedBlock(CheckpointVerifiedBlock),

    /// Returns [`Response::Tip(Option<(Height, block::Hash)>)`](Response::Tip)
    /// with the current best chain tip.
    Tip,

    /// Reconciles durable checkpoint completion with queued semantic writes, including when
    /// no further requests would drive the buffered state service.
    ///
    /// Returns [`Response::CheckpointHandoffChecked`] after checking the existing durable-state
    /// handoff conditions. Repeated requests are safe. This does not wait for semantic commits.
    CheckCheckpointHandoff,

    /// Computes a block locator object based on the current best chain.
    ///
    /// Returns [`Response::BlockLocator`] with hashes starting
    /// from the best chain tip, and following the chain of previous
    /// hashes. The first hash is the best chain tip. The last hash is
    /// the tip of the finalized portion of the state. Block locators
    /// are not continuous - some intermediate hashes might be skipped.
    ///
    /// If the state is empty, the block locator is also empty.
    BlockLocator,

    /// Looks up a UTXO identified by the given [`OutPoint`](transparent::OutPoint),
    /// returning `None` immediately if it is unknown.
    ///
    /// Checks verified blocks in the finalized chain and the _best_ non-finalized chain.
    UnspentBestChainUtxo(transparent::OutPoint),

    /// Checks a candidate block's external inputs against the UTXO set at `parent`, and returns
    /// a bounded subset of their outputs if all are unspent there.
    /// Returns [`ParentInputs::Inconclusive`](crate::ParentInputs::Inconclusive) if the parent
    /// context changes during the read. Callers must omit outputs created within the candidate block.
    CheckParentInputs {
        /// Parent whose UTXO set must contain the inputs.
        parent: block::Hash,
        /// External inputs from one bounded block.
        outpoints: Arc<[transparent::OutPoint]>,
    },

    /// Looks up a block by hash or height in the current best chain.
    ///
    /// Returns
    ///
    /// * [`Response::Block(Some(Arc<Block>))`](Response::Block) if the block is in the best chain;
    /// * [`Response::Block(None)`](Response::Block) otherwise.
    ///
    /// Note: the [`HashOrHeight`] can be constructed from a [`block::Hash`] or
    /// [`block::Height`] using `.into()`.
    Block(HashOrHeight),

    /// Looks up the [`BlockInfo`](zakura_chain::block_info::BlockInfo) for a block hash.
    ///
    /// This request waits until the block commits if needed.
    ///
    /// This request checks every non-finalized chain and the finalized state.
    ///
    /// Returns [`Response::BlockInfo(Some(block_info))`](Response::BlockInfo) after the block
    /// commits. The response future remains pending while the block is unknown.
    ///
    /// Returns [`AwaitBlockInfoError`](crate::AwaitBlockInfoError) if the state rejects the
    /// block or the block does not commit within
    /// [`AWAIT_BLOCK_INFO_TIMEOUT`](crate::constants::AWAIT_BLOCK_INFO_TIMEOUT).
    AwaitBlockInfo(block::Hash),

    /// Looks up the [`BlockInfo`](zakura_chain::block_info::BlockInfo) for a committed block
    /// hash without waiting.
    ///
    /// This request checks every non-finalized chain and the finalized state.
    ///
    /// Returns [`Response::BlockInfo(Some(block_info))`](Response::BlockInfo) if the block
    /// has committed, and [`Response::BlockInfo(None)`](Response::BlockInfo) otherwise.
    BlockInfo(block::Hash),

    /// Looks up a block by hash in any current chain or by height in the current best chain.
    ///
    /// Returns
    ///
    /// * [`Response::Block(Some(Arc<Block>))`](Response::Block) if the block hash is in any chain, or,
    ///   if the block height is in the best chain;
    /// * [`Response::Block(None)`](Response::Block) otherwise.
    ///
    /// Note: the [`HashOrHeight`] can be constructed from a [`block::Hash`] or
    /// [`block::Height`] using `.into()`.
    AnyChainBlock(HashOrHeight),

    /// Looks up a block header by hash or height in the current best chain.
    ///
    /// Returns
    ///
    /// [`Response::BlockHeader(block::Header)`](Response::BlockHeader).
    ///
    /// Note: the [`HashOrHeight`] can be constructed from a [`block::Hash`] or
    /// [`block::Height`] using `.into()`.
    BlockHeader(HashOrHeight),

    /// Request a UTXO identified by the given [`OutPoint`](transparent::OutPoint),
    /// waiting until it becomes available if it is unknown.
    ///
    /// Checks the finalized chain, all non-finalized chains, queued unverified blocks,
    /// and any blocks that arrive at the state after the request future has been created.
    ///
    /// This request is purely informational, and there are no guarantees about
    /// whether the UTXO remains unspent or is on the best chain, or any chain.
    /// Its purpose is to allow asynchronous script verification or to wait until
    /// the UTXO arrives in the state before validating dependent transactions.
    ///
    /// # Correctness
    ///
    /// UTXO requests should be wrapped in a timeout, so that
    /// out-of-order and invalid requests do not hang indefinitely. See the [`crate`]
    /// documentation for details.
    ///
    /// Outdated requests are pruned on a regular basis.
    AwaitUtxo(transparent::OutPoint),

    /// Finds the first hash that's in the peer's `known_blocks` and the local best chain.
    /// Returns a list of hashes that follow that intersection, from the best chain.
    ///
    /// If there is no matching hash in the best chain, starts from the genesis hash.
    ///
    /// Stops the list of hashes after:
    ///   * adding the best tip,
    ///   * adding the `stop` hash to the list, if it is in the best chain, or
    ///   * adding 500 hashes to the list.
    ///
    /// Returns an empty list if the state is empty.
    /// Stops before the first block whose body is unavailable or has been pruned.
    ///
    /// Returns
    ///
    /// [`Response::BlockHashes(Vec<block::Hash>)`](Response::BlockHashes).
    /// See <https://en.bitcoin.it/wiki/Protocol_documentation#getblocks>
    FindBlockHashes {
        /// Hashes of known blocks, ordered from highest height to lowest height.
        known_blocks: Vec<block::Hash>,
        /// Optionally, the last block hash to request.
        stop: Option<block::Hash>,
    },

    /// Finds the first hash that's in the peer's `known_blocks` and the local best chain.
    /// Returns a list of headers that follow that intersection, from the best chain.
    ///
    /// If there is no matching hash in the best chain, starts from the genesis header.
    ///
    /// Stops the list of headers after:
    ///   * adding the best tip,
    ///   * adding the header matching the `stop` hash to the list, if it is in the best chain, or
    ///   * adding [`MAX_FIND_BLOCK_HEADERS_RESULTS`] headers to the list.
    ///
    /// Returns an empty list if the state is empty.
    ///
    /// Returns
    ///
    /// [`Response::BlockHeaders(Vec<block::Header>)`](Response::BlockHeaders).
    /// See <https://en.bitcoin.it/wiki/Protocol_documentation#getheaders>
    FindBlockHeaders {
        /// Hashes of known blocks, ordered from highest height to lowest height.
        known_blocks: Vec<block::Hash>,
        /// Optionally, the hash of the last header to request.
        stop: Option<block::Hash>,
    },

    /// Contextually validates anchors and nullifiers of a transaction on the best chain
    ///
    /// Returns [`Response::SaplingWithdrawalRoot`] for an unpinned Sapling withdrawal
    /// or [`Response::ValidBestChainTipNullifiersAndAnchors`] otherwise.
    /// The caller still verifies the proofs.
    CheckBestChainTipNullifiersAndAnchors(UnminedTx),

    /// Checks the expected work, body commitment, parent history, and selected tip.
    CheckPreparedMinedRelayEligibility(BlockCommitmentData),

    /// Checks whether the block's header commits to the authorizing data in its body,
    /// using the history tree of the block's parent.
    ///
    /// Returns [`Response::AuthDataCommitment`].
    CheckAuthDataCommitment(BlockCommitmentData),

    /// Calculates the median-time-past for the *next* block on the best chain.
    ///
    /// Returns [`Response::BestChainNextMedianTimePast`] when successful.
    BestChainNextMedianTimePast,

    /// Looks up a block hash by height in the current best chain.
    ///
    /// Returns
    ///
    /// * [`Response::BlockHash(Some(hash))`](Response::BlockHash) if the block is in the best chain;
    /// * [`Response::BlockHash(None)`](Response::BlockHash) otherwise.
    BestChainBlockHash(block::Height),

    /// Checks if a block is present anywhere in the state service.
    /// Looks up `hash` in block queues as well as the finalized chain and all non-finalized chains.
    ///
    /// Returns [`Response::KnownBlock(Some(Location))`](Response::KnownBlock) if the block is in the best state service.
    /// Returns [`Response::KnownBlock(None)`](Response::KnownBlock) otherwise.
    KnownBlock(block::Hash),

    /// Invalidates a block in the non-finalized state with the provided hash if one is present, removing it and
    /// its child blocks, and rejecting it during contextual validation if it's resubmitted to the state.
    ///
    /// Returns [`Response::Invalidated`] with the hash of the invalidated block,
    /// or a [`InvalidateError`][0] if the block was not found, the state is still
    /// committing checkpointed blocks, or the request could not be processed.
    ///
    /// [0]: (crate::error::InvalidateError)
    InvalidateBlock(block::Hash),

    /// Reconsiders a previously invalidated block in the non-finalized state with the provided hash if one is present.
    ///
    /// Returns [`Response::Reconsidered`] with the hash of the reconsidered block,
    /// or a [`ReconsiderError`][0] if the block was not previously invalidated,
    /// its parent chain is missing, or the state is not ready to process the request.
    ///
    /// [0]: (crate::error::ReconsiderError)
    ReconsiderBlock(block::Hash),

    /// Prefers the block with the provided hash over other chain tips with the same work, as if
    /// it had been received first. A later request overrides an earlier one, and greater work
    /// still wins. The preference is local and is not kept across restarts.
    ///
    /// Returns [`Response::Precious`] if the state contains the block, even when it has less
    /// work than the best tip and the request changes nothing. Otherwise returns a
    /// [`PreciousError`][0].
    ///
    /// [0]: (crate::error::PreciousError)
    PreciousBlock(block::Hash),

    /// Performs contextual validation of the given block, but does not commit it to the state.
    ///
    /// Returns [`Response::ValidBlockProposal`] when successful.
    /// See `[ReadRequest::CheckBlockProposalValidity]` for details.
    CheckBlockProposalValidity(SemanticallyVerifiedBlock),
}

impl Request {
    /// Returns a [`&'static str`](str) name of the variant representing this value.
    pub fn variant_name(&self) -> &'static str {
        match self {
            Request::ApplyHeaderChainInsert { .. } => "apply_header_chain_insert",
            Request::RecordHeaderChainBodyUnavailable { .. } => {
                "record_header_chain_body_unavailable"
            }
            Request::RecordHeaderChainBodyInvalid { .. } => "record_header_chain_body_invalid",
            Request::RestartHeaderChainBodyAvailability { .. } => {
                "restart_header_chain_body_availability"
            }
            Request::RetryHeaderChainBodyAvailability { .. } => {
                "retry_header_chain_body_availability"
            }
            Request::CommitSemanticallyVerifiedBlock(_) => "commit_semantically_verified_block",
            Request::CommitSemanticallyVerifiedBlockWithAdmission { .. } => {
                "commit_semantically_verified_block_with_admission"
            }
            Request::CommitCheckpointVerifiedBlock(_) => "commit_checkpoint_verified_block",
            Request::AwaitUtxo(_) => "await_utxo",
            Request::Tip => "tip",
            Request::CheckCheckpointHandoff => "check_checkpoint_handoff",
            Request::BlockLocator => "block_locator",
            Request::UnspentBestChainUtxo { .. } => "unspent_best_chain_utxo",
            Request::CheckParentInputs { .. } => "check_parent_inputs",
            Request::Block(_) => "block",
            Request::AwaitBlockInfo(_) => "await_block_info",
            Request::BlockInfo(_) => "block_info",
            Request::AnyChainBlock(_) => "any_chain_block",
            Request::BlockHeader(_) => "block_header",
            Request::FindBlockHashes { .. } => "find_block_hashes",
            Request::FindBlockHeaders { .. } => "find_block_headers",
            Request::CheckBestChainTipNullifiersAndAnchors(_) => {
                "best_chain_tip_nullifiers_anchors"
            }
            Request::CheckPreparedMinedRelayEligibility(_) => {
                "check_prepared_mined_relay_eligibility"
            }
            Request::CheckAuthDataCommitment(_) => "check_auth_data_commitment",
            Request::BestChainNextMedianTimePast => "best_chain_next_median_time_past",
            Request::BestChainBlockHash(_) => "best_chain_block_hash",
            Request::KnownBlock(_) => "known_block",
            Request::InvalidateBlock(_) => "invalidate_block",
            Request::PreciousBlock(_) => "precious_block",
            Request::ReconsiderBlock(_) => "reconsider_block",
            Request::CheckBlockProposalValidity(_) => "check_block_proposal_validity",
        }
    }

    /// Counts metric for StateService call
    pub fn count_metric(&self) {
        metrics::counter!(
            "state.requests",
            "service" => "state",
            "type" => self.variant_name()
        )
        .increment(1);
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// A read-only query about the chain state, via the
/// [`ReadStateService`](crate::service::ReadStateService).
pub enum ReadRequest {
    /// Returns [`ReadResponse::UsageInfo(num_bytes: u64)`](ReadResponse::UsageInfo)
    /// with a recent estimate of the disk space usage in bytes.
    ///
    /// The state service refreshes this estimate with its RocksDB metrics, normally every 5
    /// minutes.
    UsageInfo,

    /// Returns [`ReadResponse::PruningInfo`] with
    /// whether this node's block data is subject to pruning, and the lowest
    /// height at and above which every block body is retained.
    PruningInfo,

    /// Returns [`ReadResponse::Tip(Option<(Height, block::Hash)>)`](ReadResponse::Tip)
    /// with the current best chain tip.
    Tip,

    /// Returns [`ReadResponse::FinalizedTip(Option<(Height, block::Hash)>)`](ReadResponse::FinalizedTip)
    /// with the durable finalized chain tip.
    FinalizedTip,

    /// Returns [`ReadResponse::TipPoolValues(Option<(Height, block::Hash, ValueBalance)>)`](ReadResponse::TipPoolValues)
    /// with the pool values of the current best chain tip.
    TipPoolValues,

    /// Looks up the block info after a block by hash in any chain, or by height in the
    /// current best chain.
    ///
    /// * [`ReadResponse::BlockInfo(Some(pool_values))`](ReadResponse::BlockInfo) if the block is found;
    /// * [`ReadResponse::BlockInfo(None)`](ReadResponse::BlockInfo) otherwise.
    BlockInfo(HashOrHeight),

    /// Computes the depth in the current best chain of the block identified by the given hash.
    ///
    /// Returns
    ///
    /// * [`ReadResponse::Depth(Some(depth))`](ReadResponse::Depth) if the block is in the best chain;
    /// * [`ReadResponse::Depth(None)`](ReadResponse::Depth) otherwise.
    Depth(block::Hash),

    /// Looks up a block by hash or height in the current best chain.
    ///
    /// Returns
    ///
    /// * [`ReadResponse::Block(Some(Arc<Block>))`](ReadResponse::Block) if the block is in the best chain;
    /// * [`ReadResponse::Block(None)`](ReadResponse::Block) otherwise.
    ///
    /// Note: the [`HashOrHeight`] can be constructed from a [`block::Hash`] or
    /// [`block::Height`] using `.into()`.
    Block(HashOrHeight),

    /// Looks up a block by hash in any current chain or by height in the current best chain.
    ///
    /// Returns
    ///
    /// * [`ReadResponse::Block(Some(Arc<Block>))`](ReadResponse::Block) if the block hash is in any chain, or
    ///   if the block height is in any chain, checking the best chain first
    ///   followed by side chains in order from most to least work.
    /// * [`ReadResponse::Block(None)`](ReadResponse::Block) otherwise.
    ///
    /// Note: the [`HashOrHeight`] can be constructed from a [`block::Hash`] or
    /// [`block::Height`] using `.into()`.
    AnyChainBlock(HashOrHeight),

    //// Same as Block, but also returns serialized block size.
    ////
    /// Returns
    ///
    /// * [`ReadResponse::BlockAndSize(Some((Arc<Block>, usize)))`](ReadResponse::BlockAndSize) if the block is in the best chain;
    /// * [`ReadResponse::BlockAndSize(None)`](ReadResponse::BlockAndSize) otherwise.
    BlockAndSize(HashOrHeight),

    /// Looks up the Zcash consensus serialization of a block by hash or height
    /// in the current best chain.
    ///
    /// Returns
    ///
    /// * [`ReadResponse::RawBlock(Some(OwnedRawBlock))`](ReadResponse::RawBlock) if the block is in the best chain;
    /// * [`ReadResponse::RawBlock(None)`](ReadResponse::RawBlock) otherwise.
    ///
    /// Finalized blocks are read from their stored bytes without decoding them.
    /// Like [`ReadRequest::Block`], a block whose body was pruned is not found.
    RawBlock(HashOrHeight),

    /// Looks up a block header by hash or height in the current best chain.
    ///
    /// Returns
    ///
    /// [`Response::BlockHeader(block::Header)`](Response::BlockHeader).
    ///
    /// Note: the [`HashOrHeight`] can be constructed from a [`block::Hash`] or
    /// [`block::Height`] using `.into()`.
    BlockHeader(HashOrHeight),

    /// Looks up a transaction by hash in the current best chain.
    ///
    /// Returns
    ///
    /// * [`ReadResponse::Transaction(Some(Arc<Transaction>))`](ReadResponse::Transaction) if the transaction is in the best chain;
    /// * [`ReadResponse::Transaction(None)`](ReadResponse::Transaction) otherwise.
    Transaction(transaction::Hash),

    /// Looks up a transaction by hash in any chain.
    ///
    /// Returns
    ///
    /// * [`ReadResponse::AnyChainTransaction(Some((AnyTx, OwnedRawTransaction)))`](ReadResponse::AnyChainTransaction)
    ///   if the transaction is in any chain;
    /// * [`ReadResponse::AnyChainTransaction(None)`](ReadResponse::AnyChainTransaction)
    ///   otherwise.
    ///
    /// The response carries the transaction's Zcash consensus serialization, so
    /// callers that need it do not serialize the transaction again. Finalized
    /// transactions return their stored bytes.
    AnyChainTransaction(transaction::Hash),

    /// Looks up the Zcash consensus serialization of a transaction by hash in any chain.
    ///
    /// Returns
    ///
    /// * [`ReadResponse::RawTransaction(Some(OwnedRawTransaction))`](ReadResponse::RawTransaction)
    ///   if the transaction is in any chain;
    /// * [`ReadResponse::RawTransaction(None)`](ReadResponse::RawTransaction) otherwise.
    ///
    /// Finalized transactions are read from their stored bytes without decoding them.
    AnyChainRawTransaction(transaction::Hash),

    /// Looks up the transaction IDs for a block, using a block hash or height.
    ///
    /// Returns
    ///
    /// * An ordered list of transaction hashes, or
    /// * `None` if the block was not found.
    ///
    /// Note: Each block has at least one transaction: the coinbase transaction.
    ///
    /// Returned txids are in the order they appear in the block.
    TransactionIdsForBlock(HashOrHeight),

    /// Looks up the transaction IDs for a block, using a block hash or height,
    /// for any chain.
    ///
    /// Returns
    ///
    /// * An ordered list of transaction hashes and a flag indicating whether
    ///   the block is in the best chain, or
    /// * `None` if the block was not found.
    ///
    /// Note: Each block has at least one transaction: the coinbase transaction.
    ///
    /// Returned txids are in the order they appear in the block.
    AnyChainTransactionIdsForBlock(HashOrHeight),

    /// Looks up which of the given transaction IDs are mined in the current best chain.
    ///
    /// Returns [`ReadResponse::MinedTransactionIds`] with the subset of the
    /// requested IDs that are in the best chain.
    ///
    /// Only the transaction indexes are read, so the transactions are not read
    /// or decoded. The cost is one index lookup per requested ID.
    MinedTransactionIds(HashSet<transaction::Hash>),

    /// Looks up a UTXO identified by the given [`OutPoint`](transparent::OutPoint),
    /// returning `None` immediately if it is unknown.
    ///
    /// Checks verified blocks in the finalized chain and the _best_ non-finalized chain.
    UnspentBestChainUtxo(transparent::OutPoint),

    /// Checks a candidate block's external inputs against the UTXO set at `parent`, and returns
    /// a bounded subset of their outputs if all are unspent there.
    /// Returns [`ParentInputs::Inconclusive`](crate::ParentInputs::Inconclusive) if the parent
    /// context changes during the read. Callers must omit outputs created within the candidate block.
    CheckParentInputs {
        /// Parent whose UTXO set must contain the inputs.
        parent: block::Hash,
        /// External inputs from one bounded block.
        outpoints: Arc<[transparent::OutPoint]>,
    },

    /// Looks up a UTXO identified by the given [`OutPoint`](transparent::OutPoint),
    /// returning `None` immediately if it is unknown.
    ///
    /// Checks verified blocks in the finalized chain and _all_ non-finalized chains.
    ///
    /// This request is purely informational, there is no guarantee that
    /// the UTXO remains unspent in the best chain.
    AnyChainUtxo(transparent::OutPoint),

    /// Computes a block locator object based on the current best chain.
    ///
    /// Returns [`ReadResponse::BlockLocator`] with hashes starting
    /// from the best chain tip, and following the chain of previous
    /// hashes. The first hash is the best chain tip. The last hash is
    /// the tip of the finalized portion of the state. Block locators
    /// are not continuous - some intermediate hashes might be skipped.
    ///
    /// If the state is empty, the block locator is also empty.
    BlockLocator,

    /// Finds the first hash that's in the peer's `known_blocks` and the local best chain.
    /// Returns a list of hashes that follow that intersection, from the best chain.
    ///
    /// If there is no matching hash in the best chain, starts from the genesis hash.
    ///
    /// Stops the list of hashes after:
    ///   * adding the best tip,
    ///   * adding the `stop` hash to the list, if it is in the best chain, or
    ///   * adding [`MAX_FIND_BLOCK_HASHES_RESULTS`] hashes to the list.
    ///
    /// Returns an empty list if the state is empty.
    /// Stops before the first block whose body is unavailable or has been pruned.
    ///
    /// Returns
    ///
    /// [`ReadResponse::BlockHashes(Vec<block::Hash>)`](ReadResponse::BlockHashes).
    /// See <https://en.bitcoin.it/wiki/Protocol_documentation#getblocks>
    FindBlockHashes {
        /// Hashes of known blocks, ordered from highest height to lowest height.
        known_blocks: Vec<block::Hash>,
        /// Optionally, the last block hash to request.
        stop: Option<block::Hash>,
    },

    /// Finds the first hash that's in the peer's `known_blocks` and the local best chain.
    /// Returns a list of headers that follow that intersection, from the best chain.
    ///
    /// If there is no matching hash in the best chain, starts from the genesis header.
    ///
    /// Stops the list of headers after:
    ///   * adding the best tip,
    ///   * adding the header matching the `stop` hash to the list, if it is in the best chain, or
    ///   * adding [`MAX_FIND_BLOCK_HEADERS_RESULTS`] headers to the list.
    ///
    /// Returns an empty list if the state is empty.
    ///
    /// Returns
    ///
    /// [`ReadResponse::BlockHeaders(Vec<block::Header>)`](ReadResponse::BlockHeaders).
    /// See <https://en.bitcoin.it/wiki/Protocol_documentation#getheaders>
    FindBlockHeaders {
        /// Hashes of known blocks, ordered from highest height to lowest height.
        known_blocks: Vec<block::Hash>,
        /// Optionally, the hash of the last header to request.
        stop: Option<block::Hash>,
    },

    /// Returns the latest atomic committed header-engine snapshot after semantic handoff.
    HeaderChainSnapshot,

    /// Returns the exact committed selected-header locator after semantic handoff.
    HeaderLocator {
        /// Retained by the blocking read even if its caller times out.
        permit: zakura_node_services::header_chain::LocatorReadPermit,
    },

    /// Return the exact immutable branch context for preparing children of `parent_hash`.
    HeaderValidationLease {
        /// Retained parent that the requester's initial locator intersection fixes.
        parent_hash: block::Hash,
    },

    /// Get the retained frontier and preparation rules without reading predecessors.
    RetainedHeaderFrontier {
        /// Hash on the selected chain or a retained fork.
        hash: block::Hash,
    },

    /// Resolve one current branch-owned VCT repair to its exact selected request context.
    VctRepairContext {
        /// Complete owner that the scheduler captured when it scheduled the repair.
        owner: zakura_header_chain::BodyWorkOwner,
        /// Exact selected height that lacks auxiliary metadata.
        height: block::Height,
    },

    /// Acquire one immutable retained path for an exact header-sync target.
    AcquireRetainedHeaderPath {
        /// Stable requesting peer identity.
        peer: zakura_header_chain::SourceId,
        /// Ordered-stream generation that owns the lease.
        session_id: u64,
        /// Exact target named by the peer's status.
        target_tip_hash: block::Hash,
        /// Request correlation scope. Head progress does not stale this read-only lease.
        scope: zakura_header_chain::HeaderWorkAuthority,
        /// Locator hashes in requester order.
        locator_hashes: Vec<block::Hash>,
    },

    /// Read one bounded hash-keyed page and consume its lease on success.
    ReadRetainedHeaderPath {
        /// Stable requesting peer identity.
        peer: zakura_header_chain::SourceId,
        /// Ordered-stream generation that owns the lease.
        session_id: u64,
        /// Exact state-issued lease identity.
        lease_id: u64,
        /// Exact generation and branch that the lease fixes.
        scope: zakura_header_chain::HeaderWorkAuthority,
        /// Common ancestor or prior page tip.
        after_hash: block::Hash,
        /// Maximum nodes returned.
        max_count: u32,
    },

    /// Release one retained path owned by this exact peer session.
    ReleaseRetainedHeaderPath {
        /// Stable requesting peer identity.
        peer: zakura_header_chain::SourceId,
        /// Ordered-stream generation that owns the lease.
        session_id: u64,
        /// Exact state-issued lease identity.
        lease_id: u64,
        /// Exact generation and branch that the lease fixes.
        scope: zakura_header_chain::HeaderWorkAuthority,
    },

    /// Report whether the committed selected header chain contains `hash`, without an ancestry
    /// walk or a retained-path lease.
    ///
    /// Returns [`ReadResponse::SelectedChainMembership`].
    SelectedChainMembership {
        /// Header hash to look up.
        hash: block::Hash,
    },

    /// Returns [`ReadResponse::BlockRoots(Vec<BlockCommitmentRoots>)`](ReadResponse::BlockRoots)
    /// with the per-block commitment roots for the requested heights, in ascending height
    /// order. May return fewer than `count` roots if the node does not hold the whole range.
    BlockRoots {
        /// First requested height.
        start_height: block::Height,
        /// Number of consecutive heights requested.
        count: u32,
    },

    /// Returns [`ReadResponse::BlockSizesByHash(Vec<Option<u32>>)`](ReadResponse::BlockSizesByHash)
    /// with the committed serialized size of each requested block hash, parallel to `hashes`.
    /// `None` marks a hash that is committed in neither the best chain nor the finalized
    /// state. Scheduling metadata for header serving; verification never consults it.
    /// Rejects more than `MAX_HEADER_SYNC_HEIGHT_RANGE` hashes.
    BlockSizesByHash {
        /// Block hashes to look up.
        hashes: Vec<block::Hash>,
    },

    /// Returns the highest header held on disk.
    BestHeaderTip,

    /// Returns header-known, body-missing block metadata for block-sync scheduling.
    MissingBlockBodyMetadata {
        /// First height to consider.
        from: block::Height,
        /// Maximum number of heights to scan.
        limit: u32,
    },

    /// Returns contiguous committed blocks by height, in ascending order.
    ///
    /// With the header engine attached, reads follow the selected header branch,
    /// including retained side-fork bodies when receipt order selects another mining tip.
    /// Otherwise, reads follow the best full-block chain.
    /// The response stops before the first height without a committed body on that branch.
    /// Callers that charge resources to the database job should instead use
    /// [`crate::ReadStateService::read_owned_block_range`] so cancellation of
    /// the caller cannot release those resources during a running read.
    BlocksByHeightRange {
        /// First height to read.
        start: block::Height,
        /// Maximum number of blocks to return.
        count: u32,
    },

    /// Returns contiguous committed blocks by height from the finalized state,
    /// in ascending order, as their raw Zcash consensus serializations.
    ///
    /// The response stops before the first height without a committed body, so
    /// it never includes non-finalized blocks and ends at the finalized tip.
    ///
    /// Returns
    ///
    /// [`ReadResponse::RawBlocks`](crate::ReadResponse::RawBlocks), or a capacity error.
    #[cfg(feature = "indexer")]
    RawBlocksByHeightRange {
        /// First height to read.
        start: block::Height,
        /// Maximum number of blocks to return.
        count: u32,
    },

    /// Looks up a Sapling note commitment tree either by a hash or height.
    ///
    /// Returns
    ///
    /// * [`ReadResponse::SaplingTree(Some(Arc<NoteCommitmentTree>))`](crate::ReadResponse::SaplingTree)
    ///   if the corresponding block contains a Sapling note commitment tree.
    /// * [`ReadResponse::SaplingTree(None)`](crate::ReadResponse::SaplingTree) otherwise.
    SaplingTree(HashOrHeight),

    /// Looks up an Orchard note commitment tree either by a hash or height.
    ///
    /// Returns
    ///
    /// * [`ReadResponse::OrchardTree(Some(Arc<NoteCommitmentTree>))`](crate::ReadResponse::OrchardTree)
    ///   if the corresponding block contains an Orchard note commitment tree.
    /// * [`ReadResponse::OrchardTree(None)`](crate::ReadResponse::OrchardTree) otherwise.
    OrchardTree(HashOrHeight),

    /// Looks up an Ironwood note commitment tree either by a hash or height.
    ///
    /// Returns
    ///
    /// * [`ReadResponse::IronwoodTree(Some(Arc<NoteCommitmentTree>))`](crate::ReadResponse::IronwoodTree)
    ///   if the corresponding block contains an Ironwood note commitment tree.
    /// * [`ReadResponse::IronwoodTree(None)`](crate::ReadResponse::IronwoodTree) otherwise.
    IronwoodTree(HashOrHeight),

    /// Looks up the recovery trees at the end of a best chain block by its hash or height.
    ///
    /// Returns [`ReadResponse::RecoveryTreeState`](crate::ReadResponse::RecoveryTreeState), with
    /// `None` if the block is not in the best chain.
    RecoveryTreeState(HashOrHeight),

    /// Returns a list of Sapling note commitment subtrees by their indexes, starting at
    /// `start_index`, and returning up to `limit` subtrees.
    ///
    /// Returns
    ///
    /// * [`ReadResponse::SaplingSubtree(BTreeMap<_, NoteCommitmentSubtreeData<_>>))`](crate::ReadResponse::SaplingSubtrees)
    /// * An empty list if there is no subtree at `start_index`.
    SaplingSubtrees {
        /// The index of the first 2^16-leaf subtree to return.
        start_index: NoteCommitmentSubtreeIndex,
        /// The maximum number of subtree values to return.
        limit: Option<NoteCommitmentSubtreeIndex>,
    },

    /// Returns a list of Orchard note commitment subtrees by their indexes, starting at
    /// `start_index`, and returning up to `limit` subtrees.
    ///
    /// Returns
    ///
    /// * [`ReadResponse::OrchardSubtree(BTreeMap<_, NoteCommitmentSubtreeData<_>>))`](crate::ReadResponse::OrchardSubtrees)
    /// * An empty list if there is no subtree at `start_index`.
    OrchardSubtrees {
        /// The index of the first 2^16-leaf subtree to return.
        start_index: NoteCommitmentSubtreeIndex,
        /// The maximum number of subtree values to return.
        limit: Option<NoteCommitmentSubtreeIndex>,
    },

    /// Returns a list of Ironwood note commitment subtrees by their indexes,
    /// starting at `start_index`, and returning up to `limit` subtrees.
    ///
    /// Returns
    ///
    /// * [`ReadResponse::IronwoodSubtrees(BTreeMap<_, NoteCommitmentSubtreeData<_>>))`](crate::ReadResponse::IronwoodSubtrees)
    /// * An empty list if there is no subtree at `start_index`.
    IronwoodSubtrees {
        /// The index of the first 2^16-leaf subtree to return.
        start_index: NoteCommitmentSubtreeIndex,
        /// The maximum number of subtree values to return.
        limit: Option<NoteCommitmentSubtreeIndex>,
    },

    /// Looks up the balance of a set of transparent addresses.
    ///
    /// Returns an [`Amount`](zakura_chain::amount::Amount) with the total
    /// balance of the set of addresses.
    AddressBalance(HashSet<transparent::Address>),

    /// Looks up transaction hashes that were sent or received from addresses,
    /// in an inclusive blockchain height range.
    ///
    /// Returns
    ///
    /// * An ordered, unique map of transaction locations and hashes.
    /// * An empty map if no transactions were found for the given arguments.
    ///
    /// Returned txids are in the order they appear in blocks,
    /// which ensures that they are topologically sorted
    /// (i.e. parent txids will appear before child txids).
    TransactionIdsByAddresses {
        /// The requested addresses.
        addresses: HashSet<transparent::Address>,

        /// The blocks to be queried for transactions.
        height_range: RangeInclusive<block::Height>,
    },

    /// Looks up a spending transaction id by its spent transparent input.
    ///
    /// Returns [`ReadResponse::TransactionId`] with the hash of the transaction
    /// that spent the output at the provided [`transparent::OutPoint`].
    #[cfg(feature = "indexer")]
    SpendingTransactionId(Spend),

    /// Looks up utxos for the provided addresses.
    ///
    /// Returns a type with found utxos and transaction information.
    UtxosByAddresses(HashSet<transparent::Address>),

    /// Looks up the unspent post-quantum (PQ) coins locked to the provided PQ keys, in the
    /// best chain.
    ///
    /// Returns [`ReadResponse::PqKeyUtxos`] with the coins in chain order, and the IDs of the
    /// transactions that create them.
    UtxosByPqKeys(HashSet<transparent::PqLock>),

    /// Looks up the total balance of the post-quantum (PQ) coins locked to the provided PQ
    /// keys, in the best chain.
    ///
    /// Returns [`ReadResponse::PqKeyBalance`] with the balance and the total received funds.
    PqKeyBalance(HashSet<transparent::PqLock>),

    /// Looks up the IDs of the best chain transactions that send to or spend from the
    /// provided PQ keys, in an inclusive height range.
    ///
    /// Returns [`ReadResponse::PqKeysTransactionIds`] with the transaction IDs in chain order.
    TransactionIdsByPqKeys {
        /// The requested PQ keys.
        keys: HashSet<transparent::PqLock>,

        /// The blocks to be queried for transactions.
        height_range: RangeInclusive<block::Height>,
    },

    /// Contextually validates anchors and nullifiers of a transaction on the best chain
    ///
    /// Returns [`ReadResponse::SaplingWithdrawalRoot`] for an unpinned Sapling withdrawal
    /// or [`ReadResponse::ValidBestChainTipNullifiersAndAnchors`] otherwise.
    /// The caller still verifies the proofs.
    CheckBestChainTipNullifiersAndAnchors(UnminedTx),

    /// Checks that a recovery proof could spend its notes in the next block of the best chain: its
    /// anchor is a root of the recovery tree that it can use, and its notes are unspent.
    ///
    /// This is not enough to accept a proof. The caller also has to verify it for a digest that it
    /// computes from the transaction, check that nothing else in the same block spends the same notes,
    /// charge the value balance, and add the nullifiers to the set of the pool. The answer is for the
    /// best chain, which can be another one than that of a block that is being checked. Section 5.1 of
    /// `docs/design/pq-recovery-trees.md` has the whole list.
    ///
    /// Returns [`ReadResponse::ValidRecoverySpend`], or a
    /// [`RecoverySpendError`](crate::RecoverySpendError). The service retries once if finalization
    /// overtakes the chain. Use [`is_rejection`](crate::RecoverySpendError::is_rejection) to
    /// distinguish invalid spends from checks that could not finish.
    CheckRecoverySpend(RecoverySpend),

    /// Checks the expected work, body commitment, parent history, and selected tip.
    CheckPreparedMinedRelayEligibility(BlockCommitmentData),

    /// Checks whether the block's header commits to the authorizing data in its body,
    /// using the history tree of the block's parent.
    ///
    /// Returns [`ReadResponse::AuthDataCommitment`].
    CheckAuthDataCommitment(BlockCommitmentData),

    /// Calculates the median-time-past for the *next* block on the best chain.
    ///
    /// Returns [`ReadResponse::BestChainNextMedianTimePast`] when successful.
    BestChainNextMedianTimePast,

    /// Looks up a block hash by height in the current best chain.
    ///
    /// Returns
    ///
    /// * [`ReadResponse::BlockHash(Some(hash))`](ReadResponse::BlockHash) if the block is in the best chain;
    /// * [`ReadResponse::BlockHash(None)`](ReadResponse::BlockHash) otherwise.
    BestChainBlockHash(block::Height),

    /// Get state information from the best block chain.
    ///
    /// Returns [`ReadResponse::ChainInfo(info)`](ReadResponse::ChainInfo) where `info` is a
    /// [`zakura-state::GetBlockTemplateChainInfo`](zakura-state::GetBlockTemplateChainInfo)` structure containing
    /// best chain state information.
    ChainInfo,

    /// Get the average solution rate in the best chain.
    ///
    /// Returns [`ReadResponse::SolutionRate`]
    SolutionRate {
        /// The number of blocks to calculate the average difficulty for.
        num_blocks: usize,
        /// Optionally estimate the network solution rate at the time when this height was mined.
        /// Otherwise, estimate at the current tip height.
        height: Option<block::Height>,
    },

    /// Performs contextual validation of the given block, but does not commit it to the state.
    ///
    /// It is the caller's responsibility to perform semantic validation.
    /// (The caller does not need to check proof of work for block proposals.)
    ///
    /// Returns [`ReadResponse::ValidBlockProposal`] when successful, or an error if
    /// the block fails contextual validation.
    CheckBlockProposalValidity(SemanticallyVerifiedBlock),

    /// Returns [`ReadResponse::TipBlockSize(usize)`](ReadResponse::TipBlockSize)
    /// with the current best chain tip block size in bytes.
    TipBlockSize,

    /// Returns [`ReadResponse::ChainTips(Vec<ChainTipInfo>)`](ReadResponse::ChainTips)
    /// with the tip of every chain this node currently tracks, in descending
    /// height order.
    ///
    /// This covers the best chain, the non-finalized forks, recently invalidated
    /// branches, and the selected header chain when some block bodies are
    /// unavailable. Its cost is bounded by the number of tracked forks, not by the
    /// height of the chain.
    ///
    /// Used by the `getchaintips` RPC.
    ChainTips,

    /// Returns [`ReadResponse::NonFinalizedBlocksListener`] with a channel receiver
    /// allowing the caller to listen for new blocks in the non-finalized state.
    NonFinalizedBlocksListener {
        /// The hashes of the chain tips the caller already has.
        ///
        /// Only blocks that come after these tips are streamed: walking each
        /// non-finalized chain from its tip downwards, blocks are sent until a
        /// hash in this set is reached. If empty, every block currently in the
        /// non-finalized state is sent.
        known_chain_tips: HashSet<block::Hash>,
    },

    /// Returns `true` if the transparent output is spent in the best chain,
    /// or `false` if it is unspent.
    IsTransparentOutputSpent(transparent::OutPoint),
}

impl ReadRequest {
    /// Returns a [`&'static str`](str) name of the variant representing this value.
    pub fn variant_name(&self) -> &'static str {
        match self {
            ReadRequest::UsageInfo => "usage_info",
            ReadRequest::PruningInfo => "pruning_info",
            ReadRequest::Tip => "tip",
            ReadRequest::FinalizedTip => "finalized_tip",
            ReadRequest::TipPoolValues => "tip_pool_values",
            ReadRequest::BlockInfo(_) => "block_info",
            ReadRequest::Depth(_) => "depth",
            ReadRequest::Block(_) => "block",
            ReadRequest::AnyChainBlock(_) => "any_chain_block",
            ReadRequest::BlockAndSize(_) => "block_and_size",
            ReadRequest::RawBlock(_) => "raw_block",
            ReadRequest::BlockHeader(_) => "block_header",
            ReadRequest::Transaction(_) => "transaction",
            ReadRequest::AnyChainTransaction(_) => "any_chain_transaction",
            ReadRequest::AnyChainRawTransaction(_) => "any_chain_raw_transaction",
            ReadRequest::TransactionIdsForBlock(_) => "transaction_ids_for_block",
            ReadRequest::AnyChainTransactionIdsForBlock(_) => "any_chain_transaction_ids_for_block",
            ReadRequest::MinedTransactionIds(_) => "mined_transaction_ids",
            ReadRequest::UnspentBestChainUtxo { .. } => "unspent_best_chain_utxo",
            ReadRequest::CheckParentInputs { .. } => "check_parent_inputs",
            ReadRequest::AnyChainUtxo { .. } => "any_chain_utxo",
            ReadRequest::BlockLocator => "block_locator",
            ReadRequest::FindBlockHashes { .. } => "find_block_hashes",
            ReadRequest::FindBlockHeaders { .. } => "find_block_headers",
            ReadRequest::HeaderChainSnapshot => "header_chain_snapshot",
            ReadRequest::HeaderLocator { .. } => "header_locator",
            ReadRequest::HeaderValidationLease { .. } => "header_validation_lease",
            ReadRequest::RetainedHeaderFrontier { .. } => "retained_header_frontier",
            ReadRequest::VctRepairContext { .. } => "vct_repair_context",
            ReadRequest::AcquireRetainedHeaderPath { .. } => "acquire_retained_header_path",
            ReadRequest::ReadRetainedHeaderPath { .. } => "read_retained_header_path",
            ReadRequest::ReleaseRetainedHeaderPath { .. } => "release_retained_header_path",
            ReadRequest::SelectedChainMembership { .. } => "selected_chain_membership",
            ReadRequest::BlockRoots { .. } => "block_roots",
            ReadRequest::BlockSizesByHash { .. } => "block_sizes_by_hash",
            ReadRequest::BestHeaderTip => "best_header_tip",
            ReadRequest::MissingBlockBodyMetadata { .. } => "missing_block_body_metadata",
            ReadRequest::BlocksByHeightRange { .. } => "blocks_by_height_range",
            #[cfg(feature = "indexer")]
            ReadRequest::RawBlocksByHeightRange { .. } => "raw_blocks_by_height_range",
            ReadRequest::SaplingTree { .. } => "sapling_tree",
            ReadRequest::OrchardTree { .. } => "orchard_tree",
            ReadRequest::IronwoodTree { .. } => "ironwood_tree",
            ReadRequest::RecoveryTreeState { .. } => "recovery_tree_state",
            ReadRequest::SaplingSubtrees { .. } => "sapling_subtrees",
            ReadRequest::OrchardSubtrees { .. } => "orchard_subtrees",
            ReadRequest::IronwoodSubtrees { .. } => "ironwood_subtrees",
            ReadRequest::AddressBalance { .. } => "address_balance",
            ReadRequest::TransactionIdsByAddresses { .. } => "transaction_ids_by_addresses",
            ReadRequest::UtxosByAddresses(_) => "utxos_by_addresses",
            ReadRequest::UtxosByPqKeys(_) => "utxos_by_pq_keys",
            ReadRequest::PqKeyBalance(_) => "pq_key_balance",
            ReadRequest::TransactionIdsByPqKeys { .. } => "transaction_ids_by_pq_keys",
            ReadRequest::CheckRecoverySpend(_) => "check_recovery_spend",
            ReadRequest::CheckBestChainTipNullifiersAndAnchors(_) => {
                "best_chain_tip_nullifiers_anchors"
            }
            ReadRequest::CheckPreparedMinedRelayEligibility(_) => {
                "check_prepared_mined_relay_eligibility"
            }
            ReadRequest::CheckAuthDataCommitment(_) => "check_auth_data_commitment",
            ReadRequest::BestChainNextMedianTimePast => "best_chain_next_median_time_past",
            ReadRequest::BestChainBlockHash(_) => "best_chain_block_hash",
            #[cfg(feature = "indexer")]
            ReadRequest::SpendingTransactionId(_) => "spending_transaction_id",
            ReadRequest::ChainInfo => "chain_info",
            ReadRequest::SolutionRate { .. } => "solution_rate",
            ReadRequest::CheckBlockProposalValidity(_) => "check_block_proposal_validity",
            ReadRequest::TipBlockSize => "tip_block_size",
            ReadRequest::ChainTips => "chain_tips",
            ReadRequest::NonFinalizedBlocksListener { .. } => "non_finalized_blocks_listener",
            ReadRequest::IsTransparentOutputSpent(_) => "is_transparent_output_spent",
        }
    }

    /// Counts metric for ReadStateService call
    pub fn count_metric(&self) {
        metrics::counter!(
            "state.requests",
            "service" => "read_state",
            "type" => self.variant_name()
        )
        .increment(1);
    }
}

/// Conversion from read-write [`Request`]s to read-only [`ReadRequest`]s.
///
/// Used to dispatch read requests concurrently from the [`StateService`](crate::service::StateService).
impl TryFrom<Request> for ReadRequest {
    type Error = &'static str;

    fn try_from(request: Request) -> Result<ReadRequest, Self::Error> {
        match request {
            Request::Tip => Ok(ReadRequest::Tip),
            Request::BestChainNextMedianTimePast => Ok(ReadRequest::BestChainNextMedianTimePast),
            Request::BestChainBlockHash(hash) => Ok(ReadRequest::BestChainBlockHash(hash)),

            Request::Block(hash_or_height) => Ok(ReadRequest::Block(hash_or_height)),
            Request::BlockInfo(hash) => Ok(ReadRequest::BlockInfo(hash.into())),
            Request::AnyChainBlock(hash_or_height) => {
                Ok(ReadRequest::AnyChainBlock(hash_or_height))
            }
            Request::BlockHeader(hash_or_height) => Ok(ReadRequest::BlockHeader(hash_or_height)),
            Request::CheckParentInputs { parent, outpoints } => {
                Ok(ReadRequest::CheckParentInputs { parent, outpoints })
            }
            Request::UnspentBestChainUtxo(outpoint) => {
                Ok(ReadRequest::UnspentBestChainUtxo(outpoint))
            }

            Request::BlockLocator => Ok(ReadRequest::BlockLocator),
            Request::FindBlockHashes { known_blocks, stop } => {
                Ok(ReadRequest::FindBlockHashes { known_blocks, stop })
            }
            Request::FindBlockHeaders { known_blocks, stop } => {
                Ok(ReadRequest::FindBlockHeaders { known_blocks, stop })
            }

            Request::CheckBestChainTipNullifiersAndAnchors(tx) => {
                Ok(ReadRequest::CheckBestChainTipNullifiersAndAnchors(tx))
            }
            Request::CheckPreparedMinedRelayEligibility(block) => {
                Ok(ReadRequest::CheckPreparedMinedRelayEligibility(block))
            }
            Request::CheckAuthDataCommitment(block) => {
                Ok(ReadRequest::CheckAuthDataCommitment(block))
            }

            Request::ApplyHeaderChainInsert { .. }
            | Request::RecordHeaderChainBodyUnavailable { .. }
            | Request::RecordHeaderChainBodyInvalid { .. }
            | Request::RestartHeaderChainBodyAvailability { .. }
            | Request::RetryHeaderChainBodyAvailability { .. }
            | Request::CommitSemanticallyVerifiedBlock(_)
            | Request::CommitSemanticallyVerifiedBlockWithAdmission { .. }
            | Request::CommitCheckpointVerifiedBlock(_)
            | Request::CheckCheckpointHandoff
            | Request::InvalidateBlock(_)
            | Request::ReconsiderBlock(_)
            | Request::PreciousBlock(_) => Err("ReadService does not write blocks"),

            Request::AwaitUtxo(_) => Err("ReadService does not track pending UTXOs. \
                     Manually convert the request to ReadRequest::AnyChainUtxo, \
                     and handle pending UTXOs"),

            Request::AwaitBlockInfo(_) => Err("ReadService does not track pending block commits"),

            Request::KnownBlock(_) => Err("ReadService does not track queued blocks"),

            Request::CheckBlockProposalValidity(semantically_verified) => Ok(
                ReadRequest::CheckBlockProposalValidity(semantically_verified),
            ),
        }
    }
}

/// Worker slots for blocking reads. A slot follows its job until the job ends.
///
/// Callers wait for a slot without holding a lock or a memory charge, so the pool does
/// not bound waiters: each caller's own request limit bounds them. Clones share the slots.
#[derive(Clone, Debug)]
pub struct ReadWorkerPool {
    pub(crate) slots: Arc<tokio::sync::Semaphore>,
    kind: &'static str,
}

impl ReadWorkerPool {
    /// Create a pool with `slots` concurrent jobs.
    pub fn new(slots: usize) -> Self {
        Self {
            slots: Arc::new(tokio::sync::Semaphore::new(slots)),
            kind: "other",
        }
    }

    pub(crate) fn for_request(mut self, kind: &'static str) -> Self {
        self.kind = kind;
        self
    }
}

/// The work of a read that waits for a slot. Dropping it discards work that has not started.
struct QueuedRead<F>(Arc<std::sync::Mutex<Option<F>>>);

impl<F> Drop for QueuedRead<F> {
    fn drop(&mut self) {
        let work = self
            .0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take();
        drop(work);
    }
}

#[derive(Debug)]
/// A convenience type for spawning blocking tokio tasks with
/// a timer in the scope of a provided span.
pub struct TimedSpan {
    timer: CodeTimer,
    span: tracing::Span,
}

impl TimedSpan {
    /// Creates a new [`TimedSpan`].
    pub fn new(timer: CodeTimer, span: tracing::Span) -> Self {
        Self { timer, span }
    }

    /// Admit a blocking read before spawning it in this span.
    ///
    /// The worker owns its slot until execution ends, even if the caller drops
    /// the returned future. An unadmitted read waits without spawning a worker.
    /// Dropping that waiting future releases its request.
    #[track_caller]
    pub fn spawn_blocking<T: Send + 'static>(
        mut self,
        workers: ReadWorkerPool,
        f: impl FnOnce() -> Result<T, BoxError> + Send + 'static,
    ) -> Pin<Box<dyn futures::Future<Output = Result<T, BoxError>> + Send>> {
        let location = std::panic::Location::caller();
        let queued_at = std::time::Instant::now();
        let kind = workers.kind;
        let spawn = move |slot: tokio::sync::OwnedSemaphorePermit| {
            let granted = std::time::Instant::now();
            metrics::histogram!("state.read.permit.seconds", "request" => kind)
                .record(granted.duration_since(queued_at).as_secs_f64());
            tokio::task::spawn_blocking(move || {
                let _slot = slot;
                let started = std::time::Instant::now();
                metrics::histogram!("state.read.executor.seconds", "request" => kind)
                    .record(started.duration_since(granted).as_secs_f64());
                self.span.in_scope(move || {
                    let result = f();
                    metrics::histogram!("state.read.service.seconds", "request" => kind)
                        .record(started.elapsed().as_secs_f64());
                    self.timer
                        .finish_inner(Some(location.file()), Some(location.line()), "");
                    result
                })
            })
            .wait_for_panics()
        };
        match workers.slots.clone().try_acquire_owned() {
            Ok(slot) => spawn(slot),
            // The semaphore grants a free slot to the first waiter, even if its caller polls
            // nothing for a while. A task of its own takes the slot and starts the read, so a
            // slot never waits for a caller.
            Err(_) => {
                let queued = QueuedRead(Arc::new(std::sync::Mutex::new(Some(spawn))));
                let work = queued.0.clone();
                let mut read = tokio::task::JoinSet::new();
                read.spawn(async move {
                    let slot = workers.slots.clone().acquire_owned().await?;
                    let spawn = work
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .take();
                    match spawn {
                        Some(spawn) => spawn(slot).await,
                        None => Err("the caller dropped this read".into()),
                    }
                });
                Box::pin(async move {
                    let _queued = queued;
                    read.join_next()
                        .await
                        .expect("the set holds one task")
                        .panic_if_task_has_panicked()?
                })
            }
        }
    }
}

#[cfg(test)]
mod derived_allocation_tests {
    use super::*;
    use std::mem::size_of_val;
    use zakura_chain::serialization::ZcashDeserializeInto;

    /// The most derived bytes that one legal test block has per decoded byte.
    const MAX_DERIVED_BYTES_PER_DECODED_BYTE: u64 = 8;

    #[test]
    fn derived_allocations_stay_proportional_to_their_block() {
        for bytes in [
            &zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..],
            &zakura_test::vectors::BLOCK_MAINNET_1_BYTES[..],
            &zakura_test::vectors::BLOCK_MAINNET_347499_BYTES[..],
            &zakura_test::vectors::BLOCK_MAINNET_1687107_BYTES[..],
        ] {
            let block: Arc<Block> = bytes.zcash_deserialize_into().unwrap();
            let decoded = block.attributed_memory_size_bytes();
            let verified = SemanticallyVerifiedBlock::from(block);

            let (outpoint, ordered) = verified
                .new_outputs
                .iter()
                .next()
                .expect("every test block has a coinbase output");
            let entry = size_of_val(outpoint) + size_of_val(ordered);
            let table = verified.new_outputs.capacity().saturating_mul(entry);
            let scripts: usize = verified
                .new_outputs
                .values()
                .map(|ordered| ordered.utxo.output.lock_script.as_raw_bytes().len())
                .sum();
            let hashes = size_of_val(&*verified.transaction_hashes);
            let derived = u64::try_from(table + scripts + hashes).unwrap();

            assert!(
                derived <= MAX_DERIVED_BYTES_PER_DECODED_BYTE * decoded,
                "{derived} derived bytes for {decoded} decoded bytes"
            );
        }
    }
}

#[cfg(test)]
mod locator_capacity_tests {
    use super::*;

    /// Spawn one blocking read on `workers`.
    fn spawn_read<T: Send + 'static>(
        workers: &ReadWorkerPool,
        job: impl FnOnce() -> Result<T, BoxError> + Send + 'static,
    ) -> impl futures::Future<Output = Result<T, BoxError>> {
        TimedSpan::new(CodeTimer::start_desc("test_read"), tracing::Span::none())
            .spawn_blocking(workers.clone(), job)
    }

    /// Cancelling delivery cannot make a live blocking job's slot available.
    #[tokio::test]
    async fn blocking_read_slot_survives_caller_drop_and_worker_panic() {
        use std::{sync::atomic::AtomicUsize, time::Duration};
        use tokio::time::timeout;

        struct LiveJob(Arc<AtomicUsize>);
        impl Drop for LiveJob {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }

        for panic in [false, true] {
            let workers = ReadWorkerPool::new(1);
            let active = Arc::new(AtomicUsize::new(0));
            let running = active.clone();
            let (started, started_rx) = tokio::sync::oneshot::channel();
            let (release, release_rx) = std::sync::mpsc::channel();
            let result = spawn_read(&workers, move || {
                running.fetch_add(1, Ordering::SeqCst);
                let _job = LiveJob(running);
                started.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                assert!(!panic, "test blocking read panic");
                Ok(())
            });
            timeout(Duration::from_secs(10), started_rx)
                .await
                .unwrap()
                .unwrap();
            drop(result);
            assert_eq!(active.load(Ordering::SeqCst), 1);
            assert_eq!(
                workers.slots.available_permits(),
                0,
                "the actual worker owns its slot"
            );
            release.send(()).unwrap();
            let slot = timeout(
                Duration::from_secs(10),
                workers.slots.clone().acquire_owned(),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(
                active.load(Ordering::SeqCst),
                0,
                "execution ends before slot release"
            );
            drop(slot);
            assert_eq!(workers.slots.available_permits(), 1);
        }
    }

    /// Dropping either an unpolled or a waiting read discards its work before admission.
    #[tokio::test]
    async fn blocking_read_waiter_cancellation_drops_unstarted_work() {
        struct PendingInput(Arc<AtomicBool>);
        impl Drop for PendingInput {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        for poll in [false, true] {
            let workers = ReadWorkerPool::new(1);
            let occupied = workers.slots.clone().try_acquire_owned().unwrap();
            let released = Arc::new(AtomicBool::new(false));
            let input = PendingInput(released.clone());
            let ran = Arc::new(AtomicBool::new(false));
            let executed = ran.clone();
            let mut pending = spawn_read(&workers, move || {
                executed.store(true, Ordering::SeqCst);
                drop(input);
                Ok(())
            });
            if poll {
                assert!(futures::poll!(&mut pending).is_pending());
            }
            drop(pending);
            assert!(
                released.load(Ordering::SeqCst),
                "cancellation drops the waiting input"
            );
            assert!(!ran.load(Ordering::SeqCst), "unadmitted work never starts");
            assert_eq!(workers.slots.available_permits(), 0);
            drop(occupied);
            let next = spawn_read(&workers, || Ok(7));
            assert_eq!(
                tokio::time::timeout(std::time::Duration::from_secs(10), next)
                    .await
                    .unwrap()
                    .unwrap(),
                7
            );
            assert_eq!(workers.slots.available_permits(), 1);
        }
    }

    /// An admitted job stays charged while Tokio queues it behind another blocking job.
    #[test]
    fn blocking_read_slot_covers_the_executor_queue() {
        use std::time::Duration;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let (started, started_rx) = tokio::sync::oneshot::channel();
            let (release, release_rx) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            });
            tokio::time::timeout(Duration::from_secs(10), started_rx)
                .await
                .unwrap()
                .unwrap();
            let workers = ReadWorkerPool::new(1);
            let ran = Arc::new(AtomicBool::new(false));
            let executed = ran.clone();
            let result = spawn_read(&workers, move || {
                executed.store(true, Ordering::SeqCst);
                Ok(())
            });
            drop(result);
            assert!(!ran.load(Ordering::SeqCst));
            assert_eq!(
                workers.slots.available_permits(),
                0,
                "the queued job keeps its admission"
            );
            release.send(()).unwrap();
            let slot = tokio::time::timeout(
                Duration::from_secs(10),
                workers.slots.clone().acquire_owned(),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(ran.load(Ordering::SeqCst));
            drop(slot);
            blocker.await.unwrap();
        });
    }

    // `LocatorReadPermit` takes `zakura_rt`'s permit, which isn't tokio's in
    // the simulator build.
    #[cfg(not(zakura_sim))]
    #[tokio::test]
    async fn accepted_locator_keeps_permit_after_caller_drop_until_exit_or_panic() {
        for panic in [false, true] {
            let capacity = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
            let request = ReadRequest::HeaderLocator {
                permit: zakura_node_services::header_chain::LocatorReadPermit::new(
                    capacity.clone().try_acquire_owned().unwrap(),
                ),
            };
            let (started, started_rx) = tokio::sync::oneshot::channel();
            let (release, release_rx) = std::sync::mpsc::channel();
            let result = TimedSpan::new(
                CodeTimer::start_desc("locator_capacity_test"),
                tracing::Span::none(),
            )
            .spawn_blocking(ReadWorkerPool::new(1), move || {
                let ReadRequest::HeaderLocator { permit: _permit } = request else {
                    unreachable!();
                };
                started.send(()).unwrap();
                release_rx
                    .recv_timeout(std::time::Duration::from_secs(10))
                    .unwrap();
                assert!(!panic, "test accepted locator panic");
                Ok(())
            });
            tokio::time::timeout(std::time::Duration::from_secs(10), started_rx)
                .await
                .unwrap()
                .unwrap();
            drop(result);
            assert_eq!(capacity.available_permits(), 0);
            release.send(()).unwrap();
            let permit = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                capacity.clone().acquire_owned(),
            )
            .await
            .unwrap()
            .unwrap();
            drop(permit);
            assert_eq!(capacity.available_permits(), 1);
        }
    }
}

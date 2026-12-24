//! [`Chain`] implements a single non-finalized blockchain,
//! starting at the finalized tip.

use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    num::NonZeroU64,
    ops::{Deref, DerefMut, RangeBounds, RangeInclusive},
    sync::Arc,
};
use zakura_node_services::block_memory::TransactionHandle;

use chrono::{DateTime, Utc};
use tracing::instrument;

use zakura_chain::{
    amount::{Amount, NegativeAllowed, NonNegative},
    block::{self, BlockRef, Height},
    block_info::BlockInfo,
    history_tree::HistoryTree,
    ironwood, orchard,
    parallel::tree::NoteCommitmentTrees,
    parameters::{Network, NetworkUpgrade},
    primitives::Groth16Proof,
    recovery_tree::IronwoodRecoveryTree,
    sapling,
    serialization::ZcashSerialize as _,
    sprout,
    subtree::{NoteCommitmentSubtree, NoteCommitmentSubtreeData, NoteCommitmentSubtreeIndex},
    transaction::{self, Transaction::*},
    transparent,
    value_balance::ValueBalance,
    work::difficulty::PartialCumulativeWork,
};

use crate::{
    request::Treestate, service::check, ContextuallyVerifiedBlock, HashOrHeight, OutputLocation,
    TransactionLocation, ValidateContextError,
};

#[cfg(feature = "indexer")]
use crate::request::Spend;
use crate::service::finalized_state::{update_note_commitment_trees, ZakuraDb};

use self::{
    counted_set::CountedSet,
    height_map::HeightMap,
    index::{AddressBlockTransfers, AddressKey, BlockTransparentTransfers},
};
use super::{shared_map::PARTITIONS as SHARED_MAP_PARTITIONS, SharedMap};

/// The `tx_loc_by_hash` and `spent_utxos` partitions swept for each finalized root block.
///
/// Leaves at most `SHARED_MAP_PARTITIONS / FINALIZED_PARTITIONS_PER_ROOT` = 64 finalized
/// blocks' entries in those indexes, and copies at most 4/256 of each per finalized block.
const FINALIZED_PARTITIONS_PER_ROOT: usize = 4;

#[cfg(test)]
mod chunked_height_map_tests;
mod counted_set;
mod height_map;
#[cfg(feature = "internal-bench")]
pub use height_map::benchmark::{benchmark_height_map, HeightMapBenchmarkSample};
mod index;
#[cfg(feature = "internal-bench")]
mod snapshot_cycle_benchmark;
#[cfg(feature = "internal-bench")]
pub use snapshot_cycle_benchmark::{
    benchmark_chain_snapshot_cycle, ChainSnapshotBenchmarkConfig, ChainSnapshotBenchmarkSample,
};
#[cfg(feature = "internal-bench")]
mod transparent_index_benchmark;
#[cfg(feature = "internal-bench")]
pub use transparent_index_benchmark::{
    benchmark_transparent_indexes, benchmark_transparent_spend_check, AllocationProbe,
    TransparentIndexBenchmarkConfig, TransparentIndexBenchmarkSample,
};

/// A single non-finalized partial chain, from the child of the finalized tip,
/// to a non-finalized chain tip.
#[derive(Clone, Debug, Default)]
pub struct Chain {
    // Config
    //
    /// The configured network for this chain.
    network: Network,

    /// The internal state of this chain.
    inner: ChainInner,

    /// The operator's `preciousblock` preference for this chain's tip, with its call sequence.
    ///
    /// Local policy, not chain state, so it is not checked by [`Chain::eq_internal_state`].
    /// Only [`NonFinalizedState`](super::NonFinalizedState) sets it, from its per-block
    /// preferences, whenever it inserts the chain into the `chain_set`. Growing or forking the
    /// chain keeps the stored hash, which stops matching the tip, so a stale value never applies.
    precious: Option<(block::Hash, NonZeroU64)>,

    /// Whether this chain skips its partial transparent address index.
    ///
    /// Set when the finalized state doesn't build transparent address indexes, because address
    /// queries then fail before reading this chain, so its partial index would never be read.
    /// Forks and clones keep the setting.
    skips_transparent_address_index: bool,

    /// The first block of the Ironwood recovery tree, or `None` if this node does not build it.
    /// Forks and clones keep the setting.
    ironwood_recovery_start: Option<Height>,
}

/// Spending transaction id type when the `indexer` feature is selected.
#[cfg(feature = "indexer")]
pub(crate) type SpendingTransactionId = transaction::Hash;

/// Spending transaction id type when the `indexer` feature is not selected.
#[cfg(not(feature = "indexer"))]
pub(crate) type SpendingTransactionId = ();

/// The internal state of [`Chain`].
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct ChainInner {
    // Blocks, heights, hashes, and transaction locations
    //
    /// The contextually valid blocks which form this non-finalized partial chain, in height order.
    ///
    /// Blocks are immutable once pushed, so chain snapshots share each block record, and
    /// share the index itself in chunks: copying a chain does not visit every block.
    pub(crate) blocks: HeightMap<Arc<ContextuallyVerifiedBlock>>,

    /// An index of block heights for each block hash in `blocks`.
    pub(crate) height_by_hash: SharedMap<block::Hash, block::Height>,

    /// An index of [`TransactionLocation`]s for each transaction hash in `blocks`.
    ///
    /// Finalizing a root block leaves its entries here, so the chains sharing this index
    /// don't each copy it. [`Chain::transaction_location`] ignores them, and
    /// [`Chain::pop_root`] sweeps them out a few partitions at a time.
    pub(super) tx_loc_by_hash: SharedMap<transaction::Hash, TransactionLocation>,

    // Transparent outputs and spends
    //
    /// The spends of [`transparent::OutPoint`]s by `blocks`, including spent outputs created
    /// by earlier transactions or blocks in the chain.
    ///
    /// Like `tx_loc_by_hash`, this keeps finalized root blocks' entries until a sweep removes
    /// them. [`Chain::spent_utxo`] ignores them.
    pub(super) spent_utxos: SharedMap<transparent::OutPoint, ChainSpend>,

    /// The next `tx_loc_by_hash` and `spent_utxos` partition [`Chain::pop_root`] sweeps.
    finalized_entry_sweep: usize,

    // Note commitment trees
    //
    /// The Sprout note commitment tree for each anchor.
    /// This is required for interstitial states.
    ///
    /// When a chain is forked from the finalized tip, also contains the finalized tip root.
    /// This extra root is removed when the first non-finalized block is committed.
    pub(crate) sprout_trees_by_anchor:
        HashMap<sprout::tree::Root, Arc<sprout::tree::NoteCommitmentTree>>,
    /// The Sprout note commitment tree for each height.
    ///
    /// When a chain is forked from the finalized tip, also contains the finalized tip tree.
    /// This extra tree is removed when the first non-finalized block is committed.
    pub(crate) sprout_trees_by_height: HeightMap<Arc<sprout::tree::NoteCommitmentTree>>,

    /// The Sapling note commitment tree for each height.
    ///
    /// When a chain is forked from the finalized tip, also contains the finalized tip tree.
    /// This extra tree is removed when the first non-finalized block is committed.
    pub(crate) sapling_trees_by_height: HeightMap<Arc<sapling::tree::NoteCommitmentTree>>,

    /// The Orchard note commitment tree for each height.
    ///
    /// When a chain is forked from the finalized tip, also contains the finalized tip tree.
    /// This extra tree is removed when the first non-finalized block is committed.
    pub(crate) orchard_trees_by_height: HeightMap<Arc<orchard::tree::NoteCommitmentTree>>,

    /// The Ironwood note commitment tree for each height.
    ///
    /// When a chain is forked from the finalized tip, also contains the finalized tip tree.
    /// This extra tree is removed when the first non-finalized block is committed.
    pub(crate) ironwood_trees_by_height: HeightMap<Arc<ironwood::tree::NoteCommitmentTree>>,
    /// The Ironwood recovery tree after each block of this chain, from the first block that this
    /// node has it for. See `docs/design/pq-recovery-trees.md`.
    ///
    /// Until the first block of the chain is finalized, this can also hold the tree of its parent,
    /// which that block extends.
    pub(crate) ironwood_recovery_trees_by_height: HeightMap<Arc<IronwoodRecoveryTree>>,

    // History trees
    //
    /// The ZIP-221 history tree for each height, including all finalized blocks,
    /// and the non-finalized `blocks` below that height in this chain.
    ///
    /// When a chain is forked from the finalized tip, also contains the finalized tip tree.
    /// This extra tree is removed when the first non-finalized block is committed.
    pub(crate) history_trees_by_height: HeightMap<Arc<HistoryTree>>,

    // Anchors
    //
    /// The Sprout anchors created by `blocks`.
    ///
    /// When a chain is forked from the finalized tip, also contains the finalized tip root.
    /// This extra root is removed when the first non-finalized block is committed.
    pub(crate) sprout_anchors: CountedSet<sprout::tree::Root>,
    /// The Sprout anchors created by each block in `blocks`.
    ///
    /// When a chain is forked from the finalized tip, also contains the finalized tip root.
    /// This extra root is removed when the first non-finalized block is committed.
    pub(crate) sprout_anchors_by_height: HeightMap<sprout::tree::Root>,

    /// The Sapling anchors created by `blocks`.
    ///
    /// When a chain is forked from the finalized tip, also contains the finalized tip root.
    /// This extra root is removed when the first non-finalized block is committed.
    pub(crate) sapling_anchors: CountedSet<sapling::tree::Root>,
    /// The Sapling anchors created by each block in `blocks`.
    ///
    /// When a chain is forked from the finalized tip, also contains the finalized tip root.
    /// This extra root is removed when the first non-finalized block is committed.
    pub(crate) sapling_anchors_by_height: HeightMap<sapling::tree::Root>,
    /// A list of Sapling subtrees completed in the non-finalized state
    pub(crate) sapling_subtrees:
        BTreeMap<NoteCommitmentSubtreeIndex, NoteCommitmentSubtreeData<sapling_crypto::Node>>,

    /// The Orchard anchors created by `blocks`.
    ///
    /// When a chain is forked from the finalized tip, also contains the finalized tip root.
    /// This extra root is removed when the first non-finalized block is committed.
    pub(crate) orchard_anchors: CountedSet<orchard::tree::Root>,
    /// The Orchard anchors created by each block in `blocks`.
    ///
    /// When a chain is forked from the finalized tip, also contains the finalized tip root.
    /// This extra root is removed when the first non-finalized block is committed.
    pub(crate) orchard_anchors_by_height: HeightMap<orchard::tree::Root>,
    /// A list of Orchard subtrees completed in the non-finalized state
    pub(crate) orchard_subtrees:
        BTreeMap<NoteCommitmentSubtreeIndex, NoteCommitmentSubtreeData<orchard::tree::Node>>,

    /// A list of Ironwood subtrees completed in the non-finalized state.
    pub(crate) ironwood_subtrees:
        BTreeMap<NoteCommitmentSubtreeIndex, NoteCommitmentSubtreeData<ironwood::tree::Node>>,

    /// The Ironwood anchors created by `blocks`.
    ///
    /// When a chain is forked from the finalized tip, also contains the finalized tip root.
    /// This extra root is removed when the first non-finalized block is committed.
    pub(crate) ironwood_anchors: CountedSet<ironwood::tree::Root>,

    /// The Ironwood anchors created by each block in `blocks`.
    ///
    /// When a chain is forked from the finalized tip, also contains the finalized tip root.
    /// This extra root is removed when the first non-finalized block is committed.
    pub(crate) ironwood_anchors_by_height: HeightMap<ironwood::tree::Root>,

    // Nullifiers
    //
    /// The Sprout nullifiers revealed by `blocks` and, if the `indexer` feature is selected,
    /// the id of the transaction that revealed them.
    pub(crate) sprout_nullifiers: SharedMap<sprout::Nullifier, SpendingTransactionId>,
    /// The Sapling nullifiers revealed by `blocks` and, if the `indexer` feature is selected,
    /// the id of the transaction that revealed them.
    pub(crate) sapling_nullifiers: SharedMap<sapling::Nullifier, SpendingTransactionId>,
    /// The Orchard nullifiers revealed by `blocks` and, if the `indexer` feature is selected,
    /// the id of the transaction that revealed them.
    pub(crate) orchard_nullifiers: SharedMap<orchard::Nullifier, SpendingTransactionId>,
    /// The Ironwood nullifiers revealed by `blocks` and, if the `indexer` feature is selected,
    /// the id of the transaction that revealed them.
    pub(crate) ironwood_nullifiers: SharedMap<ironwood::Nullifier, SpendingTransactionId>,

    // Transparent Transfers
    // TODO: move to the transparent section
    //
    /// The transparent address index of each block in `blocks` with indexed transfers.
    ///
    /// Each block's index is built once and shared by every chain containing the block.
    pub(super) transparent_transfers_by_height: HeightMap<Arc<BlockTransparentTransfers>>,

    // Chain Work
    //
    /// The cumulative work represented by `blocks`.
    ///
    /// Since the best chain is determined by the largest cumulative work,
    /// the work represented by finalized blocks can be ignored,
    /// because they are common to all non-finalized chains.
    pub(super) partial_cumulative_work: PartialCumulativeWork,

    // Chain Pools
    //
    /// The chain value pool balances of the tip of this [`Chain`], including the block value pool
    /// changes from all finalized blocks, and the non-finalized blocks in this chain.
    ///
    /// When a new chain is created from the finalized tip, it is initialized with the finalized tip
    /// chain value pool balances.
    pub(crate) chain_value_pools: ValueBalance<NonNegative>,
    /// The block info after the given block height.
    pub(crate) block_info_by_height: HeightMap<BlockInfo>,
}

impl Chain {
    /// Create a new Chain with the given finalized tip trees and network.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        network: &Network,
        finalized_tip_height: Height,
        sprout_note_commitment_tree: Arc<sprout::tree::NoteCommitmentTree>,
        sapling_note_commitment_tree: Arc<sapling::tree::NoteCommitmentTree>,
        orchard_note_commitment_tree: Arc<orchard::tree::NoteCommitmentTree>,
        ironwood_note_commitment_tree: Arc<ironwood::tree::NoteCommitmentTree>,
        history_tree: Arc<HistoryTree>,
        finalized_tip_chain_value_pools: ValueBalance<NonNegative>,
    ) -> Self {
        let inner = ChainInner {
            blocks: Default::default(),
            height_by_hash: Default::default(),
            tx_loc_by_hash: Default::default(),
            spent_utxos: Default::default(),
            finalized_entry_sweep: 0,
            sprout_anchors: CountedSet::new(),
            sprout_anchors_by_height: Default::default(),
            sprout_trees_by_anchor: Default::default(),
            sprout_trees_by_height: Default::default(),
            sapling_anchors: CountedSet::new(),
            sapling_anchors_by_height: Default::default(),
            sapling_trees_by_height: Default::default(),
            sapling_subtrees: Default::default(),
            orchard_anchors: CountedSet::new(),
            orchard_anchors_by_height: Default::default(),
            orchard_trees_by_height: Default::default(),
            orchard_subtrees: Default::default(),
            ironwood_anchors: CountedSet::new(),
            ironwood_anchors_by_height: Default::default(),
            ironwood_trees_by_height: Default::default(),
            ironwood_recovery_trees_by_height: Default::default(),
            ironwood_subtrees: Default::default(),
            sprout_nullifiers: Default::default(),
            sapling_nullifiers: Default::default(),
            orchard_nullifiers: Default::default(),
            ironwood_nullifiers: Default::default(),
            transparent_transfers_by_height: Default::default(),
            partial_cumulative_work: Default::default(),
            history_trees_by_height: Default::default(),
            chain_value_pools: finalized_tip_chain_value_pools,
            block_info_by_height: Default::default(),
        };

        let mut chain = Self {
            network: network.clone(),
            inner,
            precious: None,
            skips_transparent_address_index: false,
            ironwood_recovery_start: None,
        };

        chain.add_sprout_tree_and_anchor(finalized_tip_height, sprout_note_commitment_tree);
        chain.add_sapling_tree_and_anchor(finalized_tip_height, sapling_note_commitment_tree);
        chain.add_orchard_tree_and_anchor(finalized_tip_height, orchard_note_commitment_tree);
        chain.add_ironwood_tree_and_anchor(finalized_tip_height, ironwood_note_commitment_tree);
        chain.add_history_tree(finalized_tip_height, history_tree);

        chain
    }

    /// Returns this chain with its partial transparent address index skipped if `skip` is true.
    ///
    /// Call this before pushing any blocks: a chain must index all of its blocks or none of them.
    pub(crate) fn skipping_transparent_address_index(mut self, skip: bool) -> Self {
        assert!(
            self.blocks.is_empty(),
            "the transparent address index setting must not change after blocks are pushed",
        );
        self.skips_transparent_address_index = skip;
        self
    }

    /// Returns this chain with an Ironwood recovery tree for each block that it adds, if this node
    /// builds the tree. If it doesn't, this never reads the stored tree.
    ///
    /// The trees continue the one in `finalized_state` at `finalized_tip`, which is the parent of
    /// this chain's first block. If the database does not have it yet, they are added later by
    /// [`Self::fill_ironwood_recovery_trees`].
    ///
    /// Call this before pushing any blocks.
    pub(crate) fn building_ironwood_recovery_tree(
        mut self,
        finalized_state: &ZakuraDb,
        finalized_tip: Height,
    ) -> Self {
        assert!(
            self.blocks.is_empty(),
            "the trees of blocks that were already pushed would be missing",
        );
        self.ironwood_recovery_start = finalized_state.ironwood_recovery_start();
        if self.ironwood_recovery_start.is_none() {
            return self;
        }
        if let Some(tree) = finalized_state.ironwood_recovery_tree(finalized_tip) {
            self.ironwood_recovery_trees_by_height
                .insert(finalized_tip, Arc::new(tree));
        }
        self
    }

    /// Is the internal state of `self` the same as `other`?
    ///
    /// [`Chain`] has custom [`Eq`] and [`Ord`] implementations based on proof of work,
    /// which are used to select the best chain. So we can't derive [`Eq`] for [`Chain`].
    ///
    /// Unlike the custom trait impls, this method returns `true` if the entire internal state
    /// of two chains is equal.
    ///
    /// If the internal states are different, it returns `false`,
    /// even if the blocks in the two chains are equal.
    ///
    /// Finalized entries that are still waiting for a sweep, and the sweep position, are
    /// ignored, because no lookup returns them.
    #[cfg(any(test, feature = "proptest-impl"))]
    pub fn eq_internal_state(&self, other: &Chain) -> bool {
        self.without_finalized_entries() == other.without_finalized_entries()
    }

    /// Returns a copy of the internal state with every finalized entry swept.
    #[cfg(any(test, feature = "proptest-impl"))]
    fn without_finalized_entries(&self) -> ChainInner {
        let mut inner = self.inner.clone();
        if let Some(root) = inner.blocks.first_key_value().map(|(height, _)| *height) {
            for partition in 0..SHARED_MAP_PARTITIONS {
                inner
                    .tx_loc_by_hash
                    .retain_partition(partition, |_, location| location.height >= root);
                inner
                    .spent_utxos
                    .retain_partition(partition, |_, spend| spend.height >= root);
            }
        }
        inner.finalized_entry_sweep = 0;
        inner
    }

    /// Push a contextually valid non-finalized block into this chain as the new tip.
    ///
    /// If the block is invalid, drops this chain, and returns an error.
    ///
    /// Note: a [`ContextuallyVerifiedBlock`] isn't actually contextually valid until
    /// [`Self::update_chain_tip_with`] returns success.
    #[instrument(level = "debug", skip(self, block), fields(block = %block.block))]
    pub fn push(mut self, block: ContextuallyVerifiedBlock) -> Result<Chain, ValidateContextError> {
        // update cumulative data members
        self.update_chain_tip_with(&block)?;

        tracing::debug!(block = %block.block, "adding block to chain");
        self.blocks.insert(block.height, Arc::new(block));

        Ok(self)
    }

    /// Replaces this prepared chain's tip block with the solved block it was prepared for.
    ///
    /// A proposal and the block mined from it share a parent and a transaction list, so every
    /// index this chain built from those transactions already describes `solved`. Only the four
    /// records that read the block header are rebuilt: the stored block, the index from block
    /// hash to height, the history tree entry, and the block info. The caller has checked that
    /// the two blocks agree on their parent, their transactions, and their difficulty threshold,
    /// so the cumulative work is unchanged as well.
    ///
    /// `parent_history_tree` is the history tree of this chain's parent, which the prepared tip's
    /// entry was built from.
    ///
    /// # Panics
    ///
    /// If `solved` is not at this chain's tip height, does not extend the prepared tip's parent,
    /// or claims a different difficulty threshold.
    pub(crate) fn finish_prepared_tip(
        mut self,
        solved: ContextuallyVerifiedBlock,
        parent_history_tree: &Arc<HistoryTree>,
    ) -> Result<Chain, ValidateContextError> {
        // Every field of `ChainInner` is named here, with no `..`, so adding a field is a
        // compile error until its author decides whether a solved header changes it. The four
        // rebuilt below come first; the rest are determined by the parent chain and the
        // transactions, which `solved` shares with the prepared tip.
        let ChainInner {
            blocks: _,
            height_by_hash: _,
            history_trees_by_height: _,
            block_info_by_height: _,

            tx_loc_by_hash: _,
            spent_utxos: _,
            finalized_entry_sweep: _,
            sprout_trees_by_anchor: _,
            sprout_trees_by_height: _,
            sapling_trees_by_height: _,
            orchard_trees_by_height: _,
            ironwood_trees_by_height: _,
            ironwood_recovery_trees_by_height: _,
            sprout_anchors: _,
            sprout_anchors_by_height: _,
            sapling_anchors: _,
            sapling_anchors_by_height: _,
            sapling_subtrees: _,
            orchard_anchors: _,
            orchard_anchors_by_height: _,
            orchard_subtrees: _,
            ironwood_subtrees: _,
            ironwood_anchors: _,
            ironwood_anchors_by_height: _,
            sprout_nullifiers: _,
            sapling_nullifiers: _,
            orchard_nullifiers: _,
            ironwood_nullifiers: _,
            transparent_transfers_by_height: _,
            partial_cumulative_work: _,
            chain_value_pools: _,
        } = &self.inner;

        let height = solved.height;
        assert_eq!(
            self.non_finalized_tip_height(),
            height,
            "a prepared chain is finished at its own tip, which the solved block replaces",
        );

        // The note commitment roots come from the transactions, so the prepared tip's roots are
        // also the solved block's. Read them before the tip block is replaced.
        let sapling_root = self.sapling_note_commitment_tree_for_tip().root();
        let orchard_root = self.orchard_note_commitment_tree_for_tip().root();
        let ironwood_root = self.ironwood_note_commitment_tree_for_tip().root();

        let prepared = self
            .blocks
            .remove(&height)
            .expect("the tip height indexes the prepared tip block");
        assert_eq!(
            solved.block.header().previous_block_hash,
            prepared.block.header().previous_block_hash,
            "a solved block extends the same parent as the proposal it was mined from",
        );
        assert_eq!(
            solved.block.header().difficulty_threshold,
            prepared.block.header().difficulty_threshold,
            "this keeps the chain's cumulative work, so the solved block must claim the \
             proposal's difficulty threshold",
        );

        let prepared_height = self.height_by_hash.remove(&prepared.hash);
        assert_eq!(
            prepared_height,
            Some(height),
            "a chain indexes the height of every block it holds",
        );
        let duplicate_height = self.height_by_hash.insert(solved.hash, height);
        assert_eq!(
            duplicate_height, None,
            "block heights must be unique within a single chain",
        );

        // The history tree leaf reads the block hash, time, and difficulty threshold, so the
        // prepared entry describes the proposal rather than the solved block. Rebuild it by
        // appending the solved block to the parent's tree, exactly as the chain update does.
        let mut history_tree = parent_history_tree.clone();
        Arc::make_mut(&mut history_tree)
            .push(
                &self.network,
                &solved.block,
                &sapling_root,
                &orchard_root,
                &ironwood_root,
            )
            .map_err(Arc::new)?;
        self.history_trees_by_height
            .insert(height, history_tree)
            .expect("a chain holds a history tree for every block it holds");

        // The block info is derived from the block, so it is derived again here from the solved
        // one, as the ordinary chain update does. Its chain value pool balances come from the
        // transactions, and its size comes out the same, because a proposal's placeholder
        // solution has the same encoded length as the solution that replaces it. Deriving it
        // again rather than carrying it over keeps that out of the reuse contract.
        let size = solved.block.zcash_serialized_size();
        // Cast is safe: a block that deserialized is far below the 2 MB block size limit, and a
        // serialized size that did not fit in a `u32` could not have been read from the network.
        let size = size as u32;
        let chain_value_pools = self.chain_value_pools;
        self.block_info_by_height
            .insert(height, BlockInfo::new(chain_value_pools, size))
            .expect("a chain holds the block info of every block it holds");

        self.blocks.insert(height, Arc::new(solved));

        // The preference belongs to a tip hash, and the tip hash has just changed.
        // `NonFinalizedState` sets this again from its own preferences when it inserts the chain.
        self.precious = None;

        Ok(self)
    }

    /// Pops the lowest height block of the non-finalized portion of a chain,
    /// and returns it with its associated treestate.
    #[instrument(level = "debug", skip(self))]
    pub(crate) fn pop_root(&mut self) -> (Arc<ContextuallyVerifiedBlock>, Treestate) {
        // Obtain the lowest height.
        let block_height = self.non_finalized_root_height();

        // Obtain the treestate associated with the block being finalized.
        let treestate = self
            .treestate(block_height.into())
            .expect("The treestate must be present for the root height.");

        if treestate.note_commitment_trees.sapling_subtree.is_some() {
            self.sapling_subtrees.pop_first();
        }

        if treestate.note_commitment_trees.orchard_subtree.is_some() {
            self.orchard_subtrees.pop_first();
        }

        if treestate.note_commitment_trees.ironwood_subtree.is_some() {
            self.ironwood_subtrees.pop_first();
        }

        // Remove the lowest height block from `self.blocks`.
        let block = self
            .blocks
            .remove(&block_height)
            .expect("only called while blocks is populated");

        // Update cumulative data members.
        self.revert_chain_with(block.as_ref(), RevertPosition::Root);
        self.sweep_finalized_entries();

        (block, treestate)
    }

    /// Removes finalized root blocks' entries from a few `tx_loc_by_hash` and `spent_utxos`
    /// partitions.
    ///
    /// A published snapshot shares these partitions, so removing an entry copies its
    /// partition. Sweeping a bounded number per finalized block keeps that copy small, and
    /// visits every partition every `SHARED_MAP_PARTITIONS / FINALIZED_PARTITIONS_PER_ROOT`
    /// finalized blocks.
    fn sweep_finalized_entries(&mut self) {
        let Some(root) = self.blocks.first_key_value().map(|(height, _)| *height) else {
            // An empty chain is dropped by its caller.
            return;
        };
        for _ in 0..FINALIZED_PARTITIONS_PER_ROOT {
            let partition = self.finalized_entry_sweep;
            self.finalized_entry_sweep = (partition + 1) % SHARED_MAP_PARTITIONS;
            self.tx_loc_by_hash
                .retain_partition(partition, |_, location| location.height >= root);
            self.spent_utxos
                .retain_partition(partition, |_, spend| spend.height >= root);
        }
    }

    /// Returns the block at the provided height and all of its descendant blocks.
    pub fn child_blocks(&self, block_height: &block::Height) -> Vec<ContextuallyVerifiedBlock> {
        self.blocks
            .range(*block_height..)
            .map(|(_h, b)| b.as_ref().clone())
            .collect()
    }

    /// Returns a new chain without the invalidated block or its descendants.
    pub fn invalidate_block(
        &self,
        block_hash: block::Hash,
    ) -> Option<(Self, Vec<ContextuallyVerifiedBlock>)> {
        let block_height = self.height_by_hash(block_hash)?;
        let mut new_chain = self.fork(block_hash)?;
        new_chain.pop_tip();
        Some((new_chain, self.child_blocks(&block_height)))
    }

    /// Returns the height of the chain root.
    pub fn non_finalized_root_height(&self) -> block::Height {
        self.blocks
            .first_key_value()
            .map(|(height, _)| *height)
            .expect("only called while blocks is populated")
    }

    /// Fork and return a chain at the block with the given `fork_tip`, if it is part of this
    /// chain. Otherwise, if this chain does not contain `fork_tip`, returns `None`.
    pub fn fork(&self, fork_tip: block::Hash) -> Option<Self> {
        if !self.height_by_hash.contains_key(&fork_tip) {
            return None;
        }

        let mut forked = self.clone();

        // Revert blocks above the fork
        while forked.non_finalized_tip_hash() != fork_tip {
            forked.pop_tip();
        }

        Some(forked)
    }

    /// Returns the operator's `preciousblock` preference stored on this chain.
    pub(super) fn precious(&self) -> Option<(block::Hash, NonZeroU64)> {
        self.precious
    }

    /// Stores the operator's `preciousblock` preference for this chain's tip.
    pub(super) fn set_precious(&mut self, precious: Option<(block::Hash, NonZeroU64)>) {
        self.precious = precious;
    }

    /// Returns the `preciousblock` sequence if it applies to the current tip, or zero.
    ///
    /// A later call has a higher sequence and wins equal-work ties against earlier ones.
    fn active_precedence(&self) -> u64 {
        self.precious
            .filter(|(hash, _)| *hash == self.non_finalized_tip_hash())
            .map_or(0, |(_, sequence)| sequence.get())
    }

    /// Returns the [`Network`] for this chain.
    pub fn network(&self) -> Network {
        self.network.clone()
    }

    /// Returns the [`ContextuallyVerifiedBlock`] with [`block::Hash`] or
    /// [`Height`], if it exists in this chain.
    pub fn block(&self, hash_or_height: HashOrHeight) -> Option<&ContextuallyVerifiedBlock> {
        let height =
            hash_or_height.height_or_else(|hash| self.height_by_hash.get(&hash).cloned())?;

        self.blocks.get(&height).map(Arc::as_ref)
    }

    /// Returns `true` if the transaction with `hash` is in this chain.
    ///
    /// Only reads the transaction index, so the transaction is not retained.
    pub fn contains_transaction(&self, hash: &transaction::Hash) -> bool {
        self.transaction_location(hash).is_some()
    }

    /// Returns the location of the transaction with `hash`, if it is in this chain.
    pub(crate) fn transaction_location(
        &self,
        hash: &transaction::Hash,
    ) -> Option<TransactionLocation> {
        self.tx_loc_by_hash
            .get(hash)
            .filter(|location| self.blocks.contains_key(&location.height))
            .copied()
    }

    /// Returns this chain's spend of `outpoint`, if a block in this chain spends it.
    ///
    /// Finalized spends are found in the finalized state instead.
    pub(crate) fn spent_utxo(
        &self,
        outpoint: &transparent::OutPoint,
    ) -> Option<&SpendingTransactionId> {
        self.spent_utxos
            .get(outpoint)
            .filter(|spend| self.blocks.contains_key(&spend.height))
            .map(|spend| &spend.spending_transaction)
    }

    /// Returns the [`Transaction`] with [`transaction::Hash`], if it exists in this chain.
    pub fn transaction(
        &self,
        hash: transaction::Hash,
    ) -> Option<(TransactionHandle, block::Height, DateTime<Utc>)> {
        self.transaction_location(&hash).map(|tx_loc| {
            (
                self.blocks[&tx_loc.height]
                    .block
                    .transaction(tx_loc.index.as_usize())
                    .expect("transaction location indexes its retained block"),
                tx_loc.height,
                self.blocks[&tx_loc.height].block.header().time,
            )
        })
    }

    /// Returns the [`transaction::Hash`] of the transaction at `location`,
    /// if a block in this chain contains it.
    pub fn transaction_hash_by_loc(
        &self,
        location: TransactionLocation,
    ) -> Option<transaction::Hash> {
        self.blocks
            .get(&location.height)?
            .transaction_hashes
            .get(location.index.as_usize())
            .copied()
    }

    /// Returns the [`transaction::Hash`]es in the block with `hash_or_height`,
    /// if it exists in this chain.
    ///
    /// Hashes are returned in block order.
    ///
    /// Returns `None` if the block is not found.
    pub fn transaction_hashes_for_block(
        &self,
        hash_or_height: HashOrHeight,
    ) -> Option<Arc<[transaction::Hash]>> {
        let transaction_hashes = self.block(hash_or_height)?.transaction_hashes.clone();

        Some(transaction_hashes)
    }

    /// Returns the [`block::Hash`] for `height`, if it exists in this chain.
    pub fn hash_by_height(&self, height: Height) -> Option<block::Hash> {
        let hash = self.blocks.get(&height)?.hash;

        Some(hash)
    }

    /// Returns the [`Height`] for `hash`, if it exists in this chain.
    pub fn height_by_hash(&self, hash: block::Hash) -> Option<Height> {
        self.height_by_hash.get(&hash).cloned()
    }

    /// Returns true is the chain contains the given block hash.
    /// Returns false otherwise.
    pub fn contains_block_hash(&self, hash: block::Hash) -> bool {
        self.height_by_hash.contains_key(&hash)
    }

    /// Returns true is the chain contains the given block height.
    /// Returns false otherwise.
    pub fn contains_block_height(&self, height: Height) -> bool {
        self.blocks.contains_key(&height)
    }

    /// Returns the non-finalized tip block height and hash.
    pub fn non_finalized_tip(&self) -> (Height, block::Hash) {
        (
            self.non_finalized_tip_height(),
            self.non_finalized_tip_hash(),
        )
    }

    /// Returns the non-finalized tip block height, hash, and total pool value balances.
    pub fn non_finalized_tip_with_value_balance(
        &self,
    ) -> (Height, block::Hash, ValueBalance<NonNegative>) {
        (
            self.non_finalized_tip_height(),
            self.non_finalized_tip_hash(),
            self.chain_value_pools,
        )
    }

    /// Returns the total pool balance after the block specified by
    /// [`HashOrHeight`], if it exists in the non-finalized [`Chain`].
    pub fn block_info(&self, hash_or_height: HashOrHeight) -> Option<BlockInfo> {
        let height =
            hash_or_height.height_or_else(|hash| self.height_by_hash.get(&hash).cloned())?;

        self.block_info_by_height.get(&height).cloned()
    }

    /// Returns the Sprout note commitment tree of the tip of this [`Chain`],
    /// including all finalized notes, and the non-finalized notes in this chain.
    ///
    /// If the chain is empty, instead returns the tree of the finalized tip,
    /// which was supplied in [`Chain::new()`]
    ///
    /// # Panics
    ///
    /// If this chain has no sprout trees. (This should be impossible.)
    pub fn sprout_note_commitment_tree_for_tip(&self) -> Arc<sprout::tree::NoteCommitmentTree> {
        self.sprout_trees_by_height
            .last_key_value()
            .expect("only called while sprout_trees_by_height is populated")
            .1
            .clone()
    }

    /// Returns the Sprout [`NoteCommitmentTree`](sprout::tree::NoteCommitmentTree) specified by
    /// a [`HashOrHeight`], if it exists in the non-finalized [`Chain`].
    pub fn sprout_tree(
        &self,
        hash_or_height: HashOrHeight,
    ) -> Option<Arc<sprout::tree::NoteCommitmentTree>> {
        let height =
            hash_or_height.height_or_else(|hash| self.height_by_hash.get(&hash).cloned())?;

        self.sprout_trees_by_height
            .range(..=height)
            .next_back()
            .map(|(_height, tree)| tree.clone())
    }

    /// Adds the Sprout `tree` to the tree and anchor indexes at `height`.
    ///
    /// `height` can be either:
    ///
    /// - the height of a new block that has just been added to the chain tip, or
    /// - the finalized tip height—the height of the parent of the first block of a new chain.
    ///
    /// Stores only the first tree in each series of identical trees.
    ///
    /// # Panics
    ///
    /// - If there's a tree already stored at `height`.
    /// - If there's an anchor already stored at `height`.
    fn add_sprout_tree_and_anchor(
        &mut self,
        height: Height,
        tree: Arc<sprout::tree::NoteCommitmentTree>,
    ) {
        // Having updated all the note commitment trees and nullifier sets in
        // this block, the roots of the note commitment trees as of the last
        // transaction are the anchor treestates of this block.
        //
        // Use the previously cached root which was calculated in parallel.
        let anchor = tree.root();
        trace!(?height, ?anchor, "adding sprout tree");

        // Add the new tree only if:
        //
        // - it differs from the previous one, or
        // - there's no previous tree.
        if height.is_min()
            || self
                .sprout_tree(height.previous().expect("prev height").into())
                .is_none_or(|prev_tree| prev_tree != tree)
        {
            assert_eq!(
                self.sprout_trees_by_height.insert(height, tree.clone()),
                None,
                "incorrect overwrite of sprout tree: trees must be reverted then inserted",
            );
        }

        // Store the root.
        assert_eq!(
            self.sprout_anchors_by_height.insert(height, anchor),
            None,
            "incorrect overwrite of sprout anchor: anchors must be reverted then inserted",
        );

        // Multiple inserts are expected here,
        // because the anchors only change if a block has shielded transactions.
        self.sprout_anchors.insert(anchor);
        self.sprout_trees_by_anchor.insert(anchor, tree);
    }

    /// Removes the Sprout tree and anchor indexes at `height`.
    ///
    /// `height` can be at two different [`RevertPosition`]s in the chain:
    ///
    /// - a tip block above a chain fork—only the tree and anchor at that height are removed, or
    /// - a root block—all trees and anchors at and below that height are removed, including
    ///   temporary finalized tip trees.
    ///
    ///   # Panics
    ///
    ///  - If the anchor being removed is not present.
    ///  - If there is no tree at `height`.
    fn remove_sprout_tree_and_anchor(&mut self, position: RevertPosition, height: Height) {
        let (removed_heights, highest_removed_tree) = if position == RevertPosition::Root {
            (
                // Remove all trees and anchors at or below the removed block.
                // This makes sure the temporary trees from finalized tip forks are removed.
                self.sprout_anchors_by_height
                    .range(..=height)
                    .map(|(index_height, _)| *index_height)
                    .collect(),
                // Cache the highest (rightmost) tree before its removal.
                self.sprout_tree(height.into()),
            )
        } else {
            // Just remove the reverted tip trees and anchors.
            // We don't need to cache the highest (rightmost) tree.
            (vec![height], None)
        };

        for height in &removed_heights {
            let anchor = self
                .sprout_anchors_by_height
                .remove(height)
                .expect("Sprout anchor must be present if block was added to chain");

            self.sprout_trees_by_height.remove(height);

            trace!(?height, ?position, ?anchor, "removing sprout tree");

            // Multiple removals are expected here,
            // because the anchors only change if a block has shielded transactions.
            assert!(
                self.sprout_anchors.remove(&anchor),
                "Sprout anchor must be present if block was added to chain"
            );
            if !self.sprout_anchors.contains(&anchor) {
                self.sprout_trees_by_anchor.remove(&anchor);
            }
        }

        // # Invariant
        //
        // The height following after the removed heights in a non-empty non-finalized state must
        // always have its tree.
        //
        // The loop above can violate the invariant, and if `position` is [`RevertPosition::Root`],
        // it will always violate the invariant. We restore the invariant by storing the highest
        // (rightmost) removed tree just above `height` if there is no tree at that height.
        if !self.is_empty() && height < self.non_finalized_tip_height() {
            let next_height = height
                .next()
                .expect("Zakura should never reach the max height in normal operation.");

            self.sprout_trees_by_height
                .entry(next_height)
                .or_insert_with(|| {
                    highest_removed_tree.expect("There should be a cached removed tree.")
                });
        }
    }

    /// Returns the Sapling note commitment tree of the tip of this [`Chain`],
    /// including all finalized notes, and the non-finalized notes in this chain.
    ///
    /// If the chain is empty, instead returns the tree of the finalized tip,
    /// which was supplied in [`Chain::new()`]
    ///
    /// # Panics
    ///
    /// If this chain has no sapling trees. (This should be impossible.)
    pub fn sapling_note_commitment_tree_for_tip(&self) -> Arc<sapling::tree::NoteCommitmentTree> {
        self.sapling_trees_by_height
            .last_key_value()
            .expect("only called while sapling_trees_by_height is populated")
            .1
            .clone()
    }

    /// Returns the Sapling [`NoteCommitmentTree`](sapling::tree::NoteCommitmentTree) specified
    /// by a [`HashOrHeight`], if it exists in the non-finalized [`Chain`].
    pub fn sapling_tree(
        &self,
        hash_or_height: HashOrHeight,
    ) -> Option<Arc<sapling::tree::NoteCommitmentTree>> {
        let height =
            hash_or_height.height_or_else(|hash| self.height_by_hash.get(&hash).cloned())?;

        self.sapling_trees_by_height
            .range(..=height)
            .next_back()
            .map(|(_height, tree)| tree.clone())
    }

    /// Returns the Sapling [`NoteCommitmentSubtree`] that was completed at a block with
    /// [`HashOrHeight`], if it exists in the non-finalized [`Chain`].
    ///
    /// # Concurrency
    ///
    /// This method should not be used to get subtrees in concurrent code by height,
    /// because the same heights in different chain forks can have different subtrees.
    pub fn sapling_subtree(
        &self,
        hash_or_height: HashOrHeight,
    ) -> Option<NoteCommitmentSubtree<sapling_crypto::Node>> {
        let height =
            hash_or_height.height_or_else(|hash| self.height_by_hash.get(&hash).cloned())?;

        self.sapling_subtrees
            .iter()
            .find(|(_index, subtree)| subtree.end_height == height)
            .map(|(index, subtree)| subtree.with_index(*index))
    }

    /// Returns a list of Sapling [`NoteCommitmentSubtree`]s in the provided range.
    ///
    /// Unlike the finalized state and `ReadRequest::SaplingSubtrees`, the returned subtrees
    /// can start after `start_index`. These subtrees are continuous up to the tip.
    ///
    /// There is no API for retrieving single subtrees by index, because it can accidentally be
    /// used to create an inconsistent list of subtrees after concurrent non-finalized and
    /// finalized updates.
    pub fn sapling_subtrees_in_range(
        &self,
        range: impl std::ops::RangeBounds<NoteCommitmentSubtreeIndex>,
    ) -> BTreeMap<NoteCommitmentSubtreeIndex, NoteCommitmentSubtreeData<sapling_crypto::Node>> {
        self.sapling_subtrees
            .range(range)
            .map(|(index, subtree)| (*index, *subtree))
            .collect()
    }

    /// Returns the Sapling [`NoteCommitmentSubtree`] if it was completed at the tip height.
    pub fn sapling_subtree_for_tip(&self) -> Option<NoteCommitmentSubtree<sapling_crypto::Node>> {
        if !self.is_empty() {
            let tip = self.non_finalized_tip_height();
            self.sapling_subtree(tip.into())
        } else {
            None
        }
    }

    /// Adds the Sapling `tree` to the tree and anchor indexes at `height`.
    ///
    /// `height` can be either:
    ///
    /// - the height of a new block that has just been added to the chain tip, or
    /// - the finalized tip height—the height of the parent of the first block of a new chain.
    ///
    /// Stores only the first tree in each series of identical trees.
    ///
    /// # Panics
    ///
    /// - If there's a tree already stored at `height`.
    /// - If there's an anchor already stored at `height`.
    fn add_sapling_tree_and_anchor(
        &mut self,
        height: Height,
        tree: Arc<sapling::tree::NoteCommitmentTree>,
    ) {
        let anchor = tree.root();
        trace!(?height, ?anchor, "adding sapling tree");

        // Add the new tree only if:
        //
        // - it differs from the previous one, or
        // - there's no previous tree.
        if height.is_min()
            || self
                .sapling_tree(height.previous().expect("prev height").into())
                .is_none_or(|prev_tree| prev_tree != tree)
        {
            assert_eq!(
                self.sapling_trees_by_height.insert(height, tree),
                None,
                "incorrect overwrite of sapling tree: trees must be reverted then inserted",
            );
        }

        // Store the root.
        assert_eq!(
            self.sapling_anchors_by_height.insert(height, anchor),
            None,
            "incorrect overwrite of sapling anchor: anchors must be reverted then inserted",
        );

        // Multiple inserts are expected here,
        // because the anchors only change if a block has shielded transactions.
        self.sapling_anchors.insert(anchor);
    }

    /// Removes the Sapling tree and anchor indexes at `height`.
    ///
    /// `height` can be at two different [`RevertPosition`]s in the chain:
    ///
    /// - a tip block above a chain fork—only the tree and anchor at that height are removed, or
    /// - a root block—all trees and anchors at and below that height are removed, including
    ///   temporary finalized tip trees.
    ///
    ///   # Panics
    ///
    ///  - If the anchor being removed is not present.
    ///  - If there is no tree at `height`.
    fn remove_sapling_tree_and_anchor(&mut self, position: RevertPosition, height: Height) {
        let (removed_heights, highest_removed_tree) = if position == RevertPosition::Root {
            (
                // Remove all trees and anchors at or below the removed block.
                // This makes sure the temporary trees from finalized tip forks are removed.
                self.sapling_anchors_by_height
                    .range(..=height)
                    .map(|(index_height, _)| *index_height)
                    .collect(),
                // Cache the highest (rightmost) tree before its removal.
                self.sapling_tree(height.into()),
            )
        } else {
            // Just remove the reverted tip trees and anchors.
            // We don't need to cache the highest (rightmost) tree.
            (vec![height], None)
        };

        for height in &removed_heights {
            let anchor = self
                .sapling_anchors_by_height
                .remove(height)
                .expect("Sapling anchor must be present if block was added to chain");

            self.sapling_trees_by_height.remove(height);

            trace!(?height, ?position, ?anchor, "removing sapling tree");

            // Multiple removals are expected here,
            // because the anchors only change if a block has shielded transactions.
            assert!(
                self.sapling_anchors.remove(&anchor),
                "Sapling anchor must be present if block was added to chain"
            );
        }

        // # Invariant
        //
        // The height following after the removed heights in a non-empty non-finalized state must
        // always have its tree.
        //
        // The loop above can violate the invariant, and if `position` is [`RevertPosition::Root`],
        // it will always violate the invariant. We restore the invariant by storing the highest
        // (rightmost) removed tree just above `height` if there is no tree at that height.
        if !self.is_empty() && height < self.non_finalized_tip_height() {
            let next_height = height
                .next()
                .expect("Zakura should never reach the max height in normal operation.");

            self.sapling_trees_by_height
                .entry(next_height)
                .or_insert_with(|| {
                    highest_removed_tree.expect("There should be a cached removed tree.")
                });
        }
    }

    /// Returns the Orchard note commitment tree of the tip of this [`Chain`],
    /// including all finalized notes, and the non-finalized notes in this chain.
    ///
    /// If the chain is empty, instead returns the tree of the finalized tip,
    /// which was supplied in [`Chain::new()`]
    ///
    /// # Panics
    ///
    /// If this chain has no orchard trees. (This should be impossible.)
    pub fn orchard_note_commitment_tree_for_tip(&self) -> Arc<orchard::tree::NoteCommitmentTree> {
        self.orchard_trees_by_height
            .last_key_value()
            .expect("only called while orchard_trees_by_height is populated")
            .1
            .clone()
    }

    /// Returns the Orchard
    /// [`NoteCommitmentTree`](orchard::tree::NoteCommitmentTree) specified by a
    /// [`HashOrHeight`], if it exists in the non-finalized [`Chain`].
    pub fn orchard_tree(
        &self,
        hash_or_height: HashOrHeight,
    ) -> Option<Arc<orchard::tree::NoteCommitmentTree>> {
        let height =
            hash_or_height.height_or_else(|hash| self.height_by_hash.get(&hash).cloned())?;

        self.orchard_trees_by_height
            .range(..=height)
            .next_back()
            .map(|(_height, tree)| tree.clone())
    }

    /// Returns the Orchard [`NoteCommitmentSubtree`] that was completed at a block with
    /// [`HashOrHeight`], if it exists in the non-finalized [`Chain`].
    ///
    /// # Concurrency
    ///
    /// This method should not be used to get subtrees in concurrent code by height,
    /// because the same heights in different chain forks can have different subtrees.
    pub fn orchard_subtree(
        &self,
        hash_or_height: HashOrHeight,
    ) -> Option<NoteCommitmentSubtree<orchard::tree::Node>> {
        let height =
            hash_or_height.height_or_else(|hash| self.height_by_hash.get(&hash).cloned())?;

        self.orchard_subtrees
            .iter()
            .find(|(_index, subtree)| subtree.end_height == height)
            .map(|(index, subtree)| subtree.with_index(*index))
    }

    /// Returns a list of Orchard [`NoteCommitmentSubtree`]s in the provided range.
    ///
    /// Unlike the finalized state and `ReadRequest::OrchardSubtrees`, the returned subtrees
    /// can start after `start_index`. These subtrees are continuous up to the tip.
    ///
    /// There is no API for retrieving single subtrees by index, because it can accidentally be
    /// used to create an inconsistent list of subtrees after concurrent non-finalized and
    /// finalized updates.
    pub fn orchard_subtrees_in_range(
        &self,
        range: impl std::ops::RangeBounds<NoteCommitmentSubtreeIndex>,
    ) -> BTreeMap<NoteCommitmentSubtreeIndex, NoteCommitmentSubtreeData<orchard::tree::Node>> {
        self.orchard_subtrees
            .range(range)
            .map(|(index, subtree)| (*index, *subtree))
            .collect()
    }

    /// Returns the Orchard [`NoteCommitmentSubtree`] if it was completed at the tip height.
    pub fn orchard_subtree_for_tip(&self) -> Option<NoteCommitmentSubtree<orchard::tree::Node>> {
        if !self.is_empty() {
            let tip = self.non_finalized_tip_height();
            self.orchard_subtree(tip.into())
        } else {
            None
        }
    }

    /// Returns the Ironwood note commitment tree for the tip.
    ///
    /// # Panics
    ///
    /// If this chain has no Ironwood trees. (This should be impossible.)
    pub fn ironwood_note_commitment_tree_for_tip(&self) -> Arc<ironwood::tree::NoteCommitmentTree> {
        self.ironwood_trees_by_height
            .last_key_value()
            .expect("only called while ironwood_trees_by_height is populated")
            .1
            .clone()
    }

    /// Returns the Ironwood [`NoteCommitmentTree`](ironwood::tree::NoteCommitmentTree)
    /// specified by a [`HashOrHeight`], if it exists in the non-finalized [`Chain`].
    pub fn ironwood_tree(
        &self,
        hash_or_height: HashOrHeight,
    ) -> Option<Arc<ironwood::tree::NoteCommitmentTree>> {
        let height =
            hash_or_height.height_or_else(|hash| self.height_by_hash.get(&hash).cloned())?;

        self.ironwood_trees_by_height
            .range(..=height)
            .next_back()
            .map(|(_height, tree)| tree.clone())
    }

    /// Returns the Ironwood [`NoteCommitmentSubtree`] that was completed at a
    /// block with [`HashOrHeight`], if it exists in the non-finalized [`Chain`].
    pub fn ironwood_subtree(
        &self,
        hash_or_height: HashOrHeight,
    ) -> Option<NoteCommitmentSubtree<ironwood::tree::Node>> {
        let height =
            hash_or_height.height_or_else(|hash| self.height_by_hash.get(&hash).cloned())?;

        self.ironwood_subtrees
            .iter()
            .find(|(_index, subtree)| subtree.end_height == height)
            .map(|(index, subtree)| subtree.with_index(*index))
    }

    /// Returns a list of Ironwood [`NoteCommitmentSubtree`]s in the provided range.
    ///
    /// Unlike the finalized state and `ReadRequest::IronwoodSubtrees`, the returned subtrees
    /// can start after `start_index`. These subtrees are continuous up to the tip.
    ///
    /// There is no API for retrieving single subtrees by index, because it can accidentally be
    /// used to create an inconsistent list of subtrees after concurrent non-finalized and
    /// finalized updates.
    pub fn ironwood_subtrees_in_range(
        &self,
        range: impl std::ops::RangeBounds<NoteCommitmentSubtreeIndex>,
    ) -> BTreeMap<NoteCommitmentSubtreeIndex, NoteCommitmentSubtreeData<ironwood::tree::Node>> {
        self.ironwood_subtrees
            .range(range)
            .map(|(index, subtree)| (*index, *subtree))
            .collect()
    }

    /// Returns the Ironwood [`NoteCommitmentSubtree`] if it was completed at the tip height.
    pub fn ironwood_subtree_for_tip(&self) -> Option<NoteCommitmentSubtree<ironwood::tree::Node>> {
        if !self.is_empty() {
            let tip = self.non_finalized_tip_height();
            self.ironwood_subtree(tip.into())
        } else {
            None
        }
    }

    /// Adds the Orchard `tree` to the tree and anchor indexes at `height`.
    ///
    /// `height` can be either:
    ///
    /// - the height of a new block that has just been added to the chain tip, or
    /// - the finalized tip height—the height of the parent of the first block of a new chain.
    ///
    /// Stores only the first tree in each series of identical trees.
    ///
    /// # Panics
    ///
    /// - If there's a tree already stored at `height`.
    /// - If there's an anchor already stored at `height`.
    fn add_orchard_tree_and_anchor(
        &mut self,
        height: Height,
        tree: Arc<orchard::tree::NoteCommitmentTree>,
    ) {
        // Having updated all the note commitment trees and nullifier sets in
        // this block, the roots of the note commitment trees as of the last
        // transaction are the anchor treestates of this block.
        //
        // Use the previously cached root which was calculated in parallel.
        let anchor = tree.root();
        trace!(?height, ?anchor, "adding orchard tree");

        // Add the new tree only if:
        //
        // - it differs from the previous one, or
        // - there's no previous tree.
        if height.is_min()
            || self
                .orchard_tree(height.previous().expect("prev height").into())
                .is_none_or(|prev_tree| prev_tree != tree)
        {
            assert_eq!(
                self.orchard_trees_by_height.insert(height, tree),
                None,
                "incorrect overwrite of orchard tree: trees must be reverted then inserted",
            );
        }

        // Store the root.
        assert_eq!(
            self.orchard_anchors_by_height.insert(height, anchor),
            None,
            "incorrect overwrite of orchard anchor: anchors must be reverted then inserted",
        );

        // Multiple inserts are expected here,
        // because the anchors only change if a block has shielded transactions.
        self.orchard_anchors.insert(anchor);
    }

    /// Inserts an Ironwood tree and anchor at `height`.
    ///
    /// # Panics
    ///
    /// - If there's a tree already stored at `height`.
    /// - If there's an anchor already stored at `height`.
    fn add_ironwood_tree_and_anchor(
        &mut self,
        height: Height,
        tree: Arc<ironwood::tree::NoteCommitmentTree>,
    ) {
        let anchor = tree.root();
        trace!(?height, ?anchor, "adding ironwood tree");

        if height.is_min()
            || self
                .ironwood_tree(height.previous().expect("prev height").into())
                .is_none_or(|prev_tree| prev_tree != tree)
        {
            assert_eq!(
                self.ironwood_trees_by_height.insert(height, tree),
                None,
                "incorrect overwrite of ironwood tree: trees must be reverted then inserted",
            );
        }

        assert_eq!(
            self.ironwood_anchors_by_height.insert(height, anchor),
            None,
            "incorrect overwrite of ironwood anchor: anchors must be reverted then inserted",
        );

        self.ironwood_anchors.insert(anchor);
    }

    /// Adds the Ironwood recovery tree after `block` at `height`, if this node builds the tree and
    /// this chain has the tree of the previous block.
    fn add_ironwood_recovery_tree(&mut self, height: Height, block: &BlockRef) {
        let Some(start) = self.ironwood_recovery_start else {
            return;
        };
        let previous = if height == start {
            Arc::default()
        } else {
            let previous = height.previous().ok();
            let Some(tree) =
                previous.and_then(|height| self.ironwood_recovery_trees_by_height.get(&height))
            else {
                return;
            };
            tree.clone()
        };

        let mut tree = IronwoodRecoveryTree::clone(&previous);
        match tree.append_block(block) {
            Ok(added) => {
                // Blocks without notes share the tree of the block before them.
                let tree = if added > 0 { Arc::new(tree) } else { previous };
                self.ironwood_recovery_trees_by_height.insert(height, tree);
            }
            // The chain goes on without the tree, which never affects whether a block is valid.
            Err(error) => tracing::error!(
                ?height,
                %error,
                "a non-finalized block does not fit in the Ironwood recovery tree"
            ),
        }
    }

    /// Returns whether this node builds the Ironwood recovery tree, but did not have the tree of
    /// the finalized chain when this chain's first block was pushed.
    pub(crate) fn lacks_ironwood_recovery_trees(&self) -> bool {
        let root = self.non_finalized_root_height();
        self.ironwood_recovery_start
            .is_some_and(|start| start <= root)
            && !self.ironwood_recovery_trees_by_height.contains_key(&root)
    }

    /// Adds the Ironwood recovery trees of every block in this chain, given the tree at the parent
    /// of its first block.
    pub(crate) fn fill_ironwood_recovery_trees(&mut self, finalized_tree: IronwoodRecoveryTree) {
        let parent = self
            .non_finalized_root_height()
            .previous()
            .expect("the genesis block is always finalized, so this chain has a parent");
        self.ironwood_recovery_trees_by_height
            .insert(parent, Arc::new(finalized_tree));

        let blocks = self.blocks.clone();
        for (height, block) in blocks.range(..) {
            self.add_ironwood_recovery_tree(*height, &block.block);
        }
    }

    /// Removes the Orchard tree and anchor indexes at `height`.
    ///
    /// `height` can be at two different [`RevertPosition`]s in the chain:
    ///
    /// - a tip block above a chain fork—only the tree and anchor at that height are removed, or
    /// - a root block—all trees and anchors at and below that height are removed, including
    ///   temporary finalized tip trees.
    ///
    ///   # Panics
    ///
    ///  - If the anchor being removed is not present.
    ///  - If there is no tree at `height`.
    fn remove_orchard_tree_and_anchor(&mut self, position: RevertPosition, height: Height) {
        let (removed_heights, highest_removed_tree) = if position == RevertPosition::Root {
            (
                // Remove all trees and anchors at or below the removed block.
                // This makes sure the temporary trees from finalized tip forks are removed.
                self.orchard_anchors_by_height
                    .range(..=height)
                    .map(|(index_height, _)| *index_height)
                    .collect(),
                // Cache the highest (rightmost) tree before its removal.
                self.orchard_tree(height.into()),
            )
        } else {
            // Just remove the reverted tip trees and anchors.
            // We don't need to cache the highest (rightmost) tree.
            (vec![height], None)
        };

        for height in &removed_heights {
            let anchor = self
                .orchard_anchors_by_height
                .remove(height)
                .expect("Orchard anchor must be present if block was added to chain");

            self.orchard_trees_by_height.remove(height);

            trace!(?height, ?position, ?anchor, "removing orchard tree");

            // Multiple removals are expected here,
            // because the anchors only change if a block has shielded transactions.
            assert!(
                self.orchard_anchors.remove(&anchor),
                "Orchard anchor must be present if block was added to chain"
            );
        }

        // # Invariant
        //
        // The height following after the removed heights in a non-empty non-finalized state must
        // always have its tree.
        //
        // The loop above can violate the invariant, and if `position` is [`RevertPosition::Root`],
        // it will always violate the invariant. We restore the invariant by storing the highest
        // (rightmost) removed tree just above `height` if there is no tree at that height.
        if !self.is_empty() && height < self.non_finalized_tip_height() {
            let next_height = height
                .next()
                .expect("Zakura should never reach the max height in normal operation.");

            self.orchard_trees_by_height
                .entry(next_height)
                .or_insert_with(|| {
                    highest_removed_tree.expect("There should be a cached removed tree.")
                });
        }
    }

    /// Removes the Ironwood tree and anchor indexes at `height`.
    fn remove_ironwood_tree_and_anchor(&mut self, position: RevertPosition, height: Height) {
        let (removed_heights, highest_removed_tree) = if position == RevertPosition::Root {
            (
                // Remove all trees and anchors at or below the removed block.
                // This makes sure the temporary trees from finalized tip forks are removed.
                self.ironwood_anchors_by_height
                    .range(..=height)
                    .map(|(index_height, _)| *index_height)
                    .collect(),
                // Cache the highest (rightmost) tree before its removal.
                self.ironwood_tree(height.into()),
            )
        } else {
            // Just remove the reverted tip trees and anchors.
            // We don't need to cache the highest (rightmost) tree.
            (vec![height], None)
        };

        for height in &removed_heights {
            let anchor = self
                .ironwood_anchors_by_height
                .remove(height)
                .expect("Ironwood anchor must be present if block was added to chain");

            self.ironwood_trees_by_height.remove(height);

            trace!(?height, ?position, ?anchor, "removing ironwood tree");

            // Multiple removals are expected here,
            // because the anchors only change if a block has shielded transactions.
            assert!(
                self.ironwood_anchors.remove(&anchor),
                "Ironwood anchor must be present if block was added to chain"
            );
        }

        // # Invariant
        //
        // The height following after the removed heights in a non-empty non-finalized state must
        // always have its tree.
        //
        // The loop above can violate the invariant, and if `position` is [`RevertPosition::Root`],
        // it will always violate the invariant. We restore the invariant by storing the highest
        // (rightmost) removed tree just above `height` if there is no tree at that height.
        if !self.is_empty() && height < self.non_finalized_tip_height() {
            let next_height = height
                .next()
                .expect("Zakura should never reach the max height in normal operation.");

            self.ironwood_trees_by_height
                .entry(next_height)
                .or_insert_with(|| {
                    highest_removed_tree.expect("There should be a cached removed tree.")
                });
        }
    }

    /// Returns the History tree of the tip of this [`Chain`],
    /// including all finalized blocks, and the non-finalized blocks below the chain tip.
    ///
    /// If the chain is empty, instead returns the tree of the finalized tip,
    /// which was supplied in [`Chain::new()`]
    ///
    /// # Panics
    ///
    /// If this chain has no history trees. (This should be impossible.)
    pub fn history_block_commitment_tree(&self) -> Arc<HistoryTree> {
        self.history_trees_by_height
            .last_key_value()
            .expect("only called while history_trees_by_height is populated")
            .1
            .clone()
    }

    /// Returns the [`HistoryTree`] specified by a [`HashOrHeight`], if it
    /// exists in the non-finalized [`Chain`].
    pub fn history_tree(&self, hash_or_height: HashOrHeight) -> Option<Arc<HistoryTree>> {
        let height =
            hash_or_height.height_or_else(|hash| self.height_by_hash.get(&hash).cloned())?;

        self.history_trees_by_height.get(&height).cloned()
    }

    /// Add the History `tree` to the history tree index at `height`.
    ///
    /// `height` can be either:
    /// - the height of a new block that has just been added to the chain tip, or
    /// - the finalized tip height: the height of the parent of the first block of a new chain.
    fn add_history_tree(&mut self, height: Height, tree: Arc<HistoryTree>) {
        // The history tree commits to all the blocks before this block.
        //
        // Use the previously cached root which was calculated in parallel.
        trace!(?height, "adding history tree");

        assert_eq!(
            self.history_trees_by_height.insert(height, tree),
            None,
            "incorrect overwrite of history tree: trees must be reverted then inserted",
        );
    }

    /// Remove the History tree index at `height`.
    ///
    /// `height` can be at two different [`RevertPosition`]s in the chain:
    /// - a tip block above a chain fork: only that height is removed, or
    /// - a root block: all trees below that height are removed,
    ///   including temporary finalized tip trees.
    fn remove_history_tree(&mut self, position: RevertPosition, height: Height) {
        trace!(?height, ?position, "removing history tree");

        if position == RevertPosition::Root {
            // Remove all trees at or below the reverted root block.
            // This makes sure the temporary trees from finalized tip forks are removed.
            self.history_trees_by_height.remove_through(height);
        } else {
            // Just remove the reverted tip tree.
            self.history_trees_by_height
                .remove(&height)
                .expect("History tree must be present if block was added to chain");
        }
    }

    fn treestate(&self, hash_or_height: HashOrHeight) -> Option<Treestate> {
        let sprout_tree = self.sprout_tree(hash_or_height)?;
        let sapling_tree = self.sapling_tree(hash_or_height)?;
        let orchard_tree = self.orchard_tree(hash_or_height)?;
        let ironwood_tree = self.ironwood_tree(hash_or_height)?;
        let history_tree = self.history_tree(hash_or_height)?;
        let sapling_subtree = self.sapling_subtree(hash_or_height);
        let orchard_subtree = self.orchard_subtree(hash_or_height);
        let ironwood_subtree = self.ironwood_subtree(hash_or_height);

        Some(Treestate::new(
            sprout_tree,
            sapling_tree,
            orchard_tree,
            ironwood_tree,
            sapling_subtree,
            orchard_subtree,
            ironwood_subtree,
            history_tree,
        ))
    }

    /// Returns the block hash of the tip block.
    pub fn non_finalized_tip_hash(&self) -> block::Hash {
        self.blocks
            .last_key_value()
            .map(|(_, block)| block)
            .expect("only called while blocks is populated")
            .hash
    }

    /// Returns the non-finalized root block hash and height.
    pub fn non_finalized_root(&self) -> (block::Hash, block::Height) {
        (
            self.non_finalized_root_hash(),
            self.non_finalized_root_height(),
        )
    }

    /// Returns the block hash of the non-finalized root block.
    pub fn non_finalized_root_hash(&self) -> block::Hash {
        self.blocks
            .first_key_value()
            .map(|(_, block)| block)
            .expect("only called while blocks is populated")
            .hash
    }

    /// Remove the highest height block of the non-finalized portion of a chain.
    fn pop_tip(&mut self) {
        let block_height = self.non_finalized_tip_height();

        let block = self
            .blocks
            .remove(&block_height)
            .expect("only called while blocks is populated");

        // If the popped block completed a Sapling, Orchard, or Ironwood subtree, remove the corresponding
        // subtree from this chain too. Subtrees are inserted by `push` keyed by the highest subtree
        // index, so the last entry's `end_height` matches the popped block iff a subtree was
        // completed at that height.
        if self
            .sapling_subtrees
            .last_key_value()
            .is_some_and(|(_, subtree)| subtree.end_height == block_height)
        {
            self.sapling_subtrees.pop_last();
        }
        if self
            .orchard_subtrees
            .last_key_value()
            .is_some_and(|(_, subtree)| subtree.end_height == block_height)
        {
            self.orchard_subtrees.pop_last();
        }
        if self
            .ironwood_subtrees
            .last_key_value()
            .is_some_and(|(_, subtree)| subtree.end_height == block_height)
        {
            self.ironwood_subtrees.pop_last();
        }

        assert!(
            !self.blocks.is_empty(),
            "Non-finalized chains must have at least one block to be valid"
        );

        self.revert_chain_with(block.as_ref(), RevertPosition::Tip);
    }

    /// Return the non-finalized tip height for this chain.
    ///
    /// # Panics
    ///
    /// Panics if called while the chain is empty,
    /// or while the chain is updating its internal state with the first block.
    pub fn non_finalized_tip_height(&self) -> block::Height {
        self.max_block_height()
            .expect("only called while blocks is populated")
    }

    /// Return the non-finalized tip height for this chain,
    /// or `None` if `self.blocks` is empty.
    fn max_block_height(&self) -> Option<block::Height> {
        self.blocks.last_key_value().map(|(height, _)| *height)
    }

    /// Return the non-finalized tip block for this chain,
    /// or `None` if `self.blocks` is empty.
    pub fn tip_block(&self) -> Option<&ContextuallyVerifiedBlock> {
        self.blocks
            .last_key_value()
            .map(|(_, block)| block.as_ref())
    }

    /// Returns true if the non-finalized part of this chain is empty.
    pub fn is_empty(&self) -> bool {
        self.blocks.is_empty()
    }

    /// Returns the non-finalized length of this chain.
    pub fn len(&self) -> usize {
        self.blocks.len()
    }

    /// Returns the unspent transaction outputs (UTXOs) in this non-finalized chain.
    ///
    /// Callers should also check the finalized state for available UTXOs.
    /// If UTXOs remain unspent when a block is finalized, they are stored in the finalized state,
    /// and removed from the relevant chain(s).
    #[cfg(test)]
    pub fn unspent_utxos(&self) -> HashMap<transparent::OutPoint, transparent::OrderedUtxo> {
        self.blocks
            .values()
            .flat_map(|block| block.new_outputs.iter())
            .filter(|(outpoint, _)| self.spent_utxo(outpoint).is_none())
            .map(|(outpoint, utxo)| (*outpoint, utxo.clone()))
            .collect()
    }

    /// Returns the [`transparent::Utxo`] pointed to by the given
    /// [`transparent::OutPoint`] if it was created by this chain.
    ///
    /// UTXOs are returned regardless of whether they have been spent.
    pub fn created_utxo(&self, outpoint: &transparent::OutPoint) -> Option<transparent::Utxo> {
        self.created_ordered_utxo(outpoint)
            .map(|utxo| utxo.utxo.clone())
    }

    /// Looks up an output in its retained block, including outputs already spent in this chain.
    ///
    /// Snapshots share the block's immutable output map. The transaction index locates
    /// that map without maintaining another copy of every output in the chain.
    pub(crate) fn created_ordered_utxo(
        &self,
        outpoint: &transparent::OutPoint,
    ) -> Option<&transparent::OrderedUtxo> {
        let location = self.tx_loc_by_hash.get(&outpoint.hash)?;
        // A location without a block is a finalized entry waiting for a sweep, as in
        // `transaction_location`. Reading the block checks that with the same lookup.
        self.blocks.get(&location.height)?.new_outputs.get(outpoint)
    }

    /// Returns the [`Hash`](transaction::Hash) of the transaction that spent an output at
    /// the provided [`transparent::OutPoint`] or revealed the provided nullifier, if it exists
    /// and is spent or revealed by this chain.
    #[cfg(feature = "indexer")]
    pub fn spending_transaction_hash(&self, spend: &Spend) -> Option<transaction::Hash> {
        match spend {
            Spend::OutPoint(outpoint) => self.spent_utxo(outpoint),
            Spend::Sprout(nullifier) => self.sprout_nullifiers.get(nullifier),
            Spend::Sapling(nullifier) => self.sapling_nullifiers.get(nullifier),
            Spend::Orchard(nullifier) => self.orchard_nullifiers.get(nullifier),
            Spend::Ironwood(nullifier) => self.ironwood_nullifiers.get(nullifier),
        }
        .cloned()
    }

    // Address index queries

    /// Returns the transparent transfers for `addresses` in this chain's blocks within
    /// `heights`, with the height of each block.
    fn address_transfers(
        &self,
        addresses: &HashSet<transparent::Address>,
        heights: impl RangeBounds<Height>,
    ) -> Vec<(Height, &AddressBlockTransfers)> {
        // Each block's index is a separate map, so hash the addresses once for all of them.
        let addresses: Vec<_> = addresses.iter().copied().map(AddressKey::new).collect();
        let mut found = Vec::new();
        for (height, transfers) in self.transparent_transfers_by_height.range(heights) {
            found.extend(
                addresses
                    .iter()
                    .filter_map(|address| transfers.get(address))
                    .map(|transfers| (*height, transfers)),
            );
        }
        found
    }

    /// Returns a tuple of the transparent balance change and the total received funds for
    /// `addresses` in this chain's blocks at or above `from`.
    ///
    /// If the balance doesn't change for any of the addresses, returns zero.
    ///
    /// # Correctness
    ///
    /// Callers should apply this balance change to the finalized state balance for `addresses`.
    ///
    /// The total balance will only be correct if `from` is the child of the finalized tip the
    /// balance was read at, and this chain contains that height.
    pub fn partial_transparent_balance_change(
        &self,
        addresses: &HashSet<transparent::Address>,
        from: Height,
    ) -> (Amount<NegativeAllowed>, u64) {
        sum_balance_changes(self.address_transfers(addresses, from..))
    }

    /// Returns the transparent UTXO changes for `addresses` in this non-finalized chain.
    ///
    /// If the UTXOs don't change for any of the addresses, returns empty lists.
    ///
    /// # Correctness
    ///
    /// Callers should apply these non-finalized UTXO changes to the finalized state UTXOs.
    ///
    /// The UTXOs will only be correct if the non-finalized chain matches or overlaps with
    /// the finalized state.
    ///
    /// Specifically, a block in the partial chain must be a child block of the finalized tip.
    /// (But the child block does not have to be the partial chain root.)
    pub fn partial_transparent_utxo_changes(
        &self,
        addresses: &HashSet<transparent::Address>,
    ) -> (
        BTreeMap<OutputLocation, transparent::Output>,
        BTreeSet<OutputLocation>,
    ) {
        let transfers = self.address_transfers(addresses, ..);
        let created_utxos = transfers
            .iter()
            .flat_map(|(height, transfers)| {
                transfers
                    .created(self.blocks[height].block.view())
                    .map(|(location, output)| (location, output.clone()))
            })
            .collect();

        let spent_utxos = transfers
            .iter()
            .flat_map(|(_, transfers)| transfers.spent())
            .copied()
            .collect();

        (created_utxos, spent_utxos)
    }

    /// Returns the [`transaction::Hash`]es used by `addresses` to receive or spend funds,
    /// in the non-finalized chain, filtered using the `query_height_range`.
    ///
    /// If none of the addresses receive or spend funds in this partial chain, returns an empty list.
    ///
    /// # Correctness
    ///
    /// Callers should combine these non-finalized transactions with the finalized state transactions.
    ///
    /// The transaction IDs will only be correct if the non-finalized chain matches or overlaps with
    /// the finalized state.
    ///
    /// Specifically, a block in the partial chain must be a child block of the finalized tip.
    /// (But the child block does not have to be the partial chain root.)
    ///
    /// This condition does not apply if there is only one address.
    /// Since address transactions are only appended by blocks,
    /// and the finalized state query reads them in order,
    /// it is impossible to get inconsistent transactions for a single address.
    pub fn partial_transparent_tx_ids(
        &self,
        addresses: &HashSet<transparent::Address>,
        query_height_range: RangeInclusive<Height>,
    ) -> BTreeMap<TransactionLocation, transaction::Hash> {
        self.address_transfers(addresses, query_height_range)
            .into_iter()
            .flat_map(|(height, transfers)| {
                let block = &self.blocks[&height];
                transfers.transaction_indexes().map(move |index| {
                    (
                        TransactionLocation { height, index },
                        block.transaction_hashes[index.as_usize()],
                    )
                })
            })
            .collect()
    }

    // PQ key index queries

    /// Returns the transfers of the PQ coins locked to `keys` in this chain's blocks within
    /// `heights`, with the height of each block.
    fn pq_key_transfers(
        &self,
        keys: &HashSet<transparent::PqLock>,
        heights: impl RangeBounds<Height>,
    ) -> Vec<(Height, &AddressBlockTransfers)> {
        let mut found = Vec::new();
        for (height, transfers) in self.transparent_transfers_by_height.range(heights) {
            found.extend(
                keys.iter()
                    .filter_map(|key| transfers.get_pq(key))
                    .map(|transfers| (*height, transfers)),
            );
        }
        found
    }

    /// Returns the PQ UTXO changes for `keys` in this non-finalized chain: the PQ outputs it
    /// creates, and the locations of the PQ outputs it spends.
    ///
    /// # Correctness
    ///
    /// Callers should apply these changes to the finalized state UTXOs, under the same
    /// conditions as [`Self::partial_transparent_utxo_changes`].
    pub fn partial_pq_utxo_changes(
        &self,
        keys: &HashSet<transparent::PqLock>,
    ) -> (
        BTreeMap<OutputLocation, transparent::PqOutput>,
        BTreeSet<OutputLocation>,
    ) {
        let transfers = self.pq_key_transfers(keys, ..);
        let created_utxos = transfers
            .iter()
            .flat_map(|(height, transfers)| {
                transfers
                    .created_pq(self.blocks[height].block.view())
                    .map(|(location, output)| (location, *output))
            })
            .collect();

        let spent_utxos = transfers
            .iter()
            .flat_map(|(_, transfers)| transfers.spent())
            .copied()
            .collect();

        (created_utxos, spent_utxos)
    }

    /// Returns the balance change and the total received funds for `keys` in this chain's
    /// blocks at or above `from`.
    ///
    /// # Correctness
    ///
    /// Callers should apply this change to the finalized balance of `keys`, under the same
    /// conditions as [`Self::partial_transparent_balance_change`].
    pub fn partial_pq_key_balance_change(
        &self,
        keys: &HashSet<transparent::PqLock>,
        from: Height,
    ) -> (Amount<NegativeAllowed>, u64) {
        sum_balance_changes(self.pq_key_transfers(keys, from..))
    }

    /// Returns the [`transaction::Hash`]es that send to or spend from `keys` in this
    /// non-finalized chain, within `query_height_range`.
    ///
    /// # Correctness
    ///
    /// Callers should combine these transactions with the finalized state transactions, under
    /// the same conditions as [`Self::partial_transparent_tx_ids`].
    pub fn partial_pq_tx_ids(
        &self,
        keys: &HashSet<transparent::PqLock>,
        query_height_range: RangeInclusive<Height>,
    ) -> BTreeMap<TransactionLocation, transaction::Hash> {
        self.pq_key_transfers(keys, query_height_range)
            .into_iter()
            .flat_map(|(height, transfers)| {
                let block = &self.blocks[&height];
                transfers.transaction_indexes().map(move |index| {
                    (
                        TransactionLocation { height, index },
                        block.transaction_hashes[index.as_usize()],
                    )
                })
            })
            .collect()
    }

    /// Update the chain tip with the `contextually_valid` block,
    /// running note commitment tree updates in parallel with other updates.
    ///
    /// Used to implement `update_chain_tip_with::<ContextuallyVerifiedBlock>`.
    #[instrument(
        skip(self, contextually_valid),
        fields(height = ?contextually_valid.height, hash = %contextually_valid.hash)
    )]
    #[allow(clippy::unwrap_in_result)]
    fn update_chain_tip_with_block_parallel(
        &mut self,
        contextually_valid: &ContextuallyVerifiedBlock,
    ) -> Result<(), ValidateContextError> {
        let height = contextually_valid.height;

        // Prepare data for parallel execution
        let mut nct = NoteCommitmentTrees {
            sprout: self.sprout_note_commitment_tree_for_tip(),
            sapling: self.sapling_note_commitment_tree_for_tip(),
            sapling_subtree: self.sapling_subtree_for_tip(),
            orchard: self.orchard_note_commitment_tree_for_tip(),
            orchard_subtree: self.orchard_subtree_for_tip(),
            ironwood: self.ironwood_note_commitment_tree_for_tip(),
            ironwood_subtree: self.ironwood_subtree_for_tip(),
        };

        let mut tree_result = None;
        let mut partial_result = None;

        // Run 4 tasks in parallel:
        // - sprout, sapling, orchard, and Ironwood tree updates and root calculations
        // - the rest of the Chain updates
        rayon::in_place_scope_fifo(|scope| {
            // Spawn the other chain updates before updating the trees on this thread. The trees
            // run to completion here, so spawning afterwards would run the two in sequence.
            scope.spawn_fifo(|_scope| {
                partial_result =
                    Some(self.update_chain_tip_with_block_except_trees(contextually_valid));
            });

            // Spawns a separate rayon task for each note commitment tree
            tree_result = Some(update_note_commitment_trees(
                &mut nct,
                &contextually_valid.block.clone(),
            ));
        });

        tree_result.expect("scope has already finished")?;
        partial_result.expect("scope has already finished")?;

        // Update the note commitment trees in the chain.
        self.add_sprout_tree_and_anchor(height, nct.sprout);
        self.add_sapling_tree_and_anchor(height, nct.sapling);
        self.add_orchard_tree_and_anchor(height, nct.orchard);
        self.add_ironwood_tree_and_anchor(height, nct.ironwood);
        self.add_ironwood_recovery_tree(height, &contextually_valid.block);

        if let Some(subtree) = nct.sapling_subtree {
            self.sapling_subtrees
                .insert(subtree.index, subtree.into_data());
        }
        if let Some(subtree) = nct.orchard_subtree {
            self.orchard_subtrees
                .insert(subtree.index, subtree.into_data());
        }
        if let Some(subtree) = nct.ironwood_subtree {
            self.ironwood_subtrees
                .insert(subtree.index, subtree.into_data());
        }

        let sapling_root = self.sapling_note_commitment_tree_for_tip().root();
        let orchard_root = self.orchard_note_commitment_tree_for_tip().root();
        let ironwood_root = self.ironwood_note_commitment_tree_for_tip().root();

        // TODO: update the history trees in a rayon thread, if they show up in CPU profiles
        let mut history_tree = self.history_block_commitment_tree();
        let history_tree_mut = Arc::make_mut(&mut history_tree);
        history_tree_mut
            .push(
                &self.network,
                &contextually_valid.block,
                &sapling_root,
                &orchard_root,
                &ironwood_root,
            )
            .map_err(Arc::new)?;

        self.add_history_tree(height, history_tree);

        Ok(())
    }

    /// Update the chain tip with the `contextually_valid` block,
    /// except for the note commitment and history tree updates.
    ///
    /// Used to implement `update_chain_tip_with::<ContextuallyVerifiedBlock>`.
    #[instrument(
        skip(self, contextually_valid),
        fields(height = ?contextually_valid.height, hash = %contextually_valid.hash)
    )]
    #[allow(clippy::unwrap_in_result)]
    fn update_chain_tip_with_block_except_trees(
        &mut self,
        contextually_valid: &ContextuallyVerifiedBlock,
    ) -> Result<(), ValidateContextError> {
        let (block, hash, height, transaction_hashes, chain_value_pool_change) = (
            contextually_valid.block.view(),
            contextually_valid.hash,
            contextually_valid.height,
            &contextually_valid.transaction_hashes,
            &contextually_valid.chain_value_pool_change,
        );

        let block_work = block
            .header()
            .difficulty_threshold
            .to_work()
            .expect("work has already been validated");
        let partial_cumulative_work = self.partial_cumulative_work.checked_add(block_work).ok_or(
            ValidateContextError::CumulativeWorkOverflow {
                height,
                block_hash: hash,
            },
        )?;

        // add hash to height_by_hash
        let prior_height = self.height_by_hash.insert(hash, height);
        assert!(
            prior_height.is_none(),
            "block heights must be unique within a single chain"
        );

        // add work to partial cumulative work
        self.partial_cumulative_work = partial_cumulative_work;

        // for each transaction in block
        for (transaction_index, (transaction, transaction_hash)) in block
            .transactions()
            .zip(transaction_hashes.iter().cloned())
            .enumerate()
        {
            let (
                _transparent_inputs,
                joinsplit_data,
                sapling_shielded_data_per_spend_anchor,
                sapling_shielded_data_shared_anchor,
                orchard_shielded_data,
                ironwood_shielded_data,
            ) = match transaction {
                // The V6 arm that gives this slot its concrete type is cfg-gated.
                // Keep these `None`s typed so non-V6 builds can infer the tuple type.
                V4 {
                    inputs,
                    joinsplit_data,
                    sapling_shielded_data,
                    ..
                } => (
                    inputs,
                    joinsplit_data,
                    sapling_shielded_data,
                    &None,
                    &None,
                    None::<&ironwood::ShieldedData>,
                ),
                V5 {
                    inputs,
                    sapling_shielded_data,
                    orchard_shielded_data,
                    ..
                } => (
                    inputs,
                    &None,
                    &None,
                    sapling_shielded_data,
                    orchard_shielded_data,
                    None::<&ironwood::ShieldedData>,
                ),
                V6 {
                    inputs,
                    sapling_shielded_data,
                    orchard_shielded_data,
                    ironwood_shielded_data,
                    ..
                } => (
                    inputs,
                    &None,
                    &None,
                    sapling_shielded_data,
                    orchard_shielded_data,
                    ironwood_shielded_data.as_ref(),
                ),
                V7 {
                    inputs,
                    sapling_shielded_data,
                    orchard_shielded_data,
                    ironwood_shielded_data,
                    ..
                } => (
                    inputs,
                    &None,
                    &None,
                    sapling_shielded_data,
                    orchard_shielded_data,
                    ironwood_shielded_data.as_deref(),
                ),

                V1 { .. } | V2 { .. } | V3 { .. } => unreachable!(
                    "older transaction versions only exist in finalized blocks, because of the mandatory canopy checkpoint",
                ),
            };

            // Shielded-data updates run before the transparent updates and
            // the `tx_loc_by_hash` insert so that a duplicate transaction
            // (same hash → same nullifiers) is rejected with a clean
            // `Duplicate{Sprout|Sapling|Orchard|Ironwood}Nullifier` error by
            // the nullifier insertion helpers before reaching the
            // defense-in-depth assertions on `tx_loc_by_hash` and
            // `spent_utxos` below.
            {
                #[cfg(not(feature = "indexer"))]
                let transaction_hash = ();

                self.update_chain_tip_with(&(joinsplit_data, &transaction_hash))?;
                self.update_chain_tip_with(&(
                    sapling_shielded_data_per_spend_anchor,
                    &transaction_hash,
                ))?;
                self.update_chain_tip_with(&(
                    sapling_shielded_data_shared_anchor,
                    &transaction_hash,
                ))?;
                self.update_chain_tip_with(&(orchard_shielded_data, &transaction_hash))?;
                self.update_chain_tip_with(&(ironwood_shielded_data, &transaction_hash))?;
            }

            // add key `transaction.hash` and value `(height, tx_index)` to `tx_loc_by_hash`
            let transaction_location = TransactionLocation::from_usize(height, transaction_index);
            let prior_location = self
                .tx_loc_by_hash
                .insert(transaction_hash, transaction_location);
            // Only entries below the root are finalized residue. Entries from
            // earlier in this block are not in `blocks` yet, but are duplicates.
            assert!(
                prior_location.is_none_or(|prior| {
                    prior.height
                        < self
                            .blocks
                            .first_key_value()
                            .map_or(height, |(root, _)| *root)
                }),
                "transactions must be unique within a single chain"
            );

            // index the utxos this consumed, legacy and PQ
            self.update_chain_tip_with(&(transaction, &transaction_hash, height))?;
        }

        if !self.skips_transparent_address_index {
            let transfers = BlockTransparentTransfers::new(contextually_valid, &self.network);
            if !transfers.is_empty() {
                self.transparent_transfers_by_height
                    .insert(height, Arc::new(transfers));
            }
        }

        // update the chain value pool balances
        let size = block.zcash_serialized_size();
        self.update_chain_tip_with(&(*chain_value_pool_change, height, size))?;

        Ok(())
    }
}

impl Deref for Chain {
    type Target = ChainInner;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl DerefMut for Chain {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

/// Returns the net balance change and the total received funds of `transfers`.
///
/// The received total saturates at `u64::MAX`, as the finalized index does.
fn sum_balance_changes<'a>(
    transfers: impl IntoIterator<Item = (Height, &'a AddressBlockTransfers)>,
) -> (Amount<NegativeAllowed>, u64) {
    let (balance, received) =
        transfers
            .into_iter()
            .fold((0i128, 0u64), |(balance, received), (_, transfers)| {
                (
                    balance + i128::from(transfers.balance().zatoshis()),
                    received.saturating_add(transfers.received()),
                )
            });

    // Transfers between queried addresses or keys can temporarily count the same funds
    // twice. Constrain only the final net change, after those transfers cancel.
    (
        Amount::try_from(balance).expect("the net balance change is within the money supply"),
        received,
    )
}

/// The revert position being performed on a chain.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum RevertPosition {
    /// The chain root is being reverted via [`Chain::pop_root`], when a block
    /// is finalized.
    Root,

    /// The chain tip is being reverted via [`Chain::pop_tip`],
    /// when a chain is forked.
    Tip,
}

/// Helper trait to organize inverse operations done on the [`Chain`] type.
///
/// Used to overload update and revert methods, based on the type of the argument,
/// and the position of the removed block in the chain.
///
/// This trait was motivated by the length of the `push`, [`Chain::pop_root`],
/// and [`Chain::pop_tip`] functions, and fear that it would be easy to
/// introduce bugs when updating them, unless the code was reorganized to keep
/// related operations adjacent to each other.
pub(crate) trait UpdateWith<T> {
    /// When `T` is added to the chain tip,
    /// update [`Chain`] cumulative data members to add data that are derived from `T`.
    fn update_chain_tip_with(&mut self, _: &T) -> Result<(), ValidateContextError>;

    /// When `T` is removed from `position` in the chain,
    /// revert [`Chain`] cumulative data members to remove data that are derived from `T`.
    fn revert_chain_with(&mut self, _: &T, position: RevertPosition);
}

impl UpdateWith<ContextuallyVerifiedBlock> for Chain {
    #[instrument(
        skip(self, contextually_valid),
        fields(height = ?contextually_valid.height, hash = %contextually_valid.hash)
    )]
    #[allow(clippy::unwrap_in_result)]
    fn update_chain_tip_with(
        &mut self,
        contextually_valid: &ContextuallyVerifiedBlock,
    ) -> Result<(), ValidateContextError> {
        self.update_chain_tip_with_block_parallel(contextually_valid)
    }

    #[instrument(
        skip(self, contextually_valid),
        fields(height = ?contextually_valid.height, hash = %contextually_valid.hash)
    )]
    fn revert_chain_with(
        &mut self,
        contextually_valid: &ContextuallyVerifiedBlock,
        position: RevertPosition,
    ) {
        let (block, hash, height, transaction_hashes, chain_value_pool_change) = (
            contextually_valid.block.view(),
            contextually_valid.hash,
            contextually_valid.height,
            &contextually_valid.transaction_hashes,
            &contextually_valid.chain_value_pool_change,
        );

        // A finalized root's transparent entries stay until `sweep_finalized_entries`, so
        // reverting a large root doesn't copy every partition of every chain sharing it.
        let reverts_transparent_indexes = position == RevertPosition::Tip;

        self.transparent_transfers_by_height.remove(&height);

        // remove the blocks hash from `height_by_hash`
        assert!(
            self.height_by_hash.remove(&hash).is_some(),
            "hash must be present if block was added to chain"
        );

        // TODO: move this to a Work or block header UpdateWith.revert...()?
        // remove work from partial_cumulative_work
        let block_work = block
            .header()
            .difficulty_threshold
            .to_work()
            .expect("work has already been validated");
        self.partial_cumulative_work -= block_work;

        // for each transaction in block
        for (transaction, transaction_hash) in block.transactions().zip(transaction_hashes.iter()) {
            let (
                _transparent_inputs,
                joinsplit_data,
                sapling_shielded_data_per_spend_anchor,
                sapling_shielded_data_shared_anchor,
                orchard_shielded_data,
                ironwood_shielded_data,
            ) = match transaction {
                // The V6 arm that gives this slot its concrete type is cfg-gated.
                // Keep these `None`s typed so non-V6 builds can infer the tuple type.
                V4 {
                    inputs,
                    joinsplit_data,
                    sapling_shielded_data,
                    ..
                } => (
                    inputs,
                    joinsplit_data,
                    sapling_shielded_data,
                    &None,
                    &None,
                    None::<&ironwood::ShieldedData>,
                ),
                V5 {
                    inputs,
                    sapling_shielded_data,
                    orchard_shielded_data,
                    ..
                } => (
                    inputs,
                    &None,
                    &None,
                    sapling_shielded_data,
                    orchard_shielded_data,
                    None::<&ironwood::ShieldedData>,
                ),
                V6 {
                    inputs,
                    sapling_shielded_data,
                    orchard_shielded_data,
                    ironwood_shielded_data,
                    ..
                } => (
                    inputs,
                    &None,
                    &None,
                    sapling_shielded_data,
                    orchard_shielded_data,
                    ironwood_shielded_data.as_ref(),
                ),
                V7 {
                    inputs,
                    sapling_shielded_data,
                    orchard_shielded_data,
                    ironwood_shielded_data,
                    ..
                } => (
                    inputs,
                    &None,
                    &None,
                    sapling_shielded_data,
                    orchard_shielded_data,
                    ironwood_shielded_data.as_deref(),
                ),

                V1 { .. } | V2 { .. } | V3 { .. } => unreachable!(
                    "older transaction versions only exist in finalized blocks, because of the mandatory canopy checkpoint",
                ),
            };

            if reverts_transparent_indexes {
                // reset the utxos this consumed, legacy and PQ
                self.revert_chain_with(&(transaction, transaction_hash, height), position);

                // TODO: move this to the history tree UpdateWith.revert...()?
                // remove `transaction.hash` from `tx_loc_by_hash`
                assert!(
                    self.tx_loc_by_hash.remove(transaction_hash).is_some(),
                    "transactions must be present if block was added to chain"
                );
            }

            // remove the shielded data

            #[cfg(not(feature = "indexer"))]
            let transaction_hash = &();

            self.revert_chain_with(&(joinsplit_data, transaction_hash), position);
            self.revert_chain_with(
                &(sapling_shielded_data_per_spend_anchor, transaction_hash),
                position,
            );
            self.revert_chain_with(
                &(sapling_shielded_data_shared_anchor, transaction_hash),
                position,
            );
            self.revert_chain_with(&(orchard_shielded_data, transaction_hash), position);
            self.revert_chain_with(&(ironwood_shielded_data, transaction_hash), position);
        }

        // TODO: move these to the shielded UpdateWith.revert...()?
        self.remove_sprout_tree_and_anchor(position, height);
        self.remove_sapling_tree_and_anchor(position, height);
        self.remove_orchard_tree_and_anchor(position, height);
        self.remove_ironwood_tree_and_anchor(position, height);
        match position {
            // This also removes the tree of the finalized tip that this chain started from.
            RevertPosition::Root => self
                .ironwood_recovery_trees_by_height
                .remove_through(height),
            RevertPosition::Tip => {
                self.ironwood_recovery_trees_by_height.remove(&height);
            }
        }

        // TODO: move this to the history tree UpdateWith.revert...()?
        self.remove_history_tree(position, height);

        // revert the chain value pool balances, if needed
        // note that size is 0 because it isn't need for reverting
        self.revert_chain_with(&(*chain_value_pool_change, height, 0), position);
    }
}

/// A transparent output spent by a block in a [`Chain`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ChainSpend {
    /// The height of the spending block.
    height: Height,

    /// The spending transaction, if the `indexer` feature tracks it.
    spending_transaction: SpendingTransactionId,
}

// Spent transparent coins, legacy and PQ
impl
    UpdateWith<(
        // A transaction in this block, whose spent outpoints these are
        &transaction::Transaction,
        // The hash of the transaction that the inputs are from
        // (not the transaction the spent output was created by)
        &transaction::Hash,
        // The height of this block
        Height,
    )> for Chain
{
    fn update_chain_tip_with(
        &mut self,
        &(spending_tx, spending_tx_hash, height): &(
            &transaction::Transaction,
            &transaction::Hash,
            Height,
        ),
    ) -> Result<(), ValidateContextError> {
        #[cfg(not(feature = "indexer"))]
        let _ = spending_tx_hash;

        for spent_outpoint in spending_tx.spent_outpoints() {
            let spend = ChainSpend {
                height,
                #[cfg(feature = "indexer")]
                spending_transaction: *spending_tx_hash,
                #[cfg(not(feature = "indexer"))]
                spending_transaction: (),
            };

            // Index the spent outpoint in the chain
            let prior_spend = self.spent_utxos.insert(spent_outpoint, spend);
            assert!(
                prior_spend.is_none_or(|prior| {
                    prior.height
                        < self
                            .blocks
                            .first_key_value()
                            .map_or(height, |(root, _)| *root)
                }),
                "unexpected duplicate spent output: should be checked earlier"
            );
        }

        Ok(())
    }

    fn revert_chain_with(
        &mut self,
        &(spending_tx, _spending_tx_hash, _height): &(
            &transaction::Transaction,
            &transaction::Hash,
            Height,
        ),
        _position: RevertPosition,
    ) {
        for spent_outpoint in spending_tx.spent_outpoints() {
            // Revert the spent outpoint in the chain
            let was_spent_outpoint_removed = self.spent_utxos.remove(&spent_outpoint).is_some();
            assert!(
                was_spent_outpoint_removed,
                "spent_utxos must be present if block was added to chain"
            );
        }
    }
}

impl
    UpdateWith<(
        &Option<Box<transaction::JoinSplitData<Groth16Proof>>>,
        &SpendingTransactionId,
    )> for Chain
{
    #[instrument(level = "trace", skip(self, joinsplit_data))]
    fn update_chain_tip_with(
        &mut self,
        &(joinsplit_data, revealing_tx_id): &(
            &Option<Box<transaction::JoinSplitData<Groth16Proof>>>,
            &SpendingTransactionId,
        ),
    ) -> Result<(), ValidateContextError> {
        if let Some(joinsplit_data) = joinsplit_data {
            // We do note commitment tree updates in parallel rayon threads.

            check::nullifier::add_to_non_finalized_chain_unique(
                &mut self.sprout_nullifiers,
                joinsplit_data.nullifiers(),
                *revealing_tx_id,
            )?;
        }
        Ok(())
    }

    /// # Panics
    ///
    /// Panics if any nullifier is missing from the chain when we try to remove it.
    ///
    /// See [`check::nullifier::remove_from_non_finalized_chain`] for details.
    #[instrument(level = "trace", skip(self, joinsplit_data))]
    fn revert_chain_with(
        &mut self,
        &(joinsplit_data, _revealing_tx_id): &(
            &Option<Box<transaction::JoinSplitData<Groth16Proof>>>,
            &SpendingTransactionId,
        ),
        _position: RevertPosition,
    ) {
        if let Some(joinsplit_data) = joinsplit_data {
            // Note commitments are removed from the Chain during a fork,
            // by removing trees above the fork height from the note commitment index.
            // This happens when reverting the block itself.

            check::nullifier::remove_from_non_finalized_chain(
                &mut self.sprout_nullifiers,
                joinsplit_data.nullifiers(),
            );
        }
    }
}

impl<AnchorV>
    UpdateWith<(
        &Option<Box<sapling::ShieldedData<AnchorV>>>,
        &SpendingTransactionId,
    )> for Chain
where
    AnchorV: sapling::AnchorVariant + Clone,
{
    #[instrument(level = "trace", skip(self, sapling_shielded_data))]
    fn update_chain_tip_with(
        &mut self,
        &(sapling_shielded_data, revealing_tx_id): &(
            &Option<Box<sapling::ShieldedData<AnchorV>>>,
            &SpendingTransactionId,
        ),
    ) -> Result<(), ValidateContextError> {
        if let Some(sapling_shielded_data) = sapling_shielded_data {
            // We do note commitment tree updates in parallel rayon threads.

            check::nullifier::add_to_non_finalized_chain_unique(
                &mut self.sapling_nullifiers,
                sapling_shielded_data.nullifiers(),
                *revealing_tx_id,
            )?;
        }
        Ok(())
    }

    /// # Panics
    ///
    /// Panics if any nullifier is missing from the chain when we try to remove it.
    ///
    /// See [`check::nullifier::remove_from_non_finalized_chain`] for details.
    #[instrument(level = "trace", skip(self, sapling_shielded_data))]
    fn revert_chain_with(
        &mut self,
        &(sapling_shielded_data, _revealing_tx_id): &(
            &Option<Box<sapling::ShieldedData<AnchorV>>>,
            &SpendingTransactionId,
        ),
        _position: RevertPosition,
    ) {
        if let Some(sapling_shielded_data) = sapling_shielded_data {
            // Note commitments are removed from the Chain during a fork,
            // by removing trees above the fork height from the note commitment index.
            // This happens when reverting the block itself.

            check::nullifier::remove_from_non_finalized_chain(
                &mut self.sapling_nullifiers,
                sapling_shielded_data.nullifiers(),
            );
        }
    }
}

impl UpdateWith<(&Option<Box<orchard::ShieldedData>>, &SpendingTransactionId)> for Chain {
    #[instrument(level = "trace", skip(self, orchard_shielded_data))]
    fn update_chain_tip_with(
        &mut self,
        &(orchard_shielded_data, revealing_tx_id): &(
            &Option<Box<orchard::ShieldedData>>,
            &SpendingTransactionId,
        ),
    ) -> Result<(), ValidateContextError> {
        if let Some(orchard_shielded_data) = orchard_shielded_data {
            // We do note commitment tree updates in parallel rayon threads.

            check::nullifier::add_to_non_finalized_chain_unique(
                &mut self.orchard_nullifiers,
                orchard_shielded_data.nullifiers(),
                *revealing_tx_id,
            )?;
        }
        Ok(())
    }

    /// # Panics
    ///
    /// Panics if any nullifier is missing from the chain when we try to remove it.
    ///
    /// See [`check::nullifier::remove_from_non_finalized_chain`] for details.
    #[instrument(level = "trace", skip(self, orchard_shielded_data))]
    fn revert_chain_with(
        &mut self,
        (orchard_shielded_data, _revealing_tx_id): &(
            &Option<Box<orchard::ShieldedData>>,
            &SpendingTransactionId,
        ),
        _position: RevertPosition,
    ) {
        if let Some(orchard_shielded_data) = orchard_shielded_data {
            // Note commitments are removed from the Chain during a fork,
            // by removing trees above the fork height from the note commitment index.
            // This happens when reverting the block itself.

            check::nullifier::remove_from_non_finalized_chain(
                &mut self.orchard_nullifiers,
                orchard_shielded_data.nullifiers(),
            );
        }
    }
}

impl UpdateWith<(Option<&ironwood::ShieldedData>, &SpendingTransactionId)> for Chain {
    #[instrument(level = "trace", skip(self, ironwood_shielded_data))]
    fn update_chain_tip_with(
        &mut self,
        &(ironwood_shielded_data, revealing_tx_id): &(
            Option<&ironwood::ShieldedData>,
            &SpendingTransactionId,
        ),
    ) -> Result<(), ValidateContextError> {
        if let Some(ironwood_shielded_data) = ironwood_shielded_data {
            // We do note commitment tree updates in parallel rayon threads.

            check::nullifier::add_ironwood_to_non_finalized_chain_unique(
                &mut self.ironwood_nullifiers,
                ironwood_shielded_data.nullifiers(),
                *revealing_tx_id,
            )?;
        }
        Ok(())
    }

    /// # Panics
    ///
    /// Panics if any nullifier is missing from the chain when we try to remove it.
    ///
    /// See [`check::nullifier::remove_from_non_finalized_chain`] for details.
    #[instrument(level = "trace", skip(self, ironwood_shielded_data))]
    fn revert_chain_with(
        &mut self,
        &(ironwood_shielded_data, _revealing_tx_id): &(
            Option<&ironwood::ShieldedData>,
            &SpendingTransactionId,
        ),
        _position: RevertPosition,
    ) {
        if let Some(ironwood_shielded_data) = ironwood_shielded_data {
            // Note commitments are removed from the Chain during a fork,
            // by removing trees above the fork height from the note commitment index.
            // This happens when reverting the block itself.

            check::nullifier::remove_from_non_finalized_chain(
                &mut self.ironwood_nullifiers,
                ironwood_shielded_data.nullifiers(),
            );
        }
    }
}

impl UpdateWith<(ValueBalance<NegativeAllowed>, Height, usize)> for Chain {
    #[allow(clippy::unwrap_in_result)]
    fn update_chain_tip_with(
        &mut self,
        (block_value_pool_change, height, size): &(ValueBalance<NegativeAllowed>, Height, usize),
    ) -> Result<(), ValidateContextError> {
        check::nsm_value_balance_is_non_negative(
            &self.network,
            *height,
            &self.chain_value_pools,
            block_value_pool_change,
        )?;

        match self
            .chain_value_pools
            .add_chain_value_pool_change(*block_value_pool_change)
            .and_then(|pools| pools.seed_nsm_value_balance(*height, &self.network))
        {
            Ok(chain_value_pools) => {
                self.chain_value_pools = chain_value_pools;
                self.block_info_by_height
                    .insert(*height, BlockInfo::new(chain_value_pools, *size as u32));
            }
            Err(value_balance_error) => Err(ValidateContextError::AddValuePool {
                value_balance_error,
                chain_value_pools: Box::new(self.chain_value_pools),
                block_value_pool_change: Box::new(*block_value_pool_change),
                height: Some(*height),
            })?,
        };

        Ok(())
    }

    /// Revert the chain state using a block chain value pool change.
    ///
    /// When forking from the tip, subtract the block's chain value pool change.
    ///
    /// When finalizing the root, leave the chain value pool balances unchanged.
    /// [`ChainInner::chain_value_pools`] tracks the chain value pools for all finalized blocks, and
    /// the non-finalized blocks in this chain. So finalizing the root doesn't change the set of
    /// blocks it tracks.
    ///
    /// # Panics
    ///
    /// Panics if the chain pool value balance is invalid after we subtract the block value pool
    /// change.
    fn revert_chain_with(
        &mut self,
        (block_value_pool_change, height, _size): &(ValueBalance<NegativeAllowed>, Height, usize),
        position: RevertPosition,
    ) {
        use std::ops::Neg;

        if position == RevertPosition::Tip {
            // The seed is state-derived and is not part of the block's pool delta.
            if NetworkUpgrade::Nu7
                .activation_height(&self.network)
                .and_then(|activation| activation.0.checked_sub(1))
                == Some(height.0)
            {
                self.chain_value_pools
                    .set_nsm_value_balance_amount(Amount::zero());
            }
            self.chain_value_pools = self
                .chain_value_pools
                .add_chain_value_pool_change(block_value_pool_change.neg())
                .expect("reverting the tip will leave the pools in a previously valid state");
        }
        self.block_info_by_height.remove(height);
    }
}

impl Ord for Chain {
    /// Chain order for the [`NonFinalizedState`][1]'s `chain_set`.
    ///
    /// Greater work wins, then the latest operator `preciousblock` preference,
    /// then the earlier tip receipt, then the raw tip hash.
    /// Missing receipt orders precede live receipts and tie by hash, so backup
    /// replay order cannot decide the best chain after restart.
    ///
    /// See <https://zips.z.cash/protocol/protocol.pdf#blockchain>.
    ///
    /// # Correctness
    ///
    /// Ordering keys must not change while a chain is in the set. Forks and
    /// reconsideration retain the original block's receipt order, and duplicate
    /// deliveries must not replace the stored block with a new receipt.
    ///
    /// [1]: super::NonFinalizedState
    fn cmp(&self, other: &Self) -> Ordering {
        self.partial_cumulative_work
            .cmp(&other.partial_cumulative_work)
            .then_with(|| self.active_precedence().cmp(&other.active_precedence()))
            .then_with(|| {
                let self_tip = self
                    .tip_block()
                    .expect("non-finalized chains contain a block");
                let other_tip = other
                    .tip_block()
                    .expect("non-finalized chains contain a block");
                other_tip
                    .receipt_order
                    .cmp(&self_tip.receipt_order)
                    .then_with(|| self_tip.hash.0.cmp(&other_tip.hash.0))
            })
    }
}

impl PartialOrd for Chain {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Chain {
    /// Chain equality for [`NonFinalizedState::chain_set`][1], using proof of
    /// work, operator preference, tip receipt order, then its hash.
    ///
    /// Retained copies of a tip keep the same receipt order, so equal work and
    /// tip hashes compare equal and the `chain_set` keeps tip hashes unique.
    ///
    /// [1]: super::NonFinalizedState::chain_set
    fn eq(&self, other: &Self) -> bool {
        self.partial_cmp(other) == Some(Ordering::Equal)
    }
}

impl Eq for Chain {}

#[cfg(test)]
impl Chain {
    /// Inserts the supplied Sapling note commitment subtree into the chain.
    pub(crate) fn insert_sapling_subtree(
        &mut self,
        subtree: NoteCommitmentSubtree<sapling_crypto::Node>,
    ) {
        self.inner
            .sapling_subtrees
            .insert(subtree.index, subtree.into_data());
    }

    /// Inserts the supplied Orchard note commitment subtree into the chain.
    pub(crate) fn insert_orchard_subtree(
        &mut self,
        subtree: NoteCommitmentSubtree<orchard::tree::Node>,
    ) {
        self.inner
            .orchard_subtrees
            .insert(subtree.index, subtree.into_data());
    }

    /// Inserts the supplied Ironwood note commitment subtree into the chain.
    pub(crate) fn insert_ironwood_subtree(
        &mut self,
        subtree: NoteCommitmentSubtree<ironwood::tree::Node>,
    ) {
        self.inner
            .ironwood_subtrees
            .insert(subtree.index, subtree.into_data());
    }
}

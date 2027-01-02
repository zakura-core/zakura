//! Blocks and block-related structures (heights, headers, etc.)

use std::{
    collections::HashMap,
    fmt,
    ops::{Deref, Neg},
    sync::Arc,
};

use ref_cast::RefCast;

use halo2::pasta::pallas;

use crate::{
    amount::{Amount, DeferredPoolBalanceChange, NegativeAllowed},
    block::merkle::{auth_digest_or_placeholder, AuthDataRoot, AUTH_DIGEST_PLACEHOLDER},
    fmt::DisplayToDebug,
    ironwood,
    memory::{inline_size_bytes, vec_capacity_bytes},
    orchard,
    parameters::{subsidy::halving_block_subsidy, Network, NetworkUpgrade},
    sapling,
    serialization::TrustedPreallocate,
    sprout,
    transaction::{self, AuthDigest, Transaction, UnminedTxId, WtxId},
    transparent,
    value_balance::{ValueBalance, ValueBalanceError},
};

/// The smallest transaction count that repays parallel hashing overhead in measured block mixes.
const PARALLEL_TRANSACTION_HASHES_MIN: usize = 64;

/// Minimum variable-length script/unlock payload bytes across a multi-transaction block
/// that repays parallel hashing even when transaction count is below
/// [`PARALLEL_TRANSACTION_HASHES_MIN`] (e.g., 18 large padded transactions).
const PARALLEL_TRANSACTION_BYTES_MIN: usize = 256 * 1024;

mod commitment;
mod error;
mod hash;
mod header;
mod height;
mod serialize;

pub mod genesis;
pub mod merkle;

#[cfg(any(test, feature = "proptest-impl"))]
pub mod arbitrary;
#[cfg(any(test, feature = "bench", feature = "proptest-impl"))]
pub mod tests;

pub use commitment::{
    ChainHistoryBlockTxAuthCommitmentHash, ChainHistoryMmrRootHash, Commitment, CommitmentError,
    CHAIN_HISTORY_ACTIVATION_RESERVED,
};
pub use hash::Hash;
pub use header::{
    BlockTimeError, CountedHeader, Header, MAX_SERIALIZED_HEADER_BYTES, ZCASH_BLOCK_VERSION,
};
pub use height::{Height, HeightDiff, TryIntoHeight};
pub use serialize::{SerializedBlock, MAX_BLOCK_BYTES};

/// Re-assert the signed Zcash block-header version rule on an in-memory header.
///
/// Canonical deserialization already applies this check.
/// Observable header validators repeat the check for locally constructed headers.
pub fn validate_header_version(version: u32) -> Result<(), &'static str> {
    serialize::validate_header_version(version)
}

#[cfg(any(test, feature = "proptest-impl"))]
pub use arbitrary::LedgerState;

/// A Zcash block, containing a header and a list of transactions.
#[derive(Clone, Debug, Eq, PartialEq)]
#[cfg_attr(any(test, feature = "proptest-impl"), derive(Serialize))]
pub struct Block {
    /// The block header, containing block metadata.
    pub header: Arc<Header>,
    /// The block transactions.
    pub transactions: Vec<Arc<Transaction>>,
}

/// A block's ZIP-244 authorizing-data digests, in block order, from
/// [`BlockRef::auth_data_digests`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthDataDigests {
    /// Each transaction's authorizing-data digest, `None` before v5.
    digests: Vec<Option<AuthDigest>>,
    /// The ZIP-244 authorizing-data root over `digests`.
    pub root: AuthDataRoot,
}

impl AuthDataDigests {
    /// The digests that `ids` hold, for a block whose transactions have these IDs in block order.
    pub fn from_unmined_ids(ids: &[UnminedTxId]) -> Self {
        Self::new(ids.iter().map(UnminedTxId::auth_digest).collect())
    }

    fn new(digests: Vec<Option<AuthDigest>>) -> Self {
        let root = digests
            .iter()
            .map(|auth_digest| auth_digest.unwrap_or(AUTH_DIGEST_PLACEHOLDER))
            .collect();
        Self { digests, root }
    }

    /// Each transaction's unmined ID, pairing `hashes` with these digests in block order.
    ///
    /// # Panics
    ///
    /// If `hashes` is not the same block's [`BlockRef::transaction_hashes`].
    pub fn unmined_ids<'a>(
        &'a self,
        hashes: &'a [transaction::Hash],
    ) -> impl ExactSizeIterator<Item = UnminedTxId> + 'a {
        assert_eq!(
            hashes.len(),
            self.digests.len(),
            "transaction hashes and authorizing-data digests come from the same block"
        );
        hashes
            .iter()
            .zip(&self.digests)
            .map(|(&id, auth_digest)| match *auth_digest {
                None => UnminedTxId::Legacy(id),
                Some(auth_digest) => UnminedTxId::Witnessed(WtxId { id, auth_digest }),
            })
    }
}

/// Read-only block access that does not expose shared header or transaction handles.
/// Runtime owners can lend this reference without letting a caller clone their raw Arcs.
#[derive(Debug, RefCast)]
#[repr(transparent)]
pub struct BlockRef(Block);

/// A block's read-only methods live on [`BlockRef`], so owners that hold a block can
/// lend them through their own `Deref` impls.
impl Deref for Block {
    type Target = BlockRef;

    fn deref(&self) -> &BlockRef {
        BlockRef::ref_cast(self)
    }
}

impl crate::serialization::ZcashSerialize for BlockRef {
    fn zcash_serialize<W: std::io::Write + ?Sized>(
        &self,
        writer: &mut W,
    ) -> Result<(), std::io::Error> {
        self.0.zcash_serialize(writer)
    }

    fn zcash_serialized_size(&self) -> usize {
        self.0.zcash_serialized_size()
    }
}

impl fmt::Display for Block {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut fmter = f.debug_struct("Block");

        if let Some(height) = self.coinbase_height() {
            fmter.field("height", &height);
        }
        fmter.field("transactions", &self.transactions.len());
        fmter.field("hash", &DisplayToDebug(self.hash()));

        fmter.finish()
    }
}

impl BlockRef {
    /// Borrow the header without lending its shared handle.
    pub fn header(&self) -> &Header {
        &self.0.header
    }

    /// Borrow transactions in block order without lending their shared handles.
    pub fn transactions(
        &self,
    ) -> impl ExactSizeIterator<Item = &Transaction> + DoubleEndedIterator {
        self.0.transactions.iter().map(Arc::as_ref)
    }

    /// Borrow a transaction by its block-order index in constant time, without
    /// cloning its shared handle. Returns `None` if the index is out of bounds.
    pub fn transaction_at(&self, index: usize) -> Option<&Transaction> {
        self.0.transactions.get(index).map(Arc::as_ref)
    }

    /// Number of allocated slots in the transaction vector.
    pub fn transaction_capacity(&self) -> usize {
        self.0.transactions.capacity()
    }

    /// Borrow transactions for indexed parallel computation without cloning handles.
    pub fn parallel_transactions(
        &self,
    ) -> impl rayon::iter::IndexedParallelIterator<Item = &Transaction> {
        use rayon::prelude::*;
        self.0.transactions.par_iter().map(Arc::as_ref)
    }

    /// Returns a deterministic attributed size for this decoded block's
    /// Rust-visible object-graph payload.
    ///
    /// This includes the inline [`Block`], the [`Header`] pointee, the transaction
    /// vector's capacity, each [`Transaction`] pointee, and all nested heap
    /// allocation capacities. Shared `Arc` pointees are charged in full per
    /// logical block/reference, so this is not a unique-allocation or exact RSS
    /// measurement.
    ///
    /// This excludes allocator metadata and rounding, fragmentation, `Arc`
    /// control blocks, temporary allocations, external library/runtime
    /// overhead, and allocations made by downstream verifiers.
    pub fn attributed_memory_size_bytes(&self) -> u64 {
        self.attributed_memory_size_with(
            self.transactions()
                .map(Transaction::decoded_memory_size_bytes),
        )
    }

    /// Returns [`Self::attributed_memory_size_bytes`] for a caller that already knows what
    /// [`Transaction::decoded_memory_size_bytes`] returns for each transaction.
    pub fn attributed_memory_size_with(&self, transactions: impl Iterator<Item = u64>) -> u64 {
        transactions.fold(
            inline_size_bytes::<Block>()
                .saturating_add(inline_size_bytes::<Header>())
                .saturating_add(vec_capacity_bytes(&self.0.transactions)),
            u64::saturating_add,
        )
    }

    /// Return the block height reported in the coinbase transaction, if any.
    ///
    /// Note
    ///
    /// Verified blocks have a valid height.
    pub fn coinbase_height(&self) -> Option<Height> {
        self.0
            .transactions
            .first()
            .and_then(|tx| tx.coinbase_height())
    }

    /// Compute the hash of this block.
    pub fn hash(&self) -> Hash {
        Hash::from(&self.0)
    }

    /// Get the parsed block [`Commitment`] for this block.
    ///
    /// The interpretation of the commitment depends on the
    /// configured `network`, and this block's height.
    ///
    /// Returns an error if this block does not have a block height,
    /// or if the commitment value is structurally invalid.
    pub fn commitment(&self, network: &Network) -> Result<Commitment, CommitmentError> {
        match self.coinbase_height() {
            None => Err(CommitmentError::MissingBlockHeight {
                block_hash: self.hash(),
            }),
            Some(height) => {
                Commitment::from_bytes(*self.0.header.commitment_bytes, network, height)
            }
        }
    }

    /// Check if the `network_upgrade` fields from each transaction in the block matches
    /// the network upgrade calculated from the `network` and block height.
    ///
    /// # Consensus
    ///
    /// > [NU5 onward] The nConsensusBranchId field MUST match the consensus branch ID used
    /// > for SIGHASH transaction hashes, as specified in [ZIP-244].
    ///
    /// <https://zips.z.cash/protocol/protocol.pdf#txnconsensus>
    ///
    /// [ZIP-244]: https://zips.z.cash/zip-0244
    #[allow(clippy::unwrap_in_result)]
    pub fn check_transaction_network_upgrade_consistency(
        &self,
        network: &Network,
    ) -> Result<(), error::BlockError> {
        let block_nu =
            NetworkUpgrade::current(network, self.coinbase_height().expect("a valid height"));

        if self
            .0
            .transactions
            .iter()
            .filter_map(|trans| trans.as_ref().network_upgrade())
            .any(|trans_nu| trans_nu != block_nu)
        {
            return Err(error::BlockError::WrongTransactionConsensusBranchId);
        }

        Ok(())
    }

    /// Access the [`sprout::Nullifier`]s from all transactions in this block.
    pub fn sprout_nullifiers(&self) -> impl Iterator<Item = &sprout::Nullifier> {
        self.0
            .transactions
            .iter()
            .flat_map(|transaction| transaction.sprout_nullifiers())
    }

    /// Access the [`sapling::Nullifier`]s from all transactions in this block.
    pub fn sapling_nullifiers(&self) -> impl Iterator<Item = &sapling::Nullifier> {
        self.0
            .transactions
            .iter()
            .flat_map(|transaction| transaction.sapling_nullifiers())
    }

    /// Access the [`orchard::Nullifier`]s from all transactions in this block.
    pub fn orchard_nullifiers(&self) -> impl Iterator<Item = &orchard::Nullifier> {
        self.0
            .transactions
            .iter()
            .flat_map(|transaction| transaction.orchard_nullifiers())
    }

    /// Access the [`ironwood::Nullifier`]s from all transactions in this block.
    pub fn ironwood_nullifiers(&self) -> impl Iterator<Item = &ironwood::Nullifier> {
        self.0
            .transactions
            .iter()
            .flat_map(|transaction| transaction.ironwood_nullifiers())
    }

    /// Access the [`sprout::NoteCommitment`]s from all transactions in this block.
    pub fn sprout_note_commitments(&self) -> impl Iterator<Item = &sprout::NoteCommitment> {
        self.0
            .transactions
            .iter()
            .flat_map(|transaction| transaction.sprout_note_commitments())
    }

    /// Access the [sapling note commitments](`sapling_crypto::note::ExtractedNoteCommitment`)
    /// from all transactions in this block.
    pub fn sapling_note_commitments(
        &self,
    ) -> impl Iterator<Item = &sapling_crypto::note::ExtractedNoteCommitment> {
        self.0
            .transactions
            .iter()
            .flat_map(|transaction| transaction.sapling_note_commitments())
    }

    /// Access the [orchard note commitments](pallas::Base) from all transactions in this block.
    pub fn orchard_note_commitments(&self) -> impl Iterator<Item = &pallas::Base> {
        self.0
            .transactions
            .iter()
            .flat_map(|transaction| transaction.orchard_note_commitments())
    }

    /// Access the Ironwood note commitments from all transactions in this block.
    pub fn ironwood_note_commitments(&self) -> impl Iterator<Item = &pallas::Base> {
        self.0
            .transactions
            .iter()
            .flat_map(|transaction| transaction.ironwood_note_commitments())
    }

    /// Count how many Sapling transactions exist in a block,
    /// i.e. transactions "where either of vSpendsSapling or vOutputsSapling is non-empty"
    /// <https://zips.z.cash/zip-0221#tree-node-specification>.
    ///
    /// A Sapling withdrawal has neither field, so it is not counted, although it spends Sapling
    /// notes. The block header commits to this count through the chain history tree, so counting
    /// withdrawals would be a consensus change.
    pub fn sapling_transactions_count(&self) -> u64 {
        self.0
            .transactions
            .iter()
            .filter(|tx| tx.has_standard_sapling_bundle())
            .count()
            .try_into()
            .expect("number of transactions must fit u64")
    }

    /// Count how many Orchard transactions exist in a block,
    /// i.e. transactions "where vActionsOrchard is non-empty."
    /// <https://zips.z.cash/zip-0221#tree-node-specification>.
    ///
    /// A key switch that spends Orchard notes has no Orchard Actions, so it is not counted. The
    /// block header commits to this count, so counting key switches would be a consensus change.
    pub fn orchard_transactions_count(&self) -> u64 {
        self.0
            .transactions
            .iter()
            .filter(|tx| tx.has_standard_orchard_bundle())
            .count()
            .try_into()
            .expect("number of transactions must fit u64")
    }

    /// Count how many Ironwood transactions exist in a block,
    /// i.e. transactions containing Ironwood Actions.
    /// <https://zips.z.cash/zip-0221#tree-node-specification>.
    ///
    /// A key switch or a Bonsai payment has no Ironwood Actions, so it is not counted, although it
    /// spends and creates Ironwood notes. The block header commits to this count, so counting
    /// them would be a consensus change.
    pub fn ironwood_transactions_count(&self) -> u64 {
        self.0
            .transactions
            .iter()
            .filter(|tx| tx.has_standard_ironwood_bundle())
            .count()
            .try_into()
            .expect("number of transactions must fit u64")
    }

    /// Returns the overall chain value pool change in this block---the negative sum of the
    /// transaction value balances in this block.
    ///
    /// These are the changes in the transparent, Sprout, Sapling, Orchard, and
    /// Deferred chain value pools, as a result of this block.
    ///
    /// Positive values are added to the corresponding chain value pool and negative values are
    /// removed from the corresponding pool.
    ///
    /// <https://zebra.zfnd.org/dev/rfcs/0012-value-pools.html#definitions>
    ///
    /// The given `utxos` must contain the [`transparent::Utxo`]s of every input in this block,
    /// including UTXOs created by earlier transactions in this block. It can also contain unrelated
    /// UTXOs, which are ignored.
    ///
    /// Note that the chain value pool has the opposite sign to the transaction value pool.
    ///
    /// The NSM seed is excluded. After adding these changes, state calls
    /// [`ValueBalance::seed_nsm_value_balance`].
    pub fn chain_value_pool_change(
        &self,
        network: &Network,
        utxos: &HashMap<transparent::OutPoint, transparent::Utxo>,
        deferred_pool_balance_change: Option<DeferredPoolBalanceChange>,
    ) -> Result<ValueBalance<NegativeAllowed>, ValueBalanceError> {
        self.chain_value_pool_change_from_transaction_balances(
            network,
            self.transactions()
                .map(|transaction| transaction.value_balance(utxos)),
            deferred_pool_balance_change,
        )
    }

    /// Returns the overall chain value pool change using borrowed ordered UTXOs.
    ///
    /// The given `utxos` must contain the [`transparent::OrderedUtxo`]s of every
    /// input in this block. This includes UTXOs created by earlier transactions
    /// in the same block. The map can also contain unrelated UTXOs, which this
    /// method ignores.
    ///
    /// The NSM seed is excluded, as in [`Self::chain_value_pool_change`].
    ///
    /// # Panics
    ///
    /// This method panics if `utxos` omits a transparent input's UTXO.
    pub fn chain_value_pool_change_from_ordered_utxos(
        &self,
        network: &Network,
        utxos: &HashMap<transparent::OutPoint, transparent::OrderedUtxo>,
        deferred_pool_balance_change: Option<DeferredPoolBalanceChange>,
    ) -> Result<ValueBalance<NegativeAllowed>, ValueBalanceError> {
        self.chain_value_pool_change_from_transaction_balances(
            network,
            self.transactions()
                .map(|transaction| transaction.value_balance_from_ordered_utxos(utxos)),
            deferred_pool_balance_change,
        )
    }

    /// Returns the overall chain value pool change using the value balance of every
    /// transaction in this block, in block order.
    ///
    /// Callers that already have the balances use this to avoid computing them again.
    ///
    /// The NSM seed is excluded, as in [`Self::chain_value_pool_change`].
    pub fn chain_value_pool_change_from_transaction_balances(
        &self,
        network: &Network,
        transaction_value_balances: impl IntoIterator<
            Item = Result<ValueBalance<NegativeAllowed>, ValueBalanceError>,
        >,
        deferred_pool_balance_change: Option<DeferredPoolBalanceChange>,
    ) -> Result<ValueBalance<NegativeAllowed>, ValueBalanceError> {
        // `Result<T, E>` implements `IntoIterator`, so flattening the balances would silently
        // drop transactions whose value balance is `Err`. Use `try_fold` to propagate the
        // first error instead.
        //
        // Each partial sum must be in range, so add the balances in block order.
        let tx_pool_sum = transaction_value_balances
            .into_iter()
            .try_fold(ValueBalance::<NegativeAllowed>::zero(), |acc, balance| {
                acc + balance?
            })?;

        let deferred_pool_balance_change = deferred_pool_balance_change.unwrap_or_default();
        let mut change = tx_pool_sum.neg();
        change.set_deferred_amount(deferred_pool_balance_change.value());
        change.set_fdldf_amount(deferred_pool_balance_change.fdldf_value());

        change.set_nsm_value_balance_amount(self.nsm_value_balance_change(network, &change)?);

        Ok(change)
    }

    /// Returns this block's change to the NSM value balance, as zips#1354 defines it.
    ///
    /// # Consensus
    ///
    /// zips#1354 seeds the balance immediately before NU7 and then draws it down by the
    /// bonus each block claims:
    ///
    /// > NSMValueBalance(NU7ActivationHeight - 1) = INITIAL\_NSM\_VALUE\_BALANCE
    /// >
    /// > NSMValueBalance(height) = NSMValueBalance(height - 1)
    /// >   - AdditionalBlockSubsidy(height) + removed(height)
    ///
    /// The NU7 deployment draft's fee recycling rule adds
    /// `floor(6 * TransactionFees(height) / 10)` to `removed(height)`. Coinbase
    /// validation and block templates use `subsidy::miner_fee_share` to withhold that
    /// contribution from the aggregate fees, starting at NU7 activation in every build.
    /// From NU8, ZIP 233 adds each transaction's `zip233_amount`, which leaves the
    /// chain value pools and enters none.
    ///
    /// The block's change across the seven monetary pools is therefore
    /// `BlockSubsidy(height) - removed(height)`. Subtracting that from the halving
    /// subsidy gives `-AdditionalBlockSubsidy(height) + removed(height)` without
    /// knowing the parent's balance. The contribution is already included through
    /// reduced issuance and must not be credited a second time.
    ///
    /// `zakura-state/src/service/check.rs::nsm_value_balance_is_non_negative` rejects a
    /// block that would drive the running total below zero.
    fn nsm_value_balance_change(
        &self,
        network: &Network,
        change: &ValueBalance<NegativeAllowed>,
    ) -> Result<Amount<NegativeAllowed>, ValueBalanceError> {
        let height = self
            .coinbase_height()
            .ok_or(ValueBalanceError::MissingCoinbaseHeight)?;

        let Some(nu7) = NetworkUpgrade::Nu7.activation_height(network) else {
            return Ok(Amount::zero());
        };

        // State initializes the seed from cumulative monetary pools at NU7 - 1.
        // A block alone only supplies the changes from NU7 onward.
        if height < nu7 {
            return Ok(Amount::zero());
        }

        // Genesis contributes no issuance, including on networks without slow start.
        let scheduled = if height == Height(0) {
            Amount::zero()
        } else {
            halving_block_subsidy(height, network)
                .map_err(ValueBalanceError::ScheduledIssuance)?
                .constrain::<NegativeAllowed>()
                .map_err(ValueBalanceError::NsmValueBalance)?
        };

        let issued = change.total().map_err(ValueBalanceError::NsmValueBalance)?;

        (scheduled - issued).map_err(ValueBalanceError::NsmValueBalance)
    }

    /// Compute the root of the authorizing data Merkle tree,
    /// as defined in [ZIP-244].
    ///
    /// [ZIP-244]: https://zips.z.cash/zip-0244
    pub fn auth_data_root(&self) -> AuthDataRoot {
        use rayon::prelude::*;

        // Compute each transaction's auth digest in parallel, and collect into a
        // Vec with the same ordering.
        self.0
            .transactions
            .par_iter()
            .map(|tx| auth_digest_or_placeholder(tx))
            .collect::<Vec<_>>()
            .into_iter()
            .collect::<AuthDataRoot>()
    }

    /// Returns `true` when the block's variable-length script and unlock payloads
    /// reach [`PARALLEL_TRANSACTION_BYTES_MIN`], stopping as soon as the cutoff
    /// is crossed.
    fn exceeds_parallel_byte_threshold(&self) -> bool {
        let mut bytes = 0usize;
        for tx in self.transactions() {
            for output in tx.outputs() {
                bytes = bytes.saturating_add(output.lock_script.as_raw_bytes().len());
            }
            for input in tx.inputs() {
                bytes = bytes.saturating_add(match input {
                    transparent::Input::PrevOut { unlock_script, .. } => {
                        unlock_script.as_raw_bytes().len()
                    }
                    transparent::Input::Coinbase { data, .. } => AsRef::<[u8]>::as_ref(data).len(),
                });
            }
            for input in tx.pq_inputs() {
                bytes = bytes.saturating_add(input.unlock_script.as_raw_bytes().len());
            }
            if bytes >= PARALLEL_TRANSACTION_BYTES_MIN {
                return true;
            }
        }
        false
    }

    /// Apply `f` to every transaction in block order.
    ///
    /// Small blocks and single-worker Rayon pools run on the calling thread, where
    /// splitting costs more than it saves. Blocks with at least
    /// [`PARALLEL_TRANSACTION_HASHES_MIN`] transactions, or multiple transactions
    /// carrying at least [`PARALLEL_TRANSACTION_BYTES_MIN`] bytes of scripts,
    /// hash in parallel on Rayon.
    fn map_transactions<T, F>(&self, f: F) -> Vec<T>
    where
        T: Send,
        F: Fn(&Transaction) -> T + Send + Sync,
    {
        use rayon::prelude::*;

        let tx_count = self.0.transactions.len();
        let parallelize = rayon::current_num_threads() > 1
            && (tx_count >= PARALLEL_TRANSACTION_HASHES_MIN
                || (tx_count >= 2 && self.exceeds_parallel_byte_threshold()));
        if !parallelize {
            self.transactions().map(f).collect()
        } else {
            self.parallel_transactions().map(f).collect()
        }
    }

    /// Every transaction's mined ID, in block order.
    pub fn transaction_hashes(&self) -> Arc<[transaction::Hash]> {
        self.map_transactions(Transaction::hash).into()
    }

    /// Every transaction's ZIP-244 authorizing-data digest and their root.
    ///
    /// This hashes each v5/v6 transaction's scriptSigs, proofs and signatures, so callers
    /// run it only for a body whose transaction IDs already match the header.
    pub fn auth_data_digests(&self) -> AuthDataDigests {
        AuthDataDigests::new(self.map_transactions(Transaction::auth_digest))
    }
}

impl<'a> From<&'a Block> for Hash {
    fn from(block: &'a Block) -> Hash {
        block.header.as_ref().into()
    }
}

/// The maximum number of `block::Hash` entries Zebra will preallocate for in
/// a single peer-deserialized vector.
///
/// In the P2P protocol, `Vec<block::Hash>` appears as the `known_blocks` block
/// locator in `getblocks` and `getheaders` messages. The Bitcoin/Zcash
/// convention encodes locators with exponentially-spaced heights (1, 2, 3, …,
/// 10, 20, 40, …, genesis), giving `~log2(N) + 10` entries for chain length N.
/// For current Zcash chain heights (~3M blocks) a legitimate locator has ~32
/// entries.
///
/// We cap at 101 to match Bitcoin Core's `MAX_LOCATOR_SZ` constant
/// (`net_processing.cpp`), which zcashd inherits. This avoids any risk of
/// rejecting legitimate locators sent by compatible nodes that follow the
/// existing Bitcoin/Zcash protocol convention.
///
/// Without this cap, `Hash::max_allocation` was previously derived from
/// `MAX_PROTOCOL_MESSAGE_LEN / 32 = 65,535`, which allowed a remote peer to
/// force ~2 MiB heap preallocation per crafted `getblocks`/`getheaders` message
/// before any payload was read. This is the same class as
/// GHSA-xr93-pcq3-pxf8 (`addr_limit`), fixed for AddrV1/V2 in PR #10494.
pub const MAX_BLOCK_LOCATOR_LENGTH: u64 = 101;

impl TrustedPreallocate for Hash {
    fn min_serialized_size() -> u64 {
        const BLOCK_HASH_BYTES: u64 = 32;
        BLOCK_HASH_BYTES
    }

    fn max_allocation() -> u64 {
        MAX_BLOCK_LOCATOR_LENGTH
    }
}

#[cfg(test)]
mod nsm_value_balance_properties {
    use super::*;
    use crate::{
        parameters::testnet::{ConfiguredActivationHeights, RegtestParameters},
        transparent::Input,
    };
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(std::env::var("NSM_ARITHMETIC_CASES").ok().and_then(|value| value.parse().ok()).unwrap_or(1024)))]

        #[test]
        fn balance_ignores_transfers_and_tracks_removed_value(
            height in 1u32..20,
            removed in 0i64..1_000_000_000,
            transfer in 0i64..1_000_000_000,
            pool in 0usize..6,
        ) {
            let network = Network::new_regtest(RegtestParameters {
                activation_heights: ConfiguredActivationHeights { nu7: Some(3), ..Default::default() },
                ..Default::default()
            });
            let mut block = (*genesis::regtest_genesis_block()).clone();
            let transaction = Arc::make_mut(&mut block.transactions[0]);
            let Input::Coinbase { height: coinbase_height, .. } = &mut transaction.inputs_mut()[0] else {
                panic!("genesis has a coinbase input");
            };
            *coinbase_height = Height(height);
            let amount = Amount::<NegativeAllowed>::try_from(transfer).unwrap();
            let destination = match pool {
                0 => ValueBalance::from_sprout_amount(amount),
                1 => ValueBalance::from_sapling_amount(amount),
                2 => ValueBalance::from_orchard_amount(amount),
                3 => ValueBalance::from_ironwood_amount(amount),
                4 => { let mut pools = ValueBalance::zero(); pools.set_deferred_amount(amount); pools },
                _ => { let mut pools = ValueBalance::zero(); pools.set_fdldf_amount(amount); pools },
            };
            let change = (destination + ValueBalance::from_transparent_amount(Amount::try_from(-transfer - removed).unwrap())).unwrap();
            let actual = block.nsm_value_balance_change(&network, &change).unwrap();
            let expected = if height < 3 { 0 } else {
                i64::from(halving_block_subsidy(Height(height), &network).unwrap()) + removed
            };
            prop_assert_eq!(i64::from(actual), expected);
            let reverse = -change;
            prop_assert_eq!((change + reverse).unwrap(), ValueBalance::<NegativeAllowed>::zero());
        }
    }
    /// The FDLDF lockbox share goes into its own pool, so the NSM balance isn't credited with it.
    #[test]
    fn the_fdldf_share_goes_into_its_pool_instead_of_the_nsm_balance() {
        let network = Network::new_regtest(RegtestParameters {
            activation_heights: ConfiguredActivationHeights {
                nu7: Some(1),
                ..Default::default()
            },
            ..Default::default()
        });
        let mut block = (*genesis::regtest_genesis_block()).clone();
        let transaction = Arc::make_mut(&mut block.transactions[0]);
        let Input::Coinbase { height, .. } = &mut transaction.inputs_mut()[0] else {
            unreachable!()
        };
        *height = Height(3);

        let deferred = DeferredPoolBalanceChange::new(Amount::try_from(12).unwrap());
        let fdldf = Amount::<NegativeAllowed>::try_from(8).unwrap();
        let change = |lockboxes| {
            block
                .chain_value_pool_change(&network, &HashMap::new(), Some(lockboxes))
                .unwrap()
        };
        let without_fdldf = change(deferred);
        let with_fdldf = change(deferred.with_fdldf(fdldf));

        assert!(without_fdldf.fdldf_amount().is_zero());
        assert_eq!(with_fdldf.fdldf_amount(), fdldf);
        assert_eq!(
            with_fdldf.nsm_value_balance_amount(),
            (without_fdldf.nsm_value_balance_amount() - fdldf).unwrap()
        );
    }

    #[test]
    fn issuance_accounting_activation_genesis_and_sign_boundaries() {
        for activation in [None, Some(1), Some(3)] {
            let network = Network::new_regtest(RegtestParameters {
                activation_heights: ConfiguredActivationHeights {
                    nu7: activation,
                    ..Default::default()
                },
                ..Default::default()
            });
            for height in 0..5 {
                let mut block = (*genesis::regtest_genesis_block()).clone();
                let transaction = Arc::make_mut(&mut block.transactions[0]);
                let Input::Coinbase { height: h, .. } = &mut transaction.inputs_mut()[0] else {
                    unreachable!()
                };
                *h = Height(height);
                let scheduled = if height == 0 {
                    0
                } else {
                    i64::from(halving_block_subsidy(Height(height), &network).unwrap())
                };
                for issued in [-1, 0, 1, scheduled, scheduled + 1] {
                    let change =
                        ValueBalance::from_transparent_amount(Amount::try_from(issued).unwrap());
                    let expected = if activation.is_some_and(|start| height >= start) {
                        scheduled - issued
                    } else {
                        0
                    };
                    assert_eq!(
                        i64::from(block.nsm_value_balance_change(&network, &change).unwrap()),
                        expected,
                        "activation {activation:?}, height {height}, issued {issued}"
                    );
                }
            }
        }
    }
}

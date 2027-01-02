//! Unmined Zcash transaction identifiers and transactions.
//!
//! Transaction versions 5 and 6 are uniquely identified by [`WtxId`] when
//! unmined, and [`struct@Hash`] in the blockchain. The effects of a v5 or
//! v6 transaction (spends and outputs) are uniquely identified by the same
//! [`struct@Hash`] in both cases.
//!
//! Transaction versions 1-4 are uniquely identified by legacy
//! [`struct@Hash`] transaction IDs, whether they have been mined or not.
//!
//! Zebra's [`UnminedTxId`] and [`UnminedTx`] enums provide the correct unique
//! ID for unmined transactions. They can be used to handle transactions
//! regardless of version, and get the [`WtxId`] or [`struct@Hash`] when
//! required.

use std::{fmt, sync::Arc};

use crate::{
    amount::{Amount, NonNegative},
    block::Height,
    serialization::ZcashSerialize,
    transaction::{
        AuthDigest, Hash,
        Transaction::{self, *},
        WtxId,
    },
    transparent,
};

use UnminedTxId::*;

#[cfg(any(test, feature = "proptest-impl"))]
use proptest_derive::Arbitrary;

pub mod zip317;

/// The minimum cost value for a transaction in the mempool.
///
/// The mempool limits its size by the total cost of its transactions, and ranks eviction
/// victims by fee per unit of cost.
///
/// # Standard Rule
///
/// > Each transaction has a cost, which is an integer defined as:
/// >
/// > max(memory size in bytes, 10000)
/// >
/// > The memory size is an estimate of the size that a transaction occupies in the
/// > memory of a node. It MAY be approximated as the serialized transaction size in
/// > bytes.
/// >
/// > ...
/// >
/// > The threshold 10000 for the cost function is chosen so that the size in bytes of
/// > a minimal fully shielded Orchard transaction with 2 shielded actions (having a
/// > serialized size of 9165 bytes) will fall below the threshold. This has the effect
/// > of ensuring that such transactions are not evicted preferentially to typical
/// > transparent or Sapling transactions because of their size.
///
/// [ZIP-401]: https://zips.z.cash/zip-0401
pub const MEMPOOL_TRANSACTION_COST_THRESHOLD: u64 = 10_000;

/// A unique identifier for an unmined transaction, regardless of version.
///
/// "The transaction ID of a version 4 or earlier transaction is the SHA-256d hash
/// of the transaction encoding in the pre-v5 format described above.
///
/// The transaction ID of a version 5 transaction is as defined in [ZIP-244].
///
/// A v5 transaction also has a wtxid (used for example in the peer-to-peer protocol)
/// as defined in [ZIP-239]."
/// [Spec: Transaction Identifiers]
///
/// [ZIP-239]: https://zips.z.cash/zip-0239
/// [ZIP-244]: https://zips.z.cash/zip-0244
/// [Spec: Transaction Identifiers]: https://zips.z.cash/protocol/protocol.pdf#txnidentifiers
#[derive(Copy, Clone, Eq, PartialEq, Hash)]
#[cfg_attr(any(test, feature = "proptest-impl"), derive(Arbitrary))]
pub enum UnminedTxId {
    /// A legacy unmined transaction identifier.
    ///
    /// Used to uniquely identify unmined version 1-4 transactions.
    /// (After these transactions are mined, they can be identified using the
    /// same [`struct@Hash`].)
    Legacy(Hash),

    /// A witnessed unmined transaction identifier.
    ///
    /// Used to uniquely identify unmined version 5 and 6 transactions.
    /// (After v5 and v6 transactions are mined, they can be uniquely identified
    /// using only the [`struct@Hash`] in their `WtxId.id`.)
    ///
    /// For more details, see [`WtxId`].
    Witnessed(WtxId),
}

impl fmt::Debug for UnminedTxId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            // Logging unmined transaction IDs can leak sensitive user information,
            // particularly when Zebra is being used as a `lightwalletd` backend.
            Self::Legacy(_hash) => f.debug_tuple("Legacy").field(&self.to_string()).finish(),
            Self::Witnessed(_id) => f.debug_tuple("Witnessed").field(&self.to_string()).finish(),
        }
    }
}

impl fmt::Display for UnminedTxId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Legacy(_hash) => f
                .debug_tuple("transaction::Hash")
                .field(&"private")
                .finish(),
            Witnessed(_id) => f.debug_tuple("WtxId").field(&"private").finish(),
        }
    }
}

impl From<Transaction> for UnminedTxId {
    fn from(transaction: Transaction) -> Self {
        // use the ref implementation, to avoid cloning the transaction
        UnminedTxId::from(&transaction)
    }
}

impl From<&Transaction> for UnminedTxId {
    fn from(transaction: &Transaction) -> Self {
        match transaction {
            V1 { .. } | V2 { .. } | V3 { .. } | V4 { .. } => Legacy(transaction.into()),
            V5 { .. } => Witnessed(transaction.into()),
            V6 { .. } | V7 { .. } => Witnessed(transaction.into()),
        }
    }
}

impl From<Arc<Transaction>> for UnminedTxId {
    fn from(transaction: Arc<Transaction>) -> Self {
        transaction.as_ref().into()
    }
}

impl From<WtxId> for UnminedTxId {
    fn from(wtx_id: WtxId) -> Self {
        Witnessed(wtx_id)
    }
}

impl From<&WtxId> for UnminedTxId {
    fn from(wtx_id: &WtxId) -> Self {
        (*wtx_id).into()
    }
}

impl UnminedTxId {
    /// Create a new [`UnminedTxId`] using a v1-v4 legacy transaction ID.
    ///
    /// # Correctness
    ///
    /// This method must only be used for v1-v4 transaction IDs.
    /// [`struct@Hash`] does not uniquely identify unmined v5
    /// transactions.
    pub fn from_legacy_id(legacy_tx_id: Hash) -> UnminedTxId {
        Legacy(legacy_tx_id)
    }

    /// Return the unique ID that will be used if this transaction gets mined into a block.
    ///
    /// # Correctness
    ///
    /// For v1-v4 transactions, this method returns an ID which changes
    /// if this transaction's effects (spends and outputs) change, or
    /// if its authorizing data changes (signatures, proofs, and scripts).
    ///
    /// But for v5 transactions, this ID uniquely identifies the transaction's effects.
    pub fn mined_id(&self) -> Hash {
        match self {
            Legacy(legacy_id) => *legacy_id,
            Witnessed(wtx_id) => wtx_id.id,
        }
    }

    /// Returns a mutable reference to the unique ID
    /// that will be used if this transaction gets mined into a block.
    ///
    /// See [`Self::mined_id`] for details.
    #[cfg(any(test, feature = "proptest-impl"))]
    pub fn mined_id_mut(&mut self) -> &mut Hash {
        match self {
            Legacy(legacy_id) => legacy_id,
            Witnessed(wtx_id) => &mut wtx_id.id,
        }
    }

    /// Return the digest of this transaction's authorizing data,
    /// (signatures, proofs, and scripts), if it is a v5 transaction.
    pub fn auth_digest(&self) -> Option<AuthDigest> {
        match self {
            Legacy(_) => None,
            Witnessed(wtx_id) => Some(wtx_id.auth_digest),
        }
    }

    /// Returns a mutable reference to the digest of this transaction's authorizing data,
    /// (signatures, proofs, and scripts), if it is a v5 transaction.
    #[cfg(any(test, feature = "proptest-impl"))]
    pub fn auth_digest_mut(&mut self) -> Option<&mut AuthDigest> {
        match self {
            Legacy(_) => None,
            Witnessed(wtx_id) => Some(&mut wtx_id.auth_digest),
        }
    }
}

/// An unmined transaction, and its pre-calculated unique identifying ID.
///
/// This transaction has been structurally verified.
/// (But it might still need semantic or contextual verification.)
///
/// Its fields are private so the ID, serialized size, and conventional fee
/// cannot diverge from the transaction. Construct values using the available
/// [`From`] implementations.
#[derive(Clone, Eq)]
pub struct UnminedTx {
    /// The unmined transaction itself.
    transaction: Arc<Transaction>,

    /// A unique identifier for this unmined transaction.
    id: UnminedTxId,

    /// The size in bytes of the serialized transaction data
    size: usize,

    /// What [`Transaction::decoded_memory_size_bytes`] returns for this copy of the transaction.
    memory_size: u64,

    /// The billable action count used for mempool admission and block production.
    ///
    /// [ZIP-317]: https://zips.z.cash/zip-0317#fee-calculation
    conventional_actions: u32,
}

/// Equal transactions can hold allocations of different capacities, so the memory size takes no
/// part. The other fields follow from the transaction.
impl PartialEq for UnminedTx {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id && self.transaction == other.transaction
    }
}

impl fmt::Debug for UnminedTx {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Logging unmined transactions can leak sensitive user information,
        // particularly when Zebra is being used as a `lightwalletd` backend.
        f.debug_tuple("UnminedTx").field(&"private").finish()
    }
}

impl fmt::Display for UnminedTx {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("UnminedTx").field(&"private").finish()
    }
}

impl UnminedTx {
    /// Constructs an [`UnminedTx`] when the exact canonical serialized byte length
    /// is already known from deserialization, avoiding a redundant size pass.
    pub fn from_parsed(transaction: Transaction, serialized_size: usize) -> Self {
        let id = (&transaction).into();
        Self::from_parsed_id(transaction, serialized_size, id)
    }

    /// Two groups of four independent authorizing records per worker.
    pub const AUTH_BATCH_SIZE: usize = 8;

    /// Build wrappers in wire order from parsed transactions and their exact
    /// serialized lengths. Mixed groups can use the ordinary constructor.
    pub fn from_parsed_group(group: Vec<(Transaction, usize)>) -> Vec<Self> {
        let Some(auth) = super::v7::V7Ref::batch_auth(&group) else {
            return group
                .into_iter()
                .map(|(tx, size)| Self::from_parsed(tx, size))
                .collect();
        };

        group
            .into_iter()
            .zip(auth)
            .map(|((tx, size), auth_digest)| {
                let id = Witnessed(WtxId {
                    id: tx.hash(),
                    auth_digest,
                });
                Self::from_parsed_id(tx, size, id)
            })
            .collect()
    }

    fn from_parsed_id(transaction: Transaction, serialized_size: usize, id: UnminedTxId) -> Self {
        let transaction = Arc::new(transaction);
        Self {
            id,
            size: serialized_size,
            memory_size: transaction.decoded_memory_size_bytes(),
            conventional_actions: zip317::conventional_actions(&transaction),
            transaction,
        }
    }

    /// Returns the unmined transaction.
    pub fn transaction(&self) -> &Arc<Transaction> {
        &self.transaction
    }

    /// Returns the unmined transaction, consuming this wrapper.
    pub fn into_transaction(self) -> Arc<Transaction> {
        self.transaction
    }

    /// Returns the unique identifier for this unmined transaction.
    pub fn id(&self) -> UnminedTxId {
        self.id
    }

    /// Returns the size in bytes of the serialized transaction data.
    pub fn size(&self) -> usize {
        self.size
    }

    /// Returns the memory that this copy of the transaction holds, as
    /// [`Transaction::decoded_memory_size_bytes`] measures it.
    pub fn decoded_memory_size_bytes(&self) -> u64 {
        self.memory_size
    }

    /// Returns the conventional fee for this transaction, as defined by
    /// [ZIP-317].
    ///
    /// [ZIP-317]: https://zips.z.cash/zip-0317#fee-calculation
    pub fn conventional_fee(&self) -> Amount<NonNegative> {
        zip317::fee_for_actions(self.conventional_actions)
    }
}

impl From<Transaction> for UnminedTx {
    fn from(transaction: Transaction) -> Self {
        Arc::new(transaction).into()
    }
}

impl From<&Transaction> for UnminedTx {
    fn from(transaction: &Transaction) -> Self {
        Arc::new(transaction.clone()).into()
    }
}

impl From<&Arc<Transaction>> for UnminedTx {
    fn from(transaction: &Arc<Transaction>) -> Self {
        transaction.clone().into()
    }
}

impl From<Arc<Transaction>> for UnminedTx {
    fn from(transaction: Arc<Transaction>) -> Self {
        Self {
            id: transaction.as_ref().into(),
            size: transaction.zcash_serialized_size(),
            memory_size: transaction.decoded_memory_size_bytes(),
            conventional_actions: zip317::conventional_actions(&transaction),
            transaction,
        }
    }
}

/// A verified unmined transaction, and the corresponding transaction fee.
///
/// This transaction has been fully verified, in the context of the mempool.
//
// This struct can't be `Eq`, because it contains a `f32`.
#[derive(Clone, PartialEq)]
pub struct VerifiedUnminedTx {
    /// The unmined transaction.
    pub transaction: UnminedTx,

    /// The transaction fee for this unmined transaction.
    /// This is the full fee before the block's aggregate NSM fee split.
    pub miner_fee: Amount<NonNegative>,

    /// The number of legacy transparent signature operations in this transaction.
    ///
    /// This is the legacy sigop count only (`GetLegacySigOpCount()`).
    /// The mempool adds `p2sh_sigop_count` when checking `MAX_STANDARD_TX_SIGOPS`.
    pub legacy_sigop_count: u32,

    /// The number of signature operations in this transaction's inputs: the sigops of the P2SH
    /// redeem scripts its legacy inputs reveal, plus the signature checks of its post-quantum
    /// (PQ) inputs.
    ///
    /// The P2SH part mirrors zcashd's `GetP2SHSigOpCount()`. The count must be added to
    /// `legacy_sigop_count` for the block-level `MAX_BLOCK_SIGOPS` check and for
    /// `getblocktemplate` sigop budgeting, matching zcashd's consensus behavior.
    pub p2sh_sigop_count: u32,

    /// The number of conventional actions for `transaction`, as defined by [ZIP-317].
    ///
    /// The number of actions is limited by [`MAX_BLOCK_BYTES`](crate::block::MAX_BLOCK_BYTES), so it fits in a u32.
    ///
    /// [ZIP-317]: https://zips.z.cash/zip-0317#block-production
    pub conventional_actions: u32,

    /// The number of unpaid actions for `transaction`,
    /// as defined by [ZIP-317] for block production.
    ///
    /// The number of actions is limited by [`MAX_BLOCK_BYTES`](crate::block::MAX_BLOCK_BYTES), so it fits in a u32.
    ///
    /// [ZIP-317]: https://zips.z.cash/zip-0317#block-production
    pub unpaid_actions: u32,

    /// The fee weight ratio for `transaction`, as defined by [ZIP-317] for block production.
    ///
    /// This is not consensus-critical, so we use `f32` for efficient calculations
    /// when the mempool holds a large number of transactions.
    ///
    /// [ZIP-317]: https://zips.z.cash/zip-0317#block-production
    pub fee_weight_ratio: f32,

    /// The time the transaction was added to the mempool, or None if it has not
    /// reached the mempool yet.
    pub time: Option<chrono::DateTime<chrono::Utc>>,

    /// The tip height when the transaction was added to the mempool, or None if
    /// it has not reached the mempool yet.
    pub height: Option<Height>,

    /// The spent outputs for this transaction's transparent inputs.
    ///
    /// Used by mempool policy checks (`AreInputsStandard`, `GetP2SHSigOpCount`).
    /// Empty for transactions with no transparent inputs or in test contexts.
    pub spent_outputs: Arc<Vec<transparent::Output>>,
}

impl fmt::Debug for VerifiedUnminedTx {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Logging unmined transactions can leak sensitive user information,
        // particularly when Zebra is being used as a `lightwalletd` backend.
        f.debug_tuple("VerifiedUnminedTx")
            .field(&"private")
            .finish()
    }
}

impl fmt::Display for VerifiedUnminedTx {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("VerifiedUnminedTx")
            .field(&"private")
            .finish()
    }
}

impl VerifiedUnminedTx {
    /// Create a new verified unmined transaction from an unmined transaction, its miner fee, its
    /// legacy and input sigop counts, and the spent outputs for its transparent inputs.
    pub fn new(
        transaction: UnminedTx,
        miner_fee: Amount<NonNegative>,
        legacy_sigop_count: u32,
        p2sh_sigop_count: u32,
        spent_outputs: Arc<Vec<transparent::Output>>,
    ) -> Result<Self, zip317::Error> {
        let fee_weight_ratio = zip317::conventional_fee_weight_ratio(&transaction, miner_fee);
        let conventional_actions = transaction.conventional_actions;
        let unpaid_actions = zip317::unpaid_actions(&transaction, miner_fee);

        zip317::mempool_checks(unpaid_actions, miner_fee, transaction.size)?;

        Ok(Self {
            transaction,
            miner_fee,
            legacy_sigop_count,
            p2sh_sigop_count,
            fee_weight_ratio,
            conventional_actions,
            unpaid_actions,
            time: None,
            height: None,
            spent_outputs,
        })
    }

    /// The total number of transparent signature operations for block-level accounting: legacy,
    /// P2SH redeem scripts, and post-quantum (PQ) input checks.
    ///
    /// This is the value that must be used for the consensus `MAX_BLOCK_SIGOPS` limit and for
    /// `getblocktemplate` sigop budgeting.
    pub fn block_sigop_count(&self) -> u32 {
        self.legacy_sigop_count
            .saturating_add(self.p2sh_sigop_count)
    }

    /// Returns `true` if the transaction pays at least the [ZIP-317] conventional fee.
    ///
    /// [ZIP-317]: https://zips.z.cash/zip-0317#mempool-size-limiting
    pub fn pays_conventional_fee(&self) -> bool {
        self.miner_fee >= self.transaction.conventional_fee()
    }

    /// The cost in bytes of the transaction, as defined in [ZIP-401].
    ///
    /// A reflection of the work done by the network in processing them (proof
    /// and signature verification; networking overheads; size of in-memory data
    /// structures).
    ///
    /// > Each transaction has a cost, which is an integer defined as...
    ///
    /// [ZIP-401]: https://zips.z.cash/zip-0401
    pub fn cost(&self) -> u64 {
        std::cmp::max(
            u64::try_from(self.transaction.size).expect("fits in u64"),
            MEMPOOL_TRANSACTION_COST_THRESHOLD,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        block::Height,
        parameters::NetworkUpgrade,
        transaction::{LockTime, Transaction},
    };

    #[test]
    fn verified_unmined_tx_rejects_insufficient_zip317_fee() {
        let transaction = UnminedTx::from(Transaction::V5 {
            network_upgrade: NetworkUpgrade::Nu5,
            lock_time: LockTime::unlocked(),
            expiry_height: Height(1),
            inputs: Vec::new(),
            outputs: Vec::new(),
            sapling_shielded_data: None,
            orchard_shielded_data: None,
        });

        let result = VerifiedUnminedTx::new(
            transaction,
            Amount::try_from(1).expect("valid amount"),
            0,
            0,
            Arc::new(Vec::new()),
        );

        assert_eq!(result, Err(zip317::Error::UnpaidActions));
    }
}

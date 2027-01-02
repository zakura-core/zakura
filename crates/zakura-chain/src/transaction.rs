//! Transactions and transaction-related structures.

use std::{collections::HashMap, fmt, iter, sync::Arc};

use halo2::pasta::pallas;

mod auth_digest;
mod hash;
mod joinsplit;
mod lock_time;
mod serialize;
mod sighash;
mod txid;
mod unmined;
pub mod v7;
pub(crate) mod zip244;

#[cfg(any(test, feature = "proptest-impl"))]
#[allow(clippy::unwrap_in_result)]
pub mod arbitrary;
#[cfg(test)]
mod tests;

/// Maximum size of an encoded transaction in bytes.
pub const MAX_TRANSACTION_BYTES: u64 = 2_000_000;

pub use auth_digest::AuthDigest;
pub use hash::{Hash, WtxId};
pub use joinsplit::{JoinSplitData, JoinSplitPubKey, JoinSplitSig};
pub use lock_time::LockTime;
use redjubjub::{Binding, Signature};
pub use sapling::FieldNotPresent;
pub use serialize::{
    SerializedTransaction, MIN_TRANSPARENT_TX_SIZE, MIN_TRANSPARENT_TX_V4_SIZE,
    MIN_TRANSPARENT_TX_V5_SIZE,
};
pub use sighash::{HashType, SigHash, SigHasher};
pub use unmined::{
    zip317, UnminedTx, UnminedTxId, VerifiedUnminedTx, MEMPOOL_TRANSACTION_COST_THRESHOLD,
};
use zcash_protocol::consensus;

use crate::parameters::TX_V6_VERSION_GROUP_ID;
use crate::{
    amount::{Amount, Error as AmountError, NegativeAllowed, NonNegative},
    block, ironwood,
    memory::{inline_size_bytes, vec_capacity_bytes, AttributedMemorySize},
    orchard,
    parameters::{
        Network, NetworkUpgrade, OVERWINTER_VERSION_GROUP_ID, SAPLING_VERSION_GROUP_ID,
        TX_V5_VERSION_GROUP_ID,
    },
    primitives::{Bctv14Proof, Groth16Proof},
    sapling,
    serialization::ZcashSerialize,
    sprout,
    transparent::{
        self,
        CoinbaseSpendRestriction::{self, *},
    },
    value_balance::{ValueBalance, ValueBalanceError},
    Error,
};

/// A Zcash transaction.
///
/// A transaction is an encoded data structure that facilitates the transfer of
/// value between two public key addresses on the Zcash ecosystem. Everything is
/// designed to ensure that transactions can be created, propagated on the
/// network, validated, and finally added to the global ledger of transactions
/// (the blockchain).
///
/// Zcash has a number of different transaction formats. They are represented
/// internally by different enum variants. Because we checkpoint on Canopy
/// activation, we do not validate any pre-Sapling transaction types.
///
/// Sprout, Sapling, and Orchard bundles are boxed so their inline storage does
/// not enlarge every transaction. Ironwood bundles remain inline for the common
/// shielded transaction path.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(any(test, feature = "proptest-impl"), derive(Serialize))]
pub enum Transaction {
    /// A fully transparent transaction (`version = 1`).
    V1 {
        /// The transparent inputs to the transaction.
        inputs: Vec<transparent::Input>,
        /// The transparent outputs from the transaction.
        outputs: Vec<transparent::Output>,
        /// The earliest time or block height that this transaction can be added to the
        /// chain.
        lock_time: LockTime,
    },
    /// A Sprout transaction (`version = 2`).
    V2 {
        /// The transparent inputs to the transaction.
        inputs: Vec<transparent::Input>,
        /// The transparent outputs from the transaction.
        outputs: Vec<transparent::Output>,
        /// The earliest time or block height that this transaction can be added to the
        /// chain.
        lock_time: LockTime,
        /// The JoinSplit data for this transaction, if any.
        joinsplit_data: Option<Box<JoinSplitData<Bctv14Proof>>>,
    },
    /// An Overwinter transaction (`version = 3`).
    V3 {
        /// The transparent inputs to the transaction.
        inputs: Vec<transparent::Input>,
        /// The transparent outputs from the transaction.
        outputs: Vec<transparent::Output>,
        /// The earliest time or block height that this transaction can be added to the
        /// chain.
        lock_time: LockTime,
        /// The latest block height that this transaction can be added to the chain.
        expiry_height: block::Height,
        /// The JoinSplit data for this transaction, if any.
        joinsplit_data: Option<Box<JoinSplitData<Bctv14Proof>>>,
    },
    /// A Sapling transaction (`version = 4`).
    V4 {
        /// The transparent inputs to the transaction.
        inputs: Vec<transparent::Input>,
        /// The transparent outputs from the transaction.
        outputs: Vec<transparent::Output>,
        /// The earliest time or block height that this transaction can be added to the
        /// chain.
        lock_time: LockTime,
        /// The latest block height that this transaction can be added to the chain.
        expiry_height: block::Height,
        /// The JoinSplit data for this transaction, if any.
        joinsplit_data: Option<Box<JoinSplitData<Groth16Proof>>>,
        /// The sapling shielded data for this transaction, if any.
        sapling_shielded_data: Option<Box<sapling::ShieldedData<sapling::PerSpendAnchor>>>,
    },
    /// A `version = 5` transaction , which supports Orchard, Sapling, and transparent, but not Sprout.
    V5 {
        /// The Network Upgrade for this transaction.
        ///
        /// Derived from the ConsensusBranchId field.
        network_upgrade: NetworkUpgrade,
        /// The earliest time or block height that this transaction can be added to the
        /// chain.
        lock_time: LockTime,
        /// The latest block height that this transaction can be added to the chain.
        expiry_height: block::Height,
        /// The transparent inputs to the transaction.
        inputs: Vec<transparent::Input>,
        /// The transparent outputs from the transaction.
        outputs: Vec<transparent::Output>,
        /// The sapling shielded data for this transaction, if any.
        sapling_shielded_data: Option<Box<sapling::ShieldedData<sapling::SharedAnchor>>>,
        /// The orchard data for this transaction, if any.
        orchard_shielded_data: Option<Box<orchard::ShieldedData>>,
    },
    /// A `version = 6` transaction, which supports Sapling, Orchard, transparent,
    /// and Ironwood.
    V6 {
        /// The Network Upgrade for this transaction.
        ///
        /// Derived from the ConsensusBranchId field.
        network_upgrade: NetworkUpgrade,
        /// The earliest time or block height that this transaction can be added to the
        /// chain.
        lock_time: LockTime,
        /// The latest block height that this transaction can be added to the chain.
        expiry_height: block::Height,
        /// The transparent inputs to the transaction.
        inputs: Vec<transparent::Input>,
        /// The transparent outputs from the transaction.
        outputs: Vec<transparent::Output>,
        /// The sapling shielded data for this transaction, if any.
        sapling_shielded_data: Option<Box<sapling::ShieldedData<sapling::SharedAnchor>>>,
        /// The orchard data for this transaction, if any.
        orchard_shielded_data: Option<Box<orchard::ShieldedData>>,
        /// The Ironwood data for this transaction, if any.
        ironwood_shielded_data: Option<ironwood::ShieldedData>,
    },
    /// A standard `version = 7` transaction ([ZIP 248]), whose bundles are typed by the v7 bundle
    /// registry: transparent, coinbase, Sapling, Orchard, Ironwood, fee, and ZIP 233 NSM.
    ///
    /// Its shielded bundles' value balances are their entries in `mValuePoolDeltas`. A v7
    /// transaction has no coinbase input: a coinbase transaction has a coinbase bundle in
    /// its [`v7::V7Fields`] instead.
    ///
    /// # Invariants
    ///
    /// The decoder produces only values that satisfy these, and encoding and hashing
    /// rely on them:
    ///
    /// - every input is a [`transparent::Input::PrevOut`], and
    /// - `network_upgrade` is NU8 or later.
    ///
    /// [ZIP 248]: https://zips.z.cash/zip-0248
    V7 {
        /// The Network Upgrade for this transaction.
        ///
        /// Derived from the ConsensusBranchId field.
        network_upgrade: NetworkUpgrade,
        /// The earliest time or block height that this transaction can be added to the
        /// chain.
        lock_time: LockTime,
        /// The latest block height that this transaction can be added to the chain.
        expiry_height: block::Height,
        /// The transparent inputs to the transaction, which are all
        /// [`transparent::Input::PrevOut`]s.
        inputs: Vec<transparent::Input>,
        /// The transparent outputs from the transaction.
        outputs: Vec<transparent::Output>,
        /// The sapling shielded data for this transaction, if any.
        sapling_shielded_data: Option<v7::SaplingBundle>,
        /// The orchard data for this transaction, if any.
        orchard_shielded_data: Option<v7::OrchardBundle>,
        /// The Ironwood data for this transaction, if any.
        ironwood_shielded_data: Option<v7::IronwoodBundle>,
        /// The value pool deltas that no shielded bundle carries, and the coinbase bundle.
        v7_fields: Box<v7::V7Fields>,
    },
}

impl AsRef<Transaction> for Transaction {
    fn as_ref(&self) -> &Transaction {
        self
    }
}

/// The most bytes a decoded transaction retains per encoded byte, beyond the
/// fixed part [`Transaction::max_retained_memory_size_bytes`] adds. Each list
/// element decodes from at least its minimum encoding, and a byte string keeps
/// one byte per encoded byte. A transparent output with an empty script retains
/// the most per encoded byte: its 32-byte inline value for 9 bytes.
// A `usize` fits in a `u64` on every target Zakura builds for.
const MAX_RETAINED_BYTES_PER_ENCODED_BYTE: u64 = (std::mem::size_of::<transparent::Output>()
    as u64)
    .div_ceil(serialize::MIN_TRANSPARENT_OUTPUT_SIZE);

impl Transaction {
    /// Returns the bytes this transaction's inline value and heap allocations occupy.
    ///
    /// This is deterministic accounting, not an exact process RSS measurement.
    pub fn retained_memory_size_bytes(&self) -> u64 {
        crate::memory::inline_size_bytes::<Self>()
            .saturating_add(AttributedMemorySize::attributed_memory_size_bytes(self))
    }

    /// Returns the most bytes [`Self::retained_memory_size_bytes`] reports for a
    /// transaction that `encoded_bytes` bytes encode, unless it
    /// [may be PQ shielded](Self::may_be_pq_shielded).
    ///
    /// A caller that decodes untrusted bytes can fund this much first, so the
    /// decoded transaction holds no memory the caller has not funded. A short
    /// Sapling withdrawal can retain more than the usual per-byte bound because
    /// it owns a second, signed representation even before proof verification.
    pub fn max_retained_memory_size_bytes(encoded_bytes: u64) -> u64 {
        inline_size_bytes::<Self>()
            .saturating_add(inline_size_bytes::<v7::V7Fields>())
            .saturating_add(
                encoded_bytes
                    .saturating_mul(MAX_RETAINED_BYTES_PER_ENCODED_BYTE)
                    .max(v7::max_withdrawal_bytes(encoded_bytes)),
            )
    }

    /// Returns [`Self::max_retained_memory_size_bytes`] for a transaction that
    /// [may be PQ shielded](Self::may_be_pq_shielded). A Bonsai payment keeps a
    /// second, signed copy of its transparent bundle. The same four bytes per encoded
    /// byte cover the signed copy because both decoders allocate scripts to length.
    pub fn max_pq_shielded_retained_memory_size_bytes(encoded_bytes: u64) -> u64 {
        Self::max_retained_memory_size_bytes(encoded_bytes)
            .saturating_add(encoded_bytes.saturating_mul(MAX_RETAINED_BYTES_PER_ENCODED_BYTE))
    }

    /// Returns whether `encoded` starts with the header of a v7 transaction on the
    /// NU9 branch, the only one that decodes with PQ shielded bundles. Reads nothing
    /// after the header, so it is cheap enough to run before decoding.
    pub fn may_be_pq_shielded(encoded: &[u8]) -> bool {
        let word = |start: usize| {
            let bytes = encoded.get(start..start + 4)?;
            Some(u32::from_le_bytes(bytes.try_into().ok()?))
        };
        word(4) == Some(v7::V7_VERSION_GROUP_ID)
            && word(8) == NetworkUpgrade::Nu9.branch_id().map(u32::from)
    }
}

impl AttributedMemorySize for Transaction {
    fn attributed_memory_size_bytes(&self) -> u64 {
        use Transaction::*;

        let (inputs, outputs, shielded_size) = match self {
            V1 {
                inputs, outputs, ..
            } => (inputs, outputs, 0),
            V2 {
                inputs,
                outputs,
                joinsplit_data,
                ..
            }
            | V3 {
                inputs,
                outputs,
                joinsplit_data,
                ..
            } => (
                inputs,
                outputs,
                joinsplit_data
                    .as_ref()
                    .map_or(0, AttributedMemorySize::attributed_memory_size_bytes),
            ),
            V4 {
                inputs,
                outputs,
                joinsplit_data,
                sapling_shielded_data,
                ..
            } => (
                inputs,
                outputs,
                joinsplit_data
                    .as_ref()
                    .map_or(0, AttributedMemorySize::attributed_memory_size_bytes)
                    .saturating_add(
                        sapling_shielded_data
                            .as_ref()
                            .map_or(0, AttributedMemorySize::attributed_memory_size_bytes),
                    ),
            ),
            V5 {
                inputs,
                outputs,
                sapling_shielded_data,
                orchard_shielded_data,
                ..
            } => (
                inputs,
                outputs,
                sapling_shielded_data
                    .as_ref()
                    .map_or(0, AttributedMemorySize::attributed_memory_size_bytes)
                    .saturating_add(
                        orchard_shielded_data
                            .as_ref()
                            .map_or(0, AttributedMemorySize::attributed_memory_size_bytes),
                    ),
            ),
            V6 {
                inputs,
                outputs,
                sapling_shielded_data,
                orchard_shielded_data,
                ironwood_shielded_data,
                ..
            } => (
                inputs,
                outputs,
                sapling_shielded_data
                    .as_ref()
                    .map_or(0, AttributedMemorySize::attributed_memory_size_bytes)
                    .saturating_add(
                        orchard_shielded_data
                            .as_ref()
                            .map_or(0, AttributedMemorySize::attributed_memory_size_bytes),
                    )
                    .saturating_add(
                        ironwood_shielded_data
                            .as_ref()
                            .map_or(0, AttributedMemorySize::attributed_memory_size_bytes),
                    ),
            ),
            V7 {
                inputs,
                outputs,
                sapling_shielded_data,
                orchard_shielded_data,
                ironwood_shielded_data,
                v7_fields,
                ..
            } => (
                inputs,
                outputs,
                sapling_shielded_data
                    .as_ref()
                    .map_or(0, AttributedMemorySize::attributed_memory_size_bytes)
                    .saturating_add(
                        orchard_shielded_data
                            .as_ref()
                            .map_or(0, AttributedMemorySize::attributed_memory_size_bytes),
                    )
                    .saturating_add(
                        ironwood_shielded_data
                            .as_ref()
                            .map_or(0, AttributedMemorySize::attributed_memory_size_bytes),
                    )
                    .saturating_add(v7_fields.attributed_memory_size_bytes()),
            ),
        };

        vec_capacity_bytes(inputs)
            .saturating_add(
                inputs
                    .iter()
                    .map(AttributedMemorySize::attributed_memory_size_bytes)
                    .fold(0u64, u64::saturating_add),
            )
            .saturating_add(vec_capacity_bytes(outputs))
            .saturating_add(
                outputs
                    .iter()
                    .map(AttributedMemorySize::attributed_memory_size_bytes)
                    .fold(0u64, u64::saturating_add),
            )
            .saturating_add(shielded_size)
    }
}

impl fmt::Display for Transaction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut fmter = f.debug_struct("Transaction");

        fmter.field("version", &self.version());

        if let Some(network_upgrade) = self.network_upgrade() {
            fmter.field("network_upgrade", &network_upgrade);
        }

        if let Some(lock_time) = self.lock_time() {
            fmter.field("lock_time", &lock_time);
        }

        if let Some(expiry_height) = self.expiry_height() {
            fmter.field("expiry_height", &expiry_height);
        }
        fmter.field("transparent_inputs", &self.inputs().len());
        fmter.field("transparent_outputs", &self.outputs().len());
        fmter.field("sprout_joinsplits", &self.joinsplit_count());
        fmter.field("sapling_spends", &self.sapling_spends_per_anchor().count());
        fmter.field("sapling_outputs", &self.sapling_outputs().count());
        fmter.field("orchard_actions", &self.orchard_actions().count());

        fmter.field("unmined_id", &self.unmined_id());

        fmter.finish()
    }
}

/// The shielded action counts of a transaction or block, used to enforce the
/// per-block shielded limits from ZIP 218.
///
/// Each count saturates at [`u32::MAX`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ShieldedActionCounts {
    /// The number of Orchard actions.
    pub orchard_actions: u32,
    /// The number of Ironwood actions.
    ///
    /// ZIP 218 gives Ironwood its own per-block limit, equal to the Orchard
    /// limit, because NU6.3 (ZIP 258) moves new Orchard-protocol value to the
    /// Ironwood pool.
    pub ironwood_actions: u32,
    /// The number of Sapling spends plus outputs.
    pub sapling_ios: u32,
    /// The number of Sprout JoinSplits.
    pub sprout_joinsplits: u32,
    /// The cost of Ironwood JoinSplits, Orchard key switch proofs and Sapling
    /// withdrawals.
    ///
    /// Each costs the larger of its input and output counts, padding included.
    /// They count toward the global budget but not toward the per-pool limits.
    pub pq_shielded_units: u32,
}

impl ShieldedActionCounts {
    /// Returns the total shielded cost: `orchard_actions + ironwood_actions +
    /// sapling_ios + 2 * sprout_joinsplits + pq_shielded_units`.
    ///
    /// Orchard and Ironwood actions draw on the same global budget, so both
    /// pools add to this cost. Sprout JoinSplits count twice because each
    /// produces two shielded outputs.
    pub fn cost(&self) -> u32 {
        self.orchard_actions
            .saturating_add(self.ironwood_actions)
            .saturating_add(self.sapling_ios)
            .saturating_add(self.sprout_joinsplits.saturating_mul(2))
            .saturating_add(self.pq_shielded_units)
    }

    /// Returns the field-wise saturating sum of `self` and `other`.
    pub fn saturating_add(self, other: Self) -> Self {
        Self {
            orchard_actions: self.orchard_actions.saturating_add(other.orchard_actions),
            ironwood_actions: self.ironwood_actions.saturating_add(other.ironwood_actions),
            sapling_ios: self.sapling_ios.saturating_add(other.sapling_ios),
            sprout_joinsplits: self
                .sprout_joinsplits
                .saturating_add(other.sprout_joinsplits),
            pq_shielded_units: self
                .pq_shielded_units
                .saturating_add(other.pq_shielded_units),
        }
    }
}

impl Transaction {
    /// Measure this decoded transaction's inline value and nested allocations.
    ///
    /// This is deterministic attribution, not exact process memory. It excludes
    /// allocator overhead and `Arc` control blocks.
    pub fn decoded_memory_size_bytes(&self) -> u64 {
        inline_size_bytes::<Self>().saturating_add(self.attributed_memory_size_bytes())
    }

    // identifiers and hashes

    /// Compute the hash (mined transaction ID) of this transaction.
    ///
    /// The hash uniquely identifies mined v5 transactions,
    /// and all v1-v4 transactions, whether mined or unmined.
    ///
    /// # Panics
    ///
    /// Panics if a PQ shielded transaction no longer matches its signed payment.
    /// After editing a transaction, call [`Self::checked_pq_shielded`] first to
    /// handle inconsistent fields as an error.
    pub fn hash(&self) -> Hash {
        Hash::from(self)
    }

    /// Compute the unmined transaction ID of this transaction.
    ///
    /// This ID uniquely identifies unmined transactions,
    /// regardless of version.
    ///
    /// # Panics
    ///
    /// Panics if a PQ shielded transaction no longer matches its signed payment.
    /// After editing a transaction, call [`Self::checked_pq_shielded`] first to
    /// handle inconsistent fields as an error.
    pub fn unmined_id(&self) -> UnminedTxId {
        UnminedTxId::from(self)
    }

    /// Calculate the sighash for the current transaction.
    ///
    /// If you need to compute multiple sighashes for the same transactions,
    /// it's more efficient to use [`Transaction::sighasher()`].
    ///
    /// # Details
    ///
    /// `all_previous_outputs` represents the UTXOs being spent by each input
    /// in the transaction.
    ///
    /// The `input_index_script_code` tuple contains the transparent input index
    /// and the script code being validated, or `None` for a shielded signature.
    /// Pre-V5 sighashes commit to the supplied script code. V5 and later
    /// transactions ignore it because ZIP-244 commits to the spent output's
    /// `scriptPubKey` instead.
    ///
    /// # Panics
    ///
    /// - if `hash_type` is not one of the six canonical signature hash types
    /// - if passed in any NetworkUpgrade from before NetworkUpgrade::Overwinter
    /// - if called on a v1 or v2 transaction
    /// - if the input index points to a transparent::Input::CoinBase
    /// - if the input index is out of bounds for self.inputs()
    /// - if a V5 or later `SIGHASH_SINGLE` transparent input does not have a
    ///   corresponding output
    /// - if the tx contains `nConsensusBranchId` field and `nu` doesn't match it
    /// - if the tx is not convertible to its `librustzcash` equivalent
    /// - if `nu` doesn't contain a consensus branch id convertible to its `librustzcash`
    ///   equivalent
    /// - if called on a v7 transaction, whose signatures each sign their own digest (see
    ///   [`SigHasher::v7_transparent_sighash`])
    pub fn sighash(
        &self,
        nu: NetworkUpgrade,
        hash_type: sighash::HashType,
        all_previous_outputs: Arc<Vec<transparent::Output>>,
        input_index_script_code: Option<(usize, Vec<u8>)>,
    ) -> Result<SigHash, Error> {
        // Only v7 transactions have PQ inputs, and `SigHasher::sighash` panics for them.
        let sighasher = sighash::SigHasher::new(self, nu, all_previous_outputs, &[])?;
        Ok(sighasher.sighash(hash_type, input_index_script_code))
    }

    /// Return a [`SigHasher`] for this transaction.
    ///
    /// `all_previous_outputs` are the outputs the legacy transparent inputs spend, and
    /// `previous_pq_outputs` the coins the post-quantum (PQ) inputs spend, which every v7
    /// signature digest commits to: see [`sighash::SigHasher::new`].
    pub fn sighasher(
        &self,
        nu: NetworkUpgrade,
        all_previous_outputs: Arc<Vec<transparent::Output>>,
        previous_pq_outputs: &[transparent::PqOutput],
    ) -> Result<sighash::SigHasher, Error> {
        sighash::SigHasher::new(self, nu, all_previous_outputs, previous_pq_outputs)
    }

    /// Like [`Self::sighasher`], reusing `txid` when the caller already computed it
    /// from this transaction.
    pub fn sighasher_with_txid(
        &self,
        nu: NetworkUpgrade,
        txid: Option<Hash>,
        all_previous_outputs: Arc<Vec<transparent::Output>>,
        previous_pq_outputs: &[transparent::PqOutput],
    ) -> Result<sighash::SigHasher, Error> {
        sighash::SigHasher::new_with_txid(self, nu, txid, all_previous_outputs, previous_pq_outputs)
    }

    /// Compute the authorizing data commitment of this transaction as specified
    /// in [ZIP-244].
    ///
    /// Returns None for pre-v5 transactions.
    ///
    /// # Panics
    ///
    /// Panics if a PQ shielded transaction no longer matches its signed payment.
    /// After editing a transaction, call [`Self::checked_pq_shielded`] first to
    /// handle inconsistent fields as an error.
    ///
    /// [ZIP-244]: https://zips.z.cash/zip-0244.
    pub fn auth_digest(&self) -> Option<AuthDigest> {
        match self {
            Transaction::V1 { .. }
            | Transaction::V2 { .. }
            | Transaction::V3 { .. }
            | Transaction::V4 { .. } => None,
            Transaction::V5 { .. } | Transaction::V6 { .. } | Transaction::V7 { .. } => {
                Some(AuthDigest::from(self))
            }
        }
    }

    /// Compute this transaction's ID (txid) and ZIP-244 authorizing-data digest
    /// together, sharing the native ZIP-244 decomposition used by both
    /// computations.
    ///
    /// Returns `None` for the auth digest of pre-v5 transactions.
    ///
    /// # Panics
    ///
    /// Panics if a PQ shielded transaction no longer matches its signed payment.
    /// After editing a transaction, call [`Self::checked_pq_shielded`] first to
    /// handle inconsistent fields as an error.
    pub fn txid_and_auth_digest(&self) -> (Hash, Option<AuthDigest>) {
        match self {
            Transaction::V1 { .. }
            | Transaction::V2 { .. }
            | Transaction::V3 { .. }
            | Transaction::V4 { .. } => (self.hash(), None),
            Transaction::V5 { .. } => {
                let (txid, auth_digest) =
                    crate::primitives::zcash_primitives::txid_and_auth_digest(self);
                (txid, Some(auth_digest))
            }
            Transaction::V6 { .. } | Transaction::V7 { .. } => {
                let (txid, auth_digest) =
                    crate::primitives::zcash_primitives::txid_and_auth_digest(self);
                (txid, Some(auth_digest))
            }
        }
    }

    // other properties

    /// Does this transaction have transparent inputs, legacy or post-quantum?
    pub fn has_transparent_inputs(&self) -> bool {
        !self.inputs().is_empty() || !self.pq_inputs().is_empty()
    }

    /// Does this transaction have transparent outputs, legacy or post-quantum?
    pub fn has_transparent_outputs(&self) -> bool {
        !self.outputs().is_empty() || !self.pq_outputs().is_empty()
    }

    /// Does this transaction have transparent or shielded inputs?
    pub fn has_transparent_or_shielded_inputs(&self) -> bool {
        self.has_transparent_inputs() || self.has_shielded_inputs()
    }

    /// Does this transaction have shielded inputs?
    ///
    /// See [`Self::has_transparent_or_shielded_inputs`] for details.
    pub fn has_shielded_inputs(&self) -> bool {
        self.ironwood_join_split().is_some()
            || v7::V7Ref::of(self)
                .and_then(|view| view.sapling_withdrawal())
                .is_some()
            || self.joinsplit_count() > 0
            || self.sapling_spends_per_anchor().count() > 0
            || (self.orchard_actions().count() > 0
                && self
                    .orchard_flags()
                    .unwrap_or_else(orchard::Flags::empty)
                    .contains(orchard::Flags::ENABLE_SPENDS))
            || (self.ironwood_actions().count() > 0
                && self
                    .ironwood_flags()
                    .unwrap_or_else(ironwood::Flags::empty)
                    .contains(ironwood::Flags::ENABLE_SPENDS))
    }

    /// Does this transaction have shielded outputs?
    ///
    /// See [`Self::has_transparent_or_shielded_outputs`] for details.
    pub fn has_shielded_outputs(&self) -> bool {
        self.ironwood_join_split().is_some()
            || self.joinsplit_count() > 0
            || self.sapling_outputs().count() > 0
            || (self.orchard_actions().count() > 0
                && self
                    .orchard_flags()
                    .unwrap_or_else(orchard::Flags::empty)
                    .contains(orchard::Flags::ENABLE_OUTPUTS))
            || (self.ironwood_actions().count() > 0
                && self
                    .ironwood_flags()
                    .unwrap_or_else(ironwood::Flags::empty)
                    .contains(ironwood::Flags::ENABLE_OUTPUTS))
    }

    /// Does this transaction have transparent or shielded outputs?
    pub fn has_transparent_or_shielded_outputs(&self) -> bool {
        self.has_transparent_outputs() || self.has_shielded_outputs()
    }

    /// Does this transaction has at least one flag when we have at least one orchard action?
    pub fn has_enough_orchard_flags(&self) -> bool {
        if self.version() < 5 || self.orchard_actions().count() == 0 {
            return true;
        }
        self.orchard_flags()
            .unwrap_or_else(orchard::Flags::empty)
            .intersects(orchard::Flags::ENABLE_SPENDS | orchard::Flags::ENABLE_OUTPUTS)
    }

    /// Does this transaction have at least one flag when we have at least one
    /// Ironwood action?
    pub fn has_enough_ironwood_flags(&self) -> bool {
        if self.version() < 6 || self.ironwood_actions().count() == 0 {
            return true;
        }
        self.ironwood_flags()
            .unwrap_or_else(ironwood::Flags::empty)
            .intersects(ironwood::Flags::ENABLE_SPENDS | ironwood::Flags::ENABLE_OUTPUTS)
    }

    /// Returns the [`CoinbaseSpendRestriction`] for this transaction,
    /// assuming it is mined at `spend_height`.
    pub fn coinbase_spend_restriction(
        &self,
        network: &Network,
        spend_height: block::Height,
    ) -> CoinbaseSpendRestriction {
        // Post-quantum outputs are transparent, so they count as transparent outputs here.
        if !self.has_transparent_outputs() || network.should_allow_unshielded_coinbase_spends() {
            // we know this transaction must have shielded outputs if it has no
            // transparent outputs, because of other consensus rules.
            CheckCoinbaseMaturity { spend_height }
        } else {
            DisallowCoinbaseSpend
        }
    }

    // header

    /// Return if the `fOverwintered` flag of this transaction is set.
    pub fn is_overwintered(&self) -> bool {
        match self {
            Transaction::V1 { .. } | Transaction::V2 { .. } => false,
            Transaction::V3 { .. } | Transaction::V4 { .. } | Transaction::V5 { .. } => true,
            Transaction::V6 { .. } | Transaction::V7 { .. } => true,
        }
    }

    /// Returns the version of this transaction.
    ///
    /// Note that the returned version is equal to `effectiveVersion`, described in [§ 7.1
    /// Transaction Encoding and Consensus]:
    ///
    /// > `effectiveVersion` [...] is equal to `min(2, version)` when `fOverwintered = 0` and to
    /// > `version` otherwise.
    ///
    /// Zebra handles the `fOverwintered` flag via the [`Self::is_overwintered`] method.
    ///
    /// [§ 7.1 Transaction Encoding and Consensus]: <https://zips.z.cash/protocol/protocol.pdf#txnencoding>
    pub fn version(&self) -> u32 {
        match self {
            Transaction::V1 { .. } => 1,
            Transaction::V2 { .. } => 2,
            Transaction::V3 { .. } => 3,
            Transaction::V4 { .. } => 4,
            Transaction::V5 { .. } => 5,
            Transaction::V6 { .. } => 6,
            Transaction::V7 { .. } => 7,
        }
    }

    /// Get this transaction's lock time.
    pub fn lock_time(&self) -> Option<LockTime> {
        let lock_time = match self {
            Transaction::V1 { lock_time, .. }
            | Transaction::V2 { lock_time, .. }
            | Transaction::V3 { lock_time, .. }
            | Transaction::V4 { lock_time, .. }
            | Transaction::V5 { lock_time, .. } => *lock_time,
            Transaction::V6 { lock_time, .. } | Transaction::V7 { lock_time, .. } => *lock_time,
        };

        // `zcashd` checks that the block height is greater than the lock height.
        // This check allows the genesis block transaction, which would otherwise be invalid.
        // (Or have to use a lock time.)
        //
        // It matches the `zcashd` check here:
        // https://github.com/zcash/zcash/blob/1a7c2a3b04bcad6549be6d571bfdff8af9a2c814/src/main.cpp#L720
        if lock_time == LockTime::unlocked() {
            return None;
        }

        // Consensus rule:
        //
        // > The transaction must be finalized: either its locktime must be in the past (or less
        // > than or equal to the current block height), or all of its sequence numbers must be
        // > 0xffffffff.
        //
        // In `zcashd`, this rule applies to both coinbase and prevout input sequence numbers.
        //
        // Unlike Bitcoin, Zcash allows transactions with no transparent inputs. These transactions
        // only have shielded inputs. Surprisingly, the `zcashd` implementation ignores the lock
        // time in these transactions. `zcashd` only checks the lock time when it finds a
        // transparent input sequence number that is not `u32::MAX`.
        //
        // https://developer.bitcoin.org/devguide/transactions.html#non-standard-transactions
        //
        // The inputs of a v7 post-quantum (PQ) transparent bundle carry sequence numbers too,
        // and any one of them that is not `u32::MAX` turns the lock time on, as a legacy
        // input's does.
        let has_sequence_number_enabling_lock_time = self
            .inputs()
            .iter()
            .map(transparent::Input::sequence)
            .chain(self.pq_inputs().iter().map(|input| input.sequence))
            .any(|sequence_number| sequence_number != u32::MAX);

        if has_sequence_number_enabling_lock_time {
            Some(lock_time)
        } else {
            None
        }
    }

    /// Get the raw lock time value.
    ///
    /// A v7 transaction without transparent inputs has no encoded lock time, which
    /// [ZIP 248] takes to be 0, whatever its `lock_time` field holds.
    ///
    /// [ZIP 248]: https://zips.z.cash/zip-0248
    pub fn raw_lock_time(&self) -> u32 {
        let lock_time = match self {
            Transaction::V1 { lock_time, .. }
            | Transaction::V2 { lock_time, .. }
            | Transaction::V3 { lock_time, .. }
            | Transaction::V4 { lock_time, .. }
            | Transaction::V5 { lock_time, .. } => *lock_time,
            Transaction::V7 {
                inputs, v7_fields, ..
            } if inputs.is_empty() && v7_fields.pq_inputs.is_empty() => LockTime::unlocked(),
            Transaction::V6 { lock_time, .. } | Transaction::V7 { lock_time, .. } => *lock_time,
        };
        let mut lock_time_bytes = Vec::new();
        lock_time
            .zcash_serialize(&mut lock_time_bytes)
            .expect("lock_time should serialize");
        u32::from_le_bytes(
            lock_time_bytes
                .try_into()
                .expect("should serialize as 4 bytes"),
        )
    }

    /// Returns `true` if this transaction's `lock_time` is a [`LockTime::Time`].
    /// Returns `false` if it is a [`LockTime::Height`] (locked or unlocked), is unlocked,
    /// or if the input sequence numbers (legacy and PQ) have disabled lock times.
    pub fn lock_time_is_time(&self) -> bool {
        if let Some(lock_time) = self.lock_time() {
            return lock_time.is_time();
        }

        false
    }

    /// Get this transaction's expiry height, if any.
    pub fn expiry_height(&self) -> Option<block::Height> {
        match self {
            Transaction::V1 { .. } | Transaction::V2 { .. } => None,
            Transaction::V3 { expiry_height, .. }
            | Transaction::V4 { expiry_height, .. }
            | Transaction::V5 { expiry_height, .. } => match expiry_height {
                // Consensus rule:
                // > No limit: To set no limit on transactions (so that they do not expire), nExpiryHeight should be set to 0.
                // https://zips.z.cash/zip-0203#specification
                block::Height(0) => None,
                block::Height(expiry_height) => Some(block::Height(*expiry_height)),
            },
            Transaction::V6 { expiry_height, .. } | Transaction::V7 { expiry_height, .. } => {
                match expiry_height {
                    // # Consensus
                    //
                    // > No limit: To set no limit on transactions (so that they do not expire), nExpiryHeight should be set to 0.
                    // https://zips.z.cash/zip-0203#specification
                    block::Height(0) => None,
                    block::Height(expiry_height) => Some(block::Height(*expiry_height)),
                }
            }
        }
    }

    /// Get this transaction's network upgrade field, if any.
    /// This field is serialized as `nConsensusBranchId` ([7.1]).
    ///
    /// [7.1]: https://zips.z.cash/protocol/nu5.pdf#txnencodingandconsensus
    pub fn network_upgrade(&self) -> Option<NetworkUpgrade> {
        match self {
            Transaction::V1 { .. }
            | Transaction::V2 { .. }
            | Transaction::V3 { .. }
            | Transaction::V4 { .. } => None,
            Transaction::V5 {
                network_upgrade, ..
            } => Some(*network_upgrade),
            Transaction::V6 {
                network_upgrade, ..
            }
            | Transaction::V7 {
                network_upgrade, ..
            } => Some(*network_upgrade),
        }
    }

    // transparent

    /// Access the transparent inputs of this transaction, regardless of version.
    pub fn inputs(&self) -> &[transparent::Input] {
        match self {
            Transaction::V1 { ref inputs, .. } => inputs,
            Transaction::V2 { ref inputs, .. } => inputs,
            Transaction::V3 { ref inputs, .. } => inputs,
            Transaction::V4 { ref inputs, .. } => inputs,
            Transaction::V5 { ref inputs, .. } => inputs,
            Transaction::V6 { ref inputs, .. } | Transaction::V7 { ref inputs, .. } => inputs,
        }
    }

    /// Access the [`transparent::OutPoint`]s spent by this transaction: those of its
    /// legacy [`transparent::Input`]s, then those of its post-quantum (PQ) inputs. Both
    /// kinds of coin share one UTXO set.
    pub fn spent_outpoints(&self) -> impl Iterator<Item = transparent::OutPoint> + '_ {
        self.inputs()
            .iter()
            .filter_map(transparent::Input::outpoint)
            .chain(self.pq_inputs().iter().map(|input| input.outpoint))
    }

    /// Access the post-quantum (PQ) inputs of a v7 transaction's transparent bundle, or
    /// nothing for other transactions.
    pub fn pq_inputs(&self) -> &[transparent::PqInput] {
        self.v7_fields()
            .map_or(&[], |fields| fields.pq_inputs.as_slice())
    }

    /// How the post-quantum (PQ) inputs of a v7 transaction are authorized: individually
    /// for a transaction without PQ inputs and for other transaction versions.
    pub fn pq_sighash_variant(&self) -> transparent::PqSighashVariant {
        self.v7_fields()
            .map_or_else(Default::default, |fields| fields.pq_sighash_variant)
    }

    /// Returns how many of the post-quantum (PQ) inputs, from the first, carry a script
    /// that runs: every input when each is authorized on its own, and only the first when
    /// they share one authorization.
    ///
    /// Returns `None` for a sighash variant this node does not know. The decoder never
    /// produces one, and every caller rejects it rather than treat it as either known
    /// variant.
    pub fn scripted_pq_inputs(&self) -> Option<usize> {
        let inputs = self.pq_inputs().len();
        match self.pq_sighash_variant() {
            transparent::PqSighashVariant::Individual => Some(inputs),
            transparent::PqSighashVariant::Shared => Some(inputs.min(1)),
            _ => None,
        }
    }

    /// Access the post-quantum (PQ) outputs of a v7 transaction's transparent bundle, or
    /// nothing for other transactions.
    ///
    /// PQ output `j` has the output index `self.outputs().len() + j`.
    pub fn pq_outputs(&self) -> &[transparent::PqOutput] {
        self.v7_fields()
            .map_or(&[], |fields| fields.pq_outputs.as_slice())
    }

    /// Returns the digest that the signature on the PQ input at `input_index` of a v7
    /// transaction signs, or `None` if the transaction is not v7, has no such input,
    /// `hash_type` is not `SIGHASH_ALL`, the spent outputs do not match the inputs, or its
    /// PQ inputs share one authorization and it also has legacy transparent inputs.
    ///
    /// `previous_outputs` are the outputs the legacy inputs spend, in input order, and
    /// `previous_pq_outputs` the PQ coins the PQ inputs spend, in PQ input order.
    pub fn v7_pq_input_sighash(
        &self,
        previous_outputs: &[transparent::Output],
        previous_pq_outputs: &[transparent::PqOutput],
        hash_type: HashType,
        input_index: usize,
    ) -> Option<SigHash> {
        if hash_type != HashType::ALL
            || input_index >= self.pq_inputs().len()
            || previous_outputs.len() != self.inputs().len()
            || previous_pq_outputs.len() != self.pq_inputs().len()
        {
            return None;
        }
        crate::primitives::zcash_primitives::PrecomputedTxData::new(
            self,
            self.network_upgrade()?,
            previous_outputs.to_vec().into(),
        )
        .ok()?
        .pq_signature_hash(input_index, previous_pq_outputs)
    }

    /// Access the transparent outputs of this transaction, regardless of version.
    pub fn outputs(&self) -> &[transparent::Output] {
        match self {
            Transaction::V1 { ref outputs, .. } => outputs,
            Transaction::V2 { ref outputs, .. } => outputs,
            Transaction::V3 { ref outputs, .. } => outputs,
            Transaction::V4 { ref outputs, .. } => outputs,
            Transaction::V5 { ref outputs, .. } => outputs,
            Transaction::V6 { ref outputs, .. } | Transaction::V7 { ref outputs, .. } => outputs,
        }
    }

    /// Returns `true` if this is a coinbase transaction: before v7, it has a single input
    /// and that input is a coinbase input (null prevout), and from v7 on, it has a coinbase
    /// bundle.
    pub fn is_coinbase(&self) -> bool {
        match self.v7_fields() {
            Some(v7_fields) => v7_fields.coinbase.is_some(),
            None => {
                self.inputs().len() == 1
                    && matches!(
                        self.inputs().first(),
                        Some(transparent::Input::Coinbase { .. })
                    )
            }
        }
    }

    /// Returns the block height that a coinbase transaction commits to.
    ///
    /// Before v7, the height is encoded in the script of the first input (BIP 34), and
    /// this returns `None` if that input is not a coinbase input. From v7 on, it is the
    /// coinbase bundle's `blockHeight` field, and this returns `None` if there is no
    /// coinbase bundle.
    pub fn coinbase_height(&self) -> Option<block::Height> {
        match self.v7_fields() {
            Some(v7_fields) => v7_fields.coinbase.as_ref().map(v7::CoinbaseBundle::height),
            None => match self.inputs().first() {
                Some(transparent::Input::Coinbase { height, .. }) => Some(*height),
                _ => None,
            },
        }
    }

    /// Returns the v7 coinbase bundle, or `None` if this is not a v7 coinbase transaction.
    pub fn v7_coinbase(&self) -> Option<&v7::CoinbaseBundle> {
        self.v7_fields()?.coinbase.as_ref()
    }

    /// Returns every [ZIP 248] bundle present in a v7 transaction, including PQ shielded
    /// variants, in bundle type order. Earlier versions return an empty list.
    ///
    /// [ZIP 248]: https://zips.z.cash/zip-0248
    pub fn v7_bundles(&self) -> Vec<v7::BundleKind> {
        v7::V7Ref::of(self).map_or_else(Vec::new, |v7| v7.bundles())
    }

    /// Checks the [ZIP 248] rules that a v7 transaction decides by itself, with the
    /// `zcash_primitives` check that implements them: the fee sign, the value pool deltas
    /// summing to zero, an input and an output, a nonnegative Orchard pool balance, the
    /// transparent delta of a transaction without transparent inputs, and a coinbase
    /// transaction's delta and expiry height against its coinbase bundle. Earlier versions
    /// pass without a conversion.
    ///
    /// `zcash_primitives` checks, when decoding, some rules that this crate's decoder leaves
    /// to consensus: bundle availability, the bundle-local rules, the ZIP 203 expiry height
    /// range, and that each Orchard and Ironwood action's `rk` is a valid point. A
    /// transaction that breaks one of them is [`v7::RuleCheckError::Unrepresentable`].
    ///
    /// [ZIP 248]: https://zips.z.cash/zip-0248
    pub fn check_v7_transaction_rules(&self, nu: NetworkUpgrade) -> Result<(), v7::RuleCheckError> {
        let Some(view) = v7::V7Ref::of(self) else {
            return Ok(());
        };
        if view.contains_pq_shielded_bundles() {
            if nu != NetworkUpgrade::Nu9 {
                return Err(v7::RuleCheckError::Unrepresentable(
                    crate::Error::Conversion("recovery requires NU9".into()),
                ));
            }
            return view.check_pq_shielded_rules();
        }
        if let Some(result) = view.check_non_shielded_non_coinbase_rules(nu) {
            return result;
        }
        self.to_librustzcash_data(nu)
            .map_err(v7::RuleCheckError::Unrepresentable)?
            .check_v7_transaction_rules()
            .map_err(v7::RuleCheckError::Rule)
    }

    /// Returns the `mValuePoolDeltas` of a v7 transaction in encoding order, including
    /// the Sapling, Orchard, and Ironwood balancing values, or `None` before v7.
    pub fn value_pool_deltas(&self) -> Option<Vec<(v7::BundleKind, Amount<NegativeAllowed>)>> {
        v7::V7Ref::of(self).map(|v7| v7.value_pool_deltas())
    }

    /// Returns the signed fee delta for a v7 transaction.
    pub fn v7_fee_delta(&self) -> Option<Amount<NegativeAllowed>> {
        self.v7_fields().map(|fields| fields.value_deltas.fee)
    }

    /// Returns the common v7 fields.
    pub fn v7_fields(&self) -> Option<&v7::V7Fields> {
        match self {
            Transaction::V7 { v7_fields, .. } => Some(v7_fields),
            _ => None,
        }
    }

    /// Returns `true` if this transaction has valid inputs for a non-coinbase
    /// transaction, that is, does not have any coinbase input (non-null prevouts) and,
    /// from v7 on, has no coinbase bundle.
    ///
    /// Note that it's possible for a transaction return false in both
    /// [`Transaction::is_coinbase`] and [`Transaction::is_valid_non_coinbase`],
    /// though those transactions will be rejected.
    pub fn is_valid_non_coinbase(&self) -> bool {
        self.v7_coinbase().is_none()
            && self
                .inputs()
                .iter()
                .all(|input| matches!(input, transparent::Input::PrevOut { .. }))
    }

    // sprout

    /// Returns the Sprout `JoinSplit<Groth16Proof>`s in this transaction, regardless of version.
    pub fn sprout_groth16_joinsplits(
        &self,
    ) -> Box<dyn Iterator<Item = &sprout::JoinSplit<Groth16Proof>> + '_> {
        match self {
            // JoinSplits with Groth16 Proofs
            Transaction::V4 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => Box::new(joinsplit_data.joinsplits()),

            // No JoinSplits / JoinSplits with BCTV14 proofs
            Transaction::V1 { .. }
            | Transaction::V2 { .. }
            | Transaction::V3 { .. }
            | Transaction::V4 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V5 { .. } => Box::new(std::iter::empty()),
            Transaction::V6 { .. } | Transaction::V7 { .. } => Box::new(std::iter::empty()),
        }
    }

    /// Returns the Sprout `GenericJoinSplit`s in this transaction, regardless of version.
    pub fn sprout_joinsplits(&self) -> Box<dyn Iterator<Item = sprout::GenericJoinSplit> + '_> {
        match self {
            // JoinSplits with Bctv14 Proofs
            Transaction::V2 {
                joinsplit_data: Some(joinsplit_data),
                ..
            }
            | Transaction::V3 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => Box::new(joinsplit_data.joinsplits().map(|js| js.clone().into())),
            // JoinSplits with Groth Proofs
            Transaction::V4 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => Box::new(joinsplit_data.joinsplits().map(|js| js.clone().into())),
            // No JoinSplits
            Transaction::V1 { .. }
            | Transaction::V2 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V3 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V4 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V5 { .. } => Box::new(std::iter::empty()),
            Transaction::V6 { .. } | Transaction::V7 { .. } => Box::new(std::iter::empty()),
        }
    }

    /// Returns the number of `JoinSplit`s in this transaction, regardless of version.
    pub fn joinsplit_count(&self) -> usize {
        match self {
            // JoinSplits with Bctv14 Proofs
            Transaction::V2 {
                joinsplit_data: Some(joinsplit_data),
                ..
            }
            | Transaction::V3 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => joinsplit_data.joinsplits().count(),
            // JoinSplits with Groth Proofs
            Transaction::V4 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => joinsplit_data.joinsplits().count(),
            // No JoinSplits
            Transaction::V1 { .. }
            | Transaction::V2 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V3 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V4 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V5 { .. } => 0,
            Transaction::V6 { .. } | Transaction::V7 { .. } => 0,
        }
    }

    /// Access the sprout::Nullifiers in this transaction, regardless of version.
    pub fn sprout_nullifiers(&self) -> Box<dyn Iterator<Item = &sprout::Nullifier> + '_> {
        // This function returns a boxed iterator because the different
        // transaction variants end up having different iterator types
        // (we could extract bctv and groth as separate iterators, then chain
        // them together, but that would be much harder to read and maintain)
        match self {
            // JoinSplits with Bctv14 Proofs
            Transaction::V2 {
                joinsplit_data: Some(joinsplit_data),
                ..
            }
            | Transaction::V3 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => Box::new(joinsplit_data.nullifiers()),
            // JoinSplits with Groth Proofs
            Transaction::V4 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => Box::new(joinsplit_data.nullifiers()),
            // No JoinSplits
            Transaction::V1 { .. }
            | Transaction::V2 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V3 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V4 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V5 { .. } => Box::new(std::iter::empty()),
            Transaction::V6 { .. } | Transaction::V7 { .. } => Box::new(std::iter::empty()),
        }
    }

    /// Access the JoinSplit public validating key in this transaction,
    /// regardless of version, if any.
    #[cfg(any(test, feature = "proptest-impl"))]
    pub fn sprout_joinsplit_pub_key(&self) -> Option<JoinSplitPubKey> {
        match self {
            // JoinSplits with Bctv14 Proofs
            Transaction::V2 {
                joinsplit_data: Some(joinsplit_data),
                ..
            }
            | Transaction::V3 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => Some(joinsplit_data.pub_key),
            // JoinSplits with Groth Proofs
            Transaction::V4 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => Some(joinsplit_data.pub_key),
            // No JoinSplits
            Transaction::V1 { .. }
            | Transaction::V2 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V3 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V4 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V5 { .. } => None,
            Transaction::V6 { .. } | Transaction::V7 { .. } => None,
        }
    }

    /// Return if the transaction has any Sprout JoinSplit data.
    pub fn has_sprout_joinsplit_data(&self) -> bool {
        match self {
            // No JoinSplits
            Transaction::V1 { .. } | Transaction::V5 { .. } => false,
            Transaction::V6 { .. } | Transaction::V7 { .. } => false,

            // JoinSplits-on-BCTV14
            Transaction::V2 { joinsplit_data, .. } | Transaction::V3 { joinsplit_data, .. } => {
                joinsplit_data.is_some()
            }

            // JoinSplits-on-Groth16
            Transaction::V4 { joinsplit_data, .. } => joinsplit_data.is_some(),
        }
    }

    /// Returns the Sprout note commitments in this transaction.
    pub fn sprout_note_commitments(
        &self,
    ) -> Box<dyn Iterator<Item = &sprout::commitment::NoteCommitment> + '_> {
        match self {
            // Return [`NoteCommitment`]s with [`Bctv14Proof`]s.
            Transaction::V2 {
                joinsplit_data: Some(joinsplit_data),
                ..
            }
            | Transaction::V3 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => Box::new(joinsplit_data.note_commitments()),

            // Return [`NoteCommitment`]s with [`Groth16Proof`]s.
            Transaction::V4 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => Box::new(joinsplit_data.note_commitments()),

            // Return an empty iterator.
            Transaction::V2 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V3 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V4 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V1 { .. }
            | Transaction::V5 { .. } => Box::new(std::iter::empty()),
            Transaction::V6 { .. } | Transaction::V7 { .. } => Box::new(std::iter::empty()),
        }
    }

    // sapling

    /// Access shared-anchor Sapling shielded data in this transaction, if it
    /// has any.
    fn sapling_shielded_data(&self) -> Option<&sapling::ShieldedData<sapling::SharedAnchor>> {
        match self {
            Transaction::V5 {
                sapling_shielded_data,
                ..
            } => sapling_shielded_data.as_deref(),
            Transaction::V6 {
                sapling_shielded_data,
                ..
            } => sapling_shielded_data.as_deref(),
            Transaction::V7 {
                sapling_shielded_data,
                ..
            } => sapling_shielded_data
                .as_ref()
                .and_then(v7::PoolBundle::standard),
            _ => None,
        }
    }

    /// Access the deduplicated [`sapling::tree::Root`]s in this transaction,
    /// regardless of version.
    pub fn sapling_anchors(&self) -> Box<dyn Iterator<Item = sapling::tree::Root> + '_> {
        // This function returns a boxed iterator because the different
        // transaction variants end up having different iterator types
        match self {
            Transaction::V4 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            } => Box::new(sapling_shielded_data.anchors()),

            Transaction::V5 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            } => Box::new(sapling_shielded_data.anchors()),

            Transaction::V6 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            }
            | Transaction::V7 {
                sapling_shielded_data: Some(v7::PoolBundle::Standard(sapling_shielded_data)),
                ..
            } => Box::new(sapling_shielded_data.anchors()),

            // No Spends
            Transaction::V1 { .. }
            | Transaction::V2 { .. }
            | Transaction::V3 { .. }
            | Transaction::V4 {
                sapling_shielded_data: None,
                ..
            }
            | Transaction::V5 {
                sapling_shielded_data: None,
                ..
            } => Box::new(std::iter::empty()),
            Transaction::V6 {
                sapling_shielded_data: None,
                ..
            }
            | Transaction::V7 {
                sapling_shielded_data: None | Some(v7::PoolBundle::PqShielded(_)),
                ..
            } => Box::new(std::iter::empty()),
        }
    }

    /// Iterate over the sapling [`Spend`](sapling::Spend)s for this transaction,
    /// returning `Spend<PerSpendAnchor>` regardless of the underlying
    /// transaction version.
    ///
    /// Shared anchors in V5 transactions are copied into each sapling spend.
    /// This allows the same code to validate spends from V4 and V5 transactions.
    ///
    /// # Correctness
    ///
    /// Do not use this function for serialization.
    pub fn sapling_spends_per_anchor(
        &self,
    ) -> Box<dyn Iterator<Item = sapling::Spend<sapling::PerSpendAnchor>> + '_> {
        match self {
            Transaction::V4 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            } => Box::new(sapling_shielded_data.spends_per_anchor()),
            Transaction::V5 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            } => Box::new(sapling_shielded_data.spends_per_anchor()),
            Transaction::V6 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            }
            | Transaction::V7 {
                sapling_shielded_data: Some(v7::PoolBundle::Standard(sapling_shielded_data)),
                ..
            } => Box::new(sapling_shielded_data.spends_per_anchor()),

            // No Spends
            Transaction::V1 { .. }
            | Transaction::V2 { .. }
            | Transaction::V3 { .. }
            | Transaction::V4 {
                sapling_shielded_data: None,
                ..
            }
            | Transaction::V5 {
                sapling_shielded_data: None,
                ..
            } => Box::new(std::iter::empty()),
            Transaction::V6 {
                sapling_shielded_data: None,
                ..
            }
            | Transaction::V7 {
                sapling_shielded_data: None | Some(v7::PoolBundle::PqShielded(_)),
                ..
            } => Box::new(std::iter::empty()),
        }
    }

    /// Iterate over the sapling [`Output`](sapling::Output)s for this
    /// transaction
    pub fn sapling_outputs(&self) -> Box<dyn Iterator<Item = &sapling::Output> + '_> {
        self.map_sapling_outputs(std::convert::identity)
    }

    /// Keep recovery leaves and note commitments in the same output order across versions.
    /// Map before boxing so each caller needs only one iterator allocation.
    fn map_sapling_outputs<'a, T: 'a>(
        &'a self,
        map: impl FnMut(&'a sapling::Output) -> T + 'a,
    ) -> Box<dyn Iterator<Item = T> + 'a> {
        match self {
            Transaction::V4 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            } => Box::new(sapling_shielded_data.outputs().map(map)),
            Transaction::V5 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            } => Box::new(sapling_shielded_data.outputs().map(map)),
            Transaction::V6 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            }
            | Transaction::V7 {
                sapling_shielded_data: Some(v7::PoolBundle::Standard(sapling_shielded_data)),
                ..
            } => Box::new(sapling_shielded_data.outputs().map(map)),

            // No Outputs
            Transaction::V1 { .. }
            | Transaction::V2 { .. }
            | Transaction::V3 { .. }
            | Transaction::V4 {
                sapling_shielded_data: None,
                ..
            }
            | Transaction::V5 {
                sapling_shielded_data: None,
                ..
            } => Box::new(std::iter::empty()),
            Transaction::V6 {
                sapling_shielded_data: None,
                ..
            }
            | Transaction::V7 {
                sapling_shielded_data: None | Some(v7::PoolBundle::PqShielded(_)),
                ..
            } => Box::new(std::iter::empty()),
        }
    }

    /// Access the sapling::Nullifiers in this transaction, regardless of version.
    pub fn sapling_nullifiers(&self) -> Box<dyn Iterator<Item = &sapling::Nullifier> + '_> {
        // This function returns a boxed iterator because the different
        // transaction variants end up having different iterator types
        match self {
            Transaction::V7 {
                sapling_shielded_data: Some(v7::PoolBundle::PqShielded(r)),
                ..
            } => Box::new(r.nullifiers.iter()),
            // Spends with Groth Proofs
            Transaction::V4 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            } => Box::new(sapling_shielded_data.nullifiers()),
            Transaction::V5 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            } => Box::new(sapling_shielded_data.nullifiers()),
            Transaction::V6 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            }
            | Transaction::V7 {
                sapling_shielded_data: Some(v7::PoolBundle::Standard(sapling_shielded_data)),
                ..
            } => Box::new(sapling_shielded_data.nullifiers()),

            // No Spends
            Transaction::V1 { .. }
            | Transaction::V2 { .. }
            | Transaction::V3 { .. }
            | Transaction::V4 {
                sapling_shielded_data: None,
                ..
            }
            | Transaction::V5 {
                sapling_shielded_data: None,
                ..
            } => Box::new(std::iter::empty()),
            Transaction::V6 {
                sapling_shielded_data: None,
                ..
            }
            | Transaction::V7 {
                sapling_shielded_data: None,
                ..
            } => Box::new(std::iter::empty()),
        }
    }

    /// Returns the Sapling note commitments in this transaction, regardless of version.
    pub fn sapling_note_commitments(
        &self,
    ) -> Box<dyn Iterator<Item = &sapling_crypto::note::ExtractedNoteCommitment> + '_> {
        self.map_sapling_outputs(|output| &output.cm_u)
    }

    /// Whether ordinary Sapling transfers are present. Withdrawals are excluded.
    pub fn has_standard_sapling_bundle(&self) -> bool {
        match self {
            Transaction::V1 { .. } | Transaction::V2 { .. } | Transaction::V3 { .. } => false,
            Transaction::V4 {
                sapling_shielded_data,
                ..
            } => sapling_shielded_data.is_some(),
            Transaction::V5 {
                sapling_shielded_data,
                ..
            } => sapling_shielded_data.is_some(),
            Transaction::V6 {
                sapling_shielded_data,
                ..
            } => sapling_shielded_data.is_some(),
            Transaction::V7 {
                sapling_shielded_data,
                ..
            } => sapling_shielded_data
                .as_ref()
                .and_then(v7::PoolBundle::standard)
                .is_some(),
        }
    }

    /// Returns true if every Sapling value commitment and ephemeral public key in
    /// this transaction is a canonical, non-small-order Jubjub point (or the
    /// transaction has no Sapling data).
    ///
    /// These points are stored as raw bytes with their not-small-order check
    /// deferred from deserialization, to keep point decompression off the
    /// checkpoint-sync hot path. The semantic verifier calls this on untrusted
    /// transactions; the checkpoint verifier trusts block hashes and skips it.
    pub fn sapling_point_encodings_are_valid(&self) -> bool {
        match self {
            Transaction::V4 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            } => sapling_shielded_data.point_encodings_are_valid(),
            Transaction::V5 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            } => sapling_shielded_data.point_encodings_are_valid(),
            Transaction::V6 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            }
            | Transaction::V7 {
                sapling_shielded_data: Some(v7::PoolBundle::Standard(sapling_shielded_data)),
                ..
            } => sapling_shielded_data.point_encodings_are_valid(),
            _ => true,
        }
    }

    fn orchard_key_switch(&self) -> Option<&v7::OrchardKeySwitch> {
        v7::V7Ref::of(self)?.orchard_key_switch()
    }

    pub(crate) fn ironwood_join_split(&self) -> Option<&v7::JoinSplit> {
        v7::V7Ref::of(self)?.join_split()
    }

    // orchard

    /// Access the [`orchard::ShieldedData`] in this transaction,
    /// regardless of version.
    pub fn orchard_shielded_data(&self) -> Option<&orchard::ShieldedData> {
        match self {
            // Maybe Orchard shielded data
            Transaction::V5 {
                orchard_shielded_data,
                ..
            } => orchard_shielded_data.as_deref(),
            Transaction::V6 {
                orchard_shielded_data,
                ..
            } => orchard_shielded_data.as_deref(),
            Transaction::V7 {
                orchard_shielded_data,
                ..
            } => orchard_shielded_data
                .as_ref()
                .and_then(v7::PoolBundle::standard),

            // No Orchard shielded data
            Transaction::V1 { .. }
            | Transaction::V2 { .. }
            | Transaction::V3 { .. }
            | Transaction::V4 { .. } => None,
        }
    }

    /// Iterate over the [`orchard::Action`]s in this transaction, if there are any,
    /// regardless of version.
    pub fn orchard_actions(&self) -> impl Iterator<Item = &orchard::Action> {
        self.orchard_shielded_data()
            .into_iter()
            .flat_map(orchard::ShieldedData::actions)
    }

    /// Returns this transaction's [`ShieldedActionCounts`], used to enforce the
    /// ZIP 218 per-block shielded limits.
    ///
    /// The spends and outputs of a Sapling withdrawal, a key switch and a payment made of
    /// JoinSplits are in none of the fields that ZIP 218 counts, so they have their own count.
    /// These operations are only valid from NU9, so blocks before it are unaffected.
    pub fn shielded_action_counts(&self) -> ShieldedActionCounts {
        let count = |n: usize| u32::try_from(n).unwrap_or(u32::MAX);

        ShieldedActionCounts {
            orchard_actions: count(self.orchard_actions().count()),
            ironwood_actions: count(self.ironwood_actions().count()),
            sapling_ios: count(self.sapling_spends_per_anchor().count())
                .saturating_add(count(self.sapling_outputs().count())),
            sprout_joinsplits: count(self.joinsplit_count()),
            pq_shielded_units: count(self.pq_shielded_units()),
        }
    }

    /// Access the [`orchard::Nullifier`]s in this transaction, if there are any,
    /// regardless of version.
    pub fn orchard_nullifiers(&self) -> impl Iterator<Item = &orchard::Nullifier> {
        self.orchard_shielded_data()
            .into_iter()
            .flat_map(orchard::ShieldedData::nullifiers)
            .chain(
                self.orchard_key_switch()
                    .into_iter()
                    .flat_map(|r| r.nullifiers.iter()),
            )
    }

    /// Access the note commitments in this transaction, if there are any,
    /// regardless of version.
    pub fn orchard_note_commitments(&self) -> impl Iterator<Item = &pallas::Base> {
        self.orchard_shielded_data()
            .into_iter()
            .flat_map(orchard::ShieldedData::note_commitments)
    }

    /// Access the [`orchard::Flags`] in this transaction, if there is any,
    /// regardless of version.
    pub fn orchard_flags(&self) -> Option<orchard::shielded_data::Flags> {
        self.orchard_shielded_data()
            .map(|orchard_shielded_data| orchard_shielded_data.flags)
    }

    /// Whether ordinary Orchard actions are present. PQ shielded bundles are excluded.
    pub fn has_standard_orchard_bundle(&self) -> bool {
        self.orchard_shielded_data().is_some()
    }

    // ironwood

    /// Access the [`ironwood::ShieldedData`] in this transaction,
    /// regardless of version.
    pub fn ironwood_shielded_data(&self) -> Option<&ironwood::ShieldedData> {
        match self {
            Transaction::V6 {
                ironwood_shielded_data,
                ..
            } => ironwood_shielded_data.as_ref(),
            Transaction::V7 {
                ironwood_shielded_data,
                ..
            } => ironwood_shielded_data
                .as_ref()
                .and_then(v7::PoolBundle::standard),

            Transaction::V1 { .. }
            | Transaction::V2 { .. }
            | Transaction::V3 { .. }
            | Transaction::V4 { .. }
            | Transaction::V5 { .. } => None,
        }
    }

    /// Iterate over the [`ironwood::Action`]s in this transaction, if there
    /// are any, regardless of version.
    pub fn ironwood_actions(&self) -> impl Iterator<Item = &ironwood::Action> {
        self.ironwood_shielded_data()
            .into_iter()
            .flat_map(ironwood::ShieldedData::actions)
    }

    /// Access the [`ironwood::Nullifier`]s in this transaction, if there are
    /// any, regardless of version.
    pub fn ironwood_nullifiers(&self) -> impl Iterator<Item = &ironwood::Nullifier> {
        self.ironwood_shielded_data()
            .into_iter()
            .flat_map(ironwood::ShieldedData::nullifiers)
            .chain(
                self.ironwood_join_split()
                    .into_iter()
                    .flat_map(v7::JoinSplit::nullifiers),
            )
    }

    /// Access the Ironwood note commitments in this transaction, if there are
    /// any, regardless of version.
    pub fn ironwood_note_commitments(&self) -> impl Iterator<Item = &pallas::Base> {
        self.ironwood_shielded_data()
            .into_iter()
            .flat_map(ironwood::ShieldedData::note_commitments)
            .chain(
                self.ironwood_join_split()
                    .into_iter()
                    .flat_map(v7::JoinSplit::commitments),
            )
    }

    /// Access the [`ironwood::Flags`] in this transaction, if there is any,
    /// regardless of version.
    pub fn ironwood_flags(&self) -> Option<ironwood::Flags> {
        self.ironwood_shielded_data()
            .map(|ironwood_shielded_data| ironwood_shielded_data.flags)
    }

    /// Whether ordinary Ironwood actions are present. PQ shielded bundles are excluded.
    pub fn has_standard_ironwood_bundle(&self) -> bool {
        self.ironwood_shielded_data().is_some()
    }

    // value balances

    /// Return the transparent value balance,
    /// using the outputs spent by this transaction.
    ///
    /// See `transparent_value_balance` for details.
    #[cfg(any(test, feature = "proptest-impl"))]
    #[allow(clippy::unwrap_in_result)]
    fn transparent_value_balance_from_outputs(
        &self,
        outputs: &HashMap<transparent::OutPoint, transparent::Output>,
    ) -> Result<ValueBalance<NegativeAllowed>, ValueBalanceError> {
        let input_value = self
            .inputs()
            .iter()
            .map(|i| i.value_from_outputs(outputs))
            .chain(self.pq_inputs().iter().map(|input| {
                outputs
                    .get(&input.outpoint)
                    .expect("the caller must supply every spent output")
                    .value
            }))
            .sum::<Result<Amount<NonNegative>, AmountError>>()
            .map_err(ValueBalanceError::Transparent)?
            .constrain()
            .expect("conversion from NonNegative to NegativeAllowed is always valid");

        let output_value = self
            .outputs()
            .iter()
            .map(|o| o.value())
            .chain(self.pq_outputs().iter().map(transparent::PqOutput::value))
            .sum::<Result<Amount<NonNegative>, AmountError>>()
            .map_err(ValueBalanceError::Transparent)?
            .constrain()
            .expect("conversion from NonNegative to NegativeAllowed is always valid");

        (input_value - output_value)
            .map(ValueBalance::from_transparent_amount)
            .map_err(ValueBalanceError::Transparent)
    }

    /// Return the transparent value balance using borrowed UTXOs.
    fn transparent_value_balance_from_utxos<U>(
        &self,
        utxos: &HashMap<transparent::OutPoint, U>,
    ) -> Result<ValueBalance<NegativeAllowed>, ValueBalanceError>
    where
        U: AsRef<transparent::Utxo>,
    {
        self.transparent_value_balance_from_input_values(
            self.inputs()
                .iter()
                .map(|input| input.value_from_utxos(utxos))
                .chain(self.pq_inputs().iter().map(|input| {
                    utxos
                        .get(&input.outpoint)
                        .expect("the caller must supply every spent UTXO")
                        .as_ref()
                        .output
                        .value
                })),
        )
    }

    /// Return the transparent value balance using the value of every input.
    #[allow(clippy::unwrap_in_result)]
    fn transparent_value_balance_from_input_values(
        &self,
        input_values: impl Iterator<Item = Amount<NonNegative>>,
    ) -> Result<ValueBalance<NegativeAllowed>, ValueBalanceError> {
        // PQ coins have no chain value pool of their own: their inputs and outputs count
        // toward the transparent pool, alongside the legacy ones.
        let input_value = input_values
            .sum::<Result<Amount<NonNegative>, AmountError>>()
            .map_err(ValueBalanceError::Transparent)?
            .constrain()
            .expect("conversion from NonNegative to NegativeAllowed is always valid");

        let output_value = self
            .outputs()
            .iter()
            .map(|output| output.value())
            .chain(self.pq_outputs().iter().map(transparent::PqOutput::value))
            .sum::<Result<Amount<NonNegative>, AmountError>>()
            .map_err(ValueBalanceError::Transparent)?
            .constrain()
            .expect("conversion from NonNegative to NegativeAllowed is always valid");

        (input_value - output_value)
            .map(ValueBalance::from_transparent_amount)
            .map_err(ValueBalanceError::Transparent)
    }

    /// Returns the `vpub_old` fields from `JoinSplit`s in this transaction,
    /// regardless of version, in the order they appear in the transaction.
    ///
    /// These values are added to the sprout chain value pool,
    /// and removed from the value pool of this transaction.
    pub fn output_values_to_sprout(&self) -> Box<dyn Iterator<Item = &Amount<NonNegative>> + '_> {
        match self {
            // JoinSplits with Bctv14 Proofs
            Transaction::V2 {
                joinsplit_data: Some(joinsplit_data),
                ..
            }
            | Transaction::V3 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => Box::new(
                joinsplit_data
                    .joinsplits()
                    .map(|joinsplit| &joinsplit.vpub_old),
            ),
            // JoinSplits with Groth Proofs
            Transaction::V4 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => Box::new(
                joinsplit_data
                    .joinsplits()
                    .map(|joinsplit| &joinsplit.vpub_old),
            ),
            // No JoinSplits
            Transaction::V1 { .. }
            | Transaction::V2 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V3 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V4 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V5 { .. } => Box::new(std::iter::empty()),
            Transaction::V6 { .. } | Transaction::V7 { .. } => Box::new(std::iter::empty()),
        }
    }

    /// Returns the `vpub_new` fields from `JoinSplit`s in this transaction,
    /// regardless of version, in the order they appear in the transaction.
    ///
    /// These values are removed from the value pool of this transaction.
    /// and added to the sprout chain value pool.
    pub fn input_values_from_sprout(&self) -> Box<dyn Iterator<Item = &Amount<NonNegative>> + '_> {
        match self {
            // JoinSplits with Bctv14 Proofs
            Transaction::V2 {
                joinsplit_data: Some(joinsplit_data),
                ..
            }
            | Transaction::V3 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => Box::new(
                joinsplit_data
                    .joinsplits()
                    .map(|joinsplit| &joinsplit.vpub_new),
            ),
            // JoinSplits with Groth Proofs
            Transaction::V4 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => Box::new(
                joinsplit_data
                    .joinsplits()
                    .map(|joinsplit| &joinsplit.vpub_new),
            ),
            // No JoinSplits
            Transaction::V1 { .. }
            | Transaction::V2 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V3 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V4 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V5 { .. } => Box::new(std::iter::empty()),
            Transaction::V6 { .. } | Transaction::V7 { .. } => Box::new(std::iter::empty()),
        }
    }

    /// Return a list of sprout value balances,
    /// the changes in the transaction value pool due to each sprout `JoinSplit`.
    ///
    /// Each value balance is the sprout `vpub_new` field, minus the `vpub_old` field.
    ///
    /// See [`sprout_value_balance`][svb] for details.
    ///
    /// [svb]: crate::transaction::Transaction::sprout_value_balance
    fn sprout_joinsplit_value_balances(
        &self,
    ) -> impl Iterator<Item = ValueBalance<NegativeAllowed>> + '_ {
        let joinsplit_value_balances = match self {
            Transaction::V2 {
                joinsplit_data: Some(joinsplit_data),
                ..
            }
            | Transaction::V3 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => joinsplit_data.joinsplit_value_balances(),
            Transaction::V4 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => joinsplit_data.joinsplit_value_balances(),
            Transaction::V1 { .. }
            | Transaction::V2 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V3 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V4 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V5 { .. } => Box::new(iter::empty()),
            Transaction::V6 { .. } | Transaction::V7 { .. } => Box::new(iter::empty()),
        };

        joinsplit_value_balances.map(ValueBalance::from_sprout_amount)
    }

    /// Return the sprout value balance,
    /// the change in the transaction value pool due to sprout `JoinSplit`s.
    ///
    /// The sum of all sprout `vpub_new` fields, minus the sum of all `vpub_old` fields.
    ///
    /// Positive values are added to this transaction's value pool,
    /// and removed from the sprout chain value pool.
    /// Negative values are removed from this transaction,
    /// and added to the sprout pool.
    ///
    /// <https://zebra.zfnd.org/dev/rfcs/0012-value-pools.html#definitions>
    fn sprout_value_balance(&self) -> Result<ValueBalance<NegativeAllowed>, ValueBalanceError> {
        self.sprout_joinsplit_value_balances().sum()
    }

    /// Return the sapling value balance,
    /// the change in the transaction value pool due to sapling `Spend`s and `Output`s.
    ///
    /// Returns the `valueBalanceSapling` field in this transaction.
    ///
    /// Positive values are added to this transaction's value pool,
    /// and removed from the sapling chain value pool.
    /// Negative values are removed from this transaction,
    /// and added to sapling pool.
    ///
    /// <https://zebra.zfnd.org/dev/rfcs/0012-value-pools.html#definitions>
    pub fn sapling_value_balance(&self) -> ValueBalance<NegativeAllowed> {
        let sapling_value_balance = match self {
            Transaction::V7 {
                sapling_shielded_data: Some(bundle),
                ..
            } => bundle.value_balance(),
            Transaction::V4 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            } => sapling_shielded_data.value_balance,
            Transaction::V5 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            } => sapling_shielded_data.value_balance,
            Transaction::V6 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            } => sapling_shielded_data.value_balance,

            Transaction::V1 { .. }
            | Transaction::V2 { .. }
            | Transaction::V3 { .. }
            | Transaction::V4 {
                sapling_shielded_data: None,
                ..
            }
            | Transaction::V5 {
                sapling_shielded_data: None,
                ..
            } => Amount::zero(),
            Transaction::V6 {
                sapling_shielded_data: None,
                ..
            }
            | Transaction::V7 {
                sapling_shielded_data: None,
                ..
            } => Amount::zero(),
        };

        ValueBalance::from_sapling_amount(sapling_value_balance)
    }

    /// Returns the Sapling binding signature for this transaction.
    ///
    /// Returns `Some(binding_sig)` for transactions that contain Sapling shielded
    /// data (V4+), or `None` for transactions without Sapling components.
    pub fn sapling_binding_sig(&self) -> Option<Signature<Binding>> {
        match self {
            Transaction::V4 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            } => Some(sapling_shielded_data.binding_sig),
            Transaction::V5 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            } => Some(sapling_shielded_data.binding_sig),
            Transaction::V6 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            }
            | Transaction::V7 {
                sapling_shielded_data: Some(v7::PoolBundle::Standard(sapling_shielded_data)),
                ..
            } => Some(sapling_shielded_data.binding_sig),
            _ => None,
        }
    }

    /// Returns the JoinSplit public key for this transaction.
    ///
    /// Returns `Some(pub_key)` for transactions that contain JoinSplit data (V2-V4),
    /// or `None` for transactions without JoinSplit components or unsupported versions.
    ///
    /// ## Note
    /// JoinSplits are deprecated in favor of Sapling and Orchard
    pub fn joinsplit_pub_key(&self) -> Option<JoinSplitPubKey> {
        match self {
            Transaction::V2 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => Some(joinsplit_data.pub_key),
            Transaction::V3 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => Some(joinsplit_data.pub_key),
            Transaction::V4 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => Some(joinsplit_data.pub_key),
            _ => None,
        }
    }

    /// Returns the JoinSplit signature this for transaction.
    ///
    /// Returns `Some(signature)` for transactions that contain JoinSplit data (V2-V4),
    /// or `None` for transactions without JoinSplit components or unsupported versions.
    ///
    /// ## Note
    /// JoinSplits are deprecated in favor of Sapling and Orchard
    pub fn joinsplit_sig(&self) -> Option<JoinSplitSig> {
        match self {
            Transaction::V2 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => Some(joinsplit_data.sig),
            Transaction::V3 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => Some(joinsplit_data.sig),
            Transaction::V4 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => Some(joinsplit_data.sig),
            _ => None,
        }
    }

    /// Return the orchard value balance, the change in the transaction value
    /// pool due to [`orchard::Action`]s.
    ///
    /// Returns the `valueBalanceOrchard` field in this transaction.
    ///
    /// Positive values are added to this transaction's value pool,
    /// and removed from the orchard chain value pool.
    /// Negative values are removed from this transaction,
    /// and added to orchard pool.
    ///
    /// <https://zebra.zfnd.org/dev/rfcs/0012-value-pools.html#definitions>
    pub fn orchard_value_balance(&self) -> ValueBalance<NegativeAllowed> {
        let balance = match self {
            Transaction::V7 {
                orchard_shielded_data: Some(bundle),
                ..
            } => bundle.value_balance(),
            _ => self
                .orchard_shielded_data()
                .map(|data| data.value_balance)
                .unwrap_or_default(),
        };
        ValueBalance::from_orchard_amount(balance)
    }

    /// Return the Ironwood value balance, the change in the transaction value
    /// pool due to Ironwood components.
    ///
    /// Returns the `valueBalanceIronwood` field in this transaction.
    pub fn ironwood_value_balance(&self) -> ValueBalance<NegativeAllowed> {
        let balance = match self {
            Transaction::V7 {
                ironwood_shielded_data: Some(bundle),
                ..
            } => bundle.value_balance(),
            _ => self
                .ironwood_shielded_data()
                .map(|data| data.value_balance)
                .unwrap_or_default(),
        };
        ValueBalance::from_ironwood_amount(balance)
    }

    /// Returns the value balances for this transaction using the provided transparent outputs.
    #[cfg(any(test, feature = "proptest-impl"))]
    pub(crate) fn value_balance_from_outputs(
        &self,
        outputs: &HashMap<transparent::OutPoint, transparent::Output>,
    ) -> Result<ValueBalance<NegativeAllowed>, ValueBalanceError> {
        self.transparent_value_balance_from_outputs(outputs)?
            + self.sprout_value_balance()?
            + self.sapling_value_balance()
            + self.orchard_value_balance()
            + self.ironwood_value_balance()
    }

    /// Returns the value balances for this transaction.
    ///
    /// These are the changes in the transaction value pool, split up into transparent, Sprout,
    /// Sapling, and Orchard values.
    ///
    /// Calculated as the sum of the inputs and outputs from each pool, or the sum of the value
    /// balances from each pool.
    ///
    /// Positive values are added to this transaction's value pool, and removed from the
    /// corresponding chain value pool. Negative values are removed from this transaction, and added
    /// to the corresponding pool.
    ///
    /// <https://zebra.zfnd.org/dev/rfcs/0012-value-pools.html#definitions>
    ///
    /// `utxos` must contain the utxos of every input in the transaction, including UTXOs created by
    /// earlier transactions in this block.
    ///
    /// ## Note
    ///
    /// The chain value pool has the opposite sign to the transaction value pool.
    pub fn value_balance(
        &self,
        utxos: &HashMap<transparent::OutPoint, transparent::Utxo>,
    ) -> Result<ValueBalance<NegativeAllowed>, ValueBalanceError> {
        self.value_balance_from_utxos(utxos)
    }

    /// Returns the value balances for this transaction using borrowed ordered UTXOs.
    ///
    /// `utxos` must contain the [`transparent::OrderedUtxo`] of every input in
    /// the transaction. This includes UTXOs created by earlier transactions in
    /// the same block. The map can also contain unrelated UTXOs, which this
    /// method ignores.
    ///
    /// # Panics
    ///
    /// This method panics if `utxos` omits a transparent input's UTXO.
    pub fn value_balance_from_ordered_utxos(
        &self,
        utxos: &HashMap<transparent::OutPoint, transparent::OrderedUtxo>,
    ) -> Result<ValueBalance<NegativeAllowed>, ValueBalanceError> {
        self.value_balance_from_utxos(utxos)
    }

    /// Returns the value balances for this transaction, using the values of the outputs that it
    /// spends.
    ///
    /// `spent_values` must have one value for each of [`Self::spent_outpoints`]. This gives the
    /// same result as [`Self::value_balance_from_ordered_utxos`], for a caller that already
    /// looked the outputs up.
    pub fn value_balance_from_spent_values(
        &self,
        spent_values: impl ExactSizeIterator<Item = Amount<NonNegative>>,
    ) -> Result<ValueBalance<NegativeAllowed>, ValueBalanceError> {
        debug_assert_eq!(spent_values.len(), self.spent_outpoints().count());
        self.transparent_value_balance_from_input_values(spent_values)?
            + self.sprout_value_balance()?
            + self.sapling_value_balance()
            + self.orchard_value_balance()
            + self.ironwood_value_balance()
    }

    fn value_balance_from_utxos<U>(
        &self,
        utxos: &HashMap<transparent::OutPoint, U>,
    ) -> Result<ValueBalance<NegativeAllowed>, ValueBalanceError>
    where
        U: AsRef<transparent::Utxo>,
    {
        self.transparent_value_balance_from_utxos(utxos)?
            + self.sprout_value_balance()?
            + self.sapling_value_balance()
            + self.orchard_value_balance()
            + self.ironwood_value_balance()
    }

    /// Converts [`Transaction`] to [`zcash_primitives::transaction::Transaction`].
    ///
    /// If the tx contains a network upgrade, this network upgrade must match the passed `nu`. The
    /// passed `nu` must also contain a consensus branch id convertible to its `librustzcash`
    /// equivalent.
    pub(crate) fn to_librustzcash(
        &self,
        nu: NetworkUpgrade,
    ) -> Result<zcash_primitives::transaction::Transaction, crate::Error> {
        let branch_id = self.librustzcash_branch_id(nu)?;
        Ok(zcash_primitives::transaction::Transaction::read(
            &self.zcash_serialize_to_vec()?[..],
            branch_id,
        )?)
    }

    /// Converts [`Transaction`] to the data of a
    /// [`zcash_primitives::transaction::Transaction`], without computing its transaction ID.
    ///
    /// Checks `nu` as [`Self::to_librustzcash`] does.
    pub fn to_librustzcash_data(
        &self,
        nu: NetworkUpgrade,
    ) -> Result<
        zcash_primitives::transaction::TransactionData<zcash_primitives::transaction::Authorized>,
        crate::Error,
    > {
        let branch_id = self.librustzcash_branch_id(nu)?;
        // Common's ordinary reader refuses PQ shielded transactions, which keep its data.
        if let Some(data) = v7::V7Ref::of(self)
            .map(|view| view.pq_shielded_data())
            .transpose()?
            .flatten()
        {
            return Ok(data);
        }
        Ok(zcash_primitives::transaction::TransactionData::read(
            &self.zcash_serialize_to_vec()?[..],
            branch_id,
        )?)
    }

    /// Returns `nu`'s consensus branch ID, if this transaction can belong to `nu`.
    pub(crate) fn librustzcash_branch_id(
        &self,
        nu: NetworkUpgrade,
    ) -> Result<consensus::BranchId, crate::Error> {
        if self.network_upgrade().is_some_and(|tx_nu| tx_nu != nu) {
            return Err(crate::Error::InvalidConsensusBranchId);
        }

        let Some(branch_id) = nu.branch_id() else {
            return Err(crate::Error::InvalidConsensusBranchId);
        };

        consensus::BranchId::try_from(branch_id).map_err(|_| crate::Error::InvalidConsensusBranchId)
    }

    // Common Sapling & Orchard Properties

    /// Does this transaction have shielded inputs or outputs?
    pub fn has_shielded_data(&self) -> bool {
        self.has_shielded_inputs() || self.has_shielded_outputs()
    }

    /// Returns `true` if this transaction has a component in `pool`, which a frozen pool forbids.
    ///
    /// # Consensus
    ///
    /// This is the rule of the draft ZIP "Emergency Freeze of Shielded Pools"
    /// (<https://github.com/zcash/zips/pull/1540>), for a pool that is frozen:
    ///
    /// > * If P is the Sapling pool: nSpendsSapling MUST be 0 and nOutputsSapling MUST be 0.
    /// > * If P is the Orchard pool: nActionsOrchard MUST be 0.
    /// > * If P is the Ironwood pool: nActionsIronwood MUST be 0.
    /// > * If ZIP 248 is deployed: in a version 7 transaction, `mValuePoolDeltas`,
    /// >   `mEffectBundles` and `mAuthBundles` MUST NOT contain an entry whose `bundleType` is that
    /// >   of P (`SaplingBundleId`, `OrchardBundleId` or `IronwoodBundleId` respectively), for any
    /// >   `bundleVariant`.
    ///
    /// A pool's shielded data is present exactly when it has a spend, an output or an action. In
    /// a version 7 transaction it is the pool's entry in `mEffectBundles`, which an entry in
    /// `mAuthBundles` needs, and its value balance is the pool's `mValuePoolDeltas` entry, so the
    /// transaction has no entry for the pool without it.
    pub fn uses_shielded_pool(&self, pool: crate::shielded_pool::ShieldedPool) -> bool {
        use crate::shielded_pool::ShieldedPool::*;

        if let Self::V7 {
            sapling_shielded_data,
            orchard_shielded_data,
            ironwood_shielded_data,
            ..
        } = self
        {
            return match pool {
                Sapling => sapling_shielded_data.is_some(),
                Orchard => orchard_shielded_data.is_some(),
                Ironwood => ironwood_shielded_data.is_some(),
            };
        }
        match pool {
            Sapling => self.has_standard_sapling_bundle(),
            Orchard => self.has_standard_orchard_bundle(),
            Ironwood => self.has_standard_ironwood_bundle(),
        }
    }

    /// Get the version group ID for this transaction, if any.
    pub fn version_group_id(&self) -> Option<u32> {
        // We could store the parsed version group ID and return that,
        // but since the consensus rules constraint it, we can just return
        // the value that must have been parsed.
        match self {
            Transaction::V1 { .. } | Transaction::V2 { .. } => None,
            Transaction::V3 { .. } => Some(OVERWINTER_VERSION_GROUP_ID),
            Transaction::V4 { .. } => Some(SAPLING_VERSION_GROUP_ID),
            Transaction::V5 { .. } => Some(TX_V5_VERSION_GROUP_ID),
            Transaction::V6 { .. } => Some(TX_V6_VERSION_GROUP_ID),
            Transaction::V7 { .. } => Some(v7::V7_VERSION_GROUP_ID),
        }
    }
}

#[cfg(any(test, feature = "proptest-impl"))]
impl Transaction {
    /// Updates the [`NetworkUpgrade`] for this transaction.
    ///
    /// ## Notes
    ///
    /// - Updating the network upgrade for V1, V2, V3 and V4 transactions is not possible.
    /// - A standard V7 transaction requires NU8 or later.
    /// - A PQ shielded envelope fixes its consensus branch and cannot be updated.
    pub fn update_network_upgrade(&mut self, nu: NetworkUpgrade) -> Result<(), &str> {
        if self.contains_pq_shielded_bundles() {
            return Err("A recovery envelope fixes its consensus branch.");
        }
        match self {
            Transaction::V1 { .. }
            | Transaction::V2 { .. }
            | Transaction::V3 { .. }
            | Transaction::V4 { .. } => Err(
                "Updating the network upgrade for V1, V2, V3 and V4 transactions is not possible.",
            ),
            Transaction::V5 {
                ref mut network_upgrade,
                ..
            } => {
                *network_upgrade = nu;
                Ok(())
            }
            Transaction::V6 {
                ref mut network_upgrade,
                ..
            } => {
                *network_upgrade = nu;
                Ok(())
            }
            Transaction::V7 { .. } if nu < NetworkUpgrade::Nu8 => {
                Err("A V7 transaction requires NU8 or later.")
            }
            Transaction::V7 {
                ref mut network_upgrade,
                ..
            } => {
                *network_upgrade = nu;
                Ok(())
            }
        }
    }

    /// Modify the expiry height of this transaction.
    ///
    /// # Panics
    ///
    /// - if called on a v1 or v2 transaction
    pub fn expiry_height_mut(&mut self) -> &mut block::Height {
        match self {
            Transaction::V1 { .. } | Transaction::V2 { .. } => {
                panic!("v1 and v2 transactions are not supported")
            }
            Transaction::V3 {
                ref mut expiry_height,
                ..
            }
            | Transaction::V4 {
                ref mut expiry_height,
                ..
            }
            | Transaction::V5 {
                ref mut expiry_height,
                ..
            } => expiry_height,
            Transaction::V6 {
                ref mut expiry_height,
                ..
            }
            | Transaction::V7 {
                ref mut expiry_height,
                ..
            } => expiry_height,
        }
    }

    /// Modify the transparent inputs of this transaction.
    pub fn inputs_mut(&mut self) -> &mut Vec<transparent::Input> {
        match self {
            Transaction::V1 { ref mut inputs, .. } => inputs,
            Transaction::V2 { ref mut inputs, .. } => inputs,
            Transaction::V3 { ref mut inputs, .. } => inputs,
            Transaction::V4 { ref mut inputs, .. } => inputs,
            Transaction::V5 { ref mut inputs, .. } => inputs,
            Transaction::V6 { ref mut inputs, .. } | Transaction::V7 { ref mut inputs, .. } => {
                inputs
            }
        }
    }

    /// Modify the `value_balance` field from the `orchard::ShieldedData` in this transaction,
    /// regardless of version.
    ///
    /// See `orchard_value_balance` for details.
    pub fn orchard_value_balance_mut(&mut self) -> Option<&mut Amount<NegativeAllowed>> {
        self.orchard_shielded_data_mut()
            .map(|shielded_data| &mut shielded_data.value_balance)
    }

    /// Modify the `value_balance` field from the `sapling::ShieldedData` in this transaction,
    /// regardless of version.
    ///
    /// See `sapling_value_balance` for details.
    pub fn sapling_value_balance_mut(&mut self) -> Option<&mut Amount<NegativeAllowed>> {
        match self {
            Transaction::V4 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            } => Some(&mut sapling_shielded_data.value_balance),
            Transaction::V5 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            } => Some(&mut sapling_shielded_data.value_balance),
            Transaction::V6 {
                sapling_shielded_data: Some(sapling_shielded_data),
                ..
            }
            | Transaction::V7 {
                sapling_shielded_data: Some(v7::PoolBundle::Standard(sapling_shielded_data)),
                ..
            } => Some(&mut sapling_shielded_data.value_balance),
            Transaction::V1 { .. }
            | Transaction::V2 { .. }
            | Transaction::V3 { .. }
            | Transaction::V4 {
                sapling_shielded_data: None,
                ..
            }
            | Transaction::V5 {
                sapling_shielded_data: None,
                ..
            } => None,
            Transaction::V6 {
                sapling_shielded_data: None,
                ..
            }
            | Transaction::V7 {
                sapling_shielded_data: None | Some(v7::PoolBundle::PqShielded(_)),
                ..
            } => None,
        }
    }

    /// Modify the `vpub_new` fields from `JoinSplit`s in this transaction,
    /// regardless of version, in the order they appear in the transaction.
    ///
    /// See `input_values_from_sprout` for details.
    pub fn input_values_from_sprout_mut(
        &mut self,
    ) -> Box<dyn Iterator<Item = &mut Amount<NonNegative>> + '_> {
        match self {
            // JoinSplits with Bctv14 Proofs
            Transaction::V2 {
                joinsplit_data: Some(joinsplit_data),
                ..
            }
            | Transaction::V3 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => Box::new(
                joinsplit_data
                    .joinsplits_mut()
                    .map(|joinsplit| &mut joinsplit.vpub_new),
            ),
            // JoinSplits with Groth Proofs
            Transaction::V4 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => Box::new(
                joinsplit_data
                    .joinsplits_mut()
                    .map(|joinsplit| &mut joinsplit.vpub_new),
            ),
            // No JoinSplits
            Transaction::V1 { .. }
            | Transaction::V2 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V3 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V4 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V5 { .. } => Box::new(std::iter::empty()),
            Transaction::V6 { .. } | Transaction::V7 { .. } => Box::new(std::iter::empty()),
        }
    }

    /// Modify the `vpub_old` fields from `JoinSplit`s in this transaction,
    /// regardless of version, in the order they appear in the transaction.
    ///
    /// See `output_values_to_sprout` for details.
    pub fn output_values_to_sprout_mut(
        &mut self,
    ) -> Box<dyn Iterator<Item = &mut Amount<NonNegative>> + '_> {
        match self {
            // JoinSplits with Bctv14 Proofs
            Transaction::V2 {
                joinsplit_data: Some(joinsplit_data),
                ..
            }
            | Transaction::V3 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => Box::new(
                joinsplit_data
                    .joinsplits_mut()
                    .map(|joinsplit| &mut joinsplit.vpub_old),
            ),
            // JoinSplits with Groth16 Proofs
            Transaction::V4 {
                joinsplit_data: Some(joinsplit_data),
                ..
            } => Box::new(
                joinsplit_data
                    .joinsplits_mut()
                    .map(|joinsplit| &mut joinsplit.vpub_old),
            ),
            // No JoinSplits
            Transaction::V1 { .. }
            | Transaction::V2 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V3 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V4 {
                joinsplit_data: None,
                ..
            }
            | Transaction::V5 { .. } => Box::new(std::iter::empty()),
            Transaction::V6 { .. } | Transaction::V7 { .. } => Box::new(std::iter::empty()),
        }
    }

    /// Modify the transparent output values of this transaction, regardless of version.
    pub fn output_values_mut(&mut self) -> impl Iterator<Item = &mut Amount<NonNegative>> {
        self.outputs_mut()
            .iter_mut()
            .map(|output| &mut output.value)
    }

    /// Modify the [`orchard::ShieldedData`] in this transaction,
    /// regardless of version.
    pub fn orchard_shielded_data_mut(&mut self) -> Option<&mut orchard::ShieldedData> {
        match self {
            Transaction::V5 {
                orchard_shielded_data: Some(orchard_shielded_data),
                ..
            } => Some(orchard_shielded_data),
            Transaction::V6 {
                orchard_shielded_data: Some(orchard_shielded_data),
                ..
            }
            | Transaction::V7 {
                orchard_shielded_data: Some(v7::PoolBundle::Standard(orchard_shielded_data)),
                ..
            } => Some(orchard_shielded_data),

            Transaction::V1 { .. }
            | Transaction::V2 { .. }
            | Transaction::V3 { .. }
            | Transaction::V4 { .. }
            | Transaction::V5 {
                orchard_shielded_data: None,
                ..
            } => None,
            Transaction::V6 {
                orchard_shielded_data: None,
                ..
            }
            | Transaction::V7 {
                orchard_shielded_data: None | Some(v7::PoolBundle::PqShielded(_)),
                ..
            } => None,
        }
    }

    /// Modify the transparent outputs of this transaction.
    pub fn outputs_mut(&mut self) -> &mut Vec<transparent::Output> {
        match self {
            Transaction::V1 {
                ref mut outputs, ..
            } => outputs,
            Transaction::V2 {
                ref mut outputs, ..
            } => outputs,
            Transaction::V3 {
                ref mut outputs, ..
            } => outputs,
            Transaction::V4 {
                ref mut outputs, ..
            } => outputs,
            Transaction::V5 {
                ref mut outputs, ..
            } => outputs,
            Transaction::V6 {
                ref mut outputs, ..
            }
            | Transaction::V7 {
                ref mut outputs, ..
            } => outputs,
        }
    }
}

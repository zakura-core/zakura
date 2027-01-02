//! Signature hashes for Zcash transactions

mod v4;

use std::sync::Arc;

use zcash_protocol::value::ZatBalance;
use zcash_transparent::sighash::SighashType;

use super::{
    v7::{ShieldedBundle, ShieldedSighashes, V7SighashCache},
    zip244::Zip244SighashCache,
    Transaction,
};

use crate::parameters::NetworkUpgrade;
use crate::{transparent, Error};

use crate::primitives::zcash_primitives::{sighash, sighash_v4_raw, PrecomputedTxData};
use v4::V4Sighash;

bitflags::bitflags! {
    /// The different SigHash types, as defined in <https://zips.z.cash/zip-0143>
    #[derive(Copy, Clone, Debug, PartialEq, Eq)]
    pub struct HashType: u32 {
        /// Sign all the outputs
        const ALL = 0b0000_0001;
        /// Sign none of the outputs - anyone can spend
        const NONE = 0b0000_0010;
        /// Sign one of the outputs - anyone can spend the rest
        const SINGLE = Self::ALL.bits() | Self::NONE.bits();
        /// Anyone can add inputs to this transaction
        const ANYONECANPAY = 0b1000_0000;

        /// Sign all the outputs and Anyone can add inputs to this transaction
        const ALL_ANYONECANPAY = Self::ALL.bits() | Self::ANYONECANPAY.bits();
        /// Sign none of the outputs and Anyone can add inputs to this transaction
        const NONE_ANYONECANPAY = Self::NONE.bits() | Self::ANYONECANPAY.bits();
        /// Sign one of the outputs and Anyone can add inputs to this transaction
        const SINGLE_ANYONECANPAY = Self::SINGLE.bits() | Self::ANYONECANPAY.bits();
    }
}

/// A canonical signature hash type used by the native sighash caches.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) enum CanonicalHashType {
    /// Sign all the outputs.
    All,
    /// Sign none of the outputs.
    None,
    /// Sign the output with the same index as the transparent input.
    Single,
    /// Sign all outputs and allow additional inputs.
    AllAnyoneCanPay,
    /// Sign no outputs and allow additional inputs.
    NoneAnyoneCanPay,
    /// Sign the corresponding output and allow additional inputs.
    SingleAnyoneCanPay,
}

impl CanonicalHashType {
    pub(super) fn encode(self) -> u8 {
        SighashType::from(self).encode()
    }

    pub(super) fn anyone_can_pay(self) -> bool {
        matches!(
            self,
            Self::AllAnyoneCanPay | Self::NoneAnyoneCanPay | Self::SingleAnyoneCanPay
        )
    }

    pub(super) fn is_single(self) -> bool {
        matches!(self, Self::Single | Self::SingleAnyoneCanPay)
    }

    pub(super) fn is_none(self) -> bool {
        matches!(self, Self::None | Self::NoneAnyoneCanPay)
    }
}

impl From<CanonicalHashType> for SighashType {
    fn from(hash_type: CanonicalHashType) -> Self {
        match hash_type {
            CanonicalHashType::All => Self::ALL,
            CanonicalHashType::None => Self::NONE,
            CanonicalHashType::Single => Self::SINGLE,
            CanonicalHashType::AllAnyoneCanPay => Self::ALL_ANYONECANPAY,
            CanonicalHashType::NoneAnyoneCanPay => Self::NONE_ANYONECANPAY,
            CanonicalHashType::SingleAnyoneCanPay => Self::SINGLE_ANYONECANPAY,
        }
    }
}

impl TryFrom<SighashType> for CanonicalHashType {
    type Error = ();

    fn try_from(hash_type: SighashType) -> Result<Self, Self::Error> {
        Ok(match hash_type {
            SighashType::ALL => Self::All,
            SighashType::NONE => Self::None,
            SighashType::SINGLE => Self::Single,
            SighashType::ALL_ANYONECANPAY => Self::AllAnyoneCanPay,
            SighashType::NONE_ANYONECANPAY => Self::NoneAnyoneCanPay,
            SighashType::SINGLE_ANYONECANPAY => Self::SingleAnyoneCanPay,
            _other => return Err(()),
        })
    }
}

impl TryFrom<HashType> for SighashType {
    type Error = ();

    fn try_from(hash_type: HashType) -> Result<Self, Self::Error> {
        Ok(match hash_type {
            HashType::ALL => Self::ALL,
            HashType::NONE => Self::NONE,
            HashType::SINGLE => Self::SINGLE,
            HashType::ALL_ANYONECANPAY => Self::ALL_ANYONECANPAY,
            HashType::NONE_ANYONECANPAY => Self::NONE_ANYONECANPAY,
            HashType::SINGLE_ANYONECANPAY => Self::SINGLE_ANYONECANPAY,
            _other => return Err(()),
        })
    }
}

impl TryFrom<HashType> for CanonicalHashType {
    type Error = ();

    fn try_from(hash_type: HashType) -> Result<Self, Self::Error> {
        SighashType::try_from(hash_type)?.try_into()
    }
}

/// A Signature Hash (or SIGHASH) as specified in
/// <https://zips.z.cash/protocol/protocol.pdf#sighash>
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub struct SigHash(pub [u8; 32]);

impl AsRef<[u8; 32]> for SigHash {
    fn as_ref(&self) -> &[u8; 32] {
        &self.0
    }
}

impl AsRef<[u8]> for SigHash {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl From<SigHash> for [u8; 32] {
    fn from(sighash: SigHash) -> Self {
        sighash.0
    }
}

/// A SigHasher context which stores precomputed data that is reused
/// between sighash computations for the same transaction.
#[derive(Debug)]
pub struct SigHasher {
    /// Only populated for v1–v3 transactions (which lack a native sighash cache)
    /// and transactions with shielded bundles (which expose librustzcash bundles).
    /// Non-shielded v4–v7 transactions use native caches directly without
    /// round-tripping through `to_librustzcash_data`.
    precomputed_tx_data: Option<PrecomputedTxData>,
    v4: Option<V4Sighash>,
    zip244: Option<Zip244SighashCache>,
    v7: Option<V7SighashCache>,
}

impl SigHasher {
    /// Create a new SigHasher for the given transaction.
    ///
    /// `all_previous_outputs` are the outputs the legacy transparent inputs spend, in
    /// input order, and `previous_pq_outputs` the coins the post-quantum (PQ) inputs of a
    /// v7 transaction spend, in PQ input order. Every v7 signature digest commits to both,
    /// so a v7 transaction with PQ inputs has no digests unless the caller supplies one
    /// coin per PQ input. Earlier versions have no PQ inputs.
    ///
    /// # Panics
    ///
    /// - If `trans` can't be converted to its `librustzcash` equivalent. This could happen, for
    ///   example, if `trans` contains the `nConsensusBranchId` field, and `nu` doesn't match it.
    ///   More details in [`PrecomputedTxData::new`].
    /// - If `nu` doesn't contain a consensus branch id convertible to its `librustzcash`
    ///   equivalent.
    pub fn new(
        trans: &Transaction,
        nu: NetworkUpgrade,
        all_previous_outputs: Arc<Vec<transparent::Output>>,
        previous_pq_outputs: &[transparent::PqOutput],
    ) -> Result<Self, Error> {
        Self::new_with_txid(trans, nu, None, all_previous_outputs, previous_pq_outputs)
    }

    /// Like [`Self::new`], reusing `txid` when the caller already computed it
    /// from `trans` instead of re-hashing every output for v7 sighashes.
    pub fn new_with_txid(
        trans: &Transaction,
        nu: NetworkUpgrade,
        txid: Option<crate::transaction::Hash>,
        all_previous_outputs: Arc<Vec<transparent::Output>>,
        previous_pq_outputs: &[transparent::PqOutput],
    ) -> Result<Self, Error> {
        use crate::shielded_pool::ShieldedPool::{Ironwood, Orchard, Sapling};

        // Bundle conversion must run even when a bundle disables both spends and outputs.
        let needs_precomputed = matches!(
            trans,
            Transaction::V1 { .. } | Transaction::V2 { .. } | Transaction::V3 { .. }
        ) || trans.has_sprout_joinsplit_data()
            || trans.uses_shielded_pool(Sapling)
            || trans.uses_shielded_pool(Orchard)
            || trans.uses_shielded_pool(Ironwood);
        let precomputed_tx_data = if needs_precomputed {
            Some(PrecomputedTxData::new(
                trans,
                nu,
                all_previous_outputs.clone(),
            )?)
        } else {
            let branch_id = trans.librustzcash_branch_id(nu)?;
            if matches!(trans, Transaction::V7 { .. })
                && !zcash_primitives::transaction::TxVersion::V7.valid_in_branch(branch_id)
            {
                return Err(Error::InvalidConsensusBranchId);
            }
            None
        };

        Ok(SigHasher {
            precomputed_tx_data,
            v4: V4Sighash::new(trans, nu, &all_previous_outputs),
            zip244: Zip244SighashCache::new(trans, &all_previous_outputs),
            v7: V7SighashCache::new_with_txid(
                trans,
                txid,
                &all_previous_outputs,
                previous_pq_outputs,
            ),
        })
    }

    /// Calculate the sighash for the current transaction.
    ///
    /// # Details
    ///
    /// The `input_index_script_code` tuple contains the transparent input index
    /// and the script code being validated, or `None` for a shielded signature.
    /// Pre-V5 sighashes commit to the supplied script code. V5 and later
    /// transactions ignore it because ZIP-244 commits to the spent output's
    /// `scriptPubKey` instead.
    ///
    /// Callers that need raw pre-V5 hash type bytes must use
    /// [`SigHasher::sighash_v4_raw`].
    ///
    /// # Panics
    ///
    /// - If `hash_type` is not one of the six canonical signature hash types.
    /// - If the input index is out of bounds for the transaction inputs.
    /// - If a V5 or later `SIGHASH_SINGLE` transparent input does not have a
    ///   corresponding output.
    /// - If the transaction is v7, whose signatures each sign their own digest: use
    ///   [`SigHasher::v7_transparent_sighash`] and [`SigHasher::v7_shielded_sighashes`].
    pub fn sighash(
        &self,
        hash_type: HashType,
        input_index_script_code: Option<(usize, Vec<u8>)>,
    ) -> SigHash {
        assert!(
            self.v7.is_none(),
            "v7 signature digests are per signature: use the v7 sighash methods",
        );

        let canonical_hash_type =
            CanonicalHashType::try_from(hash_type).expect("hash type should be canonical");

        if let Some(zip244) = &self.zip244 {
            if let Some((input_index, _)) = &input_index_script_code {
                assert!(
                    !canonical_hash_type.is_single()
                        || zip244.has_corresponding_output(*input_index),
                    "sighash precondition violated: V5+ SIGHASH_SINGLE requires a corresponding \
                     transparent output",
                );
            }

            return zip244.sighash(
                canonical_hash_type,
                input_index_script_code.as_ref().map(|(index, _)| *index),
            );
        }

        if let Some(v4) = &self.v4 {
            return v4
                .signature_hash(
                    canonical_hash_type.encode(),
                    input_index_script_code
                        .as_ref()
                        .map(|(index, script_code)| (*index, script_code.as_slice())),
                )
                .expect(
                    "sighash precondition violated: callers must pass an in-bounds input_index",
                );
        }

        sighash(
            self.precomputed_tx_data
                .as_ref()
                .expect("v1-v3 transactions always build PrecomputedTxData"),
            hash_type,
            input_index_script_code,
        )
    }

    /// Calculate the sighash for the current pre-V5 transaction using the
    /// raw `hash_type` byte taken directly from the signature.
    ///
    /// This preserves non-canonical bits (e.g. `0x41`) in the preimage so that
    /// the resulting digest matches `zcashd`'s pre-V5 sighash semantics.
    /// Callers handling V5+ transactions must use [`SigHasher::sighash`].
    ///
    /// # Panics
    ///
    /// - If called for a V5 or later transaction.
    /// - If the input index is out of bounds for the transaction inputs.
    pub fn sighash_v4_raw(
        &self,
        raw_hash_type: u8,
        input_index_script_code: Option<(usize, Vec<u8>)>,
    ) -> SigHash {
        assert!(
            self.zip244.is_none(),
            "raw signature hash types are only supported for pre-V5 transactions",
        );

        if let Some(v4) = &self.v4 {
            return v4
                .signature_hash(
                    raw_hash_type,
                    input_index_script_code
                        .as_ref()
                        .map(|(index, script_code)| (*index, script_code.as_slice())),
                )
                .expect(
                    "sighash precondition violated: callers must pass an in-bounds input_index",
                );
        }

        sighash_v4_raw(
            self.precomputed_tx_data
                .as_ref()
                .expect("v1-v3 transactions always build PrecomputedTxData"),
            raw_hash_type,
            input_index_script_code,
        )
    }

    /// Returns the digest that a v7 transparent signature on the input at `input_index`
    /// signs ([ZIP 248] sighash variant 0).
    ///
    /// Returns `None`, so that the signature check fails, if the transaction is not v7,
    /// if `hash_type` is not `SIGHASH_ALL` (the only hash type variant 0 signs), if the
    /// input does not exist, or if the spent outputs or PQ coins do not match the inputs.
    ///
    /// [ZIP 248]: https://zips.z.cash/zip-0248
    pub fn v7_transparent_sighash(
        &self,
        hash_type: HashType,
        input_index: usize,
    ) -> Option<SigHash> {
        self.v7.as_ref()?.transparent(hash_type, input_index)
    }

    /// Returns the digest that a v7 post-quantum (PQ) signature on `input` at
    /// `input_index` signs, spending `previous_output` ([ZIP 248] sighash variant 0).
    ///
    /// Returns `None` if the transaction is not v7, if `input_index` does not fit in
    /// two bytes, or if the spent outputs or PQ coins do not match the inputs.
    ///
    /// [ZIP 248]: https://zips.z.cash/zip-0248
    pub fn v7_pq_sighash(
        &self,
        input: &transparent::PqInput,
        previous_output: &transparent::PqOutput,
        input_index: usize,
    ) -> Option<SigHash> {
        self.v7.as_ref()?.pq(input, previous_output, input_index)
    }

    /// Returns the digests that the signatures of a v7 transaction's Sapling, Orchard, or
    /// Ironwood bundle sign, for that bundle's batch validator.
    ///
    /// Returns `None` if the transaction is not v7, has no such bundle, or its spent
    /// outputs or PQ coins do not match its inputs.
    pub fn v7_shielded_sighashes(&self, bundle: ShieldedBundle) -> Option<ShieldedSighashes> {
        self.v7.as_ref()?.shielded(bundle)
    }

    /// Returns the Orchard bundle in the precomputed transaction data.
    pub fn orchard_bundle(
        &self,
    ) -> Option<::orchard::bundle::Bundle<::orchard::bundle::Authorized, ZatBalance>> {
        self.precomputed_tx_data.as_ref()?.orchard_bundle()
    }

    /// Returns the Ironwood bundle in the precomputed transaction data.
    pub fn ironwood_bundle(
        &self,
    ) -> Option<::orchard::bundle::Bundle<::orchard::bundle::Authorized, ZatBalance>> {
        self.precomputed_tx_data.as_ref()?.ironwood_bundle()
    }

    /// Returns the Sapling bundle in the precomputed transaction data.
    pub fn sapling_bundle(
        &self,
    ) -> Option<sapling_crypto::Bundle<sapling_crypto::bundle::Authorized, ZatBalance>> {
        self.precomputed_tx_data.as_ref()?.sapling_bundle()
    }
}

#[cfg(test)]
mod tests {
    use super::{CanonicalHashType, HashType, SighashType};

    #[test]
    fn orchard_bundle_without_flags_still_goes_through_conversion() {
        use crate::{orchard, parameters::Network, transaction::arbitrary::v5_transactions};
        let mut tx = Network::iter()
            .flat_map(|network| v5_transactions(network.block_iter()))
            .find(|tx| tx.has_standard_orchard_bundle() && !tx.has_standard_sapling_bundle())
            .expect("an Orchard transaction without Sapling");
        tx.orchard_shielded_data_mut().unwrap().flags = orchard::Flags::empty();
        assert!(!tx.has_shielded_data());
        let nu = tx.network_upgrade().unwrap();
        let expected = super::PrecomputedTxData::new(&tx, nu, Default::default());
        let actual = super::SigHasher::new_with_txid(&tx, nu, None, Default::default(), &[]);
        assert_eq!(actual.is_err(), expected.is_err());
        if let Ok(hasher) = actual {
            assert!(hasher.orchard_bundle().is_some());
        }
    }

    #[test]
    fn canonical_hash_type_only_accepts_supported_values() {
        for (hash_type, expected) in [
            (HashType::ALL, CanonicalHashType::All),
            (HashType::NONE, CanonicalHashType::None),
            (HashType::SINGLE, CanonicalHashType::Single),
            (
                HashType::ALL_ANYONECANPAY,
                CanonicalHashType::AllAnyoneCanPay,
            ),
            (
                HashType::NONE_ANYONECANPAY,
                CanonicalHashType::NoneAnyoneCanPay,
            ),
            (
                HashType::SINGLE_ANYONECANPAY,
                CanonicalHashType::SingleAnyoneCanPay,
            ),
        ] {
            assert_eq!(CanonicalHashType::try_from(hash_type), Ok(expected));
        }

        for hash_type in [HashType::empty(), HashType::ANYONECANPAY] {
            assert!(CanonicalHashType::try_from(hash_type).is_err());
        }

        assert!(CanonicalHashType::try_from(SighashType::from_raw(0x41)).is_err());
    }
}

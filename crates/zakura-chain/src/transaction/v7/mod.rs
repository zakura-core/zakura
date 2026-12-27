//! The v7 extensible transaction format of [ZIP 248].
//!
//! A [`Transaction::V7Standard`] represents the bundles ZIP 248 registers. Its transparent bundle
//! also carries post-quantum (PQ) inputs and outputs after the legacy ones. Its Sapling, Orchard, and Ironwood bundles carry
//! their balancing values as their value balances; its [`V7Fields`] carry the other value
//! pool deltas, the coinbase bundle, and the PQ inputs and outputs.
//!
//! A [`Transaction::V7Recovery`] owns the complete signed envelope instead. The decoder
//! requires the NU9 branch ID. Consensus also checks activation at the candidate height.
//!
//! The private children hold the encoding (`codec`), the transaction identifier and
//! authorizing data commitment (`digest`), and the signature digests (`sighash`).
//!
//! [ZIP 248]: https://zips.z.cash/zip-0248

mod bonsai_joinsplit;
mod codec;
mod deltas;
mod digest;
mod fields;
#[cfg(feature = "ironwood-joinsplit")]
pub mod ironwood_joinsplit;
mod recovery;
pub use recovery::{Recovery, RecoverySource};
mod registry;
mod rules;
mod sighash;

#[cfg(test)]
mod tests;

pub use fields::{
    CoinbaseBundle, CoinbaseError, LockboxDeposit, LockboxId, MinerPoll, MinerSignal, V7Fields,
    ValueDeltas, MAX_COINBASE_DATA_LEN,
};
pub use registry::{BundleKind, IronwoodVariant};
pub use rules::{RuleCheckError, TransactionRuleError};
pub use sighash::{ShieldedBundle, ShieldedSighashes};

pub(crate) use codec::{read, SIGHASH_INFO_V0, V7_VERSION_GROUP_ID};
pub(crate) use sighash::V7SighashCache;

use crate::{
    amount::{Amount, NegativeAllowed},
    block, orchard,
    parameters::NetworkUpgrade,
    sapling,
    transaction::{AuthDigest, Hash, LockTime, Transaction},
    transparent,
};

/// A borrowed view of a [`Transaction::V7Standard`], for encoding and hashing it.
pub(crate) struct V7Ref<'a> {
    network_upgrade: NetworkUpgrade,
    lock_time: LockTime,
    expiry_height: block::Height,
    inputs: &'a [transparent::Input],
    outputs: &'a [transparent::Output],
    sapling: Option<&'a sapling::ShieldedData<sapling::SharedAnchor>>,
    orchard: Option<&'a orchard::ShieldedData>,
    ironwood: Option<&'a orchard::ShieldedData>,
    fields: &'a V7Fields,
}

impl<'a> V7Ref<'a> {
    /// Borrows the standard v7 bundles. Recovery envelopes have their own codec.
    pub(crate) fn of(tx: &'a Transaction) -> Option<Self> {
        let Transaction::V7Standard {
            network_upgrade,
            lock_time,
            expiry_height,
            inputs,
            outputs,
            sapling_shielded_data,
            orchard_shielded_data,
            ironwood_shielded_data,
            v7_fields,
        } = tx
        else {
            return None;
        };
        Some(Self {
            network_upgrade: *network_upgrade,
            lock_time: *lock_time,
            expiry_height: *expiry_height,
            inputs,
            outputs,
            sapling: sapling_shielded_data.as_deref(),
            orchard: orchard_shielded_data.as_deref(),
            ironwood: ironwood_shielded_data.as_deref(),
            fields: v7_fields,
        })
    }

    /// Writes the transaction after its `header` field.
    pub(crate) fn write<W: std::io::Write + ?Sized>(&self, writer: &mut W) -> std::io::Result<()> {
        codec::write(self, writer)
    }

    /// Returns the transaction identifier.
    pub(crate) fn txid(&self) -> Hash {
        Hash(self.txid_digest())
    }

    /// Returns `true` if the transaction has a transparent effecting bundle: a v7
    /// transparent bundle with no legacy or post-quantum (PQ) inputs or outputs is
    /// encoded by omitting it.
    fn has_transparent_effects(&self) -> bool {
        !(self.inputs.is_empty() && self.outputs.is_empty()) || self.fields.has_pq()
    }

    /// Returns `true` if the transaction has transparent authorizing data, which it has
    /// exactly when it has a legacy or PQ input.
    fn has_transparent_auth(&self) -> bool {
        !(self.inputs.is_empty() && self.fields.pq_inputs.is_empty())
    }

    /// Returns the authorizing data commitment.
    pub(crate) fn authorizing_digest(&self) -> AuthDigest {
        AuthDigest(self.auth_digest())
    }

    /// Returns `mValuePoolDeltas` in encoding order, which omits zero deltas.
    pub(crate) fn value_pool_deltas(&self) -> Vec<(BundleKind, Amount<NegativeAllowed>)> {
        self.pool_deltas().nonzero(self.ironwood_variant())
    }

    /// Returns the variant of the Ironwood bundle, or variant 0 without one.
    fn ironwood_variant(&self) -> IronwoodVariant {
        self.ironwood
            .map_or(IronwoodVariant::Base, IronwoodVariant::of)
    }

    /// Returns the bundles that have an entry in any of the transaction's maps, in bundle
    /// type order.
    pub(crate) fn bundles(&self) -> Vec<BundleKind> {
        let deltas = &self.fields.value_deltas;
        [
            (
                BundleKind::Transparent,
                self.has_transparent_effects() || !deltas.transparent.is_zero(),
            ),
            (
                BundleKind::Coinbase,
                self.fields.coinbase.is_some() || !deltas.coinbase.is_zero(),
            ),
            (BundleKind::Sapling, self.sapling.is_some()),
            (BundleKind::Orchard, self.orchard.is_some()),
            (
                BundleKind::Ironwood(self.ironwood_variant()),
                self.ironwood.is_some(),
            ),
            (BundleKind::Fee, !deltas.fee.is_zero()),
            (BundleKind::Nsm, !deltas.nsm.is_zero()),
        ]
        .into_iter()
        .filter_map(|(bundle, present)| present.then_some(bundle))
        .collect()
    }
}

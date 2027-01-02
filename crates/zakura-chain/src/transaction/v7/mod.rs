//! The v7 extensible transaction format of [ZIP 248].
//!
//! A [`Transaction::V7`] represents the bundles ZIP 248 registers. Its transparent bundle
//! also carries post-quantum (PQ) inputs and outputs after the legacy ones. Its Sapling, Orchard, and Ironwood bundles carry
//! their balancing values as their value balances; its [`V7Fields`] carry the other value
//! pool deltas, the coinbase bundle, and the PQ inputs and outputs.
//!
//! Each shielded pool selects one variant across all three maps. Common checks
//! PQ shielded bundle combinations. Consensus checks activation at the candidate height.
//!
//! The private children hold the encoding (`codec`), the transaction identifier and
//! authorizing data commitment (`digest`), and the signature digests (`sighash`).
//!
//! [ZIP 248]: https://zips.z.cash/zip-0248

#[cfg(any(test, feature = "proptest-impl"))]
mod test_support;

mod bundles;
pub use bundles::{IronwoodBundle, OrchardBundle, PoolBundle, SaplingBundle};
mod codec;
mod deltas;
mod digest;
mod fields;
mod pq_shielded;
pub(super) use pq_shielded::max_withdrawal_bytes;
pub use pq_shielded::{
    CheckedPqShielded, JoinSplit, OrchardKeySwitch, PqShieldedError, PqShieldedOperation,
    SaplingWithdrawal,
};
mod registry;
mod rules;
mod sighash;

#[cfg(test)]
mod tests;

pub use fields::{
    CoinbaseBundle, CoinbaseError, LockboxDeposit, LockboxId, MinerPoll, MinerSignal, V7Fields,
    ValueDeltas, MAX_COINBASE_DATA_LEN,
};
pub use registry::BundleKind;
pub use rules::{RuleCheckError, TransactionRuleError};
pub use sighash::{ShieldedBundle, ShieldedSighashes};

pub(crate) use codec::{read, SIGHASH_INFO_V0, V7_VERSION_GROUP_ID};
pub(crate) use sighash::V7SighashCache;

use crate::{
    block,
    parameters::NetworkUpgrade,
    transaction::{AuthDigest, Hash, LockTime, Transaction},
    transparent,
};

/// A borrowed view of a [`Transaction::V7`], for encoding and hashing it.
pub(crate) struct V7Ref<'a> {
    network_upgrade: NetworkUpgrade,
    lock_time: LockTime,
    expiry_height: block::Height,
    inputs: &'a [transparent::Input],
    outputs: &'a [transparent::Output],
    sapling: Option<&'a SaplingBundle>,
    orchard: Option<&'a OrchardBundle>,
    ironwood: Option<&'a IronwoodBundle>,
    fields: &'a V7Fields,
}

impl<'a> V7Ref<'a> {
    /// Borrows the selected variants without copying their payloads.
    pub(crate) fn of(tx: &'a Transaction) -> Option<Self> {
        let Transaction::V7 {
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
            sapling: sapling_shielded_data.as_ref(),
            orchard: orchard_shielded_data.as_ref(),
            ironwood: ironwood_shielded_data.as_ref(),
            fields: v7_fields,
        })
    }

    pub(super) fn sapling_withdrawal(&self) -> Option<&'a SaplingWithdrawal> {
        self.sapling.and_then(PoolBundle::pq_shielded)
    }

    pub(super) fn orchard_key_switch(&self) -> Option<&'a OrchardKeySwitch> {
        self.orchard.and_then(PoolBundle::pq_shielded)
    }

    pub(super) fn join_split(&self) -> Option<&'a JoinSplit> {
        self.ironwood.and_then(PoolBundle::pq_shielded)
    }

    /// Writes the transaction after its `header` field.
    pub(crate) fn write<W: std::io::Write + ?Sized>(&self, writer: &mut W) -> std::io::Result<()> {
        match self
            .checked_pq_shielded()
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?
        {
            // The outer transaction writer already wrote the four-byte version.
            Some(payment) => writer.write_all(&payment.signed().bytes()[4..]),
            None => codec::write(self, writer),
        }
    }

    /// Returns the exact serialized byte length of this v7 transaction,
    /// including its 4-byte `header` field.
    pub(crate) fn serialized_size(&self) -> std::io::Result<usize> {
        match self
            .checked_pq_shielded()
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?
        {
            Some(payment) => Ok(payment.signed().bytes().len()),
            None => codec::serialized_size_after_header(self).map(|after| 4 + after),
        }
    }

    /// Returns the transaction identifier.
    pub(crate) fn txid(&self) -> Option<Hash> {
        Some(match self.checked_pq_shielded().ok()? {
            Some(payment) => payment.signed().id(),
            None => Hash(self.txid_digest()),
        })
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

    /// Check the signed fields once for both identifiers.
    pub(crate) fn digests(&self) -> Result<(Hash, AuthDigest), PqShieldedError> {
        Ok(match self.checked_pq_shielded()? {
            Some(payment) => payment.digests(),
            None => (Hash(self.txid_digest()), AuthDigest(self.auth_digest())),
        })
    }

    pub(crate) fn authorizing_digest(&self) -> Result<AuthDigest, PqShieldedError> {
        Ok(match self.checked_pq_shielded()? {
            Some(payment) => payment.digests().1,
            None => AuthDigest(self.auth_digest()),
        })
    }
}

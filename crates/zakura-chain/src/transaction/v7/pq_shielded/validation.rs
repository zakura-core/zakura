//! Check mutable V7 fields against the immutable signed payment before use.
use super::super::{PoolBundle, RuleCheckError, V7Ref};
use super::{decode::orchard_balance, CheckedPqShielded, OrchardKeySwitch, PqShieldedOperation};
use crate::{parameters::NetworkUpgrade, transaction::LockTime};
use zcash_primitives::transaction::v7::{orchard_key_switch, pq_shielded::Operation};

/// Why a PQ shielded transaction's public fields cannot represent its signed payment.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum PqShieldedError {
    /// Orchard spends have no accompanying key switch.
    #[error("parse error: Orchard spends require an Ironwood key switch")]
    MissingJoinSplit,
    /// A PQ shielded transaction was retagged with a different upgrade.
    #[error("parse error: incompatible fields in a recovery transaction")]
    WrongNetworkUpgrade,
    /// An ordinary bundle or incompatible header field accompanies a PQ shielded bundle.
    #[error("parse error: incompatible fields in a recovery transaction")]
    IncompatibleFields,
    /// Common has no signed bundle for this payment.
    #[error("parse error: missing recovery bundles")]
    MissingBundles,
    /// The source pool, anchor, spends or balance changed.
    #[error("parse error: V7 fields differ from the signed recovery transaction")]
    WithdrawalMismatch,
    /// The expiry height, fee or Ironwood balance changed.
    #[error("parse error: V7 fields differ from the signed recovery transaction")]
    SignedFieldsMismatch,
}

impl OrchardKeySwitch {
    fn matches(&self, bundle: &orchard_key_switch::OrchardKeySwitch) -> bool {
        self.anchor == bundle.anchor()
            && orchard_balance(bundle).ok() == Some(self.balance)
            && self
                .nullifiers
                .iter()
                .copied()
                .map(<[u8; 32]>::from)
                .eq(bundle
                    .spends()
                    .iter()
                    .flat_map(|s| &s.nullifiers)
                    .map(|nf| nf.to_bytes()))
    }
}

impl<'a> V7Ref<'a> {
    pub(crate) fn contains_pq_shielded_bundles(&self) -> bool {
        self.sapling_withdrawal().is_some()
            || self.orchard_key_switch().is_some()
            || self.join_split().is_some()
    }

    pub(in super::super) fn checked_pq_shielded(
        &self,
    ) -> Result<Option<CheckedPqShielded<'a>>, PqShieldedError> {
        if !self.contains_pq_shielded_bundles() {
            return Ok(None);
        }
        self.check_pq_shielded_fields()?;
        let checked = CheckedPqShielded {
            operation: self.pq_shielded_operation()?,
        };
        let signed = checked.signed();
        let output = signed
            .pq_output()
            .map_err(|_| PqShieldedError::SignedFieldsMismatch)?;
        if u32::from(signed.tx.expiry_height()) != self.expiry_height.0
            || signed.deltas().ok() != Some(self.fields.value_deltas)
            || output.as_slice() != self.fields.pq_outputs
        {
            return Err(PqShieldedError::SignedFieldsMismatch);
        }
        Ok(Some(checked))
    }

    fn check_pq_shielded_fields(&self) -> Result<(), PqShieldedError> {
        if self.network_upgrade != NetworkUpgrade::Nu9 {
            return Err(PqShieldedError::WrongNetworkUpgrade);
        }
        if self.lock_time != LockTime::unlocked()
            || !self.inputs.is_empty()
            || !self.outputs.is_empty()
            || !self.fields.pq_inputs.is_empty()
            || self.fields.coinbase.is_some()
            || self.fields.pq_sighash_variant != crate::transparent::PqSighashVariant::Individual
            || self.sapling.and_then(PoolBundle::standard).is_some()
            || self.orchard.and_then(PoolBundle::standard).is_some()
            || self.ironwood.and_then(PoolBundle::standard).is_some()
        {
            return Err(PqShieldedError::IncompatibleFields);
        }
        Ok(())
    }

    fn pq_shielded_operation(&self) -> Result<PqShieldedOperation<'a>, PqShieldedError> {
        let orchard = self.orchard_key_switch();
        if let Some(w) = self.sapling_withdrawal() {
            let Some(Operation::SaplingWithdrawal { withdrawal, .. }) = w.signed.tx.pq_shielded()
            else {
                return Err(PqShieldedError::MissingBundles);
            };
            let source = withdrawal.statement();
            if self.join_split().is_some()
                || orchard.is_some()
                || w.nullifiers.map(<[u8; 32]>::from) != source.nullifiers
                || w.balance.zatoshis() != source.balance
            {
                return Err(PqShieldedError::WithdrawalMismatch);
            }
            return Ok(PqShieldedOperation::SaplingWithdrawal(w));
        }

        // The Ironwood index shares an immutable allocation with the signed transaction.
        // Orchard spends can be replaced independently, so check them against the original.
        let ironwood = self.join_split().ok_or(PqShieldedError::MissingJoinSplit)?;
        match ironwood
            .signed()
            .tx
            .pq_shielded()
            .ok_or(PqShieldedError::MissingBundles)?
        {
            Operation::KeySwitch {
                orchard: source, ..
            } => {
                match (orchard, source) {
                    (None, None) => (),
                    (Some(index), Some(bundle)) if index.matches(bundle) => (),
                    _ => return Err(PqShieldedError::WithdrawalMismatch),
                }
                Ok(PqShieldedOperation::KeySwitch { ironwood, orchard })
            }
            Operation::Payment { .. } if orchard.is_none() => {
                Ok(PqShieldedOperation::Payment(ironwood))
            }
            _ => Err(PqShieldedError::WithdrawalMismatch),
        }
    }

    pub(crate) fn check_pq_shielded_rules(&self) -> Result<(), RuleCheckError> {
        self.checked_pq_shielded().map(|_| ()).map_err(|error| {
            RuleCheckError::Unrepresentable(crate::Error::Conversion(error.to_string()))
        })
    }
}

//! Check mutable V7 fields against the immutable signed payment before use.
use super::super::{PoolBundle, RuleCheckError, V7Ref, Withdrawal};
use super::{bonsai_joinsplit, JoinSplit, Recovery, RecoverySource};
use crate::{parameters::NetworkUpgrade, transaction::LockTime};
use zcash_primitives::transaction::v7::ironwood_joinsplit::{closed, RecoveryBundles};

/// Why a recovery transaction's public fields cannot represent its signed payment.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum RecoveryError {
    /// A withdrawal has no destination payment.
    #[error("parse error: a withdrawal requires an Ironwood JoinSplit")]
    MissingJoinSplit,
    /// A recovery payment was retagged with a different upgrade.
    #[error("parse error: incompatible fields in a recovery transaction")]
    WrongNetworkUpgrade,
    /// An ordinary bundle or incompatible header field accompanies recovery.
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

impl<N: Copy + Into<[u8; 32]>> Withdrawal<N> {
    fn matches(&self, source: ::orchard::ClosedPoolStatement) -> bool {
        self.anchor == source.root
            && (self.nullifiers.iter().copied())
                .map(Into::into)
                .eq(source.nullifiers)
            && self.balance.zatoshis() == source.balance
    }
}

impl<'a> V7Ref<'a> {
    pub(crate) fn contains_recovery_bundles(&self) -> bool {
        self.sapling_withdrawal().is_some()
            || self.orchard_withdrawal().is_some()
            || self.join_split().is_some()
    }

    pub(in super::super) fn checked_recovery(&self) -> Result<Option<Recovery<'a>>, RecoveryError> {
        if !self.contains_recovery_bundles() {
            return Ok(None);
        }
        let ironwood = self.join_split().ok_or(RecoveryError::MissingJoinSplit)?;
        self.check_recovery_fields()?;
        if ironwood.signed().is_bonsai() {
            return bonsai_joinsplit::checked(self, ironwood).map(Some);
        }
        let bundles = ironwood
            .signed()
            .tx
            .recovery_bundles()
            .ok_or(RecoveryError::MissingBundles)?;
        let source = self.checked_source(&bundles)?;
        if !self.signed_fields_match(ironwood, &bundles) {
            return Err(RecoveryError::SignedFieldsMismatch);
        }
        Ok(Some(Recovery { ironwood, source }))
    }

    fn check_recovery_fields(&self) -> Result<(), RecoveryError> {
        let deltas = self.fields.value_deltas;
        if self.network_upgrade != NetworkUpgrade::Nu9 {
            return Err(RecoveryError::WrongNetworkUpgrade);
        }
        if self.lock_time != LockTime::unlocked()
            || self.has_transparent_effects()
            || self.fields.coinbase.is_some()
            || self.fields.pq_sighash_variant != crate::transparent::PqSighashVariant::Individual
            || self.sapling.and_then(PoolBundle::standard).is_some()
            || self.orchard.and_then(PoolBundle::standard).is_some()
            || !deltas.transparent.is_zero()
            || !deltas.coinbase.is_zero()
            || !deltas.nsm.is_zero()
        {
            return Err(RecoveryError::IncompatibleFields);
        }
        Ok(())
    }

    fn checked_source(
        &self,
        bundles: &RecoveryBundles<'_>,
    ) -> Result<Option<RecoverySource<'a>>, RecoveryError> {
        match (
            self.sapling_withdrawal(),
            self.orchard_withdrawal(),
            bundles.withdrawal(),
        ) {
            (None, None, None) => Ok(None),
            (Some(s), None, Some(w))
                if w.bundle() == closed::SAPLING && s.matches(w.statement()) =>
            {
                Ok(Some(RecoverySource::Sapling {
                    anchor: s.anchor,
                    nullifiers: &s.nullifiers,
                }))
            }
            (None, Some(o), Some(w))
                if w.bundle() == closed::ORCHARD && o.matches(w.statement()) =>
            {
                Ok(Some(RecoverySource::Orchard {
                    anchor: o.anchor,
                    nullifiers: &o.nullifiers,
                }))
            }
            _ => Err(RecoveryError::WithdrawalMismatch),
        }
    }

    fn signed_fields_match(&self, iw: &JoinSplit, bundles: &RecoveryBundles<'_>) -> bool {
        let tx = &iw.signed().tx;
        u32::from(tx.expiry_height()) == self.expiry_height.0
            && tx.v7_fields().map(|f| i64::from(f.value_deltas.fee))
                == Some(self.fields.value_deltas.fee.zatoshis())
            && bundles.joinsplit().value_balance() == iw.balance().zatoshis()
    }

    pub(crate) fn check_recovery_rules(&self) -> Result<(), RuleCheckError> {
        self.checked_recovery().map(|_| ()).map_err(|error| {
            RuleCheckError::Unrepresentable(crate::Error::Conversion(error.to_string()))
        })
    }
}

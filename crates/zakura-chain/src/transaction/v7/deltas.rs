//! The `mValuePoolDeltas` of a v7 transaction, by registered bundle.

use crate::amount::{Amount, NegativeAllowed};

use super::{fields::ValueDeltas, registry::BundleKind, V7Ref};

/// Every value pool delta of a v7 transaction, zero for an absent entry.
///
/// A [`super::super::Transaction::V7`] keeps the Sapling, Orchard, and Ironwood deltas as
/// those bundles' value balances, and the others in [`ValueDeltas`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct PoolDeltas {
    pub(super) unbundled: ValueDeltas,
    pub(super) sapling: Amount<NegativeAllowed>,
    pub(super) orchard: Amount<NegativeAllowed>,
    pub(super) ironwood: Amount<NegativeAllowed>,
}

impl PoolDeltas {
    /// Returns the field that holds `bundle`'s delta. Every registered bundle may have a
    /// value pool delta, so this is the only mapping from bundles to delta fields.
    pub(super) fn get_mut(&mut self, bundle: BundleKind) -> &mut Amount<NegativeAllowed> {
        match bundle {
            BundleKind::Transparent => &mut self.unbundled.transparent,
            BundleKind::Coinbase => &mut self.unbundled.coinbase,
            BundleKind::Sapling | BundleKind::SaplingRecovery => &mut self.sapling,
            BundleKind::Orchard | BundleKind::OrchardRecovery | BundleKind::OrchardKeySwitch => {
                &mut self.orchard
            }
            BundleKind::Ironwood | BundleKind::IronwoodJoinSplit | BundleKind::BonsaiJoinSplit => {
                &mut self.ironwood
            }
            BundleKind::Fee => &mut self.unbundled.fee,
            BundleKind::Nsm => &mut self.unbundled.nsm,
        }
    }

    /// Omit zero changes while preserving the selected variant in every pool.
    pub(super) fn nonzero(
        mut self,
        bundles: Vec<BundleKind>,
    ) -> Vec<(BundleKind, Amount<NegativeAllowed>)> {
        bundles
            .into_iter()
            .map(|bundle| (bundle, *self.get_mut(bundle)))
            .filter(|(_, delta)| *delta != Amount::<NegativeAllowed>::zero())
            .collect()
    }
}

impl V7Ref<'_> {
    /// Returns every value pool delta of the transaction.
    pub(super) fn pool_deltas(&self) -> PoolDeltas {
        PoolDeltas {
            unbundled: self.fields.value_deltas,
            sapling: self
                .sapling
                .map(|b| b.value_balance)
                .or_else(|| self.sapling_withdrawal.map(|b| b.balance))
                .unwrap_or_default(),
            orchard: self
                .orchard
                .map(|b| b.value_balance)
                .or_else(|| self.orchard_withdrawal.map(|b| b.balance))
                .unwrap_or_default(),
            ironwood: self
                .ironwood
                .map(|b| b.value_balance)
                .or_else(|| self.join_split.map(|b| b.balance))
                .unwrap_or_default(),
        }
    }
}

//! The `mValuePoolDeltas` of a v7 transaction, by registered bundle.

use crate::amount::{Amount, NegativeAllowed};

use super::{
    fields::ValueDeltas,
    registry::{BundleKind, IronwoodVariant},
    V7Ref,
};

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
            BundleKind::Sapling => &mut self.sapling,
            BundleKind::Orchard => &mut self.orchard,
            BundleKind::Ironwood(_) => &mut self.ironwood,
            BundleKind::Fee => &mut self.unbundled.fee,
            BundleKind::Nsm => &mut self.unbundled.nsm,
        }
    }

    /// Returns `mValuePoolDeltas` in encoding order, which omits zero deltas, naming the
    /// Ironwood delta with `ironwood_variant`, its bundle's variant.
    pub(super) fn nonzero(
        mut self,
        ironwood_variant: IronwoodVariant,
    ) -> Vec<(BundleKind, Amount<NegativeAllowed>)> {
        let ironwood = BundleKind::Ironwood(ironwood_variant);
        BundleKind::ALL
            .into_iter()
            .map(|bundle| match bundle {
                BundleKind::Ironwood(_) => ironwood,
                bundle => bundle,
            })
            .map(|bundle| (bundle, *self.get_mut(bundle)))
            .filter(|(_, delta)| *delta != Amount::<NegativeAllowed>::zero())
            .collect()
    }
}

impl V7Ref<'_> {
    /// Returns every value pool delta of the transaction.
    pub(super) fn pool_deltas(&self) -> PoolDeltas {
        if let Some(r) = &self.fields.recovery {
            let [sapling, orchard, ironwood] = r.balances;
            return PoolDeltas {
                unbundled: self.fields.value_deltas,
                sapling,
                orchard,
                ironwood,
            };
        }
        let balance = |bundle: Option<&crate::orchard::ShieldedData>| {
            bundle.map_or(Amount::zero(), |bundle| bundle.value_balance)
        };
        PoolDeltas {
            unbundled: self.fields.value_deltas,
            sapling: self
                .sapling
                .map_or(Amount::zero(), |sapling| sapling.value_balance),
            orchard: balance(self.orchard),
            ironwood: balance(self.ironwood),
        }
    }
}

//! The `mValuePoolDeltas` of a v7 transaction, by registered bundle.

use crate::amount::{Amount, NegativeAllowed};

use super::{fields::ValueDeltas, registry::BundleKind, V7Ref};

/// Every value pool delta of a v7 transaction, zero for an absent entry.
///
/// A [`super::super::Transaction::V7`] keeps the Sapling, Orchard, Ironwood, and PQ
/// transparent deltas as those bundles' value balances, and the others in
/// [`ValueDeltas`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct PoolDeltas {
    pub(super) unbundled: ValueDeltas,
    pub(super) sapling: Amount<NegativeAllowed>,
    pub(super) orchard: Amount<NegativeAllowed>,
    pub(super) ironwood: Amount<NegativeAllowed>,
    pub(super) pq_transparent: Amount<NegativeAllowed>,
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
            BundleKind::Ironwood => &mut self.ironwood,
            BundleKind::Fee => &mut self.unbundled.fee,
            BundleKind::Nsm => &mut self.unbundled.nsm,
            BundleKind::PqTransparent => &mut self.pq_transparent,
        }
    }

    /// Returns `mValuePoolDeltas` in encoding order, which omits zero deltas.
    pub(super) fn nonzero(mut self) -> Vec<(BundleKind, Amount<NegativeAllowed>)> {
        BundleKind::ALL
            .into_iter()
            .map(|bundle| (bundle, *self.get_mut(bundle)))
            .filter(|(_, delta)| *delta != Amount::<NegativeAllowed>::zero())
            .collect()
    }
}

impl V7Ref<'_> {
    /// Returns every value pool delta of the transaction.
    pub(super) fn pool_deltas(&self) -> PoolDeltas {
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
            pq_transparent: self
                .fields
                .pq
                .as_ref()
                .map_or(Amount::zero(), |pq| pq.value_balance),
        }
    }
}

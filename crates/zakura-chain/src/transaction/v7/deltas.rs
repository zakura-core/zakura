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
}

impl V7Ref<'_> {
    /// Visit every present bundle once in wire order. A zero balance can
    /// still have effects and authorizations, so only the delta map skips it.
    fn entries(&self) -> impl Iterator<Item = (BundleKind, Amount<NegativeAllowed>)> {
        let deltas = self.fields.value_deltas;
        [
            (self.has_transparent_effects() || !deltas.transparent.is_zero())
                .then_some((BundleKind::Transparent, deltas.transparent)),
            (self.fields.coinbase.is_some() || !deltas.coinbase.is_zero())
                .then_some((BundleKind::Coinbase, deltas.coinbase)),
            self.sapling.map(|bundle| bundle.entry()),
            self.orchard.map(|bundle| bundle.entry()),
            self.ironwood.map(|bundle| bundle.entry()),
            (!deltas.fee.is_zero()).then_some((BundleKind::Fee, deltas.fee)),
            (!deltas.nsm.is_zero()).then_some((BundleKind::Nsm, deltas.nsm)),
        ]
        .into_iter()
        .flatten()
    }

    pub(crate) fn bundles(&self) -> Vec<BundleKind> {
        self.entries().map(|(kind, _)| kind).collect()
    }

    pub(crate) fn value_pool_deltas(&self) -> Vec<(BundleKind, Amount<NegativeAllowed>)> {
        self.entries()
            .filter(|(_, value)| !value.is_zero())
            .collect()
    }
}

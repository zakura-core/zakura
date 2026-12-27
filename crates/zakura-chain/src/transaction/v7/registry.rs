//! The v7 bundle type registry of ZIP 248, for the pairs this node represents.

use crate::orchard;

/// A `(bundleType, bundleVariant)` pair, as a v7 transaction encodes it.
pub(super) type BundleId = (u32, u32);

/// A bundle that ZIP 248 registers for v7 transactions, in bundle type order, with the
/// variant that encodes it.
///
/// Each shielded pool also has recovery variants for networks that activate recovery on NU9.
///
/// Registration alone does not activate a bundle: full validators check that each bundle
/// a transaction contains is active in the consensus epoch of its block.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(
    any(test, feature = "proptest-impl"),
    derive(proptest_derive::Arbitrary)
)]
pub enum BundleKind {
    /// The transparent bundle.
    Transparent,
    /// The coinbase bundle.
    Coinbase,
    /// The Sapling bundle.
    Sapling,
    /// The Orchard bundle, acting on the Orchard pool.
    Orchard,
    /// The Ironwood bundle, acting on the Ironwood pool, in one of its variants.
    Ironwood(IronwoodVariant),
    /// Sapling withdrawal (variant 3).
    SaplingRecovery,
    /// Orchard withdrawal (variant 3).
    OrchardRecovery,
    /// Ironwood JoinSplit (variant 3).
    IronwoodJoinSplit,
    /// The Orchard spends of a key switch (variant 4).
    OrchardKeySwitch,
    /// The Ironwood JoinSplits of a key switch or of a payment with a Bonsai signature
    /// (variant 4).
    BonsaiJoinSplit,
    /// The transaction fee bundle of ZIP 2002.
    Fee,
    /// The NSM field of ZIP 233.
    Nsm,
}

/// The variants of the Ironwood bundle type, which share its value pool delta and
/// authorizing data, and differ in their effecting data.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(
    any(test, feature = "proptest-impl"),
    derive(proptest_derive::Arbitrary)
)]
pub enum IronwoodVariant {
    /// Variant 0: the actions and flags.
    #[default]
    Base,
    /// Variant 2 appends one 1,600-byte payload per Action in Action order.
    ///
    /// The number 2 is a prototype placeholder: variant 1 is provisionally ZIP 231's, and
    /// neither is assigned in ZIP 248 yet.
    OpaquePayloads,
}

impl IronwoodVariant {
    /// Returns the variant that encodes `bundle`: the opaque payload variant exactly when the
    /// bundle carries opaque payloads.
    pub(super) fn of(bundle: &orchard::ShieldedData) -> Self {
        if bundle.opaque_payloads().is_some() {
            Self::OpaquePayloads
        } else {
            Self::Base
        }
    }
}

/// Which maps of a v7 transaction may contain an entry for a registered pair.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Registration {
    pub(super) value_pool_delta: bool,
    pub(super) effecting: bool,
    pub(super) authorizing: bool,
}

const ALL_MAPS: Registration = Registration {
    value_pool_delta: true,
    effecting: true,
    authorizing: true,
};

const DELTA_AND_EFFECTS: Registration = Registration {
    authorizing: false,
    ..ALL_MAPS
};

const DELTA_ONLY: Registration = Registration {
    value_pool_delta: true,
    effecting: false,
    authorizing: false,
};

impl std::fmt::Display for BundleKind {
    /// Names the bundle in error messages: its type, and a variant other
    /// than the base one.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            BundleKind::Transparent => "Transparent",
            BundleKind::Coinbase => "Coinbase",
            BundleKind::Sapling => "Sapling",
            BundleKind::Orchard => "Orchard",
            BundleKind::Ironwood(IronwoodVariant::Base) => "Ironwood",
            BundleKind::Ironwood(IronwoodVariant::OpaquePayloads) => {
                "Ironwood with opaque payloads"
            }
            BundleKind::SaplingRecovery => "Sapling recovery",
            BundleKind::OrchardRecovery => "Orchard recovery",
            BundleKind::IronwoodJoinSplit => "Ironwood JoinSplit",
            BundleKind::OrchardKeySwitch => "Orchard key switch",
            BundleKind::BonsaiJoinSplit => "Bonsai JoinSplit",
            BundleKind::Fee => "Fee",
            BundleKind::Nsm => "Nsm",
        })
    }
}

impl BundleKind {
    /// Every bundle type this node represents, in bundle type order, each in its
    /// variant 0. Decoding also considers other registered variants of each type.
    ///
    /// Post-quantum (PQ) inputs and outputs are part of the transparent bundle, so type 7,
    /// which carried them before, is not registered and does not parse in any build.
    pub(super) const ALL: [BundleKind; 7] = [
        BundleKind::Transparent,
        BundleKind::Coinbase,
        BundleKind::Sapling,
        BundleKind::Orchard,
        BundleKind::Ironwood(IronwoodVariant::Base),
        BundleKind::Fee,
        BundleKind::Nsm,
    ];

    /// Every registered pair that is not in [`Self::ALL`]: the other variants of its
    /// bundle types.
    pub(super) const OTHER_VARIANTS: [BundleKind; 6] = [
        BundleKind::Ironwood(IronwoodVariant::OpaquePayloads),
        Self::SaplingRecovery,
        Self::OrchardRecovery,
        Self::IronwoodJoinSplit,
        Self::OrchardKeySwitch,
        Self::BonsaiJoinSplit,
    ];

    /// Whether this variant needs Common's recovery transaction checks.
    pub fn is_recovery(self) -> bool {
        matches!(
            self,
            Self::SaplingRecovery
                | Self::OrchardRecovery
                | Self::IronwoodJoinSplit
                | Self::OrchardKeySwitch
                | Self::BonsaiJoinSplit
        )
    }

    /// Returns the `(bundleType, bundleVariant)` pair that identifies this bundle.
    pub fn id(self) -> (u32, u32) {
        match self {
            BundleKind::Transparent => (0, 0),
            BundleKind::Coinbase => (1, 0),
            BundleKind::Sapling => (2, 0),
            BundleKind::Orchard => (3, 0),
            BundleKind::Ironwood(IronwoodVariant::Base) => (4, 0),
            BundleKind::Ironwood(IronwoodVariant::OpaquePayloads) => (4, 2),
            BundleKind::SaplingRecovery => (2, 3),
            BundleKind::OrchardRecovery => (3, 3),
            BundleKind::IronwoodJoinSplit => (4, 3),
            BundleKind::OrchardKeySwitch => (3, 4),
            BundleKind::BonsaiJoinSplit => (4, 4),
            BundleKind::Fee => (5, 0),
            BundleKind::Nsm => (6, 0),
        }
    }

    /// Returns the registered bundle that `id` identifies, or `None` if the pair is not
    /// registered for v7.
    pub(super) fn of(id: BundleId) -> Option<BundleKind> {
        BundleKind::ALL
            .into_iter()
            .chain(BundleKind::OTHER_VARIANTS)
            .find(|kind| kind.id() == id)
    }

    /// Returns the maps a v7 transaction may contain an entry for this bundle in.
    pub(super) fn registration(self) -> Registration {
        match self {
            BundleKind::Transparent
            | BundleKind::Sapling
            | BundleKind::Orchard
            | BundleKind::SaplingRecovery
            | BundleKind::OrchardRecovery
            | BundleKind::IronwoodJoinSplit
            | BundleKind::OrchardKeySwitch
            | BundleKind::BonsaiJoinSplit
            | BundleKind::Ironwood(_) => ALL_MAPS,
            BundleKind::Coinbase => DELTA_AND_EFFECTS,
            BundleKind::Fee | BundleKind::Nsm => DELTA_ONLY,
        }
    }
}

/// The most entries a decodable map can have: at most one per bundle type, and only
/// registered types decode.
// `usize` to `u64` is lossless on every target Zakura builds for.
pub(super) const MAX_MAP_ENTRIES: u64 = BundleKind::ALL.len() as u64;

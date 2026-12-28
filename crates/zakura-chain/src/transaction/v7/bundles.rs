//! A pool has one variant across the value, effect and authorization maps.
use super::{BundleKind, JoinSplit, OrchardKeySwitch, SaplingWithdrawal};
use crate::{
    amount::{Amount, NegativeAllowed},
    ironwood,
    memory::AttributedMemorySize,
    orchard, sapling,
};

/// One shielded pool's standard or PQ shielded bundle, including its authorization.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PoolBundle<S, P> {
    /// The ordinary spend and output data.
    Standard(Box<S>),
    /// The PQ shielded data for this pool.
    PqShielded(Box<P>),
}

/// Sapling spends and outputs or a withdrawal to a PQ transparent output.
pub type SaplingBundle =
    PoolBundle<sapling::ShieldedData<sapling::SharedAnchor>, SaplingWithdrawal>;
/// Orchard actions or the Orchard spends of a key switch.
pub type OrchardBundle = PoolBundle<orchard::ShieldedData, OrchardKeySwitch>;
/// Standard Ironwood actions or JoinSplits with one trailing payload per output.
pub type IronwoodBundle = PoolBundle<ironwood::ShieldedData, JoinSplit>;

impl SaplingBundle {
    /// The selected variant and its signed value change, including zero.
    pub(super) fn entry(&self) -> (BundleKind, Amount<NegativeAllowed>) {
        match self {
            Self::Standard(data) => (BundleKind::Sapling, data.value_balance),
            Self::PqShielded(data) => (BundleKind::SaplingWithdrawal, data.balance),
        }
    }

    pub(crate) fn value_balance(&self) -> Amount<NegativeAllowed> {
        self.entry().1
    }
}

impl OrchardBundle {
    /// The selected variant and its signed value change, including zero.
    pub(super) fn entry(&self) -> (BundleKind, Amount<NegativeAllowed>) {
        match self {
            Self::Standard(data) => (BundleKind::Orchard, data.value_balance),
            Self::PqShielded(data) => (BundleKind::OrchardKeySwitch, data.balance),
        }
    }

    pub(crate) fn value_balance(&self) -> Amount<NegativeAllowed> {
        self.entry().1
    }
}

impl IronwoodBundle {
    /// The selected variant and its signed value change, including zero.
    pub(super) fn entry(&self) -> (BundleKind, Amount<NegativeAllowed>) {
        match self {
            Self::Standard(data) => (BundleKind::Ironwood, data.value_balance),
            Self::PqShielded(data) => (BundleKind::IronwoodJoinSplit, data.balance()),
        }
    }

    pub(crate) fn value_balance(&self) -> Amount<NegativeAllowed> {
        self.entry().1
    }
}

impl<S, P> PoolBundle<S, P> {
    /// Wraps ordinary shielded data for a V7 transaction.
    pub fn new_standard(data: S) -> Self {
        Self::Standard(Box::new(data))
    }

    /// Returns the ordinary data only for a standard bundle.
    pub fn standard(&self) -> Option<&S> {
        match self {
            Self::Standard(data) => Some(data),
            Self::PqShielded(_) => None,
        }
    }

    /// Returns the PQ shielded data, if present.
    pub fn pq_shielded(&self) -> Option<&P> {
        match self {
            Self::Standard(_) => None,
            Self::PqShielded(data) => Some(data),
        }
    }
}

impl<S: AttributedMemorySize, P: AttributedMemorySize> AttributedMemorySize for PoolBundle<S, P> {
    fn attributed_memory_size_bytes(&self) -> u64 {
        match self {
            Self::Standard(data) => data.attributed_memory_size_bytes(),
            Self::PqShielded(data) => data.attributed_memory_size_bytes(),
        }
    }
}

//! A pool has one variant across the value, effect and authorization maps.
use super::{BundleKind, JoinSplit, OrchardKeySwitch, SaplingWithdrawal};
use crate::{
    amount::{Amount, NegativeAllowed},
    ironwood,
    memory::AttributedMemorySize,
    orchard, sapling,
};

/// One shielded pool's standard or recovery bundle, including its authorization.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PoolBundle<S, R> {
    /// The ordinary spend and output data.
    Standard(Box<S>),
    /// The recovery data for this pool.
    Recovery(Box<R>),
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
            Self::Recovery(data) => (BundleKind::SaplingRecovery, data.balance),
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
            Self::Recovery(data) => (BundleKind::OrchardKeySwitch, data.balance),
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
            Self::Recovery(data) => (BundleKind::IronwoodJoinSplit, data.balance()),
        }
    }

    pub(crate) fn value_balance(&self) -> Amount<NegativeAllowed> {
        self.entry().1
    }
}

impl<S, R> PoolBundle<S, R> {
    /// Wraps ordinary shielded data for a V7 transaction.
    pub fn new_standard(data: S) -> Self {
        Self::Standard(Box::new(data))
    }

    /// Returns the ordinary data only for a standard bundle.
    pub fn standard(&self) -> Option<&S> {
        match self {
            Self::Standard(data) => Some(data),
            Self::Recovery(_) => None,
        }
    }

    /// Returns the recovery data for a recovery bundle.
    pub fn recovery(&self) -> Option<&R> {
        match self {
            Self::Standard(_) => None,
            Self::Recovery(data) => Some(data),
        }
    }
}

impl<S: AttributedMemorySize, R: AttributedMemorySize> AttributedMemorySize for PoolBundle<S, R> {
    fn attributed_memory_size_bytes(&self) -> u64 {
        match self {
            Self::Standard(data) => data.attributed_memory_size_bytes(),
            Self::Recovery(data) => data.attributed_memory_size_bytes(),
        }
    }
}

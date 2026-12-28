//! A pool has one variant across the value, effect and authorization maps.
use super::BundleKind;
use crate::{
    amount::{Amount, NegativeAllowed},
    ironwood,
    memory::{vec_capacity_bytes, AttributedMemorySize},
    orchard, sapling,
};
use halo2::pasta::pallas;

/// One shielded pool's standard or recovery bundle, including its authorization.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PoolBundle<S, R> {
    /// The ordinary spend and output data.
    Standard(Box<S>),
    /// The variant 1 statement and proof for this pool.
    Recovery(Box<R>),
}

/// Sapling spends and outputs or a withdrawal to Ironwood.
pub type SaplingBundle =
    PoolBundle<sapling::ShieldedData<sapling::SharedAnchor>, Withdrawal<sapling::Nullifier>>;
/// Orchard actions or a withdrawal to Ironwood.
pub type OrchardBundle = PoolBundle<orchard::ShieldedData, Withdrawal<orchard::Nullifier>>;
/// Standard Ironwood actions or a JoinSplit with a trailing payload array in pair order.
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
            Self::Recovery(data) => (BundleKind::OrchardRecovery, data.balance),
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
            Self::Recovery(data) => (BundleKind::IronwoodJoinSplit, data.balance),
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

    /// Returns the recovery data only for variant 1.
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

/// A structurally checked closed-pool withdrawal. Its proof still needs verification.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Withdrawal<N> {
    pub(super) anchor: [u8; 32],
    pub(crate) nullifiers: [N; 2],
    pub(crate) balance: Amount<NegativeAllowed>,
}

impl<N> AttributedMemorySize for Withdrawal<N> {
    fn attributed_memory_size_bytes(&self) -> u64 {
        0
    }
}

/// A structurally checked Ironwood JoinSplit. Keep the original encrypted output
/// records and a read-only index of the pairs used by the two note trees.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JoinSplit {
    pub(super) anchor: [u8; 32],
    pub(super) signed: std::sync::Arc<super::recovery::SignedRecovery>,
    pub(crate) balance: Amount<NegativeAllowed>,
    pub(super) pairs: Vec<(pallas::Base, ironwood::Nullifier)>,
}

impl JoinSplit {
    pub(crate) fn pairs(&self) -> impl Iterator<Item = (&pallas::Base, &ironwood::Nullifier)> {
        self.pairs.iter().map(|(cm, nf)| (cm, nf))
    }
}

impl AttributedMemorySize for JoinSplit {
    fn attributed_memory_size_bytes(&self) -> u64 {
        self.signed
            .heap_bytes
            .saturating_add(vec_capacity_bytes(&self.pairs))
    }
}

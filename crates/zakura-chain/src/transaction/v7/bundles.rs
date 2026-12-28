//! A pool has one variant across the value, effect and authorization maps.
use super::{BundleKind, JoinSplit};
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
    /// The statements and proofs of a recovery variant for this pool.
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
            Self::Recovery(data) => (data.bundle, data.balance),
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
            Self::Recovery(data) => (data.bundle, data.balance),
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
            Self::Recovery(data) => (data.bundle(), data.balance()),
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

    /// Returns the recovery data only for a recovery variant.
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

/// A structurally checked closed-pool withdrawal. Its proofs still need verification.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Withdrawal<N> {
    /// The variant that encodes it.
    pub(super) bundle: BundleKind,
    pub(super) anchor: [u8; 32],
    /// Every spend, including padding: two, or ten for each Orchard proof of a key switch.
    pub(crate) nullifiers: Box<[N]>,
    pub(crate) balance: Amount<NegativeAllowed>,
}

impl<N> AttributedMemorySize for Withdrawal<N> {
    fn attributed_memory_size_bytes(&self) -> u64 {
        // The enclosing box counts the other fields.
        u64::try_from(std::mem::size_of_val(&*self.nullifiers)).unwrap_or(u64::MAX)
    }
}

//! A pool has one variant across the value, effect and authorization maps.
use crate::{
    amount::{Amount, NegativeAllowed},
    ironwood,
    memory::{vec_capacity_bytes, AttributedMemorySize},
    orchard, sapling,
};
use halo2::pasta::pallas;

/// One shielded pool's standard or recovery bundle, including its authorization.
#[derive(Clone, Debug, Eq, PartialEq)]
#[cfg_attr(
    any(test, feature = "proptest-impl"),
    derive(serde::Serialize),
    serde(untagged)
)]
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

impl<S, R> PoolBundle<S, R> {
    /// Returns the ordinary data only for a standard bundle.
    pub fn standard(&self) -> Option<&S> {
        match self {
            Self::Standard(data) => Some(data),
            Self::Recovery(_) => None,
        }
    }

    /// Mutably borrows ordinary data without changing the variant.
    pub fn standard_mut(&mut self) -> Option<&mut S> {
        match self {
            Self::Standard(data) => Some(data),
            Self::Recovery(_) => None,
        }
    }

    /// Edits or removes standard data in generated transactions, leaving recovery intact.
    #[cfg(any(test, feature = "proptest-impl"))]
    pub fn edit_standard(slot: &mut Option<Self>, edit: impl FnOnce(&mut Option<Box<S>>)) {
        *slot = match slot.take() {
            Some(Self::Standard(data)) => {
                let mut data = Some(data);
                edit(&mut data);
                data.map(Self::Standard)
            }
            other => other,
        };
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
#[cfg_attr(any(test, feature = "proptest-impl"), derive(serde::Serialize))]
pub struct Withdrawal<N> {
    pub(super) anchor: [u8; 32],
    /// Every spend, including padding: two, or ten for each proof of a key switch.
    pub(crate) nullifiers: Vec<N>,
    pub(crate) balance: Amount<NegativeAllowed>,
}

impl<N> AttributedMemorySize for Withdrawal<N> {
    fn attributed_memory_size_bytes(&self) -> u64 {
        vec_capacity_bytes(&self.nullifiers)
    }
}

/// A structurally checked Ironwood JoinSplit, or the several of a key switch or a payment
/// with a Bonsai signature. Keep the original encrypted output records and a read-only index
/// of the pairs used by the two note trees.
#[derive(Clone, Debug, Eq, PartialEq)]
#[cfg_attr(any(test, feature = "proptest-impl"), derive(serde::Serialize))]
pub struct JoinSplit {
    pub(super) anchor: [u8; 32],
    #[cfg_attr(any(test, feature = "proptest-impl"), serde(skip))]
    pub(super) signed: std::sync::Arc<super::recovery::SignedRecovery>,
    pub(crate) balance: Amount<NegativeAllowed>,
    #[cfg_attr(any(test, feature = "proptest-impl"), serde(skip))]
    pub(super) pairs: Vec<Pair>,
}

/// An input, and the output at its position. A key switch has more inputs than outputs.
pub(super) type Pair = (Option<pallas::Base>, ironwood::Nullifier);

impl JoinSplit {
    /// Each new note and its `rho`, in wire order.
    pub(crate) fn pairs(&self) -> impl Iterator<Item = (&pallas::Base, &ironwood::Nullifier)> {
        self.pairs
            .iter()
            .filter_map(|(cm, nf)| Some((cm.as_ref()?, nf)))
    }

    /// Every spend in wire order, including padding.
    pub(crate) fn nullifiers(&self) -> impl Iterator<Item = &ironwood::Nullifier> {
        self.pairs.iter().map(|(_, nf)| nf)
    }
}

impl AttributedMemorySize for JoinSplit {
    fn attributed_memory_size_bytes(&self) -> u64 {
        self.signed
            .heap_bytes
            .saturating_add(vec_capacity_bytes(&self.pairs))
    }
}

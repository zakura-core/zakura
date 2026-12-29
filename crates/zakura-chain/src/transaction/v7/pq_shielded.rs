//! Common validates the combination of PQ shielded bundles and binds their
//! proofs to the same V7 effects. State checks the roots and spent notes.
mod decode;
mod validation;
#[cfg(feature = "pq-shielded-verification")]
mod verification_key;
pub(super) use decode::decode;
pub use validation::PqShieldedError;

use super::{AuthDigest, Hash, Transaction, V7Ref};
use crate::{
    amount::{Amount, NegativeAllowed},
    ironwood,
    memory::{vec_capacity_bytes, AttributedMemorySize},
    orchard, sapling,
};
use halo2::pasta::pallas;
use std::sync::Arc;
use zcash_primitives::transaction::Transaction as CommonTransaction;

/// A Sapling proof paying one PQ transparent output. It has no Ironwood bundle.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SaplingWithdrawal {
    signed: Arc<SignedPqShieldedTransaction>,
    pub(crate) nullifiers: [sapling::Nullifier; 2],
    pub(super) balance: Amount<NegativeAllowed>,
}

impl SaplingWithdrawal {
    /// Root named by the proof. The verifier must receive the network root independently.
    pub fn anchor(&self) -> [u8; 32] {
        self.signed
            .tx
            .sapling_withdrawal()
            .expect("checked Sapling withdrawal")
            .statement()
            .root
    }
}

/// The strong and weak reference counts stored with the signed data in an Arc.
const ARC_COUNTS_BYTES: u64 = (2 * std::mem::size_of::<usize>()) as u64;

/// Even a one-byte proof can decode before verification. Allow for Common's
/// inline transaction and the Sapling index in addition to the wire buffers.
pub(in super::super) fn max_withdrawal_bytes(encoded_bytes: u64) -> u64 {
    encoded_bytes
        .saturating_add(crate::memory::inline_size_bytes::<
            SignedPqShieldedTransaction,
        >())
        .saturating_add(crate::memory::inline_size_bytes::<CommonTransaction>())
        .saturating_add(2 * ARC_COUNTS_BYTES)
        .saturating_add(crate::memory::inline_size_bytes::<SaplingWithdrawal>())
        .saturating_add(crate::memory::inline_size_bytes::<
            crate::transparent::PqOutput,
        >())
}

impl AttributedMemorySize for SaplingWithdrawal {
    fn attributed_memory_size_bytes(&self) -> u64 {
        crate::memory::inline_size_bytes::<SignedPqShieldedTransaction>()
            .saturating_add(ARC_COUNTS_BYTES)
            .saturating_add(self.signed.payload_bytes)
    }
}

/// The optional Orchard inputs of a key switch. The Ironwood bundle owns the signed bytes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrchardKeySwitch {
    anchor: [u8; 32],
    pub(crate) nullifiers: Box<[orchard::Nullifier]>,
    pub(super) balance: Amount<NegativeAllowed>,
}

impl OrchardKeySwitch {
    /// Orchard recovery root named by these spends.
    pub fn anchor(&self) -> [u8; 32] {
        self.anchor
    }
}

impl AttributedMemorySize for OrchardKeySwitch {
    fn attributed_memory_size_bytes(&self) -> u64 {
        std::mem::size_of_val(self.nullifiers.as_ref()) as u64
    }
}

/// The immutable transaction owns the signed buffers. The node only indexes
/// the fields it needs for tree, nullifier and balance checks.
#[derive(Debug)]
pub(super) struct SignedPqShieldedTransaction {
    tx: Arc<CommonTransaction>,
    payload_bytes: u64,
}

impl PartialEq for SignedPqShieldedTransaction {
    fn eq(&self, other: &Self) -> bool {
        // Common transaction equality alone compares only the effects.
        self.tx == other.tx && self.tx.auth_commitment() == other.tx.auth_commitment()
    }
}

impl Eq for SignedPqShieldedTransaction {}

impl SignedPqShieldedTransaction {
    pub(super) fn id(&self) -> Hash {
        Hash(*self.tx.txid().as_ref())
    }

    pub(super) fn digests(&self) -> (Hash, AuthDigest) {
        (
            self.id(),
            AuthDigest(
                self.tx
                    .auth_commitment()
                    .as_bytes()
                    .try_into()
                    .expect("V7 authorizing commitments are 32 bytes"),
            ),
        )
    }

    pub(super) fn bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        self.tx
            .write(&mut bytes)
            .expect("writing a checked transaction to a Vec cannot fail");
        bytes
    }
}

/// An Ironwood payment or a key switch. Clones share
/// the original signed transaction and its immutable, wire-ordered index.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JoinSplit(Arc<IndexedPayment>);

#[derive(Debug, Eq, PartialEq)]
struct IndexedPayment {
    signed: SignedPqShieldedTransaction,
    anchor: [u8; 32],
    balance: Amount<NegativeAllowed>,
    nullifiers: Vec<ironwood::Nullifier>,
    commitments: Vec<pallas::Base>,
}

impl JoinSplit {
    /// Every spend, including padding and inputs without an output.
    pub(crate) fn nullifiers(&self) -> impl ExactSizeIterator<Item = &ironwood::Nullifier> {
        self.0.nullifiers.iter()
    }

    pub(crate) fn commitments(&self) -> impl Iterator<Item = &pallas::Base> {
        self.0.commitments.iter()
    }

    /// Common pairs each output with the input that supplies its note randomness.
    pub(crate) fn outputs(
        &self,
    ) -> impl Iterator<Item = zcash_primitives::transaction::v7::ironwood_joinsplit::OutputRef<'_>>
    {
        self.signed()
            .tx
            .ironwood_joinsplits()
            .expect("a JoinSplit is only indexed from a signed transaction that has this bundle")
            .outputs()
    }

    /// The larger of the input and output counts of each JoinSplit, added up.
    fn shielded_units(&self) -> usize {
        self.signed()
            .tx
            .ironwood_joinsplits()
            .expect("a JoinSplit is only indexed from a signed transaction that has this bundle")
            .joinsplits()
            .iter()
            .map(|joinsplit| joinsplit.nullifiers.len().max(joinsplit.outputs.len()))
            .sum()
    }

    pub(super) fn balance(&self) -> Amount<NegativeAllowed> {
        self.0.balance
    }

    /// Root of the Ironwood recovery tree used by the JoinSplits.
    pub fn anchor(&self) -> [u8; 32] {
        self.0.anchor
    }

    fn signed(&self) -> &SignedPqShieldedTransaction {
        &self.0.signed
    }
}

impl AttributedMemorySize for JoinSplit {
    fn attributed_memory_size_bytes(&self) -> u64 {
        crate::memory::inline_size_bytes::<IndexedPayment>()
            .saturating_add(ARC_COUNTS_BYTES)
            .saturating_add(self.signed().payload_bytes)
            .saturating_add(vec_capacity_bytes(&self.0.nullifiers))
            .saturating_add(vec_capacity_bytes(&self.0.commitments))
    }
}

/// A PQ shielded transaction whose exposed fields agree with the signed bytes.
/// Proof verification and chain state checks are separate steps.
#[derive(Debug)]
pub struct CheckedPqShielded<'a> {
    operation: PqShieldedOperation<'a>,
}

/// The pools involved in a checked PQ shielded transaction.
#[derive(Clone, Copy, Debug)]
pub enum PqShieldedOperation<'a> {
    /// A withdrawal into one PQ transparent output.
    SaplingWithdrawal(&'a SaplingWithdrawal),
    /// A migration into Ironwood, optionally funded by Orchard notes.
    KeySwitch {
        /// Ironwood inputs and outputs.
        ironwood: &'a JoinSplit,
        /// Orchard spends, when present.
        orchard: Option<&'a OrchardKeySwitch>,
    },
    /// One or more JoinSplits authorized by a Bonsai signature.
    Payment(&'a JoinSplit),
}

impl Transaction {
    /// Whether any pool uses a PQ shielded variant, including an incomplete withdrawal.
    pub fn contains_pq_shielded_bundles(&self) -> bool {
        V7Ref::of(self).is_some_and(|view| view.contains_pq_shielded_bundles())
    }

    /// Returns `Ok(None)` for ordinary transactions. An incomplete or modified
    /// PQ shielded transaction returns an error before its signed data can be used.
    pub fn checked_pq_shielded(&self) -> Result<Option<CheckedPqShielded<'_>>, PqShieldedError> {
        let Some(view) = V7Ref::of(self) else {
            return Ok(None);
        };
        view.checked_pq_shielded()
    }

    /// The cost of this transaction's PQ shielded parts in the global shielded budget of a
    /// block. Each part costs the larger of its input and output counts, so a unit never
    /// stands for more than one spend and one output, like an ordinary Action.
    pub(crate) fn pq_shielded_units(&self) -> usize {
        let Some(view) = V7Ref::of(self) else {
            return 0;
        };
        // Neither a withdrawal nor an Orchard proof has a shielded output.
        let withdrawal = view.sapling_withdrawal().map_or(0, |w| w.nullifiers.len());
        let orchard = view.orchard_key_switch().map_or(0, |k| k.nullifiers.len());
        let joinsplits = view.join_split().map_or(0, JoinSplit::shielded_units);
        withdrawal + orchard + joinsplits
    }

    /// The relay price of a PQ shielded transaction in actions, or `None` for an
    /// ordinary one. Relay policy reads the signed operation, independent of
    /// proof and block validation.
    ///
    /// Common quotes every PQ shielded transaction it decodes. One without a
    /// quote, or without its signed payment, gets the highest price. The
    /// ordinary price is far below what its proofs cost to check.
    pub(crate) fn pq_shielded_logical_actions(&self) -> Option<u32> {
        let view = V7Ref::of(self)?;
        if !view.contains_pq_shielded_bundles() {
            return None;
        }
        let signed = match view.sapling_withdrawal() {
            Some(withdrawal) => Some(&*withdrawal.signed),
            None => view.join_split().map(JoinSplit::signed),
        };
        let quote =
            signed.and_then(|signed| signed.tx.pq_shielded()?.fee_inputs()?.logical_actions());
        Some(quote.unwrap_or(u32::MAX))
    }
}

impl<'a> CheckedPqShielded<'a> {
    /// The checked transaction shape and its pool data.
    pub fn operation(&self) -> PqShieldedOperation<'a> {
        self.operation
    }

    pub(super) fn signed(&self) -> &'a SignedPqShieldedTransaction {
        match self.operation {
            PqShieldedOperation::SaplingWithdrawal(w) => &w.signed,
            PqShieldedOperation::KeySwitch { ironwood, .. }
            | PqShieldedOperation::Payment(ironwood) => ironwood.signed(),
        }
    }

    /// Prepare the PQ scripts and proofs against the same coins from chain state.
    /// Supply each kind in input order. Legacy scripts still run independently.
    pub fn prepare_payment(
        &self,
        legacy: &[zcash_transparent::bundle::TxOut],
        pq: &[zcash_primitives::transaction::v7::PqTxOut],
    ) -> Option<zcash_primitives::transaction::v7::pq_shielded::PreparedPayment> {
        zcash_primitives::transaction::v7::pq_shielded::PreparedPayment::new(
            self.signed().tx.clone(),
            legacy,
            pq,
        )
    }

    /// The transaction ID and authorizing commitment of the original signed bytes.
    pub fn digests(&self) -> (Hash, AuthDigest) {
        self.signed().digests()
    }
}

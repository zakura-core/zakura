//! Common validates the combination of recovery bundles and binds their
//! proofs to the same V7 effects. State checks the roots and spent notes.
mod decode;
mod validation;
#[cfg(feature = "ironwood-joinsplit")]
mod verification_key;
pub(super) use decode::decode;
pub use validation::RecoveryError;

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
    signed: Arc<SignedRecoveryTransaction>,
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

/// The relay price of a Sapling withdrawal in ZIP 317 actions. Common charges
/// the other recovery transactions one action per 500 bytes, rounded up from
/// measured proofs. A withdrawal is about 69 kB and has no price in Common.
const SAPLING_WITHDRAWAL_ACTIONS: u32 = 140;

/// Even a one-byte proof can decode before verification. Allow for Common's
/// inline transaction and the Sapling index in addition to the wire buffers.
pub(in super::super) fn max_withdrawal_bytes(encoded_bytes: u64) -> u64 {
    encoded_bytes
        .saturating_add(crate::memory::inline_size_bytes::<SignedRecoveryTransaction>())
        .saturating_add(crate::memory::inline_size_bytes::<SaplingWithdrawal>())
        .saturating_add(crate::memory::inline_size_bytes::<
            crate::transparent::PqOutput,
        >())
}

impl AttributedMemorySize for SaplingWithdrawal {
    fn attributed_memory_size_bytes(&self) -> u64 {
        crate::memory::inline_size_bytes::<SignedRecoveryTransaction>()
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
pub(super) struct SignedRecoveryTransaction {
    tx: CommonTransaction,
    payload_bytes: u64,
}

impl PartialEq for SignedRecoveryTransaction {
    fn eq(&self, other: &Self) -> bool {
        // Common transaction equality alone compares only the effects.
        self.tx == other.tx && self.tx.auth_commitment() == other.tx.auth_commitment()
    }
}

impl Eq for SignedRecoveryTransaction {}

impl SignedRecoveryTransaction {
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
    signed: SignedRecoveryTransaction,
    anchor: [u8; 32],
    balance: Amount<NegativeAllowed>,
    spends: Vec<IronwoodSpend>,
    logical_actions: u32,
}

/// An input and the output at the same position within its JoinSplit, if any.
#[derive(Debug, Eq, PartialEq)]
struct IronwoodSpend {
    commitment: Option<pallas::Base>,
    nullifier: ironwood::Nullifier,
}

impl JoinSplit {
    /// Every spend, including those without a corresponding output.
    pub(crate) fn nullifiers(&self) -> impl ExactSizeIterator<Item = &ironwood::Nullifier> {
        self.0.spends.iter().map(|spend| &spend.nullifier)
    }

    /// Output commitments and the nullifiers that supply their rho, in tree order.
    pub(crate) fn outputs(&self) -> impl Iterator<Item = (&pallas::Base, &ironwood::Nullifier)> {
        self.0
            .spends
            .iter()
            .filter_map(|spend| spend.commitment.as_ref().map(|cm| (cm, &spend.nullifier)))
    }

    pub(super) fn balance(&self) -> Amount<NegativeAllowed> {
        self.0.balance
    }

    /// Root of the Ironwood recovery tree used by the JoinSplits.
    pub fn anchor(&self) -> [u8; 32] {
        self.0.anchor
    }

    fn signed(&self) -> &SignedRecoveryTransaction {
        &self.0.signed
    }
}

impl AttributedMemorySize for JoinSplit {
    fn attributed_memory_size_bytes(&self) -> u64 {
        crate::memory::inline_size_bytes::<IndexedPayment>()
            .saturating_add(self.signed().payload_bytes)
            .saturating_add(vec_capacity_bytes(&self.0.spends))
    }
}

/// A recovery transaction whose exposed fields agree with the signed bytes.
/// Proof verification and chain state checks are separate steps.
#[derive(Debug)]
pub struct Recovery<'a> {
    kind: RecoveryKind<'a>,
}

/// The pools involved in a checked recovery transaction.
#[derive(Clone, Copy, Debug)]
pub enum RecoveryKind<'a> {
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
    BonsaiPayment(&'a JoinSplit),
}

impl Transaction {
    /// Whether any pool selects recovery, including an incomplete withdrawal.
    pub fn contains_recovery_bundles(&self) -> bool {
        V7Ref::of(self).is_some_and(|view| view.contains_recovery_bundles())
    }

    /// Returns `Ok(None)` for ordinary transactions. An incomplete or modified
    /// recovery payment returns an error before its signed data can be used.
    pub fn checked_recovery(&self) -> Result<Option<Recovery<'_>>, RecoveryError> {
        let Some(view) = V7Ref::of(self) else {
            return Ok(None);
        };
        view.checked_recovery()
    }

    /// The relay price of a recovery transaction, which depends on its proofs
    /// instead of its inputs and outputs. Common prices JoinSplits and any
    /// accompanying key switch proofs.
    pub(crate) fn recovery_logical_actions(&self) -> Option<u32> {
        let view = V7Ref::of(self)?;
        if view.sapling_withdrawal().is_some() {
            return Some(SAPLING_WITHDRAWAL_ACTIONS);
        }
        Some(view.join_split()?.0.logical_actions)
    }
}

impl<'a> Recovery<'a> {
    /// The checked transaction shape and its pool data.
    pub fn kind(&self) -> RecoveryKind<'a> {
        self.kind
    }

    pub(super) fn signed(&self) -> &'a SignedRecoveryTransaction {
        match self.kind {
            RecoveryKind::SaplingWithdrawal(w) => &w.signed,
            RecoveryKind::KeySwitch { ironwood, .. } | RecoveryKind::BonsaiPayment(ironwood) => {
                ironwood.signed()
            }
        }
    }

    /// The transaction ID and authorizing commitment of the original signed bytes.
    pub fn digests(&self) -> (Hash, AuthDigest) {
        self.signed().digests()
    }
}

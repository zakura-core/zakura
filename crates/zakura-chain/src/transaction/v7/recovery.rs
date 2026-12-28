//! Common validates the combination of recovery bundles and binds their
//! proofs to the same V7 effects. State checks the roots and spent notes.
mod bonsai_joinsplit;
mod decode;
mod validation;
pub(super) use decode::decode;
pub use validation::RecoveryError;

use super::{AuthDigest, BundleKind, Hash, Transaction, V7Ref};
use crate::{
    amount::{Amount, NegativeAllowed},
    ironwood,
    memory::{vec_capacity_bytes, AttributedMemorySize},
    orchard, sapling,
};
use halo2::pasta::pallas;
use std::sync::Arc;
use zcash_primitives::transaction::Transaction as CommonTransaction;

/// The frozen tree and the spend identifiers from one closed pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoverySource<'a> {
    /// A withdrawal from Sapling.
    Sapling {
        /// Final Sapling tree root.
        anchor: [u8; 32],
        /// Every source spend, including padding.
        nullifiers: &'a [sapling::Nullifier],
    },
    /// A withdrawal from Orchard.
    Orchard {
        /// Final Orchard tree root.
        anchor: [u8; 32],
        /// Every source spend, including padding.
        nullifiers: &'a [orchard::Nullifier],
    },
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

    /// Whether this is a key switch, or a payment with a Bonsai signature.
    fn is_bonsai(&self) -> bool {
        self.tx.bonsai_joinsplits().is_some()
    }

    pub(super) fn bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        self.tx
            .write(&mut bytes)
            .expect("writing a checked transaction to a Vec cannot fail");
        bytes
    }
}

/// An Ironwood payment, or the Ironwood side of a withdrawal or key switch. Clones share
/// the original signed transaction and its immutable, wire-ordered index.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JoinSplit(Arc<IndexedPayment>);

#[derive(Debug, Eq, PartialEq)]
struct IndexedPayment {
    signed: SignedRecoveryTransaction,
    anchor: [u8; 32],
    balance: Amount<NegativeAllowed>,
    pairs: Vec<IronwoodPair>,
}

/// A spend identifier, and the commitment of the output that takes it as rho. A key switch has
/// more inputs than outputs, so some have none.
#[derive(Debug, Eq, PartialEq)]
pub(crate) struct IronwoodPair {
    pub(crate) commitment: Option<pallas::Base>,
    pub(crate) nullifier: ironwood::Nullifier,
}

impl JoinSplit {
    pub(crate) fn pairs(&self) -> impl ExactSizeIterator<Item = &IronwoodPair> {
        self.0.pairs.iter()
    }

    /// The variant that encodes it.
    pub(super) fn bundle(&self) -> BundleKind {
        if self.signed().is_bonsai() {
            BundleKind::BonsaiJoinSplit
        } else {
            BundleKind::IronwoodJoinSplit
        }
    }

    pub(super) fn balance(&self) -> Amount<NegativeAllowed> {
        self.0.balance
    }

    pub(super) fn anchor(&self) -> [u8; 32] {
        self.0.anchor
    }

    /// Common only decodes JoinSplits with a supported pair count.
    fn logical_actions(&self) -> u32 {
        if self.signed().is_bonsai() {
            return bonsai_joinsplit::logical_actions(&self.signed().tx)
                .expect("the decoder checks the relay cost");
        }
        zcash_primitives::transaction::v7::ironwood_joinsplit::logical_actions(self.pairs().len())
            .expect("the decoder checks the pair count")
    }

    fn signed(&self) -> &SignedRecoveryTransaction {
        &self.0.signed
    }
}

impl AttributedMemorySize for JoinSplit {
    fn attributed_memory_size_bytes(&self) -> u64 {
        crate::memory::inline_size_bytes::<IndexedPayment>()
            .saturating_add(self.signed().payload_bytes)
            .saturating_add(vec_capacity_bytes(&self.0.pairs))
    }
}

/// A structurally checked payment. Proof verification and chain state checks
/// are separate steps.
#[derive(Debug)]
pub struct Recovery<'a> {
    ironwood: &'a JoinSplit,
    source: Option<RecoverySource<'a>>,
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

    /// Fee accounting only needs the pair count and whether a second proof is present.
    pub(crate) fn recovery_logical_actions(&self) -> Option<u32> {
        let view = V7Ref::of(self)?;
        let ironwood = view.join_split()?;
        let actions = ironwood.logical_actions();
        // The cost of a key switch already has its Orchard proofs.
        let withdrawal = !ironwood.signed().is_bonsai()
            && (view.sapling_withdrawal().is_some() || view.orchard_withdrawal().is_some());
        Some(if withdrawal { actions * 2 } else { actions })
    }
}

impl Recovery<'_> {
    pub(super) fn signed(&self) -> &SignedRecoveryTransaction {
        self.ironwood.signed()
    }

    /// The transaction ID and authorizing commitment of this checked payment.
    pub fn digests(&self) -> (Hash, AuthDigest) {
        self.signed().digests()
    }

    /// The closed pool spent by this transfer, or none for an Ironwood payment.
    pub fn source(&self) -> Option<RecoverySource<'_>> {
        self.source
    }

    /// Ironwood spends in wire order, including padding.
    pub fn ironwood_nullifiers(&self) -> impl Iterator<Item = &ironwood::Nullifier> {
        self.ironwood.pairs().map(|pair| &pair.nullifier)
    }

    /// Root of the Ironwood input tree.
    pub fn anchor(&self) -> [u8; 32] {
        self.ironwood.anchor()
    }

    /// Number of Ironwood inputs, including padding.
    pub fn pairs(&self) -> usize {
        self.ironwood.pairs().len()
    }
    /// Check the payment and its proofs. The caller checks roots and spends.
    ///
    /// A local key construction failure must be retried, not attributed to the payment.
    pub fn verify(&self, network: &Network, height: Height) -> Result<bool, String> {
        use super::verification_key::VerificationKey;
        if !network.recovery_active(height) {
            return Ok(false);
        }
        let parsed = self.signed();
        let expiry = Height(parsed.tx.expiry_height().into());
        if expiry.0 != 0 && height > expiry {
            return Ok(false);
        }
        if parsed.is_bonsai() {
            return bonsai_joinsplit::verify(&parsed.tx);
        }
        static TWO: VerificationKey<SpendingKeyJoinSplitKey<2>> = VerificationKey::new();
        static FIVE: VerificationKey<SpendingKeyJoinSplitKey<5>> = VerificationKey::new();
        static SAP: VerificationKey<SaplingRecoveryKey> = VerificationKey::new();
        static ORC: VerificationKey<OrchardRecoveryKey> = VerificationKey::new();
        let keys = match (self.source(), self.pairs()) {
            (None, 5) => RecoveryVerifier::Five(FIVE.get(SpendingKeyJoinSplitKey::new)?),
            (source, 2) => {
                let iw = TWO.get(SpendingKeyJoinSplitKey::new)?;
                match source {
                    None => RecoveryVerifier::Two(iw),
                    Some(RecoverySource::Sapling { .. }) => RecoveryVerifier::Withdrawal(
                        Verifier::Sapling(SAP.get(SaplingRecoveryKey::compile)?),
                        iw,
                    ),
                    Some(RecoverySource::Orchard { .. }) => RecoveryVerifier::Withdrawal(
                        Verifier::Orchard(ORC.get(OrchardRecoveryKey::compile)?),
                        iw,
                    ),
                }
            }
            _ => return Ok(false),
        };
        Ok(parsed.tx.verify_recovery(keys))
    }
}

use crate::{block::Height, parameters::Network};
use ::orchard::circuit::{
    ironwood_joinsplit::SpendingKeyJoinSplitKey, OrchardRecoveryKey, SaplingRecoveryKey,
};
#[cfg(feature = "ironwood-joinsplit")]
pub(super) use decode::decode_envelope;
use zcash_primitives::transaction::v7::ironwood_joinsplit::{closed::Verifier, RecoveryVerifier};

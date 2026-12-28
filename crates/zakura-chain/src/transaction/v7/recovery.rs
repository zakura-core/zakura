//! Common validates the combination of variant 1 bundles and binds their
//! proofs to the same V7 effects. State checks the roots and spent notes.
mod decode;
pub(super) use decode::decode;

use super::{
    AuthDigest, Hash, LockTime, NetworkUpgrade, PoolBundle, Transaction, V7Ref, Withdrawal,
};
use crate::{
    amount::{Amount, NegativeAllowed},
    ironwood,
    memory::{vec_capacity_bytes, AttributedMemorySize},
    orchard, sapling,
    serialization::SerializationError::{self, Parse},
};
use halo2::pasta::pallas;
use std::sync::Arc;
use zcash_primitives::transaction::{
    v7::ironwood_joinsplit::{closed, RecoveryBundles},
    Transaction as CommonTransaction,
};

/// The frozen tree and both spend identifiers from one closed pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoverySource {
    /// A withdrawal from Sapling.
    Sapling {
        /// Final Sapling tree root.
        anchor: [u8; 32],
        /// Both source spends, including padding.
        nullifiers: [sapling::Nullifier; 2],
    },
    /// A withdrawal from Orchard.
    Orchard {
        /// Final Orchard tree root.
        anchor: [u8; 32],
        /// Both source spends, including padding.
        nullifiers: [orchard::Nullifier; 2],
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

    pub(super) fn bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        self.tx
            .write(&mut bytes)
            .expect("writing a checked transaction to a Vec cannot fail");
        bytes
    }
}

/// An Ironwood payment or the Ironwood side of a withdrawal. Clones share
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

/// One output commitment and the spend identifier that supplies its rho.
#[derive(Debug, Eq, PartialEq)]
pub(crate) struct IronwoodPair {
    pub(crate) commitment: pallas::Base,
    pub(crate) nullifier: ironwood::Nullifier,
}

impl JoinSplit {
    pub(crate) fn pairs(&self) -> impl ExactSizeIterator<Item = &IronwoodPair> {
        self.0.pairs.iter()
    }

    pub(super) fn balance(&self) -> Amount<NegativeAllowed> {
        self.0.balance
    }

    pub(super) fn anchor(&self) -> [u8; 32] {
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
            .saturating_add(vec_capacity_bytes(&self.0.pairs))
    }
}

impl<N: Copy + Into<[u8; 32]>> Withdrawal<N> {
    fn matches(&self, source: ::orchard::ClosedPoolStatement) -> bool {
        self.anchor == source.root
            && self.nullifiers.map(Into::into) == source.nullifiers
            && self.balance.zatoshis() == source.balance
    }
}

impl V7Ref<'_> {
    pub(crate) fn has_recovery(&self) -> bool {
        self.sapling_withdrawal().is_some()
            || self.orchard_withdrawal().is_some()
            || self.join_split().is_some()
    }

    /// A caller can change the outer V7 fields or swap whole pool bundles.
    /// Check them against the transaction that owns the proofs before use.
    pub(super) fn checked_recovery(
        &self,
    ) -> Result<&SignedRecoveryTransaction, SerializationError> {
        let iw = self
            .join_split()
            .ok_or(Parse("a withdrawal requires an Ironwood JoinSplit"))?;
        self.check_recovery_fields()?;
        let tx = &iw.signed().tx;
        let bundles = tx
            .recovery_bundles()
            .ok_or(Parse("missing recovery bundles"))?;
        if !self.withdrawal_matches(&bundles) || !self.signed_fields_match(iw, &bundles) {
            return Err(Parse(
                "V7 fields differ from the signed recovery transaction",
            ));
        }
        Ok(iw.signed())
    }

    fn check_recovery_fields(&self) -> Result<(), SerializationError> {
        let deltas = self.fields.value_deltas;
        if self.network_upgrade != NetworkUpgrade::Nu9
            || self.lock_time != LockTime::unlocked()
            || self.has_transparent_effects()
            || self.fields.coinbase.is_some()
            || self.fields.pq_sighash_variant != crate::transparent::PqSighashVariant::Individual
            || self.sapling.and_then(PoolBundle::standard).is_some()
            || self.orchard.and_then(PoolBundle::standard).is_some()
            || !deltas.transparent.is_zero()
            || !deltas.coinbase.is_zero()
            || !deltas.nsm.is_zero()
        {
            return Err(Parse("incompatible fields in a recovery transaction"));
        }
        Ok(())
    }

    fn withdrawal_matches(&self, bundles: &RecoveryBundles<'_>) -> bool {
        match (
            self.sapling_withdrawal(),
            self.orchard_withdrawal(),
            bundles.withdrawal(),
        ) {
            (None, None, None) => true,
            (Some(s), None, Some(w)) => w.bundle() == closed::SAPLING && s.matches(w.statement()),
            (None, Some(o), Some(w)) => w.bundle() == closed::ORCHARD && o.matches(w.statement()),
            _ => false,
        }
    }

    fn signed_fields_match(&self, iw: &JoinSplit, bundles: &RecoveryBundles<'_>) -> bool {
        let tx = &iw.signed().tx;
        u32::from(tx.expiry_height()) == self.expiry_height.0
            && tx.v7_fields().map(|f| i64::from(f.value_deltas.fee))
                == Some(self.fields.value_deltas.fee.zatoshis())
            && bundles.joinsplit().value_balance() == iw.balance().zatoshis()
    }

    pub(crate) fn check_recovery_rules(&self) -> Result<(), super::RuleCheckError> {
        self.checked_recovery().map(|_| ()).map_err(|error| {
            super::RuleCheckError::Unrepresentable(crate::Error::Conversion(error.to_string()))
        })
    }
}

/// A borrowed view of an Ironwood payment and its optional withdrawal.
pub struct Recovery<'a> {
    view: V7Ref<'a>,
    ironwood: &'a JoinSplit,
}

impl Transaction {
    /// Borrows a V7 JoinSplit and its optional withdrawal source.
    pub fn recovery(&self) -> Option<Recovery<'_>> {
        let view = V7Ref::of(self)?;
        Some(Recovery {
            ironwood: view.join_split()?,
            view,
        })
    }
}

impl Recovery<'_> {
    /// The closed pool spent by this transfer, or none for an Ironwood payment.
    pub fn source(&self) -> Option<RecoverySource> {
        if let Some(s) = self.view.sapling_withdrawal() {
            return Some(RecoverySource::Sapling {
                anchor: s.anchor,
                nullifiers: s.nullifiers,
            });
        }
        self.view
            .orchard_withdrawal()
            .map(|o| RecoverySource::Orchard {
                anchor: o.anchor,
                nullifiers: o.nullifiers,
            })
    }

    /// Ironwood spends in wire order, including padding.
    pub fn ironwood_nullifiers(&self) -> impl Iterator<Item = &ironwood::Nullifier> {
        self.ironwood.pairs().map(|pair| &pair.nullifier)
    }

    /// Conventional relay cost. A withdrawal proves a second two-input spend.
    pub(crate) fn logical_actions(&self) -> u32 {
        let actions =
            zcash_primitives::transaction::v7::ironwood_joinsplit::logical_actions(self.pairs())
                .expect("validated pair count");
        if self.source().is_some() {
            actions * 2
        } else {
            actions
        }
    }

    /// Root of the Ironwood input tree.
    pub fn anchor(&self) -> [u8; 32] {
        self.ironwood.anchor()
    }

    /// Number of charged pairs, including padding.
    pub fn pairs(&self) -> usize {
        self.ironwood.pairs().len()
    }
}

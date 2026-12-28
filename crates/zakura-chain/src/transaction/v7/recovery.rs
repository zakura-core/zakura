//! Common validates the combination of variant 1 bundles and binds their
//! proofs to the same V7 effects. State checks the roots and spent notes.
use super::{
    AuthDigest, Hash, JoinSplit, LockTime, NetworkUpgrade, PoolBundle, Transaction, V7Fields,
    V7Ref, ValueDeltas, Withdrawal,
};
use crate::{
    amount::{Amount, NegativeAllowed},
    block::Height,
    ironwood, orchard, sapling,
    serialization::SerializationError::{self, Parse},
};
use halo2::pasta::{group::ff::PrimeField, pallas};
use zcash_primitives::transaction::{
    v7::{
        ironwood_joinsplit::{closed, RecoveryBundles},
        Envelope,
    },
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
pub(super) struct SignedRecovery {
    tx: CommonTransaction,
    pub(super) heap_bytes: u64,
}

impl PartialEq for SignedRecovery {
    fn eq(&self, other: &Self) -> bool {
        // Common transaction equality alone compares only the effects.
        self.tx == other.tx && self.tx.auth_commitment() == other.tx.auth_commitment()
    }
}

impl Eq for SignedRecovery {}

impl SignedRecovery {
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

pub(super) fn decode(envelope: Envelope) -> Result<Transaction, SerializationError> {
    let heap_bytes = envelope
        .effect_bundles()
        .iter()
        .chain(envelope.auth_bundles())
        .fold(
            crate::memory::inline_size_bytes::<SignedRecovery>(),
            |size, b| size.saturating_add(crate::memory::vec_capacity_bytes(&b.data)),
        );
    let tx = CommonTransaction::from_v7_envelope_with_recovery(envelope)
        .map_err(|_| Parse("invalid recovery transaction"))?;
    let bundles = tx
        .recovery_bundles()
        .ok_or(Parse("missing recovery bundles"))?;
    let fee = i64::from(
        tx.v7_fields()
            .ok_or(Parse("missing V7 fields"))?
            .value_deltas
            .fee,
    );
    let expiry_height = Height(tx.expiry_height().into());
    let mut sapling = None;
    let mut orchard = None;
    if let Some(withdrawal) = bundles.withdrawal() {
        let source = withdrawal.statement();
        let balance = Amount::<NegativeAllowed>::try_from(source.balance)?;
        match withdrawal.bundle() {
            closed::SAPLING => {
                sapling = Some(PoolBundle::Recovery(Box::new(Withdrawal {
                    anchor: source.root,
                    nullifiers: source.nullifiers.map(sapling::Nullifier::from),
                    balance,
                })))
            }
            closed::ORCHARD => {
                let [first, second] = source.nullifiers;
                orchard = Some(PoolBundle::Recovery(Box::new(Withdrawal {
                    anchor: source.root,
                    nullifiers: [first.try_into()?, second.try_into()?],
                    balance,
                })));
            }
            _ => return Err(Parse("unknown recovery source pool")),
        }
    }
    let join = bundles.joinsplit();
    let pairs = join
        .pairs()
        .map(|pair| {
            let cm = pallas::Base::from_repr(pair.cmx)
                .into_option()
                .ok_or(Parse("invalid recovery commitment"))?;
            Ok((cm, ironwood::Nullifier::try_from(pair.nullifier)?))
        })
        .collect::<Result<_, SerializationError>>()?;
    let ironwood = JoinSplit {
        anchor: join.anchor(),
        balance: join.value_balance().try_into()?,
        signed: std::sync::Arc::new(SignedRecovery { tx, heap_bytes }),
        pairs,
    };
    Ok(Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu9,
        lock_time: LockTime::unlocked(),
        expiry_height,
        inputs: vec![],
        outputs: vec![],
        sapling_shielded_data: sapling,
        orchard_shielded_data: orchard,
        ironwood_shielded_data: Some(PoolBundle::Recovery(Box::new(ironwood))),
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas {
                fee: fee.try_into()?,
                ..Default::default()
            },
            ..Default::default()
        }),
    })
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
    pub(super) fn checked_recovery(&self) -> Result<&SignedRecovery, SerializationError> {
        let iw = self
            .join_split()
            .ok_or(Parse("a withdrawal requires an Ironwood JoinSplit"))?;
        self.check_recovery_fields()?;
        let tx = &iw.signed.tx;
        let bundles = tx
            .recovery_bundles()
            .ok_or(Parse("missing recovery bundles"))?;
        if !self.withdrawal_matches(&bundles) || !self.signed_fields_match(iw, &bundles) {
            return Err(Parse(
                "V7 fields differ from the signed recovery transaction",
            ));
        }
        Ok(&iw.signed)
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
        let tx = &iw.signed.tx;
        u32::from(tx.expiry_height()) == self.expiry_height.0
            && tx.v7_fields().map(|f| i64::from(f.value_deltas.fee))
                == Some(self.fields.value_deltas.fee.zatoshis())
            && bundles.joinsplit().value_balance() == iw.balance.zatoshis()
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
        self.ironwood.pairs().map(|(_, nf)| nf)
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
        self.ironwood.anchor
    }

    /// Number of charged pairs, including padding.
    pub fn pairs(&self) -> usize {
        self.ironwood.pairs.len()
    }
}

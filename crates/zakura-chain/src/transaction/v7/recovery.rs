//! Common validates the combination of recovery bundles and binds their
//! proofs to the same V7 effects. State checks the roots and spent notes.
use super::{
    bonsai_joinsplit, AuthDigest, BundleKind, Hash, JoinSplit, LockTime, NetworkUpgrade,
    PoolBundle, Transaction, V7Fields, V7Ref, ValueDeltas, Withdrawal,
};
use crate::{
    amount::{Amount, NegativeAllowed},
    block::Height,
    ironwood, orchard,
    parameters::Network,
    sapling,
    serialization::SerializationError::{self, Parse},
};
use ::orchard::circuit::{
    ironwood_joinsplit::SpendingKeyJoinSplitKey, OrchardRecoveryKey, SaplingRecoveryKey,
};
use halo2::pasta::{group::ff::PrimeField, pallas};
use std::sync::OnceLock;
use zcash_primitives::transaction::v7::{
    bonsai_joinsplit::{Transaction as Bonsai, BONSAI_JOINSPLIT},
    ironwood_joinsplit::{
        closed::{self, Transfer, Verifier},
        logical_actions, Transaction as Payment,
    },
    BundleData, BundleId, BundleType, BundleVariant, Envelope, Header, ValuePoolDelta,
};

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

/// A temporary Common transaction. Neither the signed bytes nor the digests
/// are stored alongside mutable V7 fields.
pub(super) enum Parsed {
    Payment(Payment),
    Transfer(Transfer),
    /// A key switch or a payment with a Bonsai signature, and the envelope it was read from.
    Bonsai(Box<Bonsai>, Envelope),
}

impl Parsed {
    fn parse(envelope: Envelope) -> Result<Self, SerializationError> {
        match envelope.effect_bundles() {
            [.., last] if last.bundle == BONSAI_JOINSPLIT => Bonsai::parse(&envelope)
                .map(|tx| Self::Bonsai(Box::new(tx), envelope))
                .map_err(|_| Parse("invalid key switch or Bonsai payment")),
            [_] => Payment::parse(envelope)
                .map(Self::Payment)
                .map_err(|_| Parse("invalid Ironwood payment")),
            _ => Transfer::parse(envelope)
                .map(Self::Transfer)
                .map_err(|_| Parse("invalid closed pool transfer")),
        }
    }

    fn envelope(&self) -> &Envelope {
        match self {
            Self::Payment(tx) => tx.envelope(),
            Self::Transfer(tx) => tx.envelope(),
            Self::Bonsai(_, envelope) => envelope,
        }
    }

    pub(super) fn digests(&self) -> (Hash, AuthDigest) {
        let (id, auth) = match self {
            Self::Payment(tx) => (tx.txid(), tx.auth_digest()),
            Self::Transfer(tx) => (tx.txid(), tx.auth_digest()),
            Self::Bonsai(tx, _) => (tx.effects().txid(), tx.auth_digest()),
        };
        (Hash(*id.as_ref()), AuthDigest(auth))
    }

    pub(super) fn bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        self.envelope()
            .write(&mut bytes)
            .expect("writing a checked envelope to a Vec cannot fail");
        bytes
    }
}

/// The identifier of `kind` in Common.
fn bundle_id(kind: BundleKind) -> BundleId {
    let (pool, variant) = kind.id();
    BundleId::new(BundleType::new(pool), BundleVariant::new(variant))
}

/// Reads the bundles of a recovery transaction, after Common has checked how they combine.
pub(super) fn decode(envelope: Envelope) -> Result<Transaction, SerializationError> {
    let parsed = Parsed::parse(envelope)?;
    let envelope = parsed.envelope();
    let amount = |pool| Amount::<NegativeAllowed>::try_from(envelope.value_pool_delta(pool));
    let mut sapling = None;
    let mut orchard = None;
    // Each input nullifier, and the commitment of the output at its position.
    type Pairs = Vec<([u8; 32], Option<[u8; 32]>)>;
    let (kind, anchor, logical_actions, pairs): (_, _, _, Pairs) = match &parsed {
        Parsed::Payment(tx) => (
            BundleKind::IronwoodJoinSplit,
            tx.anchor(),
            logical_actions(tx.pairs().len()),
            tx.pairs().map(|p| (p.nullifier, Some(p.cmx))).collect(),
        ),
        Parsed::Transfer(tx) => {
            let source = tx.source();
            match tx.pool() {
                closed::SAPLING => {
                    sapling = Some(PoolBundle::Recovery(Box::new(Withdrawal::new(
                        BundleKind::SaplingRecovery,
                        envelope,
                        source.root,
                        source.nullifiers.map(sapling::Nullifier::from).to_vec(),
                        amount(BundleType::SAPLING)?,
                    ))))
                }
                closed::ORCHARD => {
                    let [first, second] = source.nullifiers;
                    orchard = Some(PoolBundle::Recovery(Box::new(Withdrawal::new(
                        BundleKind::OrchardRecovery,
                        envelope,
                        source.root,
                        vec![first.try_into()?, second.try_into()?],
                        amount(BundleType::ORCHARD)?,
                    ))));
                }
                _ => return Err(Parse("unknown recovery source pool")),
            }
            (
                BundleKind::IronwoodJoinSplit,
                tx.anchor(),
                // A withdrawal proves a second two-input spend.
                logical_actions(tx.pairs().len()).map(|actions| actions * 2),
                tx.pairs().map(|p| (p.nullifier, Some(p.cmx))).collect(),
            )
        }
        Parsed::Bonsai(tx, _) => {
            if let Some((anchor, nullifiers)) = bonsai_joinsplit::orchard_spends(tx)? {
                orchard = Some(PoolBundle::Recovery(Box::new(Withdrawal::new(
                    BundleKind::OrchardKeySwitch,
                    envelope,
                    anchor,
                    nullifiers,
                    amount(BundleType::ORCHARD)?,
                ))));
            }
            (
                BundleKind::BonsaiJoinSplit,
                tx.authorization().anchor,
                bonsai_joinsplit::logical_actions(tx),
                bonsai_joinsplit::pairs(tx).collect(),
            )
        }
    };
    let pairs = pairs
        .into_iter()
        .map(|(nullifier, cmx)| {
            let cm = cmx
                .map(|cmx| {
                    pallas::Base::from_repr(cmx)
                        .into_option()
                        .ok_or(Parse("invalid recovery commitment"))
                })
                .transpose()?;
            Ok((cm, ironwood::Nullifier::try_from(nullifier)?))
        })
        .collect::<Result<_, SerializationError>>()?;
    let ironwood = JoinSplit {
        kind,
        anchor,
        effects: envelope
            .effect_bundles()
            .last()
            .ok_or(Parse("missing Ironwood effects"))?
            .data
            .clone(),
        proof: envelope
            .auth_bundles()
            .last()
            .ok_or(Parse("missing Ironwood proof"))?
            .data
            .clone(),
        balance: amount(BundleType::IRONWOOD)?,
        logical_actions: logical_actions.ok_or(Parse("invalid pair count"))?,
        pairs,
    };
    Ok(Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu9,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(envelope.header().expiry_height),
        inputs: vec![],
        outputs: vec![],
        sapling_shielded_data: sapling,
        orchard_shielded_data: orchard,
        ironwood_shielded_data: Some(PoolBundle::Recovery(Box::new(ironwood))),
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas {
                fee: amount(BundleType::FEE)?,
                ..Default::default()
            },
            ..Default::default()
        }),
    })
}

impl<N> Withdrawal<N> {
    /// The withdrawal of `envelope`, whose closed pool comes before Ironwood in both maps.
    fn new(
        kind: BundleKind,
        envelope: &Envelope,
        anchor: [u8; 32],
        nullifiers: Vec<N>,
        balance: Amount<NegativeAllowed>,
    ) -> Self {
        Self {
            kind,
            anchor,
            nullifiers,
            balance,
            effects: envelope.effect_bundles()[0].data.clone(),
            proof: envelope.auth_bundles()[0].data.clone(),
        }
    }

    fn payloads(&self) -> (BundleData, BundleData) {
        let bundle = bundle_id(self.kind);
        (
            BundleData {
                bundle,
                data: self.effects.clone(),
            },
            BundleData {
                bundle,
                data: self.proof.clone(),
            },
        )
    }
}

impl V7Ref<'_> {
    pub(crate) fn has_recovery(&self) -> bool {
        self.sapling_withdrawal.is_some()
            || self.orchard_withdrawal.is_some()
            || self.join_split.is_some()
    }

    /// Apply the same parser as the wire path to locally assembled transactions.
    /// Never drop an ordinary field when constructing the signed envelope.
    pub(super) fn checked_recovery(&self) -> Result<Parsed, SerializationError> {
        let iw = self
            .join_split
            .ok_or(Parse("a withdrawal requires an Ironwood JoinSplit"))?;
        let deltas = self.fields.value_deltas;
        if self.network_upgrade != NetworkUpgrade::Nu9
            || self.lock_time != LockTime::unlocked()
            || self.has_transparent_effects()
            || self.fields.coinbase.is_some()
            || self.fields.pq_sighash_variant != crate::transparent::PqSighashVariant::Individual
            || self.sapling.is_some()
            || self.orchard.is_some()
            || !deltas.transparent.is_zero()
            || !deltas.coinbase.is_zero()
            || !deltas.nsm.is_zero()
        {
            return Err(Parse("incompatible fields in a recovery transaction"));
        }
        let mut effects = Vec::new();
        let mut auths = Vec::new();
        let source = match (self.sapling_withdrawal, self.orchard_withdrawal) {
            (None, None) => None,
            (Some(s), None) => Some(s.payloads()),
            (None, Some(o)) => Some(o.payloads()),
            (Some(_), Some(_)) => return Err(Parse("a withdrawal has only one source")),
        };
        if let Some((effect, auth)) = source {
            effects.push(effect);
            auths.push(auth);
        }
        effects.push(BundleData {
            bundle: bundle_id(iw.kind),
            data: iw.effects.clone(),
        });
        auths.push(BundleData {
            bundle: bundle_id(iw.kind),
            data: iw.proof.clone(),
        });
        let deltas = self
            .value_pool_deltas()
            .into_iter()
            .map(|(kind, amount)| ValuePoolDelta {
                bundle: bundle_id(kind),
                value: std::num::NonZeroI64::new(amount.zatoshis())
                    .expect("zero deltas are omitted"),
            })
            .collect();
        let header = Header {
            consensus_branch_id: u32::from(
                NetworkUpgrade::Nu9
                    .branch_id()
                    .expect("NU9 has a branch ID"),
            ),
            expiry_height: self.expiry_height.0,
        };
        Parsed::parse(
            Envelope::new(header, deltas, effects, auths)
                .map_err(|_| Parse("invalid recovery envelope"))?,
        )
    }

    pub(crate) fn check_recovery_rules(&self) -> Result<(), super::RuleCheckError> {
        self.checked_recovery().map(|_| ()).map_err(|error| {
            super::RuleCheckError::Unrepresentable(crate::Error::Conversion(error.to_string()))
        })
    }
}

/// A borrowed view for checking proofs and serving the signed bytes to an indexer.
/// The byte cache lasts only for the immutable borrow.
pub struct Recovery<'a> {
    view: V7Ref<'a>,
    ironwood: &'a JoinSplit,
    bytes: OnceLock<Vec<u8>>,
}

impl Transaction {
    /// Borrows a V7 JoinSplit and its optional withdrawal source.
    pub fn recovery(&self) -> Option<Recovery<'_>> {
        let view = V7Ref::of(self)?;
        Some(Recovery {
            ironwood: view.join_split?,
            view,
            bytes: OnceLock::new(),
        })
    }
}

impl Recovery<'_> {
    /// The serialized payment, including its encrypted outputs.
    pub fn as_bytes(&self) -> &[u8] {
        self.bytes.get_or_init(|| {
            self.view
                .checked_recovery()
                .expect("decoded recovery bundles are compatible")
                .bytes()
        })
    }

    /// The closed pool spent by this transfer, or none for an Ironwood payment.
    pub fn source(&self) -> Option<RecoverySource<'_>> {
        if let Some(s) = self.view.sapling_withdrawal {
            return Some(RecoverySource::Sapling {
                anchor: s.anchor,
                nullifiers: &s.nullifiers,
            });
        }
        self.view
            .orchard_withdrawal
            .map(|o| RecoverySource::Orchard {
                anchor: o.anchor,
                nullifiers: &o.nullifiers,
            })
    }

    /// Ironwood spends in wire order, including padding.
    pub fn ironwood_nullifiers(&self) -> impl Iterator<Item = &ironwood::Nullifier> {
        self.ironwood.nullifiers()
    }

    /// Conventional relay cost, which covers every proof.
    pub(crate) fn logical_actions(&self) -> u32 {
        self.ironwood.logical_actions
    }

    /// Root of the Ironwood input tree.
    pub fn anchor(&self) -> [u8; 32] {
        self.ironwood.anchor
    }

    /// Number of Ironwood inputs, including padding.
    pub fn pairs(&self) -> usize {
        self.ironwood.pairs.len()
    }
    /// Verify the transaction context and all proofs. The caller separately checks chain state.
    pub fn verify(&self, network: &Network, height: Height) -> bool {
        if !network.recovery_active(height) {
            return false;
        }
        // Debug builds of the closed-pool circuits require more stack than
        // the default Rayon worker provides during key synthesis.
        #[cfg(debug_assertions)]
        {
            static WORKERS: OnceLock<rayon::ThreadPool> = OnceLock::new();
            let pool = WORKERS.get_or_init(|| {
                rayon::ThreadPoolBuilder::new()
                    .num_threads(2)
                    .stack_size(16 * 1024 * 1024)
                    .build()
                    .expect("create recovery verifier workers")
            });
            pool.install(|| self.verify_proofs(height))
        }
        #[cfg(not(debug_assertions))]
        self.verify_proofs(height)
    }
    fn verify_proofs(&self, height: Height) -> bool {
        let Ok(parsed) = self.view.checked_recovery() else {
            return false;
        };
        if self.view.expiry_height.0 != 0 && height > self.view.expiry_height {
            return false;
        }
        static TWO: OnceLock<Result<SpendingKeyJoinSplitKey<2>, String>> = OnceLock::new();
        static FIVE: OnceLock<Result<SpendingKeyJoinSplitKey<5>, String>> = OnceLock::new();
        static SAP: OnceLock<Result<SaplingRecoveryKey, String>> = OnceLock::new();
        static ORC: OnceLock<Result<OrchardRecoveryKey, String>> = OnceLock::new();
        let tx = match parsed {
            Parsed::Bonsai(tx, _) => return bonsai_joinsplit::verify(&tx),
            Parsed::Transfer(tx) => tx,
            Parsed::Payment(tx) => {
                return match self.pairs() {
                    2 => TWO
                        .get_or_init(SpendingKeyJoinSplitKey::new)
                        .as_ref()
                        .is_ok_and(|k| tx.verify(k)),
                    5 => FIVE
                        .get_or_init(SpendingKeyJoinSplitKey::new)
                        .as_ref()
                        .is_ok_and(|k| tx.verify(k)),
                    _ => false,
                };
            }
        };
        let Ok(iw) = TWO.get_or_init(SpendingKeyJoinSplitKey::new) else {
            return false;
        };
        match tx.pool() {
            closed::SAPLING => SAP
                .get_or_init(SaplingRecoveryKey::compile)
                .as_ref()
                .is_ok_and(|k| tx.verify(Verifier::Sapling(k), iw)),
            closed::ORCHARD => ORC
                .get_or_init(OrchardRecoveryKey::compile)
                .as_ref()
                .is_ok_and(|k| tx.verify(Verifier::Orchard(k), iw)),
            _ => false,
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        recovery_tree::{Ironwood, RecoveryPool},
        serialization::ZcashDeserialize,
        transaction::zip317,
    };

    #[test]
    fn a_recovery_envelope_cannot_be_retagged_as_nu8() {
        use crate::parameters::NetworkUpgrade;

        let mut bytes = include_bytes!("tests/ironwood-joinsplit-2x2.bin").to_vec();
        let mut tx = Transaction::zcash_deserialize(bytes.as_slice()).unwrap();
        assert!(tx.update_network_upgrade(NetworkUpgrade::Nu8).is_err());
        assert_eq!(tx.network_upgrade(), Some(NetworkUpgrade::Nu9));
        let nu8 = u32::from(NetworkUpgrade::Nu8.branch_id().unwrap());
        bytes[8..12].copy_from_slice(&nu8.to_le_bytes());
        assert!(matches!(
            Transaction::zcash_deserialize(bytes.as_slice()),
            Err(Parse("recovery requires NU9"))
        ));
    }

    #[test]
    fn payments_and_transfers_preserve_wire_pairs_and_charge_for_each_proof() {
        for (bytes, pool, actions, fee) in [
            (
                include_bytes!("tests/ironwood-joinsplit-2x2.bin").as_slice(),
                None,
                160,
                64_000u64,
            ),
            (
                include_bytes!("tests/ironwood-joinsplit-5x5.bin").as_slice(),
                None,
                200,
                80_000,
            ),
            (
                include_bytes!("tests/sapling-recovery.bin").as_slice(),
                Some(closed::SAPLING),
                320,
                128_000,
            ),
            (
                include_bytes!("tests/orchard-recovery.bin").as_slice(),
                Some(closed::ORCHARD),
                320,
                128_000,
            ),
        ] {
            let tx = Transaction::zcash_deserialize(bytes).unwrap();
            assert!(matches!(tx, Transaction::V7 { .. }));
            assert!(tx.v7_fields().is_some());
            assert_eq!(tx.version(), 7);
            assert_eq!(
                tx.network_upgrade(),
                Some(crate::parameters::NetworkUpgrade::Nu9)
            );
            assert_eq!(tx.txid_and_auth_digest(), (tx.hash(), tx.auth_digest()));

            assert_eq!(
                crate::serialization::ZcashSerialize::zcash_serialize_to_vec(&tx).unwrap(),
                bytes
            );
            assert_eq!(i64::from(tx.v7_fee_delta().unwrap()), -(fee as i64));
            let recovery = tx.recovery().unwrap();
            assert_eq!(zip317::conventional_actions(&tx), actions);
            assert_eq!(u64::from(zip317::conventional_fee(&tx)), fee);

            let envelope = Envelope::read(bytes).unwrap();
            assert_eq!(
                tx.expiry_height(),
                Some(Height(envelope.header().expiry_height))
            );
            assert_eq!(recovery.as_bytes(), bytes);
            for (pool, actual) in [
                (
                    BundleType::SAPLING,
                    tx.sapling_value_balance().sapling_amount(),
                ),
                (
                    BundleType::ORCHARD,
                    tx.orchard_value_balance().orchard_amount(),
                ),
                (
                    BundleType::IRONWOOD,
                    tx.ironwood_value_balance().ironwood_amount(),
                ),
            ] {
                assert_eq!(actual.zatoshis(), envelope.value_pool_delta(pool));
            }
            let pairs = if let Some(pool) = pool {
                let transfer = Transfer::parse(envelope).unwrap();
                assert_eq!(tx.hash().0, *transfer.txid().as_ref());
                assert_eq!(tx.auth_digest().unwrap().0, transfer.auth_digest());
                let source = transfer.source();
                match recovery.source().unwrap() {
                    RecoverySource::Sapling { anchor, nullifiers } => {
                        assert_eq!(pool, closed::SAPLING);
                        assert_eq!(anchor, source.root);
                        assert!((nullifiers.iter().copied())
                            .map(<[u8; 32]>::from)
                            .eq(source.nullifiers));
                        assert!(tx.orchard_nullifiers().next().is_none());
                    }
                    RecoverySource::Orchard { anchor, nullifiers } => {
                        assert_eq!(pool, closed::ORCHARD);
                        assert_eq!(anchor, source.root);
                        assert!((nullifiers.iter().copied())
                            .map(<[u8; 32]>::from)
                            .eq(source.nullifiers));
                        assert!(tx.sapling_nullifiers().next().is_none());
                    }
                }
                transfer.pairs().collect::<Vec<_>>()
            } else {
                assert!(recovery.source().is_none());
                let payment = Payment::parse(envelope).unwrap();
                assert_eq!(tx.hash().0, *payment.txid().as_ref());
                assert_eq!(tx.auth_digest().unwrap().0, payment.auth_digest());
                payment.pairs().collect()
            };
            assert!(Ironwood::leaves(&tx).eq(pairs
                .iter()
                .map(|p| Ironwood::leaf_bytes(&p.cmx, &p.nullifier))));
            assert!(tx
                .ironwood_note_commitments()
                .map(|cm| cm.to_repr())
                .eq(pairs.iter().map(|p| p.cmx)));
            assert!(tx
                .ironwood_nullifiers()
                .copied()
                .map(<[u8; 32]>::from)
                .eq(pairs.iter().map(|p| p.nullifier)));
        }
    }
}

//! Parsed effects of a recovery payment. Only the Regtest verifier can authorize one.
use super::{bonsai_joinsplit, AuthDigest, Hash, Transaction, ValueDeltas};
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
    ironwood_joinsplit::{
        closed::{self, Transfer, Verifier},
        logical_actions, Transaction as Payment,
    },
    BundleType, Envelope,
};

/// The frozen tree and the spend identifiers from one closed pool.
#[derive(Debug, Clone, PartialEq, Eq)]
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
        /// Every source spend, including padding. A key switch has ten for each of its proofs.
        nullifiers: Vec<orchard::Nullifier>,
    },
}

/// An input of an Ironwood JoinSplit, and the output in the same place, whose `rho` is the
/// nullifier. A key switch has more inputs than outputs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct IronwoodPair {
    pub(super) nullifier: ironwood::Nullifier,
    pub(super) commitment: Option<pallas::Base>,
}

/// Data extracted only from a structurally checked Common envelope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Recovery {
    pub(super) bytes: Vec<u8>,
    pub(crate) id: Hash,
    pub(crate) auth: AuthDigest,
    pub(crate) expiry_height: Height,
    pub(crate) fee: Amount<NegativeAllowed>,
    pub(super) ironwood: Vec<IronwoodPair>,
    pub(crate) balances: [Amount<NegativeAllowed>; 3],
    pub(super) source: Option<RecoverySource>,
    pub(super) anchor: [u8; 32],
    pub(super) logical_actions: u32,
}
impl Recovery {
    pub(super) fn decode(envelope: Envelope) -> Result<Transaction, SerializationError> {
        let mut bytes = vec![];
        envelope
            .write(&mut bytes)
            .map_err(|_| Parse("invalid recovery encoding"))?;
        let amount = |pool| Amount::<NegativeAllowed>::try_from(envelope.value_pool_delta(pool));
        let balances = [
            amount(BundleType::SAPLING)?,
            amount(BundleType::ORCHARD)?,
            amount(BundleType::IRONWOOD)?,
        ];
        let fee = amount(BundleType::FEE)?;
        let recovery = if bonsai_joinsplit::is_in(&envelope) {
            bonsai_joinsplit::decode(&envelope, bytes, balances, fee)?
        } else {
            Self::decode_spending_key(envelope, bytes, balances, fee)?
        };
        Ok(Transaction::V7Recovery(Box::new(recovery)))
    }
    /// Checks the structure of a transaction that a spending key authorizes.
    fn decode_spending_key(
        envelope: Envelope,
        bytes: Vec<u8>,
        balances: [Amount<NegativeAllowed>; 3],
        fee: Amount<NegativeAllowed>,
    ) -> Result<Self, SerializationError> {
        let expiry_height = Height(envelope.header().expiry_height);
        let (id, auth, anchor, source, pairs) = if envelope.effect_bundles().len() == 1 {
            let tx = Payment::parse(envelope).map_err(|_| Parse("invalid Ironwood payment"))?;
            (
                tx.txid(),
                tx.auth_digest(),
                tx.anchor(),
                None,
                tx.pairs().collect::<Vec<_>>(),
            )
        } else {
            let tx =
                Transfer::parse(envelope).map_err(|_| Parse("invalid closed pool transfer"))?;
            let source = tx.source();
            let anchor = source.root;
            let source = match tx.pool() {
                closed::SAPLING => RecoverySource::Sapling {
                    anchor,
                    nullifiers: source.nullifiers.map(sapling::Nullifier::from),
                },
                closed::ORCHARD => {
                    let [first, second] = source.nullifiers;
                    RecoverySource::Orchard {
                        anchor,
                        nullifiers: vec![first.try_into()?, second.try_into()?],
                    }
                }
                _ => return Err(Parse("unknown recovery source pool")),
            };
            (
                tx.txid(),
                tx.auth_digest(),
                tx.anchor(),
                Some(source),
                tx.pairs().collect::<Vec<_>>(),
            )
        };
        let mut ironwood = Vec::with_capacity(pairs.len());
        for pair in pairs {
            ironwood.push(IronwoodPair {
                nullifier: ironwood::Nullifier::try_from(pair.nullifier)?,
                commitment: Some(
                    pallas::Base::from_repr(pair.cmx)
                        .into_option()
                        .ok_or(Parse("invalid recovery commitment"))?,
                ),
            });
        }
        let actions = logical_actions(ironwood.len()).ok_or(Parse("invalid pair count"))?;
        Ok(Self {
            bytes,
            expiry_height,
            fee,
            id: Hash(*id.as_ref()),
            auth: AuthDigest(auth),
            anchor,
            // A closed-pool transfer proves a second two-input spend.
            logical_actions: if source.is_some() {
                actions * 2
            } else {
                actions
            },
            source,
            ironwood,
            balances,
        })
    }

    pub(crate) fn value_pool_deltas(&self) -> Vec<(super::BundleKind, Amount<NegativeAllowed>)> {
        let [sapling, orchard, ironwood] = self.balances;
        super::deltas::PoolDeltas {
            unbundled: ValueDeltas {
                fee: self.fee,
                ..Default::default()
            },
            sapling,
            orchard,
            ironwood,
        }
        .nonzero(super::IronwoodVariant::Base)
    }

    pub(crate) fn memory_size(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.bytes.capacity()
            + self.ironwood.capacity() * std::mem::size_of::<IronwoodPair>()
            + std::mem::size_of_val(self.orchard_nullifiers())
    }
    /// The serialized recovery transaction, including its encrypted Ironwood outputs.
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// The closed pool spent by this transfer, or none for an Ironwood payment.
    pub fn source(&self) -> Option<&RecoverySource> {
        self.source.as_ref()
    }

    /// Sapling spends in wire order, empty for other payment types.
    pub fn sapling_nullifiers(&self) -> &[sapling::Nullifier] {
        match self.source() {
            Some(RecoverySource::Sapling { nullifiers, .. }) => nullifiers,
            _ => &[],
        }
    }

    /// Orchard spends in wire order, empty for other payment types.
    pub fn orchard_nullifiers(&self) -> &[orchard::Nullifier] {
        match self.source() {
            Some(RecoverySource::Orchard { nullifiers, .. }) => nullifiers,
            _ => &[],
        }
    }

    /// Ironwood spends in wire order, including padding.
    pub fn ironwood_nullifiers(&self) -> impl Iterator<Item = &ironwood::Nullifier> {
        self.ironwood.iter().map(|pair| &pair.nullifier)
    }

    /// Each new Ironwood note and its `rho`, in wire order.
    pub(crate) fn ironwood_pairs(
        &self,
    ) -> impl Iterator<Item = (&pallas::Base, &ironwood::Nullifier)> {
        self.ironwood
            .iter()
            .filter_map(|pair| Some((pair.commitment.as_ref()?, &pair.nullifier)))
    }

    /// Conventional relay cost, which covers every proof.
    pub(crate) fn logical_actions(&self) -> u32 {
        self.logical_actions
    }

    /// Root of the Ironwood input tree.
    pub fn anchor(&self) -> [u8; 32] {
        self.anchor
    }
    /// Number of charged pairs, including padding.
    pub fn pairs(&self) -> usize {
        self.ironwood.len()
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
        let Ok(e) = Envelope::read(self.bytes.as_slice()) else {
            return false;
        };
        if e.header().expiry_height != 0 && height.0 > e.header().expiry_height {
            return false;
        }
        if bonsai_joinsplit::is_in(&e) {
            return bonsai_joinsplit::verify(&e);
        }
        static TWO: OnceLock<Result<SpendingKeyJoinSplitKey<2>, String>> = OnceLock::new();
        static FIVE: OnceLock<Result<SpendingKeyJoinSplitKey<5>, String>> = OnceLock::new();
        static SAP: OnceLock<Result<SaplingRecoveryKey, String>> = OnceLock::new();
        static ORC: OnceLock<Result<OrchardRecoveryKey, String>> = OnceLock::new();
        if self.source.is_none() {
            let Ok(tx) = Payment::parse(e) else {
                return false;
            };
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
        let Ok(tx) = Transfer::parse(e) else {
            return false;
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

#[cfg(any(test, feature = "proptest-impl"))]
impl serde::Serialize for Recovery {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(self.as_bytes())
    }
}

impl Transaction {
    /// The recovery envelope if this is an experimental v7 payment.
    pub fn recovery(&self) -> Option<&Recovery> {
        match self {
            Self::V7Recovery(recovery) => Some(recovery),
            _ => None,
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
            assert!(matches!(tx, Transaction::V7Recovery(_)));
            assert!(tx.v7_fields().is_none());
            assert_eq!(tx.version(), 7);
            assert_eq!(
                tx.network_upgrade(),
                Some(crate::parameters::NetworkUpgrade::Nu9)
            );
            assert_eq!(tx.txid_and_auth_digest(), (tx.hash(), tx.auth_digest()));
            assert_eq!(tx.auth_digest(), Some(tx.recovery().unwrap().auth));
            assert_eq!(
                crate::serialization::ZcashSerialize::zcash_serialize_to_vec(&tx).unwrap(),
                bytes
            );
            assert_eq!(i64::from(tx.v7_fee_delta().unwrap()), -(fee as i64));
            let recovery = tx.recovery().unwrap();
            assert_eq!(zip317::conventional_actions(&tx), actions);
            assert_eq!(u64::from(zip317::conventional_fee(&tx)), fee);

            let envelope = Envelope::read(bytes).unwrap();
            let pairs = if let Some(pool) = pool {
                let transfer = Transfer::parse(envelope).unwrap();
                let source = transfer.source();
                match recovery.source().unwrap() {
                    RecoverySource::Sapling { anchor, nullifiers } => {
                        assert_eq!(pool, closed::SAPLING);
                        assert_eq!(*anchor, source.root);
                        assert_eq!(nullifiers.map(<[u8; 32]>::from), source.nullifiers);
                        assert!(tx.orchard_nullifiers().next().is_none());
                    }
                    RecoverySource::Orchard { anchor, nullifiers } => {
                        assert_eq!(pool, closed::ORCHARD);
                        assert_eq!(*anchor, source.root);
                        assert!(nullifiers
                            .iter()
                            .copied()
                            .map(<[u8; 32]>::from)
                            .eq(source.nullifiers));
                        assert!(tx.sapling_nullifiers().next().is_none());
                    }
                }
                transfer.pairs().collect::<Vec<_>>()
            } else {
                assert!(recovery.source().is_none());
                Payment::parse(envelope).unwrap().pairs().collect()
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

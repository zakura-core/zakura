//! Common validates the combination of recovery bundles and binds their
//! proofs to the same V7 effects. State checks the roots and spent notes.
use super::{
    bonsai_joinsplit, bundles::Pair, AuthDigest, Hash, JoinSplit, LockTime, NetworkUpgrade,
    OrchardBundle, PoolBundle, SaplingBundle, Transaction, V7Fields, V7Ref, ValueDeltas,
    Withdrawal,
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
use zcash_primitives::transaction::{
    v7::{
        bonsai_joinsplit::{Transaction as Bonsai, BONSAI_JOINSPLIT},
        ironwood_joinsplit::{
            closed::{self, Verifier},
            RecoveryVerifier,
        },
        Envelope,
    },
    Transaction as CommonTransaction,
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

/// The immutable transaction owns the signed buffers. The node only indexes
/// the fields it needs for tree, nullifier and balance checks.
#[derive(Debug)]
pub(super) struct SignedRecovery {
    pub(super) tx: Signed,
    pub(super) heap_bytes: u64,
}

/// Common's type for each way to authorize a recovery transaction.
// It is always in an `Arc`, and its proofs are far larger than the difference.
#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
pub(super) enum Signed {
    /// A payment or a withdrawal that spending keys authorize.
    SpendingKey(CommonTransaction),
    /// A key switch, or a payment with a Bonsai signature.
    Bonsai(Bonsai),
}

impl PartialEq for SignedRecovery {
    fn eq(&self, other: &Self) -> bool {
        match (&self.tx, &other.tx) {
            // Common transaction equality alone compares only the effects.
            (Signed::SpendingKey(tx), Signed::SpendingKey(other)) => {
                tx == other && tx.auth_commitment() == other.auth_commitment()
            }
            (Signed::Bonsai(tx), Signed::Bonsai(other)) => tx == other,
            _ => false,
        }
    }
}

impl Eq for SignedRecovery {}

impl SignedRecovery {
    pub(super) fn id(&self) -> Hash {
        Hash(match &self.tx {
            Signed::SpendingKey(tx) => *tx.txid().as_ref(),
            Signed::Bonsai(tx) => *tx.effects().txid().as_ref(),
        })
    }

    pub(super) fn digests(&self) -> (Hash, AuthDigest) {
        (
            self.id(),
            AuthDigest(match &self.tx {
                Signed::SpendingKey(tx) => tx
                    .auth_commitment()
                    .as_bytes()
                    .try_into()
                    .expect("V7 authorizing commitments are 32 bytes"),
                Signed::Bonsai(tx) => tx.auth_digest(),
            }),
        )
    }

    pub(super) fn bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        match &self.tx {
            Signed::SpendingKey(tx) => tx.write(&mut bytes),
            Signed::Bonsai(tx) => tx.envelope().write(&mut bytes),
        }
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
    if let [.., last] = envelope.effect_bundles() {
        if last.bundle == BONSAI_JOINSPLIT {
            return bonsai_joinsplit::decode(&envelope, heap_bytes);
        }
    }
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
                    nullifiers: source.nullifiers.map(sapling::Nullifier::from).to_vec(),
                    balance,
                })))
            }
            closed::ORCHARD => {
                let [first, second] = source.nullifiers;
                orchard = Some(PoolBundle::Recovery(Box::new(Withdrawal {
                    anchor: source.root,
                    nullifiers: vec![first.try_into()?, second.try_into()?],
                    balance,
                })));
            }
            _ => return Err(Parse("unknown recovery source pool")),
        }
    }
    let join = bundles.joinsplit();
    let pairs = join
        .pairs()
        .map(|pair| index_pair(pair.nullifier, Some(pair.cmx)))
        .collect::<Result<_, SerializationError>>()?;
    let ironwood = JoinSplit {
        anchor: join.anchor(),
        balance: join.value_balance().try_into()?,
        signed: std::sync::Arc::new(SignedRecovery {
            tx: Signed::SpendingKey(tx),
            heap_bytes,
        }),
        pairs,
    };
    Ok(transaction(
        expiry_height,
        fee.try_into()?,
        sapling,
        orchard,
        ironwood,
    ))
}

/// Indexes an input and the commitment of the output at its position, if it has one.
pub(super) fn index_pair(
    nullifier: [u8; 32],
    cmx: Option<[u8; 32]>,
) -> Result<Pair, SerializationError> {
    let cm = cmx
        .map(|cmx| {
            pallas::Base::from_repr(cmx)
                .into_option()
                .ok_or(Parse("invalid recovery commitment"))
        })
        .transpose()?;
    Ok((cm, ironwood::Nullifier::try_from(nullifier)?))
}

/// The V7 transaction around a signed recovery, which has no other bundles.
pub(super) fn transaction(
    expiry_height: Height,
    fee: Amount<NegativeAllowed>,
    sapling: Option<SaplingBundle>,
    orchard: Option<OrchardBundle>,
    ironwood: JoinSplit,
) -> Transaction {
    Transaction::V7 {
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
                fee,
                ..Default::default()
            },
            ..Default::default()
        }),
    }
}

impl<N: Copy + Into<[u8; 32]>> Withdrawal<N> {
    fn matches(&self, source: ::orchard::ClosedPoolStatement) -> bool {
        self.anchor == source.root
            && self
                .nullifiers
                .iter()
                .copied()
                .map(Into::into)
                .eq(source.nullifiers)
            && self.balance.zatoshis() == source.balance
    }
}

impl V7Ref<'_> {
    pub(crate) fn has_recovery(&self) -> bool {
        self.sapling_withdrawal.is_some()
            || self.orchard_withdrawal.is_some()
            || self.join_split.is_some()
    }

    /// Whether the transaction is a key switch, or a payment with a Bonsai signature.
    pub(super) fn is_bonsai(&self) -> bool {
        self.join_split
            .is_some_and(|join_split| matches!(join_split.signed.tx, Signed::Bonsai(_)))
    }

    /// A caller can change the outer V7 fields or swap whole pool bundles.
    /// Check them against the transaction that owns the proofs before use.
    pub(super) fn checked_recovery(&self) -> Result<&SignedRecovery, SerializationError> {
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
        let matches = match &iw.signed.tx {
            Signed::SpendingKey(tx) => self.matches_spending_key(tx, iw)?,
            Signed::Bonsai(tx) => {
                let outer = bonsai_joinsplit::Outer::of(tx)?;
                self.sapling_withdrawal.is_none()
                    && self.orchard_withdrawal == outer.orchard.as_ref()
                    && self.expiry_height == outer.expiry_height
                    && deltas.fee == outer.fee
                    && iw.balance == outer.ironwood
            }
        };
        if !matches {
            return Err(Parse(
                "V7 fields differ from the signed recovery transaction",
            ));
        }
        Ok(&iw.signed)
    }

    /// Whether the outer V7 fields are those of `tx`, which `iw` holds.
    fn matches_spending_key(
        &self,
        tx: &CommonTransaction,
        iw: &JoinSplit,
    ) -> Result<bool, SerializationError> {
        let bundles = tx
            .recovery_bundles()
            .ok_or(Parse("missing recovery bundles"))?;
        let source_matches = match (
            self.sapling_withdrawal,
            self.orchard_withdrawal,
            bundles.withdrawal(),
        ) {
            (None, None, None) => true,
            (Some(s), None, Some(w)) => w.bundle() == closed::SAPLING && s.matches(w.statement()),
            (None, Some(o), Some(w)) => w.bundle() == closed::ORCHARD && o.matches(w.statement()),
            _ => false,
        };
        let fee = self.fields.value_deltas.fee.zatoshis();
        Ok(source_matches
            && u32::from(tx.expiry_height()) == self.expiry_height.0
            && tx.v7_fields().map(|f| i64::from(f.value_deltas.fee)) == Some(fee)
            && bundles.joinsplit().value_balance() == iw.balance.zatoshis())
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

    /// Conventional relay cost. A withdrawal proves a second two-input spend.
    pub(crate) fn logical_actions(&self) -> u32 {
        if let Signed::Bonsai(tx) = &self.ironwood.signed.tx {
            return bonsai_joinsplit::logical_actions(tx).expect("decoding checked the relay cost");
        }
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

    /// Number of Ironwood inputs, including padding.
    pub fn pairs(&self) -> usize {
        self.ironwood.pairs.len()
    }
    /// Verify the transaction context and all proofs. The caller separately checks chain state.
    pub fn verify(&self, network: &Network, height: Height) -> bool {
        if !network.recovery_active(height) {
            return false;
        }
        let Ok(parsed) = self.view.checked_recovery() else {
            return false;
        };
        if self.view.expiry_height.0 != 0 && height > self.view.expiry_height {
            return false;
        }
        let tx = match &parsed.tx {
            Signed::SpendingKey(tx) => tx,
            Signed::Bonsai(tx) => return bonsai_joinsplit::verify(tx),
        };
        static TWO: OnceLock<Result<SpendingKeyJoinSplitKey<2>, String>> = OnceLock::new();
        static FIVE: OnceLock<Result<SpendingKeyJoinSplitKey<5>, String>> = OnceLock::new();
        static SAP: OnceLock<Result<SaplingRecoveryKey, String>> = OnceLock::new();
        static ORC: OnceLock<Result<OrchardRecoveryKey, String>> = OnceLock::new();
        // Acquire each key on the caller. A Rayon worker that waits on a
        // OnceLock while helping build that same key can deadlock the pool.
        let keys = match (self.source(), self.pairs()) {
            (None, 5) => FIVE
                .get_or_init(|| build_key(SpendingKeyJoinSplitKey::new))
                .as_ref()
                .map(RecoveryVerifier::Five),
            (source, 2) => {
                let Ok(iw) = TWO.get_or_init(|| build_key(SpendingKeyJoinSplitKey::new)) else {
                    return false;
                };
                match source {
                    None => Ok(RecoveryVerifier::Two(iw)),
                    Some(RecoverySource::Sapling { .. }) => SAP
                        .get_or_init(|| build_key(SaplingRecoveryKey::compile))
                        .as_ref()
                        .map(|k| RecoveryVerifier::Withdrawal(Verifier::Sapling(k), iw)),
                    Some(RecoverySource::Orchard { .. }) => ORC
                        .get_or_init(|| build_key(OrchardRecoveryKey::compile))
                        .as_ref()
                        .map(|k| RecoveryVerifier::Withdrawal(Verifier::Orchard(k), iw)),
                }
            }
            _ => return false,
        };
        keys.is_ok_and(|keys| tx.verify_recovery(keys))
    }
}

/// Key synthesis uses nested Rayon joins and needs extra stack in debug builds.
/// Keep it independent of the callers waiting for the same cached key.
pub(super) fn build_key<K: Send>(
    compile: impl FnOnce() -> Result<K, String> + Send,
) -> Result<K, String> {
    static WORKERS: OnceLock<Result<rayon::ThreadPool, String>> = OnceLock::new();
    let workers = WORKERS
        .get_or_init(|| {
            rayon::ThreadPoolBuilder::new()
                .num_threads(2)
                .stack_size(16 * 1024 * 1024)
                .build()
                .map_err(|error| error.to_string())
        })
        .as_ref()
        .map_err(Clone::clone)?;
    workers.install(compile)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        recovery_tree::{Ironwood, RecoveryPool},
        serialization::ZcashDeserialize,
        transaction::zip317,
    };
    use zcash_primitives::transaction::v7::{
        ironwood_joinsplit::{closed::Transfer, Transaction as Payment},
        BundleType,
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

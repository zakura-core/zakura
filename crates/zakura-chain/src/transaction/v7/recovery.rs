//! Parsed effects of a recovery payment. Only the Regtest verifier can authorize one.
use super::{AuthDigest, Hash, LockTime, NetworkUpgrade, Transaction, V7Fields, ValueDeltas};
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
        Transaction as Payment,
    },
    BundleType, Envelope,
};

/// Data extracted only from a structurally checked Common envelope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Recovery {
    pub(super) bytes: Vec<u8>,
    pub(super) id: Hash,
    pub(super) auth: AuthDigest,
    pub(crate) sapling: Vec<sapling::Nullifier>,
    pub(crate) orchard: Vec<orchard::Nullifier>,
    pub(crate) ironwood: Vec<ironwood::Nullifier>,
    pub(crate) commitments: Vec<pallas::Base>,
    pub(crate) balances: [Amount<NegativeAllowed>; 3],
    source: Option<[u8; 32]>,
    anchor: [u8; 32],
}
impl Recovery {
    pub(super) fn decode(
        envelope: Envelope,
        network_upgrade: NetworkUpgrade,
        expiry_height: Height,
    ) -> Result<Transaction, SerializationError> {
        if network_upgrade != NetworkUpgrade::Nu9 {
            return Err(Parse("recovery requires NU9"));
        }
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
        let mut sapling = vec![];
        let mut orchard = vec![];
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
            if tx.pool() == closed::SAPLING {
                sapling.extend(source.nullifiers.map(sapling::Nullifier::from));
            } else {
                for n in source.nullifiers {
                    orchard.push(orchard::Nullifier::try_from(n)?);
                }
            }
            (
                tx.txid(),
                tx.auth_digest(),
                tx.anchor(),
                Some(source.root),
                tx.pairs().collect::<Vec<_>>(),
            )
        };
        let mut ironwood = vec![];
        let mut commitments = vec![];
        for pair in pairs {
            ironwood.push(ironwood::Nullifier::try_from(pair.nullifier)?);
            commitments.push(
                pallas::Base::from_repr(pair.cmx)
                    .into_option()
                    .ok_or(Parse("invalid recovery commitment"))?,
            );
        }
        let recovery = Self {
            bytes,
            id: Hash(*id.as_ref()),
            auth: AuthDigest(auth),
            anchor,
            source,
            sapling,
            orchard,
            ironwood,
            commitments,
            balances,
        };
        Ok(Transaction::V7 {
            network_upgrade,
            expiry_height,
            lock_time: LockTime::unlocked(),
            inputs: vec![],
            outputs: vec![],
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
            v7_fields: Box::new(V7Fields {
                recovery: Some(Box::new(recovery)),
                value_deltas: ValueDeltas {
                    fee,
                    ..Default::default()
                },
                ..Default::default()
            }),
        })
    }
    pub(super) fn memory_size(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.bytes.capacity()
            + 32 * (self.sapling.capacity()
                + self.orchard.capacity()
                + self.ironwood.capacity()
                + self.commitments.capacity())
    }
    /// The serialized recovery transaction, including its encrypted Ironwood outputs.
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Frozen source root, for a transfer from Sapling or Orchard.
    pub fn source_anchor(&self) -> Option<[u8; 32]> {
        self.source
    }
    /// Root of the Ironwood input tree.
    pub fn anchor(&self) -> [u8; 32] {
        self.anchor
    }
    /// Number of charged pairs, including padding.
    pub fn pairs(&self) -> usize {
        self.ironwood.len()
    }
    /// Reject in-memory changes to any field outside the signed envelope.
    pub fn matches(&self, tx: &Transaction) -> bool {
        use crate::serialization::ZcashDeserialize;
        Transaction::zcash_deserialize(self.bytes.as_slice()).is_ok_and(|decoded| &decoded == tx)
    }
    /// Verify the transaction context and all proofs. The caller separately checks chain state.
    pub fn verify(&self, network: &Network, height: Height) -> bool {
        if !network.is_regtest()
            || network
                .recovery_activation_height()
                .is_none_or(|h| h > height)
            || NetworkUpgrade::current(network, height) != NetworkUpgrade::Nu9
        {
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

impl Transaction {
    /// The recovery envelope if this is an experimental v7 payment.
    pub fn recovery(&self) -> Option<&Recovery> {
        match self {
            Self::V7 { v7_fields, .. } => v7_fields.recovery.as_deref(),
            _ => None,
        }
    }
}

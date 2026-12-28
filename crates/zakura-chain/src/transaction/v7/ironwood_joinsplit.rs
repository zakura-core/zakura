//! Standalone 2x2 and 5x5 Ironwood JoinSplit proofs on NU9 with recovery active.
//!
//! This verifier checks spending-key authorization. Bonsai-authorized payments
//! use a separate proof. Admission separately checks the parent chain.
use crate::{
    block::Height,
    ironwood::Nullifier,
    parameters::Network,
    recovery_tree::{Ironwood, Node},
    serialization::SerializationError,
    transaction::{AuthDigest, Hash, Transaction},
};
use halo2::pasta::group::ff::PrimeField;
use SerializationError::Parse;

/// Structurally checked wire data. It makes no claim about spendability.
pub struct Candidate(Transaction);

/// The part of a verified statement that needs chain state checks.
#[derive(Debug)]
pub struct VerifiedEffects {
    /// Check against eligible roots of the parent chain.
    pub anchor: Node<Ironwood>,
    /// Reject previous spends, including within the block.
    pub nullifiers: Vec<Nullifier>,
    /// New output commitments in position order, including padding.
    pub commitments: Vec<[u8; 32]>,
    /// Value withdrawn from the Ironwood pool, in zatoshis.
    pub fee: u64,
}

impl Candidate {
    /// Decode exactly one bounded transaction through the shared transaction decoder.
    pub fn decode(mut bytes: &[u8]) -> Result<Self, SerializationError> {
        let tx = Transaction::zcash_deserialize_bounded(&mut bytes)?;
        if !bytes.is_empty() {
            return Err(Parse("trailing Ironwood JoinSplit transaction data"));
        }
        if tx
            .checked_recovery()
            .map_err(|_| Parse("invalid payment"))?
            .is_none_or(|r| r.source().is_some())
        {
            return Err(Parse("expected a standalone Ironwood payment"));
        }
        Ok(Self(tx))
    }

    /// ID committed by the block's transaction root.
    pub fn id(&self) -> Hash {
        self.0.hash()
    }

    /// Authorizing digest committed separately from the ID.
    pub fn auth_digest(&self) -> AuthDigest {
        self.0
            .auth_digest()
            .expect("a V7 payment has authorizing data")
    }

    /// Validate spending-key authorization and transaction context. State checks against the
    /// parent chain and the other transactions in this block are still required,
    /// as is any applicable fee policy. This does not admit a transaction.
    pub fn verify(
        &self,
        network: &Network,
        height: Height,
    ) -> Result<VerifiedEffects, SerializationError> {
        let recovery = self
            .0
            .checked_recovery()
            .map_err(|_| Parse("invalid payment"))?
            .ok_or(Parse("missing JoinSplit"))?;
        if !recovery
            .verify(network, height)
            .map_err(|e| SerializationError::Io(std::io::Error::other(e).into()))?
        {
            return Err(Parse("inactive, expired or invalid Ironwood payment"));
        }
        let fee = self.0.v7_fee_delta().ok_or(Parse("missing payment fee"))?;
        Ok(VerifiedEffects {
            anchor: Node::from_bytes(recovery.anchor()),
            nullifiers: recovery.ironwood_nullifiers().copied().collect(),
            commitments: self
                .0
                .ironwood_note_commitments()
                .map(|cm| cm.to_repr())
                .collect(),
            fee: u64::try_from(-fee.zatoshis()).map_err(|_| Parse("negative payment fee"))?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        parameters::testnet::{ConfiguredActivationHeights, Parameters, RegtestParameters},
        serialization::ZcashDeserialize,
    };
    use zcash_primitives::transaction::v7::Envelope;

    // Common signed NU9 fixtures, reproduced by the spending-key prover.
    const TWO: &[u8] = include_bytes!("tests/ironwood-joinsplit-2x2.bin");
    const FIVE: &[u8] = include_bytes!("tests/ironwood-joinsplit-5x5.bin");

    fn regtest(activation: Option<Height>) -> Network {
        let mut params = Parameters::new_regtest(RegtestParameters {
            activation_heights: ConfiguredActivationHeights {
                nu9: Some(1),
                ..Default::default()
            },
            ..Default::default()
        })
        .unwrap();
        if let Some(height) = activation {
            params = params.with_recovery_activation_height(height).unwrap();
        }
        Network::new_configured_testnet(params)
    }

    #[test]
    fn standalone_reader_rejects_nu8_before_reading_proofs() {
        use crate::parameters::NetworkUpgrade;
        let nu8 = u32::from(NetworkUpgrade::Nu8.branch_id().unwrap());
        for bytes in [TWO, FIVE] {
            // A truncated authorization would fail if the reader reached it.
            let mut truncated = bytes[..bytes.len() - 1].to_vec();
            truncated[8..12].copy_from_slice(&nu8.to_le_bytes());
            assert!(matches!(
                Candidate::decode(&truncated),
                Err(Parse("recovery requires NU9"))
            ));
        }
    }

    #[test]
    fn verified_effects_include_padding_in_wire_order() {
        let net = regtest(Some(Height(10)));
        for (bytes, count, fee, id, auth) in [
            (
                TWO,
                2,
                64_000,
                "e1f2d2767779aaa64467fbb043b727225795b3e1b823e3ab155d462b7eb51621",
                "78bfb2a384cc3ce9daf2df9ad9c2cf3b4dcb4f2cbd4e34cde636228efe592623",
            ),
            (
                FIVE,
                5,
                80_000,
                "cd8639a857e5cce2712e4dba88e7cf4c5e72e9b216e2f72048e56a8334bc1dfa",
                "fce5abcaf7a1cefd46d682ebb39bac65f4d9e80cdb0c5a7253f8788801727c60",
            ),
        ] {
            let candidate = Candidate::decode(bytes).unwrap();
            assert_eq!(hex::encode(candidate.id().0), id);
            assert_eq!(hex::encode(candidate.auth_digest().0), auth);
            let effects = candidate.verify(&net, Height(10)).unwrap();
            assert_eq!(effects.fee, fee);
            assert_eq!(
                hex::encode(effects.anchor.to_bytes()),
                "f41e9cc4911d8fd407bee4a38740c0f4d6c9b811823f9945a9617a057af52226"
            );
            assert_eq!(effects.nullifiers.len(), count);
            assert_eq!(effects.commitments.len(), count);
            let envelope = Envelope::read(bytes).unwrap();
            let pairs = envelope.recovery_bundles().unwrap().unwrap().joinsplit();
            for (i, pair) in pairs.pairs().enumerate() {
                assert_eq!(<[u8; 32]>::from(effects.nullifiers[i]), pair.nullifier);
                assert_eq!(effects.commitments[i], pair.cmx);
            }
            let mut corrupted = bytes.to_vec();
            *corrupted.last_mut().unwrap() ^= 1;
            let changed = Candidate::decode(&corrupted).unwrap();
            assert_eq!(changed.id(), candidate.id());
            assert_ne!(changed.auth_digest(), candidate.auth_digest());
            assert!(changed.verify(&net, Height(10)).is_err());
        }
    }

    // Common's closed_pool_transfers_bind_both_proofs_to_the_encrypted_outputs.
    #[test]
    fn withdrawals_are_bound_to_both_pools_and_require_activation() {
        use crate::serialization::ZcashSerialize;
        for (bytes, sapling) in [
            (
                include_bytes!("tests/sapling-recovery.bin").as_slice(),
                true,
            ),
            (
                include_bytes!("tests/orchard-recovery.bin").as_slice(),
                false,
            ),
        ] {
            assert!(Candidate::decode(bytes).is_err());
            let tx = crate::transaction::Transaction::zcash_deserialize(bytes).unwrap();
            assert_eq!(tx.zcash_serialize_to_vec().unwrap(), bytes);
            assert_eq!(tx.sapling_nullifiers().count(), if sapling { 2 } else { 0 });
            assert_eq!(tx.orchard_nullifiers().count(), if sapling { 0 } else { 2 });
            assert_eq!(tx.ironwood_note_commitments().count(), 2);
            let r = tx.checked_recovery().unwrap().unwrap();
            let network = regtest(Some(Height(10)));
            assert!(!r.verify(&network, Height(9)).unwrap());
            assert!(!r.verify(&Network::Mainnet, Height(10)).unwrap());
            assert!(r.verify(&network, Height(10)).unwrap());
        }
    }
    #[test]
    fn requires_recovery_activation_and_a_valid_height() {
        let tx = Candidate::decode(TWO).unwrap();
        for network in [
            Network::Mainnet,
            Network::new_default_testnet(),
            regtest(None),
        ] {
            assert!(tx.verify(&network, Height(10)).is_err());
        }
        let net = regtest(Some(Height(10)));
        assert!(tx.verify(&net, Height(9)).is_err());
        tx.verify(&net, Height(200)).unwrap();
        assert!(tx.verify(&net, Height(201)).is_err());
        let mut wrong_branch = TWO.to_vec();
        wrong_branch[8] ^= 1;
        assert!(Candidate::decode(&wrong_branch).is_err());
    }

    #[test]
    fn one_rayon_worker_verifies_two_queued_payments() {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .stack_size(16 * 1024 * 1024)
            .build()
            .unwrap();
        let (send, recv) = std::sync::mpsc::channel();
        pool.install(move || {
            for _ in 0..2 {
                let send = send.clone();
                rayon::spawn_fifo(move || {
                    let tx = Candidate::decode(TWO).unwrap();
                    let net = regtest(Some(Height(10)));
                    send.send(tx.verify(&net, Height(10)).map(|effects| effects.fee))
                        .unwrap();
                });
            }
        });
        for _ in 0..2 {
            assert_eq!(
                recv.recv_timeout(std::time::Duration::from_secs(90))
                    .unwrap()
                    .unwrap(),
                64_000
            );
        }
    }

    #[test]
    fn common_and_node_decode_the_same_payment() {
        for bytes in [TWO, FIVE] {
            use crate::serialization::ZcashSerialize;
            let tx = crate::transaction::Transaction::zcash_deserialize(bytes).unwrap();
            assert_eq!(tx.zcash_serialize_to_vec().unwrap(), bytes);
            let candidate = Candidate::decode(bytes).unwrap();
            assert_eq!(tx.hash(), candidate.id());
            assert_eq!(
                tx.ironwood_nullifiers().count(),
                candidate.0.checked_recovery().unwrap().unwrap().pairs()
            );
            assert_eq!(
                tx.ironwood_note_commitments().count(),
                candidate.0.checked_recovery().unwrap().unwrap().pairs()
            );
            assert!(!tx
                .checked_recovery()
                .unwrap()
                .unwrap()
                .verify(&Network::Mainnet, Height(10))
                .unwrap());
            assert!(tx
                .checked_recovery()
                .unwrap()
                .unwrap()
                .verify(&regtest(Some(Height(10))), Height(10))
                .unwrap());
            assert!(Candidate::decode(&bytes[..bytes.len() - 1]).is_err());
            let mut extra = bytes.to_vec();
            extra.push(0);
            assert!(Candidate::decode(&extra).is_err());
        }
    }
}

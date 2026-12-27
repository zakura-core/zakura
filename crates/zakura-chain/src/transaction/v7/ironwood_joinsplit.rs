//! Standalone 2x2 and 5x5 Ironwood JoinSplit proofs on NU9 with recovery active.
//!
//! This verifier checks spending-key authorization. Bonsai-authorized payments
//! use a separate proof. Admission separately checks the parent chain.
use crate::{
    block::{check_max_block_bytes, Height},
    ironwood::Nullifier,
    parameters::Network,
    recovery_tree::{Ironwood, Node},
    serialization::SerializationError,
    transaction::{AuthDigest, Hash, Transaction},
};
use halo2::pasta::group::ff::PrimeField;
use zcash_primitives::transaction::v7::Envelope;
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
    /// Decode exactly one bounded transaction with the shared candidate codec.
    pub fn decode(mut bytes: &[u8]) -> Result<Self, SerializationError> {
        check_max_block_bytes(bytes.len(), "oversized Ironwood JoinSplit transaction")?;
        let envelope = Envelope::read(&mut bytes)
            .map_err(|_| Parse("malformed Ironwood JoinSplit envelope"))?;
        if !bytes.is_empty() {
            return Err(Parse("trailing Ironwood JoinSplit transaction data"));
        }
        let tx = super::recovery::decode(envelope)?;
        if tx.recovery().is_none_or(|r| r.source().is_some()) {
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
        let recovery = self.0.recovery().ok_or(Parse("missing JoinSplit"))?;
        if !recovery.verify(network, height) {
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
    fn verified_effects_include_padding_in_wire_order() {
        let net = regtest(Some(Height(10)));
        for (bytes, count, fee, id, auth) in [
            (
                TWO,
                2,
                64_000,
                "d829845546c9056b85ca0cf98bee771ed38190609ead6700061e6d87076cbbcc",
                "43dc167cbaa3a7d6cc8609be59d5906476e4cf0e3b73b61c55bf15cb99a1499a",
            ),
            (
                FIVE,
                5,
                80_000,
                "649d9f06b544ce72c4628b7ca570f3b11d8be740ccd2fe4f1a92914dd611cf3e",
                "03d042fc2db2c698906f1a496083975f957171c83c973483f96da5a5062a8a9f",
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
            let r = tx.recovery().unwrap();
            let network = regtest(Some(Height(10)));
            assert!(!r.verify(&network, Height(9)));
            assert!(!r.verify(&Network::Mainnet, Height(10)));
            assert!(r.verify(&network, Height(10)));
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
    fn concurrent_verifiers_can_share_the_same_payment_key() {
        let net = regtest(Some(Height(10)));
        let tx = Candidate::decode(TWO).unwrap();
        let start = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            for _ in 0..2 {
                scope.spawn(|| {
                    start.wait();
                    tx.verify(&net, Height(10)).unwrap();
                });
            }
        });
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
                candidate.0.recovery().unwrap().pairs()
            );
            assert_eq!(
                tx.ironwood_note_commitments().count(),
                candidate.0.recovery().unwrap().pairs()
            );
            assert!(!tx.recovery().unwrap().verify(&Network::Mainnet, Height(10)));
            assert!(tx
                .recovery()
                .unwrap()
                .verify(&regtest(Some(Height(10))), Height(10)));
            assert!(Candidate::decode(&bytes[..bytes.len() - 1]).is_err());
            let mut extra = bytes.to_vec();
            extra.push(0);
            assert!(Candidate::decode(&extra).is_err());
        }
    }
}

//! Standalone 2x2 and 5x5 Ironwood JoinSplit proofs on Regtest.
//!
//! This verifier checks spending-key authorization. Bonsai-authorized payments
//! use a separate proof. Regtest admission separately checks the parent chain.
use crate::{
    block::{check_max_block_bytes, Height},
    ironwood::Nullifier,
    parameters::{Network, NetworkUpgrade},
    recovery_tree::{Ironwood, Node},
    serialization::SerializationError,
    transaction::{AuthDigest, Hash},
};
use orchard::circuit::ironwood_joinsplit::SpendingKeyJoinSplitKey;
use std::sync::OnceLock;
use zcash_primitives::transaction::v7::{ironwood_joinsplit::Transaction, BundleType, Envelope};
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
        Transaction::parse(envelope)
            .map(Self)
            .map_err(|_| Parse("invalid Ironwood JoinSplit maps or pairs"))
    }

    /// ID committed by the block's transaction root.
    pub fn id(&self) -> Hash {
        Hash(*self.0.txid().as_ref())
    }

    /// Authorizing digest committed separately from the ID.
    pub fn auth_digest(&self) -> AuthDigest {
        AuthDigest(self.0.auth_digest())
    }

    fn check_context(&self, network: &Network, height: Height) -> Result<(), SerializationError> {
        if !network.is_regtest()
            || network
                .recovery_activation_height()
                .is_none_or(|h| height < h)
        {
            return Err(Parse("recovery is inactive"));
        }
        let header = self.0.envelope().header();
        let nu = NetworkUpgrade::current(network, height);
        if nu != NetworkUpgrade::Nu9
            || nu.branch_id().map(u32::from) != Some(header.consensus_branch_id)
        {
            return Err(Parse("wrong Ironwood JoinSplit branch"));
        }
        if header.expiry_height != 0 && height.0 > header.expiry_height {
            return Err(Parse("expired Ironwood JoinSplit transaction"));
        }
        Ok(())
    }

    /// Validate spending-key authorization and transaction context. State checks against the
    /// parent chain and the other transactions in this block are still required,
    /// as is any applicable fee policy. This does not admit a transaction.
    pub fn verify(
        &self,
        network: &Network,
        height: Height,
    ) -> Result<VerifiedEffects, SerializationError> {
        self.check_context(network, height)?;
        static TWO: OnceLock<Result<SpendingKeyJoinSplitKey<2>, String>> = OnceLock::new();
        static FIVE: OnceLock<Result<SpendingKeyJoinSplitKey<5>, String>> = OnceLock::new();
        let valid = match self.0.pairs().len() {
            2 => TWO
                .get_or_init(SpendingKeyJoinSplitKey::new)
                .as_ref()
                .is_ok_and(|key| self.0.verify(key)),
            5 => FIVE
                .get_or_init(SpendingKeyJoinSplitKey::new)
                .as_ref()
                .is_ok_and(|key| self.0.verify(key)),
            _ => false,
        };
        if !valid {
            return Err(Parse(
                "invalid Ironwood JoinSplit spending-key authorization",
            ));
        }
        // Common checks that the only deltas are a withdrawal and an equal fee.
        let envelope = self.0.envelope();
        let fee = u64::try_from(envelope.value_pool_delta(BundleType::IRONWOOD))
            .map_err(|_| Parse("negative Ironwood withdrawal"))?;
        let mut nullifiers = Vec::new();
        let mut commitments = Vec::new();
        for pair in self.0.pairs() {
            nullifiers.push(Nullifier::try_from(pair.nullifier)?);
            commitments.push(pair.cmx);
        }
        Ok(VerifiedEffects {
            anchor: Node::from_bytes(self.0.anchor()),
            nullifiers,
            commitments,
            fee,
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

    // Common 8.0.0-alpha.8, v7 ironwood_joinsplit::authorization::tests::round_trip, through
    // Transaction::prove. Serialize the signed envelope for 2x2 with an OVK
    // and 5x5 without one. Each spends one synthetic note, with dummy padding.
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
                "2043b8cb45cb90b4615b3684b90e75f25b72266df93c93a41057cb2d34846a96",
                "02aed5d9027bcb57268965a405da772a53afc03eb6800c460b0490fbcb51b459",
            ),
            (
                FIVE,
                5,
                80_000,
                "e2532123afbe8cca336f14b483b9fd5d193c1d25cc460db8d04529d0d03e0a91",
                "e9d16877c11a665500f83cfb0fc52857f7c0d41568055bab3939dd31b1f1b2a3",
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
            for (i, pair) in candidate.0.pairs().enumerate() {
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
    fn withdrawals_are_bound_to_both_pools_and_regtest() {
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
    fn only_explicit_regtest_during_the_valid_height_range() {
        let tx = Candidate::decode(TWO).unwrap();
        for network in [
            Network::Mainnet,
            Network::new_default_testnet(),
            regtest(None),
        ] {
            assert!(tx.check_context(&network, Height(10)).is_err());
        }
        let net = regtest(Some(Height(10)));
        assert!(tx.check_context(&net, Height(9)).is_err());
        tx.check_context(&net, Height(200)).unwrap();
        assert!(tx.check_context(&net, Height(201)).is_err());
        let mut wrong_branch = TWO.to_vec();
        wrong_branch[8] ^= 1;
        assert!(Candidate::decode(&wrong_branch)
            .unwrap()
            .check_context(&net, Height(10))
            .is_err());
    }

    #[test]
    fn common_and_node_decode_the_same_payment() {
        for bytes in [TWO, FIVE] {
            use crate::serialization::ZcashSerialize;
            let tx = crate::transaction::Transaction::zcash_deserialize(bytes).unwrap();
            assert_eq!(tx.zcash_serialize_to_vec().unwrap(), bytes);
            let candidate = Candidate::decode(bytes).unwrap();
            assert_eq!(tx.hash(), candidate.id());
            assert_eq!(tx.ironwood_nullifiers().count(), candidate.0.pairs().len());
            assert_eq!(
                tx.ironwood_note_commitments().count(),
                candidate.0.pairs().len()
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

//! Candidate standalone recovery transactions. The ordinary decoder does not
//! dispatch here. Only an explicitly configured regtest may validate a proof.
use crate::{
    block::{check_max_block_bytes, Height},
    ironwood::Nullifier,
    parameters::{Network, NetworkUpgrade},
    recovery_tree::{Ironwood, Node},
    serialization::SerializationError,
    transaction::{AuthDigest, Hash},
};
use recovery_orchard::circuit::JoinSplitRecoveryKey;
use recovery_primitives::transaction::v7::{recovery::Transaction, BundleType, Envelope};
use std::sync::OnceLock;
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
        check_max_block_bytes(bytes.len(), "oversized recovery transaction")?;
        let envelope =
            Envelope::read(&mut bytes).map_err(|_| Parse("malformed recovery envelope"))?;
        if !bytes.is_empty() {
            return Err(Parse("trailing recovery transaction data"));
        }
        Transaction::parse(envelope)
            .map(Self)
            .map_err(|_| Parse("invalid recovery maps or pairs"))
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
            || !network
                .recovery_activation_height()
                .is_some_and(|h| height >= h)
        {
            return Err(Parse("recovery is inactive"));
        }
        let header = self.0.envelope().header();
        let nu = NetworkUpgrade::current(network, height);
        if nu < NetworkUpgrade::Nu9
            || nu.branch_id().map(u32::from) != Some(header.consensus_branch_id)
        {
            return Err(Parse("wrong recovery branch"));
        }
        if header.expiry_height != 0 && height.0 > header.expiry_height {
            return Err(Parse("expired recovery transaction"));
        }
        Ok(())
    }

    /// Validate the proof and transaction context. State checks against the
    /// parent chain and the other transactions in this block are still required.
    pub fn verify(
        &self,
        network: &Network,
        height: Height,
    ) -> Result<VerifiedEffects, SerializationError> {
        self.check_context(network, height)?;
        static TWO: OnceLock<Result<JoinSplitRecoveryKey<2>, String>> = OnceLock::new();
        static FIVE: OnceLock<Result<JoinSplitRecoveryKey<5>, String>> = OnceLock::new();
        let valid = match self.0.pairs().len() {
            2 => TWO
                .get_or_init(JoinSplitRecoveryKey::new)
                .as_ref()
                .is_ok_and(|key| self.0.verify(key)),
            5 => FIVE
                .get_or_init(JoinSplitRecoveryKey::new)
                .as_ref()
                .is_ok_and(|key| self.0.verify(key)),
            _ => false,
        };
        if !valid {
            return Err(Parse("invalid recovery authorization"));
        }
        let envelope = self.0.envelope();
        let fee = u64::try_from(envelope.value_pool_delta(BundleType::IRONWOOD))
            .map_err(|_| Parse("negative recovery withdrawal"))?;
        if envelope
            .value_pool_delta(BundleType::FEE)
            .checked_neg()
            .and_then(|v| u64::try_from(v).ok())
            != Some(fee)
        {
            return Err(Parse("unbalanced recovery transaction"));
        }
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
    use crate::parameters::testnet::{ConfiguredActivationHeights, Parameters, RegtestParameters};

    #[test]
    fn candidate_is_inactive_outside_explicit_regtest() {
        let params = Parameters::new_regtest(RegtestParameters {
            activation_heights: ConfiguredActivationHeights {
                nu9: Some(1),
                ..Default::default()
            },
            ..Default::default()
        })
        .unwrap();
        let configured = Network::new_configured_testnet(
            params
                .clone()
                .with_recovery_activation_height(Height(10))
                .unwrap(),
        );
        for (bytes, id) in [
            (
                &include_bytes!("tests/recovery-2.bin")[..],
                "b40767079704b207931e37f009a4657ffc695d6bd45f8d0e46d5b5e4a8249f2e",
            ),
            (
                &include_bytes!("tests/recovery-5.bin")[..],
                "596e02340c4d838ffd4f8691ddf76e02af120682cb2437cd4d749abe6f23e037",
            ),
        ] {
            let candidate = Candidate::decode(bytes).unwrap();
            assert_eq!(hex::encode(candidate.id().0), id);
            assert_eq!(
                hex::encode(candidate.auth_digest().0),
                "8a95e633c97821f51bb0e668e9dc350319369d3a01ccab662354a5c28243264b"
            );
            assert!(candidate.check_context(&configured, Height(10)).is_err());
            let mut wire = bytes.to_vec();
            wire[8..12].copy_from_slice(&0x3d9f4c21u32.to_le_bytes());
            let tx = Candidate::decode(&wire).unwrap();
            for network in [
                Network::Mainnet,
                Network::new_default_testnet(),
                Network::new_configured_testnet(params.clone()),
            ] {
                assert!(tx.check_context(&network, Height(10)).is_err());
            }
            assert!(tx.check_context(&configured, Height(9)).is_err());
            tx.check_context(&configured, Height(10)).unwrap();
            assert!(tx.check_context(&configured, Height(124)).is_err());
            wire.push(0);
            assert!(Candidate::decode(&wire).is_err());
        }
    }
}

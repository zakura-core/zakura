//! Key switches and the payments that a Bonsai key signs, in the format of Common's module of
//! the same name. The state and mempool treat them as any other [`Recovery`].

use std::sync::OnceLock;

use ::orchard::circuit::{
    ironwood_joinsplit::{BonsaiJoinSplitKey, BonsaiJoinSplitVerifier},
    KeySwitchAuthKey, KeySwitchOrchardKey, KeySwitchValidityKey,
};
use halo2::pasta::{group::ff::PrimeField, pallas};
use zcash_primitives::transaction::v7::{
    bonsai_joinsplit::{logical_actions, Kind, Transaction, BONSAI_JOINSPLIT},
    Envelope,
};

use super::{
    recovery::{IronwoodPair, RecoverySource},
    AuthDigest, Hash, Recovery,
};
use crate::{
    amount::{Amount, NegativeAllowed},
    block::Height,
    ironwood, orchard,
    serialization::SerializationError::{self, Parse},
};

/// Why building a key can't fail.
const FIXED_CIRCUIT: &str = "the circuit is fixed, and Common's tests build its key";

/// Whether `envelope` has the effects of such a transaction.
pub(super) fn is_in(envelope: &Envelope) -> bool {
    let mut effects = envelope.effect_bundles().iter();
    effects.any(|bundle| bundle.bundle == BONSAI_JOINSPLIT)
}

/// Checks the structure of `envelope`, which has the encoding `bytes`, the pool `balances` and
/// the `fee`.
pub(super) fn decode(
    envelope: &Envelope,
    bytes: Vec<u8>,
    balances: [Amount<NegativeAllowed>; 3],
    fee: Amount<NegativeAllowed>,
) -> Result<Recovery, SerializationError> {
    let tx = Transaction::parse(envelope).map_err(|_| Parse("invalid key switch or payment"))?;
    let (effects, authorization) = (tx.effects(), tx.authorization());
    let joinsplits = effects.joinsplits();
    let sizes: Vec<_> = joinsplits.iter().map(|js| js.nullifiers.len()).collect();
    let mut ironwood = Vec::with_capacity(sizes.iter().sum());
    for joinsplit in joinsplits {
        let mut outputs = joinsplit.outputs.iter();
        for nullifier in &joinsplit.nullifiers {
            ironwood.push(IronwoodPair {
                nullifier: ironwood::Nullifier::try_from(nullifier.to_bytes())?,
                commitment: outputs.next().map(|output| {
                    pallas::Base::from_repr(output.cmx().to_bytes())
                        .expect("Common only parses canonical commitments")
                }),
            });
        }
    }
    let key_switch = authorization.key_switch.as_ref();
    let source = match key_switch.and_then(|key_switch| key_switch.orchard.as_ref()) {
        Some((anchor, _)) => Some(RecoverySource::Orchard {
            anchor: *anchor,
            nullifiers: (effects.orchard().iter())
                .flat_map(|spend| &spend.nullifiers)
                .map(|nullifier| orchard::Nullifier::try_from(nullifier.to_bytes()))
                .collect::<Result<_, _>>()?,
        }),
        None => None,
    };

    Ok(Recovery {
        bytes,
        id: Hash(*tx.effects().txid().as_ref()),
        auth: AuthDigest(tx.auth_digest()),
        expiry_height: Height(envelope.header().expiry_height),
        fee,
        ironwood,
        balances,
        source,
        anchor: authorization.anchor,
        logical_actions: logical_actions(&sizes, effects.orchard().len())
            .ok_or(Parse("too many JoinSplits"))?,
    })
}

/// Verifies all proofs of `envelope`. The first transaction of each kind also builds its keys,
/// and Common has no form of the key switch keys without what only a prover needs.
pub(super) fn verify(envelope: &Envelope) -> bool {
    static TWO: OnceLock<BonsaiJoinSplitVerifier<2>> = OnceLock::new();
    static FIVE: OnceLock<BonsaiJoinSplitVerifier<5>> = OnceLock::new();
    static AUTHORIZATION: OnceLock<KeySwitchAuthKey> = OnceLock::new();
    static VALIDITY: OnceLock<KeySwitchValidityKey> = OnceLock::new();
    static ORCHARD: OnceLock<KeySwitchOrchardKey> = OnceLock::new();

    let Ok(tx) = Transaction::parse(envelope) else {
        return false;
    };
    match tx.effects().kind() {
        Kind::Payment => tx.verify_payment(
            || {
                TWO.get_or_init(|| {
                    let key = BonsaiJoinSplitKey::new().expect(FIXED_CIRCUIT);
                    key.into_verifier()
                })
            },
            || {
                FIVE.get_or_init(|| {
                    let key = BonsaiJoinSplitKey::new().expect(FIXED_CIRCUIT);
                    key.into_verifier()
                })
            },
        ),
        Kind::KeySwitch { .. } => tx.verify_key_switch(
            AUTHORIZATION.get_or_init(|| KeySwitchAuthKey::new().expect(FIXED_CIRCUIT)),
            VALIDITY.get_or_init(|| KeySwitchValidityKey::new().expect(FIXED_CIRCUIT)),
            ORCHARD.get_or_init(|| KeySwitchOrchardKey::new().expect(FIXED_CIRCUIT)),
        ),
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        serialization::{ZcashDeserializeInto, ZcashSerialize},
        transaction::Transaction,
    };

    /// The node reads what the wallet side of `zakurad/tests/recovery_proof.rs` made.
    #[test]
    fn effects_cover_every_joinsplit() {
        // The key switch has two JoinSplits with 10 inputs and 2 outputs, and an Orchard spend.
        for (bytes, orchard, ironwood, outputs_from, actions) in [
            (
                include_bytes!("tests/key-switch.bin").as_slice(),
                10,
                20,
                vec![0, 1, 10, 11],
                650,
            ),
            (
                include_bytes!("tests/bonsai-payment.bin").as_slice(),
                0,
                2,
                vec![0, 1],
                160,
            ),
        ] {
            let tx: Transaction = bytes.zcash_deserialize_into().unwrap();
            assert_eq!(tx.zcash_serialize_to_vec().unwrap(), bytes);
            assert_eq!(tx.orchard_nullifiers().count(), orchard);
            let nullifiers: Vec<_> = tx.ironwood_nullifiers().collect();
            assert_eq!(nullifiers.len(), ironwood);
            assert_eq!(tx.ironwood_note_commitments().count(), outputs_from.len());
            let recovery = tx.recovery().unwrap();
            let rhos = recovery.ironwood_pairs().map(|(_, rho)| rho);
            assert!(rhos.eq(outputs_from.iter().map(|&index| nullifiers[index])));
            assert_eq!(recovery.logical_actions(), actions);
            assert_eq!(recovery.source().is_some(), orchard > 0);
        }
    }
}

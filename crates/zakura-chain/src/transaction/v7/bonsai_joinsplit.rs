//! Key switches and the payments that a Bonsai key signs, in the format of Common's module of
//! the same name. The state and mempool treat them as any other recovery.

use std::sync::OnceLock;

use ::orchard::circuit::{
    ironwood_joinsplit::{BonsaiJoinSplitKey, BonsaiJoinSplitVerifier},
    KeySwitchAuthKey, KeySwitchOrchardKey, KeySwitchValidityKey,
};
use zcash_primitives::transaction::v7::bonsai_joinsplit::{self as common, Kind, Transaction};

use crate::{orchard, serialization::SerializationError};

/// Why building a key can't fail.
const FIXED_CIRCUIT: &str = "the circuit is fixed, and Common's tests build its key";

/// The anchor and every nullifier of the Orchard notes that a key switch spends, if any.
pub(super) fn orchard_spends(
    tx: &Transaction,
) -> Result<Option<([u8; 32], Vec<orchard::Nullifier>)>, SerializationError> {
    let key_switch = tx.authorization().key_switch.as_ref();
    let Some((anchor, _)) = key_switch.and_then(|key_switch| key_switch.orchard.as_ref()) else {
        return Ok(None);
    };
    let nullifiers = (tx.effects().orchard().iter())
        .flat_map(|spend| &spend.nullifiers)
        .map(|nullifier| orchard::Nullifier::try_from(nullifier.to_bytes()))
        .collect::<Result<_, _>>()?;
    Ok(Some((*anchor, nullifiers)))
}

/// Each input nullifier, and the commitment of the output at its position in the same
/// JoinSplit, whose `rho` is that nullifier.
pub(super) fn pairs(tx: &Transaction) -> impl Iterator<Item = ([u8; 32], Option<[u8; 32]>)> + '_ {
    tx.effects().joinsplits().iter().flat_map(|joinsplit| {
        let mut outputs = joinsplit.outputs.iter();
        (joinsplit.nullifiers.iter()).map(move |nullifier| {
            let output = outputs.next().map(|output| output.cmx().to_bytes());
            (nullifier.to_bytes(), output)
        })
    })
}

/// The relay cost, or `None` if it overflows.
pub(super) fn logical_actions(tx: &Transaction) -> Option<u32> {
    let joinsplits = tx.effects().joinsplits().iter();
    let sizes: Vec<_> = joinsplits.map(|js| js.nullifiers.len()).collect();
    common::logical_actions(&sizes, tx.effects().orchard().len())
}

/// Verifies all proofs of `tx`. The first transaction of each kind also builds its keys,
/// and Common has no form of the key switch keys without what only a prover needs.
pub(super) fn verify(tx: &Transaction) -> bool {
    static TWO: OnceLock<BonsaiJoinSplitVerifier<2>> = OnceLock::new();
    static FIVE: OnceLock<BonsaiJoinSplitVerifier<5>> = OnceLock::new();
    static AUTHORIZATION: OnceLock<KeySwitchAuthKey> = OnceLock::new();
    static VALIDITY: OnceLock<KeySwitchValidityKey> = OnceLock::new();
    static ORCHARD: OnceLock<KeySwitchOrchardKey> = OnceLock::new();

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
            let rhos = tx
                .ironwood_join_split()
                .unwrap()
                .pairs()
                .map(|(_, rho)| rho);
            assert!(rhos.eq(outputs_from.iter().map(|&index| nullifiers[index])));
            assert_eq!(recovery.logical_actions(), actions);
            assert_eq!(recovery.source().is_some(), orchard > 0);
        }
    }
}

//! Key switches and the payments that a Bonsai key signs, in the format of Common's module of
//! the same name. The state and mempool treat them as any other recovery.

use std::sync::{Arc, OnceLock};

use ::orchard::circuit::{
    ironwood_joinsplit::{BonsaiJoinSplitKey, BonsaiJoinSplitVerifier},
    KeySwitchAuthKey, KeySwitchOrchardKey, KeySwitchValidityKey,
};
use zcash_primitives::transaction::v7::{
    bonsai_joinsplit::{self as common, Kind, Transaction as Bonsai},
    Envelope,
};
use zcash_protocol::value::Zatoshis;

use super::{
    bundles::Pair,
    recovery::{self, build_key, Signed, SignedRecovery},
    JoinSplit, PoolBundle, Transaction, Withdrawal,
};
use crate::{
    amount::{Amount, NegativeAllowed},
    block::Height,
    orchard,
    serialization::SerializationError::{self, Parse},
};

/// Why building a key can't fail.
const FIXED_CIRCUIT: &str = "the circuit is fixed, and Common's tests build its key";

/// What the outer V7 fields repeat from the signed transaction.
pub(super) struct Outer {
    pub(super) expiry_height: Height,
    /// The fee's value pool delta, which is negative.
    pub(super) fee: Amount<NegativeAllowed>,
    /// The Orchard notes that a key switch spends, if any.
    pub(super) orchard: Option<Withdrawal<orchard::Nullifier>>,
    /// The value that leaves the Ironwood pool.
    pub(super) ironwood: Amount<NegativeAllowed>,
}

impl Outer {
    /// Reads these fields from `tx`.
    pub(super) fn of(tx: &Bonsai) -> Result<Self, SerializationError> {
        let effects = tx.effects();
        let withdrawn = (effects.orchard().iter())
            .map(|spend| spend.value_balance)
            .sum::<Option<Zatoshis>>()
            .ok_or(Parse("Orchard value out of range"))?;
        let [fee, withdrawn] = [effects.fee(), withdrawn]
            .map(|value| Amount::<NegativeAllowed>::try_from(u64::from(value)));
        let (fee, withdrawn) = (fee?, withdrawn?);

        let key_switch = tx.authorization().key_switch.as_ref();
        let orchard = key_switch
            .and_then(|key_switch| key_switch.orchard.as_ref())
            .map(|(anchor, _)| {
                let nullifiers = (effects.orchard().iter())
                    .flat_map(|spend| &spend.nullifiers)
                    .map(|nullifier| orchard::Nullifier::try_from(nullifier.to_bytes()))
                    .collect::<Result<_, _>>()?;
                Ok::<_, SerializationError>(Withdrawal {
                    anchor: *anchor,
                    nullifiers,
                    balance: withdrawn,
                })
            })
            .transpose()?;
        Ok(Self {
            expiry_height: Height(effects.header().expiry_height),
            fee: -fee,
            orchard,
            // Common checked that the fee is all the value that leaves the two pools.
            ironwood: (fee - withdrawn)?,
        })
    }
}

/// Reads a key switch or a payment with a Bonsai signature. `heap_bytes` is the memory that
/// its signed data takes.
pub(super) fn decode(
    envelope: &Envelope,
    heap_bytes: u64,
) -> Result<Transaction, SerializationError> {
    let tx = Bonsai::parse(envelope).map_err(|_| Parse("invalid key switch or Bonsai payment"))?;
    logical_actions(&tx).ok_or(Parse("too many JoinSplits"))?;
    let outer = Outer::of(&tx)?;
    let ironwood = JoinSplit {
        anchor: tx.authorization().anchor,
        balance: outer.ironwood,
        pairs: pairs(&tx)?,
        signed: Arc::new(SignedRecovery {
            tx: Signed::Bonsai(tx),
            heap_bytes,
        }),
    };
    Ok(recovery::transaction(
        outer.expiry_height,
        outer.fee,
        None,
        (outer.orchard).map(|withdrawal| PoolBundle::Recovery(Box::new(withdrawal))),
        ironwood,
    ))
}

/// Indexes each input and the output at its position in the same JoinSplit, whose `rho` is
/// that input's nullifier.
fn pairs(tx: &Bonsai) -> Result<Vec<Pair>, SerializationError> {
    (tx.effects().joinsplits().iter())
        .flat_map(|joinsplit| {
            let mut outputs = joinsplit.outputs.iter();
            (joinsplit.nullifiers.iter()).map(move |nullifier| {
                let output = outputs.next().map(|output| output.cmx().to_bytes());
                recovery::index_pair(nullifier.to_bytes(), output)
            })
        })
        .collect()
}

/// The relay cost, or `None` if it overflows.
pub(super) fn logical_actions(tx: &Bonsai) -> Option<u32> {
    let joinsplits = tx.effects().joinsplits().iter();
    let sizes: Vec<_> = joinsplits.map(|js| js.nullifiers.len()).collect();
    common::logical_actions(&sizes, tx.effects().orchard().len())
}

/// Verifies all proofs of `tx`. The first transaction of each kind also builds its keys,
/// and Common has no form of the key switch keys without what only a prover needs.
pub(super) fn verify(tx: &Bonsai) -> bool {
    static TWO: OnceLock<BonsaiJoinSplitVerifier<2>> = OnceLock::new();
    static FIVE: OnceLock<BonsaiJoinSplitVerifier<5>> = OnceLock::new();
    static AUTHORIZATION: OnceLock<KeySwitchAuthKey> = OnceLock::new();
    static VALIDITY: OnceLock<KeySwitchValidityKey> = OnceLock::new();
    static ORCHARD: OnceLock<KeySwitchOrchardKey> = OnceLock::new();

    /// See [`build_key`] for why this doesn't build on the caller's thread.
    fn key<K: Send>(new: fn() -> Result<K, String>) -> K {
        build_key(new).expect(FIXED_CIRCUIT)
    }
    match tx.effects().kind() {
        Kind::Payment => tx.verify_payment(
            || TWO.get_or_init(|| key(BonsaiJoinSplitKey::new).into_verifier()),
            || FIVE.get_or_init(|| key(BonsaiJoinSplitKey::new).into_verifier()),
        ),
        Kind::KeySwitch { .. } => tx.verify_key_switch(
            AUTHORIZATION.get_or_init(|| key(KeySwitchAuthKey::new)),
            VALIDITY.get_or_init(|| key(KeySwitchValidityKey::new)),
            ORCHARD.get_or_init(|| key(KeySwitchOrchardKey::new)),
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

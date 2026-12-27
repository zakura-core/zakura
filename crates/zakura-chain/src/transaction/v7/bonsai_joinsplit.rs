//! Key switches and the payments that a Bonsai key signs, in the format of Common's module of
//! the same name. The state and mempool treat them as any other recovery.

use std::sync::{Arc, OnceLock};

use ::orchard::circuit::{
    ironwood_joinsplit::{BonsaiJoinSplitKey, BonsaiJoinSplitVerifier},
    KeySwitchAuthKey, KeySwitchOrchardKey, KeySwitchValidityKey,
};
use zcash_primitives::transaction::{
    v7::{
        bonsai_joinsplit::{self as common, BonsaiJoinSplits},
        ironwood_joinsplit::RecoveryVerifier,
    },
    Transaction as CommonTransaction,
};
use zcash_protocol::value::Zatoshis;

use super::{
    bundles::Pair,
    recovery::{self, build_key, SignedRecovery},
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
    pub(super) fn of(tx: &CommonTransaction) -> Result<Self, SerializationError> {
        let fields = tx.v7_fields().ok_or(Parse("missing V7 fields"))?;
        let fee = Amount::<NegativeAllowed>::try_from(i64::from(fields.value_deltas.fee))?;
        let orchard = tx
            .orchard_key_switch()
            .map(|bundle| {
                let nullifiers = (bundle.spends().iter())
                    .flat_map(|spend| &spend.nullifiers)
                    .map(|nullifier| orchard::Nullifier::try_from(nullifier.to_bytes()))
                    .collect::<Result<_, _>>()?;
                let balance = (bundle.spends().iter())
                    .map(|spend| spend.value_balance)
                    .sum::<Option<Zatoshis>>()
                    .ok_or(Parse("Orchard value out of range"))?;
                Ok::<_, SerializationError>(Withdrawal {
                    anchor: bundle.anchor(),
                    nullifiers,
                    balance: u64::from(balance).try_into()?,
                })
            })
            .transpose()?;
        let withdrawn = (orchard.as_ref()).map_or(Amount::zero(), |bundle| bundle.balance);
        Ok(Self {
            expiry_height: Height(tx.expiry_height().into()),
            fee,
            orchard,
            // Common checked that the fee is all the value that leaves the two pools.
            ironwood: (-fee - withdrawn)?,
        })
    }
}

/// The JoinSplits of `tx`, which the callers in this module and [`recovery`] know it has.
fn joinsplits(tx: &CommonTransaction) -> &BonsaiJoinSplits {
    tx.bonsai_joinsplits()
        .expect("only transactions with these JoinSplits get here")
}

/// Wraps a key switch or a payment with a Bonsai signature. `heap_bytes` is the memory that
/// its signed data takes.
pub(super) fn decode(
    tx: CommonTransaction,
    heap_bytes: u64,
) -> Result<Transaction, SerializationError> {
    logical_actions(&tx).ok_or(Parse("too many JoinSplits"))?;
    let outer = Outer::of(&tx)?;
    let ironwood = JoinSplit {
        anchor: joinsplits(&tx).anchor(),
        balance: outer.ironwood,
        pairs: pairs(&tx)?,
        signed: Arc::new(SignedRecovery { tx, heap_bytes }),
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
fn pairs(tx: &CommonTransaction) -> Result<Vec<Pair>, SerializationError> {
    (joinsplits(tx).joinsplits().iter())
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
pub(super) fn logical_actions(tx: &CommonTransaction) -> Option<u32> {
    let sizes: Vec<_> = (joinsplits(tx).joinsplits().iter())
        .map(|joinsplit| joinsplit.nullifiers.len())
        .collect();
    let orchard = tx.orchard_key_switch().map_or(0, |b| b.spends().len());
    common::logical_actions(&sizes, orchard)
}

/// Verifies all proofs of `tx`. The first transaction of each kind also builds its keys,
/// and Common has no form of the key switch keys without what only a prover needs.
pub(super) fn verify(tx: &CommonTransaction) -> bool {
    static TWO: OnceLock<BonsaiJoinSplitVerifier<2>> = OnceLock::new();
    static FIVE: OnceLock<BonsaiJoinSplitVerifier<5>> = OnceLock::new();
    static AUTHORIZATION: OnceLock<KeySwitchAuthKey> = OnceLock::new();
    static VALIDITY: OnceLock<KeySwitchValidityKey> = OnceLock::new();
    static ORCHARD: OnceLock<KeySwitchOrchardKey> = OnceLock::new();

    /// See [`build_key`] for why this doesn't build on the caller's thread.
    fn key<K: Send>(new: fn() -> Result<K, String>) -> K {
        build_key(new).expect(FIXED_CIRCUIT)
    }
    let bundle = joinsplits(tx);
    let has = |inputs| (bundle.joinsplits().iter()).any(|js| js.nullifiers.len() == inputs);
    tx.verify_recovery(if bundle.commitment().is_some() {
        RecoveryVerifier::KeySwitch {
            authorization: AUTHORIZATION.get_or_init(|| key(KeySwitchAuthKey::new)),
            validity: VALIDITY.get_or_init(|| key(KeySwitchValidityKey::new)),
            orchard: ORCHARD.get_or_init(|| key(KeySwitchOrchardKey::new)),
        }
    } else {
        RecoveryVerifier::BonsaiPayment {
            two: has(2).then(|| TWO.get_or_init(|| key(BonsaiJoinSplitKey::new).into_verifier())),
            five: has(5).then(|| FIVE.get_or_init(|| key(BonsaiJoinSplitKey::new).into_verifier())),
        }
    })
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

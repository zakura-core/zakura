//! Key switches and the payments that a Bonsai key signs, in the format of Common's module of
//! the same name. The state and mempool treat them as any other recovery.

use std::sync::Arc;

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
    super::{verification_key::VerificationKey, BundleKind, PoolBundle, V7Ref, Withdrawal},
    decode::{index_pair, v7_transaction},
    IndexedPayment, IronwoodPair, JoinSplit, Recovery, RecoveryError, RecoverySource,
    SignedRecoveryTransaction,
};
use crate::{
    amount::{Amount, NegativeAllowed},
    block::Height,
    orchard,
    serialization::SerializationError::{self, Parse},
    transaction::Transaction,
};

/// What the outer V7 fields repeat from the signed transaction.
struct Outer {
    expiry_height: Height,
    /// The fee's value pool delta, which is negative.
    fee: Amount<NegativeAllowed>,
    /// The Orchard notes that a key switch spends, if any.
    orchard: Option<Withdrawal<orchard::Nullifier>>,
    /// The value that leaves the Ironwood pool.
    ironwood: Amount<NegativeAllowed>,
}

impl Outer {
    /// Reads these fields from `tx`.
    fn of(tx: &CommonTransaction) -> Result<Self, SerializationError> {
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
                    bundle: BundleKind::OrchardKeySwitch,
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

/// The JoinSplits of `tx`, which the callers know it has.
fn joinsplits(tx: &CommonTransaction) -> &BonsaiJoinSplits {
    tx.bonsai_joinsplits()
        .expect("only transactions with these JoinSplits get here")
}

/// Wraps a key switch or a payment with a Bonsai signature.
pub(super) fn build_transaction(
    signed: SignedRecoveryTransaction,
) -> Result<Transaction, SerializationError> {
    let tx = &signed.tx;
    logical_actions(tx).ok_or(Parse("too many JoinSplits"))?;
    let outer = Outer::of(tx)?;
    let ironwood = JoinSplit(Arc::new(IndexedPayment {
        anchor: joinsplits(tx).anchor(),
        balance: outer.ironwood,
        pairs: pairs(tx)?,
        signed,
    }));
    Ok(v7_transaction(
        outer.expiry_height,
        outer.fee,
        None,
        (outer.orchard).map(|withdrawal| PoolBundle::Recovery(Box::new(withdrawal))),
        ironwood,
    ))
}

/// Indexes each input and the output at its position in the same JoinSplit, whose `rho` is
/// that input's nullifier.
fn pairs(tx: &CommonTransaction) -> Result<Vec<IronwoodPair>, SerializationError> {
    (joinsplits(tx).joinsplits().iter())
        .flat_map(|joinsplit| {
            let mut outputs = joinsplit.outputs.iter();
            (joinsplit.nullifiers.iter()).map(move |nullifier| {
                let output = outputs.next().map(|output| output.cmx().to_bytes());
                index_pair(nullifier.to_bytes(), output)
            })
        })
        .collect()
}

/// Checks the outer V7 fields against the transaction that `ironwood` holds.
pub(super) fn checked<'a>(
    view: &V7Ref<'a>,
    ironwood: &'a JoinSplit,
) -> Result<Recovery<'a>, RecoveryError> {
    let outer =
        Outer::of(&ironwood.signed().tx).map_err(|_| RecoveryError::SignedFieldsMismatch)?;
    let orchard = view.orchard_withdrawal();
    if view.sapling_withdrawal().is_some() || orchard != outer.orchard.as_ref() {
        return Err(RecoveryError::WithdrawalMismatch);
    }
    if view.expiry_height != outer.expiry_height
        || view.fields.value_deltas.fee != outer.fee
        || ironwood.balance() != outer.ironwood
    {
        return Err(RecoveryError::SignedFieldsMismatch);
    }
    let source = orchard.map(|withdrawal| RecoverySource::Orchard {
        anchor: withdrawal.anchor,
        nullifiers: &withdrawal.nullifiers,
    });
    Ok(Recovery { ironwood, source })
}

/// The relay cost, or `None` if it overflows.
pub(super) fn logical_actions(tx: &CommonTransaction) -> Option<u32> {
    let sizes: Vec<_> = (joinsplits(tx).joinsplits().iter())
        .map(|joinsplit| joinsplit.nullifiers.len())
        .collect();
    let orchard = tx.orchard_key_switch().map_or(0, |b| b.spends().len());
    common::logical_actions(&sizes, orchard)
}

/// Verifies all proofs of `tx`, or says why it couldn't build a key. The first transaction of
/// each kind builds its keys, and Common has no form of the key switch keys without what only
/// a prover needs.
pub(super) fn verify(tx: &CommonTransaction) -> Result<bool, String> {
    static TWO: VerificationKey<BonsaiJoinSplitVerifier<2>> = VerificationKey::new();
    static FIVE: VerificationKey<BonsaiJoinSplitVerifier<5>> = VerificationKey::new();
    static AUTHORIZATION: VerificationKey<KeySwitchAuthKey> = VerificationKey::new();
    static VALIDITY: VerificationKey<KeySwitchValidityKey> = VerificationKey::new();
    static ORCHARD: VerificationKey<KeySwitchOrchardKey> = VerificationKey::new();

    /// The part of a payment's key that a verifier needs.
    fn payment<const N: usize>() -> Result<BonsaiJoinSplitVerifier<N>, String> {
        Ok(BonsaiJoinSplitKey::new()?.into_verifier())
    }
    let bundle = joinsplits(tx);
    let has = |inputs| (bundle.joinsplits().iter()).any(|js| js.nullifiers.len() == inputs);
    let keys = if bundle.commitment().is_some() {
        RecoveryVerifier::KeySwitch {
            authorization: AUTHORIZATION.get(KeySwitchAuthKey::new)?,
            validity: VALIDITY.get(KeySwitchValidityKey::new)?,
            orchard: ORCHARD.get(KeySwitchOrchardKey::new)?,
        }
    } else {
        RecoveryVerifier::BonsaiPayment {
            two: has(2).then(|| TWO.get(payment)).transpose()?,
            five: has(5).then(|| FIVE.get(payment)).transpose()?,
        }
    };
    Ok(tx.verify_recovery(keys))
}

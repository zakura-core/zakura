//! Convert the checked V7 maps into Common's signed transaction, then index its state data.
use super::super::{
    codec::{BundleMaps, RawBundle, TransparentBundle},
    PoolBundle, V7Fields, ValueDeltas,
};
use super::{
    IndexedPayment, JoinSplit, OrchardKeySwitch, SaplingWithdrawal, SignedPqShieldedTransaction,
};
use crate::{
    amount::{Amount, NegativeAllowed},
    block::Height,
    ironwood,
    memory::AttributedMemorySize,
    orchard,
    parameters::NetworkUpgrade,
    sapling,
    serialization::SerializationError::{self, Parse},
    transaction::{LockTime, Transaction},
};
use halo2::pasta::{group::ff::PrimeField, pallas};
use std::sync::Arc;
use zcash_primitives::transaction::{
    v7::{orchard_key_switch, pq_shielded::Operation, BundleId, Envelope},
    Transaction as CommonTransaction,
};

pub(in super::super) fn decode(
    expiry_height: Height,
    maps: BundleMaps,
) -> Result<Transaction, SerializationError> {
    let mut transparent = maps.transparent()?;
    // The retained memory counts this list twice, so it must have no spare capacity.
    transparent.pq_outputs.shrink_to_fit();
    let envelope = common_envelope(expiry_height, maps)?;
    let signed = decode_signed(envelope, &transparent)?;
    build_transaction(signed, transparent)
}

fn common_envelope(
    expiry_height: Height,
    maps: BundleMaps,
) -> Result<Envelope, SerializationError> {
    use zcash_primitives::transaction::v7::{
        BundleData, BundleType, BundleVariant, Header, ValuePoolDelta,
    };
    let id = |(kind, variant)| BundleId::new(BundleType::new(kind), BundleVariant::new(variant));
    let bundles = |map: Vec<RawBundle>| {
        map.into_iter()
            .map(|b| BundleData {
                bundle: id(b.bundle),
                data: b.data,
            })
            .collect()
    };
    let header = Header {
        consensus_branch_id: u32::from(
            NetworkUpgrade::Nu9
                .branch_id()
                .ok_or(Parse("missing recovery branch"))?,
        ),
        expiry_height: expiry_height.0,
    };
    let deltas = maps
        .deltas
        .into_iter()
        .map(|d| {
            Ok(ValuePoolDelta {
                bundle: id(d.bundle),
                value: std::num::NonZeroI64::new(d.value).ok_or(Parse("zero recovery delta"))?,
            })
        })
        .collect::<Result<Vec<_>, SerializationError>>()?;
    Envelope::new(header, deltas, bundles(maps.effects), bundles(maps.auths))
        .map_err(|_| Parse("invalid recovery envelope"))
}

fn decode_signed(
    envelope: Envelope,
    transparent: &TransparentBundle,
) -> Result<SignedPqShieldedTransaction, SerializationError> {
    // Common keeps its own parsed transparent bundle, which is as large as this crate's.
    let payload_bytes = envelope
        .effect_bundles()
        .iter()
        .chain(envelope.auth_bundles())
        .filter(|b| b.bundle != BundleId::TRANSPARENT)
        .fold(transparent.attributed_memory_size_bytes(), |size, b| {
            size.saturating_add(crate::memory::vec_capacity_bytes(&b.data))
        });
    let tx = CommonTransaction::from_v7_envelope_with_pq_shielded(envelope)
        .map_err(|_| Parse("invalid recovery transaction"))?;
    Ok(SignedPqShieldedTransaction { tx, payload_bytes })
}

impl SignedPqShieldedTransaction {
    pub(super) fn deltas(&self) -> Result<ValueDeltas, SerializationError> {
        let fields = self.tx.v7_fields().ok_or(Parse("missing V7 fields"))?;
        Ok(ValueDeltas {
            fee: i64::from(fields.value_deltas.fee).try_into()?,
            transparent: i64::from(fields.value_deltas.transparent).try_into()?,
            ..Default::default()
        })
    }
}

fn build_transaction(
    signed: SignedPqShieldedTransaction,
    transparent: TransparentBundle,
) -> Result<Transaction, SerializationError> {
    let expiry_height = Height(signed.tx.expiry_height().into());
    let value_deltas = signed.deltas()?;
    let mut sapling = None;
    let mut orchard = None;
    let mut ironwood = None;
    let operation = signed
        .tx
        .pq_shielded()
        .ok_or(Parse("missing recovery operation"))?;
    match operation {
        Operation::SaplingWithdrawal { withdrawal, .. } => {
            let source = withdrawal.statement();
            sapling = Some(PoolBundle::PqShielded(Box::new(SaplingWithdrawal {
                nullifiers: source.nullifiers.map(sapling::Nullifier::from),
                balance: source.balance.try_into()?,
                signed: Arc::new(signed),
            })));
        }
        Operation::KeySwitch {
            orchard: source, ..
        } => {
            let switch = source.map(OrchardKeySwitch::index).transpose()?;
            let withdrawn = switch.as_ref().map_or(Amount::zero(), |s| s.balance);
            // Common checked that the fee is all the value leaving the two pools.
            let payment = JoinSplit::index(signed, (-value_deltas.fee - withdrawn)?)?;
            ironwood = Some(PoolBundle::PqShielded(Box::new(payment)));
            orchard = switch.map(|s| PoolBundle::PqShielded(Box::new(s)));
        }
        Operation::Payment { .. } => {
            // The coins pay the part of the fee that they leave over.
            let balance = (-value_deltas.fee - value_deltas.transparent)?;
            let payment = JoinSplit::index(signed, balance)?;
            ironwood = Some(PoolBundle::PqShielded(Box::new(payment)));
        }
    }
    let transaction = Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu9,
        lock_time: transparent.lock_time.unwrap_or_else(LockTime::unlocked),
        expiry_height,
        inputs: transparent.inputs,
        outputs: transparent.outputs,
        sapling_shielded_data: sapling,
        orchard_shielded_data: orchard,
        ironwood_shielded_data: ironwood,
        v7_fields: Box::new(V7Fields {
            value_deltas,
            pq_inputs: transparent.pq_inputs,
            pq_sighash_variant: transparent.pq_sighash_variant,
            pq_outputs: transparent.pq_outputs,
            coinbase: None,
        }),
    };
    // Common read the coins that the identifiers and proofs sign, and this crate read
    // the coins in the fields above. A transaction where the two differ cannot be hashed.
    transaction
        .checked_pq_shielded()
        .map_err(|_| Parse("V7 fields differ from the signed recovery transaction"))?;
    Ok(transaction)
}

impl OrchardKeySwitch {
    fn index(bundle: &orchard_key_switch::OrchardKeySwitch) -> Result<Self, SerializationError> {
        let nullifiers = bundle
            .spends()
            .iter()
            .flat_map(|s| &s.nullifiers)
            .map(|nf| orchard::Nullifier::try_from(nf.to_bytes()))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            anchor: bundle.anchor(),
            nullifiers,
            balance: orchard_balance(bundle)?,
        })
    }
}

pub(super) fn orchard_balance(
    bundle: &orchard_key_switch::OrchardKeySwitch,
) -> Result<Amount<NegativeAllowed>, SerializationError> {
    let balance = bundle
        .spends()
        .iter()
        .map(|s| s.value_balance)
        .sum::<Option<zcash_protocol::value::Zatoshis>>()
        .ok_or(Parse("Orchard balance out of range"))?;
    Ok(u64::from(balance).try_into()?)
}

impl JoinSplit {
    fn index(
        signed: SignedPqShieldedTransaction,
        balance: Amount<NegativeAllowed>,
    ) -> Result<Self, SerializationError> {
        let bundle = signed
            .tx
            .ironwood_joinsplits()
            .ok_or(Parse("missing Ironwood JoinSplits"))?;
        let nullifiers = bundle
            .nullifiers()
            .map(|nf| ironwood::Nullifier::try_from(nf.to_bytes()))
            .collect::<Result<_, _>>()?;
        let commitments = bundle
            .outputs()
            .map(|item| {
                pallas::Base::from_repr(item.output.cmx().to_bytes())
                    .into_option()
                    .ok_or(Parse("invalid recovery commitment"))
            })
            .collect::<Result<_, _>>()?;
        Ok(Self(Arc::new(IndexedPayment {
            anchor: bundle.anchor(),
            balance,
            signed,
            nullifiers,
            commitments,
        })))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        serialization::ZcashDeserializeInto, transaction::arbitrary::with_coins_of, transparent,
    };

    /// No known bytes make this crate and Common read different coins, so this pairs the
    /// signed transaction of a payment that has an output with fields that have none.
    #[test]
    fn fields_that_differ_from_the_signed_coins_do_not_decode() {
        let coins = Transaction::V7 {
            network_upgrade: NetworkUpgrade::Nu8,
            lock_time: LockTime::unlocked(),
            expiry_height: Height(0),
            inputs: Vec::new(),
            outputs: vec![transparent::Output::new(
                Amount::zero(),
                transparent::Script::new(&[]),
            )],
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
            v7_fields: Box::default(),
        };
        let payment = include_bytes!("../tests/payment-2x2.bin");
        let decoded: Transaction = with_coins_of(payment, &coins, 1_000)
            .zcash_deserialize_into()
            .expect("the signed coins and the fields agree");
        let Transaction::V7 {
            outputs,
            ironwood_shielded_data: Some(PoolBundle::PqShielded(payment)),
            ..
        } = decoded
        else {
            unreachable!("a payment has an Ironwood bundle")
        };
        assert_eq!(outputs.len(), 1);

        let signed = Arc::try_unwrap(payment.0)
            .expect("the decoded transaction was the only owner")
            .signed;
        assert!(matches!(
            build_transaction(signed, TransparentBundle::default()),
            Err(Parse(
                "V7 fields differ from the signed recovery transaction"
            ))
        ));
    }
}

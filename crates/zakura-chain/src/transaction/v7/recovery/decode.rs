//! Convert the checked V7 maps into Common's signed transaction, then index its state data.
use super::super::{
    codec::{BundleMaps, RawBundle},
    PoolBundle, V7Fields, ValueDeltas,
};
use super::{
    IndexedPayment, IronwoodSpend, JoinSplit, OrchardKeySwitch, SaplingWithdrawal,
    SignedRecoveryTransaction,
};
use crate::{
    amount::{Amount, NegativeAllowed},
    block::Height,
    ironwood, orchard,
    parameters::NetworkUpgrade,
    sapling,
    serialization::SerializationError::{self, Parse},
    transaction::{LockTime, Transaction},
    transparent,
};
use halo2::pasta::{group::ff::PrimeField, pallas};
use std::sync::Arc;
use zcash_primitives::transaction::{
    v7::{ironwood_joinsplit, recovery::Recovery as CommonRecovery, Envelope},
    Transaction as CommonTransaction,
};

pub(in super::super) fn decode(
    expiry_height: Height,
    maps: BundleMaps,
) -> Result<Transaction, SerializationError> {
    let envelope = common_envelope(expiry_height, maps)?;
    let signed = decode_signed(envelope)?;
    build_transaction(signed)
}

fn common_envelope(
    expiry_height: Height,
    maps: BundleMaps,
) -> Result<Envelope, SerializationError> {
    use zcash_primitives::transaction::v7::{
        BundleData, BundleId, BundleType, BundleVariant, Envelope, Header, ValuePoolDelta,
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

fn decode_signed(envelope: Envelope) -> Result<SignedRecoveryTransaction, SerializationError> {
    let payload_bytes = envelope
        .effect_bundles()
        .iter()
        .chain(envelope.auth_bundles())
        .fold(0u64, |size, b| {
            size.saturating_add(crate::memory::vec_capacity_bytes(&b.data))
        });
    let tx = CommonTransaction::from_v7_envelope_with_recovery(envelope)
        .map_err(|_| Parse("invalid recovery transaction"))?;
    Ok(SignedRecoveryTransaction { tx, payload_bytes })
}

impl SignedRecoveryTransaction {
    /// Only Sapling recovery has a destination outside the shielded pools.
    pub(super) fn pq_output(&self) -> Result<Option<transparent::PqOutput>, SerializationError> {
        let Some(CommonRecovery::SaplingWithdrawal { output, .. }) = self.tx.recovery() else {
            return Ok(None);
        };
        let parameters = transparent::PqParameters::from_header(output.format(), output.scheme())
            .ok_or(Parse("invalid PQ output parameters"))?;
        Ok(Some(transparent::PqOutput {
            value: u64::from(output.value()).try_into()?,
            lock: transparent::PqLock {
                parameters,
                commitment: *output.commitment(),
            },
        }))
    }

    pub(super) fn deltas(&self) -> Result<ValueDeltas, SerializationError> {
        let fields = self.tx.v7_fields().ok_or(Parse("missing V7 fields"))?;
        Ok(ValueDeltas {
            fee: i64::from(fields.value_deltas.fee).try_into()?,
            transparent: i64::from(fields.value_deltas.transparent).try_into()?,
            ..Default::default()
        })
    }
}

fn build_transaction(signed: SignedRecoveryTransaction) -> Result<Transaction, SerializationError> {
    let expiry_height = Height(signed.tx.expiry_height().into());
    let value_deltas = signed.deltas()?;
    let pq_outputs = signed.pq_output()?.into_iter().collect();
    let mut sapling = None;
    let mut orchard = None;
    let mut ironwood = None;
    let operation = signed
        .tx
        .recovery()
        .ok_or(Parse("missing recovery operation"))?;
    match operation {
        CommonRecovery::SaplingWithdrawal { withdrawal, .. } => {
            let source = withdrawal.statement();
            sapling = Some(PoolBundle::Recovery(Box::new(SaplingWithdrawal {
                nullifiers: source.nullifiers.map(sapling::Nullifier::from),
                balance: source.balance.try_into()?,
                signed: Arc::new(signed),
            })));
        }
        CommonRecovery::KeySwitch {
            orchard: source, ..
        } => {
            let switch = source.map(OrchardKeySwitch::index).transpose()?;
            let withdrawn = switch.as_ref().map_or(Amount::zero(), |s| s.balance);
            // Common checked that the fee is all the value leaving the two pools.
            let payment = JoinSplit::index(signed, (-value_deltas.fee - withdrawn)?)?;
            ironwood = Some(PoolBundle::Recovery(Box::new(payment)));
            orchard = switch.map(|s| PoolBundle::Recovery(Box::new(s)));
        }
        CommonRecovery::BonsaiPayment { .. } => {
            let payment = JoinSplit::index(signed, -value_deltas.fee)?;
            ironwood = Some(PoolBundle::Recovery(Box::new(payment)));
        }
    }
    Ok(Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu9,
        lock_time: LockTime::unlocked(),
        expiry_height,
        inputs: vec![],
        outputs: vec![],
        sapling_shielded_data: sapling,
        orchard_shielded_data: orchard,
        ironwood_shielded_data: ironwood,
        v7_fields: Box::new(V7Fields {
            value_deltas,
            pq_outputs,
            ..Default::default()
        }),
    })
}

impl OrchardKeySwitch {
    fn index(bundle: &ironwood_joinsplit::OrchardKeySwitch) -> Result<Self, SerializationError> {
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
    bundle: &ironwood_joinsplit::OrchardKeySwitch,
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
        signed: SignedRecoveryTransaction,
        balance: Amount<NegativeAllowed>,
    ) -> Result<Self, SerializationError> {
        let bundle = signed
            .tx
            .ironwood_joinsplits()
            .ok_or(Parse("missing Ironwood JoinSplits"))?;
        let sizes: Vec<_> = bundle
            .joinsplits()
            .iter()
            .map(|js| js.nullifiers.len())
            .collect();
        let orchard_spends = signed
            .tx
            .orchard_key_switch()
            .map_or(0, |s| s.spends().len());
        let logical_actions = ironwood_joinsplit::logical_actions(&sizes, orchard_spends)
            .ok_or(Parse("invalid JoinSplit sizes"))?;

        let mut spends = Vec::with_capacity(sizes.iter().sum());
        for js in bundle.joinsplits() {
            // Restart at each JoinSplit. A 10-input switch has only two outputs.
            for (index, nf) in js.nullifiers.iter().enumerate() {
                let commitment = js
                    .outputs
                    .get(index)
                    .map(|output| {
                        pallas::Base::from_repr(output.cmx().to_bytes())
                            .into_option()
                            .ok_or(Parse("invalid recovery commitment"))
                    })
                    .transpose()?;
                spends.push(IronwoodSpend {
                    commitment,
                    nullifier: ironwood::Nullifier::try_from(nf.to_bytes())?,
                });
            }
        }
        Ok(Self(Arc::new(IndexedPayment {
            anchor: bundle.anchor(),
            balance,
            signed,
            spends,
            logical_actions,
        })))
    }
}

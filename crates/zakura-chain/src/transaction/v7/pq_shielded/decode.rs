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
    memory::vec_capacity_bytes,
    orchard,
    parameters::NetworkUpgrade,
    sapling,
    serialization::SerializationError::{self, Parse},
    transaction::{LockTime, Transaction},
};
use halo2::pasta::{group::ff::PrimeField, pallas};
use std::sync::Arc;
use zcash_primitives::transaction::{
    v7::{orchard_key_switch, pq_shielded::Operation, BundleData, BundleId, Envelope},
    Transaction as CommonTransaction,
};
use zcash_transparent::address::Script;

pub(in super::super) fn decode(
    expiry_height: Height,
    maps: BundleMaps,
) -> Result<Transaction, SerializationError> {
    let mut transparent = maps.transparent()?;
    // Decoding leaves spare capacity here, and a payment already keeps this list twice.
    transparent.pq_outputs.shrink_to_fit();
    let envelope = common_envelope(expiry_height, maps)?;
    let signed = decode_signed(envelope)?;
    build_transaction(signed, transparent)
}

fn common_envelope(
    expiry_height: Height,
    maps: BundleMaps,
) -> Result<Envelope, SerializationError> {
    use zcash_primitives::transaction::v7::{BundleType, BundleVariant, Header, ValuePoolDelta};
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

fn decode_signed(envelope: Envelope) -> Result<SignedPqShieldedTransaction, SerializationError> {
    // Sapling keeps the original proof buffer. Common re-parses Ironwood and
    // Orchard into private vectors. Charge twice the encoded length for their
    // growth, regardless of the temporary envelope's capacity. Ironwood's
    // fixed-size payloads leave room in that allowance for short buffers and
    // list headers. Orchard has no such payloads, so allow one extra copy of
    // its spend records for the proof list and short proofs.
    let bundle_bytes = |bundles: &[BundleData], effects: bool| {
        bundles.iter().fold(0u64, |size, b| {
            let len = b.data.len() as u64;
            let bytes = match b.bundle {
                BundleId::TRANSPARENT => 0, // Counted on the parsed coins below.
                BundleId::SAPLING_WITHDRAWAL => vec_capacity_bytes(&b.data),
                BundleId::ORCHARD_KEY_SWITCH if effects => len.saturating_mul(3),
                _ => len.saturating_mul(2),
            };
            size.saturating_add(bytes)
        })
    };
    let bundle_bytes = bundle_bytes(envelope.effect_bundles(), true)
        .saturating_add(bundle_bytes(envelope.auth_bundles(), false));
    let tx = CommonTransaction::from_v7_envelope_with_pq_shielded(envelope)
        .map_err(|_| Parse("invalid recovery transaction"))?;
    let payload_bytes = bundle_bytes.saturating_add(coin_bytes(&tx));
    Ok(SignedPqShieldedTransaction { tx, payload_bytes })
}

/// Returns the heap bytes of the copy of the coins that Common's transaction `tx` keeps.
///
/// Each allocation counts at its capacity, measured on Common's own data. This crate's
/// copy of the same coins is not a measure of it: Common keeps a script that is not empty
/// in at least 8 bytes, and doubles the allocation of one longer than the 4,096 bytes it
/// reads at a time.
fn coin_bytes(tx: &CommonTransaction) -> u64 {
    fn script(script: &Script) -> u64 {
        vec_capacity_bytes(&script.0 .0)
    }
    // Common trims the PQ lists to their lengths, and exposes them only as slices.
    fn list<T>(list: &[T]) -> u64 {
        u64::try_from(std::mem::size_of_val(list)).unwrap_or(u64::MAX)
    }
    let legacy = tx.transparent_bundle().into_iter().flat_map(|bundle| {
        let inputs = bundle.vin.iter().map(|input| script(input.script_sig()));
        let outputs = bundle.vout.iter().map(|out| script(out.script_pubkey()));
        [
            vec_capacity_bytes(&bundle.vin),
            vec_capacity_bytes(&bundle.vout),
        ]
        .into_iter()
        .chain(inputs)
        .chain(outputs)
    });
    let pq = tx.pq_parts().into_iter().flat_map(|pq| {
        let inputs = pq.inputs().iter().map(|input| script(input.script_sig()));
        [list(pq.inputs()), list(pq.outputs())]
            .into_iter()
            .chain(inputs)
    });
    legacy.chain(pq).fold(0, u64::saturating_add)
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
    Ok(Transaction::V7 {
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
    })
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

//! Convert the checked V7 maps into Common's signed transaction, then index its state data.
use super::super::{
    codec::{BundleMaps, RawBundle},
    BundleKind, OrchardBundle, PoolBundle, SaplingBundle, V7Fields, ValueDeltas, Withdrawal,
};
use super::{bonsai_joinsplit, IndexedPayment, IronwoodPair, JoinSplit, SignedRecoveryTransaction};
use crate::{
    amount::{Amount, NegativeAllowed},
    block::Height,
    ironwood,
    parameters::NetworkUpgrade,
    sapling,
    serialization::SerializationError::{self, Parse},
    transaction::{LockTime, Transaction},
};
use halo2::pasta::{group::ff::PrimeField, pallas};
use std::sync::Arc;
use zcash_primitives::transaction::{
    v7::{ironwood_joinsplit::closed, Envelope},
    Transaction as CommonTransaction,
};

pub(in super::super) fn decode(
    network_upgrade: NetworkUpgrade,
    expiry_height: Height,
    maps: BundleMaps,
) -> Result<Transaction, SerializationError> {
    if network_upgrade != NetworkUpgrade::Nu9 {
        return Err(Parse("recovery requires NU9"));
    }
    let envelope = common_envelope(network_upgrade, expiry_height, maps)?;
    decode_envelope(envelope)
}

pub(in super::super) fn decode_envelope(
    envelope: Envelope,
) -> Result<Transaction, SerializationError> {
    let signed = decode_signed(envelope)?;
    if signed.is_bonsai() {
        return bonsai_joinsplit::build_transaction(signed);
    }
    build_transaction(signed)
}

fn common_envelope(
    network_upgrade: NetworkUpgrade,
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
            network_upgrade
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

fn build_transaction(signed: SignedRecoveryTransaction) -> Result<Transaction, SerializationError> {
    let tx = &signed.tx;
    let bundles = tx
        .recovery_bundles()
        .ok_or(Parse("missing recovery bundles"))?;
    let fee = i64::from(
        tx.v7_fields()
            .ok_or(Parse("missing V7 fields"))?
            .value_deltas
            .fee,
    );
    let expiry_height = Height(tx.expiry_height().into());
    let mut sapling = None;
    let mut orchard = None;
    if let Some(withdrawal) = bundles.withdrawal() {
        let source = withdrawal.statement();
        let balance = Amount::<NegativeAllowed>::try_from(source.balance)?;
        match withdrawal.bundle() {
            closed::SAPLING => {
                sapling = Some(PoolBundle::Recovery(Box::new(Withdrawal {
                    bundle: BundleKind::SaplingRecovery,
                    anchor: source.root,
                    nullifiers: Box::new(source.nullifiers.map(sapling::Nullifier::from)),
                    balance,
                })))
            }
            closed::ORCHARD => {
                let [first, second] = source.nullifiers;
                orchard = Some(PoolBundle::Recovery(Box::new(Withdrawal {
                    bundle: BundleKind::OrchardRecovery,
                    anchor: source.root,
                    nullifiers: Box::new([first.try_into()?, second.try_into()?]),
                    balance,
                })));
            }
            _ => return Err(Parse("unknown recovery source pool")),
        }
    }
    let join = bundles.joinsplit();
    let pairs = join
        .pairs()
        .map(|pair| index_pair(pair.nullifier, Some(pair.cmx)))
        .collect::<Result<_, SerializationError>>()?;
    let ironwood = JoinSplit(Arc::new(IndexedPayment {
        anchor: join.anchor(),
        balance: join.value_balance().try_into()?,
        signed,
        pairs,
    }));
    Ok(v7_transaction(
        expiry_height,
        fee.try_into()?,
        sapling,
        orchard,
        ironwood,
    ))
}

/// Indexes an input and the commitment of the output at its position, if it has one.
pub(super) fn index_pair(
    nullifier: [u8; 32],
    cmx: Option<[u8; 32]>,
) -> Result<IronwoodPair, SerializationError> {
    let commitment = cmx
        .map(|cmx| {
            pallas::Base::from_repr(cmx)
                .into_option()
                .ok_or(Parse("invalid recovery commitment"))
        })
        .transpose()?;
    Ok(IronwoodPair {
        commitment,
        nullifier: ironwood::Nullifier::try_from(nullifier)?,
    })
}

/// The V7 transaction around a signed recovery, which has no other bundles.
pub(super) fn v7_transaction(
    expiry_height: Height,
    fee: Amount<NegativeAllowed>,
    sapling: Option<SaplingBundle>,
    orchard: Option<OrchardBundle>,
    ironwood: JoinSplit,
) -> Transaction {
    Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu9,
        lock_time: LockTime::unlocked(),
        expiry_height,
        inputs: vec![],
        outputs: vec![],
        sapling_shielded_data: sapling,
        orchard_shielded_data: orchard,
        ironwood_shielded_data: Some(PoolBundle::Recovery(Box::new(ironwood))),
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas {
                fee,
                ..Default::default()
            },
            ..Default::default()
        }),
    }
}

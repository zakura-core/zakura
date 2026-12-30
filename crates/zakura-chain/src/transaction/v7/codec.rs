//! The v7 encoding of [ZIP 248]: the common fields, the three maps, and the payload of
//! each registered bundle.
//!
//! Decoding enforces the ZIP 248 parsing rules, accepts only the registered pairs that a
//! [`Transaction::V7`] represents, in the maps the registry permits them in, and checks the
//! rules on each bundle's own encoding: exact payload lengths, canonical omission of
//! empty bundles, authorizing data present exactly when required, sighash variant 0 for
//! every signature except those of post-quantum (PQ) inputs, which all select variant 0
//! or all select variant 1, the coinbase fields, Orchard flags per pool and the canonical
//! Orchard proof size. Ironwood variant 2 adds a bounded length and one opaque payload
//! of that length per action. Consensus checks how the parts relate to each other and to
//! the chain, including the conditions for shared PQ authorization.
//!
//! [ZIP 248]: https://zips.z.cash/zip-0248

use std::io::{self, Read as _};

use byteorder::{LittleEndian, ReadBytesExt, WriteBytesExt};
use reddsa::{orchard::Binding, orchard::SpendAuth, Signature};

use crate::{
    amount::{Amount, NegativeAllowed, NonNegative},
    block::{self, MAX_BLOCK_BYTES},
    orchard,
    parameters::NetworkUpgrade,
    primitives::{Groth16Proof, Halo2Proof},
    sapling,
    serialization::{
        AtLeastOne, CompactSize64, CompactSizeMessage, FakeWriter, ReadZcashExt,
        SerializationError, TrustedPreallocate, ZcashDeserialize, ZcashReader, ZcashSerialize,
    },
    transaction::{serialize::orchard_allowed_flag_bits, LockTime, Transaction},
    transparent,
};

use super::{
    deltas::PoolDeltas,
    fields::{
        CoinbaseBundle, CoinbaseError, LockboxDeposit, LockboxId, MinerPoll, MinerSignal, V7Fields,
        MAX_COINBASE_DATA_LEN,
    },
    registry::{BundleId, BundleKind, IronwoodVariant, Registration, MAX_MAP_ENTRIES},
    V7Ref,
};

/// The version group ID of v7 transactions, which ZIP 248 has not assigned yet.
pub(crate) const V7_VERSION_GROUP_ID: u32 = zcash_protocol::constants::V7_VERSION_GROUP_ID;

/// `sighashVariant` of variant 0, the only variant for signatures other than those of
/// post-quantum (PQ) inputs.
pub(super) const SIGHASH_VARIANT_0: u8 = 0;

/// The field encoding of a `sighashInfo` selecting sighash variant 0, which has no
/// associated data: `sizeSighashInfo = 1` followed by `sighashVariant = 0`.
pub(crate) const SIGHASH_INFO_V0: [u8; 2] = [0x01, SIGHASH_VARIANT_0];

/// The largest value that `zcash_primitives` reads as a `compactSize`, which bounds a
/// `lockboxId`. It is above the [`CompactSizeMessage`] bound.
const MAX_COMPACT_SIZE: u64 = 0x0200_0000;

fn parse(message: &'static str) -> SerializationError {
    SerializationError::Parse(message)
}

// --- envelope ---------------------------------------------------------------

/// An `mValuePoolDeltas` entry, with its value not yet range-checked.
#[derive(Clone, Copy, Debug)]
pub(super) struct RawDelta {
    bundle: BundleId,
    value: i64,
}

/// An `mEffectBundles` or `mAuthBundles` entry, with its payload not yet decoded.
#[derive(Clone, Debug)]
pub(super) struct RawBundle {
    bundle: BundleId,
    data: Vec<u8>,
}

fn read_bundle_id<R: io::Read>(
    reader: &mut ZcashReader<R>,
) -> Result<BundleId, SerializationError> {
    let bundle_type: CompactSizeMessage = reader.read_value()?;
    let variant: CompactSizeMessage = reader.read_value()?;
    Ok((
        u32::try_from(usize::from(bundle_type))?,
        u32::try_from(usize::from(variant))?,
    ))
}

/// Writes a bundle's type and variant, which the encoding and every digest that names a
/// bundle prefix with.
pub(super) fn write_bundle_id<W: io::Write + ?Sized>(
    writer: &mut W,
    bundle: BundleKind,
) -> io::Result<()> {
    let (bundle_type, variant) = bundle.id();
    for id in [bundle_type, variant] {
        // A `u32` fits in the `usize` of every target Zakura builds for.
        CompactSizeMessage::try_from(id as usize)?.zcash_serialize(writer)?;
    }
    Ok(())
}

impl ZcashDeserialize for RawDelta {
    fn zcash_deserialize_from<R: io::Read>(
        reader: &mut ZcashReader<R>,
    ) -> Result<Self, SerializationError> {
        let bundle = read_bundle_id(reader)?;
        let value = reader.read_i64::<LittleEndian>()?;
        if value == 0 {
            return Err(parse("a zero value pool delta must be omitted"));
        }
        Ok(Self { bundle, value })
    }
}

/// A delta is at least a one-byte type, a one-byte variant, and an eight-byte value.
/// A map with more entries than registered bundle types cannot decode, so a longer one
/// is rejected before any entry is read.
impl TrustedPreallocate for RawDelta {
    fn min_serialized_size() -> u64 {
        10
    }

    fn max_allocation() -> u64 {
        MAX_MAP_ENTRIES
    }
}

impl ZcashDeserialize for RawBundle {
    fn zcash_deserialize_from<R: io::Read>(
        reader: &mut ZcashReader<R>,
    ) -> Result<Self, SerializationError> {
        Ok(Self {
            bundle: read_bundle_id(reader)?,
            data: reader.read_value()?,
        })
    }
}

/// A bundle entry is at least a one-byte type, a one-byte variant, and an empty
/// payload's one-byte length. Like [`RawDelta`], a map holds at most one entry per
/// registered bundle type.
impl TrustedPreallocate for RawBundle {
    fn min_serialized_size() -> u64 {
        3
    }

    fn max_allocation() -> u64 {
        MAX_MAP_ENTRIES
    }
}

/// Checks the ZIP 248 parsing rules that relate the entries of the three maps.
///
/// The fourth rule, that every delta is nonzero, is checked as each delta is read.
fn check_parsing_rules(
    deltas: &[RawDelta],
    effects: &[RawBundle],
    auths: &[RawBundle],
) -> Result<(), SerializationError> {
    let maps: [Vec<BundleId>; 3] = [
        deltas.iter().map(|d| d.bundle).collect(),
        effects.iter().map(|b| b.bundle).collect(),
        auths.iter().map(|b| b.bundle).collect(),
    ];

    // Each map has at most one entry per bundle type, in strictly increasing order.
    if maps
        .iter()
        .any(|ids| ids.windows(2).any(|pair| pair[1].0 <= pair[0].0))
    {
        return Err(parse(
            "v7 map entries must be in strictly increasing bundle type order",
        ));
    }

    // All entries for one bundle type use the same variant. With every map sorted, a
    // mismatch shows up as two entries for one type with different variants.
    let mut all: Vec<BundleId> = maps.iter().flatten().copied().collect();
    all.sort_unstable();
    if all
        .windows(2)
        .any(|pair| pair[0].0 == pair[1].0 && pair[0].1 != pair[1].1)
    {
        return Err(parse(
            "v7 entries for one bundle type must use the same variant",
        ));
    }

    // Authorizing data cannot exist without effecting data of the same bundle.
    if auths.iter().any(|auth| {
        effects
            .binary_search_by_key(&auth.bundle.0, |b| b.bundle.0)
            .is_err()
    }) {
        return Err(parse("v7 authorizing data needs effecting data"));
    }

    Ok(())
}

/// Returns the registered bundle that `bundle` identifies, if it is permitted in the map
/// `permitted` selects.
fn registered(
    bundle: BundleId,
    permitted: fn(&Registration) -> bool,
) -> Result<BundleKind, SerializationError> {
    let kind = BundleKind::of(bundle).ok_or(parse("the v7 bundle is not registered"))?;
    if !permitted(&kind.registration()) {
        return Err(parse(
            "the v7 bundle registry does not permit this map entry",
        ));
    }
    Ok(kind)
}

/// The entries of `mEffectBundles` or `mAuthBundles`, by registered bundle.
type BundleMap = Vec<(BundleKind, Vec<u8>)>;

/// Checks that every entry of a bundle map is registered and permitted in that map.
fn registered_map(
    map: Vec<RawBundle>,
    permitted: fn(&Registration) -> bool,
) -> Result<BundleMap, SerializationError> {
    map.into_iter()
        .map(|entry| Ok((registered(entry.bundle, permitted)?, entry.data)))
        .collect()
}

/// Returns the payload of `bundle` in `map`, if the map has an entry for it.
fn payload_of(map: &BundleMap, bundle: BundleKind) -> Option<&[u8]> {
    map.iter()
        .find(|(kind, _)| *kind == bundle)
        .map(|(_, data)| data.as_slice())
}

/// Decodes a recognized bundle payload, which must consume exactly its declared length.
fn decode_payload<T>(
    data: &[u8],
    decode: impl FnOnce(&mut ZcashReader<&mut &[u8]>) -> Result<T, SerializationError>,
) -> Result<T, SerializationError> {
    let mut remaining = data;
    let value = decode(&mut ZcashReader::from_slice(&mut remaining))?;
    if !remaining.is_empty() {
        return Err(parse("trailing bytes in a v7 bundle payload"));
    }
    Ok(value)
}

/// Reads a `sighashInfo` field, requiring it to select sighash variant 0.
fn read_sighash_info_v0<R: io::Read>(
    reader: &mut ZcashReader<R>,
) -> Result<(), SerializationError> {
    let len: CompactSizeMessage = reader.read_value()?;
    if usize::from(len) != 1 || reader.read_u8()? != SIGHASH_VARIANT_0 {
        return Err(parse(
            "v7 signatures must use sighash variant 0 with no associated data",
        ));
    }
    Ok(())
}

/// Reads one signature or script, preceded by its `sighashInfo`, for each of `count`
/// inputs, spends, or actions that were already decoded.
fn read_signed<R: io::Read, T: ZcashDeserialize>(
    reader: &mut ZcashReader<R>,
    count: usize,
) -> Result<Vec<T>, SerializationError> {
    // `count` is the number of items already read from the effecting data, so it is
    // bounded by the input and safe to allocate for.
    let mut signed = Vec::with_capacity(count);
    for _ in 0..count {
        read_sighash_info_v0(reader)?;
        signed.push(reader.read_value()?);
    }
    Ok(signed)
}

/// Decodes the variant byte of a PQ input's `sighashInfo`.
fn pq_sighash_variant_from_byte(byte: u8) -> Option<transparent::PqSighashVariant> {
    use transparent::PqSighashVariant::{Individual, Shared};

    match byte {
        0 => Some(Individual),
        1 => Some(Shared),
        _ => None,
    }
}

/// Reads the `sighashInfo` of a PQ input's authorizing record, which selects sighash
/// variant 0 or 1, each with no associated data.
fn read_pq_sighash_info<R: io::Read>(
    reader: &mut ZcashReader<R>,
) -> Result<transparent::PqSighashVariant, SerializationError> {
    let len: CompactSizeMessage = reader.read_value()?;
    let variant = if usize::from(len) == 1 {
        pq_sighash_variant_from_byte(reader.read_u8()?)
    } else {
        None
    };
    variant.ok_or(parse(
        "v7 PQ inputs must use sighash variant 0 or 1 with no associated data",
    ))
}

/// Reads the authorizing record of each of `count` PQ inputs that were already decoded:
/// its `sighashInfo` and script. Every record selects the same sighash variant, which is
/// returned with the scripts, and is individual when there are no PQ inputs.
fn read_pq_signed<R: io::Read>(
    reader: &mut ZcashReader<R>,
    count: usize,
) -> Result<(Vec<transparent::Script>, transparent::PqSighashVariant), SerializationError> {
    // `count` is the number of PQ inputs already read from the effecting data, so it is
    // bounded by the input and safe to allocate for.
    let mut scripts = Vec::with_capacity(count);
    let mut first_variant = None;
    for _ in 0..count {
        let variant = read_pq_sighash_info(reader)?;
        if *first_variant.get_or_insert(variant) != variant {
            return Err(parse("every v7 PQ input must use the same sighash variant"));
        }
        scripts.push(reader.read_value()?);
    }
    Ok((scripts, first_variant.unwrap_or_default()))
}

// --- decoding ---------------------------------------------------------------

/// Reads a v7 transaction whose `header` field has already been read.
pub(crate) fn read<R: io::Read>(
    reader: &mut ZcashReader<R>,
) -> Result<Transaction, SerializationError> {
    // Denoted as `nVersionGroupId` in the spec.
    if reader.read_u32::<LittleEndian>()? != V7_VERSION_GROUP_ID {
        return Err(parse("expected the v7 version group ID"));
    }
    // Denoted as `nConsensusBranchId` in the spec.
    let network_upgrade = NetworkUpgrade::try_from(reader.read_u32::<LittleEndian>()?)?;
    if network_upgrade < NetworkUpgrade::Nu8 {
        return Err(parse(
            "v7 transaction must have a NU8 or later consensus branch ID",
        ));
    }
    let expiry_height = block::Height(reader.read_u32::<LittleEndian>()?);

    let deltas: Vec<RawDelta> = reader.read_value()?;
    let effects: Vec<RawBundle> = reader.read_value()?;
    let auths: Vec<RawBundle> = reader.read_value()?;
    check_parsing_rules(&deltas, &effects, &auths)?;

    let mut pool_deltas = PoolDeltas::default();
    for delta in &deltas {
        let bundle = registered(delta.bundle, |r| r.value_pool_delta)?;
        *pool_deltas.get_mut(bundle) = delta.value.try_into()?;
    }
    let effects = registered_map(effects, |r| r.effecting)?;
    let auths = registered_map(auths, |r| r.authorizing)?;
    let effect = |bundle| payload_of(&effects, bundle);
    let auth = |bundle| payload_of(&auths, bundle);

    let TransparentBundle {
        lock_time,
        inputs,
        outputs,
        pq_inputs,
        pq_sighash_variant,
        pq_outputs,
    } = match effect(BundleKind::Transparent) {
        Some(effect) => read_transparent(effect, auth(BundleKind::Transparent))?,
        None => TransparentBundle::default(),
    };
    let coinbase = effect(BundleKind::Coinbase)
        .map(|effect| decode_payload(effect, read_coinbase))
        .transpose()?;
    let is_coinbase = coinbase.is_some();
    let sapling_shielded_data = shielded_bundle(
        effect(BundleKind::Sapling),
        auth(BundleKind::Sapling),
        pool_deltas.sapling,
        |effect, auth, value_balance| read_sapling(effect, auth, value_balance, is_coinbase),
    )?;
    let orchard_shielded_data = shielded_bundle(
        effect(BundleKind::Orchard),
        auth(BundleKind::Orchard),
        pool_deltas.orchard,
        |effect, auth, value_balance| read_orchard(effect, auth, value_balance, Pool::Orchard),
    )?;
    // The parsing rules give the Ironwood entries of all three maps one variant, and a
    // balancing value without effecting data is rejected below whatever its variant.
    let ironwood_variant = effects
        .iter()
        .find_map(|(kind, _)| match kind {
            BundleKind::Ironwood(variant) => Some(*variant),
            _ => None,
        })
        .unwrap_or_default();
    let ironwood = Pool::Ironwood(ironwood_variant);
    let ironwood_shielded_data = shielded_bundle(
        effect(ironwood.kind()),
        auth(ironwood.kind()),
        pool_deltas.ironwood,
        |effect, auth, value_balance| read_orchard(effect, auth, value_balance, ironwood),
    )?;

    Ok(Transaction::V7 {
        network_upgrade,
        lock_time: lock_time.unwrap_or_else(LockTime::unlocked),
        expiry_height,
        inputs,
        outputs,
        sapling_shielded_data: sapling_shielded_data.map(Box::new),
        orchard_shielded_data: orchard_shielded_data.map(Box::new),
        ironwood_shielded_data: ironwood_shielded_data.map(Box::new),
        v7_fields: Box::new(V7Fields {
            value_deltas: pool_deltas.unbundled,
            coinbase,
            pq_inputs,
            pq_sighash_variant,
            pq_outputs,
        }),
    })
}

/// Decodes a Sapling, Orchard, or Ironwood bundle, which has both effecting and
/// authorizing data, and whose balancing value is its entry in `mValuePoolDeltas`.
fn shielded_bundle<T>(
    effect: Option<&[u8]>,
    auth: Option<&[u8]>,
    value_balance: Amount<NegativeAllowed>,
    decode: impl FnOnce(&[u8], &[u8], Amount<NegativeAllowed>) -> Result<T, SerializationError>,
) -> Result<Option<T>, SerializationError> {
    match (effect, auth) {
        (Some(effect), Some(auth)) => decode(effect, auth, value_balance).map(Some),
        (Some(_), None) => Err(parse("a v7 shielded bundle needs authorizing data")),
        // The parsing rules already rule out authorizing data without effecting data.
        (None, _) if value_balance == Amount::<NegativeAllowed>::zero() => Ok(None),
        (None, _) => Err(parse(
            "a v7 shielded balancing value needs its effecting bundle",
        )),
    }
}

/// The effecting data of one transparent input: its previous output and sequence
/// number.
pub(super) struct InputEffects {
    outpoint: transparent::OutPoint,
    sequence: u32,
}

impl ZcashDeserialize for InputEffects {
    fn zcash_deserialize_from<R: io::Read>(
        reader: &mut ZcashReader<R>,
    ) -> Result<Self, SerializationError> {
        Ok(Self {
            outpoint: reader.read_value()?,
            sequence: reader.read_u32::<LittleEndian>()?,
        })
    }
}

/// An input's effecting data is a 36-byte previous output and a 4-byte sequence number.
impl TrustedPreallocate for InputEffects {
    fn min_serialized_size() -> u64 {
        40
    }

    fn max_allocation() -> u64 {
        MAX_BLOCK_BYTES / Self::min_serialized_size()
    }
}

/// The legacy and post-quantum (PQ) inputs and outputs of a v7 transparent bundle.
#[derive(Default)]
struct TransparentBundle {
    lock_time: Option<LockTime>,
    inputs: Vec<transparent::Input>,
    outputs: Vec<transparent::Output>,
    pq_inputs: Vec<transparent::PqInput>,
    pq_sighash_variant: transparent::PqSighashVariant,
    pq_outputs: Vec<transparent::PqOutput>,
}

/// Decodes the transparent bundle: its legacy inputs and outputs, then its PQ inputs and
/// outputs. Its authorizing data is present exactly when it spends at least one legacy or
/// PQ input, and holds the legacy inputs' records, then the PQ inputs' records, which all
/// select one sighash variant.
fn read_transparent(
    effect: &[u8],
    auth: Option<&[u8]>,
) -> Result<TransparentBundle, SerializationError> {
    let (input_effects, outputs, pq_input_effects, pq_outputs, lock_time) =
        decode_payload(effect, |reader| {
            let inputs: Vec<InputEffects> = reader.read_value()?;
            let outputs: Vec<transparent::Output> = reader.read_value()?;
            let pq_input_count = read_pq_count(reader, InputEffects::max_allocation())?;
            let pq_inputs = (0..pq_input_count)
                .map(|_| reader.read_value())
                .collect::<Result<Vec<InputEffects>, _>>()?;
            let pq_output_count = read_pq_count(reader, MAX_BLOCK_BYTES / PQ_OUTPUT_BYTES)?;
            let pq_outputs = (0..pq_output_count)
                .map(|_| read_pq_output(reader))
                .collect::<Result<Vec<_>, _>>()?;
            let lock_time = if inputs.is_empty() && pq_inputs.is_empty() {
                None
            } else {
                Some(reader.read_value()?)
            };
            Ok((inputs, outputs, pq_inputs, pq_outputs, lock_time))
        })?;
    if input_effects.is_empty()
        && outputs.is_empty()
        && pq_input_effects.is_empty()
        && pq_outputs.is_empty()
    {
        return Err(parse("an empty v7 transparent bundle must be omitted"));
    }
    let has_inputs = !(input_effects.is_empty() && pq_input_effects.is_empty());
    let (unlock_scripts, (pq_unlock_scripts, pq_sighash_variant)) = match (has_inputs, auth) {
        (false, None) => (Vec::new(), (Vec::new(), Default::default())),
        (true, Some(auth)) => decode_payload(auth, |reader| {
            let legacy = read_signed::<_, transparent::Script>(reader, input_effects.len())?;
            let pq = read_pq_signed(reader, pq_input_effects.len())?;
            Ok((legacy, pq))
        })?,
        (false, Some(_)) => {
            return Err(parse(
                "a v7 transparent bundle without inputs has no authorizing data",
            ))
        }
        (true, None) => {
            return Err(parse(
                "a v7 transparent bundle with inputs needs authorizing data",
            ))
        }
    };
    let inputs = input_effects
        .into_iter()
        .zip(unlock_scripts)
        .map(|(effects, unlock_script)| transparent::Input::PrevOut {
            outpoint: effects.outpoint,
            unlock_script,
            sequence: effects.sequence,
        })
        .collect();
    let pq_inputs = pq_input_effects
        .into_iter()
        .zip(pq_unlock_scripts)
        .map(|(effects, unlock_script)| transparent::PqInput {
            outpoint: effects.outpoint,
            sequence: effects.sequence,
            unlock_script,
        })
        .collect();
    Ok(TransparentBundle {
        lock_time,
        inputs,
        outputs,
        pq_inputs,
        pq_sighash_variant,
        pq_outputs,
    })
}

/// Reads the count of a transparent bundle's PQ inputs or outputs, rejecting a count
/// above `max` before anything is allocated for the list.
fn read_pq_count<R: io::Read>(
    reader: &mut ZcashReader<R>,
    max: u64,
) -> Result<usize, SerializationError> {
    let count: CompactSizeMessage = reader.read_value()?;
    let count = usize::from(count);
    if u64::try_from(count)? > max {
        return Err(parse("too many v7 post-quantum inputs or outputs"));
    }
    Ok(count)
}

/// Reads one PQ output: its value, `(format, scheme)` header, and commitment. A header
/// that selects no defined parameter set does not decode.
fn read_pq_output<R: io::Read>(
    reader: &mut ZcashReader<R>,
) -> Result<transparent::PqOutput, SerializationError> {
    let value: Amount<NonNegative> = reader.read_value()?;
    let format = reader.read_u8()?;
    let scheme = reader.read_u8()?;
    let parameters = transparent::PqParameters::from_header(format, scheme).ok_or(parse(
        "a v7 PQ output selects an undefined format and scheme",
    ))?;
    let mut commitment = [0; transparent::PQ_COMMITMENT_BYTES];
    reader.read_exact(&mut commitment)?;
    Ok(transparent::PqOutput {
        value,
        lock: transparent::PqLock {
            parameters,
            commitment,
        },
    })
}

/// The encoded size of a PQ output, for bounding the output count.
// `usize` to `u64` is lossless on every target Zakura builds for.
const PQ_OUTPUT_BYTES: u64 = transparent::PQ_OUTPUT_BYTES as u64;

fn read_coinbase(
    reader: &mut ZcashReader<&mut &[u8]>,
) -> Result<CoinbaseBundle, SerializationError> {
    let height = block::Height(reader.read_u32::<LittleEndian>()?);
    let block_subsidy: Amount<NonNegative> = reader.read_value()?;
    let deposit_count: CompactSizeMessage = reader.read_value()?;
    // Each entry is read before it is stored, so a large count allocates nothing.
    let mut lockbox_deposits = Vec::new();
    for _ in 0..usize::from(deposit_count) {
        let lockbox_id = u64::from(reader.read_value::<CompactSize64>()?);
        if lockbox_id > MAX_COMPACT_SIZE {
            return Err(parse("a lockboxId is above MAX_COMPACT_SIZE"));
        }
        lockbox_deposits.push(LockboxDeposit {
            lockbox_id: LockboxId::new(u32::try_from(lockbox_id)?),
            value: reader.read_value()?,
        });
    }
    let coinbase_data_len: CompactSizeMessage = reader.read_value()?;
    // Check the length before reading the data, so a long one allocates nothing.
    if usize::from(coinbase_data_len) > MAX_COINBASE_DATA_LEN {
        return Err(coinbase_error(CoinbaseError::CoinbaseDataTooLong));
    }
    let coinbase_data = reader.read_bytes(coinbase_data_len.into())?;
    let signal_count: CompactSizeMessage = reader.read_value()?;
    let signal_bytes = reader.read_bytes(usize::from(signal_count).saturating_mul(2))?;
    let miner_poll = if signal_bytes.is_empty() {
        None
    } else {
        let signals = signal_bytes
            .as_chunks::<2>()
            .0
            .iter()
            .map(|&[signal_code, level_of_support]| MinerSignal {
                signal_code,
                level_of_support,
            })
            .collect();
        let mut poll_digest = [0; 16];
        reader.read_exact(&mut poll_digest)?;
        Some(MinerPoll::new(signals, poll_digest).map_err(coinbase_error)?)
    };
    CoinbaseBundle::new(
        height,
        block_subsidy,
        lockbox_deposits,
        coinbase_data,
        miner_poll,
    )
    .map_err(coinbase_error)
}

fn coinbase_error(error: CoinbaseError) -> SerializationError {
    parse(error.message())
}

/// Decodes a v7 Sapling bundle from its effecting and authorizing payloads.
///
/// A coinbase transaction's spends are rejected before they are allocated, as for v5
/// and v6 transactions (GHSA-rgwx-8r98-p34c).
fn read_sapling(
    effect: &[u8],
    auth: &[u8],
    value_balance: Amount<NegativeAllowed>,
    is_coinbase: bool,
) -> Result<sapling::ShieldedData<sapling::SharedAnchor>, SerializationError> {
    let (spend_prefixes, output_prefixes) = decode_payload(effect, |reader| {
        let spend_count: CompactSizeMessage = reader.read_value()?;
        // # Consensus
        //
        // > A coinbase transaction MUST NOT have any Spend descriptions.
        //
        // <https://zips.z.cash/protocol/protocol.pdf#txnconsensus>
        if is_coinbase && usize::from(spend_count) > 0 {
            return Err(parse("coinbase transaction must not have Sapling spends"));
        }
        let spends: Vec<sapling::SpendPrefixInTransactionV5> =
            reader.read_external_count(spend_count.into())?;
        let outputs: Vec<sapling::OutputPrefixInTransactionV5> = reader.read_value()?;
        Ok((spends, outputs))
    })?;
    if spend_prefixes.is_empty() && output_prefixes.is_empty() {
        return Err(parse("an empty v7 Sapling bundle must be omitted"));
    }
    let (shared_anchor, spend_proofs, spend_sigs, output_proofs, binding_sig) =
        decode_payload(auth, |reader| {
            let shared_anchor: Option<sapling::tree::Root> = if spend_prefixes.is_empty() {
                None
            } else {
                Some(reader.read_value()?)
            };
            let spend_proofs: Vec<Groth16Proof> =
                reader.read_external_count(spend_prefixes.len())?;
            let spend_sigs: Vec<redjubjub::Signature<redjubjub::SpendAuth>> =
                read_signed(reader, spend_prefixes.len())?;
            let output_proofs: Vec<Groth16Proof> =
                reader.read_external_count(output_prefixes.len())?;
            read_sighash_info_v0(reader)?;
            let binding_sig = reader.read_64_bytes()?.into();
            Ok((
                shared_anchor,
                spend_proofs,
                spend_sigs,
                output_proofs,
                binding_sig,
            ))
        })?;

    let spends: Vec<_> = spend_prefixes
        .into_iter()
        .zip(spend_proofs)
        .zip(spend_sigs)
        .map(|((prefix, proof), sig)| {
            sapling::Spend::<sapling::SharedAnchor>::from_v5_parts(prefix, proof, sig)
        })
        .collect();
    let outputs: Vec<_> = output_prefixes
        .into_iter()
        .zip(output_proofs)
        .map(|(prefix, proof)| sapling::Output::from_v5_parts(prefix, proof))
        .collect();
    let transfers = match shared_anchor {
        Some(shared_anchor) => sapling::TransferData::SpendsAndMaybeOutputs {
            shared_anchor,
            spends: spends.try_into()?,
            maybe_outputs: outputs,
        },
        None => sapling::TransferData::JustOutputs {
            outputs: outputs.try_into()?,
        },
    };
    Ok(sapling::ShieldedData {
        value_balance,
        transfers,
        binding_sig,
    })
}

/// The pool an Orchard-protocol bundle acts on, which fixes its flag grammar, and for
/// the Ironwood pool the variant that encodes the bundle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Pool {
    Orchard,
    Ironwood(IronwoodVariant),
}

impl Pool {
    /// The bundle, with its variant, that acts on this pool.
    pub(super) fn kind(self) -> BundleKind {
        match self {
            Pool::Orchard => BundleKind::Orchard,
            Pool::Ironwood(variant) => BundleKind::Ironwood(variant),
        }
    }

    /// The flag bits a bundle of this pool may set. `enableCrossAddress` must be 0 in an
    /// Orchard bundle (ZIP 2006) and is unrestricted in an Ironwood bundle.
    fn allowed_flag_bits(self) -> u8 {
        orchard_allowed_flag_bits(matches!(self, Pool::Ironwood(_)))
    }
}

impl<'a> V7Ref<'a> {
    /// Returns the Orchard and Ironwood bundles that the transaction has, in bundle type
    /// order, with the pool each acts on and the variant that encodes it.
    pub(super) fn orchard_protocol_bundles(
        &self,
    ) -> impl Iterator<Item = (Pool, &'a orchard::ShieldedData)> {
        [
            self.orchard.map(|bundle| (Pool::Orchard, bundle)),
            self.ironwood
                .map(|bundle| (Pool::Ironwood(IronwoodVariant::of(bundle)), bundle)),
        ]
        .into_iter()
        .flatten()
    }
}

/// Decodes a v7 Orchard or Ironwood bundle from its effecting and authorizing payloads.
///
/// The effecting data of the opaque payload variant of the Ironwood bundle ends with one
/// `opaquePayloadLen` and one opaque payload of that length per action, with no count of its
/// own.
fn read_orchard(
    effect: &[u8],
    auth: &[u8],
    value_balance: Amount<NegativeAllowed>,
    pool: Pool,
) -> Result<orchard::ShieldedData, SerializationError> {
    let (actions, flags, opaque_payloads) = decode_payload(effect, |reader| {
        // The actions' points are decompressed together once the whole list is read.
        let encodings: Vec<orchard::ActionEncoding> = reader.read_value()?;
        let actions = orchard::ActionEncoding::decompress(encodings)?;
        if actions.is_empty() {
            return Err(parse("an empty v7 Orchard-protocol bundle must be omitted"));
        }
        let bits = reader.read_u8()?;
        if bits & !pool.allowed_flag_bits() != 0 {
            return Err(parse("invalid reserved orchard flags"));
        }
        let opaque_payloads = match pool {
            Pool::Ironwood(IronwoodVariant::OpaquePayloads) => Some(
                orchard::OpaquePayloads::read_for_actions(reader, actions.len())?,
            ),
            Pool::Orchard | Pool::Ironwood(IronwoodVariant::Base) => None,
        };
        Ok((
            actions,
            orchard::Flags::from_bits_retain(bits),
            opaque_payloads,
        ))
    })?;
    let (shared_anchor, proof, sigs, binding_sig) = decode_payload(auth, |reader| {
        let shared_anchor: orchard::tree::Root = reader.read_value()?;
        let proof: Halo2Proof = reader.read_value()?;
        if proof.0.len() != orchard::shielded_data::expected_proof_size(actions.len()) {
            return Err(SerializationError::NonCanonicalShieldedProofSize);
        }
        let sigs: Vec<Signature<SpendAuth>> = read_signed(reader, actions.len())?;
        read_sighash_info_v0(reader)?;
        let binding_sig: Signature<Binding> = reader.read_value()?;
        Ok((shared_anchor, proof, sigs, binding_sig))
    })?;
    let actions: AtLeastOne<orchard::AuthorizedAction> = actions
        .into_iter()
        .zip(sigs)
        .map(|(action, sig)| orchard::AuthorizedAction::from_parts(action, sig))
        .collect::<Vec<_>>()
        .try_into()?;
    let bundle = orchard::ShieldedData::new(
        flags,
        value_balance,
        shared_anchor,
        proof,
        actions,
        binding_sig,
    );
    match opaque_payloads {
        None => Ok(bundle),
        Some(opaque_payloads) => bundle
            .with_opaque_payloads(opaque_payloads)
            .map_err(|_| parse("an Ironwood bundle needs exactly one opaque payload per action")),
    }
}

// --- encoding ---------------------------------------------------------------

/// Writes a v7 transaction after its `header` field.
pub(crate) fn write<W: io::Write + ?Sized>(tx: &V7Ref<'_>, writer: &mut W) -> io::Result<()> {
    if tx.network_upgrade < NetworkUpgrade::Nu8 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "v7 transaction must have a NU8 or later consensus branch ID",
        ));
    }

    writer.write_u32::<LittleEndian>(V7_VERSION_GROUP_ID)?;
    writer.write_u32::<LittleEndian>(u32::from(tx.network_upgrade.branch_id().ok_or_else(
        || io::Error::new(io::ErrorKind::InvalidData, "NU8 has no consensus branch ID"),
    )?))?;
    writer.write_u32::<LittleEndian>(tx.expiry_height.0)?;

    let deltas = tx.pool_deltas().nonzero(tx.ironwood_variant());
    CompactSizeMessage::try_from(deltas.len())?.zcash_serialize(writer)?;
    for (bundle, value) in deltas {
        write_bundle_id(writer, bundle)?;
        writer.write_i64::<LittleEndian>(value.zatoshis())?;
    }

    tx.write_bundle_maps(writer)
}

/// Returns the exact serialized byte length of `tx` after its 4-byte `header` field,
/// without allocating intermediate payload buffers.
pub(crate) fn serialized_size_after_header(tx: &V7Ref<'_>) -> io::Result<usize> {
    if tx.network_upgrade < NetworkUpgrade::Nu8 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "v7 transaction must have a NU8 or later consensus branch ID",
        ));
    }
    if tx.network_upgrade.branch_id().is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "NU8 has no consensus branch ID",
        ));
    }

    let mut size = FakeWriter(0);
    // version_group_id (4) + consensus_branch_id (4) + expiry_height (4).
    size.0 += 12;

    let deltas = tx.pool_deltas().nonzero(tx.ironwood_variant());
    CompactSizeMessage::try_from(deltas.len())?.zcash_serialize(&mut size)?;
    for (bundle, _) in deltas {
        write_bundle_id(&mut size, bundle)?;
        size.0 += 8;
    }

    let mut effects_count = 0usize;
    let mut auths_count = 0usize;
    let mut measure_entry = |bundle: BundleKind,
                             count: &mut usize,
                             write_fn: &mut dyn FnMut(&mut FakeWriter) -> io::Result<()>|
     -> io::Result<()> {
        *count += 1;
        write_bundle_id(&mut size, bundle)?;
        let mut payload_size = FakeWriter(0);
        write_fn(&mut payload_size)?;
        CompactSizeMessage::try_from(payload_size.0)?.zcash_serialize(&mut size)?;
        size.0 += payload_size.0;
        Ok(())
    };

    if tx.has_transparent_effects() {
        measure_entry(BundleKind::Transparent, &mut effects_count, &mut |w| {
            tx.write_transparent_effects(w)?;
            tx.write_pq_effects(w)?;
            if tx.has_transparent_auth() {
                tx.lock_time.zcash_serialize(w)?;
            }
            Ok(())
        })?;
        if tx.has_transparent_auth() {
            measure_entry(BundleKind::Transparent, &mut auths_count, &mut |w| {
                tx.write_transparent_auth(w)?;
                tx.write_pq_auth(w)
            })?;
        }
    }
    if let Some(coinbase) = &tx.fields.coinbase {
        measure_entry(BundleKind::Coinbase, &mut effects_count, &mut |w| {
            write_coinbase(coinbase, w)
        })?;
    }
    if let Some(sapling) = tx.sapling {
        measure_entry(BundleKind::Sapling, &mut effects_count, &mut |w| {
            write_sapling_effects(sapling, w)
        })?;
        measure_entry(BundleKind::Sapling, &mut auths_count, &mut |w| {
            write_sapling_auth(sapling, w)
        })?;
    }
    for (pool, data) in tx.orchard_protocol_bundles() {
        measure_entry(pool.kind(), &mut effects_count, &mut |w| {
            write_orchard_effects(data, pool, w)
        })?;
        measure_entry(pool.kind(), &mut auths_count, &mut |w| {
            write_orchard_auth(data, w)
        })?;
    }

    CompactSizeMessage::try_from(effects_count)?.zcash_serialize(&mut size)?;
    CompactSizeMessage::try_from(auths_count)?.zcash_serialize(&mut size)?;
    Ok(size.0)
}

/// Adapts `&mut W` (for `W: io::Write + ?Sized`) into a `Sized` `io::Write` so a
/// single payload encoder can measure with [`FakeWriter`] and then stream directly
/// to `writer` without allocating an intermediate `Vec<u8>`.
struct WriteRef<'a, W: io::Write + ?Sized>(&'a mut W);

impl<W: io::Write + ?Sized> io::Write for WriteRef<'_, W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

fn write_framed_bundle<W: io::Write + ?Sized>(
    writer: &mut W,
    bundle: BundleKind,
    write_payload: impl Fn(&mut dyn io::Write) -> io::Result<()>,
) -> io::Result<()> {
    let mut payload_size = FakeWriter(0);
    write_payload(&mut payload_size)?;
    write_bundle_id(writer, bundle)?;
    CompactSizeMessage::try_from(payload_size.0)?.zcash_serialize(writer)?;
    let mut out = WriteRef(writer);
    write_payload(&mut out)
}

impl V7Ref<'_> {
    /// Writes `mEffectBundles` and `mAuthBundles` directly to `writer` without
    /// buffering full bundle payloads in temporary `Vec<u8>` allocations.
    fn write_bundle_maps<W: io::Write + ?Sized>(&self, writer: &mut W) -> io::Result<()> {
        let orchard_len =
            usize::from(self.orchard.is_some()) + usize::from(self.ironwood.is_some());
        let has_transparent_effects = self.has_transparent_effects();
        let has_transparent_auth = has_transparent_effects && self.has_transparent_auth();

        let effects_len = usize::from(has_transparent_effects)
            + usize::from(self.fields.coinbase.is_some())
            + usize::from(self.sapling.is_some())
            + orchard_len;
        CompactSizeMessage::try_from(effects_len)?.zcash_serialize(writer)?;
        if has_transparent_effects {
            write_framed_bundle(writer, BundleKind::Transparent, |w| {
                self.write_transparent_effects(w)?;
                self.write_pq_effects(w)?;
                if self.has_transparent_auth() {
                    self.lock_time.zcash_serialize(w)?;
                }
                Ok(())
            })?;
        }
        if let Some(coinbase) = &self.fields.coinbase {
            write_framed_bundle(writer, BundleKind::Coinbase, |w| {
                write_coinbase(coinbase, w)
            })?;
        }
        if let Some(sapling) = self.sapling {
            write_framed_bundle(writer, BundleKind::Sapling, |w| {
                write_sapling_effects(sapling, w)
            })?;
        }
        for (pool, data) in self.orchard_protocol_bundles() {
            write_framed_bundle(writer, pool.kind(), |w| {
                write_orchard_effects(data, pool, w)
            })?;
        }

        let auths_len =
            usize::from(has_transparent_auth) + usize::from(self.sapling.is_some()) + orchard_len;
        CompactSizeMessage::try_from(auths_len)?.zcash_serialize(writer)?;
        if has_transparent_auth {
            write_framed_bundle(writer, BundleKind::Transparent, |w| {
                self.write_transparent_auth(w)?;
                self.write_pq_auth(w)
            })?;
        }
        if let Some(sapling) = self.sapling {
            write_framed_bundle(writer, BundleKind::Sapling, |w| {
                write_sapling_auth(sapling, w)
            })?;
        }
        for (pool, data) in self.orchard_protocol_bundles() {
            write_framed_bundle(writer, pool.kind(), |w| write_orchard_auth(data, w))?;
        }

        Ok(())
    }

    /// Writes the legacy part of the transparent effecting data: each legacy input's
    /// previous output and sequence number, and the legacy outputs.
    pub(super) fn write_transparent_effects<W: io::Write + ?Sized>(
        &self,
        writer: &mut W,
    ) -> io::Result<()> {
        CompactSizeMessage::try_from(self.inputs.len())?.zcash_serialize(writer)?;
        for input in self.inputs {
            let (outpoint, sequence) = prevout_input(input)?;
            outpoint.zcash_serialize(writer)?;
            writer.write_u32::<LittleEndian>(sequence)?;
        }
        CompactSizeMessage::try_from(self.outputs.len())?.zcash_serialize(writer)?;
        for output in self.outputs {
            output.zcash_serialize(writer)?;
        }
        Ok(())
    }

    /// Writes the legacy part of the transparent authorizing data: each legacy input's
    /// `sighashInfo` and script, which `transparent_auth_digest` hashes as they are
    /// encoded.
    pub(super) fn write_transparent_auth<W: io::Write + ?Sized>(
        &self,
        writer: &mut W,
    ) -> io::Result<()> {
        for input in self.inputs {
            let transparent::Input::PrevOut { unlock_script, .. } = input else {
                return Err(coinbase_input());
            };
            writer.write_all(&SIGHASH_INFO_V0)?;
            unlock_script.zcash_serialize(writer)?;
        }
        Ok(())
    }

    /// Writes the post-quantum (PQ) part of the transparent effecting data, which follows
    /// the legacy part and which `pq_effects_digest` hashes as it is encoded: the PQ input
    /// count, each PQ input's previous output and sequence number, the PQ output count,
    /// and each PQ output's value, format, scheme, and commitment. A transaction without
    /// PQ inputs or outputs writes the two zero counts.
    pub(super) fn write_pq_effects<W: io::Write + ?Sized>(&self, writer: &mut W) -> io::Result<()> {
        CompactSizeMessage::try_from(self.fields.pq_inputs.len())?.zcash_serialize(writer)?;
        for input in &self.fields.pq_inputs {
            input.outpoint.zcash_serialize(writer)?;
            writer.write_u32::<LittleEndian>(input.sequence)?;
        }
        CompactSizeMessage::try_from(self.fields.pq_outputs.len())?.zcash_serialize(writer)?;
        for output in &self.fields.pq_outputs {
            write_pq_output(output, writer)?;
        }
        Ok(())
    }

    /// Writes the PQ part of the transparent authorizing data, which follows the legacy
    /// part and which `pq_auth_digest` hashes as it is encoded: each PQ input's
    /// `sighashInfo` and script, with no count, since the effecting data gives it. Every
    /// `sighashInfo` selects the transaction's PQ sighash variant with no associated data.
    pub(super) fn write_pq_auth<W: io::Write + ?Sized>(&self, writer: &mut W) -> io::Result<()> {
        let sighash_info = [0x01, self.fields.pq_sighash_variant.variant_byte()];
        for input in &self.fields.pq_inputs {
            writer.write_all(&sighash_info)?;
            input.unlock_script.zcash_serialize(writer)?;
        }
        Ok(())
    }
}

/// Returns a v7 input's previous output and sequence number. A v7 transaction has no
/// coinbase input: its coinbase bundle replaces it.
pub(super) fn prevout_input(
    input: &transparent::Input,
) -> io::Result<(&transparent::OutPoint, u32)> {
    match input {
        transparent::Input::PrevOut {
            outpoint, sequence, ..
        } => Ok((outpoint, *sequence)),
        transparent::Input::Coinbase { .. } => Err(coinbase_input()),
    }
}

/// Writes a PQ output as the effecting data encodes it: its value (8-byte little-endian),
/// format, scheme and commitment. S.4b hashes each spent PQ coin in this encoding.
pub(super) fn write_pq_output<W: io::Write + ?Sized>(
    output: &transparent::PqOutput,
    writer: &mut W,
) -> io::Result<()> {
    output.value.zcash_serialize(&mut *writer)?;
    writer.write_all(&[
        output.lock.parameters.format(),
        output.lock.parameters.scheme(),
    ])?;
    writer.write_all(&output.lock.commitment)
}

fn coinbase_input() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "a v7 transaction has no coinbase input",
    )
}

/// Writes the coinbase effecting data, which `coinbase_effects_digest` hashes exactly.
pub(super) fn write_coinbase<W: io::Write + ?Sized>(
    coinbase: &CoinbaseBundle,
    writer: &mut W,
) -> io::Result<()> {
    writer.write_u32::<LittleEndian>(coinbase.height().0)?;
    coinbase.block_subsidy().zcash_serialize(writer)?;
    let lockbox_deposits = coinbase.lockbox_deposits();
    CompactSizeMessage::try_from(lockbox_deposits.len())?.zcash_serialize(writer)?;
    for deposit in lockbox_deposits {
        CompactSize64::from(u64::from(deposit.lockbox_id.id())).zcash_serialize(writer)?;
        deposit.value.zcash_serialize(writer)?;
    }
    let coinbase_data = coinbase.coinbase_data();
    CompactSizeMessage::try_from(coinbase_data.len())?.zcash_serialize(writer)?;
    writer.write_all(coinbase_data)?;
    match coinbase.miner_poll() {
        None => CompactSizeMessage::try_from(0)?.zcash_serialize(writer),
        Some(poll) => {
            CompactSizeMessage::try_from(poll.signals().len())?.zcash_serialize(writer)?;
            for signal in poll.signals() {
                writer.write_all(&[signal.signal_code, signal.level_of_support])?;
            }
            writer.write_all(poll.poll_digest())
        }
    }
}

fn write_sapling_effects<W: io::Write + ?Sized>(
    sapling: &sapling::ShieldedData<sapling::SharedAnchor>,
    writer: &mut W,
) -> io::Result<()> {
    CompactSizeMessage::try_from(sapling.spends().count())?.zcash_serialize(writer)?;
    for spend in sapling.spends() {
        spend.zcash_serialize_v5_prefix(writer)?;
    }
    CompactSizeMessage::try_from(sapling.outputs().count())?.zcash_serialize(writer)?;
    for output in sapling.outputs() {
        output.zcash_serialize_v5_prefix(writer)?;
    }
    Ok(())
}

/// Writes the Sapling authorizing data, which `sapling_auth_digest` hashes exactly.
pub(super) fn write_sapling_auth<W: io::Write + ?Sized>(
    sapling: &sapling::ShieldedData<sapling::SharedAnchor>,
    writer: &mut W,
) -> io::Result<()> {
    if let Some(shared_anchor) = sapling.shared_anchor() {
        writer.write_all(&<[u8; 32]>::from(shared_anchor))?;
    }
    for spend in sapling.spends() {
        spend.zkproof.zcash_serialize(writer)?;
    }
    for spend in sapling.spends() {
        writer.write_all(&SIGHASH_INFO_V0)?;
        spend.spend_auth_sig.zcash_serialize(writer)?;
    }
    for output in sapling.outputs() {
        output.zkproof.zcash_serialize(writer)?;
    }
    writer.write_all(&SIGHASH_INFO_V0)?;
    writer.write_all(&<[u8; 64]>::from(sapling.binding_sig))
}

fn write_orchard_effects<W: io::Write + ?Sized>(
    bundle: &orchard::ShieldedData,
    pool: Pool,
    writer: &mut W,
) -> io::Result<()> {
    CompactSizeMessage::try_from(bundle.actions.len())?.zcash_serialize(writer)?;
    for authorized_action in bundle.actions.iter() {
        authorized_action.action.zcash_serialize(writer)?;
    }
    if bundle.flags.bits() & !pool.allowed_flag_bits() != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid reserved orchard flags",
        ));
    }
    writer.write_u8(bundle.flags.bits())?;
    match (pool, bundle.opaque_payloads()) {
        (_, None) => Ok(()),
        (Pool::Ironwood(IronwoodVariant::OpaquePayloads), Some(opaque_payloads))
            if bundle.opaque_payloads_match_actions() =>
        {
            opaque_payloads.zcash_serialize(&mut *writer)
        }
        (Pool::Ironwood(IronwoodVariant::OpaquePayloads), Some(_)) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "an Ironwood bundle needs exactly one opaque payload per action",
        )),
        (_, Some(_)) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "only the Ironwood bundle encodes opaque payloads",
        )),
    }
}

fn write_orchard_auth<W: io::Write + ?Sized>(
    bundle: &orchard::ShieldedData,
    writer: &mut W,
) -> io::Result<()> {
    bundle.shared_anchor.zcash_serialize(writer)?;
    bundle.proof.zcash_serialize(writer)?;
    for authorized_action in bundle.actions.iter() {
        writer.write_all(&SIGHASH_INFO_V0)?;
        authorized_action.spend_auth_sig.zcash_serialize(writer)?;
    }
    writer.write_all(&SIGHASH_INFO_V0)?;
    bundle.binding_sig.zcash_serialize(writer)
}

// --- zero-allocation boundary scanner ---------------------------------------

/// Result of scanning the outer ZIP 248 envelope of one serialized v7 transaction.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum V7TxScan {
    /// Complete v7 transaction consuming `len` bytes starting at `start`.
    Complete(usize),
    /// Valid v7 envelope prefix, but the transaction extends past `limit`.
    Incomplete,
    /// Not a canonical v7 envelope (e.g., v1–v6 or malformed); caller must use
    /// the full canonical parser.
    Fallback,
}

/// Cursor over fixed-size part slices `[start..limit]` with zero heap allocations.
struct PartCursor<'a> {
    parts: &'a [&'a [u8]],
    part_len: usize,
    pos: usize,
    limit: usize,
}

impl<'a> PartCursor<'a> {
    fn new(parts: &'a [&'a [u8]], part_len: usize, start: usize, limit: usize) -> Self {
        Self {
            parts,
            part_len,
            pos: start,
            limit,
        }
    }

    fn remaining(&self) -> usize {
        self.limit.saturating_sub(self.pos)
    }

    fn read_u8(&mut self) -> Result<u8, V7TxScan> {
        if self.pos >= self.limit {
            return Err(V7TxScan::Incomplete);
        }
        let part = self
            .parts
            .get(self.pos / self.part_len)
            .ok_or(V7TxScan::Fallback)?;
        let byte = *part
            .get(self.pos % self.part_len)
            .ok_or(V7TxScan::Fallback)?;
        self.pos += 1;
        Ok(byte)
    }

    fn read_exact_array<const N: usize>(&mut self) -> Result<[u8; N], V7TxScan> {
        if self.remaining() < N {
            return Err(V7TxScan::Incomplete);
        }
        let part_idx = self.pos / self.part_len;
        let offset = self.pos % self.part_len;
        let part = self.parts.get(part_idx).ok_or(V7TxScan::Fallback)?;
        if let Some(slice) = part.get(offset..offset + N) {
            let mut out = [0u8; N];
            out.copy_from_slice(slice);
            self.pos += N;
            return Ok(out);
        }
        let mut out = [0u8; N];
        for slot in &mut out {
            *slot = self.read_u8()?;
        }
        Ok(out)
    }

    fn skip(&mut self, len: usize) -> Result<(), V7TxScan> {
        let next = self.pos.checked_add(len).ok_or(V7TxScan::Fallback)?;
        if next > self.limit {
            return Err(V7TxScan::Incomplete);
        }
        self.pos = next;
        Ok(())
    }

    /// Reads a canonical Bitcoin/Zcash `CompactSizeMessage` (`<= MAX_BLOCK_BYTES`).
    fn read_compact_size(&mut self) -> Result<usize, V7TxScan> {
        let first = self.read_u8()?;
        let val: u64 = match first {
            0x00..=0xfc => u64::from(first),
            0xfd => {
                let v = u64::from(u16::from_le_bytes(self.read_exact_array::<2>()?));
                if v < 0xfd {
                    return Err(V7TxScan::Fallback);
                }
                v
            }
            0xfe => {
                let v = u64::from(u32::from_le_bytes(self.read_exact_array::<4>()?));
                if v <= 0xffff {
                    return Err(V7TxScan::Fallback);
                }
                v
            }
            0xff => {
                let v = u64::from_le_bytes(self.read_exact_array::<8>()?);
                if v <= 0xffff_ffff {
                    return Err(V7TxScan::Fallback);
                }
                v
            }
        };
        if val > MAX_BLOCK_BYTES {
            return Err(V7TxScan::Fallback);
        }
        usize::try_from(val).map_err(|_| V7TxScan::Fallback)
    }
}

/// Scans the outer ZIP 248 envelope of one v7 transaction starting at byte `start`
/// across fixed-size `part_len` chunks up to `limit`, skipping bundle payloads in O(1).
///
/// Any non-v7 header, unknown version group ID, oversized map, or transaction
/// exceeding `MAX_TRANSACTION_BYTES` returns [`V7TxScan::Fallback`]. A valid prefix
/// truncated at `limit` returns [`V7TxScan::Incomplete`].
pub fn scan_v7_tx_len_slices(
    parts: &[&[u8]],
    part_len: usize,
    start: usize,
    limit: usize,
) -> V7TxScan {
    const V7_HEADER: u32 = (1 << 31) | zcash_protocol::constants::V7_TX_VERSION;
    if part_len == 0 || start >= limit {
        return V7TxScan::Incomplete;
    }
    let mut cur = PartCursor::new(parts, part_len, start, limit);
    let mut step = || -> Result<usize, V7TxScan> {
        let header = u32::from_le_bytes(cur.read_exact_array::<4>()?);
        if header != V7_HEADER {
            return Err(V7TxScan::Fallback);
        }
        let vgid = u32::from_le_bytes(cur.read_exact_array::<4>()?);
        if vgid != V7_VERSION_GROUP_ID {
            return Err(V7TxScan::Fallback);
        }
        // consensus_branch_id (4) + expiry_height (4)
        cur.skip(8)?;

        // mValuePoolDeltas: count + (bundle_type, variant, i64)
        let n_deltas = cur.read_compact_size()?;
        if (n_deltas as u64) > MAX_MAP_ENTRIES {
            return Err(V7TxScan::Fallback);
        }
        for _ in 0..n_deltas {
            let _ = cur.read_compact_size()?;
            let _ = cur.read_compact_size()?;
            cur.skip(8)?;
        }

        // mEffectBundles and mAuthBundles: count + (bundle_type, variant, len, payload)
        for _ in 0..2 {
            let n_bundles = cur.read_compact_size()?;
            if (n_bundles as u64) > MAX_MAP_ENTRIES {
                return Err(V7TxScan::Fallback);
            }
            for _ in 0..n_bundles {
                let _ = cur.read_compact_size()?;
                let _ = cur.read_compact_size()?;
                let payload_len = cur.read_compact_size()?;
                if (payload_len as u64) > crate::transaction::MAX_TRANSACTION_BYTES {
                    return Err(V7TxScan::Fallback);
                }
                cur.skip(payload_len)?;
            }
        }

        let len = cur.pos.saturating_sub(start);
        if len == 0 || (len as u64) > crate::transaction::MAX_TRANSACTION_BYTES {
            return Err(V7TxScan::Fallback);
        }
        Ok(len)
    };
    match step() {
        Ok(len) => V7TxScan::Complete(len),
        Err(status) => status,
    }
}

/// Scans one v7 transaction envelope from a contiguous byte slice.
pub fn scan_v7_tx_len_bytes(bytes: &[u8]) -> V7TxScan {
    if bytes.is_empty() {
        return V7TxScan::Incomplete;
    }
    let parts = [bytes];
    scan_v7_tx_len_slices(&parts, bytes.len(), 0, bytes.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        block::Height,
        parameters::NetworkUpgrade,
        serialization::{ZcashDeserialize, ZcashSerialize},
        transaction::{
            v7::{V7Fields, ValueDeltas},
            Hash, LockTime, Transaction, UnminedTx,
        },
        transparent::{self, Output, PqInput, PqLock, PqOutput, PqParameters, Script},
    };

    fn sample_v7_tx(tag: u8, payload_len: usize) -> Transaction {
        let mut unlock = vec![0x4c, 0x01, tag];
        unlock.resize(payload_len.max(8), tag);
        Transaction::V7 {
            network_upgrade: NetworkUpgrade::Nu8,
            inputs: Vec::new(),
            outputs: vec![Output {
                value: 10_000u64.try_into().unwrap(),
                lock_script: Script::new(&[0x51]),
            }],
            lock_time: LockTime::unlocked(),
            expiry_height: Height(500),
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
            v7_fields: Box::new(V7Fields {
                value_deltas: ValueDeltas {
                    transparent: 1_000.try_into().unwrap(),
                    fee: (-1_000).try_into().unwrap(),
                    ..ValueDeltas::default()
                },
                coinbase: None,
                pq_inputs: vec![PqInput {
                    outpoint: transparent::OutPoint {
                        hash: Hash([tag; 32]),
                        index: 0,
                    },
                    sequence: 0,
                    unlock_script: Script::new(&unlock),
                }],
                pq_sighash_variant: transparent::PqSighashVariant::Individual,
                pq_outputs: vec![PqOutput {
                    value: 9_000u64.try_into().unwrap(),
                    lock: PqLock {
                        parameters: PqParameters::from(zcash_transparent::pq::ParameterSet::Bonsai),
                        commitment: [tag; 32],
                    },
                }],
            }),
        }
    }

    #[test]
    fn scan_v7_tx_matches_canonical_across_arbitrary_part_splits() {
        let txs = [
            sample_v7_tx(1, 32),
            sample_v7_tx(2, 300),
            sample_v7_tx(3, 8192),
        ];
        let mut concat = Vec::new();
        let mut expected_lens = Vec::new();
        for tx in &txs {
            let bytes = tx.zcash_serialize_to_vec().unwrap();
            assert_eq!(scan_v7_tx_len_bytes(&bytes), V7TxScan::Complete(bytes.len()));
            // Verify UnminedTx::from_parsed matches UnminedTx::from identically.
            let parsed = Transaction::zcash_deserialize(&mut bytes.as_slice()).unwrap();
            let canonical = UnminedTx::from(parsed.clone());
            let fast = UnminedTx::from_parsed(parsed, bytes.len());
            assert_eq!(fast.id(), canonical.id());
            assert_eq!(fast.size(), canonical.size());
            assert_eq!(
                fast.decoded_memory_size_bytes(),
                fast.transaction().decoded_memory_size_bytes()
            );
            assert_eq!(fast.conventional_fee(), canonical.conventional_fee());
            expected_lens.push(bytes.len());
            concat.extend_from_slice(&bytes);
        }

        for part_len in [1usize, 3, 7, 13, 64, 512, 65_536] {
            let mut padded = concat.clone();
            let rem = padded.len() % part_len;
            if rem != 0 {
                padded.resize(padded.len() + (part_len - rem), 0);
            }
            let parts: Vec<&[u8]> = padded.chunks(part_len).collect();
            let mut offset = 0usize;
            for &want_len in &expected_lens {
                assert_eq!(
                    scan_v7_tx_len_slices(&parts, part_len, offset, concat.len()),
                    V7TxScan::Complete(want_len),
                    "part_len={part_len} offset={offset}"
                );
                // Any truncation before the full tx length yields Incomplete.
                assert_eq!(
                    scan_v7_tx_len_slices(&parts, part_len, offset, offset + want_len - 1),
                    V7TxScan::Incomplete,
                    "truncated part_len={part_len}"
                );
                offset += want_len;
            }
            assert_eq!(offset, concat.len());
        }
    }

    #[test]
    fn scan_v7_tx_returns_fallback_on_non_v7_or_malformed_compact_size() {
        let mut bytes = sample_v7_tx(9, 64).zcash_serialize_to_vec().unwrap();
        // Flip version to v5 -> Fallback
        let mut non_v7 = bytes.clone();
        non_v7[0] = 5;
        assert_eq!(scan_v7_tx_len_bytes(&non_v7), V7TxScan::Fallback);

        // Corrupt version group ID -> Fallback
        let mut bad_vgid = bytes.clone();
        bad_vgid[4] ^= 0xff;
        assert_eq!(scan_v7_tx_len_bytes(&bad_vgid), V7TxScan::Fallback);

        // Non-canonical CompactSize (0xfd encoding 0x0001 < 0xfd) at mValuePoolDeltas count (offset 16)
        bytes[16] = 0xfd;
        bytes[17] = 1;
        bytes[18] = 0;
        assert_eq!(scan_v7_tx_len_bytes(&bytes), V7TxScan::Fallback);
    }
}

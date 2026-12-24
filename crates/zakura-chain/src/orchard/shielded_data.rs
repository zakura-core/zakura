//! Orchard shielded data for `V5` `Transaction`s.

use crate::serialization::ZcashReader;
use std::{
    cmp::{Eq, PartialEq},
    fmt::{self, Debug},
    io,
};

use byteorder::{ReadBytesExt, WriteBytesExt};
use halo2::pasta::pallas;
use reddsa::{orchard::Binding, orchard::SpendAuth, Signature};

use crate::{
    amount::{Amount, NegativeAllowed},
    memory::{
        bounded_vec_capacity_bytes, inline_size_bytes, vec_capacity_bytes, AttributedMemorySize,
    },
    orchard::{tree, Action, Nullifier},
    primitives::Halo2Proof,
    serialization::{
        AtLeastOne, CompactSizeMessage, SerializationError, TrustedPreallocate, ZcashDeserialize,
        ZcashSerialize,
    },
    transaction::MAX_TRANSACTION_BYTES,
};

/// Returns the canonical size in bytes of an Orchard proof for `num_actions` actions.
///
/// An Orchard proof is a Halo2 proof whose length is exactly linear in the number of
/// actions (circuit instances): 4992 bytes for 1 action and 7264 bytes for 2 actions,
/// i.e. a fixed base plus 2272 bytes per action. The exact constants are owned by the
/// `orchard` crate, which derives them from the action circuit's `halo2_proofs`
/// `CircuitCost` and cross-checks them in its circuit tests, so we delegate to
/// [`orchard::Proof::expected_proof_size`] rather than re-deriving them here. The
/// `expected_proof_size_known_values` guard test cross-checks the returned values.
pub(crate) fn expected_proof_size(num_actions: usize) -> usize {
    orchard::Proof::expected_proof_size(num_actions)
}

/// A bundle of [`Action`] descriptions and signature data.
///
/// Deserializing one checks that it has an opaque payload per action, as
/// [`ShieldedData::with_opaque_payloads`] does.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(try_from = "UncheckedShieldedData")]
pub struct ShieldedData {
    /// The orchard flags for this transaction.
    /// Denoted as `flagsOrchard` in the spec.
    pub flags: Flags,
    /// The net value of Orchard spends minus outputs.
    /// Denoted as `valueBalanceOrchard` in the spec.
    pub value_balance: Amount,
    /// The shared anchor for all `Spend`s in this transaction.
    /// Denoted as `anchorOrchard` in the spec.
    pub shared_anchor: tree::Root,
    /// The aggregated zk-SNARK proof for all the actions in this transaction.
    /// Denoted as `proofsOrchard` in the spec.
    pub proof: Halo2Proof,
    /// The Orchard Actions, in the order they appear in the transaction.
    /// Denoted as `vActionsOrchard` and `vSpendAuthSigsOrchard` in the spec.
    pub actions: AtLeastOne<AuthorizedAction>,
    /// A signature on the transaction `sighash`.
    /// Denoted as `bindingSigOrchard` in the spec.
    pub binding_sig: Signature<Binding>,
    /// The opaque payload of each action, in action order, or `None` for a bundle
    /// without them. They are boxed so that bundles without them stay small.
    ///
    /// Only the opaque payload variant of the v7 Ironwood bundle encodes these payloads, and it
    /// is the variant exactly when they are present. [`ShieldedData::with_opaque_payloads`] and
    /// deserialization are the only ways to add them, and both check there is one per
    /// action. `actions` stays public, so the transaction encoder and the txid,
    /// authorizing digest and signature digest paths check the count again, and also
    /// refuse the payloads on an Orchard bundle or in a v5 or v6 transaction.
    //
    // Omitting `None` is only safe in self-describing serde formats, which can tell an
    // absent field from the next one. No non-self-describing format serializes this type.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    opaque_payloads: Option<Box<OpaquePayloads>>,
}

/// The serde form of [`ShieldedData`], before the opaque payload count is checked.
#[derive(Deserialize)]
struct UncheckedShieldedData {
    flags: Flags,
    value_balance: Amount,
    shared_anchor: tree::Root,
    proof: Halo2Proof,
    actions: AtLeastOne<AuthorizedAction>,
    binding_sig: Signature<Binding>,
    #[serde(default)]
    opaque_payloads: Option<Box<OpaquePayloads>>,
}

impl TryFrom<UncheckedShieldedData> for ShieldedData {
    type Error = PayloadCountMismatch;

    fn try_from(unchecked: UncheckedShieldedData) -> Result<Self, Self::Error> {
        let UncheckedShieldedData {
            flags,
            value_balance,
            shared_anchor,
            proof,
            actions,
            binding_sig,
            opaque_payloads,
        } = unchecked;
        let bundle = Self {
            flags,
            value_balance,
            shared_anchor,
            proof,
            actions,
            binding_sig,
            opaque_payloads: None,
        };
        match opaque_payloads {
            Some(opaque_payloads) => bundle.with_opaque_payloads(*opaque_payloads),
            None => Ok(bundle),
        }
    }
}

impl AttributedMemorySize for ShieldedData {
    fn attributed_memory_size_bytes(&self) -> u64 {
        let opaque_payloads = self.opaque_payloads.as_ref().map_or(0, |opaque_payloads| {
            inline_size_bytes::<OpaquePayloads>()
                .saturating_add(vec_capacity_bytes(&opaque_payloads.bytes))
        });
        bounded_vec_capacity_bytes(&self.actions)
            .saturating_add(vec_capacity_bytes(&self.proof.0))
            .saturating_add(opaque_payloads)
    }
}

impl fmt::Display for ShieldedData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut fmter = f.debug_struct("orchard::ShieldedData");

        fmter.field("actions", &self.actions.len());
        fmter.field("value_balance", &self.value_balance);
        fmter.field("flags", &self.flags);

        fmter.field("proof_len", &self.proof.zcash_serialized_size());

        fmter.field("shared_anchor", &self.shared_anchor);

        fmter.finish()
    }
}

impl ShieldedData {
    /// Returns a bundle without opaque payloads.
    pub fn new(
        flags: Flags,
        value_balance: Amount,
        shared_anchor: tree::Root,
        proof: Halo2Proof,
        actions: AtLeastOne<AuthorizedAction>,
        binding_sig: Signature<Binding>,
    ) -> Self {
        Self {
            flags,
            value_balance,
            shared_anchor,
            proof,
            actions,
            binding_sig,
            opaque_payloads: None,
        }
    }

    /// Returns this bundle carrying `opaque_payloads`, one payload per action in action order, or
    /// an error if the counts differ.
    ///
    /// Only an Ironwood bundle in a v7 transaction can carry opaque payloads: see
    /// [`ShieldedData::opaque_payloads_match_actions`].
    pub fn with_opaque_payloads(
        self,
        opaque_payloads: OpaquePayloads,
    ) -> Result<Self, PayloadCountMismatch> {
        if opaque_payloads.payload_count() != self.actions.len() {
            return Err(PayloadCountMismatch {
                actions: self.actions.len(),
                payloads: opaque_payloads.payload_count(),
            });
        }
        Ok(Self {
            opaque_payloads: Some(Box::new(opaque_payloads)),
            ..self
        })
    }

    /// Returns the opaque payloads of the actions, or `None` for a bundle without them.
    pub fn opaque_payloads(&self) -> Option<&OpaquePayloads> {
        self.opaque_payloads.as_deref()
    }

    /// Returns `true` unless the bundle has opaque payloads and a different number of
    /// actions, which can only happen if `actions` changed after
    /// [`ShieldedData::with_opaque_payloads`].
    pub fn opaque_payloads_match_actions(&self) -> bool {
        self.opaque_payloads()
            .is_none_or(|opaque_payloads| opaque_payloads.payload_count() == self.actions.len())
    }

    /// Iterate over the [`Action`]s for the [`AuthorizedAction`]s in this
    /// transaction, in the order they appear in it.
    pub fn actions(&self) -> impl Iterator<Item = &Action> {
        self.actions.actions()
    }

    /// Returns whether the proof has the canonical length for its number of actions.
    ///
    /// An Orchard proof is stored as an unbounded byte sequence, so a proof that is
    /// present but not canonically sized can be padded with arbitrary trailing data
    /// without affecting its validity. Deserialization and semantic verification
    /// both require canonical proof sizes.
    pub fn proof_size_is_canonical(&self) -> bool {
        self.proof.0.len() == expected_proof_size(self.actions.len())
    }

    /// Collect the [`Nullifier`]s for this transaction.
    pub fn nullifiers(&self) -> impl Iterator<Item = &Nullifier> {
        self.actions().map(|action| &action.nullifier)
    }

    /// Provide access to the `value_balance` field of the shielded data.
    ///
    /// Needed to calculate the sapling value balance.
    pub fn value_balance(&self) -> Amount<NegativeAllowed> {
        self.value_balance
    }

    /// Collect the cm_x's for this transaction, if it contains [`Action`]s with
    /// outputs, in the order they appear in the transaction.
    pub fn note_commitments(&self) -> impl Iterator<Item = &pallas::Base> {
        self.actions().map(|action| &action.cm_x)
    }
}

/// A trait for types that can provide Orchard actions.
pub trait OrchardActions {
    /// Returns an iterator over the actions in this type.
    fn actions(&self) -> impl Iterator<Item = &Action> + '_;
}

impl OrchardActions for AtLeastOne<AuthorizedAction> {
    /// Iterate over the [`Action`]s of each [`AuthorizedAction`].
    fn actions(&self) -> impl Iterator<Item = &Action> + '_ {
        self.iter()
            .map(|authorized_action| &authorized_action.action)
    }
}

/// An authorized action description.
///
/// Every authorized Orchard `Action` must have a corresponding `SpendAuth` signature.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct AuthorizedAction {
    /// The action description of this Action.
    pub action: Action,
    /// The spend signature.
    pub spend_auth_sig: Signature<SpendAuth>,
}

impl AuthorizedAction {
    /// Split out the action and the signature for V5 transaction
    /// serialization.
    pub fn into_parts(self) -> (Action, Signature<SpendAuth>) {
        (self.action, self.spend_auth_sig)
    }

    // Combine the action and the spend auth sig from V5 transaction
    /// deserialization.
    pub fn from_parts(action: Action, spend_auth_sig: Signature<SpendAuth>) -> AuthorizedAction {
        AuthorizedAction {
            action,
            spend_auth_sig,
        }
    }
}

/// The most bytes that each opaque payload of an Ironwood bundle may hold.
pub const MAX_OPAQUE_PAYLOAD_LEN: usize = 2048;

/// The opaque payloads of an Ironwood bundle: one per action, in action
/// order, for the action's recipient, such as a key encapsulation ciphertext. Consensus
/// never interprets them.
///
/// One canonical CompactSize `opaquePayloadLen` (0 to [`MAX_OPAQUE_PAYLOAD_LEN`] bytes)
/// precedes `vOpaquePayloads`. A zero length still commits to one empty payload per
/// action and selects variant 2. Variant 0 omits the length and payloads entirely.
#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(try_from = "Vec<Vec<u8>>", into = "Vec<Vec<u8>>")]
pub struct OpaquePayloads {
    /// The length of every payload, `opaquePayloadLen`.
    payload_len: usize,
    /// Empty payloads take no space, so the byte length cannot tell us their count.
    payload_count: usize,
    /// The payloads concatenated in action order.
    bytes: Vec<u8>,
}

/// How many leading bytes of the first payload the `Debug` output of [`OpaquePayloads`] shows.
const OPAQUE_PAYLOAD_DEBUG_PREFIX: usize = 8;

impl fmt::Debug for OpaquePayloads {
    /// Shows the payload length, the payload count and the first few bytes, so logs stay
    /// short however long the payloads are.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let prefix = &self.bytes[..self.bytes.len().min(OPAQUE_PAYLOAD_DEBUG_PREFIX)];
        f.debug_struct("OpaquePayloads")
            .field("payload_len", &self.payload_len)
            .field("payload_count", &self.payload_count())
            .field("prefix", &hex::encode(prefix))
            .finish()
    }
}

/// The payload count differs from the bundle's action count.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error(
    "an Ironwood bundle with {actions} actions needs {actions} opaque payloads, not {payloads}"
)]
pub struct PayloadCountMismatch {
    /// The number of actions in the bundle.
    pub actions: usize,
    /// The number of opaque payloads offered for it.
    pub payloads: usize,
}

/// Payloads that [`OpaquePayloads::from_payloads`] refuses.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum OpaquePayloadError {
    /// There are no payloads, so there is no payload length.
    #[error("an Ironwood bundle has at least one opaque payload")]
    NoPayloads,
    /// The payloads are longer than [`MAX_OPAQUE_PAYLOAD_LEN`] bytes.
    #[error("Ironwood opaque payloads hold at most {MAX_OPAQUE_PAYLOAD_LEN} bytes, not {len}")]
    TooLong {
        /// The length of the first payload.
        len: usize,
    },
    /// A payload's length differs from the first payload's.
    #[error("every Ironwood opaque payload has {expected} bytes, but payload {index} has {len}")]
    UnequalLengths {
        /// The length of the first payload.
        expected: usize,
        /// The position of the first payload with another length.
        index: usize,
        /// Its length.
        len: usize,
    },
}

impl OpaquePayloads {
    /// Returns the payloads, in action order, or an error if there are
    /// none, if they are longer than [`MAX_OPAQUE_PAYLOAD_LEN`] bytes, or if their
    /// lengths differ.
    pub fn from_payloads<E: AsRef<[u8]>>(
        payloads: impl IntoIterator<Item = E>,
    ) -> Result<Self, OpaquePayloadError> {
        let mut payloads = payloads.into_iter();
        let first = payloads.next().ok_or(OpaquePayloadError::NoPayloads)?;
        let payload_len = Self::check_payload_len(first.as_ref().len())?;
        // The payloads' own allocations bound the hint, which is exact for collections.
        let mut bytes = Vec::with_capacity(
            payload_len.saturating_mul(payloads.size_hint().0.saturating_add(1)),
        );
        bytes.extend_from_slice(first.as_ref());
        let mut payload_count = 1;
        for payload in payloads {
            let payload = payload.as_ref();
            if payload.len() != payload_len {
                return Err(OpaquePayloadError::UnequalLengths {
                    expected: payload_len,
                    index: payload_count,
                    len: payload.len(),
                });
            }
            bytes.extend_from_slice(payload);
            payload_count += 1;
        }
        Ok(Self {
            payload_len,
            payload_count,
            bytes,
        })
    }

    /// Returns `len` if it is a valid payload length, from 0 to [`MAX_OPAQUE_PAYLOAD_LEN`].
    fn check_payload_len(len: usize) -> Result<usize, OpaquePayloadError> {
        match len {
            len if len > MAX_OPAQUE_PAYLOAD_LEN => Err(OpaquePayloadError::TooLong { len }),
            len => Ok(len),
        }
    }

    /// Returns the length of every payload, `opaquePayloadLen`.
    pub fn payload_len(&self) -> usize {
        self.payload_len
    }

    /// Returns the number of payloads.
    pub fn payload_count(&self) -> usize {
        self.payload_count
    }

    /// Returns the payloads, in action order.
    pub fn payloads(&self) -> impl ExactSizeIterator<Item = &[u8]> + DoubleEndedIterator + Clone {
        let len = self.payload_len;
        (0..self.payload_count).map(move |i| &self.bytes[i * len..(i + 1) * len])
    }

    /// Reads opaque payloads for `actions` actions: a canonical `compactSize`
    /// `opaquePayloadLen`, which is checked against [`MAX_OPAQUE_PAYLOAD_LEN`] before
    /// any payload is read or allocated, then `actions` payloads of that length.
    pub(crate) fn read_for_actions<R: io::Read>(
        reader: &mut ZcashReader<R>,
        actions: usize,
    ) -> Result<Self, SerializationError> {
        let len = usize::from(reader.read_value::<CompactSizeMessage>()?);
        let payload_len = Self::check_payload_len(len).map_err(|_| {
            SerializationError::Parse(
                "an Ironwood bundle's opaque payload length is above MAX_OPAQUE_PAYLOAD_LEN",
            )
        })?;
        if actions == 0 {
            return Err(SerializationError::Parse(
                "an Ironwood bundle has at least one action",
            ));
        }
        // The action count is bounded by the bytes its actions took, so this cannot
        // overflow; `read_bytes` checks the product against the bytes that remain before
        // allocating it.
        let total = actions
            .checked_mul(payload_len)
            .ok_or(SerializationError::Parse(
                "the Ironwood opaque payloads are longer than the input",
            ))?;
        Ok(Self {
            payload_len,
            payload_count: actions,
            bytes: reader.read_bytes(total)?,
        })
    }
}

impl TryFrom<Vec<Vec<u8>>> for OpaquePayloads {
    type Error = OpaquePayloadError;

    fn try_from(payloads: Vec<Vec<u8>>) -> Result<Self, Self::Error> {
        Self::from_payloads(payloads)
    }
}

impl From<OpaquePayloads> for Vec<Vec<u8>> {
    fn from(opaque_payloads: OpaquePayloads) -> Self {
        opaque_payloads.payloads().map(<[u8]>::to_vec).collect()
    }
}

impl ZcashSerialize for OpaquePayloads {
    /// Writes `opaquePayloadLen` as a `compactSize`, then the payloads in action order.
    fn zcash_serialize<W: io::Write + ?Sized>(&self, writer: &mut W) -> Result<(), io::Error> {
        CompactSizeMessage::try_from(self.payload_len)?.zcash_serialize(&mut *writer)?;
        writer.write_all(&self.bytes)
    }
}

/// The size of a single Action
///
/// Actions are 5 * 32 + 580 + 80 bytes so the total size of each Action is 820 bytes.
/// [7.5 Action Description Encoding and Consensus][ps]
///
/// [ps]: <https://zips.z.cash/protocol/nu5.pdf#actionencodingandconsensus>
pub const ACTION_SIZE: u64 = 5 * 32 + 580 + 80;

/// The size of a single `Signature<SpendAuth>`.
///
/// Each Signature is 64 bytes.
/// [7.1 Transaction Encoding and Consensus][ps]
///
/// [ps]: <https://zips.z.cash/protocol/nu5.pdf#actionencodingandconsensus>
pub const SPEND_AUTH_SIG_SIZE: u64 = 64;

/// The size of a single AuthorizedAction
///
/// Each serialized `Action` has a corresponding `Signature<SpendAuth>`.
pub const AUTHORIZED_ACTION_SIZE: u64 = ACTION_SIZE + SPEND_AUTH_SIG_SIZE;

/// The maximum number of orchard actions in a valid Zcash on-chain transaction V5.
///
/// If a transaction contains more actions than can fit in maximally large block, it might be
/// valid on the network and in the mempool, but it can never be mined into a block. So
/// rejecting these large edge-case transactions can never break consensus.
impl TrustedPreallocate for Action {
    fn min_serialized_size() -> u64 {
        ACTION_SIZE
    }

    fn max_allocation() -> u64 {
        // Since a serialized Vec<AuthorizedAction> uses at least one byte for its length,
        // and the signature is required,
        // a valid max allocation can never exceed this size
        const MAX: u64 = (MAX_TRANSACTION_BYTES - 1) / AUTHORIZED_ACTION_SIZE;
        // # Consensus
        //
        // > [NU5 onward] nSpendsSapling, nOutputsSapling, and nActionsOrchard MUST all be less than 2^16.
        //
        // https://zips.z.cash/protocol/protocol.pdf#txnconsensus
        //
        // This acts as nActionsOrchard and is therefore subject to the rule.
        // The maximum value is actually smaller due to the block size limit,
        // but we ensure the 2^16 limit with a static assertion.
        const {
            assert!(MAX < (1 << 16));
        }
        MAX
    }
}

/// Compressed actions are the same size on the wire as [`Action`]s, so they share its limits.
impl TrustedPreallocate for super::action::ActionEncoding {
    fn min_serialized_size() -> u64 {
        Action::min_serialized_size()
    }

    fn max_allocation() -> u64 {
        Action::max_allocation()
    }
}

impl TrustedPreallocate for Signature<SpendAuth> {
    fn min_serialized_size() -> u64 {
        SPEND_AUTH_SIG_SIZE
    }

    fn max_allocation() -> u64 {
        // Each signature must have a corresponding action.
        Action::max_allocation()
    }
}

bitflags! {
    /// Per-Transaction flags for Orchard.
    ///
    /// The spend, output, and cross-address flags are passed to the `Halo2Proof` verifier,
    /// which verifies the relevant note spending and creation consensus rules.
    ///
    /// # Consensus
    ///
    /// > [NU5 onward] In a version 5 transaction, the reserved bits 2..7 of the flagsOrchard
    /// > field MUST be zero.
    ///
    /// [NU6.3 onward] In V6 Orchard-style bundle formats, bit 2 is `enableCrossAddress`, and bits
    /// 3..7 are reserved.
    ///
    /// <https://zips.z.cash/protocol/protocol.pdf#txnconsensus>
    ///
    /// ([`bitflags`](https://docs.rs/bitflags/1.2.1/bitflags/index.html) restricts its values to the
    /// set of valid flags)
    #[derive(Copy, Clone, Debug, PartialEq, Eq)]
    pub struct Flags: u8 {
        /// Enable spending non-zero valued Orchard notes.
        ///
        /// "the `enableSpendsOrchard` flag, if present, MUST be 0 for coinbase transactions"
        const ENABLE_SPENDS = 0b00000001;
        /// Enable creating new non-zero valued Orchard notes.
        const ENABLE_OUTPUTS = 0b00000010;
        /// Enable cross-address transfers in V6 Orchard-style bundle formats.
        const ENABLE_CROSS_ADDRESS = 0b00000100;
    }
}

// Preserve the bitflags 1.x struct representation used by existing data.
// The field visitors are adapted from bitflags-serde-legacy 0.1.1 by Ashley
// Mannix, under Apache-2.0 (see the repository's LICENSE-APACHE).
impl serde::Serialize for Flags {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;

        let mut flags = serializer.serialize_struct("Flags", 1)?;
        flags.serialize_field("bits", &self.bits())?;
        flags.end()
    }
}

impl<'de> serde::Deserialize<'de> for Flags {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::{Error, MapAccess, Visitor};

        struct Field;

        impl<'de> serde::Deserialize<'de> for Field {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                struct FieldVisitor;

                impl Visitor<'_> for FieldVisitor {
                    type Value = Field;

                    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                        formatter.write_str("field identifier")
                    }

                    fn visit_str<E: Error>(self, value: &str) -> Result<Self::Value, E> {
                        match value {
                            "bits" => Ok(Field),
                            field => Err(E::unknown_field(field, &["bits"])),
                        }
                    }
                }

                deserializer.deserialize_identifier(FieldVisitor)
            }
        }

        struct FlagsVisitor;

        impl<'de> Visitor<'de> for FlagsVisitor {
            type Value = Flags;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a primitive bitflags value wrapped in a struct")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut bits = None;
                while map.next_key::<Field>()?.is_some() {
                    if bits.is_some() {
                        return Err(A::Error::duplicate_field("bits"));
                    }
                    bits = Some(map.next_value()?);
                }
                bits.map(Flags::from_bits_retain)
                    .ok_or_else(|| A::Error::missing_field("bits"))
            }
        }

        deserializer.deserialize_struct("Flags", &["bits"], FlagsVisitor)
    }
}

impl ZcashSerialize for Flags {
    fn zcash_serialize<W: io::Write + ?Sized>(&self, writer: &mut W) -> Result<(), io::Error> {
        writer.write_u8(self.bits())?;

        Ok(())
    }
}

impl ZcashDeserialize for Flags {
    fn zcash_deserialize_from<R: io::Read>(
        reader: &mut ZcashReader<R>,
    ) -> Result<Self, SerializationError> {
        // Consensus rule: "In a version 5 transaction,
        // the reserved bits 2..7 of the flagsOrchard field MUST be zero."
        // https://zips.z.cash/protocol/protocol.pdf#txnencodingandconsensus
        Flags::from_bits(reader.read_u8()?)
            .ok_or(SerializationError::Parse("invalid reserved orchard flags"))
    }
}

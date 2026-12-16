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
    block::MAX_BLOCK_BYTES,
    memory::{
        bounded_vec_capacity_bytes, inline_size_bytes, vec_capacity_bytes, AttributedMemorySize,
    },
    orchard::{tree, Action, Nullifier},
    primitives::Halo2Proof,
    serialization::{
        AtLeastOne, CompactSizeMessage, SerializationError, TrustedPreallocate, ZcashDeserialize,
        ZcashSerialize,
    },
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
/// Deserializing one checks that it has a `delivery` entry per action, as
/// [`ShieldedData::with_delivery`] does.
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
    /// The `delivery` entry of each action, in action order, or `None` for a bundle
    /// without them. They are boxed so that bundles without them stay small.
    ///
    /// Only the delivery variant of the v7 Ironwood bundle encodes these entries, and it
    /// is the variant exactly when they are present. [`ShieldedData::with_delivery`] and
    /// deserialization are the only ways to add them, and both check there is one per
    /// action. `actions` stays public, so the transaction encoder and the txid,
    /// authorizing digest and signature digest paths check the count again, and also
    /// refuse the entries on an Orchard bundle or in a v5 or v6 transaction.
    //
    // Omitting `None` is only safe in self-describing serde formats, which can tell an
    // absent field from the next one. No non-self-describing format serializes this type.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    delivery: Option<Box<Delivery>>,
}

/// The serde form of [`ShieldedData`], before the delivery entry count is checked.
#[derive(Deserialize)]
struct UncheckedShieldedData {
    flags: Flags,
    value_balance: Amount,
    shared_anchor: tree::Root,
    proof: Halo2Proof,
    actions: AtLeastOne<AuthorizedAction>,
    binding_sig: Signature<Binding>,
    #[serde(default)]
    delivery: Option<Box<Delivery>>,
}

impl TryFrom<UncheckedShieldedData> for ShieldedData {
    type Error = DeliveryCountMismatch;

    fn try_from(unchecked: UncheckedShieldedData) -> Result<Self, Self::Error> {
        let UncheckedShieldedData {
            flags,
            value_balance,
            shared_anchor,
            proof,
            actions,
            binding_sig,
            delivery,
        } = unchecked;
        let bundle = Self {
            flags,
            value_balance,
            shared_anchor,
            proof,
            actions,
            binding_sig,
            delivery: None,
        };
        match delivery {
            Some(delivery) => bundle.with_delivery(*delivery),
            None => Ok(bundle),
        }
    }
}

impl AttributedMemorySize for ShieldedData {
    fn attributed_memory_size_bytes(&self) -> u64 {
        let delivery = self.delivery.as_ref().map_or(0, |delivery| {
            inline_size_bytes::<Delivery>().saturating_add(vec_capacity_bytes(&delivery.bytes))
        });
        bounded_vec_capacity_bytes(&self.actions)
            .saturating_add(vec_capacity_bytes(&self.proof.0))
            .saturating_add(delivery)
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
    /// Returns a bundle without delivery fields.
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
            delivery: None,
        }
    }

    /// Returns this bundle carrying `delivery`, one entry per action in action order, or
    /// an error if the counts differ.
    ///
    /// Only an Ironwood bundle in a v7 transaction can carry delivery entries: see
    /// [`ShieldedData::delivery_matches_actions`].
    pub fn with_delivery(self, delivery: Delivery) -> Result<Self, DeliveryCountMismatch> {
        if delivery.entry_count() != self.actions.len() {
            return Err(DeliveryCountMismatch {
                actions: self.actions.len(),
                entries: delivery.entry_count(),
            });
        }
        Ok(Self {
            delivery: Some(Box::new(delivery)),
            ..self
        })
    }

    /// Returns the `delivery` entries of the actions, or `None` for a bundle without them.
    pub fn delivery(&self) -> Option<&Delivery> {
        self.delivery.as_deref()
    }

    /// Returns `true` unless the bundle has delivery entries and a different number of
    /// actions, which can only happen if `actions` changed after
    /// [`ShieldedData::with_delivery`].
    pub fn delivery_matches_actions(&self) -> bool {
        self.delivery()
            .is_none_or(|delivery| delivery.entry_count() == self.actions.len())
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

/// The most bytes that each `delivery` entry of an Ironwood bundle may hold.
pub const MAX_DELIVERY_LEN: usize = 2048;

/// The `delivery` entries of an Ironwood bundle: one opaque entry per action, in action
/// order, for the action's recipient, such as a key encapsulation ciphertext. Consensus
/// never interprets them.
///
/// Every entry has the same length, `deliveryLen`, of 1 to [`MAX_DELIVERY_LEN`] bytes.
/// They are encoded as one canonical `compactSize` `deliveryLen` followed by the entries,
/// which have no length of their own. [`Delivery::new`] is the only way to build one, so
/// an empty entry or entries of different lengths cannot be represented.
#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(try_from = "Vec<Vec<u8>>", into = "Vec<Vec<u8>>")]
pub struct Delivery {
    /// The length of every entry, `deliveryLen`.
    entry_len: usize,
    /// The entries, concatenated in action order: a positive multiple of `entry_len`
    /// bytes.
    bytes: Vec<u8>,
}

/// How many leading bytes of the first entry the `Debug` output of [`Delivery`] shows.
const DELIVERY_DEBUG_PREFIX: usize = 8;

impl fmt::Debug for Delivery {
    /// Shows the entry length, the entry count and the first few bytes, so logs stay
    /// short however long the entries are.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let prefix = &self.bytes[..self.bytes.len().min(DELIVERY_DEBUG_PREFIX)];
        f.debug_struct("Delivery")
            .field("entry_len", &self.entry_len)
            .field("entries", &self.entry_count())
            .field("prefix", &hex::encode(prefix))
            .finish()
    }
}

/// Delivery entries whose count differs from the bundle's action count.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error(
    "an Ironwood bundle with {actions} actions needs {actions} delivery entries, not {entries}"
)]
pub struct DeliveryCountMismatch {
    /// The number of actions in the bundle.
    pub actions: usize,
    /// The number of delivery entries offered for it.
    pub entries: usize,
}

/// Entries that [`Delivery::new`] refuses.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DeliveryError {
    /// There are no entries, so there is no entry length.
    #[error("an Ironwood bundle has at least one delivery entry")]
    NoEntries,
    /// The entries are empty: the entry length must be at least 1.
    #[error("Ironwood delivery entries hold at least one byte")]
    Empty,
    /// The entries are longer than [`MAX_DELIVERY_LEN`] bytes.
    #[error("Ironwood delivery entries hold at most {MAX_DELIVERY_LEN} bytes, not {len}")]
    TooLong {
        /// The length of the first entry.
        len: usize,
    },
    /// An entry's length differs from the first entry's.
    #[error("every Ironwood delivery entry has {expected} bytes, but entry {index} has {len}")]
    UnequalLengths {
        /// The length of the first entry.
        expected: usize,
        /// The position of the first entry with another length.
        index: usize,
        /// Its length.
        len: usize,
    },
}

impl Delivery {
    /// Returns the delivery entries `entries`, in action order, or an error if there are
    /// none, if they are empty or longer than [`MAX_DELIVERY_LEN`] bytes, or if their
    /// lengths differ.
    pub fn new<E: AsRef<[u8]>>(
        entries: impl IntoIterator<Item = E>,
    ) -> Result<Self, DeliveryError> {
        let mut entries = entries.into_iter();
        let first = entries.next().ok_or(DeliveryError::NoEntries)?;
        let entry_len = Self::check_entry_len(first.as_ref().len())?;
        // The entries' own allocations bound the hint, which is exact for collections.
        let mut bytes =
            Vec::with_capacity(entry_len.saturating_mul(entries.size_hint().0.saturating_add(1)));
        bytes.extend_from_slice(first.as_ref());
        for (index, entry) in entries.enumerate() {
            let entry = entry.as_ref();
            if entry.len() != entry_len {
                return Err(DeliveryError::UnequalLengths {
                    expected: entry_len,
                    index: index + 1,
                    len: entry.len(),
                });
            }
            bytes.extend_from_slice(entry);
        }
        Ok(Self { entry_len, bytes })
    }

    /// Returns `len` if it is a valid entry length, from 1 to [`MAX_DELIVERY_LEN`].
    fn check_entry_len(len: usize) -> Result<usize, DeliveryError> {
        match len {
            0 => Err(DeliveryError::Empty),
            len if len > MAX_DELIVERY_LEN => Err(DeliveryError::TooLong { len }),
            len => Ok(len),
        }
    }

    /// Returns the length of every entry, `deliveryLen`.
    pub fn entry_len(&self) -> usize {
        self.entry_len
    }

    /// Returns the number of entries.
    pub fn entry_count(&self) -> usize {
        self.bytes.len() / self.entry_len
    }

    /// Returns the entries, in action order.
    pub fn entries(&self) -> std::slice::ChunksExact<'_, u8> {
        self.bytes.chunks_exact(self.entry_len)
    }

    /// Reads delivery entries for `actions` actions: a canonical `compactSize`
    /// `deliveryLen`, which is rejected unless it is from 1 to [`MAX_DELIVERY_LEN`] before
    /// any entry is read or allocated, then `actions` entries of that length.
    pub(crate) fn read_for_actions<R: io::Read>(
        reader: &mut ZcashReader<R>,
        actions: usize,
    ) -> Result<Self, SerializationError> {
        let len = usize::from(reader.read_value::<CompactSizeMessage>()?);
        let entry_len = Self::check_entry_len(len).map_err(|error| {
            SerializationError::Parse(match error {
                DeliveryError::Empty => "an Ironwood bundle's delivery entry length is zero",
                _ => "an Ironwood bundle's delivery entry length is above MAX_DELIVERY_LEN",
            })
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
            .checked_mul(entry_len)
            .ok_or(SerializationError::Parse(
                "the Ironwood delivery entries are longer than the input",
            ))?;
        Ok(Self {
            entry_len,
            bytes: reader.read_bytes(total)?,
        })
    }
}

impl TryFrom<Vec<Vec<u8>>> for Delivery {
    type Error = DeliveryError;

    fn try_from(entries: Vec<Vec<u8>>) -> Result<Self, Self::Error> {
        Self::new(entries)
    }
}

impl From<Delivery> for Vec<Vec<u8>> {
    fn from(delivery: Delivery) -> Self {
        delivery.entries().map(<[u8]>::to_vec).collect()
    }
}

impl ZcashSerialize for Delivery {
    /// Writes `deliveryLen` as a `compactSize`, then the entries in action order.
    fn zcash_serialize<W: io::Write + ?Sized>(&self, writer: &mut W) -> Result<(), io::Error> {
        CompactSizeMessage::try_from(self.entry_len)?.zcash_serialize(&mut *writer)?;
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
        const MAX: u64 = (MAX_BLOCK_BYTES - 1) / AUTHORIZED_ACTION_SIZE;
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

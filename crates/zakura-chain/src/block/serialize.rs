//! Serialization and deserialization for Zcash blocks.

use crate::serialization::ZcashReader;
use std::{borrow::Borrow, io};

use byteorder::{LittleEndian, ReadBytesExt, WriteBytesExt};
use chrono::{TimeZone, Utc};
use hex::{FromHex, FromHexError};

use crate::{
    block::{
        header::{HEADER_BYTES_BEFORE_SOLUTION, MAX_SERIALIZED_HEADER_BYTES, ZCASH_BLOCK_VERSION},
        merkle, Block, CountedHeader, Hash, Header,
    },
    serialization::{
        CompactSizeMessage, ReadZcashExt, SerializationError, ZcashDeserialize, ZcashSerialize,
    },
    work::{difficulty::CompactDifficulty, equihash},
};

/// Maximum size of an encoded block in bytes.
pub const MAX_BLOCK_BYTES: u64 = match option_env!("ZAKURA_PRIVATE_BLOCK_MB") {
    Some(_) if !cfg!(feature = "private-block-size") => {
        panic!("ZAKURA_PRIVATE_BLOCK_MB requires --features private-block-size")
    }
    Some(value) => match value.as_bytes() {
        b"8" => 8_000_000,
        b"32" => 32_000_000,
        b"128" => 128_000_000,
        b"256" => 256_000_000,
        _ => panic!("ZAKURA_PRIVATE_BLOCK_MB must be 8, 32, 128, or 256"),
    },
    None => 2_000_000,
};

/// Rejects an encoding longer than [`MAX_BLOCK_BYTES`] before any of it is parsed.
pub(crate) fn check_max_block_bytes(
    encoded_len: usize,
    error: &'static str,
) -> Result<(), SerializationError> {
    if u64::try_from(encoded_len).unwrap_or(u64::MAX) > MAX_BLOCK_BYTES {
        return Err(SerializationError::Parse(error));
    }
    Ok(())
}

/// Checks if a block header version is valid.
///
/// Zebra could encounter a [`Header`] with an invalid version when serializing a block header constructed
/// in memory with the wrong version in tests or the getblocktemplate RPC.
///
/// The getblocktemplate RPC generates a template with version 4. The miner generates the actual block,
/// and then we deserialize it and do this check.
///
/// All other blocks are deserialized when we receive them, and never modified,
/// so the deserialisation would pick up any errors.
pub(crate) fn validate_header_version(version: u32) -> Result<(), &'static str> {
    match version {
        // The Zcash specification says that:
        // "The current and only defined block version number for Zcash is 4."
        // but this is not actually part of the consensus rules, and in fact
        // broken mining software created blocks that do not have version 4.
        // There are approximately 4,000 blocks with version 536870912; this
        // is the bit-reversal of the value 4, indicating that mining pool
        // reversed bit-ordering of the version field. Because the version field
        // was not properly validated, these blocks were added to the chain.
        //
        // The only possible way to work around this is to do a similar hack
        // as the overwintered field in transaction parsing, which we do here:
        // treat the high bit (which zcashd interprets as a sign bit) as an
        // indicator that the version field is meaningful.
        version if version >> 31 != 0 => Err("high bit was set in version field"),

        // # Consensus
        //
        // > The block version number MUST be greater than or equal to 4.
        //
        // https://zips.z.cash/protocol/protocol.pdf#blockheader
        version if version < ZCASH_BLOCK_VERSION => Err("version must be at least 4"),

        _ => Ok(()),
    }
}

impl ZcashSerialize for Header {
    #[inline(never)]
    fn zcash_serialize_into_vec(&self, out: &mut Vec<u8>) -> Result<(), io::Error> {
        self.zcash_serialize(out)
    }

    /// Allocates once, sized for the largest (Mainnet and Testnet) header.
    /// A Regtest header leaves the rest of that capacity unused.
    fn zcash_serialize_to_vec(&self) -> Result<Vec<u8>, io::Error> {
        let mut out = Vec::with_capacity(MAX_SERIALIZED_HEADER_BYTES);
        self.zcash_serialize_into_vec(&mut out)?;
        Ok(out)
    }

    /// Every header field has a fixed size except the Equihash solution, whose
    /// size depends only on the network, so this needs no encoder pass.
    fn zcash_serialized_size(&self) -> usize {
        HEADER_BYTES_BEFORE_SOLUTION + self.solution.zcash_serialized_size()
    }

    #[allow(clippy::unwrap_in_result)]
    fn zcash_serialize<W: io::Write + ?Sized>(&self, writer: &mut W) -> Result<(), io::Error> {
        validate_header_version(self.version).map_err(io::Error::other)?;

        writer.write_u32::<LittleEndian>(self.version)?;
        self.previous_block_hash.zcash_serialize(writer)?;
        writer.write_all(&self.merkle_root.0[..])?;
        writer.write_all(&self.commitment_bytes[..])?;
        writer.write_u32::<LittleEndian>(
            self.time
                .timestamp()
                .try_into()
                .expect("deserialized and generated timestamps are u32 values"),
        )?;
        writer.write_u32::<LittleEndian>(self.difficulty_threshold.0)?;
        writer.write_all(&self.nonce[..])?;
        self.solution.zcash_serialize(writer)?;
        Ok(())
    }
}

impl ZcashDeserialize for Header {
    crate::serialization::compile_deserialize_entry_points_here!();

    fn zcash_deserialize_from<R: io::Read>(
        reader: &mut ZcashReader<R>,
    ) -> Result<Self, SerializationError> {
        let version = reader.read_u32::<LittleEndian>()?;
        validate_header_version(version).map_err(SerializationError::Parse)?;

        Ok(Header {
            version,
            previous_block_hash: reader.read_value::<Hash>()?,
            merkle_root: merkle::Root(reader.read_32_bytes()?),
            commitment_bytes: reader.read_32_bytes()?.into(),
            // This can't panic, because all u32 values are valid `Utc.timestamp`s
            time: Utc
                .timestamp_opt(reader.read_u32::<LittleEndian>()?.into(), 0)
                .single()
                .ok_or(SerializationError::Parse(
                    "out-of-range number of seconds and/or invalid nanosecond",
                ))?,
            difficulty_threshold: CompactDifficulty(reader.read_u32::<LittleEndian>()?),
            nonce: reader.read_32_bytes()?.into(),
            solution: reader.read_value::<equihash::Solution>()?,
        })
    }
}

impl ZcashSerialize for CountedHeader {
    #[allow(clippy::unwrap_in_result)]
    fn zcash_serialize<W: io::Write + ?Sized>(&self, writer: &mut W) -> Result<(), io::Error> {
        self.header.zcash_serialize(writer)?;

        // A header-only message has zero transactions in it.
        let transaction_count =
            CompactSizeMessage::try_from(0).expect("0 is below the message size limit");
        transaction_count.zcash_serialize(writer)?;

        Ok(())
    }
}

impl ZcashDeserialize for CountedHeader {
    fn zcash_deserialize_from<R: io::Read>(
        reader: &mut ZcashReader<R>,
    ) -> Result<Self, SerializationError> {
        let header = CountedHeader {
            header: reader.read_value()?,
        };

        // We ignore the number of transactions in a header-only message,
        // it should always be zero.
        let _transaction_count: CompactSizeMessage = reader.read_value()?;

        Ok(header)
    }
}

impl ZcashSerialize for Block {
    #[inline(never)]
    fn zcash_serialize_into_vec(&self, out: &mut Vec<u8>) -> Result<(), std::io::Error> {
        self.zcash_serialize(out)
    }

    #[inline(never)]
    fn zcash_serialized_size(&self) -> usize {
        let tx_count: CompactSizeMessage = self
            .transactions
            .len()
            .try_into()
            .expect("transaction count fits in MAX_PROTOCOL_MESSAGE_LEN");
        let mut size = self.header.zcash_serialized_size() + tx_count.zcash_serialized_size();
        for tx in &self.transactions {
            size += tx.zcash_serialized_size();
        }
        size
    }

    fn zcash_serialize<W: io::Write + ?Sized>(&self, writer: &mut W) -> Result<(), io::Error> {
        // All block structs are validated when they are parsed.
        // So we don't need to check MAX_BLOCK_BYTES here, until
        // we start generating our own blocks (see #483).
        self.header.zcash_serialize(writer)?;
        self.transactions.zcash_serialize(writer)?;
        Ok(())
    }
}

impl Block {
    /// Decode a block from untrusted bytes, such as a peer message or an RPC request.
    ///
    /// # Consensus
    ///
    /// > The size of a block MUST be less than or equal to 2000000 bytes.
    ///
    /// <https://zips.z.cash/protocol/protocol.pdf#blockheader>
    ///
    /// The block parser does not enforce this rule. This method does, by rejecting `bytes`
    /// longer than [`MAX_BLOCK_BYTES`] before parsing anything, so `bytes` must hold the
    /// block's encoding and nothing after it. Like
    /// [`ZcashDeserialize::zcash_deserialize_from_slice`], it leaves `bytes` pointing to
    /// any unread bytes.
    pub fn zcash_deserialize_bounded(bytes: &mut &[u8]) -> Result<Self, SerializationError> {
        check_max_block_bytes(bytes.len(), "block is larger than MAX_BLOCK_BYTES")?;
        Self::zcash_deserialize_from_slice(bytes)
    }

    /// Parses a block from consecutive in-memory slices and returns the number of unread bytes.
    /// Nested decoders see the exact number of bytes left across slice boundaries.
    pub fn zcash_deserialize_bounded_from_slices(
        slices: &[&[u8]],
    ) -> Result<(Self, usize), SerializationError> {
        let len = slices
            .iter()
            .try_fold(0usize, |sum, chunk| sum.checked_add(chunk.len()))
            .ok_or(SerializationError::Parse(
                "block is larger than MAX_BLOCK_BYTES",
            ))?;
        check_max_block_bytes(len, "block is larger than MAX_BLOCK_BYTES")?;
        let input = BlockSlices {
            remaining: slices,
            current: &[],
        };
        // The parser reads `BlockSlices` directly, with no dynamic dispatch
        // per field.
        let mut reader = ZcashReader::from_bounded_stream(input, len);
        let block = Self::zcash_deserialize_from(&mut reader)?;
        Ok((
            block,
            reader
                .remaining_bytes()
                .expect("the reader has a byte limit"),
        ))
    }
}

struct BlockSlices<'a> {
    remaining: &'a [&'a [u8]],
    current: &'a [u8],
}

impl io::Read for BlockSlices<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        while self.current.is_empty() {
            let Some((next, rest)) = self.remaining.split_first() else {
                return Ok(0);
            };
            self.current = next;
            self.remaining = rest;
        }
        self.current.read(buffer)
    }
}

impl ZcashDeserialize for Block {
    crate::serialization::compile_deserialize_entry_points_here!();

    /// Decode a block without checking the block size limit.
    ///
    /// Use [`Block::zcash_deserialize_bounded`] for untrusted input.
    fn zcash_deserialize_from<R: io::Read>(
        reader: &mut ZcashReader<R>,
    ) -> Result<Self, SerializationError> {
        Ok(Block {
            header: reader.read_value()?,
            transactions: reader.read_value()?,
        })
    }
}

/// A serialized block.
///
/// Stores bytes that are guaranteed to be deserializable into a [`Block`].
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct SerializedBlock {
    bytes: Vec<u8>,
}

/// Build a [`SerializedBlock`] by serializing a block.
impl<B: Borrow<Block>> From<B> for SerializedBlock {
    fn from(block: B) -> Self {
        SerializedBlock {
            bytes: block
                .borrow()
                .zcash_serialize_to_vec()
                .expect("Writing to a `Vec` should never fail"),
        }
    }
}

/// Access the serialized bytes of a [`SerializedBlock`].
impl AsRef<[u8]> for SerializedBlock {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}

impl From<Vec<u8>> for SerializedBlock {
    fn from(bytes: Vec<u8>) -> Self {
        Self { bytes }
    }
}

impl FromHex for SerializedBlock {
    type Error = FromHexError;

    fn from_hex<T: AsRef<[u8]>>(hex: T) -> Result<Self, Self::Error> {
        let bytes = Vec::from_hex(hex)?;
        Ok(SerializedBlock { bytes })
    }
}

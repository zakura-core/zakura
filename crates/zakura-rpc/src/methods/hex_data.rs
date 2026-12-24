//! Hex encoding for byte payloads in RPC requests and responses, such as the
//! blocks in `submitblock` and the transactions in `getblocktemplate`.
//!
//! Payloads are megabytes of hex, and the `hex` crate's byte-at-a-time codec
//! took milliseconds per block. This module uses the SIMD codec from
//! `const-hex`, while keeping the inputs it accepts and the errors it reports
//! identical to the `hex` crate's.
//!
//! Use it with `#[serde(with = "...::hex_data")]` only for types whose hex form
//! is their raw bytes in order. Hashes display reversed bytes. The hashes of a
//! template's transactions use [`display_hash`], and others keep
//! `#[serde(with = "hex")]`.

use std::fmt;

use hex::FromHexError;
use serde::{de, Deserializer, Serializer};

use crate::server::jsonrpc::{is_writing_result, write_hex_str};

#[cfg(test)]
mod tests;

/// Deserialize hex-encoded strings to bytes.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct HexData(
    #[serde(serialize_with = "serialize", deserialize_with = "deserialize")] pub Vec<u8>,
);

/// Encodes bytes as lowercase hex, like `hex::encode`.
pub(crate) fn encode(bytes: impl AsRef<[u8]>) -> String {
    const_hex::encode(bytes)
}

/// Decodes upper or lower case hex, accepting and rejecting exactly the inputs
/// `hex::FromHex` does, with the same errors.
pub(crate) fn decode(hex: &[u8]) -> Result<Vec<u8>, FromHexError> {
    // `const-hex` strips an optional `0x` prefix, which the `hex` crate rejects.
    // Report the error `hex` does: an odd length first, then the `x`.
    if hex.len().is_multiple_of(2) && matches!(hex, [b'0', b'x' | b'X', ..]) {
        return Err(FromHexError::InvalidHexCharacter {
            c: char::from(hex[1]),
            index: 1,
        });
    }
    const_hex::decode(hex).map_err(|error| match error {
        const_hex::FromHexError::InvalidHexCharacter { c, index } => {
            FromHexError::InvalidHexCharacter { c, index }
        }
        const_hex::FromHexError::OddLength => FromHexError::OddLength,
        const_hex::FromHexError::InvalidStringLength => FromHexError::InvalidStringLength,
    })
}

/// Serializes bytes as a hex string, like `hex::serialize`.
///
/// In a method's response, the string is written as finished JSON. Hex has no characters that
/// JSON escapes, and looking for them one byte at a time took as long as the rest of a full block
/// template's encoding.
pub(crate) fn serialize<S, T>(bytes: &T, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
    T: AsRef<[u8]>,
{
    let bytes = bytes.as_ref();
    if !is_writing_result() {
        return serializer.serialize_str(&encode(bytes));
    }

    if bytes.is_empty() {
        return serializer.serialize_str("");
    }

    write_hex_str(bytes, serializer)
}

/// Deserializes a hex string into bytes, like `hex::deserialize`.
pub(crate) fn deserialize<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: From<Vec<u8>>,
{
    struct HexVisitor;

    impl de::Visitor<'_> for HexVisitor {
        type Value = Vec<u8>;

        fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
            formatter.write_str("a hex encoded string")
        }

        fn visit_str<E: de::Error>(self, data: &str) -> Result<Vec<u8>, E> {
            decode(data.as_bytes()).map_err(E::custom)
        }
    }

    deserializer.deserialize_str(HexVisitor).map(T::from)
}

/// Hex encoding for a 32-byte hash in display order, like `#[serde(with = "hex")]`.
///
/// A block template holds two hashes for each transaction, so they are encoded on the stack.
pub(crate) mod display_hash {
    use hex::FromHex;
    use serde::{Deserializer, Serializer};
    use zakura_chain::serialization::BytesInDisplayOrder;

    /// Serializes `hash` as `hex::serialize` does.
    pub(crate) fn serialize<S, T>(hash: &T, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
        T: BytesInDisplayOrder<true>,
    {
        let mut hex = const_hex::Buffer::<32>::new();
        serializer.serialize_str(hex.format(&hash.bytes_in_display_order()))
    }

    /// Deserializes a hash as `hex::deserialize` does.
    pub(crate) fn deserialize<'de, D, T>(deserializer: D) -> Result<T, D::Error>
    where
        D: Deserializer<'de>,
        T: FromHex,
        T::Error: std::fmt::Display,
    {
        hex::serde::deserialize(deserializer)
    }
}

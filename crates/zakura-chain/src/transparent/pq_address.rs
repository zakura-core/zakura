//! The standalone post-quantum (PQ) address: a string that names one PQ lock.
//!
//! This encoding is provisional until Common and Zakura finalize it, and this module is the
//! only place in Zakura that defines it. The layout matches the one in
//! [ztreamer#402](https://github.com/zcashlabs/ztreamer/pull/402).
//!
//! A PQ address is Bech32m ([BIP 350]), like a [ZIP 320] TEX address. Its data part is:
//!
//! 1. the lock's format, as one 5-bit word;
//! 2. the lock's scheme, as one 5-bit word;
//! 3. the lock's 32-byte commitment, regrouped from 8-bit bytes into 52 5-bit words, with
//!    4 zero padding bits at the end;
//! 4. the 6-word Bech32m checksum.
//!
//! So a PQ address has 60 characters after its `1` separator. A parser refuses non-zero
//! padding bits, a `(format, scheme)` pair that names no parameter set, a string of mixed
//! case, and a string longer than 90 characters, the BIP 350 limit.
//!
//! The human-readable part names the network, and each network has one:
//!
//! | Network                         | Human-readable part |
//! | ------------------------------- | ------------------- |
//! | Mainnet                         | `tpq`               |
//! | Testnet and configured testnets | `tpqtest`           |
//! | Regtest                         | `tpqregtest`        |
//!
//! [BIP 350]: https://github.com/bitcoin/bips/blob/master/bip-0350.mediawiki
//! [ZIP 320]: https://zips.z.cash/zip-0320

use std::{fmt, str::FromStr};

use bech32::{
    primitives::decode::UncheckedHrpstring, Bech32m, ByteIterExt, Fe32, Fe32IterExt, Hrp,
};

use crate::{
    parameters::NetworkKind,
    transparent::{PqLock, PqParameters, PQ_COMMITMENT_BYTES},
};

#[cfg(test)]
mod tests;

/// The number of 5-bit words that hold a commitment: 256 bits and 4 padding bits.
const COMMITMENT_WORDS: usize = (PQ_COMMITMENT_BYTES * 8).div_ceil(5);

/// The number of 5-bit words in a PQ address's data part, without the checksum: the
/// format word, the scheme word, then the commitment words.
const DATA_WORDS: usize = 2 + COMMITMENT_WORDS;

/// The maximum length of a Bech32m string, from BIP 350.
const MAX_LENGTH: usize = 90;

/// A PQ lock, and the network its address is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PqAddress {
    /// The network the address is for.
    network_kind: NetworkKind,
    /// The lock the address names.
    lock: PqLock,
}

/// The reason a string is not a PQ address.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PqAddressError {
    /// The string is not Bech32 characters with a human-readable part. A string of mixed
    /// case is not.
    #[error("invalid Bech32 string")]
    Encoding,

    /// The human-readable part is not a PQ address's.
    #[error("unknown PQ address prefix {0:?}")]
    UnknownPrefix(String),

    /// The address is for another network.
    #[error("the PQ address is for {found:?}, not {expected:?}")]
    WrongNetwork {
        /// The network the caller asked for.
        expected: NetworkKind,
        /// The network the address is for.
        found: NetworkKind,
    },

    /// The string is longer than the Bech32m limit.
    #[error("the PQ address has {0} characters, more than {MAX_LENGTH}")]
    TooLong(usize),

    /// The checksum is not a valid Bech32m checksum. A Bech32 checksum is invalid.
    #[error("invalid Bech32m checksum")]
    Checksum,

    /// The commitment's padding bits are not zero.
    #[error("invalid Bech32m padding")]
    Padding,

    /// The data part, without the checksum, does not have [`DATA_WORDS`] words.
    #[error("the PQ address holds {0} data words, not {DATA_WORDS}")]
    Length(usize),

    /// The format and scheme pair names no parameter set.
    #[error("format {format} and scheme {scheme} name no PQ parameter set")]
    UndefinedParameters {
        /// The format word.
        format: u8,
        /// The scheme word.
        scheme: u8,
    },
}

impl PqAddress {
    /// Returns the address of `lock` on `network_kind`.
    pub fn new(network_kind: NetworkKind, lock: PqLock) -> Self {
        Self { network_kind, lock }
    }

    /// Returns the network the address is for.
    pub fn network_kind(&self) -> NetworkKind {
        self.network_kind
    }

    /// Returns the lock the address names.
    pub fn lock(&self) -> PqLock {
        self.lock
    }

    /// Parses `s` as a PQ address for `network_kind`.
    ///
    /// # Errors
    ///
    /// Returns [`PqAddressError::WrongNetwork`] for a valid address of another network, and
    /// the [`FromStr`] errors for a string that is not a PQ address.
    pub fn parse(s: &str, network_kind: NetworkKind) -> Result<Self, PqAddressError> {
        let address: Self = s.parse()?;

        if address.network_kind != network_kind {
            return Err(PqAddressError::WrongNetwork {
                expected: network_kind,
                found: address.network_kind,
            });
        }

        Ok(address)
    }

    /// Returns the human-readable part of PQ addresses on `network_kind`.
    fn prefix(network_kind: NetworkKind) -> &'static str {
        match network_kind {
            NetworkKind::Mainnet => "tpq",
            NetworkKind::Testnet => "tpqtest",
            NetworkKind::Regtest => "tpqregtest",
        }
    }

    /// Returns the network whose PQ addresses have the human-readable part `prefix`.
    fn network_kind_for_prefix(prefix: &str) -> Option<NetworkKind> {
        [
            NetworkKind::Mainnet,
            NetworkKind::Testnet,
            NetworkKind::Regtest,
        ]
        .into_iter()
        .find(|network_kind| Self::prefix(*network_kind) == prefix)
    }
}

impl fmt::Display for PqAddress {
    #[allow(clippy::unwrap_in_result)]
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let prefix = Hrp::parse_unchecked(Self::prefix(self.network_kind));
        let parameters = self.lock.parameters;
        let header = [parameters.format(), parameters.scheme()].map(|word| {
            Fe32::try_from(word).expect("every defined format and scheme fits in a 5-bit word")
        });
        let commitment = self.lock.commitment.into_iter().bytes_to_fes();

        for c in header
            .into_iter()
            .chain(commitment)
            .with_checksum::<Bech32m>(&prefix)
            .chars()
        {
            fmt::Write::write_char(f, c)?;
        }

        Ok(())
    }
}

/// Parses a PQ address for any network, and takes the network from its human-readable part.
/// Use [`PqAddress::parse`] to accept one network only.
impl FromStr for PqAddress {
    type Err = PqAddressError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let unchecked = UncheckedHrpstring::new(s).map_err(|_| PqAddressError::Encoding)?;

        let prefix = unchecked.hrp().to_lowercase();
        let network_kind =
            Self::network_kind_for_prefix(&prefix).ok_or(PqAddressError::UnknownPrefix(prefix))?;

        // The bech32 crate allows Bech32m strings up to 1023 characters, so check the BIP 350
        // limit here.
        if s.len() > MAX_LENGTH {
            return Err(PqAddressError::TooLong(s.len()));
        }

        let checked = unchecked
            .validate_and_remove_checksum::<Bech32m>()
            .map_err(|_| PqAddressError::Checksum)?;

        let words: Vec<Fe32> = checked.fe32_iter::<std::iter::Empty<u8>>().collect();
        let words: [Fe32; DATA_WORDS] = words
            .try_into()
            .map_err(|words: Vec<Fe32>| PqAddressError::Length(words.len()))?;
        let [format, scheme, commitment_words @ ..] = words;

        // The padding is the low bits of the last word, which hold no commitment bits.
        let padding_bits = COMMITMENT_WORDS * 5 - PQ_COMMITMENT_BYTES * 8;
        if commitment_words[COMMITMENT_WORDS - 1].to_u8() & ((1 << padding_bits) - 1) != 0 {
            return Err(PqAddressError::Padding);
        }

        let mut commitment = [0; PQ_COMMITMENT_BYTES];
        for (byte, value) in commitment
            .iter_mut()
            .zip(commitment_words.into_iter().fes_to_bytes())
        {
            *byte = value;
        }

        let (format, scheme) = (format.to_u8(), scheme.to_u8());
        let parameters = PqParameters::from_header(format, scheme)
            .ok_or(PqAddressError::UndefinedParameters { format, scheme })?;

        Ok(Self::new(
            network_kind,
            PqLock {
                parameters,
                commitment,
            },
        ))
    }
}

impl serde::Serialize for PqAddress {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.collect_str(self)
    }
}

impl<'de> serde::Deserialize<'de> for PqAddress {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let encoded = <String as serde::Deserialize>::deserialize(deserializer)?;
        encoded.parse().map_err(serde::de::Error::custom)
    }
}

//! The post-quantum (PQ) address: a string that names one PQ lock.
//!
//! A PQ address is a [ZIP 316] Revision 2 `tu` Unified Address whose only data item is
//! the lock's PQ receiver. Common's `zcash_address::unified::pq_lookup` defines the rule
//! and the encoding, and this module adapts it to [`PqLock`] and [`NetworkKind`]:
//!
//! - The human-readable part names the network: `tu` (Mainnet), `tutest` (Testnet and
//!   configured testnets) or `turegtest` (Regtest).
//! - Address Expiry items are parsed and ignored, because an expired address can still hold
//!   coins. Other MUST-understand metadata makes the address invalid.
//! - A string longer than 256 characters is refused before decoding.
//! - Every spelling of a lock has one canonical string: lowercase, without metadata. The
//!   [`Display`](fmt::Display) form is that string, so replies name a lock the same way
//!   whichever spelling the caller sent.
//!
//! Typecode 4 selects format 0. Its 33-byte receiver holds the scheme byte and the
//! 32-byte script commitment. Unknown schemes have no coins under the current consensus rules.
//!
//! [ZIP 316]: https://zips.z.cash/zip-0316

use std::{fmt, str::FromStr};

use zcash_address::constants::{mainnet, regtest, testnet};
use zcash_address::unified::{
    pq_lookup::{self, PqLookupError},
    PqReceiver, PqScheme,
};

use crate::{parameters::NetworkKind, transparent::PqLock};

/// The only PQ output format that a PQ address names: typecode 4 selects it.
const PQ_ADDRESS_FORMAT: u8 = 0;

#[cfg(test)]
mod tests;

/// A PQ receiver and the network its address is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PqAddress {
    /// The network the address is for.
    network_kind: NetworkKind,
    /// The receiver that the address names.
    receiver: PqReceiver,
}

/// The reason a string is not a PQ address.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum PqAddressError {
    /// The string does not have a `tu` prefix, so it is not meant as a PQ address.
    #[error("not a PQ address: the prefix is not tu, tutest or turegtest")]
    NotPqPrefix,

    /// The address is for another network.
    #[error("the PQ address is for {found:?}, not {expected:?}")]
    WrongNetwork {
        /// The network the caller asked for.
        expected: NetworkKind,
        /// The network the address is for.
        found: NetworkKind,
    },

    /// The string is a Unified Address, but not a PQ address.
    #[error(transparent)]
    Lookup(PqLookupError),
}

impl From<PqLookupError> for PqAddressError {
    fn from(error: PqLookupError) -> Self {
        match error {
            PqLookupError::WrongNetwork { expected, found } => Self::WrongNetwork {
                expected: expected.into(),
                found: found.into(),
            },
            error => Self::Lookup(error),
        }
    }
}

impl PqAddress {
    /// Returns the address of `lock` on `network_kind`.
    ///
    /// A PQ address names a format 0 lock, so `lock` must have format 0. Every lock that
    /// [`Self::lock`] returns does.
    pub fn new(network_kind: NetworkKind, lock: PqLock) -> Self {
        debug_assert_eq!(
            lock.format, PQ_ADDRESS_FORMAT,
            "a PQ address names a format 0 lock"
        );
        Self {
            network_kind,
            receiver: PqReceiver::new(PqScheme::from_byte(lock.scheme), lock.commitment),
        }
    }

    /// Returns the network the address is for.
    pub fn network_kind(&self) -> NetworkKind {
        self.network_kind
    }

    /// Returns the lock that this receiver names, if rules this node knows define its
    /// scheme: format 0, the receiver's scheme, and its commitment.
    ///
    /// The transaction verifier refuses every other pair before a coin is stored, so the
    /// lock of an unknown scheme would have no coins.
    pub fn lock(&self) -> Option<PqLock> {
        let lock = PqLock {
            format: PQ_ADDRESS_FORMAT,
            scheme: self.receiver.scheme().byte(),
            commitment: *self.receiver.commitment(),
        };
        lock.parameters().is_some().then_some(lock)
    }

    /// Parses `s` as a PQ address for `network_kind`.
    ///
    /// # Errors
    ///
    /// Returns [`PqAddressError::NotPqPrefix`] for a string without a `tu` prefix,
    /// [`PqAddressError::WrongNetwork`] for a valid address of another network, and another
    /// error for a `tu` string that is not a valid PQ address.
    pub fn parse(s: &str, network_kind: NetworkKind) -> Result<Self, PqAddressError> {
        if !has_pq_prefix(s) {
            return Err(PqAddressError::NotPqPrefix);
        }

        let lookup = pq_lookup::parse(s, network_kind.into())?;
        Ok(Self {
            network_kind,
            receiver: lookup.receiver(),
        })
    }
}

/// Returns true if the human-readable part of `s`, the text before its last `1`, is the
/// Revision 2 `tu` prefix of any network, in either case.
fn has_pq_prefix(s: &str) -> bool {
    let Some((prefix, _)) = s.rsplit_once('1') else {
        return false;
    };
    [
        mainnet::HRP_UNIFIED_ADDRESS_R2_TI,
        testnet::HRP_UNIFIED_ADDRESS_R2_TI,
        regtest::HRP_UNIFIED_ADDRESS_R2_TI,
    ]
    .iter()
    .any(|pq_prefix| prefix.eq_ignore_ascii_case(pq_prefix))
}

/// Writes the canonical string of the address.
impl fmt::Display for PqAddress {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(&pq_lookup::encode(self.network_kind.into(), self.receiver))
    }
}

/// Parses a PQ address for any network, and takes the network from its human-readable part.
/// Use [`PqAddress::parse`] to accept one network only.
impl FromStr for PqAddress {
    type Err = PqAddressError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match Self::parse(s, NetworkKind::Mainnet) {
            Err(PqAddressError::WrongNetwork { found, .. }) => Self::parse(s, found),
            result => result,
        }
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

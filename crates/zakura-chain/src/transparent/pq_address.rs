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
//! The PQ receiver's typecode is provisional, so the strings change when the ZIP process
//! assigns it.
//!
//! [ZIP 316]: https://zips.z.cash/zip-0316

use std::{fmt, str::FromStr};

use zcash_address::unified::{
    pq_lookup::{self, PqLookupError},
    PqScheme,
};
use zcash_protocol::constants::{mainnet, regtest, testnet};

use crate::{
    parameters::NetworkKind,
    transparent::{PqLock, PqParameters},
};

#[cfg(test)]
mod tests;

/// A PQ lock, and the network its address is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PqAddress {
    /// The network the address is for.
    network_kind: NetworkKind,
    /// The lock the address names.
    lock: PqLock,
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

    /// The receiver's scheme names no parameter set that Zakura supports.
    #[error("the PQ receiver's scheme {0:?} names no supported parameter set")]
    UnsupportedScheme(PqScheme),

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
    /// Returns [`PqAddressError::NotPqPrefix`] for a string without a `tu` prefix,
    /// [`PqAddressError::WrongNetwork`] for a valid address of another network, and another
    /// error for a `tu` string that is not a valid PQ address.
    pub fn parse(s: &str, network_kind: NetworkKind) -> Result<Self, PqAddressError> {
        if !has_pq_prefix(s) {
            return Err(PqAddressError::NotPqPrefix);
        }

        let lookup = pq_lookup::parse(s, network_kind.into())?;
        let scheme = lookup.scheme();
        let parameters = PqParameters::from_header(scheme.format(), scheme.scheme())
            .ok_or(PqAddressError::UnsupportedScheme(scheme))?;

        Ok(Self::new(
            network_kind,
            PqLock {
                parameters,
                commitment: *lookup.commitment(),
            },
        ))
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

/// Returns Common's scheme for `parameters`.
fn scheme(parameters: PqParameters) -> PqScheme {
    match parameters {
        PqParameters::Bonsai => PqScheme::Bonsai,
    }
}

/// Writes the canonical string of the address.
impl fmt::Display for PqAddress {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(&pq_lookup::encode(
            self.network_kind.into(),
            scheme(self.lock.parameters),
            self.lock.commitment,
        ))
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

//! The shielded chain value pools that node policy can refuse and that consensus can freeze.

use std::{fmt, str::FromStr};

use serde::{Deserialize, Serialize};

/// A shielded pool that a node can refuse transactions in, and that a shielded pool freeze can
/// apply to.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Deserialize, Serialize)]
#[cfg_attr(
    any(test, feature = "proptest-impl"),
    derive(proptest_derive::Arbitrary)
)]
#[serde(rename_all = "lowercase")]
pub enum ShieldedPool {
    /// The Sapling pool.
    Sapling,
    /// The Orchard pool.
    Orchard,
    /// The Ironwood pool.
    Ironwood,
}

impl ShieldedPool {
    /// Every shielded pool.
    pub const ALL: [Self; 3] = [Self::Sapling, Self::Orchard, Self::Ironwood];
}

impl fmt::Display for ShieldedPool {
    /// Writes the pool's name as the config file and command line spell it.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Sapling => "sapling",
            Self::Orchard => "orchard",
            Self::Ironwood => "ironwood",
        })
    }
}

impl FromStr for ShieldedPool {
    type Err = String;

    /// Parses a pool name as the config file spells it, for the command line.
    fn from_str(name: &str) -> Result<Self, Self::Err> {
        match name {
            "sapling" => Ok(Self::Sapling),
            "orchard" => Ok(Self::Orchard),
            "ironwood" => Ok(Self::Ironwood),
            _ => Err(format!(
                "unknown shielded pool {name:?}, expected sapling, orchard or ironwood"
            )),
        }
    }
}

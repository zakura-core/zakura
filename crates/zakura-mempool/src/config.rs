//! The pool core's settings.
//!
//! These are only what the machine and its storage read. The node builds them
//! from its own user config, so this crate does not depend on it.

use std::{fmt, str::FromStr, time::Duration};

use serde::{Deserialize, Serialize};
use zakura_chain::parameters::Network;

/// What the pool core's storage is limited by.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Config {
    /// The most ZIP-401 cost the pool holds. A full pool evicts the
    /// transactions that pay the lowest fee per unit of cost, but only for a
    /// transaction that pays more. This is ZIP-401's `mempooltxcostlimit`.
    pub tx_cost_limit: u64,

    /// How long the ids of expired, mined and double-spent transactions are
    /// remembered. This is ZIP-401's `mempoolevictionmemoryminutes`.
    pub eviction_memory_time: Duration,

    /// The largest standard `OP_RETURN` output script, in bytes, including the
    /// opcode and the push overhead.
    pub max_datacarrier_bytes: u32,

    /// The shielded pools whose transactions the pool refuses. See
    /// [`standardness`](crate::standardness).
    pub reject_shielded_pools: Vec<ShieldedPool>,

    /// The chain the pool serves. Its post-quantum activation height decides which
    /// standardness rules a transaction is judged by.
    pub network: Network,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            // [ZIP-401] Consensus rules:
            //
            // > There MUST be a configuration option mempooltxcostlimit,
            // > which SHOULD default to 80000000.
            // >
            // > There MUST be a configuration option mempoolevictionmemoryminutes,
            // > which SHOULD default to 60 [minutes].
            //
            // [ZIP-401]: https://zips.z.cash/zip-0401#specification
            tx_cost_limit: 80_000_000,
            eviction_memory_time: Duration::from_secs(60 * 60),
            max_datacarrier_bytes: DEFAULT_MAX_DATACARRIER_BYTES,
            reject_shielded_pools: Vec::new(),
            network: Network::default(),
        }
    }
}

/// A shielded pool whose transactions a node can refuse in its mempool.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[cfg_attr(
    any(test, feature = "proptest-impl"),
    derive(proptest_derive::Arbitrary)
)]
#[serde(rename_all = "lowercase")]
pub enum ShieldedPool {
    /// Transactions with a Sapling bundle.
    Sapling,
    /// Transactions with an Orchard bundle.
    Orchard,
    /// Transactions with an Ironwood bundle.
    Ironwood,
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

/// The default largest standard `OP_RETURN` output script, in bytes.
///
/// Equivalent to zcashd's `MAX_OP_RETURN_RELAY`:
/// <https://github.com/zcash/zcash/blob/v6.10.0/src/script/standard.h#L22-L26>
pub const DEFAULT_MAX_DATACARRIER_BYTES: u32 = 83;

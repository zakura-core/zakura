//! The sections of a recovery tree, and the file that lists their roots for wallets.
//!
//! `docs/design/pq-recovery-trees.md` specifies the file. A node never reads one.

use hex::FromHex;
use serde::{Deserialize, Deserializer, Serialize};
use thiserror::Error;

use zakura_chain::{
    block::{self, Height},
    recovery_tree::{Node, RecoveryPool},
    shielded_pool::ShieldedPool,
};

use super::snapshot::serialize_hex;

#[cfg(test)]
mod tests;

/// The bytes that start a section roots file.
const MAGIC: [u8; 4] = *b"ZRSR";

/// The version of the file format.
const VERSION: u8 = 1;

/// The size of the sections of a recovery tree: a section at level `L` has room for `2^L` notes.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "u8", into = "u8")]
pub struct RecoverySectionLevel(u8);

/// An error from a section level that is not supported.
#[derive(Copy, Clone, Debug, Error, Eq, PartialEq)]
#[error("the section level must be from 1 to 16, not {0}")]
pub struct RecoverySectionLevelError(u8);

impl RecoverySectionLevel {
    /// The level that wallets expect: 65,536 notes in a section. Smaller sections are for tests.
    pub const PRODUCTION: Self = Self(16);

    /// Returns the level of a section root above the leaves.
    pub(super) fn get(self) -> u8 {
        self.0
    }

    /// Returns the number of notes in a full section.
    pub(super) fn notes(self) -> u64 {
        1 << self.0
    }
}

impl TryFrom<u8> for RecoverySectionLevel {
    type Error = RecoverySectionLevelError;

    fn try_from(level: u8) -> Result<Self, Self::Error> {
        if (1..=Self::PRODUCTION.0).contains(&level) {
            Ok(Self(level))
        } else {
            Err(RecoverySectionLevelError(level))
        }
    }
}

impl From<RecoverySectionLevel> for u8 {
    fn from(level: RecoverySectionLevel) -> Self {
        level.0
    }
}

/// The root of one section of a recovery tree.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoverySectionRoot {
    /// The node above all notes of the section.
    #[serde(
        serialize_with = "serialize_hex",
        deserialize_with = "deserialize_hash"
    )]
    pub root: [u8; 32],
    /// The height of the block with the last note of the section. If the section has room for more
    /// notes, this is the last block that the tree holds.
    pub end_height: Height,
}

/// Reads a hash from hex.
fn deserialize_hash<'de, D: Deserializer<'de>>(deserializer: D) -> Result<[u8; 32], D::Error> {
    FromHex::from_hex(String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
}

/// A recovery tree with notes, and the roots of its sections.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct PoolSections {
    pub(super) pool: ShieldedPool,
    /// The last block that the tree holds.
    pub(super) height: Height,
    pub(super) hash: block::Hash,
    pub(super) notes: u64,
    pub(super) root: [u8; 32],
    /// Every section in order. The last one can have room for more notes.
    pub(super) sections: Vec<RecoverySectionRoot>,
}

/// Returns the root of the tree with these `sections`, or `None` if there are none.
///
/// The caller checks that this many sections fit in a tree of this depth.
pub(super) fn root_of_sections<P: RecoveryPool, const DEPTH: u8>(
    level: RecoverySectionLevel,
    sections: impl IntoIterator<Item = RecoverySectionRoot>,
) -> Option<[u8; 32]> {
    let mut nodes: Vec<_> = sections
        .into_iter()
        .map(|section| Node::<P>::from_bytes(section.root))
        .collect();

    for level in level.get()..DEPTH {
        nodes = nodes
            .chunks(2)
            .zip(0_u32..)
            .map(|(children, index)| {
                // This is the first leaf below the node, so it is a position in the tree.
                let position = (2 * index) << level;
                Node::parent(level, position, &children[0], children.get(1))
            })
            .collect();
    }
    nodes.first().map(|root| root.to_bytes())
}

/// Returns the contents of a section roots file. The `pools` are in the order Sapling, Orchard,
/// Ironwood.
pub(super) fn encode_file(
    network_name: &str,
    level: RecoverySectionLevel,
    pools: &[PoolSections],
) -> Vec<u8> {
    let name_length = u8::try_from(network_name.len())
        .expect("a network name has at most MAX_NETWORK_NAME_LENGTH bytes, which is 30");
    let pool_count = u8::try_from(pools.len()).expect("there are three pools");

    let mut file = MAGIC.to_vec();
    file.extend([VERSION, name_length]);
    file.extend(network_name.as_bytes());
    file.extend([level.get(), pool_count]);

    for pool in pools {
        let section_count = u32::try_from(pool.sections.len())
            .expect("a tree has at most 2^32 notes, and a section has room for at least two");

        file.push(match pool.pool {
            ShieldedPool::Sapling => b'S',
            ShieldedPool::Orchard => b'O',
            ShieldedPool::Ironwood => b'I',
        });
        file.extend(pool.height.0.to_le_bytes());
        file.extend(pool.hash.0);
        file.extend(pool.notes.to_le_bytes());
        file.extend(pool.root);
        file.extend(section_count.to_le_bytes());
        for section in &pool.sections {
            file.extend(section.root);
            file.extend(section.end_height.0.to_le_bytes());
        }
    }
    file
}

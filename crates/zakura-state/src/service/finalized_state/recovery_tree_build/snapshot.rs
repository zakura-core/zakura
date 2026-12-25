//! Encode recovery snapshots and validate them before resuming a build.

use serde::{Deserialize, Serialize};
use zakura_chain::{
    block::{self, Height},
    recovery_tree::{RecoveryPool, RecoveryTree, RECOVERY_TREE_CONSTRUCTION},
    shielded_pool::ShieldedPool,
};

use super::{
    last_block, Network, PoolBuild, RecoverySectionLevel, RecoverySectionRoot,
    RecoveryTreeBuildError, RecoveryTreeBuilder, WitnessState, ZakuraDb,
};

/// The recovery trees at the end of one block.
///
/// This is enough to continue a build. The block hash ties it to one chain, but nothing on the
/// chain commits to the trees, so it has to come from a trusted source.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryTreeSnapshot {
    /// The [`RECOVERY_TREE_CONSTRUCTION`] of the trees.
    pub construction: String,
    /// The name of the network.
    pub network: String,
    /// The height of the last block that the build read.
    pub height: Height,
    /// The hash of that block, in the byte order that block explorers show.
    #[serde(with = "hex_hash")]
    pub hash: block::Hash,
    /// The size of the sections whose roots the trees have, if they were recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub section_level: Option<RecoverySectionLevel>,
    /// The Sapling tree, if it was built.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sapling: Option<SavedRecoveryTree>,
    /// The Orchard tree, if it was built.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orchard: Option<SavedRecoveryTree>,
    /// The Ironwood tree, if it was built.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ironwood: Option<SavedRecoveryTree>,
    /// The followed note and its current path, once the build has reached it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub witness: Option<RecoveryPathReport>,
    /// The pool and position of the followed note, until the build has reached it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub awaited_note: Option<(ShieldedPool, u64)>,
}

/// One tree in a [`RecoveryTreeSnapshot`].
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SavedRecoveryTree {
    /// The last block that the tree holds, or `None` if it holds no block.
    ///
    /// This is below the height of the snapshot if the tree ended before that. The network name does
    /// not say when that happens, so without this a tree that was built with another height would look
    /// right.
    pub last_height: Option<Height>,
    /// The encoded tree.
    #[serde(serialize_with = "serialize_hex", deserialize_with = "deserialize_hex")]
    pub tree: Vec<u8>,
    /// The roots of the full sections of the tree, if they were recorded.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub section_roots: Vec<RecoverySectionRoot>,
}

/// Writes a block hash as hex, in display order.
mod hex_hash {
    use serde::{Deserialize, Deserializer, Serializer};
    use zakura_chain::block;

    pub fn serialize<S: Serializer>(hash: &block::Hash, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(hash)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<block::Hash, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

/// The Merkle path of a note in a recovery tree.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryPathReport {
    /// The pool.
    pub pool: ShieldedPool,
    /// The position of the note.
    pub position: u64,
    /// The contents of the leaf, before it is hashed.
    #[serde(serialize_with = "serialize_hex", deserialize_with = "deserialize_hex")]
    pub leaf: Vec<u8>,
    /// The sibling at each level, from the leaf up. It is `None` where the tree has no note below the
    /// right child yet.
    #[serde(
        serialize_with = "serialize_path",
        deserialize_with = "deserialize_path"
    )]
    pub path: Vec<Option<[u8; 32]>>,
}

fn deserialize_hex<'de, D: serde::Deserializer<'de>>(decoder: D) -> Result<Vec<u8>, D::Error> {
    hex::decode(String::deserialize(decoder)?).map_err(serde::de::Error::custom)
}

fn deserialize_path<'de, D: serde::Deserializer<'de>>(
    decoder: D,
) -> Result<Vec<Option<[u8; 32]>>, D::Error> {
    use hex::FromHex;
    Vec::<Option<String>>::deserialize(decoder)?
        .into_iter()
        .map(|hash| hash.map(<[u8; 32]>::from_hex).transpose())
        .collect::<Result<_, _>>()
        .map_err(serde::de::Error::custom)
}

/// Writes bytes as hex.
pub(super) fn serialize_hex<S: serde::Serializer>(
    bytes: &impl AsRef<[u8]>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_str(&hex::encode(bytes))
}

/// Writes each hash of a path as hex, or null where there is none.
fn serialize_path<S: serde::Serializer>(
    path: &[Option<[u8; 32]>],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_seq(path.iter().map(|hash| hash.map(hex::encode)))
}

impl<P: RecoveryPool, const DEPTH: u8> PoolBuild<P, DEPTH> {
    /// Continues from the `saved` tree of a snapshot at `height`.
    fn resume(
        network: &Network,
        sapling_freeze: Option<Height>,
        height: Height,
        section_level: Option<RecoverySectionLevel>,
        saved: &SavedRecoveryTree,
    ) -> Result<Self, RecoveryTreeBuildError> {
        let tree = RecoveryTree::from_bytes(&saved.tree).map_err(|source| {
            RecoveryTreeBuildError::SnapshotTree {
                pool: P::POOL,
                source,
            }
        })?;
        let mut build = Self::new(network, sapling_freeze, tree);
        let expected = last_block(&build.blocks, height);
        if saved.last_height != expected {
            return Err(RecoveryTreeBuildError::SnapshotLastBlock {
                pool: P::POOL,
                snapshot: saved.last_height,
                expected,
            });
        }
        build.full_sections = saved.section_roots.clone();
        if !build.has_valid_sections(section_level, expected) {
            return Err(RecoveryTreeBuildError::SnapshotSectionRoots(P::POOL));
        }
        Ok(build)
    }

    /// Saves the tree for a snapshot at `height`.
    fn save(&self, height: Height) -> SavedRecoveryTree {
        SavedRecoveryTree {
            last_height: last_block(&self.blocks, height),
            tree: self.tree.to_bytes(),
            section_roots: self.full_sections.clone(),
        }
    }

    fn restore_path(&mut self, saved: &RecoveryPathReport) -> Result<(), RecoveryTreeBuildError>
    where
        P::Leaf: for<'a> TryFrom<&'a [u8]>,
    {
        let invalid = || RecoveryTreeBuildError::SnapshotWitness(P::POOL);
        let leaf = saved.leaf.as_slice().try_into().map_err(|_| invalid())?;
        let witness = self
            .tree
            .restore_witness(saved.position, &leaf, &saved.path)
            .ok_or_else(invalid)?;
        self.witness = WitnessState::Following { leaf, witness };
        Ok(())
    }
}

impl RecoveryTreeBuilder {
    /// Continues the build that `snapshot` came from.
    ///
    /// Like [`Self::reports`], this checks the note counts where it can, so that a wrong snapshot
    /// is refused before the build adds to it.
    pub fn resume(
        db: ZakuraDb,
        snapshot: &RecoveryTreeSnapshot,
        sapling_freeze: Option<Height>,
    ) -> Result<Self, RecoveryTreeBuildError> {
        if snapshot.construction != RECOVERY_TREE_CONSTRUCTION {
            return Err(RecoveryTreeBuildError::SnapshotConstruction {
                snapshot: snapshot.construction.clone(),
            });
        }
        let network = db.network();
        let database = network.to_string();
        if snapshot.network != database {
            return Err(RecoveryTreeBuildError::SnapshotNetwork {
                snapshot: snapshot.network.clone(),
                database,
            });
        }
        if db.try_hash(snapshot.height)? != Some(snapshot.hash) {
            return Err(RecoveryTreeBuildError::SnapshotBlock {
                height: snapshot.height,
                hash: snapshot.hash,
            });
        }

        let mut builder = Self {
            db,
            next_height: Height(snapshot.height.0 + 1),
            section_level: snapshot.section_level,
            sapling: snapshot
                .sapling
                .as_ref()
                .map(|saved| {
                    PoolBuild::resume(
                        &network,
                        sapling_freeze,
                        snapshot.height,
                        snapshot.section_level,
                        saved,
                    )
                })
                .transpose()?,
            orchard: snapshot
                .orchard
                .as_ref()
                .map(|saved| {
                    PoolBuild::resume(
                        &network,
                        sapling_freeze,
                        snapshot.height,
                        snapshot.section_level,
                        saved,
                    )
                })
                .transpose()?,
            ironwood: snapshot
                .ironwood
                .as_ref()
                .map(|saved| {
                    PoolBuild::resume(
                        &network,
                        sapling_freeze,
                        snapshot.height,
                        snapshot.section_level,
                        saved,
                    )
                })
                .transpose()?,
        };
        if builder.pools().is_empty() {
            return Err(RecoveryTreeBuildError::EmptySnapshot);
        }
        builder.reports_at(snapshot.height)?;
        if snapshot.witness.is_some() && snapshot.awaited_note.is_some() {
            return Err(RecoveryTreeBuildError::ConflictingSnapshotNotes);
        }
        if let Some(saved) = &snapshot.witness {
            match saved.pool {
                ShieldedPool::Sapling => builder
                    .sapling
                    .as_mut()
                    .map(|build| build.restore_path(saved)),
                ShieldedPool::Orchard => builder
                    .orchard
                    .as_mut()
                    .map(|build| build.restore_path(saved)),
                ShieldedPool::Ironwood => builder
                    .ironwood
                    .as_mut()
                    .map(|build| build.restore_path(saved)),
            }
            .ok_or(RecoveryTreeBuildError::WitnessPool(saved.pool))??;
        }
        if let Some((pool, position)) = snapshot.awaited_note {
            builder.follow_note(pool, position)?;
        }
        Ok(builder)
    }

    /// Returns a snapshot that [`Self::resume`] can continue from.
    ///
    /// The snapshot also has the followed note, so the build continues to follow it.
    pub fn snapshot(&self) -> Result<Option<RecoveryTreeSnapshot>, RecoveryTreeBuildError> {
        let Some((height, hash)) = self.built_block()? else {
            return Ok(None);
        };
        let witness = self.path();
        Ok(Some(RecoveryTreeSnapshot {
            construction: RECOVERY_TREE_CONSTRUCTION.to_owned(),
            section_level: self.section_level,
            network: self.db.network().to_string(),
            height,
            hash,
            sapling: self.sapling.as_ref().map(|build| build.save(height)),
            orchard: self.orchard.as_ref().map(|build| build.save(height)),
            ironwood: self.ironwood.as_ref().map(|build| build.save(height)),
            awaited_note: if witness.is_none() {
                self.selected_note()
            } else {
                None
            },
            witness,
        }))
    }
}

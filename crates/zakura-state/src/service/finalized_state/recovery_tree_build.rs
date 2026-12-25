//! Builds post-quantum recovery trees from the blocks of an existing database.
//!
//! A recovery tree holds the notes of a shielded pool under a hash that stays safe when discrete
//! logarithms are easy to find, see [`zakura_chain::recovery_tree`]. This module replays stored
//! blocks to build one. It only reads the database, and runs outside the block commit path.

use std::{
    iter,
    num::NonZeroU32,
    ops::{Bound, Range},
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use zakura_chain::{
    block::{self, Height},
    parameters::{Network, NetworkUpgrade},
    recovery_tree::{
        Ironwood, Orchard, RecoveryPool, RecoveryTree, RecoveryTreeDecodeError, RecoveryTreeError,
        RecoveryWitness, Sapling, CLOSED_POOL_DEPTH, IRONWOOD_DEPTH,
    },
    shielded_pool::ShieldedPool,
    transaction::Transaction,
};

use crate::{
    service::finalized_state::{ZakuraDb, MAX_ON_DISK_HEIGHT},
    TransactionLocation,
};

/// An error from building recovery trees.
#[derive(Debug, Error)]
pub enum RecoveryTreeBuildError {
    /// None of the selected pools exists on this network.
    #[error("none of the selected shielded pools is active on this network")]
    NoActivePool,

    /// The database has no blocks.
    #[error("the state database is empty")]
    EmptyDatabase,

    /// The database does not reach the requested height.
    #[error("can't build to height {}, the finalized tip is {}", height.0, tip.0)]
    AboveTip {
        /// The requested height.
        height: Height,
        /// The finalized tip.
        tip: Height,
    },

    /// No selected pool is active at the requested height.
    #[error(
        "can't build to height {}, none of the selected shielded pools is active before height {}",
        height.0,
        activation.0
    )]
    NotActiveYet {
        /// The requested height.
        height: Height,
        /// The first height at which one of the pools is active.
        activation: Height,
    },

    /// The requested height is below the blocks that are already in the trees.
    #[error("can't build to height {}, the next block to add is {}", height.0, next.0)]
    BelowNext {
        /// The requested height.
        height: Height,
        /// The next block to add.
        next: Height,
    },

    /// The database does not have every transaction of a block, for example because it is pruned.
    #[error("block {} has missing transactions, so no later root can be computed", .0 .0)]
    MissingBlockBody(Height),

    /// The database could not say how many transactions a block has.
    ///
    /// This can happen in a long read-only scan next to a running node, because the node replaces
    /// database files that the scan has not opened yet. A new scan opens the new files.
    #[error("can't check that every transaction of block {} was read", height.0)]
    TransactionCount {
        /// The block.
        height: Height,
        /// The database error.
        source: rocksdb::Error,
    },

    /// The notes of a block could not be added.
    #[error("can't add the notes of block {} to the {pool} recovery tree", height.0)]
    Append {
        /// The pool.
        pool: ShieldedPool,
        /// The block.
        height: Height,
        /// Why the notes were refused.
        source: RecoveryTreeError,
    },

    /// A recovery tree does not have as many notes as the pool's note commitment tree.
    #[error(
        "at height {} the {pool} recovery tree has {recovery} notes, but the note commitment \
         tree has {original}",
        height.0
    )]
    NoteCount {
        /// The pool.
        pool: ShieldedPool,
        /// The height of the comparison.
        height: Height,
        /// The number of notes in the recovery tree.
        recovery: u64,
        /// The number of notes in the note commitment tree.
        original: u64,
    },

    /// A snapshot was made on another network.
    #[error("the snapshot is for {snapshot}, but the database is for {database}")]
    SnapshotNetwork {
        /// The network of the snapshot.
        snapshot: String,
        /// The network of the database.
        database: String,
    },

    /// A snapshot was made on another chain.
    #[error("the snapshot is for block {hash} at height {}, which is not in the database", height.0)]
    SnapshotBlock {
        /// The height of the snapshot.
        height: Height,
        /// The block hash of the snapshot.
        hash: block::Hash,
    },

    /// A snapshot has no trees, so there is nothing to continue.
    #[error("the snapshot has no recovery trees")]
    EmptySnapshot,

    /// A tree in a snapshot is malformed.
    #[error("the {pool} tree in the snapshot is malformed")]
    SnapshotTree {
        /// The pool.
        pool: ShieldedPool,
        /// Why the tree was refused.
        source: RecoveryTreeDecodeError,
    },

    /// The saved leaf and path do not match the saved recovery tree.
    #[error("the saved note or path does not match the {0} recovery tree")]
    SnapshotWitness(ShieldedPool),

    /// A builder can only follow one note.
    #[error("already following the {pool} note at position {position}")]
    AlreadyFollowing {
        /// The selected pool.
        pool: ShieldedPool,
        /// The selected note.
        position: u64,
    },

    /// The path of a note can't be followed, because its pool is not being built.
    #[error("can't follow a {0} note, because the {0} recovery tree is not being built")]
    WitnessPool(ShieldedPool),

    /// The path of a note can't be followed, because the note is already in the tree.
    #[error("can't follow the {pool} note at position {position}, the build is already past it")]
    WitnessPosition {
        /// The pool.
        pool: ShieldedPool,
        /// The position of the note.
        position: u64,
    },
}

/// The recovery trees at the end of one block.
///
/// This is enough to continue a build. The block hash ties it to one chain, but nothing on the
/// chain commits to the trees, so it has to come from a trusted source.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryTreeSnapshot {
    /// The name of the network.
    pub network: String,
    /// The height of the last block in the trees.
    pub height: Height,
    /// The hash of the last block in the trees, in the byte order that block explorers show.
    #[serde(with = "hex_hash")]
    pub hash: block::Hash,
    /// The encoded Sapling tree, if it was built.
    #[serde(default, with = "hex_option", skip_serializing_if = "Option::is_none")]
    pub sapling: Option<Vec<u8>>,
    /// The encoded Orchard tree, if it was built.
    #[serde(default, with = "hex_option", skip_serializing_if = "Option::is_none")]
    pub orchard: Option<Vec<u8>>,
    /// The encoded Ironwood tree, if it was built.
    #[serde(default, with = "hex_option", skip_serializing_if = "Option::is_none")]
    pub ironwood: Option<Vec<u8>>,
    /// The followed note and its current path, once the build has reached it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub witness: Option<RecoveryPathReport>,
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

/// Writes optional bytes as hex.
mod hex_option {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(
        bytes: &Option<Vec<u8>>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        bytes.as_ref().map(hex::encode).serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Vec<u8>>, D::Error> {
        Option::<String>::deserialize(deserializer)?
            .map(|text| hex::decode(text).map_err(serde::de::Error::custom))
            .transpose()
    }
}

/// The result of building one recovery tree.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct RecoveryTreeReport {
    /// The pool.
    pub pool: ShieldedPool,
    /// The root of the tree, or `None` if it has no notes.
    #[serde(serialize_with = "serialize_optional_hash")]
    pub root: Option<[u8; 32]>,
    /// The number of notes in the tree.
    pub notes: u64,
    /// Whether the number of notes was compared with the pool's note commitment tree. A node that
    /// synced from checkpoints does not store that tree below its last checkpoint.
    pub notes_checked: bool,
    /// The number of notes that this run added.
    pub notes_added: u64,
    /// The time that this run spent reading and hashing the notes of already decoded blocks.
    pub hashing_time: Duration,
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
    #[serde(
        serialize_with = "serialize_hex",
        deserialize_with = "deserialize_leaf"
    )]
    pub leaf: Vec<u8>,
    /// The sibling at each level, from the leaf up. It is `None` where the tree has no note below the
    /// right child yet.
    #[serde(
        serialize_with = "serialize_path",
        deserialize_with = "deserialize_path"
    )]
    pub path: Vec<Option<[u8; 32]>>,
}

fn deserialize_leaf<'de, D: serde::Deserializer<'de>>(decoder: D) -> Result<Vec<u8>, D::Error> {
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
fn serialize_hex<S: serde::Serializer>(
    bytes: &impl AsRef<[u8]>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_str(&hex::encode(bytes))
}

/// Writes a hash as hex, or null if there is none.
fn serialize_optional_hash<S: serde::Serializer>(
    hash: &Option<[u8; 32]>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    hash.map(hex::encode).serialize(serializer)
}

/// Writes each hash of a path as hex, or null where there is none.
fn serialize_path<S: serde::Serializer>(
    path: &[Option<[u8; 32]>],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_seq(path.iter().map(|hash| hash.map(hex::encode)))
}

/// One recovery tree that is being built.
#[derive(Clone, Debug)]
struct PoolBuild<P: RecoveryPool, const DEPTH: u8> {
    pool: ShieldedPool,
    tree: RecoveryTree<P, DEPTH>,
    /// The selected note and its path, from the block that creates it.
    witness: Option<(P::Leaf, RecoveryWitness<P, DEPTH>)>,
    notes_added: u64,
    hashing_time: Duration,
}

impl<P: RecoveryPool, const DEPTH: u8> PoolBuild<P, DEPTH> {
    fn new(pool: ShieldedPool, tree: RecoveryTree<P, DEPTH>) -> Self {
        Self {
            pool,
            tree,
            witness: None,
            notes_added: 0,
            hashing_time: Duration::ZERO,
        }
    }

    /// Continues from an encoded tree in a snapshot.
    fn decode(pool: ShieldedPool, bytes: &[u8]) -> Result<Self, RecoveryTreeBuildError> {
        RecoveryTree::from_bytes(bytes)
            .map(|tree| Self::new(pool, tree))
            .map_err(|source| RecoveryTreeBuildError::SnapshotTree { pool, source })
    }

    fn restore_path(&mut self, saved: &RecoveryPathReport) -> Result<(), RecoveryTreeBuildError>
    where
        P::Leaf: for<'a> TryFrom<&'a [u8]>,
    {
        let invalid = || RecoveryTreeBuildError::SnapshotWitness(self.pool);
        let leaf = saved.leaf.as_slice().try_into().map_err(|_| invalid())?;
        let witness = self
            .tree
            .restore_witness(saved.position, &leaf, &saved.path)
            .ok_or_else(invalid)?;
        self.witness = Some((leaf, witness));
        Ok(())
    }

    /// Adds the notes that `transaction`, in the block at `height`, creates in this pool.
    fn append(
        &mut self,
        height: Height,
        transaction: &Transaction,
        target: Option<(ShieldedPool, u64)>,
    ) -> Result<(), RecoveryTreeBuildError> {
        let start = Instant::now();
        let leaves: Vec<_> = P::leaves(transaction).collect();

        // Split after the followed note, so that the tree ends with it when its path starts.
        let followed = target
            .filter(|(pool, _)| *pool == self.pool)
            .and_then(|(_, position)| position.checked_sub(self.tree.size()))
            .and_then(|index| usize::try_from(index).ok())
            .filter(|index| *index < leaves.len());
        let (before, after) = leaves.split_at(followed.map_or(0, |index| index + 1));

        self.append_leaves(height, before)?;
        if let Some(leaf) = before.last() {
            let witness = self
                .tree
                .witness_last()
                .expect("the tree has a last note because one was just appended");
            self.witness = Some((*leaf, witness));
        }

        self.append_leaves(height, after)?;
        if let Some((_, witness)) = &mut self.witness {
            witness.append(after);
        }

        self.hashing_time += start.elapsed();
        Ok(())
    }

    fn append_leaves(
        &mut self,
        height: Height,
        leaves: &[P::Leaf],
    ) -> Result<(), RecoveryTreeBuildError> {
        self.notes_added +=
            self.tree
                .append(leaves)
                .map_err(|source| RecoveryTreeBuildError::Append {
                    pool: self.pool,
                    height,
                    source,
                })?;
        Ok(())
    }

    /// Checks the number of notes against `original`, the size of the pool's note commitment tree
    /// at `height` if the database has it, and reports the result.
    fn report(
        &self,
        height: Height,
        original: Option<u64>,
    ) -> Result<RecoveryTreeReport, RecoveryTreeBuildError> {
        let notes = self.tree.size();
        if let Some(original) = original.filter(|original| *original != notes) {
            return Err(RecoveryTreeBuildError::NoteCount {
                pool: self.pool,
                height,
                recovery: notes,
                original,
            });
        }

        Ok(RecoveryTreeReport {
            pool: self.pool,
            root: self.tree.root().map(|root| root.to_bytes()),
            notes,
            notes_checked: original.is_some(),
            notes_added: self.notes_added,
            hashing_time: self.hashing_time,
        })
    }

    fn path_report(&self) -> Option<RecoveryPathReport> {
        let (leaf, witness) = self.witness.as_ref()?;
        let path = witness.path();

        Some(RecoveryPathReport {
            pool: self.pool,
            position: path.position().into(),
            leaf: leaf.as_ref().to_vec(),
            path: path
                .siblings()
                .iter()
                .map(|sibling| sibling.map(|node| node.to_bytes()))
                .collect(),
        })
    }
}

/// Builds recovery trees by replaying the blocks in a database.
///
/// A failed build drops the builder, because its trees can hold part of a block. Continue from the
/// last snapshot instead.
#[derive(Clone, Debug)]
pub struct RecoveryTreeBuilder {
    db: ZakuraDb,
    /// Only this note may have a path, even before its block has been read.
    target: Option<(ShieldedPool, u64)>,
    /// The next block to add.
    next_height: Height,
    sapling: Option<PoolBuild<Sapling, CLOSED_POOL_DEPTH>>,
    orchard: Option<PoolBuild<Orchard, CLOSED_POOL_DEPTH>>,
    ironwood: Option<PoolBuild<Ironwood, IRONWOOD_DEPTH>>,
}

impl RecoveryTreeBuilder {
    /// Starts empty trees for `pools`, at the first block that can create a note in one of them.
    pub fn new(db: ZakuraDb, pools: &[ShieldedPool]) -> Result<Self, RecoveryTreeBuildError> {
        let next_height =
            first_activation(&db.network(), pools).ok_or(RecoveryTreeBuildError::NoActivePool)?;

        let selected = |pool| pools.contains(&pool);
        Ok(Self {
            db,
            target: None,
            next_height,
            sapling: selected(ShieldedPool::Sapling)
                .then(|| PoolBuild::new(ShieldedPool::Sapling, RecoveryTree::default())),
            orchard: selected(ShieldedPool::Orchard)
                .then(|| PoolBuild::new(ShieldedPool::Orchard, RecoveryTree::default())),
            ironwood: selected(ShieldedPool::Ironwood)
                .then(|| PoolBuild::new(ShieldedPool::Ironwood, RecoveryTree::default())),
        })
    }

    /// Continues the build that `snapshot` came from.
    ///
    /// Like [`Self::reports`], this checks the note counts where it can, so that a wrong snapshot
    /// is refused before the build adds to it.
    pub fn resume(
        db: ZakuraDb,
        snapshot: &RecoveryTreeSnapshot,
    ) -> Result<Self, RecoveryTreeBuildError> {
        let database = db.network().to_string();
        if snapshot.network != database {
            return Err(RecoveryTreeBuildError::SnapshotNetwork {
                snapshot: snapshot.network.clone(),
                database,
            });
        }
        if db.hash(snapshot.height) != Some(snapshot.hash) {
            return Err(RecoveryTreeBuildError::SnapshotBlock {
                height: snapshot.height,
                hash: snapshot.hash,
            });
        }

        let mut builder = Self {
            db,
            target: snapshot
                .witness
                .as_ref()
                .map(|saved| (saved.pool, saved.position)),
            next_height: Height(snapshot.height.0 + 1),
            sapling: snapshot
                .sapling
                .as_deref()
                .map(|bytes| PoolBuild::decode(ShieldedPool::Sapling, bytes))
                .transpose()?,
            orchard: snapshot
                .orchard
                .as_deref()
                .map(|bytes| PoolBuild::decode(ShieldedPool::Orchard, bytes))
                .transpose()?,
            ironwood: snapshot
                .ironwood
                .as_deref()
                .map(|bytes| PoolBuild::decode(ShieldedPool::Ironwood, bytes))
                .transpose()?,
        };
        if builder.pools().is_empty() {
            return Err(RecoveryTreeBuildError::EmptySnapshot);
        }
        builder.reports()?;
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
        Ok(builder)
    }

    /// Follows the path of the note at `position` in `pool`, so that [`Self::path`] returns it.
    ///
    /// Repeating the same request is harmless, including after resuming a saved path.
    /// Rejects another target, an unselected pool, or a note already passed without a path.
    pub fn follow_note(
        &mut self,
        pool: ShieldedPool,
        position: u64,
    ) -> Result<(), RecoveryTreeBuildError> {
        if let Some((selected, index)) = self.target {
            if (selected, index) == (pool, position) {
                return Ok(());
            }
            return Err(RecoveryTreeBuildError::AlreadyFollowing {
                pool: selected,
                position: index,
            });
        }
        let size = match pool {
            ShieldedPool::Sapling => self.sapling.as_ref().map(|build| build.tree.size()),
            ShieldedPool::Orchard => self.orchard.as_ref().map(|build| build.tree.size()),
            ShieldedPool::Ironwood => self.ironwood.as_ref().map(|build| build.tree.size()),
        }
        .ok_or(RecoveryTreeBuildError::WitnessPool(pool))?;
        if position < size {
            return Err(RecoveryTreeBuildError::WitnessPosition { pool, position });
        }
        self.target = Some((pool, position));
        Ok(())
    }

    /// Returns the next block that the build needs.
    pub fn next_height(&self) -> Height {
        self.next_height
    }

    /// Returns the pools whose trees are being built.
    pub fn pools(&self) -> Vec<ShieldedPool> {
        [
            self.sapling.as_ref().map(|build| build.pool),
            self.orchard.as_ref().map(|build| build.pool),
            self.ironwood.as_ref().map(|build| build.pool),
        ]
        .into_iter()
        .flatten()
        .collect()
    }

    /// Checks that [`Self::build_to`] can build to `height`, without reading the blocks.
    fn check_target(&self, height: Height) -> Result<(), RecoveryTreeBuildError> {
        let tip = self
            .db
            .finalized_tip_height()
            .ok_or(RecoveryTreeBuildError::EmptyDatabase)?;
        if height > tip {
            return Err(RecoveryTreeBuildError::AboveTip { height, tip });
        }

        // A target just below the next block adds nothing.
        if height.0 + 1 < self.next_height.0 {
            let activation = first_activation(&self.db.network(), &self.pools());
            return Err(match activation.filter(|activation| height < *activation) {
                Some(activation) => RecoveryTreeBuildError::NotActiveYet { height, activation },
                None => RecoveryTreeBuildError::BelowNext {
                    height,
                    next: self.next_height,
                },
            });
        }
        Ok(())
    }

    /// Adds every block up to and including `height`.
    pub fn build_to(mut self, height: Height) -> Result<Self, RecoveryTreeBuildError> {
        self.check_target(height)?;

        // The iterator borrows the database while the trees change.
        let db = self.db.clone();
        for block in stored_blocks(&db, self.next_height..Height(height.0 + 1)) {
            let (height, transactions) = block?;
            for transaction in &transactions {
                if let Some(sapling) = &mut self.sapling {
                    sapling.append(height, transaction, self.target)?;
                }
                if let Some(orchard) = &mut self.orchard {
                    orchard.append(height, transaction, self.target)?;
                }
                if let Some(ironwood) = &mut self.ironwood {
                    ironwood.append(height, transaction, self.target)?;
                }
            }
            self.next_height = Height(height.0 + 1);
        }

        Ok(self)
    }

    /// Adds every block up to and including `height`, and calls `save` after every `interval`
    /// blocks and after the last one.
    ///
    /// If the build fails, what `save` stored is all that is left of it.
    pub fn build_with_saves<E: From<RecoveryTreeBuildError>>(
        mut self,
        height: Height,
        interval: NonZeroU32,
        mut save: impl FnMut(&Self) -> Result<(), E>,
    ) -> Result<Self, E> {
        // Without this, a target above the tip only fails after every stored block was added.
        self.check_target(height)?;

        loop {
            let last = self.next_height.0.saturating_add(interval.get() - 1);
            let last = Height(last).min(height);
            self = self.build_to(last)?;
            save(&self)?;
            if last == height {
                return Ok(self);
            }
        }
    }

    /// Returns the last block in the trees, or `None` if the build has not added any.
    fn built_block(&self) -> Option<(Height, block::Hash)> {
        let height = Height(self.next_height.0.checked_sub(1)?);
        self.db.hash(height).map(|hash| (height, hash))
    }

    /// Returns a snapshot that [`Self::resume`] can continue from.
    ///
    /// The path is saved once the note appears. Repeat [`Self::follow_note`] on
    /// resume to also cover saves made before the note first appeared.
    pub fn snapshot(&self) -> Option<RecoveryTreeSnapshot> {
        let (height, hash) = self.built_block()?;
        Some(RecoveryTreeSnapshot {
            network: self.db.network().to_string(),
            height,
            hash,
            sapling: self.sapling.as_ref().map(|build| build.tree.to_bytes()),
            orchard: self.orchard.as_ref().map(|build| build.tree.to_bytes()),
            ironwood: self.ironwood.as_ref().map(|build| build.tree.to_bytes()),
            witness: self.path(),
        })
    }

    /// Checks and reports each tree.
    ///
    /// This returns an error if a tree does not have as many notes as the pool's note commitment
    /// tree at the same height. The check is skipped where the database does not store that tree.
    pub fn reports(&self) -> Result<Vec<RecoveryTreeReport>, RecoveryTreeBuildError> {
        let Some((height, _)) = self.built_block() else {
            return Ok(Vec::new());
        };

        let sapling = self.sapling.as_ref().map(|build| {
            let original = self.db.sapling_tree_by_height(&height);
            build.report(height, original.map(|tree| tree.count()))
        });
        let orchard = self.orchard.as_ref().map(|build| {
            let original = self.db.orchard_tree_by_height(&height);
            build.report(height, original.map(|tree| tree.count()))
        });
        let ironwood = self.ironwood.as_ref().map(|build| {
            let original = self.db.ironwood_tree_by_height(&height);
            build.report(height, original.map(|tree| tree.count()))
        });

        [sapling, orchard, ironwood].into_iter().flatten().collect()
    }

    /// Returns the path of the followed note, or `None` if no block so far created that note.
    pub fn path(&self) -> Option<RecoveryPathReport> {
        match self.target?.0 {
            ShieldedPool::Sapling => self.sapling.as_ref()?.path_report(),
            ShieldedPool::Orchard => self.orchard.as_ref()?.path_report(),
            ShieldedPool::Ironwood => self.ironwood.as_ref()?.path_report(),
        }
    }
}

/// Returns the first height at which one of `pools` can have a note, or `None` if none of them
/// ever activates on `network`.
fn first_activation(network: &Network, pools: &[ShieldedPool]) -> Option<Height> {
    pools
        .iter()
        .filter_map(|pool| {
            match pool {
                ShieldedPool::Sapling => NetworkUpgrade::Sapling,
                ShieldedPool::Orchard => NetworkUpgrade::Nu5,
                ShieldedPool::Ironwood => NetworkUpgrade::Nu6_3,
            }
            .activation_height(network)
        })
        .min()
}

/// Returns the transactions of each block in `heights`, in chain order.
///
/// The last item is an error if the database does not have every transaction of a block. A block
/// is never skipped.
pub(super) fn stored_blocks(
    db: &ZakuraDb,
    heights: Range<Height>,
) -> impl Iterator<Item = Result<(Height, Vec<Transaction>), RecoveryTreeBuildError>> + '_ {
    // An empty or inverted range has no blocks, and no valid range of locations.
    let mut stored = (heights.start < heights.end)
        .then(|| {
            let start = Bound::Included(TransactionLocation::min_for_height(heights.start));
            // Encoding the height after the last on-disk height would clamp it
            // back to that block and exclude every transaction in it.
            let end = if heights.end > MAX_ON_DISK_HEIGHT {
                Bound::Unbounded
            } else {
                Bound::Excluded(TransactionLocation::min_for_height(heights.end))
            };
            db.stored_transactions_by_location_range((start, end))
        })
        .into_iter()
        .flatten()
        .peekable();
    let mut heights = (heights.start.0..heights.end.0).map(Height);
    let mut failed = false;

    iter::from_fn(move || {
        if failed {
            return None;
        }
        let height = heights.next()?;

        // This stops at the first transaction that is not stored.
        let mut transactions = Vec::new();
        loop {
            let next = TransactionLocation::from_usize(height, transactions.len());
            let Some((_, transaction)) = stored.next_if(|(location, _)| *location == next) else {
                break;
            };
            transactions.push(transaction);
        }

        let block =
            check_block_is_whole(db, height, transactions.len()).map(|()| (height, transactions));
        failed = block.is_err();
        Some(block)
    })
}

/// Checks that the block at `height` has no transactions after the first `read` ones.
///
/// The database keeps the hash of every transaction when it prunes the transaction or moves it to
/// a static file. So one lookup, for the hash after the last transaction that was read, is enough.
fn check_block_is_whole(
    db: &ZakuraDb,
    height: Height,
    read: usize,
) -> Result<(), RecoveryTreeBuildError> {
    let next = TransactionLocation::from_usize(height, read);
    // Every block has a coinbase transaction, so a block without one was not stored.
    let is_missing = read == 0
        || db
            .try_contains_transaction_hash(next)
            .map_err(|source| RecoveryTreeBuildError::TransactionCount { height, source })?;

    if is_missing {
        return Err(RecoveryTreeBuildError::MissingBlockBody(height));
    }
    Ok(())
}

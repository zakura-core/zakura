//! Builds post-quantum recovery trees from the blocks of an existing database.
//!
//! A recovery tree holds the notes of a shielded pool under a hash that stays safe when discrete
//! logarithms are easy to find, see [`zakura_chain::recovery_tree`]. This module replays stored
//! blocks to build one. It only reads the database, and runs outside the block commit path.

use std::{
    num::NonZeroU32,
    ops::Range,
    time::{Duration, Instant},
};

use serde::Serialize;
use thiserror::Error;

use zakura_chain::{
    block::{self, Height},
    parameters::{HardcodedRecoveryTrees, Network, RecoveryFrontier, RecoveryRoot},
    recovery_tree::{
        Ironwood, Orchard, RecoveryPool, RecoveryTree, RecoveryTreeDecodeError, RecoveryWitness,
        Sapling, CLOSED_POOL_DEPTH, IRONWOOD_DEPTH, RECOVERY_TREE_CONSTRUCTION,
    },
    shielded_pool::ShieldedPool,
    transaction::Transaction,
};

use crate::service::finalized_state::{
    recovery_tree_blocks::{last_block, recovery_tree_blocks_until_freeze},
    recovery_tree_stored_blocks::{stored_blocks, RecoveryTreeBlockError},
    ZakuraDb,
};

mod snapshot;
pub use snapshot::{RecoveryPathReport, RecoveryTreeSnapshot, SavedRecoveryTree};

/// An error from building recovery trees.
#[derive(Debug, Error)]
pub enum RecoveryTreeBuildError {
    /// None of the selected pools exists on this network.
    #[error("none of the selected shielded pools is active on this network")]
    NoActivePool,

    /// The database has no blocks.
    #[error("the state database is empty")]
    EmptyDatabase,

    /// The database has no hash for the block being saved.
    #[error("the block at height {} is not in the database", .0.0)]
    MissingBlock(Height),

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

    /// The notes of a stored block could not be added.
    #[error(transparent)]
    Block(#[from] RecoveryTreeBlockError),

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

    /// A snapshot has trees with other hashes or leaves than the ones that this version builds.
    #[error(
        "the snapshot has {snapshot} trees, but this version builds {RECOVERY_TREE_CONSTRUCTION} \
         ones: delete the snapshot and build again from the start"
    )]
    SnapshotConstruction {
        /// The tree construction of the snapshot.
        snapshot: String,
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

    /// A saved build cannot both await a note and already have a path.
    #[error("the snapshot contains both a pending note and a witness")]
    ConflictingSnapshotNotes,

    /// A tree in a snapshot does not end at the block that it has to end at on this network.
    #[error(
        "the {pool} tree in the snapshot holds {}, but this build needs {}{}",
        blocks_up_to(*snapshot),
        blocks_up_to(*expected),
        end_hint(*pool)
    )]
    SnapshotLastBlock {
        /// The pool.
        pool: ShieldedPool,
        /// The last block that the tree holds.
        snapshot: Option<Height>,
        /// The last block that it has to hold.
        expected: Option<Height>,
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

    /// No note in this pool can have the requested position.
    #[error("position {position} is outside the {pool} recovery tree")]
    WitnessOutOfRange {
        /// The pool.
        pool: ShieldedPool,
        /// The requested position.
        position: u64,
    },

    /// The path of a note can't be followed, because the note is already in the tree.
    #[error("can't follow the {pool} note at position {position}, the build is already past it")]
    WitnessPosition {
        /// The pool.
        pool: ShieldedPool,
        /// The position of the note.
        position: u64,
    },
}

/// Describes the blocks of a tree whose last block is `last`.
fn blocks_up_to(last: Option<Height>) -> String {
    last.map_or("no blocks".to_owned(), |last| {
        format!("the blocks up to height {}", last.0)
    })
}

/// Tells what decides where the tree of `pool` ends, if it ends.
fn end_hint(pool: ShieldedPool) -> &'static str {
    match pool {
        ShieldedPool::Sapling => ": check that the snapshot was made with the same freeze height",
        ShieldedPool::Orchard => {
            ": check that the snapshot was made with the same activation height of recovery"
        }
        ShieldedPool::Ironwood => "",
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

/// Writes a hash as hex, or null if there is none.
fn serialize_optional_hash<S: serde::Serializer>(
    hash: &Option<[u8; 32]>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    hash.map(hex::encode).serialize(serializer)
}

/// A selected note starts with a position and gains a path when its transaction arrives.
#[derive(Clone, Debug)]
enum WitnessState<P: RecoveryPool, const DEPTH: u8> {
    Unselected,
    Waiting(u64),
    Following {
        leaf: P::Leaf,
        witness: RecoveryWitness<P, DEPTH>,
    },
}

/// One recovery tree that is being built.
#[derive(Clone, Debug)]
struct PoolBuild<P: RecoveryPool, const DEPTH: u8> {
    /// The blocks whose notes belong in the tree.
    blocks: Range<Height>,
    tree: RecoveryTree<P, DEPTH>,
    witness: WitnessState<P, DEPTH>,
    notes_added: u64,
    hashing_time: Duration,
}

impl<P: RecoveryPool, const DEPTH: u8> PoolBuild<P, DEPTH> {
    fn new(
        network: &Network,
        sapling_freeze: Option<Height>,
        tree: RecoveryTree<P, DEPTH>,
    ) -> Self {
        Self {
            // A pool that never activates has no blocks.
            blocks: recovery_tree_blocks_until_freeze(network, P::POOL, sapling_freeze)
                .unwrap_or(Height::MIN..Height::MIN),
            tree,
            witness: WitnessState::Unselected,
            notes_added: 0,
            hashing_time: Duration::ZERO,
        }
    }

    fn selected_note(&self) -> Option<(ShieldedPool, u64)> {
        let position = match &self.witness {
            WitnessState::Unselected => return None,
            WitnessState::Waiting(position) => *position,
            WitnessState::Following { witness, .. } => witness.path().position().into(),
        };
        Some((P::POOL, position))
    }

    fn follow_note(&mut self, position: u64) -> Result<(), RecoveryTreeBuildError> {
        let pool = P::POOL;
        if position >= RecoveryTree::<P, DEPTH>::CAPACITY {
            return Err(RecoveryTreeBuildError::WitnessOutOfRange { pool, position });
        }
        if position < self.tree.size() {
            return Err(RecoveryTreeBuildError::WitnessPosition { pool, position });
        }
        self.witness = WitnessState::Waiting(position);
        Ok(())
    }

    /// Adds the notes that `transaction`, in the block at `height`, creates in this pool, unless the
    /// block does not belong in the tree.
    fn append(
        &mut self,
        height: Height,
        transaction: &Transaction,
    ) -> Result<(), RecoveryTreeBlockError> {
        if !self.blocks.contains(&height) {
            return Ok(());
        }
        let start = Instant::now();
        let leaves: Vec<_> = P::leaves(transaction).collect();

        // Split after the followed note, so that the tree ends with it when its path starts.
        let followed = match self.witness {
            WitnessState::Waiting(position) => position
                .checked_sub(self.tree.size())
                .and_then(|index| usize::try_from(index).ok())
                .filter(|index| *index < leaves.len()),
            _ => None,
        };
        let (before, after) = leaves.split_at(followed.map_or(0, |index| index + 1));

        self.append_leaves(height, before)?;
        if let Some(leaf) = before.last() {
            let witness = self
                .tree
                .witness_last()
                .expect("the tree has a last note because one was just appended");
            self.witness = WitnessState::Following {
                leaf: *leaf,
                witness,
            };
        }

        self.append_leaves(height, after)?;
        if let WitnessState::Following { witness, .. } = &mut self.witness {
            witness.append(after);
        }

        self.hashing_time += start.elapsed();
        Ok(())
    }

    fn append_leaves(
        &mut self,
        height: Height,
        leaves: &[P::Leaf],
    ) -> Result<(), RecoveryTreeBlockError> {
        self.notes_added +=
            self.tree
                .append(leaves)
                .map_err(|source| RecoveryTreeBlockError::Append {
                    pool: P::POOL,
                    height,
                    source,
                })?;
        Ok(())
    }

    /// Checks the number of notes at the end of the block at `height`, and reports the result.
    fn report(
        &self,
        db: &ZakuraDb,
        height: Height,
    ) -> Result<RecoveryTreeReport, RecoveryTreeBuildError> {
        let (height, original) = match last_block(&self.blocks, height) {
            Some(last) => (last, db.note_count(P::POOL, last)),
            // The note commitment tree can have notes, but none that belong in this tree.
            None => (height, Some(0)),
        };
        let notes = self.tree.size();
        if let Some(original) = original.filter(|original| *original != notes) {
            return Err(RecoveryTreeBuildError::NoteCount {
                pool: P::POOL,
                height,
                recovery: notes,
                original,
            });
        }

        Ok(RecoveryTreeReport {
            pool: P::POOL,
            root: self.tree.root().map(|root| root.to_bytes()),
            notes,
            notes_checked: original.is_some(),
            notes_added: self.notes_added,
            hashing_time: self.hashing_time,
        })
    }

    /// Returns the last block that the tree holds, if the build ended with the block at `height`.
    fn last_block(&self, db: &ZakuraDb, height: Height) -> Option<(Height, block::Hash)> {
        let last = last_block(&self.blocks, height)?;
        db.hash(last).map(|hash| (last, hash))
    }

    /// Returns the tree as a value that a release can hardcode, see [`Self::last_block`].
    fn frontier(&self, db: &ZakuraDb, height: Height) -> Option<RecoveryFrontier> {
        let (height, hash) = self.last_block(db, height)?;
        Some(RecoveryFrontier::new(height, hash, &self.tree))
    }

    fn path_report(&self) -> Option<RecoveryPathReport> {
        let WitnessState::Following { leaf, witness } = &self.witness else {
            return None;
        };
        let path = witness.path();

        Some(RecoveryPathReport {
            pool: P::POOL,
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
    /// The next block to add.
    next_height: Height,
    sapling: Option<PoolBuild<Sapling, CLOSED_POOL_DEPTH>>,
    orchard: Option<PoolBuild<Orchard, CLOSED_POOL_DEPTH>>,
    ironwood: Option<PoolBuild<Ironwood, IRONWOOD_DEPTH>>,
}

impl RecoveryTreeBuilder {
    /// Starts empty trees for `pools`, at the first block that can create a note in one of them.
    ///
    /// The Orchard tree stops at the last block before recovery activates, and the Sapling tree at the
    /// last block before `sapling_freeze`.
    pub fn new(
        db: ZakuraDb,
        pools: &[ShieldedPool],
        sapling_freeze: Option<Height>,
    ) -> Result<Self, RecoveryTreeBuildError> {
        let network = db.network();
        let next_height =
            first_activation(&network, pools).ok_or(RecoveryTreeBuildError::NoActivePool)?;

        let selected = |pool| pools.contains(&pool);
        Ok(Self {
            db,
            next_height,
            sapling: selected(ShieldedPool::Sapling)
                .then(|| PoolBuild::new(&network, sapling_freeze, RecoveryTree::default())),
            orchard: selected(ShieldedPool::Orchard)
                .then(|| PoolBuild::new(&network, sapling_freeze, RecoveryTree::default())),
            ironwood: selected(ShieldedPool::Ironwood)
                .then(|| PoolBuild::new(&network, sapling_freeze, RecoveryTree::default())),
        })
    }

    fn selected_note(&self) -> Option<(ShieldedPool, u64)> {
        self.sapling
            .as_ref()
            .and_then(PoolBuild::selected_note)
            .or_else(|| self.orchard.as_ref().and_then(PoolBuild::selected_note))
            .or_else(|| self.ironwood.as_ref().and_then(PoolBuild::selected_note))
    }

    /// Follows the path of the note at `position` in `pool`, so that [`Self::path`] returns it.
    ///
    /// Repeating the same request is harmless, including after resuming a saved path.
    /// Rejects another target, an unselected pool, a position outside the tree, or a note
    /// already passed without a path.
    pub fn follow_note(
        &mut self,
        pool: ShieldedPool,
        position: u64,
    ) -> Result<(), RecoveryTreeBuildError> {
        if let Some((selected, index)) = self.selected_note() {
            if (selected, index) == (pool, position) {
                return Ok(());
            }
            return Err(RecoveryTreeBuildError::AlreadyFollowing {
                pool: selected,
                position: index,
            });
        }
        match pool {
            ShieldedPool::Sapling => self
                .sapling
                .as_mut()
                .map(|build| build.follow_note(position)),
            ShieldedPool::Orchard => self
                .orchard
                .as_mut()
                .map(|build| build.follow_note(position)),
            ShieldedPool::Ironwood => self
                .ironwood
                .as_mut()
                .map(|build| build.follow_note(position)),
        }
        .ok_or(RecoveryTreeBuildError::WitnessPool(pool))??;
        Ok(())
    }

    /// Returns the next block that the build needs.
    pub fn next_height(&self) -> Height {
        self.next_height
    }

    /// Returns the pools whose trees are being built.
    pub fn pools(&self) -> Vec<ShieldedPool> {
        [
            self.sapling.as_ref().map(|_| Sapling::POOL),
            self.orchard.as_ref().map(|_| Orchard::POOL),
            self.ironwood.as_ref().map(|_| Ironwood::POOL),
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
                    sapling.append(height, transaction)?;
                }
                if let Some(orchard) = &mut self.orchard {
                    orchard.append(height, transaction)?;
                }
                if let Some(ironwood) = &mut self.ironwood {
                    ironwood.append(height, transaction)?;
                }
            }
            self.next_height = Height(height.0 + 1);
        }

        Ok(self)
    }

    /// Adds every block up to and including `height`, and calls `save` after every `interval`
    /// blocks and after the last one. It checks the trees like [`Self::reports`] before each save.
    ///
    /// Returns the finished builder, the last saved snapshot and its checked reports.
    /// If the build fails, what `save` stored is all that is left of it.
    pub fn build_with_saves<E: From<RecoveryTreeBuildError>>(
        mut self,
        height: Height,
        interval: NonZeroU32,
        mut save: impl FnMut(&RecoveryTreeSnapshot) -> Result<(), E>,
    ) -> Result<(Self, RecoveryTreeSnapshot, Vec<RecoveryTreeReport>), E> {
        // Without this, a target above the tip only fails after every stored block was added.
        self.check_target(height)?;

        loop {
            let last = self.next_height.0.saturating_add(interval.get() - 1);
            let last = Height(last).min(height);
            self = self.build_to(last)?;
            let reports = self.reports_at(last)?;
            let snapshot = self
                .snapshot()
                .ok_or(RecoveryTreeBuildError::MissingBlock(last))?;
            save(&snapshot)?;
            if last == height {
                return Ok((self, snapshot, reports));
            }
        }
    }

    /// Returns the last block that the build read, or `None` if it has not read any.
    fn built_block(&self) -> Option<(Height, block::Hash)> {
        let height = Height(self.next_height.0.checked_sub(1)?);
        self.db.hash(height).map(|hash| (height, hash))
    }

    /// Checks and reports each tree.
    ///
    /// This returns an error if a tree does not have as many notes as the pool's note commitment
    /// tree at the same height. The check is skipped where the database does not store that tree.
    /// Both are compared at the last block that the recovery tree holds.
    pub fn reports(&self) -> Result<Vec<RecoveryTreeReport>, RecoveryTreeBuildError> {
        let Some((height, _)) = self.built_block() else {
            return Ok(Vec::new());
        };

        self.reports_at(height)
    }

    fn reports_at(
        &self,
        height: Height,
    ) -> Result<Vec<RecoveryTreeReport>, RecoveryTreeBuildError> {
        let sapling = self.sapling.as_ref();
        let sapling = sapling.map(|build| build.report(&self.db, height));
        let orchard = self.orchard.as_ref();
        let orchard = orchard.map(|build| build.report(&self.db, height));
        let ironwood = self.ironwood.as_ref();
        let ironwood = ironwood.map(|build| build.report(&self.db, height));

        [sapling, orchard, ironwood].into_iter().flatten().collect()
    }

    /// Returns the values that a release can hardcode for this network, as far as they are built.
    ///
    /// The Sapling root is only final when the build has reached the last block before the pool is
    /// frozen, so there is none before that. There is no Ironwood frontier once recovery has activated,
    /// see [`Network::hardcoded_recovery_tree_blocks`].
    pub fn hardcoded_values(&self) -> HardcodedRecoveryTrees {
        let Some((height, _)) = self.built_block() else {
            return HardcodedRecoveryTrees::NONE;
        };
        let db = &self.db;

        HardcodedRecoveryTrees {
            construction: RECOVERY_TREE_CONSTRUCTION,
            sapling: self
                .sapling
                .as_ref()
                .filter(|build| build.blocks.end <= self.next_height)
                .and_then(|build| {
                    let (height, hash) = build.last_block(db, height)?;
                    Some(RecoveryRoot::new(height, hash, &build.tree))
                }),
            orchard: self
                .orchard
                .as_ref()
                .and_then(|build| build.frontier(db, height)),
            ironwood: self
                .ironwood
                .as_ref()
                .and_then(|build| build.frontier(db, height))
                .filter(|frontier| {
                    db.network()
                        .hardcoded_recovery_tree_blocks(ShieldedPool::Ironwood)
                        .is_some_and(|blocks| blocks.contains(&frontier.end.height))
                }),
        }
    }

    /// Returns the first of the blocks at `heights` with a Sapling spend or output, if there is one.
    pub fn first_sapling_use(
        &self,
        heights: Range<Height>,
    ) -> Result<Option<Height>, RecoveryTreeBlockError> {
        for block in stored_blocks(&self.db, heights) {
            let (height, transactions) = block?;
            if transactions
                .iter()
                .any(|transaction| transaction.uses_shielded_pool(ShieldedPool::Sapling))
            {
                return Ok(Some(height));
            }
        }
        Ok(None)
    }

    /// Returns the path of the followed note, or `None` if no block so far created that note.
    pub fn path(&self) -> Option<RecoveryPathReport> {
        self.sapling
            .as_ref()
            .and_then(PoolBuild::path_report)
            .or_else(|| self.orchard.as_ref().and_then(PoolBuild::path_report))
            .or_else(|| self.ironwood.as_ref().and_then(PoolBuild::path_report))
    }
}

/// Returns the first height at which one of `pools` can have a note, or `None` if none of them
/// ever activates on `network`.
fn first_activation(network: &Network, pools: &[ShieldedPool]) -> Option<Height> {
    pools
        .iter()
        .filter_map(|pool| network.recovery_tree_blocks(*pool))
        .map(|blocks| blocks.start)
        .min()
}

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
    parameters::{Network, RecoveryFrontier},
    recovery_tree::{
        Ironwood, Orchard, RecoveryLeaves, RecoveryPool, RecoveryTree, RecoveryTreeDecodeError,
        RecoveryWitness, Sapling, CLOSED_POOL_DEPTH, IRONWOOD_DEPTH, RECOVERY_TREE_CONSTRUCTION,
    },
    shielded_pool::ShieldedPool,
    transaction::Transaction,
};

use crate::service::finalized_state::{
    recovery_tree_blocks::{last_block, recovery_tree_blocks_until_freeze},
    recovery_tree_replay::{archive, replay_blocks},
    recovery_tree_stored_blocks::{stored_blocks, RecoveryTreeBlockError},
    zakura_db::block::StoredRowError,
    ZakuraDb,
};

mod release;
pub use release::RecoveryTreeOmission;
mod snapshot;
pub use snapshot::{RecoveryPathReport, RecoveryTreeSnapshot, SavedRecoveryTree};

mod sections;

use sections::{encode_file, root_of_sections, PoolSections};
pub use sections::{RecoverySectionLevel, RecoverySectionLevelError, RecoverySectionRoot};

/// An error from building recovery trees.
#[derive(Debug, Error)]
pub enum RecoveryTreeBuildError {
    /// Section data could not be encoded for wallets.
    #[error(transparent)]
    SectionFile(#[from] zakura_recovery_primitives::FileError),

    /// The hash of a block, or the number of notes at its end, can't be read.
    #[error(transparent)]
    Unreadable(#[from] StoredRowError),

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

    /// The section roots in a snapshot don't have the root of its tree, or end at impossible blocks.
    #[error("the {0} section roots in the snapshot do not fit the {0} tree in it")]
    SnapshotSectionRoots(ShieldedPool),

    /// The section roots can't be recorded, because the trees already have blocks.
    #[error(
        "the trees already hold blocks whose section roots were not recorded: start again without \
         the snapshot"
    )]
    SectionRootsNotRecorded,

    /// The section roots were recorded for sections of another size.
    #[error("the build records section roots at level {}, not {}", recorded.get(), requested.get())]
    SectionLevel {
        /// The level of the recorded roots.
        recorded: RecoverySectionLevel,
        /// The requested level.
        requested: RecoverySectionLevel,
    },

    /// A section roots file has to name its network.
    #[error("can't record section roots for a network with an empty name")]
    UnnamedNetwork,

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
    /// Last block included for this pool, or `None` if no block belongs to its tree yet.
    pub last_height: Option<Height>,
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
    /// The time that this run spent adding the notes of already decoded blocks to the tree.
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
    /// The roots of the full sections of the tree, if the builder records them.
    full_sections: Vec<RecoverySectionRoot>,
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
            full_sections: Vec::new(),
            witness: WitnessState::Unselected,
            notes_added: 0,
            hashing_time: Duration::ZERO,
        }
    }

    /// Returns whether the full sections are the ones of the tree, which ends with the block at
    /// `last`. Their roots are compared with the tree, but nothing in the tree has the end heights, so
    /// this only checks that those are possible.
    fn has_valid_sections(
        &self,
        section_level: Option<RecoverySectionLevel>,
        last: Option<Height>,
    ) -> bool {
        let (Some(level), Some(last)) = (section_level, last) else {
            return self.full_sections.is_empty();
        };
        let count = u64::try_from(self.full_sections.len());
        let mut ends = self.full_sections.iter().map(|section| section.end_height);

        count == Ok(self.tree.size() / level.notes())
            && ends.clone().is_sorted()
            && ends.all(|end| self.blocks.contains(&end) && end <= last)
            && root_of_sections::<P, DEPTH>(level, self.sections(level, last))
                == self.tree.root().map(|root| root.to_bytes())
    }

    /// Returns every section of the tree, which ends with the block at `last`. The last section can
    /// have room for more notes.
    fn sections(
        &self,
        level: RecoverySectionLevel,
        last: Height,
    ) -> impl Iterator<Item = RecoverySectionRoot> + '_ {
        let partial = if self.tree.size().is_multiple_of(level.notes()) {
            None
        } else {
            self.last_section(level, last)
        };
        self.full_sections.iter().copied().chain(partial)
    }

    /// Returns the section that holds the last note, if there is one, with this `end_height`.
    fn last_section(
        &self,
        level: RecoverySectionLevel,
        end_height: Height,
    ) -> Option<RecoverySectionRoot> {
        let root = self.tree.last_subtree_root(level.get())?.to_bytes();
        Some(RecoverySectionRoot { root, end_height })
    }

    /// Returns what a section roots file has for this pool if the build ended with the block at
    /// `height`, or `None` if the tree has no notes.
    fn pool_sections(
        &self,
        db: &ZakuraDb,
        level: RecoverySectionLevel,
        height: Height,
    ) -> Result<Option<PoolSections>, RecoveryTreeBuildError> {
        let (Some(root), Some((last, hash))) = (self.tree.root(), self.last_block(db, height)?)
        else {
            return Ok(None);
        };

        Ok(Some(PoolSections {
            pool: P::POOL,
            height: last,
            hash,
            notes: self.tree.size(),
            root: root.to_bytes(),
            sections: self.sections(level, last).collect(),
        }))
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

    /// Adds `leaves` from the block at `height`, unless it does not belong
    /// in the tree. Records completed section roots when a section level is set.
    fn append(
        &mut self,
        height: Height,
        leaves: &[P::Leaf],
        section_level: Option<RecoverySectionLevel>,
    ) -> Result<(), RecoveryTreeBlockError> {
        if !self.blocks.contains(&height) {
            return Ok(());
        }
        let start = Instant::now();

        // Split after the followed note, so that the tree ends with it when its path starts.
        let followed = match self.witness {
            WitnessState::Waiting(position) => position
                .checked_sub(self.tree.size())
                .and_then(|index| usize::try_from(index).ok())
                .filter(|index| *index < leaves.len()),
            _ => None,
        };
        let (before, after) = leaves.split_at(followed.map_or(0, |index| index + 1));

        self.append_leaves(height, before, section_level)?;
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

        self.append_leaves(height, after, section_level)?;
        if let WitnessState::Following { witness, .. } = &mut self.witness {
            witness.append(after);
        }

        self.hashing_time += start.elapsed();
        Ok(())
    }

    fn append_leaves(
        &mut self,
        height: Height,
        mut leaves: &[P::Leaf],
        section_level: Option<RecoverySectionLevel>,
    ) -> Result<(), RecoveryTreeBlockError> {
        while !leaves.is_empty() {
            // Split after the last note of a section, so that the tree ends with it when its root is
            // computed.
            let room = section_level.map(|level| level.notes() - self.tree.size() % level.notes());
            let batch;
            (batch, leaves) = room
                .and_then(|room| usize::try_from(room).ok())
                .and_then(|room| leaves.split_at_checked(room))
                .unwrap_or((leaves, &[]));

            self.notes_added +=
                self.tree
                    .append(batch)
                    .map_err(|source| RecoveryTreeBlockError::Append {
                        pool: P::POOL,
                        height,
                        source,
                    })?;
            if let Some(level) = section_level {
                if self.tree.size().is_multiple_of(level.notes()) {
                    self.full_sections.extend(self.last_section(level, height));
                }
            }
        }
        Ok(())
    }

    /// Checks the number of notes at the end of the block at `height`, and reports the result.
    fn report(
        &self,
        db: &ZakuraDb,
        height: Height,
    ) -> Result<RecoveryTreeReport, RecoveryTreeBuildError> {
        let last_height = last_block(&self.blocks, height);
        let (height, original) = match last_height {
            Some(last) => (last, db.note_count(P::POOL, last)?),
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
            last_height,
            root: self.tree.root().map(|root| root.to_bytes()),
            notes,
            notes_checked: original.is_some(),
            notes_added: self.notes_added,
            hashing_time: self.hashing_time,
        })
    }

    /// Returns the last block that the tree holds, if the build ended with the block at `height`.
    fn last_block(
        &self,
        db: &ZakuraDb,
        height: Height,
    ) -> Result<Option<(Height, block::Hash)>, StoredRowError> {
        let Some(last) = last_block(&self.blocks, height) else {
            return Ok(None);
        };
        Ok(db.try_hash(last)?.map(|hash| (last, hash)))
    }

    /// Returns the tree as a value that a release can hardcode, see [`Self::last_block`].
    fn frontier(
        &self,
        db: &ZakuraDb,
        height: Height,
    ) -> Result<Option<RecoveryFrontier>, StoredRowError> {
        let last = self.last_block(db, height)?;
        Ok(last.map(|(height, hash)| RecoveryFrontier::new(height, hash, &self.tree)))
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
    /// The size of the sections whose roots are recorded, if they are.
    section_level: Option<RecoverySectionLevel>,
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
            section_level: None,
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

    /// Records the roots of the sections with this `level`, so that [`Self::section_roots_file`]
    /// returns them.
    ///
    /// This has to start before the first block is added, because the trees can't give older roots.
    /// It does nothing if the builder resumed from a snapshot that has section roots with this level.
    pub fn record_section_roots(
        &mut self,
        level: RecoverySectionLevel,
    ) -> Result<(), RecoveryTreeBuildError> {
        match self.section_level {
            Some(recorded) if recorded == level => return Ok(()),
            Some(recorded) => {
                return Err(RecoveryTreeBuildError::SectionLevel {
                    recorded,
                    requested: level,
                })
            }
            None => {}
        }

        let network = self.db.network();
        if network.to_string().is_empty() {
            return Err(RecoveryTreeBuildError::UnnamedNetwork);
        }
        let first = first_activation(&network, &self.pools());
        if first.is_some_and(|first| first < self.next_height) {
            return Err(RecoveryTreeBuildError::SectionRootsNotRecorded);
        }
        self.section_level = Some(level);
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

        // The replay borrows the database while the trees change.
        let db = self.db.clone();
        let end = Height(height.0 + 1);
        let pools = self.pools();
        if pools.len() == ShieldedPool::ALL.len() {
            archive::replay(&db, self.next_height..end, &mut |height, leaves| {
                self.append_block(height, leaves)
            })?;
            return Ok(self);
        }
        let extract = |leaves: &mut RecoveryLeaves, tx: &Transaction| {
            if pools.contains(&ShieldedPool::Sapling) {
                leaves.sapling.extend(Sapling::leaves(tx));
            }
            if pools.contains(&ShieldedPool::Orchard) {
                leaves.orchard.extend(Orchard::leaves(tx));
            }
            if pools.contains(&ShieldedPool::Ironwood) {
                leaves.ironwood.extend(Ironwood::leaves(tx));
            }
        };
        replay_blocks(&db, self.next_height..end, extract, |height, leaves| {
            self.append_block(height, leaves)
        })?;
        Ok(self)
    }

    fn append_block(
        &mut self,
        height: Height,
        leaves: RecoveryLeaves,
    ) -> Result<(), RecoveryTreeBlockError> {
        if let Some(sapling) = &mut self.sapling {
            sapling.append(height, &leaves.sapling, self.section_level)?;
        }
        if let Some(orchard) = &mut self.orchard {
            orchard.append(height, &leaves.orchard, self.section_level)?;
        }
        if let Some(ironwood) = &mut self.ironwood {
            ironwood.append(height, &leaves.ironwood, self.section_level)?;
        }
        self.next_height = Height(height.0 + 1);
        Ok(())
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
                .snapshot()?
                .ok_or(RecoveryTreeBuildError::MissingBlock(last))?;
            save(&snapshot)?;
            if last == height {
                return Ok((self, snapshot, reports));
            }
        }
    }

    /// Returns the last block that the build read, or `None` if it has not read any.
    fn built_block(&self) -> Result<Option<(Height, block::Hash)>, StoredRowError> {
        let Some(height) = self.next_height.0.checked_sub(1).map(Height) else {
            return Ok(None);
        };
        Ok(self.db.try_hash(height)?.map(|hash| (height, hash)))
    }

    /// Checks and reports each tree.
    ///
    /// This returns an error if a tree does not have as many notes as the pool's note commitment
    /// tree at the same height. The check is skipped where the database does not store that tree.
    /// Both are compared at the last block that the recovery tree holds.
    pub fn reports(&self) -> Result<Vec<RecoveryTreeReport>, RecoveryTreeBuildError> {
        let Some((height, _)) = self.built_block()? else {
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

    /// Returns the contents of a section roots file for the trees, or `None` if the section roots were
    /// not recorded.
    ///
    /// The file is for wallets, see `docs/design/pq-recovery-trees.md`. It has every section of every
    /// tree that has notes.
    pub fn section_roots_file(&self) -> Result<Option<Vec<u8>>, RecoveryTreeBuildError> {
        let (Some(level), Some(height)) = (self.section_level, self.next_height.0.checked_sub(1))
        else {
            return Ok(None);
        };
        let height = Height(height);
        let db = &self.db;

        let sapling = self.sapling.as_ref();
        let sapling = sapling.map(|build| build.pool_sections(db, level, height));
        let orchard = self.orchard.as_ref();
        let orchard = orchard.map(|build| build.pool_sections(db, level, height));
        let ironwood = self.ironwood.as_ref();
        let ironwood = ironwood.map(|build| build.pool_sections(db, level, height));

        let pools: Vec<_> = [sapling, orchard, ironwood]
            .into_iter()
            .flatten()
            .filter_map(Result::transpose)
            .collect::<Result<_, _>>()?;
        Ok(Some(encode_file(&db.network().to_string(), level, &pools)?))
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

//! What a wallet does to rebuild the paths of its notes, with the wallet library only.
//!
//! This file must not use the code of the node or of Common, because the tests compare its results with
//! theirs.

use zakura_recovery_tree::{
    AnchorTree, FilledSection, Leaf, MerklePath, NodeHash, Pool, SectionLevel, SectionPath,
    SectionRoots, SectionRootsFile, Tail, TreeState,
};

/// A Sapling output in a compact block.
pub struct CompactOutput {
    pub commitment: [u8; 32],
    pub ephemeral_key: [u8; 32],
    /// The first 52 bytes of the note ciphertext.
    pub ciphertext: [u8; 52],
}

/// An Orchard or Ironwood Action in a compact block.
pub struct CompactAction {
    pub nullifier: [u8; 32],
    pub output: CompactOutput,
}

/// The part of a compact block that the paths depend on.
pub struct CompactBlock {
    pub height: u32,
    pub hash: [u8; 32],
    pub sapling: Vec<CompactOutput>,
    pub orchard: Vec<CompactAction>,
    pub ironwood: Vec<CompactAction>,
    pub tree_sizes: TreeSizes,
}

/// The number of notes of each pool on the chain after a block.
#[derive(Clone, Copy, Default)]
pub struct TreeSizes {
    pub sapling: u64,
    pub orchard: u64,
    pub ironwood: u64,
}

impl CompactBlock {
    /// Returns the leaves that the block adds to the tree of `pool`.
    pub fn leaves(&self, pool: Pool) -> Vec<Leaf> {
        match pool {
            Pool::Sapling => self
                .sapling
                .iter()
                .map(|note| Leaf::sapling(&note.commitment, &note.ephemeral_key, &note.ciphertext))
                .collect(),
            Pool::Orchard => self
                .orchard
                .iter()
                .map(|action| {
                    let note = &action.output;
                    Leaf::orchard(
                        &note.commitment,
                        &action.nullifier,
                        &note.ephemeral_key,
                        &note.ciphertext,
                    )
                })
                .collect(),
            Pool::Ironwood => self
                .ironwood
                .iter()
                .map(|action| Leaf::ironwood(&action.output.commitment, &action.nullifier))
                .collect(),
        }
    }

    /// Returns the position of the first note of `pool` in the block.
    pub fn first_position(&self, pool: Pool) -> u64 {
        let (size, added) = match pool {
            Pool::Sapling => (self.tree_sizes.sapling, self.sapling.len()),
            Pool::Orchard => (self.tree_sizes.orchard, self.orchard.len()),
            Pool::Ironwood => (self.tree_sizes.ironwood, self.ironwood.len()),
        };
        size - u64::try_from(added).expect("a block has few notes")
    }
}

/// The section roots and the later blocks of one pool, from which the wallet gets its paths.
pub struct PathBuilder {
    sections: SectionRoots,
    tail: Tail,
}

impl PathBuilder {
    /// Reads a section roots `file`, and checks it against the tree that the wallet trusts.
    pub fn from_file(
        file: &[u8],
        network: &str,
        level: SectionLevel,
        pool: Pool,
        trusted: &TreeState,
    ) -> Self {
        let sections = SectionRootsFile::parse(file, network, level)
            .expect("the wallet library reads the file")
            .check(pool, trusted)
            .expect("the section roots lead to the trusted root");
        let tail = Tail::new(pool, level, sections.full_sections())
            .expect("the tail starts inside the tree");
        Self { sections, tail }
    }

    pub fn sections(&self) -> &SectionRoots {
        &self.sections
    }

    /// Rebuilds the section with the note at `position`, and returns the part of the path in it.
    ///
    /// `chain` starts at height 1. This only reads the blocks that the end heights in the file name.
    pub fn rebuild_section(&self, chain: &[CompactBlock], position: u32) -> SectionPath {
        let pool = self.sections.pool();
        let section = self.sections.level().section_of(position);
        let mut rebuild = self
            .sections
            .rebuild(section, [position])
            .expect("the note is in a known section");

        let first = self.first_block(section);
        let last = self.sections.sections()[index(section)].end_height;
        for block in &chain[index(first) - 1..index(last)] {
            rebuild
                .append_block(block.first_position(pool), &block.leaves(pool))
                .expect("the blocks of the section have no gap");
        }
        rebuild
            .finish()
            .expect("the notes of the section lead to its root")
            .remove(0)
    }

    /// Returns the height of the block that the tail has to start with.
    pub fn tail_start(&self) -> u32 {
        self.first_block(self.sections.full_sections())
    }

    /// Returns the height of the first block that can have a note of `section`: the one in which the
    /// section before it ends.
    fn first_block(&self, section: u32) -> u32 {
        section.checked_sub(1).map_or(1, |before| {
            self.sections.sections()[index(before)].end_height
        })
    }

    /// Adds the next block to the tail, and returns the sections that it filled.
    pub fn append_block(&mut self, block: &CompactBlock) -> Vec<FilledSection> {
        let pool = self.tail.pool();
        self.tail
            .append_block(
                block.height,
                block.hash,
                block.first_position(pool),
                &block.leaves(pool),
            )
            .expect("the block continues the tail")
    }

    /// Keeps the root of a section that the tail filled, if the tree at its last block has the
    /// `trusted_root`.
    pub fn add_filled_section(&mut self, filled: FilledSection, trusted_root: NodeHash) {
        assert_eq!(self.tree(filled.end_height).root(), Some(trusted_root));
        self.sections
            .add_filled_section(filled)
            .expect("the section comes after the known ones");
    }

    /// Drops the notes of the sections that ended at or below `height`.
    pub fn forget_sections(&mut self, height: u32) {
        self.tail.forget_sections(height);
    }

    /// Returns the tree at the end of the block at `height`, which the tail has to hold.
    pub fn tree(&self, height: u32) -> AnchorTree {
        AnchorTree::as_of(&self.sections, &self.tail, height)
            .expect("the sections and the tail fit together")
    }
}

/// Returns the path of the note at `position`, and checks that it leads from `leaf` to the root.
///
/// A note before the tail needs the `stored` part of its path.
pub fn checked_path(
    tree: &AnchorTree,
    position: u32,
    leaf: &Leaf,
    stored: Option<&SectionPath>,
) -> MerklePath {
    let path = tree.path(position, stored).expect("the note has a path");
    assert_eq!(path.root(leaf).ok(), tree.root());
    path
}

fn index(number: u32) -> usize {
    usize::try_from(number).expect("a u32 fits in a usize")
}

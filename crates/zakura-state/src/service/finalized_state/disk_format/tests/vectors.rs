//! Fixed test vectors for the finalized disk format.

use incrementalmerkletree::{frontier::Frontier, Hashable, Position};

use zakura_chain::{ironwood, orchard, sapling};

use crate::service::finalized_state::disk_format::{shielded::note_count_of_row, IntoDisk};

/// Returns a tree whose last note is at `position`. Only its shape is right, not its hashes.
fn frontier<H: Hashable + Clone, const DEPTH: u8>(position: u32) -> Frontier<H, DEPTH> {
    let position = Position::from(u64::from(position));
    let ommers = vec![H::empty_leaf(); position.past_ommer_count().into()];
    Frontier::from_parts(position, H::empty_leaf(), ommers)
        .expect("the position fits in the tree, and has one hash for each set bit")
}

/// The note count of a stored tree is read without decoding the tree. It must be the count of that tree.
#[test]
fn note_counts_of_stored_trees() {
    let _init_guard = zakura_test::init();

    let empty: [(Vec<u8>, u64); 3] = [
        with_count(sapling::tree::NoteCommitmentTree::default()),
        with_count(orchard::tree::NoteCommitmentTree::default()),
        with_count(ironwood::tree::NoteCommitmentTree::default()),
    ];
    for (row, count) in empty {
        assert_eq!(count, 0);
        assert_eq!(note_count_of_row(&row), Some(0));
    }

    // One note, and positions around each change of the encoded length.
    for position in [0, 1, 250, 251, 65_535, 65_536, u32::MAX] {
        let trees = [
            with_count(sapling::tree::NoteCommitmentTree::from_frontier(frontier(
                position,
            ))),
            with_count(orchard::tree::NoteCommitmentTree::from_frontier(frontier(
                position,
            ))),
            with_count(ironwood::tree::NoteCommitmentTree::from_frontier(frontier(
                position,
            ))),
        ];
        for (row, count) in trees {
            assert_eq!(count, u64::from(position) + 1);
            assert_eq!(note_count_of_row(&row), Some(count));
        }
    }
}

/// Every prefix of a position is damaged, and so is a tag or a position that no tree has.
#[test]
fn damaged_note_counts() {
    let _init_guard = zakura_test::init();

    let too_large = [1, 253, 0, 0, 0, 0, 1, 0, 0, 0];
    let rows: [&[u8]; 9] = [
        &[],
        &[1],
        &[1, 251],
        &[1, 251, 0],
        &[1, 252, 0, 0, 0],
        &too_large,
        &[1, 254, 0, 0, 0, 0],
        &[2, 0],
        &[0xff; 8],
    ];
    for row in rows {
        assert_eq!(note_count_of_row(row), None, "{row:?}");
    }
}

/// A type with a note count and a stored form.
trait StoredTree: IntoDisk<Bytes = Vec<u8>> {
    fn note_count(&self) -> u64;
}

impl StoredTree for sapling::tree::NoteCommitmentTree {
    fn note_count(&self) -> u64 {
        self.count()
    }
}

impl StoredTree for orchard::tree::NoteCommitmentTree {
    fn note_count(&self) -> u64 {
        self.count()
    }
}

/// Returns the stored form of `tree`, and its own count.
fn with_count(tree: impl StoredTree) -> (Vec<u8>, u64) {
    (tree.as_bytes(), tree.note_count())
}

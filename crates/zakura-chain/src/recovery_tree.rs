//! Post-quantum recovery trees.
//!
//! A recovery tree is a second Merkle tree over the notes of a shielded pool. Each position holds
//! the same note as in the pool's note commitment tree, but the hash stays collision resistant
//! when discrete logarithms are easy to find. No consensus rule uses these trees.
//!
//! See `docs/design/pq-recovery-trees.md` for the specification.

use std::{fmt::Debug, marker::PhantomData};

use halo2::pasta::group::ff::PrimeField;
use incrementalmerkletree::{
    frontier::{CommitmentTree, Frontier, FrontierError},
    witness::IncrementalWitness,
    Hashable, Level, MerklePath, Position, Source,
};
use thiserror::Error;

use crate::{block::Block, transaction::Transaction};

#[cfg(test)]
mod tests;

/// The length of a node, and of an encoded note commitment, ephemeral key or `rho`.
const HASH_LEN: usize = 32;

/// The length of the start of a note ciphertext that a closed pool's leaf holds. It covers the
/// encrypted lead byte, diversifier, value and note seed, and leaves out the memo.
const COMPACT_CIPHERTEXT_LEN: usize = 52;

/// The length of a Sapling or Orchard leaf before it is hashed.
const CIPHERTEXT_LEAF_LEN: usize = 2 * HASH_LEN + COMPACT_CIPHERTEXT_LEN;

/// The length of an Ironwood leaf before it is hashed.
const IRONWOOD_LEAF_LEN: usize = 2 * HASH_LEN;

/// The depth of the recovery trees of the Sapling and Orchard pools.
pub const CLOSED_POOL_DEPTH: u8 = 27;

/// The depth of the Ironwood recovery tree.
pub const IRONWOOD_DEPTH: u8 = 32;

/// The Sapling recovery tree.
pub type SaplingRecoveryTree = RecoveryTree<Sapling, CLOSED_POOL_DEPTH>;

/// The Orchard recovery tree.
pub type OrchardRecoveryTree = RecoveryTree<Orchard, CLOSED_POOL_DEPTH>;

/// The Ironwood recovery tree.
pub type IronwoodRecoveryTree = RecoveryTree<Ironwood, IRONWOOD_DEPTH>;

/// A shielded pool that has a recovery tree.
pub trait RecoveryPool: Copy + Debug + Eq + Send + Sync + 'static {
    /// The bytes that start every hash personalization in this pool's tree.
    const TAG: [u8; 4];

    /// The contents of a leaf, before it is hashed.
    type Leaf: AsRef<[u8]> + Copy + Debug + Eq;

    /// Returns the leaves of the notes that `transaction` creates in this pool, in the order that
    /// the pool's note commitment tree appends them. Dummy and zero-valued notes are included.
    fn leaves(transaction: &Transaction) -> impl Iterator<Item = Self::Leaf> + '_;
}

/// Marks the recovery tree of the Sapling pool.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct Sapling;

/// Marks the recovery tree of the Orchard pool.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct Orchard;

/// Marks the recovery tree of the Ironwood pool.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct Ironwood;

impl RecoveryPool for Sapling {
    const TAG: [u8; 4] = *b"STS1";

    type Leaf = [u8; CIPHERTEXT_LEAF_LEN];

    fn leaves(transaction: &Transaction) -> impl Iterator<Item = Self::Leaf> + '_ {
        transaction.sapling_outputs().map(|output| {
            ciphertext_leaf(
                output.cm_u.to_bytes(),
                (&output.ephemeral_key).into(),
                &output.enc_ciphertext.0,
            )
        })
    }
}

impl RecoveryPool for Orchard {
    const TAG: [u8; 4] = *b"STO1";

    type Leaf = [u8; CIPHERTEXT_LEAF_LEN];

    fn leaves(transaction: &Transaction) -> impl Iterator<Item = Self::Leaf> + '_ {
        transaction.orchard_actions().map(|action| {
            ciphertext_leaf(
                action.cm_x.to_repr(),
                (&action.ephemeral_key).into(),
                &action.enc_ciphertext.0,
            )
        })
    }
}

impl RecoveryPool for Ironwood {
    const TAG: [u8; 4] = *b"IRW1";

    type Leaf = [u8; IRONWOOD_LEAF_LEN];

    fn leaves(transaction: &Transaction) -> impl Iterator<Item = Self::Leaf> + '_ {
        transaction.ironwood_actions().map(|action| {
            let mut leaf = [0; IRONWOOD_LEAF_LEN];
            let (commitment, rho) = leaf.split_at_mut(HASH_LEN);
            commitment.copy_from_slice(&action.cm_x.to_repr());
            // The `rho` of the note that an Action creates is the nullifier that it reveals.
            rho.copy_from_slice(&<[u8; HASH_LEN]>::from(action.nullifier));
            leaf
        })
    }
}

/// Returns the leaf of a note whose recovery decrypts its ciphertext.
fn ciphertext_leaf(
    commitment: [u8; HASH_LEN],
    ephemeral_key: [u8; HASH_LEN],
    ciphertext: &[u8; 580],
) -> [u8; CIPHERTEXT_LEAF_LEN] {
    let mut leaf = [0; CIPHERTEXT_LEAF_LEN];
    leaf[..HASH_LEN].copy_from_slice(&commitment);
    leaf[HASH_LEN..2 * HASH_LEN].copy_from_slice(&ephemeral_key);
    leaf[2 * HASH_LEN..].copy_from_slice(&ciphertext[..COMPACT_CIPHERTEXT_LEN]);
    leaf
}

/// A hash in the recovery tree of the pool `P`: a leaf, an inner node or the root.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct Node<P> {
    digest: [u8; HASH_LEN],
    pool: PhantomData<P>,
}

impl<P: RecoveryPool> Node<P> {
    /// Hashes the contents of a leaf.
    pub fn leaf(leaf: &P::Leaf) -> Self {
        Self::hash(*b"Leaf", leaf.as_ref())
    }

    /// Returns the node with these bytes, without checking that they are a hash.
    pub fn from_bytes(digest: [u8; HASH_LEN]) -> Self {
        Self {
            digest,
            pool: PhantomData,
        }
    }

    /// Returns the bytes of this hash.
    pub fn to_bytes(self) -> [u8; HASH_LEN] {
        self.digest
    }

    /// Hashes `input` with the personalization that `kind` has in this pool's tree.
    fn hash(kind: [u8; 4], input: &[u8]) -> Self {
        let mut personalization = [0; blake2s_simd::PERSONALBYTES];
        personalization[..4].copy_from_slice(&P::TAG);
        personalization[4..].copy_from_slice(&kind);

        let digest = blake2s_simd::Params::new()
            .hash_length(HASH_LEN)
            .personal(&personalization)
            .hash(input);

        Self::from_bytes(*digest.as_array())
    }
}

impl<P: RecoveryPool> Hashable for Node<P> {
    fn empty_leaf() -> Self {
        Self::hash(*b"Empt", &[])
    }

    fn combine(level: Level, left: &Self, right: &Self) -> Self {
        let mut children = [0; 2 * HASH_LEN];
        children[..HASH_LEN].copy_from_slice(&left.digest);
        children[HASH_LEN..].copy_from_slice(&right.digest);

        Self::hash([b'N', b'o', b'd', level.into()], &children)
    }
}

/// An error from updating a recovery tree.
#[derive(Copy, Clone, Debug, Error, Eq, PartialEq)]
pub enum RecoveryTreeError {
    /// The new notes don't fit in the tree.
    #[error("the recovery tree has {size} notes and can't hold {added} more")]
    Full {
        /// The number of notes in the tree.
        size: u64,
        /// The number of notes that did not fit.
        added: u64,
    },
}

/// An error from decoding a recovery tree.
#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum RecoveryTreeDecodeError {
    /// The input is not a note count followed by whole nodes, or it has nodes for an empty tree or
    /// none for a tree with notes.
    #[error("an encoded recovery tree has the wrong length: {0} bytes")]
    Length(usize),

    /// The note count needs a different number of nodes, or is more than the tree can hold.
    #[error("an encoded recovery tree is not a frontier: {0:?}")]
    Frontier(FrontierError),
}

/// The recovery tree of the pool `P`, with room for `2^DEPTH` notes.
///
/// This holds the frontier of the tree: the last leaf, and the complete subtrees to its left.
/// That is enough to append notes and to compute the root, but not to look up older notes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveryTree<P: RecoveryPool, const DEPTH: u8> {
    frontier: Frontier<Node<P>, DEPTH>,
}

impl<P: RecoveryPool, const DEPTH: u8> Default for RecoveryTree<P, DEPTH> {
    fn default() -> Self {
        Self {
            frontier: Frontier::empty(),
        }
    }
}

impl<P: RecoveryPool, const DEPTH: u8> RecoveryTree<P, DEPTH> {
    /// The most notes that this tree can hold.
    pub const CAPACITY: u64 = 1 << DEPTH;

    /// Appends the notes that `block` creates in this pool, and returns how many there were.
    ///
    /// The caller must append each block that belongs in the tree once, in chain order. For
    /// Ironwood that is every block. For Sapling and Orchard it is only the blocks below the
    /// pool's closure height, which this does not check.
    ///
    /// If the notes don't fit, this returns an error and leaves the tree unchanged.
    pub fn append_block(&mut self, block: &Block) -> Result<u64, RecoveryTreeError> {
        let leaves: Vec<_> = block
            .transactions
            .iter()
            .flat_map(|transaction| P::leaves(transaction))
            .collect();

        self.append(&leaves)
    }

    /// Appends `leaves` in order, and returns how many there were.
    ///
    /// If they don't all fit, this returns an error and leaves the tree unchanged.
    #[allow(clippy::unwrap_in_result)]
    pub fn append(&mut self, leaves: &[P::Leaf]) -> Result<u64, RecoveryTreeError> {
        let size = self.size();
        let added = u64::try_from(leaves.len()).expect("a slice length fits in 64 bits");
        if added > Self::CAPACITY - size {
            return Err(RecoveryTreeError::Full { size, added });
        }

        for leaf in leaves {
            assert!(
                self.frontier.append(Node::leaf(leaf)),
                "every leaf fits because the free capacity was just checked"
            );
        }

        Ok(added)
    }

    /// Returns the number of notes in the tree.
    pub fn size(&self) -> u64 {
        self.frontier.tree_size()
    }

    /// Computes the root of the tree.
    pub fn root(&self) -> Node<P> {
        self.frontier.root()
    }

    /// Starts to follow the Merkle path of the last note in the tree.
    ///
    /// Returns `None` for an empty tree or a depth-zero tree. Incremental witnesses
    /// require at least one level above the leaf.
    pub fn witness_last(&self) -> Option<RecoveryWitness<P, DEPTH>> {
        if DEPTH == 0 {
            return None;
        }

        IncrementalWitness::from_tree(CommitmentTree::from_frontier(&self.frontier))
            .map(|witness| RecoveryWitness { witness })
    }

    /// Resumes following a saved path at this tree's current size. Returns `None` if the
    /// tree has depth zero or the position, leaf or siblings are inconsistent with this tree.
    pub fn restore_witness(
        &self,
        position: u64,
        leaf: &P::Leaf,
        siblings: &[[u8; HASH_LEN]],
    ) -> Option<RecoveryWitness<P, DEPTH>> {
        let tip = self.frontier.value()?;
        let position = Position::from(position);
        if DEPTH == 0 || position > tip.position() || siblings.len() != usize::from(DEPTH) {
            return None;
        }

        // Left siblings form the frontier when the note arrived. Completed right
        // siblings were added since then. Only one right sibling can still be growing.
        let mut left = Vec::new();
        let mut filled = Vec::new();
        let mut cursor = None;
        for ((address, source), &hash) in position.witness_addrs(Level::from(DEPTH)).zip(siblings) {
            match source {
                Source::Past(_) => left.push(Node::from_bytes(hash)),
                Source::Future if address.max_position() <= tip.position() => {
                    filled.push(Node::from_bytes(hash));
                }
                Source::Future if address.position_range().contains(&tip.position()) => {
                    // The unfinished subtree shares the last leaf and the lowest
                    // left siblings of the full tree, relative to its own start.
                    let local = tip.position() - u64::from(address.position_range_start());
                    let count = usize::from(local.past_ommer_count());
                    let frontier = Frontier::from_parts(
                        local,
                        *tip.leaf(),
                        tip.ommers().get(..count)?.to_vec(),
                    )
                    .ok()?;
                    cursor = Some(CommitmentTree::from_frontier(&frontier));
                }
                // Higher levels can still have left siblings above an empty right one.
                Source::Future => {}
            }
        }
        let start = Frontier::from_parts(position, Node::leaf(leaf), left).ok()?;
        let witness =
            IncrementalWitness::from_parts(CommitmentTree::from_frontier(&start), filled, cursor)?;
        // Also check the supplied hashes for unfinished and empty siblings, which
        // the witness regenerates instead of storing.
        let path = witness.path()?;
        if !path
            .path_elems()
            .iter()
            .map(|node| node.to_bytes())
            .eq(siblings.iter().copied())
            || witness.root() != self.root()
        {
            return None;
        }
        Some(RecoveryWitness { witness })
    }

    /// Encodes the tree for storage.
    ///
    /// The encoding is the number of notes as a little-endian `u64`. If there are any, the last
    /// leaf follows, and then the complete subtrees to its left, from the smallest to the largest.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = self.size().to_le_bytes().to_vec();
        if let Some(frontier) = self.frontier.value() {
            bytes.extend(frontier.leaf().digest);
            for ommer in frontier.ommers() {
                bytes.extend(ommer.digest);
            }
        }
        bytes
    }

    /// Decodes a tree that [`Self::to_bytes`] encoded.
    ///
    /// This checks the shape of the tree, not that its hashes came from the notes of a chain.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, RecoveryTreeDecodeError> {
        let wrong_length = || RecoveryTreeDecodeError::Length(bytes.len());

        let (size, nodes) = bytes.split_first_chunk().ok_or_else(wrong_length)?;
        let size = u64::from_le_bytes(*size);
        let (nodes, remainder) = nodes.as_chunks::<HASH_LEN>();
        if !remainder.is_empty() {
            return Err(wrong_length());
        }

        let (last_position, leaf, ommers) = match (size.checked_sub(1), nodes.split_first()) {
            (None, None) => return Ok(Self::default()),
            (Some(last_position), Some((leaf, ommers))) => (last_position, leaf, ommers),
            _ => return Err(wrong_length()),
        };

        // This checks the note count against the number of nodes and the depth of the tree.
        Frontier::from_parts(
            Position::from(last_position),
            Node::from_bytes(*leaf),
            ommers.iter().copied().map(Node::from_bytes).collect(),
        )
        .map(|frontier| Self { frontier })
        .map_err(RecoveryTreeDecodeError::Frontier)
    }
}

/// The Merkle path of one note in the recovery tree of the pool `P`, kept up to date as the tree
/// grows.
#[derive(Clone, Debug)]
pub struct RecoveryWitness<P: RecoveryPool, const DEPTH: u8> {
    witness: IncrementalWitness<Node<P>, DEPTH>,
}

impl<P: RecoveryPool, const DEPTH: u8> RecoveryWitness<P, DEPTH> {
    /// Updates the path for `leaves`, which the caller just appended to the tree.
    ///
    /// # Panics
    ///
    /// If the leaves don't fit in the tree. Appending them to the tree would have failed first.
    pub fn append(&mut self, leaves: &[P::Leaf]) {
        for leaf in leaves {
            self.witness
                .append(Node::leaf(leaf))
                .expect("the caller already appended these leaves to a tree of the same depth");
        }
    }

    /// Returns the path from the note to the current root of the tree.
    pub fn path(&self) -> MerklePath<Node<P>, DEPTH> {
        self.witness
            .path()
            .expect("the witness has a leaf because it was made from a tree that is not empty")
    }
}

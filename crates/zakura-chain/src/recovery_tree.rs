//! Post-quantum recovery trees.
//!
//! A recovery tree is a second Merkle tree over the notes of a shielded pool. Each position holds
//! the same note as in the pool's note commitment tree, but the hash stays collision resistant
//! when discrete logarithms are easy to find. No consensus rule uses these trees.
//!
//! See `docs/design/pq-recovery-trees.md` for the specification.

use std::{fmt::Debug, iter, marker::PhantomData, slice};

use halo2::pasta::group::ff::PrimeField;
use thiserror::Error;

use crate::{block::Block, shielded_pool::ShieldedPool, transaction::Transaction};

#[cfg(test)]
mod tests;

/// Serialized v5 and v6 fields shared by selective archive reads and transaction ID checks.
/// Counts passed here must already fit in a bounded transaction row.
pub mod layout {
    use crate::{
        orchard::shielded_data,
        sapling::{output, spend},
    };

    /// Fields preceding the transparent inputs.
    pub const HEADER: usize = 20;
    /// A Sapling spend without its proof or signature.
    pub const SPEND: usize = spend::SHARED_ANCHOR_SPEND_PREFIX_SIZE as usize;
    /// A Sapling output without its proof.
    pub const OUTPUT: usize = output::OUTPUT_PREFIX_SIZE as usize;
    /// An Orchard or Ironwood action without its signature.
    pub const ACTION: usize = shielded_data::ACTION_SIZE as usize;
    /// Flags, value balance and shared anchor.
    pub const ACTION_TAIL: usize = 1 + 8 + 32;

    /// Proofs and signatures following a nonempty Sapling bundle.
    pub fn sapling_authorization(spends: usize, outputs: usize) -> usize {
        spends * (spend::SHARED_ANCHOR_SPEND_SIZE as usize - SPEND)
            + outputs * (output::OUTPUT_SIZE as usize - OUTPUT)
            + 64
    }

    /// Proof, action signatures and binding signature following a nonempty action bundle.
    pub fn action_authorization(actions: usize, proof: usize) -> usize {
        proof + (actions + 1) * shielded_data::SPEND_AUTH_SIG_SIZE as usize
    }
}

/// The name of the rules that turn the notes of a chain into recovery trees.
///
/// Nothing in a saved tree tells which rules it was built with. So whoever saves one also saves this
/// name, and does not use a tree that has another name.
///
/// Change it whenever the same notes give another root or another encoded tree in any pool: when the
/// hash, its personalization or salt, the contents or order of the leaves, the depth or shape of a tree,
/// or its encoding changes. It ends with a digest of some trees, and a test fails until that fits.
pub const RECOVERY_TREE_CONSTRUCTION: &str = "salt_f57767e1";

/// The length of a node, and of an encoded note commitment, ephemeral key or `rho`.
const HASH_LEN: usize = 32;

/// The length of the start of a note ciphertext that a Sapling or Orchard leaf holds. It covers the
/// encrypted lead byte, diversifier, value and note seed, and leaves out the memo.
const COMPACT_CIPHERTEXT_LEN: usize = 52;

/// The length of a Sapling leaf before it is hashed.
const SAPLING_LEAF_LEN: usize = 2 * HASH_LEN + COMPACT_CIPHERTEXT_LEN;

/// The length of an Orchard leaf before it is hashed.
const ORCHARD_LEAF_LEN: usize = 3 * HASH_LEN + COMPACT_CIPHERTEXT_LEN;

/// The length of an Ironwood leaf before it is hashed.
const IRONWOOD_LEAF_LEN: usize = 2 * HASH_LEN;

/// The layer in the salt of a leaf hash. The layer of a node is its level, from 0 for the parents of the
/// leaves, and is always less than this.
const LEAF_LAYER: u8 = 0xff;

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
    /// The pool.
    const POOL: ShieldedPool;

    /// The personalization of every hash in this pool's tree.
    const TAG: [u8; 8];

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

/// Ordered leaves extracted from stored transactions for one or more recovery trees.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct RecoveryLeaves {
    /// Sapling outputs in transaction order.
    pub sapling: Vec<<Sapling as RecoveryPool>::Leaf>,
    /// Orchard actions in transaction order.
    pub orchard: Vec<<Orchard as RecoveryPool>::Leaf>,
    /// Ironwood actions in transaction order.
    pub ironwood: Vec<<Ironwood as RecoveryPool>::Leaf>,
}

impl RecoveryPool for Sapling {
    const POOL: ShieldedPool = ShieldedPool::Sapling;

    const TAG: [u8; 8] = *b"ZcashSAP";

    type Leaf = [u8; SAPLING_LEAF_LEN];

    fn leaves(transaction: &Transaction) -> impl Iterator<Item = Self::Leaf> + '_ {
        transaction.sapling_outputs().map(|output| {
            let mut leaf = [0; SAPLING_LEAF_LEN];
            leaf[..32].copy_from_slice(&output.cm_u.to_bytes());
            leaf[32..64].copy_from_slice(&<[u8; HASH_LEN]>::from(&output.ephemeral_key));
            leaf[64..].copy_from_slice(&output.enc_ciphertext.0[..COMPACT_CIPHERTEXT_LEN]);
            leaf
        })
    }
}

impl RecoveryPool for Orchard {
    const POOL: ShieldedPool = ShieldedPool::Orchard;

    const TAG: [u8; 8] = *b"ZcashORC";

    type Leaf = [u8; ORCHARD_LEAF_LEN];

    fn leaves(transaction: &Transaction) -> impl Iterator<Item = Self::Leaf> + '_ {
        transaction.orchard_actions().map(|action| {
            Self::leaf_bytes(
                &action.cm_x.to_repr(),
                &<[u8; HASH_LEN]>::from(action.nullifier),
                &<[u8; HASH_LEN]>::from(&action.ephemeral_key),
                &action.enc_ciphertext.0[..COMPACT_CIPHERTEXT_LEN],
            )
        })
    }
}

impl Orchard {
    // The note's rho is the action nullifier. Both the typed decoder and
    // finalized replay must include it between the commitment and key.
    pub(crate) fn leaf_bytes(
        commitment: &[u8; HASH_LEN],
        rho: &[u8; HASH_LEN],
        key: &[u8; HASH_LEN],
        ciphertext: &[u8],
    ) -> [u8; ORCHARD_LEAF_LEN] {
        let mut leaf = [0; ORCHARD_LEAF_LEN];
        leaf[..32].copy_from_slice(commitment);
        leaf[32..64].copy_from_slice(rho);
        leaf[64..96].copy_from_slice(key);
        leaf[96..].copy_from_slice(ciphertext);
        leaf
    }
}

impl RecoveryPool for Ironwood {
    const POOL: ShieldedPool = ShieldedPool::Ironwood;

    const TAG: [u8; 8] = *b"ZcashIRW";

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

/// A hash in the recovery tree of the pool `P`: a leaf, an inner node or the root.
///
/// Every hash depends on where it is in the tree, and there is no hash for an empty subtree.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct Node<P> {
    digest: [u8; HASH_LEN],
    pool: PhantomData<P>,
}

impl<P: RecoveryPool> Node<P> {
    /// Hashes the contents of the leaf at `position`.
    pub fn leaf(position: u32, leaf: &P::Leaf) -> Self {
        Self::hash(LEAF_LAYER, position, leaf.as_ref())
    }

    /// Hashes the children of a node at `level`, which is 0 for the parents of leaves and at most 31.
    ///
    /// `position` is the position of any leaf below the node. `right` is `None` if the tree has no
    /// leaf below the right child yet.
    pub fn parent(level: u8, position: u32, left: &Self, right: Option<&Self>) -> Self {
        // Clear the low `level + 1` bits. At level 31 that is every bit, which one shift can't do.
        let leftmost = position & (u32::MAX << level << 1);

        let mut children = [0; 2 * HASH_LEN];
        children[..HASH_LEN].copy_from_slice(&left.digest);
        match right {
            Some(right) => {
                children[HASH_LEN..].copy_from_slice(&right.digest);
                Self::hash(level, leftmost, &children)
            }
            None => Self::hash(level, leftmost, &children[..HASH_LEN]),
        }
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

    /// Hashes `input` for the node in this `layer` whose leftmost leaf is at `position`.
    fn hash(layer: u8, position: u32, input: &[u8]) -> Self {
        let mut salt = [0; blake2s_simd::SALTBYTES];
        salt[..4].copy_from_slice(&u32::from(layer).to_le_bytes());
        salt[4..].copy_from_slice(&position.to_le_bytes());

        let digest = blake2s_simd::Params::new()
            .hash_length(HASH_LEN)
            .personal(&P::TAG)
            .salt(&salt)
            .hash(input);

        Self::from_bytes(*digest.as_array())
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
    /// The input is not a note count followed by whole nodes.
    #[error("an encoded recovery tree has the wrong length: {0} bytes")]
    Length(usize),

    /// The note count is more than the tree can hold.
    #[error("a recovery tree can't have {size} notes, it holds at most {capacity}")]
    Capacity {
        /// The number of notes.
        size: u64,
        /// The most notes that the tree can hold.
        capacity: u64,
    },

    /// The note count needs a different number of hashes.
    #[error("a recovery tree with {size} notes can't have {hashes} hashes")]
    Hashes {
        /// The number of notes.
        size: u64,
        /// The number of hashes.
        hashes: usize,
    },
}

/// The right edge of a tree that has notes.
#[derive(Clone, Debug, Eq, PartialEq)]
struct Frontier<P> {
    /// The position of the last leaf.
    position: u32,
    /// The hash of the last leaf.
    leaf: Node<P>,
    /// The completed subtrees to the left of the last leaf, from the largest to the smallest. There
    /// is one with `2^level` leaves for every bit `level` that is set in `position`.
    subtrees: Vec<Node<P>>,
}

impl<P: RecoveryPool> Frontier<P> {
    /// Returns the frontier of a tree with one leaf.
    fn new(leaf: &P::Leaf) -> Self {
        Self {
            position: 0,
            leaf: Node::leaf(0, leaf),
            subtrees: Vec::new(),
        }
    }

    /// Adds `leaf` after the last one. The caller checks that the tree has room for it.
    fn append(&mut self, leaf: &P::Leaf) {
        // The old last leaf is now to the left of the last one. It completes each subtree that it is
        // the last leaf of, and the largest of them replaces the smaller ones.
        let mut completed = self.leaf;
        for level in 0..self.position.trailing_ones() {
            let left = self
                .subtrees
                .pop()
                .expect("there is a subtree for every bit that is set in the position");
            // A `u32` has at most 32 trailing ones, so the level fits in a byte.
            completed = Node::parent(level as u8, self.position, &left, Some(&completed));
        }
        self.subtrees.push(completed);

        self.position += 1;
        self.leaf = Node::leaf(self.position, leaf);
    }

    /// Returns the hash of the subtree with room for `2^height` leaves that holds the last leaf.
    fn subtree(&self, height: u8) -> Node<P> {
        let mut smallest_first = self.subtrees.iter().rev();

        (0..height).fold(self.leaf, |node, level| {
            if is_right_child(self.position, level) {
                let left = smallest_first
                    .next()
                    .expect("there is a subtree for every bit that is set in the position");
                Node::parent(level, self.position, left, Some(&node))
            } else {
                Node::parent(level, self.position, &node, None)
            }
        })
    }
}

/// Returns whether the node at `level` above the leaf at `position` is a right child. Level 0 is the
/// leaf itself.
fn is_right_child(position: u32, level: u8) -> bool {
    position >> level & 1 == 1
}

/// The recovery tree of the pool `P`, with room for `2^DEPTH` notes.
///
/// This holds the frontier of the tree: the last leaf, and the complete subtrees to its left.
/// That is enough to append notes and to compute the root, but not to look up older notes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveryTree<P: RecoveryPool, const DEPTH: u8> {
    /// The frontier, or `None` if the tree has no notes.
    frontier: Option<Frontier<P>>,
}

impl<P: RecoveryPool, const DEPTH: u8> Default for RecoveryTree<P, DEPTH> {
    fn default() -> Self {
        Self { frontier: None }
    }
}

impl<P: RecoveryPool, const DEPTH: u8> RecoveryTree<P, DEPTH> {
    /// The most notes that this tree can hold.
    pub const CAPACITY: u64 = {
        assert!(DEPTH <= 32, "a position has 32 bits");
        1 << DEPTH
    };

    /// Appends the notes that `block` creates in this pool, and returns how many there were.
    ///
    /// The caller must append each block that belongs in the tree once, in chain order. For
    /// Ironwood that is every block. For Sapling and Orchard it is only the blocks below the
    /// height at which the pool's tree ends, which this does not check.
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
            match &mut self.frontier {
                Some(frontier) => frontier.append(leaf),
                None => self.frontier = Some(Frontier::new(leaf)),
            }
        }

        Ok(added)
    }

    /// Returns the number of notes in the tree.
    pub fn size(&self) -> u64 {
        self.frontier
            .as_ref()
            .map_or(0, |frontier| u64::from(frontier.position) + 1)
    }

    /// Computes the root of the tree. A tree without notes has none.
    pub fn root(&self) -> Option<Node<P>> {
        self.last_subtree_root(DEPTH)
    }

    /// Computes the root of the subtree with room for `2^level` notes that holds the last note, if
    /// there is one. At level `DEPTH` that is the root of the tree.
    ///
    /// # Panics
    ///
    /// If `level` is more than `DEPTH`.
    pub fn last_subtree_root(&self, level: u8) -> Option<Node<P>> {
        assert!(level <= DEPTH, "a subtree is not larger than its tree");
        self.frontier
            .as_ref()
            .map(|frontier| frontier.subtree(level))
    }

    /// Starts to follow the Merkle path of the last note in the tree.
    ///
    /// Returns `None` for an empty tree, and for a tree of depth zero, where a note has no path.
    pub fn witness_last(&self) -> Option<RecoveryWitness<P, DEPTH>> {
        let frontier = self.frontier.as_ref()?;
        if DEPTH == 0 {
            return None;
        }

        let mut smallest_first = frontier.subtrees.iter().rev().copied();
        let siblings = (0..DEPTH)
            .map(|level| {
                is_right_child(frontier.position, level)
                    .then(|| smallest_first.next())
                    .flatten()
            })
            .collect();

        Some(RecoveryWitness {
            position: frontier.position,
            siblings,
            tree: self.clone(),
        })
    }

    /// Resumes following a saved path at this tree's current size. Returns `None` if the tree has depth
    /// zero, or if the position, leaf or siblings are inconsistent with this tree.
    pub fn restore_witness(
        &self,
        position: u64,
        leaf: &P::Leaf,
        siblings: &[Option<[u8; HASH_LEN]>],
    ) -> Option<RecoveryWitness<P, DEPTH>> {
        let last = self.frontier.as_ref()?.position;
        let position = u32::try_from(position).ok()?;
        if DEPTH == 0 || position > last || siblings.len() != usize::from(DEPTH) {
            return None;
        }

        let saved = RecoveryPath {
            position,
            siblings: siblings
                .iter()
                .map(|sibling| sibling.map(Node::from_bytes))
                .collect(),
        };
        // The root depends on every sibling, and on which ones are missing.
        let is_consistent = saved.root(Node::leaf(position, leaf)) == self.root();
        is_consistent.then(|| RecoveryWitness {
            position,
            siblings: saved.siblings,
            tree: self.clone(),
        })
    }

    /// Returns the hash of the last leaf, and then the hashes of the completed subtrees to its left,
    /// from the smallest to the largest. A tree without notes has none.
    pub(crate) fn frontier_hashes(&self) -> Vec<[u8; HASH_LEN]> {
        self.frontier
            .iter()
            .flat_map(|frontier| iter::once(&frontier.leaf).chain(frontier.subtrees.iter().rev()))
            .map(|node| node.to_bytes())
            .collect()
    }

    /// Returns the tree with `size` notes and these [`Self::frontier_hashes`].
    ///
    /// This checks the shape of the tree, not that its hashes came from the notes of a chain.
    #[allow(clippy::unwrap_in_result)]
    pub(crate) fn from_frontier_hashes(
        size: u64,
        hashes: &[[u8; HASH_LEN]],
    ) -> Result<Self, RecoveryTreeDecodeError> {
        if size > Self::CAPACITY {
            return Err(RecoveryTreeDecodeError::Capacity {
                size,
                capacity: Self::CAPACITY,
            });
        }
        let wrong_count = RecoveryTreeDecodeError::Hashes {
            size,
            hashes: hashes.len(),
        };

        let (last_position, leaf, subtrees) = match (size.checked_sub(1), hashes.split_first()) {
            (None, None) => return Ok(Self::default()),
            (Some(last_position), Some((leaf, subtrees))) => (last_position, leaf, subtrees),
            _ => return Err(wrong_count),
        };
        let position = u32::try_from(last_position)
            .expect("the last position is below the capacity, which is at most 2^32");
        if u32::try_from(subtrees.len()) != Ok(position.count_ones()) {
            return Err(wrong_count);
        }

        Ok(Self {
            frontier: Some(Frontier {
                position,
                leaf: Node::from_bytes(*leaf),
                subtrees: subtrees
                    .iter()
                    .rev()
                    .copied()
                    .map(Node::from_bytes)
                    .collect(),
            }),
        })
    }

    /// Encodes the tree for storage.
    ///
    /// The encoding is the number of notes as a little-endian `u64`. If there are any, the hash of
    /// the last leaf follows, and then the hashes of the completed subtrees to its left, from the
    /// smallest to the largest.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = self.size().to_le_bytes().to_vec();
        bytes.extend(self.frontier_hashes().as_flattened());
        bytes
    }

    /// Decodes a tree that [`Self::to_bytes`] encoded.
    ///
    /// This checks the shape of the tree. The caller must establish which pool and block the
    /// bytes belong to. A changed hash or a count that needs the same number of hashes can still
    /// describe a valid shape.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, RecoveryTreeDecodeError> {
        let wrong_length = || RecoveryTreeDecodeError::Length(bytes.len());

        let (size, hashes) = bytes.split_first_chunk().ok_or_else(wrong_length)?;
        let (hashes, remainder) = hashes.as_chunks::<HASH_LEN>();
        if !remainder.is_empty() {
            return Err(wrong_length());
        }

        Self::from_frontier_hashes(u64::from_le_bytes(*size), hashes)
    }
}

/// The Merkle path of one note in the recovery tree of the pool `P`, kept up to date as the tree
/// grows.
#[derive(Clone, Debug)]
pub struct RecoveryWitness<P: RecoveryPool, const DEPTH: u8> {
    /// The position of the note.
    position: u32,
    /// The sibling at each level, from the leaf up. The one that is not complete yet can be missing or
    /// out of date, see [`Self::path`].
    siblings: Vec<Option<Node<P>>>,
    /// The tree with every leaf so far. Its frontier gives the sibling that is not complete yet.
    tree: RecoveryTree<P, DEPTH>,
}

impl<P: RecoveryPool, const DEPTH: u8> RecoveryWitness<P, DEPTH> {
    /// Updates the path for `leaves`, which the caller just appended to the tree.
    ///
    /// # Panics
    ///
    /// If the leaves don't fit in the tree. Appending them to the tree would have failed first.
    pub fn append(&mut self, leaves: &[P::Leaf]) {
        for leaf in leaves {
            self.tree
                .append(slice::from_ref(leaf))
                .expect("the caller already appended these leaves to a tree of the same depth");

            // The next leaf can be outside the sibling that holds this one, so keep the sibling when
            // this leaf completes it.
            let (level, frontier) = self
                .growing_sibling()
                .expect("the new leaf comes after the note");
            if frontier.position.trailing_ones() >= u32::from(level) {
                self.siblings[usize::from(level)] = Some(frontier.subtree(level));
            }
        }
    }

    /// Returns the path from the note to the current root of the tree.
    pub fn path(&self) -> RecoveryPath<P> {
        let mut siblings = self.siblings.clone();
        if let Some((level, frontier)) = self.growing_sibling() {
            siblings[usize::from(level)] = Some(frontier.subtree(level));
        }

        RecoveryPath {
            position: self.position,
            siblings,
        }
    }

    /// Returns the level of the sibling that holds the last leaf of the tree, and the frontier that
    /// ends with that leaf. Returns `None` if the note itself is the last leaf.
    fn growing_sibling(&self) -> Option<(u8, &Frontier<P>)> {
        let frontier = self.tree.frontier.as_ref()?;
        // The paths of two leaves meet above the highest bit in which their positions differ.
        let level = (self.position ^ frontier.position).checked_ilog2()?;
        // The logarithm of a `u32` is below 32, so it fits in a byte.
        Some((level as u8, frontier))
    }
}

/// The Merkle path of a note in the recovery tree of the pool `P`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveryPath<P> {
    position: u32,
    siblings: Vec<Option<Node<P>>>,
}

impl<P: RecoveryPool> RecoveryPath<P> {
    /// Returns the position of the note.
    pub fn position(&self) -> u32 {
        self.position
    }

    /// Returns the sibling at each level of the tree, from the leaf up.
    ///
    /// It is `None` where the note is below a left child, and the tree has no leaf below the right
    /// child yet.
    pub fn siblings(&self) -> &[Option<Node<P>>] {
        &self.siblings
    }

    /// Returns the root that this path leads to from the hash of the note's leaf, or `None` if the
    /// sibling of a right child is missing.
    pub fn root(&self, leaf: Node<P>) -> Option<Node<P>> {
        (0..)
            .zip(&self.siblings)
            .try_fold(leaf, |node, (level, sibling)| {
                if is_right_child(self.position, level) {
                    let left = sibling.as_ref()?;
                    Some(Node::parent(level, self.position, left, Some(&node)))
                } else {
                    Some(Node::parent(level, self.position, &node, sibling.as_ref()))
                }
            })
    }
}

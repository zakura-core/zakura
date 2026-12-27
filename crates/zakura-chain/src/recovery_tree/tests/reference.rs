//! Original node implementation retained to check the shared implementation.
use super::super::{is_right_child, RecoveryPool, HASH_LEN};
use std::marker::PhantomData;

/// The layer in the salt of a leaf hash. The layer of a node is its level, from 0 for the parents of the
/// leaves, and is always less than this.
const LEAF_LAYER: u8 = 0xff;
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
/// The right edge of a tree that has notes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Frontier<P> {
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
    pub(super) fn new(leaf: &P::Leaf) -> Self {
        Self {
            position: 0,
            leaf: Node::leaf(0, leaf),
            subtrees: Vec::new(),
        }
    }

    /// Adds `leaf` after the last one. The caller checks that the tree has room for it.
    pub(super) fn append(&mut self, leaf: &P::Leaf) {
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
    pub(super) fn subtree(&self, height: u8) -> Node<P> {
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
impl<P: RecoveryPool> Frontier<P> {
    pub(super) fn bytes(&self) -> Vec<u8> {
        let mut bytes = (u64::from(self.position) + 1).to_le_bytes().to_vec();
        bytes.extend(self.leaf.to_bytes());
        for n in self.subtrees.iter().rev() {
            bytes.extend(n.to_bytes());
        }
        bytes
    }
}

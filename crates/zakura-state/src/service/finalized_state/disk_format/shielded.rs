//! Shielded transfer serialization formats for finalized data.
//!
//! # Correctness
//!
//! [`crate::constants::state_database_format_version_in_code()`] must be incremented
//! each time the database format (column, serialization, etc) changes.

use zakura_chain::{
    block::{self, merkle::AuthDataRoot, Height},
    ironwood, orchard,
    parameters::RecoveryRoot,
    recovery_tree::{self, RecoveryPool, RecoveryTree, RECOVERY_TREE_CONSTRUCTION},
    sapling,
    serialization::bincode_format,
    sprout,
    subtree::{NoteCommitmentSubtreeData, NoteCommitmentSubtreeIndex},
};

use crate::service::finalized_state::disk_format::{FromDisk, IntoDisk};

use super::block::HEIGHT_DISK_BYTES;

impl IntoDisk for sprout::Nullifier {
    type Bytes = [u8; 32];

    fn as_bytes(&self) -> Self::Bytes {
        *self.0
    }
}

impl IntoDisk for sapling::Nullifier {
    type Bytes = [u8; 32];

    fn as_bytes(&self) -> Self::Bytes {
        *self.0
    }
}

impl IntoDisk for orchard::Nullifier {
    type Bytes = [u8; 32];

    fn as_bytes(&self) -> Self::Bytes {
        let nullifier: orchard::Nullifier = *self;
        nullifier.into()
    }
}

impl IntoDisk for sprout::tree::Root {
    type Bytes = [u8; 32];

    fn as_bytes(&self) -> Self::Bytes {
        self.into()
    }
}

impl FromDisk for sprout::tree::Root {
    fn from_bytes(bytes: impl AsRef<[u8]>) -> Self {
        let array: [u8; 32] = bytes.as_ref().try_into().unwrap();
        array.into()
    }
}

impl IntoDisk for sapling::tree::Root {
    type Bytes = [u8; 32];

    fn as_bytes(&self) -> Self::Bytes {
        self.into()
    }
}

impl FromDisk for sapling::tree::Root {
    fn from_bytes(bytes: impl AsRef<[u8]>) -> Self {
        let array: [u8; 32] = bytes.as_ref().try_into().unwrap();
        array.try_into().expect("finalized data must be valid")
    }
}

impl IntoDisk for orchard::tree::Root {
    type Bytes = [u8; 32];

    fn as_bytes(&self) -> Self::Bytes {
        self.into()
    }
}

impl FromDisk for orchard::tree::Root {
    fn from_bytes(bytes: impl AsRef<[u8]>) -> Self {
        let array: [u8; 32] = bytes.as_ref().try_into().unwrap();
        array.try_into().expect("finalized data must be valid")
    }
}

/// The per-height Sapling and Orchard note-commitment roots, as stored in the
/// `commitment_roots_by_height` index (keyed by [`Height`]).
///
/// Every node persists this 152-byte value for each committed block — including a
/// verified-commitment-trees fast-synced node, which folds these roots in but writes no
/// per-height note-commitment trees. It lets such a node still serve the `tree_aux`
/// `BlockRoots` read from a compact index rather than from the (absent) trees.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommitmentRootsByHeight {
    /// The Sapling note-commitment tree root at this height.
    pub sapling: sapling::tree::Root,
    /// The Orchard note-commitment tree root at this height.
    pub orchard: orchard::tree::Root,
    /// The ZIP-244 authorizing-data root (`hashAuthDataRoot`) of this block's
    /// transactions. Stored alongside the note-commitment roots so this node can
    /// serve it as the co-input needed to authenticate the *predecessor's* roots
    /// against this block's NU5+ header commitment, without re-reading the body.
    /// Default/zero below NU5.
    pub auth_data_root: AuthDataRoot,
    /// The Ironwood note-commitment tree root at this height (empty below NU6.3). Stored so a
    /// fast-synced node can serve it as a ZIP-221 V3 history-leaf input.
    pub ironwood: ironwood::tree::Root,
    /// This block's Sapling shielded transaction count — a ZIP-221 history-leaf input the
    /// header and roots don't provide, stored so it can be served for header-sync verification.
    pub sapling_tx: u64,
    /// This block's Orchard shielded transaction count (V2 leaf input, NU5+).
    pub orchard_tx: u64,
    /// This block's Ironwood shielded transaction count (V3 leaf input, NU6.3+).
    pub ironwood_tx: u64,
}

impl IntoDisk for CommitmentRootsByHeight {
    type Bytes = [u8; 152];

    fn as_bytes(&self) -> Self::Bytes {
        let mut out = [0u8; 152];
        out[..32].copy_from_slice(&IntoDisk::as_bytes(&self.sapling));
        out[32..64].copy_from_slice(&IntoDisk::as_bytes(&self.orchard));
        out[64..96].copy_from_slice(&<[u8; 32]>::from(self.auth_data_root));
        out[96..128].copy_from_slice(&IntoDisk::as_bytes(&self.ironwood));
        out[128..136].copy_from_slice(&self.sapling_tx.to_be_bytes());
        out[136..144].copy_from_slice(&self.orchard_tx.to_be_bytes());
        out[144..152].copy_from_slice(&self.ironwood_tx.to_be_bytes());
        out
    }
}

impl FromDisk for CommitmentRootsByHeight {
    fn from_bytes(bytes: impl AsRef<[u8]>) -> Self {
        let bytes: [u8; 152] = bytes
            .as_ref()
            .try_into()
            .expect("commitment root rows must use the current 152-byte format");
        let mut auth_data_root = [0u8; 32];
        auth_data_root.copy_from_slice(&bytes[64..96]);

        CommitmentRootsByHeight {
            sapling: sapling::tree::Root::from_bytes(&bytes[..32]),
            orchard: orchard::tree::Root::from_bytes(&bytes[32..64]),
            auth_data_root: AuthDataRoot::from(auth_data_root),
            ironwood: ironwood::tree::Root::from_bytes(&bytes[96..128]),
            sapling_tx: u64::from_be_bytes(bytes[128..136].try_into().expect("8 bytes")),
            orchard_tx: u64::from_be_bytes(bytes[136..144].try_into().expect("8 bytes")),
            ironwood_tx: u64::from_be_bytes(bytes[144..152].try_into().expect("8 bytes")),
        }
    }
}

impl IntoDisk for NoteCommitmentSubtreeIndex {
    type Bytes = [u8; 2];

    fn as_bytes(&self) -> Self::Bytes {
        self.0.to_be_bytes()
    }
}

impl FromDisk for NoteCommitmentSubtreeIndex {
    fn from_bytes(bytes: impl AsRef<[u8]>) -> Self {
        let array: [u8; 2] = bytes.as_ref().try_into().unwrap();
        Self(u16::from_be_bytes(array))
    }
}

// The following implementations for the note commitment trees use `serde` and
// the `bincode` 1.3 format. `serde` serializations depend on the inner structure of the type.
// They should not be used in new code. (This is an issue for any derived serialization format.)
//
// The format rejects trailing bytes, like `bincode::DefaultOptions`; see
// [`bincode_format`].

impl IntoDisk for sprout::tree::NoteCommitmentTree {
    type Bytes = Vec<u8>;

    fn as_bytes(&self) -> Self::Bytes {
        bincode_format::serialize(self).expect("note commitment trees have known lengths")
    }
}

impl FromDisk for sprout::tree::NoteCommitmentTree {
    fn from_bytes(bytes: impl AsRef<[u8]>) -> Self {
        bincode_format::deserialize(bytes.as_ref())
            .expect("deserialization format should match the serialization format used by IntoDisk")
    }
}
impl IntoDisk for sapling::tree::NoteCommitmentTree {
    type Bytes = Vec<u8>;

    fn as_bytes(&self) -> Self::Bytes {
        bincode_format::serialize(self).expect("note commitment trees have known lengths")
    }
}

impl FromDisk for sapling::tree::NoteCommitmentTree {
    fn from_bytes(bytes: impl AsRef<[u8]>) -> Self {
        bincode_format::deserialize(bytes.as_ref())
            .expect("deserialization format should match the serialization format used by IntoDisk")
    }
}

impl IntoDisk for orchard::tree::NoteCommitmentTree {
    type Bytes = Vec<u8>;

    fn as_bytes(&self) -> Self::Bytes {
        bincode_format::serialize(self).expect("note commitment trees have known lengths")
    }
}

impl FromDisk for orchard::tree::NoteCommitmentTree {
    fn from_bytes(bytes: impl AsRef<[u8]>) -> Self {
        bincode_format::deserialize(bytes.as_ref())
            .expect("deserialization format should match the serialization format used by IntoDisk")
    }
}

/// Returns how many notes the stored Sapling, Orchard or Ironwood note commitment tree in `row` has, or
/// `None` if the row does not start like one.
///
/// This reads the [`bincode_format`] up to the position of the last note, and ignores the rest: decoding a
/// whole tree panics if one of its hashes or its shape is damaged.
pub fn note_count_of_row(row: &[u8]) -> Option<u64> {
    let last_position = match *row {
        // A tree without notes has no last note.
        [0, ..] => return Some(0),
        [1, position @ 0..=250, ..] => position.into(),
        [1, 251, a, b, ..] => u16::from_le_bytes([a, b]).into(),
        // The trees have 32 levels, so no position is larger than this.
        [1, 252, a, b, c, d, ..] => u32::from_le_bytes([a, b, c, d]),
        _ => return None,
    };
    Some(u64::from(last_position) + 1)
}

/// The length of an encoded [`RecoveryRoot`]: the height, the block hash, the note count and the root.
const RECOVERY_ROOT_DISK_BYTES: usize = HEIGHT_DISK_BYTES + 32 + 8 + 32;

/// The length of an encoded [`RecoveryTreeTip`].
const RECOVERY_TREE_TIP_DISK_BYTES: usize = HEIGHT_DISK_BYTES + 32 + RECOVERY_ROOT_DISK_BYTES;

impl IntoDisk for RecoveryRoot {
    type Bytes = [u8; RECOVERY_ROOT_DISK_BYTES];

    /// A tree without notes has no root, and has zeros in its place.
    fn as_bytes(&self) -> Self::Bytes {
        let mut bytes = [0; RECOVERY_ROOT_DISK_BYTES];
        let (height, rest) = bytes.split_at_mut(HEIGHT_DISK_BYTES);
        let (hash, rest) = rest.split_at_mut(32);
        let (notes, root) = rest.split_at_mut(8);
        height.copy_from_slice(&self.height.as_bytes());
        hash.copy_from_slice(&self.hash.as_bytes());
        notes.copy_from_slice(&self.notes.to_be_bytes());
        if let Some(hash) = &self.root {
            root.copy_from_slice(hash);
        }
        bytes
    }
}

impl FromDisk for RecoveryRoot {
    fn from_bytes(bytes: impl AsRef<[u8]>) -> Self {
        let (height, rest) = bytes.as_ref().split_at(HEIGHT_DISK_BYTES);
        let (hash, rest) = rest.split_at(32);
        let (notes, root) = rest.split_at(8);
        let notes = u64::from_be_bytes(notes.try_into().expect("the slice was split at 8 bytes"));
        Self {
            height: Height::from_bytes(height),
            hash: block::Hash::from_bytes(hash),
            notes,
            root: (notes > 0).then(|| root.try_into().expect("a stored root has 32 bytes")),
        }
    }
}

/// The last block that a recovery tree holds.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct RecoveryTreeTip {
    /// The height of the block.
    pub height: Height,
    /// The hash of the block, which ties the tree to one chain.
    pub hash: block::Hash,
    /// The hardcoded frontier that the tree started from, or `None` if it was built from the
    /// activation of its pool. This shows when a release has another frontier.
    pub frontier: Option<RecoveryRoot>,
}

impl IntoDisk for RecoveryTreeTip {
    type Bytes = [u8; RECOVERY_TREE_TIP_DISK_BYTES];

    /// A tree without a frontier has zeros in its place. No frontier looks like that, because its
    /// block has a hash.
    fn as_bytes(&self) -> Self::Bytes {
        let mut bytes = [0; RECOVERY_TREE_TIP_DISK_BYTES];
        let (height, rest) = bytes.split_at_mut(HEIGHT_DISK_BYTES);
        let (hash, frontier) = rest.split_at_mut(32);
        height.copy_from_slice(&self.height.as_bytes());
        hash.copy_from_slice(&self.hash.as_bytes());
        if let Some(root) = &self.frontier {
            frontier.copy_from_slice(&root.as_bytes());
        }
        bytes
    }
}

impl FromDisk for RecoveryTreeTip {
    fn from_bytes(bytes: impl AsRef<[u8]>) -> Self {
        let (height, rest) = bytes.as_ref().split_at(HEIGHT_DISK_BYTES);
        let (hash, frontier) = rest.split_at(32);
        Self {
            height: Height::from_bytes(height),
            hash: block::Hash::from_bytes(hash),
            frontier: (frontier != [0; RECOVERY_ROOT_DISK_BYTES])
                .then(|| RecoveryRoot::from_bytes(frontier)),
        }
    }
}

/// A recovery tree at the end of the last block that it holds.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveryTreeWithTip<P: RecoveryPool, const DEPTH: u8> {
    /// The last block that the tree holds.
    pub tip: RecoveryTreeTip,
    /// The tree.
    pub tree: RecoveryTree<P, DEPTH>,
}

impl<P: RecoveryPool, const DEPTH: u8> RecoveryTreeWithTip<P, DEPTH> {
    /// Encodes the tree and its last block for storage, after the name of the tree construction.
    pub fn to_bytes(&self) -> Vec<u8> {
        [
            RECOVERY_TREE_CONSTRUCTION.as_bytes(),
            &self.tip.as_bytes(),
            &self.tree.to_bytes(),
        ]
        .concat()
    }

    /// Decodes what [`Self::to_bytes`] encoded, or returns `None` if the bytes are damaged or have the
    /// name of another tree construction.
    ///
    /// This is not [`FromDisk`], which can't fail: a damaged tree must not stop the node.
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let (tip, tree) = bytes
            .strip_prefix(RECOVERY_TREE_CONSTRUCTION.as_bytes())?
            .split_at_checked(RECOVERY_TREE_TIP_DISK_BYTES)?;
        Some(Self {
            tip: RecoveryTreeTip::from_bytes(tip),
            tree: RecoveryTree::from_bytes(tree).ok()?,
        })
    }
}

impl IntoDisk for recovery_tree::Node<recovery_tree::Ironwood> {
    type Bytes = [u8; 32];

    fn as_bytes(&self) -> Self::Bytes {
        self.to_bytes()
    }
}

impl FromDisk for recovery_tree::Node<recovery_tree::Ironwood> {
    fn from_bytes(bytes: impl AsRef<[u8]>) -> Self {
        Self::from_bytes(
            bytes
                .as_ref()
                .try_into()
                .expect("a stored recovery tree root has 32 bytes"),
        )
    }
}

impl IntoDisk for sapling_crypto::Node {
    type Bytes = Vec<u8>;

    fn as_bytes(&self) -> Self::Bytes {
        self.to_bytes().to_vec()
    }
}

impl IntoDisk for orchard::tree::Node {
    type Bytes = Vec<u8>;

    fn as_bytes(&self) -> Self::Bytes {
        self.to_repr().to_vec()
    }
}

impl<Root: IntoDisk<Bytes = Vec<u8>>> IntoDisk for NoteCommitmentSubtreeData<Root> {
    type Bytes = Vec<u8>;

    fn as_bytes(&self) -> Self::Bytes {
        [self.end_height.as_bytes().to_vec(), self.root.as_bytes()].concat()
    }
}

impl FromDisk for sapling_crypto::Node {
    fn from_bytes(bytes: impl AsRef<[u8]>) -> Self {
        Self::from_bytes(
            bytes
                .as_ref()
                .try_into()
                .expect("trusted data should be 32 bytes"),
        )
        .expect("trusted data should deserialize successfully")
    }
}

impl FromDisk for orchard::tree::Node {
    fn from_bytes(bytes: impl AsRef<[u8]>) -> Self {
        Self::try_from(bytes.as_ref()).expect("trusted data should deserialize successfully")
    }
}

impl<Node: FromDisk> FromDisk for NoteCommitmentSubtreeData<Node> {
    fn from_bytes(disk_bytes: impl AsRef<[u8]>) -> Self {
        let (height_bytes, node_bytes) = disk_bytes.as_ref().split_at(HEIGHT_DISK_BYTES);
        Self::new(
            Height::from_bytes(height_bytes),
            Node::from_bytes(node_bytes),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commitment_roots_reject_legacy_short_rows() {
        assert!(
            std::panic::catch_unwind(|| CommitmentRootsByHeight::from_bytes([0u8; 64])).is_err(),
            "pre-auth-data rows must not decode"
        );
        assert!(
            std::panic::catch_unwind(|| CommitmentRootsByHeight::from_bytes([0u8; 96])).is_err(),
            "pre-Ironwood/count rows must not decode"
        );
    }

    #[test]
    fn recovery_tree_rows_have_a_fixed_order() {
        let hash: [u8; 32] = std::array::from_fn(|index| {
            u8::try_from(index).expect("an index below 32 fits in a byte")
        });
        let from_activation = RecoveryTreeTip {
            height: Height(0x0a_0b_0c),
            hash: block::Hash(hash),
            frontier: None,
        };
        let from_frontier = RecoveryTreeTip {
            frontier: Some(RecoveryRoot {
                height: Height(0x01_02_03),
                hash: block::Hash([4; 32]),
                notes: 0x0506,
                root: Some([7; 32]),
            }),
            ..from_activation
        };
        let from_empty_frontier = RecoveryTreeTip {
            frontier: Some(RecoveryRoot {
                height: Height(0x01_02_03),
                hash: block::Hash([4; 32]),
                notes: 0,
                root: None,
            }),
            ..from_activation
        };
        let block = [&[0x0a, 0x0b, 0x0c][..], &hash].concat();
        let frontier = [
            &[1, 2, 3][..],
            &[4; 32],
            &[0, 0, 0, 0, 0, 0, 5, 6],
            &[7; 32],
        ]
        .concat();

        for (tip, bytes) in [
            (from_activation, [&block[..], &[0; 75]].concat()),
            (from_frontier, [&block[..], &frontier].concat()),
            // Without notes there is no root, and zeros take its place.
            (
                from_empty_frontier,
                [&block[..], &frontier[..35], &[0; 40]].concat(),
            ),
        ] {
            assert_eq!(tip.as_bytes()[..], bytes);
            assert_eq!(RecoveryTreeTip::from_bytes(&bytes), tip);

            let mut tree = recovery_tree::OrchardRecoveryTree::default();
            tree.append(&[[1; 148], [2; 148], [3; 148]])
                .expect("three notes fit");
            let stored = RecoveryTreeWithTip { tip, tree };
            let name = RECOVERY_TREE_CONSTRUCTION.as_bytes().to_vec();
            let bytes = [name, bytes, stored.tree.to_bytes()].concat();
            assert_eq!(stored.to_bytes(), bytes);
            for len in 0..bytes.len() {
                let decoded =
                    RecoveryTreeWithTip::<recovery_tree::Orchard, 27>::from_bytes(&bytes[..len]);
                assert_eq!(decoded, None, "{len} bytes");
            }
            assert_eq!(RecoveryTreeWithTip::from_bytes(&bytes), Some(stored));
            let mut other_construction = bytes;
            other_construction[0] ^= 1;
            let decoded =
                RecoveryTreeWithTip::<recovery_tree::Orchard, 27>::from_bytes(&other_construction);
            assert_eq!(decoded, None);
        }
    }
}

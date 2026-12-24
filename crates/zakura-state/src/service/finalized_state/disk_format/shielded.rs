//! Shielded transfer serialization formats for finalized data.
//!
//! # Correctness
//!
//! [`crate::constants::state_database_format_version_in_code()`] must be incremented
//! each time the database format (column, serialization, etc) changes.

use zakura_chain::{
    block::{self, merkle::AuthDataRoot, Height},
    ironwood, orchard,
    recovery_tree::{self, IronwoodRecoveryTree},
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

/// The last block that a recovery tree holds.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct RecoveryTreeTip {
    /// The height of the block.
    pub height: Height,
    /// The hash of the block, which ties the tree to one chain.
    pub hash: block::Hash,
}

impl IntoDisk for RecoveryTreeTip {
    type Bytes = [u8; HEIGHT_DISK_BYTES + 32];

    fn as_bytes(&self) -> Self::Bytes {
        let mut bytes = [0; HEIGHT_DISK_BYTES + 32];
        let (height, hash) = bytes.split_at_mut(HEIGHT_DISK_BYTES);
        height.copy_from_slice(&self.height.as_bytes());
        hash.copy_from_slice(&self.hash.as_bytes());
        bytes
    }
}

impl FromDisk for RecoveryTreeTip {
    fn from_bytes(bytes: impl AsRef<[u8]>) -> Self {
        let (height, hash) = bytes.as_ref().split_at(HEIGHT_DISK_BYTES);
        Self {
            height: Height::from_bytes(height),
            hash: block::Hash::from_bytes(hash),
        }
    }
}

impl IntoDisk for IronwoodRecoveryTree {
    type Bytes = Vec<u8>;

    fn as_bytes(&self) -> Self::Bytes {
        self.to_bytes()
    }
}

impl FromDisk for IronwoodRecoveryTree {
    fn from_bytes(bytes: impl AsRef<[u8]>) -> Self {
        Self::from_bytes(bytes.as_ref())
            .expect("deserialization format should match the serialization format used by IntoDisk")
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
    fn recovery_tree_tip_is_the_height_then_the_hash() {
        let hash: [u8; 32] = std::array::from_fn(|index| {
            u8::try_from(index).expect("an index below 32 fits in a byte")
        });
        let tip = RecoveryTreeTip {
            height: Height(0x0a_0b_0c),
            hash: block::Hash(hash),
        };
        let bytes = [&[0x0a, 0x0b, 0x0c][..], &hash].concat();

        assert_eq!(tip.as_bytes()[..], bytes);
        assert_eq!(RecoveryTreeTip::from_bytes(bytes), tip);
    }
}

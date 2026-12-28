//! Types and functions for note commitment tree RPCs.

use derive_new::new;
use getset::{CopyGetters, Getters};
use zakura_chain::{
    block::Hash,
    block::Height,
    parameters::RecoveryRoot,
    recovery_tree::{RecoveryPool, RecoveryTree},
    subtree::{NoteCommitmentSubtreeData, NoteCommitmentSubtreeIndex},
};

/// A subtree data type that can hold Sapling, Orchard, or Ironwood subtree roots.
pub type SubtreeRpcData = NoteCommitmentSubtreeData<String>;

/// Response to a `z_getsubtreesbyindex` RPC request.
///
/// Contains the shielded pool label, the index of the first subtree in the
/// list, and a list of subtree roots and end heights.
#[derive(
    Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters, new,
)]
pub struct GetSubtreesByIndexResponse {
    /// The shielded pool to which the subtrees belong.
    //
    // TODO: consider an enum with a string conversion?
    #[getset(get = "pub")]
    pub(crate) pool: String,

    /// The index of the first subtree.
    #[getset(get_copy = "pub")]
    pub(crate) start_index: NoteCommitmentSubtreeIndex,

    /// A sequential list of complete subtrees, in `index` order.
    ///
    /// The generic subtree root type is a hex-encoded shielded subtree root
    /// string.
    //
    // TODO: is this needed?
    //#[serde(skip_serializing_if = "Vec::is_empty")]
    #[getset(get = "pub")]
    pub(crate) subtrees: Vec<SubtreeRpcData>,
}

impl Default for GetSubtreesByIndexResponse {
    fn default() -> Self {
        Self {
            pool: "sapling | orchard | ironwood".to_string(),
            start_index: NoteCommitmentSubtreeIndex(u16::default()),
            subtrees: vec![],
        }
    }
}

/// Response to a `z_gettreestate` RPC request.
///
/// Contains hex-encoded shielded note commitment trees and their corresponding
/// [`struct@Hash`], [`Height`], and block time.
///
/// The format of the serialized trees represents `CommitmentTree`s from the crate
/// `incrementalmerkletree` and not `Frontier`s from the same crate, even though `zakurad`'s
/// `NoteCommitmentTree`s are implemented using `Frontier`s. Zebra follows the former format to stay
/// consistent with `zcashd`'s RPCs.
///
/// The formats are semantically equivalent. The difference is that in `Frontier`s, the vector of
/// ommers is dense (we know where the gaps are from the position of the leaf in the overall tree);
/// whereas in `CommitmentTree`, the vector of ommers is sparse with [`None`] values in the gaps.
///
/// The dense format might be used in future RPCs.
///
/// When Ironwood tree state is not available for the requested block, the
/// `ironwood` field contains empty commitments, matching the Sapling and
/// Orchard fields before their activation heights.
#[derive(
    Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters, new,
)]
pub struct GetTreestateResponse {
    /// The block hash corresponding to the treestate, hex-encoded.
    #[serde(with = "hex")]
    #[getset(get_copy = "pub")]
    hash: Hash,

    /// The block height corresponding to the treestate, numeric.
    #[getset(get_copy = "pub")]
    height: Height,

    /// Unix time when the block corresponding to the treestate was mined,
    /// numeric.
    ///
    /// UTC seconds since the Unix 1970-01-01 epoch.
    #[getset(get_copy = "pub")]
    time: u32,

    /// A treestate containing a Sprout note commitment tree, hex-encoded. Zebra
    /// does not support returning it; but the field is here to enable parsing
    /// responses from other implementations.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[getset(get = "pub")]
    sprout: Option<Treestate>,

    /// A treestate containing a Sapling note commitment tree, hex-encoded.
    #[getset(get = "pub")]
    sapling: Treestate,

    /// A treestate containing an Orchard note commitment tree, hex-encoded.
    #[getset(get = "pub")]
    orchard: Treestate,

    /// A treestate containing an Ironwood note commitment tree, hex-encoded.
    /// Contains empty commitments unless Ironwood tree state is available.
    #[serde(default)]
    #[getset(get = "pub")]
    ironwood: Treestate,
}

impl Default for GetTreestateResponse {
    fn default() -> Self {
        Self {
            hash: Hash([0; 32]),
            height: Height::MIN,
            time: Default::default(),
            sprout: Default::default(),
            sapling: Default::default(),
            orchard: Default::default(),
            ironwood: Default::default(),
        }
    }
}

/// Response to a `z_getrecoverytreestate` RPC request.
///
/// Contains the post-quantum recovery trees at the end of a block. A pool is left out if this node
/// does not have its tree at this block.
#[derive(
    Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters, new,
)]
pub struct GetRecoveryTreestateResponse {
    /// The block hash, hex-encoded.
    #[serde(with = "hex")]
    #[getset(get_copy = "pub")]
    hash: Hash,

    /// The block height, numeric.
    #[getset(get_copy = "pub")]
    height: Height,

    /// The Sapling root and size from the tree's last block on, without a frontier. A pinned root
    /// requires a finalized block. Without a pin, the node replays the selected chain, so a reorg
    /// can change the result.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[getset(get = "pub")]
    sapling: Option<RecoveryTreestate>,

    /// The complete Orchard tree, from the end of the block before recovery activates on, also when that
    /// block is not final.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[getset(get = "pub")]
    orchard: Option<RecoveryTreestate>,

    /// The Ironwood tree at the end of this block.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[getset(get = "pub")]
    ironwood: Option<RecoveryTreestate>,
}

impl GetRecoveryTreestateResponse {
    /// Returns the response for `trees`, or `None` if the node has none of them.
    pub(crate) fn from_state(trees: &zakura_state::RecoveryTreeState) -> Option<Self> {
        if trees.sapling.is_none() && trees.orchard.is_none() && trees.ironwood.is_none() {
            return None;
        }
        Some(Self {
            hash: trees.hash,
            height: trees.height,
            sapling: trees.sapling.as_ref().map(RecoveryTreestate::from_root),
            orchard: trees.orchard.as_ref().map(RecoveryTreestate::from_tree),
            ironwood: trees.ironwood.as_ref().map(RecoveryTreestate::from_tree),
        })
    }
}

impl Default for GetRecoveryTreestateResponse {
    fn default() -> Self {
        Self {
            hash: Hash([0; 32]),
            height: Height::MIN,
            sapling: None,
            orchard: None,
            ironwood: None,
        }
    }
}

/// The recovery tree of one pool in the `z_getrecoverytreestate` RPC response.
#[derive(
    Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize, Getters, CopyGetters, new,
)]
pub struct RecoveryTreestate {
    /// The root, hex-encoded in the byte order of the hash. A tree without notes has none.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "super::hex_serde::serialize_option",
        deserialize_with = "super::hex_serde::deserialize_option"
    )]
    #[getset(get = "pub")]
    root: Option<Vec<u8>>,

    /// The number of notes in the tree, numeric.
    #[getset(get_copy = "pub")]
    size: u64,

    /// What is needed to append more notes, hex-encoded. This is the format that
    /// `docs/design/pq-recovery-trees.md` specifies, not the one that `z_gettreestate` uses. The
    /// Sapling pool has none.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "super::hex_serde::serialize_option",
        deserialize_with = "super::hex_serde::deserialize_option"
    )]
    #[getset(get = "pub")]
    frontier: Option<Vec<u8>>,
}

impl RecoveryTreestate {
    fn from_tree<P: RecoveryPool, const DEPTH: u8>(tree: &RecoveryTree<P, DEPTH>) -> Self {
        Self {
            root: tree.root().map(|root| root.to_bytes().to_vec()),
            size: tree.size(),
            frontier: Some(tree.to_bytes()),
        }
    }

    fn from_root(end: &RecoveryRoot) -> Self {
        Self {
            root: end.root.map(|root| root.to_vec()),
            size: end.notes,
            frontier: None,
        }
    }
}

/// A treestate that is included in the [`z_gettreestate`][1] RPC response.
///
/// [1]: https://zcash.github.io/rpc/z_gettreestate.html
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize, Getters, new)]
pub struct Treestate {
    /// Contains a shielded serialized note commitment tree,
    /// hex-encoded.
    #[getset(get = "pub")]
    commitments: Commitments,
}

impl Default for Treestate {
    fn default() -> Self {
        Self {
            commitments: Commitments {
                final_root: None,
                final_state: None,
            },
        }
    }
}

/// A wrapper that contains a shielded note commitment tree.
///
/// `finalRoot` and `finalState` are omitted when a specific tree state is not
/// available.
///
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize, Getters, new)]
pub struct Commitments {
    /// Shielded serialized note commitment tree root, hex-encoded.
    #[serde(
        default,
        serialize_with = "super::hex_serde::serialize_option",
        deserialize_with = "super::hex_serde::deserialize_option"
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(rename = "finalRoot")]
    #[getset(get = "pub")]
    final_root: Option<Vec<u8>>,
    /// Shielded serialized note commitment tree, hex-encoded.
    #[serde(
        default,
        serialize_with = "super::hex_serde::serialize_option",
        deserialize_with = "super::hex_serde::deserialize_option"
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(rename = "finalState")]
    #[getset(get = "pub")]
    final_state: Option<Vec<u8>>,
}

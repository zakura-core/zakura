//! Tests for the post-quantum recovery trees.

use std::sync::Arc;

use proptest::prelude::*;

use crate::{
    block::Block,
    parameters::{Network, NetworkUpgrade::Nu6_3},
    sapling::OutputInTransactionV4,
    serialization::{ZcashDeserializeInto, ZcashSerialize},
    shielded_pool::ShieldedPool,
    transaction::{arbitrary::v5_transactions, LockTime},
};

use super::*;

/// Decodes a hash from the specification.
fn digest(hex: &str) -> [u8; HASH_LEN] {
    hex::decode(hex)
        .expect("the vector is hex")
        .try_into()
        .expect("the vector is one hash")
}

/// Computes a root by hashing every level of the tree, with the personalizations written out.
fn reference_root(tag: &[u8; 4], depth: u8, leaves: &[impl AsRef<[u8]>]) -> [u8; HASH_LEN] {
    let hash = |kind: &[u8], input: &[u8]| -> [u8; HASH_LEN] {
        *blake2s_simd::Params::new()
            .personal(&[&tag[..], kind].concat())
            .hash(input)
            .as_array()
    };

    let mut empty = hash(b"Empt", &[]);
    let mut nodes: Vec<_> = leaves
        .iter()
        .map(|leaf| hash(b"Leaf", leaf.as_ref()))
        .collect();

    for level in 0..depth {
        let kind = [b'N', b'o', b'd', level];
        nodes = nodes
            .chunks(2)
            .map(|pair| {
                let right = pair.get(1).unwrap_or(&empty);
                hash(&kind, &[&pair[0][..], &right[..]].concat())
            })
            .collect();
        empty = hash(&kind, &[empty, empty].concat());
    }

    nodes.first().copied().unwrap_or(empty)
}

/// The five leaves of the specification's vectors. Every byte of leaf `i` is `i`.
fn five_leaves<const LEN: usize>() -> [[u8; LEN]; 5] {
    [1, 2, 3, 4, 5].map(|byte| [byte; LEN])
}

/// Checks a tree against the specification's vectors.
fn check_vectors<P: RecoveryPool, const DEPTH: u8>(
    leaves: &[P::Leaf],
    empty_leaf: &str,
    empty_root: &str,
    root: &str,
) {
    let mut tree = RecoveryTree::<P, DEPTH>::default();
    assert_eq!(Node::<P>::empty_leaf().to_bytes(), digest(empty_leaf));
    assert_eq!(tree.root().to_bytes(), digest(empty_root));

    tree.append(leaves).expect("the leaves fit");
    assert_eq!(tree.root().to_bytes(), digest(root));
}

#[test]
fn sapling_matches_specification_vectors() {
    check_vectors::<Sapling, CLOSED_POOL_DEPTH>(
        &five_leaves(),
        "d2383767e5ae86d57673471bf7ebf154b4b122b1c4786791979c64d057a66997",
        "fd9acedd92e1a5837d02e6cd1747eb3b344ae7ba009c9c55519598502245a67d",
        "07248ef38bc847654a00dcd1baef9c1dea77ac07a0328130e0860443e9e366a8",
    );
}

#[test]
fn orchard_matches_specification_vectors() {
    check_vectors::<Orchard, CLOSED_POOL_DEPTH>(
        &five_leaves(),
        "2316c764dcce05c16fe333d819769eed9f5ee9c09fb6856f38ce70c07af1eb2c",
        "8ea89b2f9b9659de1c540e3f4ca63663646d347922f9478de3ca0523c8397117",
        "254521b173de6bfd9675ca03412f9a22f5a3ecde1c27e3d95754656e956cef54",
    );
}

#[test]
fn ironwood_matches_specification_vectors() {
    let empty_leaf = "85ea2dd1bbd917791b7b431dc34cc87755ec23feb0f2a340a1c32d30a1e8f79b";
    let empty_root = "19c1e0a1e4c400958e0fb00d966678e4df13fb8b0fc1b1aad21245fa5ee3a0fc";

    check_vectors::<Ironwood, IRONWOOD_DEPTH>(
        &five_leaves(),
        empty_leaf,
        empty_root,
        "2c02a45e458c422a410f18f81387da55d090b54054defc7aee239bc28db6f11f",
    );

    // The recovery circuit's own vector: one leaf that holds the bytes 0 to 63.
    let leaf = std::array::from_fn(|index| u8::try_from(index).expect("the index is below 64"));
    assert_eq!(
        Node::<Ironwood>::leaf(&leaf).to_bytes(),
        digest("8f587669c6727ac1e4172ffb92f33d939f29b58b5b6eef894dc9dbceb035aa51"),
    );
    check_vectors::<Ironwood, IRONWOOD_DEPTH>(
        &[leaf],
        empty_leaf,
        empty_root,
        "cb5686c60a828ed647b6b3d00821bfb6acfcb81e59c861f1cf06296838b30b91",
    );
}

/// Every block in the test vectors of both public networks.
fn test_blocks() -> impl Iterator<Item = Block> {
    Network::iter().flat_map(|network| {
        network
            .block_iter()
            .map(|(_height, bytes)| {
                bytes
                    .zcash_deserialize_into()
                    .expect("the test block deserializes")
            })
            .collect::<Vec<Block>>()
    })
}

/// Compare bytes, including ordering and duplicates, against the full transaction decoder.
fn check_recovery_read(transaction: &Transaction) {
    let bytes = transaction
        .zcash_serialize_to_vec()
        .expect("a vector is writable");
    let mut actual = RecoveryLeaves::default();
    actual
        .read_transaction(&bytes, &ShieldedPool::ALL)
        .expect("valid stored transaction");
    assert_eq!(
        actual.sapling,
        Sapling::leaves(transaction).collect::<Vec<_>>()
    );
    assert_eq!(
        actual.orchard,
        Orchard::leaves(transaction).collect::<Vec<_>>()
    );
    assert_eq!(
        actual.ironwood,
        Ironwood::leaves(transaction).collect::<Vec<_>>()
    );
}

#[test]
fn recovery_reader_matches_transaction_leaves() {
    let _init_guard = zakura_test::init();
    for block in test_blocks() {
        for transaction in block.transactions {
            check_recovery_read(&transaction);
        }
    }
}

#[test]
fn recovery_reader_checks_unselected_bundles_before_appending() {
    let _init_guard = zakura_test::init();
    let bundle = Network::iter()
        .flat_map(|network| v5_transactions(network.block_iter()))
        .find_map(|tx| tx.orchard_shielded_data().cloned())
        .expect("a test transaction contains Orchard actions");
    let tx = Transaction::V6 {
        network_upgrade: Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: crate::block::Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: Some(Box::new(bundle.clone())),
        ironwood_shielded_data: Some(bundle),
    };
    check_recovery_read(&tx);
    let mut bytes = tx.zcash_serialize_to_vec().expect("a vector is writable");
    let mut leaves = RecoveryLeaves::default();
    let pools = &[ShieldedPool::Orchard];
    leaves.read_transaction(&bytes, pools).expect("valid V6");
    let expected = Orchard::leaves(&tx).collect::<Vec<_>>();
    assert!(!expected.is_empty());
    // Truncate the unselected Ironwood signature after all the Orchard leaves.
    assert!(leaves
        .read_transaction(&bytes[..bytes.len() - 1], pools)
        .is_err());
    bytes.push(0);
    assert!(leaves.read_transaction(&bytes, pools).is_err());
    bytes.pop();
    // Corrupt the version group ID while keeping the V6 header.
    bytes[4] ^= 1;
    assert!(leaves.read_transaction(&bytes, pools).is_err());
    assert_eq!(leaves.orchard, expected);
    assert!(leaves.ironwood.is_empty() && leaves.sapling.is_empty());
}

/// Checks that a tree holds the notes of the test blocks, given how to read a transaction's
/// leaves from its serialized outputs.
fn check_test_blocks<P, const DEPTH: u8>(
    commitment_count: impl Fn(&Block) -> usize,
    serialized_leaves: impl Fn(&Transaction) -> Vec<Vec<u8>>,
) where
    P: RecoveryPool,
{
    let mut tree = RecoveryTree::<P, DEPTH>::default();
    let mut expected = Vec::new();

    for block in test_blocks() {
        let added = tree.append_block(&block).expect("the notes fit");
        assert_eq!(
            usize::try_from(added).expect("the count is small"),
            commitment_count(&block),
            "the recovery tree and the note commitment tree grow by the same amount"
        );
        expected.extend(
            block
                .transactions
                .iter()
                .flat_map(|tx| serialized_leaves(tx)),
        );
    }

    assert!(expected.len() > 1, "the test blocks create several notes");
    assert_eq!(tree.size(), expected.len() as u64);
    assert_eq!(
        tree.root().to_bytes(),
        reference_root(&P::TAG, DEPTH, &expected)
    );
}

#[test]
fn sapling_leaves_match_serialized_outputs() {
    let _init_guard = zakura_test::init();

    check_test_blocks::<Sapling, CLOSED_POOL_DEPTH>(
        |block| block.sapling_note_commitments().count(),
        |transaction| {
            transaction
                .sapling_outputs()
                .map(|output| {
                    let bytes = OutputInTransactionV4(output.clone())
                        .zcash_serialize_to_vec()
                        .expect("serializing to a vector succeeds");
                    // `cv` takes 32 bytes, then come `cmu`, `ephemeralKey` and `encCiphertext`.
                    bytes[32..148].to_vec()
                })
                .collect()
        },
    );
}

#[test]
fn orchard_leaves_match_serialized_actions() {
    let _init_guard = zakura_test::init();

    check_test_blocks::<Orchard, CLOSED_POOL_DEPTH>(
        |block| block.orchard_note_commitments().count(),
        |transaction| {
            transaction
                .orchard_actions()
                .map(|action| {
                    let bytes = action
                        .zcash_serialize_to_vec()
                        .expect("serializing to a vector succeeds");
                    // `cv`, `nullifier` and `rk` take 32 bytes each, then come `cmx`,
                    // `ephemeralKey` and `encCiphertext`.
                    bytes[96..212].to_vec()
                })
                .collect()
        },
    );
}

/// Ironwood leaves hold each Action's commitment and nullifier, and Orchard and Ironwood
/// Actions in one transaction go to their own trees.
#[test]
fn ironwood_leaves_match_serialized_actions() {
    let _init_guard = zakura_test::init();

    let bundles: Vec<_> = Network::iter()
        .flat_map(|network| v5_transactions(network.block_iter()))
        .filter_map(|transaction| transaction.orchard_shielded_data().cloned())
        .collect();
    let orchard_data = bundles.first().expect("a test vector has Orchard data");
    let ironwood_data = bundles.last().expect("a test vector has Orchard data");
    assert_ne!(orchard_data, ironwood_data, "the bundles are different");

    // Ironwood bundles have the same encoding as Orchard bundles.
    let transaction = Transaction::V6 {
        network_upgrade: Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: crate::block::Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: Some(Box::new(orchard_data.clone())),
        ironwood_shielded_data: Some(ironwood_data.clone()),
    };
    let mut block = test_blocks().next().expect("there is a test block");
    block.transactions = vec![Arc::new(transaction.clone()), Arc::new(transaction)];

    // Both transactions in the block have the same Actions.
    let serialized_actions = |data: &crate::orchard::ShieldedData| -> Vec<Vec<u8>> {
        data.actions()
            .chain(data.actions())
            .map(|action| {
                action
                    .zcash_serialize_to_vec()
                    .expect("serializing to a vector succeeds")
            })
            .collect()
    };
    // `cv`, `nullifier`, `rk` and `cmx` take 32 bytes each, then come `ephemeralKey` and
    // `encCiphertext`.
    let ironwood_leaves: Vec<_> = serialized_actions(ironwood_data)
        .iter()
        .map(|bytes| [&bytes[96..128], &bytes[32..64]].concat())
        .collect();
    let orchard_leaves: Vec<_> = serialized_actions(orchard_data)
        .iter()
        .map(|bytes| bytes[96..212].to_vec())
        .collect();

    let mut ironwood_tree = IronwoodRecoveryTree::default();
    assert_eq!(
        ironwood_tree.append_block(&block),
        Ok(ironwood_leaves.len() as u64)
    );
    assert_eq!(
        ironwood_tree.root().to_bytes(),
        reference_root(b"IRW1", IRONWOOD_DEPTH, &ironwood_leaves)
    );

    let mut orchard_tree = OrchardRecoveryTree::default();
    assert_eq!(
        orchard_tree.append_block(&block),
        Ok(orchard_leaves.len() as u64)
    );
    assert_eq!(
        orchard_tree.root().to_bytes(),
        reference_root(b"STO1", CLOSED_POOL_DEPTH, &orchard_leaves)
    );
}

/// The path of every note leads to the root, at every later size of the tree.
#[test]
fn witnesses_follow_the_root_as_the_tree_grows() {
    let leaves: Vec<_> = (0..8).map(|byte| [byte; IRONWOOD_LEAF_LEN]).collect();
    let mut tree = RecoveryTree::<Ironwood, 3>::default();
    let mut witnesses = Vec::new();
    assert!(tree.witness_last().is_none(), "an empty tree has no notes");

    for leaf in leaves.chunks(1) {
        tree.append(leaf).expect("eight leaves fit");
        for witness in &mut witnesses {
            RecoveryWitness::append(witness, leaf);
        }
        witnesses.push(tree.witness_last().expect("the tree has a leaf"));

        for (position, (witness, leaf)) in witnesses.iter().zip(&leaves).enumerate() {
            let path = witness.path();
            assert_eq!(u64::from(path.position()), position as u64);
            assert_eq!(path.path_elems().len(), 3);
            assert_eq!(path.root(Node::leaf(leaf)), tree.root());
        }
    }
}

#[test]
fn full_tree_rejects_notes_and_stays_unchanged() {
    let leaf = |byte| [byte; IRONWOOD_LEAF_LEN];
    let mut tree = RecoveryTree::<Ironwood, 2>::default();

    tree.append(&[leaf(0), leaf(1), leaf(2)])
        .expect("three leaves fit in a tree of four");
    let before = tree.clone();
    assert_eq!(
        tree.append(&[leaf(3), leaf(4)]),
        Err(RecoveryTreeError::Full { size: 3, added: 2 })
    );
    assert_eq!(tree, before, "a batch that does not fit adds nothing");

    tree.append(&[leaf(3)]).expect("the fourth leaf fits");
    assert_eq!(
        tree.root().to_bytes(),
        reference_root(b"IRW1", 2, &[leaf(0), leaf(1), leaf(2), leaf(3)])
    );
    assert_eq!(
        tree.append(&[leaf(4)]),
        Err(RecoveryTreeError::Full { size: 4, added: 1 })
    );
    assert_eq!(tree.append(&[]), Ok(0), "a full tree accepts no notes");
    assert_eq!(
        RecoveryTree::<Ironwood, 2>::from_bytes(&tree.to_bytes()),
        Ok(tree),
        "a full tree can be stored"
    );
}

/// The stored form is the note count, the last leaf, and then the complete subtrees to its left,
/// from the smallest to the largest.
#[test]
fn stored_bytes_have_a_fixed_order() {
    type Tree = RecoveryTree<Ironwood, 4>;

    let leaves = [0, 1, 2, 3].map(|byte| [byte; IRONWOOD_LEAF_LEN]);
    let mut tree = Tree::default();
    tree.append(&leaves).expect("the leaves fit");

    let [first, second, third, last] = leaves.map(|leaf| Node::<Ironwood>::leaf(&leaf));
    let first_pair = Node::combine(Level::from(0), &first, &second);
    let expected = [
        &[4, 0, 0, 0, 0, 0, 0, 0][..],
        &last.to_bytes(),
        &third.to_bytes(),
        &first_pair.to_bytes(),
    ]
    .concat();

    assert_eq!(tree.to_bytes(), expected);
    assert_eq!(Tree::from_bytes(&expected), Ok(tree));
}

#[test]
fn decoding_rejects_malformed_trees() {
    type Tree = RecoveryTree<Ironwood, 4>;

    let mut tree = Tree::default();
    tree.append(&[[7; IRONWOOD_LEAF_LEN]; 6])
        .expect("six leaves fit in a tree of sixteen");
    let bytes = tree.to_bytes();
    assert_eq!(Tree::from_bytes(&bytes), Ok(tree));

    let wrong_node_count = |expected_ommers| {
        Err(RecoveryTreeDecodeError::Frontier(
            FrontierError::PositionMismatch { expected_ommers },
        ))
    };

    // Six notes need the last leaf and two complete subtrees, of four notes and of one.
    let whole_nodes = [8 + HASH_LEN, 8 + 2 * HASH_LEN];
    for length in 0..bytes.len() {
        let expected = if whole_nodes.contains(&length) {
            wrong_node_count(2)
        } else {
            Err(RecoveryTreeDecodeError::Length(length))
        };
        assert_eq!(
            Tree::from_bytes(&bytes[..length]),
            expected,
            "a truncated tree is rejected"
        );
    }

    let mut extra_node = bytes.clone();
    extra_node.extend([0; HASH_LEN]);
    assert_eq!(Tree::from_bytes(&extra_node), wrong_node_count(2));

    let mut empty_with_node = 0u64.to_le_bytes().to_vec();
    empty_with_node.extend([0; HASH_LEN]);
    assert_eq!(
        Tree::from_bytes(&empty_with_node),
        Err(RecoveryTreeDecodeError::Length(empty_with_node.len()))
    );

    let with_size = |size: u64| [&size.to_le_bytes()[..], &bytes[8..]].concat();
    assert_eq!(
        Tree::from_bytes(&with_size(18)),
        Err(RecoveryTreeDecodeError::Frontier(
            FrontierError::MaxDepthExceeded { depth: 5 }
        )),
        "18 notes need as many nodes as six, but don't fit in a tree of sixteen"
    );
    assert_eq!(Tree::from_bytes(&with_size(u64::MAX)), wrong_node_count(63));
}

proptest! {
    /// However the leaves are split into batches, and wherever the tree is stored and loaded
    /// again, the root is the root of the whole tree.
    #[test]
    fn batches_and_storage_do_not_change_the_root(
        batches in prop::collection::vec(
            prop::collection::vec(any::<[u8; 32]>(), 0..12),
            0..12,
        ),
    ) {
        let mut tree = SaplingRecoveryTree::default();
        let mut all_leaves = Vec::new();

        for batch in batches {
            let leaves: Vec<_> = batch
                .into_iter()
                .map(|seed| {
                    let mut leaf = [0; CIPHERTEXT_LEAF_LEN];
                    leaf[..32].copy_from_slice(&seed);
                    leaf[CIPHERTEXT_LEAF_LEN - 32..].copy_from_slice(&seed);
                    leaf
                })
                .collect();

            prop_assert_eq!(tree.append(&leaves), Ok(leaves.len() as u64));
            all_leaves.extend(leaves);

            let restored = SaplingRecoveryTree::from_bytes(&tree.to_bytes());
            prop_assert_eq!(restored.as_ref(), Ok(&tree));
            tree = restored.expect("the tree was just compared");

            prop_assert_eq!(
                tree.root().to_bytes(),
                reference_root(b"STS1", CLOSED_POOL_DEPTH, &all_leaves)
            );
        }
    }
}

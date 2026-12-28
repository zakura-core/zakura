//! Tests for the post-quantum recovery trees.

use std::{slice, sync::Arc};

use proptest::prelude::*;

use crate::{
    block::Block,
    parameters::{Network, NetworkUpgrade::Nu6_3},
    sapling::OutputInTransactionV4,
    serialization::{ZcashDeserializeInto, ZcashSerialize},
    transaction::{
        arbitrary::{transaction_to_fake_v5, transactions_from_blocks, v5_transactions},
        LockTime,
    },
};

use super::*;

/// Decodes a hash from the specification.
fn digest(hex: &str) -> [u8; HASH_LEN] {
    hex::decode(hex)
        .expect("the vector is hex")
        .try_into()
        .expect("the vector is one hash")
}

/// Hashes with the salt written out: the layer, and the position of the leftmost leaf below the node.
fn reference_hash(tag: &[u8; 8], layer: u8, leftmost: usize, input: &[u8]) -> [u8; HASH_LEN] {
    let leftmost = u32::try_from(leftmost).expect("a position fits in 32 bits");
    *blake2s_simd::Params::new()
        .personal(tag)
        .salt(&[[layer, 0, 0, 0], leftmost.to_le_bytes()].concat())
        .hash(input)
        .as_array()
}

/// Computes every node of a tree that has leaves, by level. The last level only has the root.
fn reference_levels(
    tag: &[u8; 8],
    depth: u8,
    leaves: &[impl AsRef<[u8]>],
) -> Vec<Vec<[u8; HASH_LEN]>> {
    let leaves = leaves.iter().enumerate();
    let mut levels: Vec<Vec<_>> = vec![leaves
        .map(|(position, leaf)| reference_hash(tag, 0xff, position, leaf.as_ref()))
        .collect()];

    for level in 0..depth {
        let children = &levels[usize::from(level)];
        let parents = children
            .chunks(2)
            .enumerate()
            // A node without a right child hashes its left child alone.
            .map(|(index, pair)| {
                reference_hash(tag, level, (2 * index) << level, pair.as_flattened())
            })
            .collect();
        levels.push(parents);
    }
    levels
}

/// Computes a root by hashing every level of the tree. An empty tree has none.
fn reference_root(tag: &[u8; 8], depth: u8, leaves: &[impl AsRef<[u8]>]) -> Option<[u8; HASH_LEN]> {
    reference_levels(tag, depth, leaves)
        .last()
        .and_then(|root| root.first().copied())
}

/// Returns the bytes of the root of `tree`.
fn root_bytes<P: RecoveryPool, const DEPTH: u8>(
    tree: &RecoveryTree<P, DEPTH>,
) -> Option<[u8; HASH_LEN]> {
    tree.root().map(Node::to_bytes)
}

/// The five leaves of the specification's vectors. Each of the `fields` has a length, and a number that is
/// added to `i` for the byte that it repeats in leaf `i`.
fn five_leaves<const LEN: usize>(fields: &[(usize, u8)]) -> [[u8; LEN]; 5] {
    [1, 2, 3, 4, 5].map(|leaf| {
        let bytes: Vec<_> = fields
            .iter()
            .flat_map(|&(length, added)| vec![leaf + added; length])
            .collect();
        bytes.try_into().expect("the fields fill the leaf")
    })
}

/// Returns leaves that differ from each other. Each one repeats the 4 bytes of its position.
fn numbered_leaves<const LEN: usize>(count: usize) -> Vec<[u8; LEN]> {
    (0..count)
        .map(|position| {
            let position = u32::try_from(position).expect("the tests use few leaves");
            std::array::from_fn(|index| position.to_le_bytes()[index % 4])
        })
        .collect()
}

/// Checks a tree against vectors that were computed with Python's `hashlib`.
///
/// `roots` has the roots of trees with some numbers of [`numbered_leaves`]. `siblings` are the ones
/// of the leaf at position 9 in the tree with 13 leaves. There are none above them. They check
/// [`reference_levels`], which the other tests compare the trees with.
fn check_vectors<P: RecoveryPool<Leaf = [u8; LEN]>, const DEPTH: u8, const LEN: usize>(
    five_leaves: [[u8; LEN]; 5],
    five_leaf_root: &str,
    roots: [(usize, &str); 6],
    siblings: [&str; 4],
) {
    let tree = |leaves: &[[u8; LEN]]| {
        let mut tree = RecoveryTree::<P, DEPTH>::default();
        tree.append(leaves).expect("the leaves fit");
        tree
    };
    assert_eq!(tree(&[]).root(), None, "an empty tree has no root");
    assert_eq!(
        root_bytes(&tree(&five_leaves)),
        Some(digest(five_leaf_root))
    );
    for (size, root) in roots {
        let tree = tree(&numbered_leaves(size));
        assert_eq!(root_bytes(&tree), Some(digest(root)), "{size} leaves");
    }

    let levels = reference_levels(&P::TAG, DEPTH, &numbered_leaves::<LEN>(13));
    for (level, nodes) in levels.iter().take(usize::from(DEPTH)).enumerate() {
        // The sibling of a node has its index with the lowest bit flipped.
        let sibling = nodes.get((9 >> level) ^ 1).copied();
        assert_eq!(
            sibling,
            siblings.get(level).copied().map(digest),
            "level {level}"
        );
    }
}

#[test]
fn sapling_matches_specification_vectors() {
    check_vectors::<Sapling, CLOSED_POOL_DEPTH, _>(
        five_leaves(&[(32, 0), (32, 2), (52, 3)]),
        "506fad05f10acbec9e45d43bf286d7f7c6cbaba4a63f4ebe3bbd85651c9d3961",
        [
            (
                1,
                "af4b21ed9e276a89f4ec2034104ca0acb26a5ab949ae8212553c972d7828c128",
            ),
            (
                2,
                "894dd7025a14072aad225fc31f3569029fa39ee3fbedd4df3f394aa300275e78",
            ),
            (
                3,
                "6a7763c9390e31131db60f6cb63d172f15c4abc0c41a980544fe2b762294b3c8",
            ),
            (
                5,
                "b96cb6389213991b796ec9da97f87f961c7bc849e868c0dc9657605aa71faf6d",
            ),
            (
                8,
                "6c55490f8133e4f7152f587b78b75efae1ee4ea2df1092cbedaeaa460687b7a2",
            ),
            (
                13,
                "b16f3f8fe1fafe2ab55730cb7c3a670f78e2682da55bd51642d2ec4180b17625",
            ),
        ],
        [
            "467c497661dd20e453d9c621bbc097e9c4d7afc3f5fe4011d1616d2aa82e9ba1",
            "8a6c3cc291cb967222d9e9289851662b0d5a093a6501ae5851778c79f907821a",
            "baf297ae36496549f6d6e6234b2bcc373cbecff1221abe6ee4f650dd2d29fcae",
            "4d33ea8dbd8cd9c0bca49b88f634e15d138ed0feb4764b4b8cb6fee9cceb8dc6",
        ],
    );
}

#[test]
fn orchard_matches_specification_vectors() {
    check_vectors::<Orchard, CLOSED_POOL_DEPTH, _>(
        five_leaves(&[(32, 0), (32, 1), (32, 2), (52, 3)]),
        "c5ad5947fcf94b4968fbf3d31b98be3e770653696ef99dbeb00789dda7b4058d",
        [
            (
                1,
                "18a0aba6fe6cb738a40ce2d2a209444ff0016078f637436d270f6e3cd9b82895",
            ),
            (
                2,
                "a55b6eabf26e364b002fed30b251e00a586f9531767e3befa181a7158b2c4a3c",
            ),
            (
                3,
                "810fe8be48226e5321e4d1686e98d829d5f6911a507e85e0d201ba935517cb69",
            ),
            (
                5,
                "2da5ee690f53ca5dc1995c7d28abd0a49c792acdd5c532ec821d500881d3bda5",
            ),
            (
                8,
                "de2602ac58cef2d4c3952d1ef50324eb3ecae0c010de233c3b41563717066eaa",
            ),
            (
                13,
                "444466b072986106297845910519b487446ac67c8109ef4d1cb499c3501923f6",
            ),
        ],
        [
            "011833dc15feb71ae711394c162b0d33e5e03b745a9f76dc083cc0df0b597a6a",
            "0cb14112b80c7b10bac3bce38542f003783bf99ba91ed8cf71e8c175a89e2b5f",
            "7e78eb93b57de9d3c4b895221882f92da397eeb4a4b6784f52e793cf9be522d0",
            "bd475f4bfb0e55ecc32c620eb14699701a9071a45674687541aef79806648c85",
        ],
    );
}

#[test]
fn ironwood_matches_specification_vectors() {
    check_vectors::<Ironwood, IRONWOOD_DEPTH, _>(
        five_leaves(&[(32, 0), (32, 1)]),
        "07995cb335b79d227f2a824345d098fa7d0504373058a5f97e6e75e8636ae76f",
        [
            (
                1,
                "8045ab19549263ba9a2222be924de4271d57e00eedec4069572437acbe621bcb",
            ),
            (
                2,
                "318ca55889b163aafb6d8cc1824fa08cc2096e388d9b96d06c615d47443b34b0",
            ),
            (
                3,
                "ebe002825faa7a6a3855474722fa169c245490175cab1380e4bb5503edd66607",
            ),
            (
                5,
                "3c3cc9c908e1d9609c6342ef2b62c803c8b788dd38dba506634147291b743e98",
            ),
            (
                8,
                "bf662f940a9b67649eefb3c94d880f82b871c73abeb0c41992701ad71b0d261b",
            ),
            (
                13,
                "83f856791d4ea6a8bc4a71c39a7b57feb8f4bdfc928eccda7150e6752c197653",
            ),
        ],
        [
            "6cd45457e7ed7aed0e6fd3ccc48e2f7a3af6c72447e5f80e5c5697581d8b7004",
            "ac662ee46b9441b8ed1ef7186e360e44cbdaa2956747c72d24d90456716c019b",
            "022d1ca27bee349552686f783375fd0dbf9a178d3b66902434d4ce72cd891aa6",
            "fd35ba3f8d7be38ba71d130afaa5d8a42cc14953551f0902b9567299ecd54c8d",
        ],
    );
}

/// Checks the hash of a leaf at position 5 whose bytes count up from 0, so that no two fields are equal.
fn check_leaf_hash<P: RecoveryPool<Leaf = [u8; LEN]>, const LEN: usize>(expected: &str) {
    let leaf = std::array::from_fn(|index| u8::try_from(index).expect("a leaf is short"));
    assert_eq!(Node::<P>::leaf(5, &leaf).to_bytes(), digest(expected));
}

#[test]
fn leaf_hashes_match_specification_vectors() {
    check_leaf_hash::<Sapling, 116>(
        "a0d26b3df33c766144b87d2a00f327d23aadec0bcc2ee1c02d9815dff0424368",
    );
    check_leaf_hash::<Orchard, 148>(
        "395f74fd0a2730cb911e278577bf4de9b907cad28258c2230e1e6d2765e6f08d",
    );
    check_leaf_hash::<Ironwood, 64>(
        "4264a9f7475f85445e1118741e598934c07968ae260787edad918aaaf6731f9f",
    );
}

/// The subtree with the last leaf has the last hash of its level.
#[test]
fn last_subtree_matches_the_full_tree() {
    let mut tree = IronwoodRecoveryTree::default();
    assert_eq!(tree.last_subtree_root(0), None, "there is no last leaf");

    let leaves = numbered_leaves(40);
    for (index, leaf) in leaves.iter().enumerate() {
        tree.append(slice::from_ref(leaf)).expect("one leaf fits");
        let levels = reference_levels(&Ironwood::TAG, IRONWOOD_DEPTH, &leaves[..=index]);
        for (level, hashes) in (0..).zip(&levels) {
            assert_eq!(
                tree.last_subtree_root(level).map(Node::to_bytes),
                hashes.last().copied(),
                "level {level} of a tree whose last leaf is at position {index}"
            );
        }
    }
}

/// The vectors in the tests of the Ironwood recovery circuit, for one leaf with the bytes 0 to 63.
#[test]
fn ironwood_matches_circuit_vectors() {
    let leaf = std::array::from_fn(|index| u8::try_from(index).expect("the index is below 64"));

    let high = Node::<Ironwood>::leaf(0x8123_4567, &leaf);
    assert_eq!(
        high.to_bytes(),
        digest("d6ec819be28e172447557fa3650dec9da22857147fe6bc8ec8134d65b10d2c2d"),
    );
    // A leaf at an odd position is the right child of its parent.
    let parent = Node::parent(
        0,
        0x8123_4567,
        &Node::from_bytes([0; HASH_LEN]),
        Some(&high),
    );
    assert_eq!(
        parent.to_bytes(),
        digest("95711ad8159565d79663a5ad75aca7478a5a3ff43199e6fd23eb5168a041d7ec"),
    );

    let mut tree = IronwoodRecoveryTree::default();
    tree.append(&[leaf]).expect("one leaf fits");
    assert_eq!(
        root_bytes(&tree),
        Some(digest(
            "74e1cbf6dcdb41fae8043b29f7e0a32a6fb4901bfe114e2ce8cce810bb749d32"
        )),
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

/// Each recovery leaf starts with the commitment at the same position in the pool.
fn assert_commitment_order(
    leaves: &[Vec<u8>],
    commitments: impl IntoIterator<Item = [u8; HASH_LEN]>,
) {
    assert!(
        commitments
            .into_iter()
            .eq(leaves.iter().map(|leaf| &leaf[..HASH_LEN])),
        "notes must have the same position in both trees"
    );
}

/// Checks that a tree holds the notes of the test blocks, given how to read a transaction's
/// leaves from its serialized outputs.
fn check_test_blocks<P, const DEPTH: u8>(
    commitments: impl Fn(&Block) -> Vec<[u8; HASH_LEN]>,
    serialized_leaves: impl Fn(&Transaction) -> Vec<Vec<u8>>,
) where
    P: RecoveryPool,
{
    let mut tree = RecoveryTree::<P, DEPTH>::default();
    let mut expected = Vec::new();

    for block in test_blocks() {
        let commitments = commitments(&block);
        let added = tree.append_block(&block).expect("the notes fit");
        assert_eq!(
            usize::try_from(added).expect("the count is small"),
            commitments.len(),
            "the recovery tree and the note commitment tree grow by the same amount"
        );
        let start = expected.len();
        expected.extend(
            block
                .transactions
                .iter()
                .flat_map(|tx| serialized_leaves(tx)),
        );
        assert_commitment_order(&expected[start..], commitments);
    }

    assert!(expected.len() > 1, "the test blocks create several notes");
    assert_eq!(tree.size(), expected.len() as u64);
    assert_eq!(root_bytes(&tree), reference_root(&P::TAG, DEPTH, &expected));
}

#[test]
fn sapling_leaves_match_serialized_outputs() {
    let _init_guard = zakura_test::init();

    check_test_blocks::<Sapling, CLOSED_POOL_DEPTH>(
        |block| {
            block
                .sapling_note_commitments()
                .map(|cm| cm.to_bytes())
                .collect()
        },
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

/// Returns the leaf of a serialized Action. `cv`, `nullifier`, `rk` and `cmx` take 32 bytes each, then
/// come `ephemeralKey` and `encCiphertext`.
fn orchard_leaf(action: &[u8]) -> Vec<u8> {
    [&action[96..128], &action[32..64], &action[128..212]].concat()
}

/// An Orchard leaf has the commitment, the nullifier of the same Action, the ephemeral key and the
/// start of the ciphertext, in this order.
#[test]
fn orchard_leaf_has_the_fields_of_its_action() {
    let _init_guard = zakura_test::init();
    let blocks: Vec<_> = test_blocks().collect();
    let transactions = || blocks.iter().flat_map(|block| &block.transactions);
    let actions: Vec<_> = transactions().flat_map(|tx| tx.orchard_actions()).collect();
    let leaves: Vec<_> = transactions().flat_map(|tx| Orchard::leaves(tx)).collect();
    assert_eq!(leaves.len(), actions.len());
    assert!(actions.len() > 1, "no notes to test with");

    for (index, (leaf, action)) in leaves.iter().zip(&actions).enumerate() {
        assert_eq!(leaf.len(), 148);
        assert_eq!(leaf[..32], action.cm_x.to_repr(), "commitment of {index}");
        let nullifier = <[u8; 32]>::from(action.nullifier);
        assert_eq!(leaf[32..64], nullifier, "nullifier of {index}");
        let key = <[u8; 32]>::from(&action.ephemeral_key);
        assert_eq!(leaf[64..96], key, "ephemeral key of {index}");
        assert_eq!(
            leaf[96..],
            action.enc_ciphertext.0[..52],
            "ciphertext of {index}"
        );

        // Otherwise the nullifier of another Action would pass.
        let is_other = |other: &&&crate::orchard::Action| other.nullifier != action.nullifier;
        assert_eq!(actions.iter().filter(is_other).count(), actions.len() - 1);
    }
}

#[test]
fn orchard_leaves_match_serialized_actions() {
    let _init_guard = zakura_test::init();

    check_test_blocks::<Orchard, CLOSED_POOL_DEPTH>(
        |block| {
            block
                .orchard_note_commitments()
                .map(|cm| cm.to_repr())
                .collect()
        },
        |transaction| {
            transaction
                .orchard_actions()
                .map(|action| {
                    let bytes = action
                        .zcash_serialize_to_vec()
                        .expect("serializing to a vector succeeds");
                    orchard_leaf(&bytes)
                })
                .collect()
        },
    );
}

/// Returns a transaction with these Orchard and Ironwood Actions. Both bundles have the same encoding.
fn v6_transaction(
    orchard_data: &crate::orchard::ShieldedData,
    ironwood_data: &crate::orchard::ShieldedData,
) -> Transaction {
    Transaction::V6 {
        network_upgrade: Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: crate::block::Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: Some(Box::new(orchard_data.clone())),
        ironwood_shielded_data: Some(ironwood_data.clone()),
    }
}

/// The name of the construction ends with a digest of trees with real notes, so a change to a hash, a
/// leaf or the encoding can't keep the name.
#[test]
fn the_construction_name_fits_the_trees() {
    let _init_guard = zakura_test::init();

    /// Adds every tree with 1 to 9 of the notes in `transactions` to `digest`.
    fn add_trees<P: RecoveryPool, const DEPTH: u8>(
        digest: &mut blake2s_simd::State,
        transactions: &[Arc<Transaction>],
    ) {
        let leaves: Vec<_> = transactions.iter().flat_map(|tx| P::leaves(tx)).collect();
        assert!(leaves.len() > 1, "no notes to test with");
        let mut tree = RecoveryTree::<P, DEPTH>::default();
        for leaf in leaves.iter().cycle().take(9) {
            tree.append(slice::from_ref(leaf)).expect("the leaf fits");
            digest.update(&root_bytes(&tree).expect("the tree has a leaf"));
            digest.update(&tree.to_bytes());
        }
    }

    // This block has Sapling outputs and Orchard Actions.
    let block: Block = zakura_test::vectors::BLOCK_MAINNET_1687118_BYTES
        .zcash_deserialize_into()
        .expect("the test block deserializes");
    let mut transactions = block.transactions;
    let actions = transactions
        .iter()
        .find_map(|transaction| transaction.orchard_shielded_data())
        .expect("the block has Orchard Actions");
    let ironwood = Arc::new(v6_transaction(actions, actions));
    transactions.push(ironwood);

    let mut digest = blake2s_simd::Params::new().hash_length(4).to_state();
    add_trees::<Sapling, CLOSED_POOL_DEPTH>(&mut digest, &transactions);
    add_trees::<Orchard, CLOSED_POOL_DEPTH>(&mut digest, &transactions);
    add_trees::<Ironwood, IRONWOOD_DEPTH>(&mut digest, &transactions);
    let digest = digest.finalize().to_hex();

    assert!(
        RECOVERY_TREE_CONSTRUCTION.ends_with(&format!("_{digest}")),
        "the recovery trees changed, so RECOVERY_TREE_CONSTRUCTION needs a new name that ends with \
         _{digest}, not {RECOVERY_TREE_CONSTRUCTION}"
    );
}

/// Mainnet block 3,428,143 had no Ironwood notes. The next block's two Actions
/// therefore occupy positions zero and one in the recovery tree.
#[test]
fn first_mainnet_ironwood_notes_match_the_recovery_root() {
    let mut bytes = &include_bytes!("block-main-3-428-144.bin")[..];
    let block = Block::zcash_deserialize_bounded(&mut bytes).expect("the Mainnet block decodes");
    assert!(bytes.is_empty());
    assert_eq!(
        block.hash().to_string(),
        "00000000001c9023a5266987592d05daf36331d702478bbdf13e0b7e63253403"
    );

    let mut tree = IronwoodRecoveryTree::default();
    assert_eq!(tree.append_block(&block), Ok(2));
    // Computed independently with hashlib from the two serialized Actions.
    assert_eq!(
        root_bytes(&tree),
        Some(digest(
            "2fc4909f4ad19efc4374a67f1ecdd7bacb63d5a4313f10eb53b320a61ccb46c8"
        ))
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

    let transaction = v6_transaction(orchard_data, ironwood_data);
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
        .map(|bytes| orchard_leaf(bytes))
        .collect();

    assert_commitment_order(
        &ironwood_leaves,
        block.ironwood_note_commitments().map(|cm| cm.to_repr()),
    );
    assert_commitment_order(
        &orchard_leaves,
        block.orchard_note_commitments().map(|cm| cm.to_repr()),
    );

    let mut ironwood_tree = IronwoodRecoveryTree::default();
    assert_eq!(
        ironwood_tree.append_block(&block),
        Ok(ironwood_leaves.len() as u64)
    );
    assert_eq!(
        root_bytes(&ironwood_tree),
        reference_root(b"ZcashIRW", IRONWOOD_DEPTH, &ironwood_leaves)
    );

    let mut orchard_tree = OrchardRecoveryTree::default();
    assert_eq!(
        orchard_tree.append_block(&block),
        Ok(orchard_leaves.len() as u64)
    );
    assert_eq!(
        root_bytes(&orchard_tree),
        reference_root(b"ZcashORC", CLOSED_POOL_DEPTH, &orchard_leaves)
    );
}

/// Checks the root at sizes around each power of two, for leaves that are added one at a time, in one
/// batch, and in two batches with the tree stored in between.
fn check_sizes<P: RecoveryPool<Leaf = [u8; LEN]>, const DEPTH: u8, const LEN: usize>() {
    let leaves = numbered_leaves::<LEN>(1 + (1 << 9));
    let mut one_at_a_time = RecoveryTree::<P, DEPTH>::default();

    for size in (0..=9).flat_map(|power| (1 << power) - 1..=(1 << power) + 1) {
        let leaves = &leaves[..size];
        let expected = reference_root(&P::TAG, DEPTH, leaves);

        // The sizes around 1, 2 and 4 overlap.
        let added = usize::try_from(one_at_a_time.size()).expect("the tree is small");
        for leaf in leaves.iter().skip(added) {
            one_at_a_time.append(&[*leaf]).expect("the leaves fit");
        }
        if size >= added {
            assert_eq!(root_bytes(&one_at_a_time), expected, "{size} leaves");
        }

        for split in [0, size / 3, size / 2, size.saturating_sub(1), size] {
            let (first, second) = leaves.split_at(split);
            let mut tree = RecoveryTree::<P, DEPTH>::default();
            tree.append(first).expect("the leaves fit");
            assert_eq!(
                root_bytes(&tree),
                reference_root(&P::TAG, DEPTH, first),
                "{split} leaves"
            );
            let mut tree = RecoveryTree::<P, DEPTH>::from_bytes(&tree.to_bytes())
                .expect("a stored tree can be read");
            tree.append(second).expect("the leaves fit");
            assert_eq!(
                root_bytes(&tree),
                expected,
                "{size} leaves, stored after {split}"
            );
        }
    }
}

#[test]
fn roots_are_right_around_powers_of_two() {
    check_sizes::<Sapling, CLOSED_POOL_DEPTH, SAPLING_LEAF_LEN>();
    check_sizes::<Orchard, CLOSED_POOL_DEPTH, ORCHARD_LEAF_LEN>();
    check_sizes::<Ironwood, IRONWOOD_DEPTH, IRONWOOD_LEAF_LEN>();
}

/// Adds the last leaf to a tree with room for one more, and checks the root. That leaf is a right child
/// at every level.
fn check_last_leaf<P: RecoveryPool<Leaf = [u8; LEN]>, const DEPTH: u8, const LEN: usize>() {
    let capacity = RecoveryTree::<P, DEPTH>::CAPACITY;
    assert_eq!(capacity, 1 << DEPTH);
    let leaf = [1; LEN];
    let last = [2; LEN];

    // Every subtree except the last pair of leaves is complete.
    let subtrees: Vec<_> = (1..DEPTH).map(|level| [level; HASH_LEN]).collect();
    let mut position = usize::try_from(capacity).expect("a tree has at most 2^32 leaves") - 2;
    let mut left = vec![reference_hash(&P::TAG, 0xff, position, &leaf)];
    let hashes = [&left[..], &subtrees].concat();
    let mut tree = RecoveryTree::<P, DEPTH>::from_frontier_hashes(capacity - 1, &hashes)
        .expect("one leaf is missing");
    tree.append(&[last]).expect("the last leaf fits");

    left.extend(subtrees);
    let mut expected = reference_hash(&P::TAG, 0xff, position + 1, &last);
    for (level, left) in (0..).zip(&left) {
        position &= usize::MAX << (level + 1);
        expected = reference_hash(&P::TAG, level, position, &[*left, expected].concat());
    }
    assert_eq!(position, 0);
    assert_eq!(root_bytes(&tree), Some(expected));

    assert_eq!(
        tree.append(&[leaf]),
        Err(RecoveryTreeError::Full {
            size: capacity,
            added: 1
        })
    );
    assert_eq!(RecoveryTree::from_bytes(&tree.to_bytes()), Ok(tree));
}

#[test]
fn the_tree_of_each_pool_can_be_filled() {
    check_last_leaf::<Sapling, CLOSED_POOL_DEPTH, SAPLING_LEAF_LEN>();
    check_last_leaf::<Orchard, CLOSED_POOL_DEPTH, ORCHARD_LEAF_LEN>();
    check_last_leaf::<Ironwood, IRONWOOD_DEPTH, IRONWOOD_LEAF_LEN>();
}

#[test]
fn smaller_closed_pool_trees_keep_their_own_depth_and_capacity() {
    check_last_leaf::<Sapling, 2, SAPLING_LEAF_LEN>();
    check_last_leaf::<Orchard, 2, ORCHARD_LEAF_LEN>();
}

#[test]
fn a_zero_depth_tree_cannot_create_or_restore_a_witness() {
    let mut tree = RecoveryTree::<Ironwood, 0>::default();
    let leaf = [1; IRONWOOD_LEAF_LEN];
    tree.append(&[leaf]).expect("one leaf fits at depth zero");

    assert!(tree.witness_last().is_none());
    assert!(tree.restore_witness(0, &leaf, &[]).is_none());
}

/// The path of every note has the right siblings and leads to the root, at every later size of the tree.
/// It is saved and restored at each of them.
#[test]
fn witnesses_follow_the_root_as_the_tree_grows() {
    const DEPTH: u8 = 5;
    let leaves = numbered_leaves::<IRONWOOD_LEAF_LEN>(1 << DEPTH);
    let mut tree = RecoveryTree::<Ironwood, DEPTH>::default();
    let mut witnesses: Vec<RecoveryWitness<Ironwood, DEPTH>> = Vec::new();
    assert!(tree.witness_last().is_none(), "an empty tree has no notes");

    for size in 1..=leaves.len() {
        let leaf = &leaves[size - 1..size];
        tree.append(leaf).expect("the leaves fill the tree");
        for witness in &mut witnesses {
            witness.append(leaf);
        }
        witnesses.push(tree.witness_last().expect("the tree has a leaf"));

        let levels = reference_levels(b"ZcashIRW", DEPTH, &leaves[..size]);
        for (position, (witness, leaf)) in witnesses.iter_mut().zip(&leaves).enumerate() {
            let path = witness.path();
            let siblings = sibling_bytes(&path);
            let expected: Vec<_> = levels[..usize::from(DEPTH)]
                .iter()
                .enumerate()
                .map(|(level, nodes)| nodes.get(position >> level ^ 1).copied())
                .collect();
            assert_eq!(path.position() as usize, position);
            assert_eq!(siblings, expected, "position {position} of {size}");
            assert_eq!(path.root(Node::leaf(path.position(), leaf)), tree.root());

            // The next iteration appends to the restored witness, including when a
            // right subtree was only partially filled at the time of the save.
            *witness = tree
                .restore_witness(path.position().into(), leaf, &siblings)
                .expect("the path was saved from this tree");
            assert_eq!(witness.path(), path);
        }
    }
}

fn sibling_bytes(path: &RecoveryPath<Ironwood>) -> Vec<Option<[u8; HASH_LEN]>> {
    path.siblings()
        .iter()
        .map(|sibling| sibling.map(Node::to_bytes))
        .collect()
}

#[test]
fn restoring_a_witness_requires_the_correct_leaf_position_and_siblings() {
    let leaves = numbered_leaves::<IRONWOOD_LEAF_LEN>(7);
    let mut tree = RecoveryTree::<Ironwood, 4>::default();
    tree.append(&leaves[..2]).expect("the first leaves fit");
    let mut witness = tree.witness_last().expect("the tree has two leaves");
    tree.append(&leaves[2..]).expect("seven leaves fit");
    witness.append(&leaves[2..]);

    // The siblings of the second note are the first note, a complete subtree, one that still grows, and
    // one without notes.
    let siblings = sibling_bytes(&witness.path());
    assert_eq!(
        siblings.iter().filter(|sibling| sibling.is_none()).count(),
        1
    );
    let restore = |position, leaf, siblings: &[_]| tree.restore_witness(position, leaf, siblings);
    assert!(restore(1, &leaves[1], &siblings).is_some());

    assert!(restore(1, &leaves[2], &siblings).is_none());
    for position in [0, 2, 3, 7, 1 << 32 | 1] {
        assert!(restore(position, &leaves[1], &siblings).is_none());
    }
    assert!(restore(1, &leaves[1], &siblings[..3]).is_none());
    for level in 0..siblings.len() {
        let mut corrupted = siblings.clone();
        corrupted[level] = match corrupted[level] {
            Some(mut hash) => {
                hash[0] ^= 1;
                Some(hash)
            }
            None => Some([0; HASH_LEN]),
        };
        assert!(restore(1, &leaves[1], &corrupted).is_none());

        corrupted[level] = None;
        let is_same = corrupted == siblings;
        assert_eq!(restore(1, &leaves[1], &corrupted).is_some(), is_same);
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
        root_bytes(&tree),
        reference_root(b"ZcashIRW", 2, &[leaf(0), leaf(1), leaf(2), leaf(3)])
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

    let leaf = |position| Node::<Ironwood>::leaf(position, &leaves[position as usize]);
    let first_pair = Node::parent(0, 0, &leaf(0), Some(&leaf(1)));
    let expected = [
        &[4, 0, 0, 0, 0, 0, 0, 0][..],
        &leaf(3).to_bytes(),
        &leaf(2).to_bytes(),
        &first_pair.to_bytes(),
    ]
    .concat();

    assert_eq!(tree.to_bytes(), expected);
    assert_eq!(Tree::from_bytes(&expected), Ok(tree));
}

#[test]
fn decoding_rejects_excess_hashes_before_allocating() {
    // A tree with one note needs just the leaf, regardless of how many hashes follow it.
    let mut bytes = 1u64.to_le_bytes().to_vec();
    bytes.resize(bytes.len() + (1 + 32_768) * HASH_LEN, 0);

    let (result, allocations) =
        zakura_test::allocations::measure(|| IronwoodRecoveryTree::from_bytes(&bytes));
    assert_eq!(
        result,
        Err(RecoveryTreeDecodeError::Hashes {
            size: 1,
            hashes: 32_769
        })
    );
    assert_eq!(allocations.requests, 0);
}

#[test]
fn decoding_rejects_malformed_trees() {
    type Tree = RecoveryTree<Ironwood, 4>;

    let mut tree = Tree::default();
    tree.append(&[[7; IRONWOOD_LEAF_LEN]; 6])
        .expect("six leaves fit in a tree of sixteen");
    let bytes = tree.to_bytes();
    assert_eq!(Tree::from_bytes(&bytes), Ok(tree));

    let wrong_hash_count = |size, hashes| Err(RecoveryTreeDecodeError::Hashes { size, hashes });

    // Six notes need the last leaf and two complete subtrees, of four notes and of one.
    for length in 0..bytes.len() {
        let expected = match length.checked_sub(8) {
            Some(hashes) if hashes % HASH_LEN == 0 => wrong_hash_count(6, hashes / HASH_LEN),
            _ => Err(RecoveryTreeDecodeError::Length(length)),
        };
        assert_eq!(
            Tree::from_bytes(&bytes[..length]),
            expected,
            "a truncated tree is rejected"
        );
    }

    let mut extra_node = bytes.clone();
    extra_node.extend([0; HASH_LEN]);
    assert_eq!(Tree::from_bytes(&extra_node), wrong_hash_count(6, 4));

    let mut empty_with_node = 0u64.to_le_bytes().to_vec();
    empty_with_node.extend([0; HASH_LEN]);
    assert_eq!(Tree::from_bytes(&empty_with_node), wrong_hash_count(0, 1));

    let with_size = |size: u64| [&size.to_le_bytes()[..], &bytes[8..]].concat();
    assert_eq!(Tree::from_bytes(&with_size(8)), wrong_hash_count(8, 3));
    // 18 notes need as many hashes as six, but don't fit in a tree of sixteen.
    for size in [18, u64::MAX] {
        assert_eq!(
            Tree::from_bytes(&with_size(size)),
            Err(RecoveryTreeDecodeError::Capacity { size, capacity: 16 })
        );
    }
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
                    let mut leaf = [0; SAPLING_LEAF_LEN];
                    leaf[..32].copy_from_slice(&seed);
                    leaf[SAPLING_LEAF_LEN - 32..].copy_from_slice(&seed);
                    leaf
                })
                .collect();

            prop_assert_eq!(tree.append(&leaves), Ok(leaves.len() as u64));
            all_leaves.extend(leaves);

            let restored = SaplingRecoveryTree::from_bytes(&tree.to_bytes());
            prop_assert_eq!(restored.as_ref(), Ok(&tree));
            tree = restored.expect("the tree was just compared");

            prop_assert_eq!(
                root_bytes(&tree),
                reference_root(b"ZcashSAP", CLOSED_POOL_DEPTH, &all_leaves)
            );
        }
    }
}

#[test]
fn finalized_recovery_matches_the_current_leaf_layout_for_both_networks() {
    let mut orchard_notes = 0;
    for block in test_blocks() {
        let rows: Vec<_> = block
            .transactions
            .iter()
            .map(|tx| tx.zcash_serialize_to_vec().unwrap())
            .collect();
        let leaves = RecoveryLeaves::from_finalized_block(
            block.header.merkle_root,
            rows.iter().map(Vec::as_slice),
        )
        .unwrap();
        assert_eq!(
            leaves.sapling,
            block
                .transactions
                .iter()
                .flat_map(|tx| Sapling::leaves(tx))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            leaves.orchard,
            block
                .transactions
                .iter()
                .flat_map(|tx| Orchard::leaves(tx))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            leaves.ironwood,
            block
                .transactions
                .iter()
                .flat_map(|tx| Ironwood::leaves(tx))
                .collect::<Vec<_>>()
        );
        orchard_notes += leaves.orchard.len();
    }
    assert!(orchard_notes > 0);
}

#[test]
fn finalized_recovery_rejects_wrong_roots_changed_effects_and_repeated_ids() {
    let block = test_blocks().find(|b| b.transactions.len() >= 3).unwrap();
    let rows: Vec<_> = block
        .transactions
        .iter()
        .take(3)
        .map(|tx| tx.zcash_serialize_to_vec().unwrap())
        .collect();
    let root = block
        .transactions
        .iter()
        .take(3)
        .map(|tx| tx.hash())
        .collect();
    let mut slices: Vec<_> = rows.iter().map(Vec::as_slice).collect();
    assert!(RecoveryLeaves::from_finalized_block(root, slices.iter().copied()).is_ok());
    slices.swap(0, 1);
    assert!(RecoveryLeaves::from_finalized_block(root, slices.iter().copied()).is_err());
    slices.swap(0, 1);
    slices.push(&rows[2]);
    assert!(RecoveryLeaves::from_finalized_block(root, slices.into_iter()).is_err());
    assert!(RecoveryLeaves::from_finalized_block(root, std::iter::empty()).is_err());
}

#[test]
fn finalized_recovery_rejects_malformed_lengths_and_truncated_rows() {
    let tx = Network::iter()
        .flat_map(|n| v5_transactions(n.block_iter()))
        .find(|tx| tx.orchard_shielded_data().is_some())
        .unwrap();
    let root = std::iter::once(tx.hash()).collect();
    let mut bytes = tx.zcash_serialize_to_vec().unwrap();
    let decode = |row: &[u8]| RecoveryLeaves::from_finalized_block(root, std::iter::once(row));
    assert!(decode(&bytes).is_ok());
    for len in [0, 1, 3, 4, 8, 19, 20, 21, bytes.len() / 2, bytes.len() - 1] {
        assert!(decode(&bytes[..len]).is_err());
    }
    bytes.push(0);
    assert!(decode(&bytes).is_err());
    bytes.pop();
    bytes[12] ^= 1;
    assert!(decode(&bytes).is_err());
    bytes[12] ^= 1;
    for count in [&[253, 1, 0][..], &[254, 255, 255, 255, 255], &[255; 9]] {
        bytes[20..20 + count.len()].copy_from_slice(count);
        assert!(decode(&bytes).is_err());
    }
}

/// Returns a v5 transaction with Sapling spends and outputs, made from a v4 transaction of the
/// test vectors.
fn sapling_v5_transaction() -> Transaction {
    Network::iter()
        .flat_map(|network| {
            transactions_from_blocks(network.block_iter())
                .filter(|(_, tx)| {
                    tx.sapling_spends_per_anchor().next().is_some()
                        && tx.sapling_outputs().next().is_some()
                })
                .map(|(height, tx)| transaction_to_fake_v5(&tx, &network, height))
                .collect::<Vec<_>>()
        })
        .next()
        .expect("a test vector has Sapling spends and outputs")
}

/// Checks that a changed stored row never gives different notes.
///
/// A row that is cut short or has a byte added is refused. A row with one changed byte is refused
/// too, unless the transaction ID leaves that byte out, and then the notes are the same. Returns
/// how many of the changed bytes were refused.
fn check_changed_rows(tx: &Transaction) -> usize {
    let root = std::iter::once(tx.hash()).collect();
    let mut row = tx
        .zcash_serialize_to_vec()
        .expect("serializing to a vector succeeds");
    let decode = |row: &[u8]| RecoveryLeaves::from_finalized_block(root, std::iter::once(row));

    let notes = decode(&row).expect("the unchanged row matches its transaction ID");
    assert_eq!(notes, std::iter::once(tx).collect::<RecoveryLeaves>());

    for len in 0..row.len() {
        assert!(
            decode(&row[..len]).is_err(),
            "a row cut to {len} bytes is refused"
        );
    }
    row.push(0);
    assert!(decode(&row).is_err(), "a row with a byte added is refused");
    row.pop();

    let mut refused = 0;
    for index in 0..row.len() {
        row[index] ^= 1;
        match decode(&row) {
            Err(_) => refused += 1,
            Ok(changed) => assert_eq!(changed, notes, "byte {index} is not part of a note"),
        }
        row[index] ^= 1;
    }
    assert!(refused > 0, "the transaction ID covers part of the row");
    assert!(
        refused < row.len(),
        "the transaction ID leaves out proofs and signatures"
    );
    refused
}

#[test]
fn a_changed_sapling_row_is_refused_or_gives_the_same_notes() {
    let _init_guard = zakura_test::init();

    let tx = sapling_v5_transaction();
    let notes = tx.sapling_outputs().count();
    assert!(notes > 0, "the transaction creates Sapling notes");

    // Each note is 116 bytes of its output, and a change to any of them is refused.
    assert!(check_changed_rows(&tx) >= notes * SAPLING_LEAF_LEN);
}

#[test]
fn a_changed_v6_row_is_refused_or_gives_the_same_notes() {
    let _init_guard = zakura_test::init();

    let bundles: Vec<_> = Network::iter()
        .flat_map(|network| v5_transactions(network.block_iter()))
        .filter_map(|transaction| transaction.orchard_shielded_data().cloned())
        .collect();
    let orchard_data = bundles.first().expect("a test vector has Orchard data");
    let ironwood_data = bundles.last().expect("a test vector has Orchard data");

    let mut tx = v6_transaction(orchard_data, ironwood_data);
    let Transaction::V5 {
        sapling_shielded_data: sapling_data,
        ..
    } = sapling_v5_transaction()
    else {
        unreachable!("the Sapling transaction is a v5 transaction");
    };
    let Transaction::V6 {
        sapling_shielded_data,
        ..
    } = &mut tx
    else {
        unreachable!("the helper returns a v6 transaction");
    };
    *sapling_shielded_data = sapling_data;

    let notes = tx.sapling_outputs().count() * SAPLING_LEAF_LEN
        + tx.orchard_actions().count() * ORCHARD_LEAF_LEN
        + tx.ironwood_actions().count() * IRONWOOD_LEAF_LEN;
    assert!(tx.sapling_outputs().count() > 0 && tx.ironwood_actions().count() > 0);

    // The notes of all three pools are in the row, and a change to any of their bytes is refused.
    assert!(check_changed_rows(&tx) >= notes);
}

mod reference;
#[test]
fn common_and_node_frontiers_interoperate_at_every_prefix() {
    fn compare<P: RecoveryPool<Leaf = [u8; LEN]>, const DEPTH: u8, const LEN: usize>() {
        let mut tree = RecoveryTree::<P, DEPTH>::default();
        let mut original: Option<reference::Frontier<P>> = None;
        for leaf in numbered_leaves::<LEN>(258) {
            tree.append(&[leaf]).unwrap();
            let original = match &mut original {
                Some(f) => {
                    f.append(&leaf);
                    f
                }
                None => original.insert(reference::Frontier::new(&leaf)),
            };
            let bytes = original.bytes();
            assert_eq!(tree.to_bytes(), bytes);
            tree = RecoveryTree::from_bytes(&bytes).unwrap();
            for height in [0, 1, 4, 8, 16, DEPTH] {
                assert_eq!(
                    tree.last_subtree_root(height).map(Node::to_bytes),
                    Some(original.subtree(height).to_bytes())
                );
            }
        }
    }
    compare::<Sapling, CLOSED_POOL_DEPTH, SAPLING_LEAF_LEN>();
    compare::<Orchard, CLOSED_POOL_DEPTH, ORCHARD_LEAF_LEN>();
    compare::<Ironwood, IRONWOOD_DEPTH, IRONWOOD_LEAF_LEN>();
}

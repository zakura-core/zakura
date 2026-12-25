//! Tests for the post-quantum recovery trees.

use std::{slice, sync::Arc};

use proptest::prelude::*;

use crate::{
    block::Block,
    parameters::{Network, NetworkUpgrade::Nu6_3},
    sapling::OutputInTransactionV4,
    serialization::{ZcashDeserializeInto, ZcashSerialize},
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

/// Hashes with the personalization written out: the pool, the layer, and the position of the leftmost
/// leaf below the node.
fn reference_hash(tag: &[u8; 3], layer: u8, leftmost: usize, input: &[u8]) -> [u8; HASH_LEN] {
    let leftmost = u32::try_from(leftmost).expect("a position fits in 32 bits");
    *blake2s_simd::Params::new()
        .personal(&[&tag[..], &[layer], &leftmost.to_le_bytes()].concat())
        .hash(input)
        .as_array()
}

/// Computes every node of a tree that has leaves, by level. The last level only has the root.
fn reference_levels(
    tag: &[u8; 3],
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
fn reference_root(tag: &[u8; 3], depth: u8, leaves: &[impl AsRef<[u8]>]) -> Option<[u8; HASH_LEN]> {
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

/// The five leaves of the specification's vectors. Every byte of leaf `i` is `i`.
fn five_leaves<const LEN: usize>() -> [[u8; LEN]; 5] {
    [1, 2, 3, 4, 5].map(|byte| [byte; LEN])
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
        five_leaves(),
        "d77de3d6b1e7758929463f7815afbd44287453caf26320d418f17cc86704373c",
        [
            (
                1,
                "4377275f12d0bd99c0d7664712b8be483ad1b84df858cd18b91bae7e3855d285",
            ),
            (
                2,
                "db0500696605c3e077346660213bf5ae67b68c5a651ad6a44d3160d748b31bec",
            ),
            (
                3,
                "608f5e4c7c4ecea98e684bd41d57176ff06c937f4211edc77559cfbb0463dddc",
            ),
            (
                5,
                "201f88c51a91033b46f5c16c8690e6b93d9186577fc466d5e7c426fb064670b2",
            ),
            (
                8,
                "3f99a10b86ad6d3ca8c6acfe5f734dff669a9939141ea4b1322530201f22ec7e",
            ),
            (
                13,
                "0e78ee4ecdbf798aaf848a7c735fde1c1601ba4dd37cef1aca37e6adf9344f6d",
            ),
        ],
        [
            "f8c5a26c4d2613849f5f70ea79ddb5ce15a79174e862f0323c2228f4122e6fc6",
            "e23e1f41360a6f6827b66440828060584d3790135efd5b4e4e295a66600c4018",
            "24448ea4a79834e3074e61d245ef56a9e3da47bf0380d5c6ea6cc3d97d94a8a4",
            "324689c83f6dbb2d74daa2c0c57de533da50e8af39fd73cfe1e46bdc5143a738",
        ],
    );
}

#[test]
fn orchard_matches_specification_vectors() {
    check_vectors::<Orchard, CLOSED_POOL_DEPTH, _>(
        five_leaves(),
        "926108b892d76e16af4a275b9f88b619b5f2e4353ff0810395f6c537aea7ef06",
        [
            (
                1,
                "2fdf2bb3a62c1ae9e593684c736c1fdd61224af26bdf6af3c9ce105dfdd6fbcc",
            ),
            (
                2,
                "8844c4e2aa2ca35bbcc0c3094ea0df75ad24b9e257c233911c16f440d1c4de42",
            ),
            (
                3,
                "5d89fb24faa175cf8e3ee6e0c7c1a2583428edc2f3363b2c0a57cdf83c21ef95",
            ),
            (
                5,
                "c02571f4ddefd8a7d0781fa4d2cacb7b345178e968e8481a05d1cfc1ae7af8f3",
            ),
            (
                8,
                "8c2ca6edcf613e187870b3a3994c924a66d4289fc8f5ea5887fb96288d02b804",
            ),
            (
                13,
                "ada3903b061e2c5f068776748a29c323f6182005253ee0b8ceba493a7fe01f0e",
            ),
        ],
        [
            "f15f9db8d1b9ce61ce5e6cbb6d18fa2c81c7299708f7daa581e2763101f5a720",
            "8adef0456b719faf684ef02cb70d74a2a3e25624cbcd00df8a17b9c8092c996a",
            "b7543825d9cca064877a08fd4edd008aad2ac625fb11684434ebacb07ead00fb",
            "5a5532441919d69a961306ec7930e749fdc4a30575ccdca88a46a3db7546edfb",
        ],
    );
}

#[test]
fn ironwood_matches_specification_vectors() {
    check_vectors::<Ironwood, IRONWOOD_DEPTH, _>(
        five_leaves(),
        "2c854a9ca9c163d34de2bbccff15f856c94268c28aa0d6d5b37327476ab8b7c0",
        [
            (
                1,
                "84ff9c378b2a0340c67b93225a2333139ea4c07b74a25e4a155b32363beda504",
            ),
            (
                2,
                "db0968fc1aeb90acfaac8c2354bb0cceedfa7470c707abc36984c7f7e55b23db",
            ),
            (
                3,
                "82e18b7a6f70276dc03454d80a2c152372bf109bb57b26fe543748223a815e82",
            ),
            (
                5,
                "ea6c0e05452d82bbb2511208bc20de1df1161d806a726c55d58cec67e8a9a29e",
            ),
            (
                8,
                "3bf7c3a616ca9d01ea8af04b75408b301f51213ad3810c5751a45e48ceea050e",
            ),
            (
                13,
                "d7b4ecf47efa4ac71d888832bf0462f097b74b6e34cf04b290c94522b7085268",
            ),
        ],
        [
            "3d5efbbd0371adbf4d99f949a77c7e9d760e508c79eda205e7197613c9faf901",
            "1a6e225f13bc67830462a2654ee4b7e2b6ad0a008c4e8463e58946ae2d26c5ec",
            "f085229aa0ea3e211e6c65094648bc4ec31c94f8b9a6620673c11903ac4f40d6",
            "b14e9829ea1d93ff9453e0734ab0ab6032f06805e36c46647b4a1235e5e047ab",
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
        "1133eee8f8781d1ed34a929c13046c44f0bcac9aa0194ea12aeebd7287a93403",
    );
    check_leaf_hash::<Orchard, 148>(
        "cf23b49edc4051b9ca433bdbd662865c171e92747432e13721eea5961141f3ac",
    );
    check_leaf_hash::<Ironwood, 64>(
        "e43c373ebdde30108d6affb20aa6c8506b95cffc5910038a6bc4bfc4e46acc01",
    );
}

/// The vectors in the tests of the Ironwood recovery circuit, for one leaf with the bytes 0 to 63.
#[test]
fn ironwood_matches_circuit_vectors() {
    let leaf = std::array::from_fn(|index| u8::try_from(index).expect("the index is below 64"));

    let high = Node::<Ironwood>::leaf(0x8123_4567, &leaf);
    assert_eq!(
        high.to_bytes(),
        digest("8d0d497995654d74bc832d62c38c6101af3aa7f5dc918f4468c592dc64379635"),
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
        digest("a655ddc70a0b4d848960bd4e2b618af3c3c2297450df153d37f443d7b5fa19d0"),
    );

    let mut tree = IronwoodRecoveryTree::default();
    tree.append(&[leaf]).expect("one leaf fits");
    assert_eq!(
        root_bytes(&tree),
        Some(digest(
            "f58016d850100e6615093218a04665b03ad44d835de1d1c48bf52dab22254be2"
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
    assert_eq!(root_bytes(&tree), reference_root(&P::TAG, DEPTH, &expected));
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
        |block| block.orchard_note_commitments().count(),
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
            "f7f5ba349f1b45aa55092766f4241971c9973d59a1f4b6f1ddcd0708c7bfaa72"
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

    let mut ironwood_tree = IronwoodRecoveryTree::default();
    assert_eq!(
        ironwood_tree.append_block(&block),
        Ok(ironwood_leaves.len() as u64)
    );
    assert_eq!(
        root_bytes(&ironwood_tree),
        reference_root(b"IRW", IRONWOOD_DEPTH, &ironwood_leaves)
    );

    let mut orchard_tree = OrchardRecoveryTree::default();
    assert_eq!(
        orchard_tree.append_block(&block),
        Ok(orchard_leaves.len() as u64)
    );
    assert_eq!(
        root_bytes(&orchard_tree),
        reference_root(b"STO", CLOSED_POOL_DEPTH, &orchard_leaves)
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

        let levels = reference_levels(b"IRW", DEPTH, &leaves[..size]);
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
        reference_root(b"IRW", 2, &[leaf(0), leaf(1), leaf(2), leaf(3)])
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
                reference_root(b"STS", CLOSED_POOL_DEPTH, &all_leaves)
            );
        }
    }
}

//! Rebuilds the paths of notes from section roots and compact blocks, as a wallet does.
//!
//! The wallet library shares no tree code with the node or with Common. So the Ironwood test compares all
//! three, and the Sapling and Orchard tests compare the wallet library with the node.

use std::sync::Arc;

use zakura_chain::recovery_tree::{
    Orchard, RecoveryTree, RecoveryWitness, Sapling, CLOSED_POOL_DEPTH,
};
use zakura_recovery_tree::{
    encode_section_roots, AnchorTree, Leaf, MerklePath, Pool, PoolSectionRoots, SectionLevel,
    SectionRoot, TreeState,
};
use zakura_state::{Config, FinalizedState, RecoverySectionLevel, RecoveryTreeBuilder};

use super::*;

pub(super) mod wallet_paths;

use wallet_paths::{
    checked_path, CompactAction, CompactBlock, CompactOutput, PathBuilder, TreeSizes,
};

/// Sections of 4 notes, so that a few blocks fill several.
const LEVEL: u8 = 2;

fn section_level() -> SectionLevel {
    SectionLevel::new(LEVEL).expect("the level is supported")
}

#[tokio::test(flavor = "multi_thread")]
async fn rebuilt_paths_recover_notes() {
    // Recovery activates in the block after the last one of the chain.
    let net = network(Some(Height(16)));
    let wallet = Wallet::new();
    let dir = tempfile::tempdir().expect("a temporary directory is created");
    let config = node_config(&net, dir.path(), &wallet.address());
    let node = RunningNode::start(&config, dir.path()).await;

    // Every block reward makes one Ironwood note. The seventh block also has a spend that makes two, so
    // the second section ends in the middle of that block. The file ends there too, with a third
    // section that still has room.
    node.call("generate", json!([6])).await;
    let spent = wallet.notes(&node).await[1].clone();
    let transaction = wallet.spend(&node, &spent).await;
    node.call("sendrawtransaction", json!([hex::encode(transaction)]))
        .await;
    node.call("generate", json!([1])).await;
    let file_height = Height(7);
    let file = node_section_roots(&net, &node, file_height, dir.path()).await;
    node.call("generate", json!([4])).await;
    let first_anchor = Height(11);

    let trusted = trusted_tree(&node, file_height).await;
    assert_eq!(trusted.notes, 9);
    let mut paths =
        PathBuilder::from_file(&file, "Regtest", section_level(), Pool::Ironwood, &trusted);
    // The trusted root does not cover the end heights, and reading the file does not check them.
    let sections = paths.sections().sections().iter();
    let end_heights: Vec<u32> = sections.map(|section| section.end_height).collect();
    assert_eq!(end_heights, [4, 7, 7], "the end heights in the file");
    assert_eq!(paths.sections().full_sections(), 2);

    // The old note is in the second section, whose root is in the file. The new one is in the last
    // block, in a section that still has room.
    let chain = compact_blocks(&node).await;
    let notes = wallet.notes(&node).await;
    let old = LocatedNote::find(&notes, &chain, Height(6));
    let new = LocatedNote::find(&notes, &chain, first_anchor);
    assert_eq!(section_level().section_of(old.position), 1);
    assert_eq!(section_level().section_of(new.position), 3);
    let old_section = paths.rebuild_section(&chain, old.position);

    let tail_start = paths.tail_start();
    let filled = follow_blocks(&mut paths, &node, &chain, tail_start).await;
    assert_eq!(filled, [10], "the end heights of the filled sections");
    let tree = paths.tree(first_anchor.0);
    let trusted = trusted_tree(&node, first_anchor).await;
    assert_eq!(tree.root(), Some(trusted.root));
    let old_path = checked_path(&tree, old.position, &old.leaf, Some(&old_section));
    let new_path = checked_path(&tree, new.position, &new.leaf, None);
    let first_root = rebuilt_root(&tree);
    let first = [
        old.input(&node, first_anchor, &old_path).await,
        new.input(&node, first_anchor, &new_path).await,
    ];

    // The next blocks fill the section of the new note. The wallet then stores that part of its path,
    // and no longer needs the other notes of the section.
    node.call("generate", json!([4])).await;
    let second_anchor = Height(15);
    let chain = compact_blocks(&node).await;
    let filled = follow_blocks(&mut paths, &node, &chain, first_anchor.0 + 1).await;
    assert_eq!(filled, [14], "the end heights of the filled sections");
    let tree = paths.tree(second_anchor.0);
    let trusted = trusted_tree(&node, second_anchor).await;
    assert_eq!(tree.root(), Some(trusted.root));
    let new_section = tree
        .section_path(new.position, &new.leaf)
        .expect("the tail has the whole section");
    paths.forget_sections(second_anchor.0);

    let tree = paths.tree(second_anchor.0);
    assert_eq!(tree.root(), Some(trusted.root));
    let old_path = checked_path(&tree, old.position, &old.leaf, Some(&old_section));
    let new_path = checked_path(&tree, new.position, &new.leaf, Some(&new_section));
    let second_root = rebuilt_root(&tree);
    let second = [
        old.input(&node, second_anchor, &old_path).await,
        new.input(&node, second_anchor, &new_path).await,
    ];
    node.stop();

    let (key, first, second) = in_proof_time(move || {
        let key = JoinSplitRecoveryKey::<2>::new().expect("the statement compiles");
        let first = wallet.recover(&key, first_root, first);
        let second = wallet.recover(&key, second_root, second);
        (key, first, second)
    });
    for (statement, proof) in [&first, &second] {
        assert!(key.verify(statement, &SIGHASH, proof));
    }

    // The oldest root that a proof can use is the one of the last block before recovery activates. So the
    // first proof is only valid if recovery activates right after its block. This copies the database
    // before anything has it open.
    let mut early_config = config.clone();
    early_config.state.cache_dir = dir.path().join("early-state");
    copy_dir(&config.state.cache_dir, &early_config.state.cache_dir);
    let early_state = open_state(&early_config, &network(Some(Height(12)))).await;
    assert_eq!(check(&early_state, &first.0).await, Ok(()));

    // Otherwise the updated paths are needed.
    let state = open_state(&config, &net).await;
    assert_eq!(check(&state, &second.0).await, Ok(()));
    assert_eq!(
        check(&state, &first.0).await,
        Err(RecoverySpendError::UnknownAnchor {
            pool: ShieldedPool::Ironwood
        })
    );
}

/// A note of the wallet, with its place in the recovery tree.
pub(super) struct LocatedNote {
    note: WalletNote,
    pub(super) position: u32,
    pub(super) leaf: Leaf,
}

impl LocatedNote {
    /// Finds the first of `notes` in the block at `height`.
    pub(super) fn find(notes: &[WalletNote], chain: &[CompactBlock], height: Height) -> Self {
        let note = notes
            .iter()
            .find(|note| note.height == height)
            .expect("the wallet has a note in the block");
        let block = chain
            .iter()
            .find(|block| block.height == height.0)
            .expect("the chain has the block");
        let index = u64::try_from(note.index_in_block).expect("a block has few notes");
        let position = block.first_position(Pool::Ironwood) + index;

        Self {
            note: note.clone(),
            position: u32::try_from(position).expect("the chain is short"),
            leaf: block.leaves(Pool::Ironwood)[note.index_in_block],
        }
    }

    /// Returns the note as an input for a proof, with the `path` that the wallet has for the tree at
    /// the end of the block at `height`. Checks that the node has the same path.
    pub(super) async fn input(
        &self,
        node: &RunningNode,
        height: Height,
        path: &MerklePath,
    ) -> (Note, JoinSplitRecoveryInput) {
        let expected = node_path(node, &self.note, height).await;
        assert_eq!(path.position(), expected.position());
        assert_eq!(path.siblings(), siblings(&expected));
        proof_input(self.note.note, path.position(), path.siblings())
    }
}

fn rebuilt_root(tree: &AnchorTree) -> RecoveryAnchor {
    RecoveryAnchor::from_bytes(tree.root().expect("the tree has notes"))
}

/// Adds the blocks of `chain` from height `start` on to the tail. Compares the tree with the one of the
/// node when a section is full, and returns the end heights of those sections.
async fn follow_blocks(
    paths: &mut PathBuilder,
    node: &RunningNode,
    chain: &[CompactBlock],
    start: u32,
) -> Vec<u32> {
    let mut end_heights = Vec::new();
    for block in chain.iter().filter(|block| block.height >= start) {
        for filled in paths.append_block(block) {
            let trusted = trusted_tree(node, Height(filled.end_height)).await;
            paths.add_filled_section(filled, trusted.root);
            end_heights.push(filled.end_height);
        }
    }
    end_heights
}

/// Returns the section roots file that the builder of the node makes for the chain up to `height`.
///
/// The builder reads the database, and a node keeps its last 1,000 blocks out of that. So this stores the
/// blocks in another database below `dir`, as a node does that syncs from checkpoints.
async fn node_section_roots(
    net: &Network,
    node: &RunningNode,
    height: Height,
    dir: &Path,
) -> Vec<u8> {
    let config = Config {
        cache_dir: dir.join("file-state"),
        ..Config::default()
    };
    let mut state = FinalizedState::new(&config, net).expect("an empty database opens");
    for height in 0..=height.0 {
        let block = Arc::new(node.block(height).await);
        state
            .commit_finalized_direct(block.into(), None, None, "recovery proof test")
            .expect("the blocks of the node are valid");
    }

    let mut builder = RecoveryTreeBuilder::new(state.db.clone(), &[ShieldedPool::Ironwood], None)
        .expect("the network has the Ironwood pool");
    let level = RecoverySectionLevel::try_from(LEVEL).expect("the level is supported");
    builder
        .record_section_roots(level)
        .expect("the build has not started");
    builder
        .build_to(height)
        .expect("the database has the blocks")
        .section_roots_file()
        .expect("the database has the last block")
        .expect("the section roots were recorded")
}

/// Returns the Ironwood tree at the end of the block at `height`, as the node reports it.
pub(super) async fn trusted_tree(node: &RunningNode, height: Height) -> TreeState {
    let response = node.recovery_trees(height).await;
    let hash = |value: &Value| -> [u8; 32] {
        hex::decode(value.as_str().expect("the hash is text"))
            .expect("the hash is hex")
            .try_into()
            .expect("a hash has 32 bytes")
    };
    // RPCs show block hashes in reverse.
    let mut block_hash = hash(&response["hash"]);
    block_hash.reverse();

    let pool = &response["ironwood"];
    TreeState {
        height: height.0,
        block_hash,
        notes: pool["size"].as_u64().expect("the size is a number"),
        root: hash(&pool["root"]),
    }
}

/// Returns every block of `node` after genesis as a compact block.
pub(super) async fn compact_blocks(node: &RunningNode) -> Vec<CompactBlock> {
    let mut chain = Vec::new();
    for (block, height) in node.blocks().await.iter().zip(1..) {
        let response = node.call("getblock", json!([height.to_string(), 1])).await;
        // The RPC leaves out empty trees.
        let size = |pool: &str| response["trees"][pool]["size"].as_u64().unwrap_or(0);
        let tree_sizes = TreeSizes {
            sapling: size("sapling"),
            orchard: size("orchard"),
            ironwood: size("ironwood"),
        };
        chain.push(compact_block(height, block, tree_sizes));
    }
    chain
}

fn compact_block(height: u32, block: &Block, tree_sizes: TreeSizes) -> CompactBlock {
    let action = |action: &zakura_chain::orchard::Action| CompactAction {
        nullifier: action.nullifier.into(),
        output: compact_output(
            action.cm_x.into(),
            (&action.ephemeral_key).into(),
            &action.enc_ciphertext,
        ),
    };
    let transactions = || block.transactions.iter();

    CompactBlock {
        height,
        hash: block.hash().0,
        sapling: transactions()
            .flat_map(|transaction| transaction.sapling_outputs())
            .map(|note| {
                compact_output(
                    note.cm_u.to_bytes(),
                    (&note.ephemeral_key).into(),
                    &note.enc_ciphertext,
                )
            })
            .collect(),
        orchard: transactions()
            .flat_map(|transaction| transaction.orchard_actions())
            .map(action)
            .collect(),
        ironwood: transactions()
            .flat_map(|transaction| transaction.ironwood_actions())
            .map(action)
            .collect(),
        tree_sizes,
    }
}

fn compact_output(
    commitment: [u8; 32],
    ephemeral_key: [u8; 32],
    ciphertext: &impl ZcashSerialize,
) -> CompactOutput {
    let ciphertext = ciphertext
        .zcash_serialize_to_vec()
        .expect("writing to memory works");
    CompactOutput {
        commitment,
        ephemeral_key,
        ciphertext: *ciphertext
            .first_chunk()
            .expect("the ciphertext has more than 52 bytes"),
    }
}

// The node only mines to Ironwood, so the Sapling and Orchard notes come from old blocks of Mainnet and
// Testnet. These tests only compare roots and paths.

#[test]
fn sapling_paths_match_the_node() {
    let blocks = [
        "main-0-419-201",
        "main-0-419-202",
        "main-0-653-601",
        "main-0-975-066",
        "main-1-687-106",
    ];
    check_stored_blocks::<Sapling>(Pool::Sapling, &blocks);
}

#[test]
fn orchard_paths_match_the_node() {
    let blocks = [
        "main-1-687-107",
        "main-1-687-118",
        "main-1-687-121",
        "test-1-842-421",
        "test-1-842-462",
        "test-1-842-467",
        "test-1-842-468",
    ];
    check_stored_blocks::<Orchard>(Pool::Orchard, &blocks);
}

/// Compares the root and the path of every note in `pool`, on a chain that only has the named blocks.
fn check_stored_blocks<P: RecoveryPool>(pool: Pool, names: &[&str]) {
    let blocks: Vec<Block> = names.iter().map(|name| stored_block(name)).collect();
    let count = |notes: usize| u64::try_from(notes).expect("a block has few notes");
    let mut tree_sizes = TreeSizes::default();
    let chain: Vec<CompactBlock> = blocks
        .iter()
        .zip(1..)
        .map(|(block, height)| {
            for transaction in &block.transactions {
                tree_sizes.sapling += count(transaction.sapling_outputs().count());
                tree_sizes.orchard += count(transaction.orchard_actions().count());
            }
            compact_block(height, block, tree_sizes)
        })
        .collect();
    let expected = NodeTree::<P>::new(&blocks);

    // The tree of a closed pool no longer grows, so a file can have all of it.
    let paths = paths_from_node_tree(pool, &expected);
    assert!(paths.sections().full_sections() > 2);
    let tree = AnchorTree::final_tree(paths.sections());
    check_all_paths(&tree, &paths, &chain, &expected);

    // A file can also end earlier. Then the tail has the last block.
    let (last, earlier) = blocks.split_last().expect("the chain has blocks");
    assert!(last.transactions.iter().any(|tx| P::leaves(tx).count() > 0));
    let mut paths = paths_from_node_tree(pool, &NodeTree::<P>::new(earlier));
    assert!(paths.sections().full_sections() > 2);
    let start = paths.tail_start();
    for block in chain.iter().filter(|block| block.height >= start) {
        paths.append_block(block);
    }
    let tree = paths.tree(expected.height);
    check_all_paths(&tree, &paths, &chain, &expected);
}

/// Compares `tree` and the path of each of its notes with the `expected` ones of the node.
fn check_all_paths<P: RecoveryPool>(
    tree: &AnchorTree,
    paths: &PathBuilder,
    chain: &[CompactBlock],
    expected: &NodeTree<P>,
) {
    let sections = paths.sections();
    assert_eq!(tree.root(), Some(expected.state().root));
    let notes = u64::try_from(expected.witnesses.len()).expect("the chain is short");
    assert_eq!(tree.notes(), notes);

    let leaves = chain.iter().flat_map(|block| block.leaves(sections.pool()));
    for (leaf, witness) in leaves.zip(&expected.witnesses) {
        let expected = witness.path();
        let position = expected.position();
        // The tail has the other notes, if there is a tail.
        let stored = (u64::from(position) < sections.notes())
            .then(|| paths.rebuild_section(chain, position));
        let path = checked_path(tree, position, &leaf, stored.as_ref());
        assert_eq!(path.siblings(), siblings(&expected));
    }
}

/// Returns what a wallet reads from a file with the section roots of `node`.
fn paths_from_node_tree<P: RecoveryPool>(pool: Pool, node: &NodeTree<P>) -> PathBuilder {
    let network = "Regtest";
    let entry = PoolSectionRoots {
        pool,
        tree: node.state(),
        sections: node.sections.clone(),
    };
    let file = encode_section_roots(network, section_level(), &[entry])
        .expect("the sections of the node fit its tree");
    PathBuilder::from_file(&file, network, section_level(), pool, &node.state())
}

/// The recovery tree of a closed pool from the tree code of the node, for a chain that starts at
/// height 1.
struct NodeTree<P: RecoveryPool> {
    tree: RecoveryTree<P, CLOSED_POOL_DEPTH>,
    /// The path of every note.
    witnesses: Vec<RecoveryWitness<P, CLOSED_POOL_DEPTH>>,
    /// Every section. The last one can have room for more notes.
    sections: Vec<SectionRoot>,
    height: u32,
    block_hash: [u8; 32],
}

impl<P: RecoveryPool> NodeTree<P> {
    fn new(blocks: &[Block]) -> Self {
        let mut node = Self {
            tree: RecoveryTree::default(),
            witnesses: Vec::new(),
            sections: Vec::new(),
            height: 0,
            block_hash: [0; 32],
        };
        for block in blocks {
            node.height += 1;
            node.block_hash = block.hash().0;
            for leaf in block.transactions.iter().flat_map(|tx| P::leaves(tx)) {
                node.append(leaf);
            }
        }
        if !node.last_section_is_full() {
            node.push_last_section();
        }
        node
    }

    fn append(&mut self, leaf: P::Leaf) {
        self.tree.append(&[leaf]).expect("the tree has room");
        for witness in &mut self.witnesses {
            witness.append(&[leaf]);
        }
        let witness = self.tree.witness_last().expect("the tree has a note");
        self.witnesses.push(witness);
        if self.last_section_is_full() {
            self.push_last_section();
        }
    }

    fn last_section_is_full(&self) -> bool {
        self.tree.size().is_multiple_of(section_level().notes())
    }

    fn push_last_section(&mut self) {
        let root = self.tree.last_subtree_root(LEVEL);
        self.sections.push(SectionRoot {
            root: root.expect("the tree has a note").to_bytes(),
            end_height: self.height,
        });
    }

    fn state(&self) -> TreeState {
        TreeState {
            height: self.height,
            block_hash: self.block_hash,
            notes: self.tree.size(),
            root: self.tree.root().expect("the tree has notes").to_bytes(),
        }
    }
}

/// Reads a block from the test vectors of the node.
fn stored_block(name: &str) -> Block {
    let path = format!(
        "{}/../../crates/zakura-test/src/vectors/block-{name}.txt",
        env!("CARGO_MANIFEST_DIR")
    );
    hex::decode(
        std::fs::read_to_string(path)
            .expect("the block is readable")
            .trim(),
    )
    .expect("the block is hex")
    .zcash_deserialize_into()
    .expect("the block is valid")
}

//! Tests for block body spills and for the block data that chains keep in memory.

use std::{
    io::{Seek, SeekFrom, Write},
    panic::{catch_unwind, AssertUnwindSafe},
    sync::Arc,
};

use zakura_chain::{
    block::Block, parallel::tree::NoteCommitmentTrees, parameters::Network,
    serialization::ZcashDeserializeInto, value_balance::ValueBalance,
};

use crate::{
    arbitrary::Prepare,
    service::{
        finalized_state::{serialized_block_size, FinalizedState},
        non_finalized_state::NonFinalizedState,
        read,
    },
    tests::FakeChainHelper,
    Config,
};

use super::*;

fn vector_blocks() -> impl Iterator<Item = BlockHandle> {
    zakura_test::vectors::BLOCKS.iter().map(|bytes| {
        let block: Block = bytes
            .zcash_deserialize_into()
            .expect("test vectors contain valid blocks");
        Arc::new(block).into()
    })
}

/// Spills `block`, and returns its body after the spill thread is done with it.
fn spill(store: &SpillStore, block: &BlockHandle) -> StoredBlockBodyCell {
    let body = StoredBlockBodyCell::new(block.clone());
    store.enqueue_spill(body.clone());
    store.flush();
    body
}

/// A process that crashes can't delete its spill files, so they must have no name to delete.
#[test]
fn spill_files_leave_nothing_in_their_directory() {
    let _init_guard = zakura_test::init();
    let dir = tempfile::tempdir().expect("a temporary directory can be created");
    let block = vector_blocks().next().expect("there are test vectors");

    let store = SpillStore::new(dir.path().to_owned());
    let body = spill(&store, &block);

    assert!(body.is_spilled());
    assert_eq!(body.load_block(), block);
    let entries = std::fs::read_dir(dir.path()).expect("the directory still exists");
    assert_eq!(entries.count(), 0);
}

#[test]
fn a_store_without_a_directory_keeps_bodies_in_memory() {
    let _init_guard = zakura_test::init();
    let block = vector_blocks().next().expect("there are test vectors");

    assert!(!spill(&SpillStore::default(), &block).is_spilled());
}

/// A full disk must cost only the memory of the bodies that don't fit, and only until the disk
/// has space.
#[test]
fn bodies_that_could_not_be_written_are_spilled_later() {
    let _init_guard = zakura_test::init();
    let parent = tempfile::tempdir().expect("a temporary directory can be created");
    let dir = parent.path().join("missing");
    let blocks: Vec<_> = vector_blocks().take(4).collect();

    let store = SpillStore::new(dir.clone());
    let mut bodies: Vec<_> = blocks[..3]
        .iter()
        .map(|block| spill(&store, block))
        .collect();
    assert!(bodies.iter().all(|body| !body.is_spilled()));

    std::fs::create_dir(&dir).expect("the parent directory exists");
    bodies.push(spill(&store, &blocks[3]));

    for (body, block) in bodies.iter().zip(&blocks) {
        assert!(body.is_spilled());
        assert_eq!(body.load_block(), *block);
    }
}

/// A write that fails part way leaves some of its bytes in the file.
#[test]
fn a_partial_write_does_not_move_the_next_block() {
    let _init_guard = zakura_test::init();
    let dir = tempfile::tempdir().expect("a temporary directory can be created");
    let blocks: Vec<_> = vector_blocks().take(2).collect();
    let mut writer = SpillWriter {
        dir: dir.path().to_owned(),
        active: None,
    };
    let mut scratch = Vec::new();

    let first = writer
        .write_block(&blocks[0], &mut scratch)
        .expect("the disk has space");
    let mut file = &*first.file;
    file.seek(SeekFrom::End(0)).expect("the file is open");
    file.write_all(b"partial").expect("the disk has space");
    let second = writer
        .write_block(&blocks[1], &mut scratch)
        .expect("the disk has space");

    for (spilled, block) in [(first, &blocks[0]), (second, &blocks[1])] {
        let read = spilled.read_raw_block().expect("the bytes are intact");
        assert_eq!(read, block.zcash_serialize_to_vec().unwrap());
    }
}

/// Reading one transaction must find the same damage as reading the whole block.
#[test]
fn a_damaged_transaction_is_not_returned() {
    let _init_guard = zakura_test::init();
    let dir = tempfile::tempdir().expect("a temporary directory can be created");
    let block = vector_blocks()
        .find(|block| block.view().transactions().len() > 1)
        .expect("a test vector has several transactions");
    let body = spill(&SpillStore::new(dir.path().to_owned()), &block);
    let StoredBlockBody::Spilled(spilled) = body.snapshot() else {
        panic!("the disk has space");
    };

    // The last bytes of these transactions are a number, so the damaged transaction still decodes.
    let last_byte = spilled.record_range(1).end - 1;
    let offset = spilled.block_offset + u64::try_from(last_byte).unwrap();
    let mut byte = [0];
    read_exact_at(&spilled.file, &mut byte, offset).expect("the bytes were written");
    write_all_at(&spilled.file, &[!byte[0]], offset).expect("the disk has space");

    assert!(spilled.read_transaction(0).is_err());
    assert!(spilled.read_block().is_err());
    let intact = spilled.read_transaction(1).expect("only one is damaged");
    assert_eq!(intact.as_ref(), block.view().transactions().nth(1));
    let past_the_end = block.view().transactions().len();
    assert!(spilled.read_transaction(past_the_end).unwrap().is_none());
}

/// A caller must not take an unreadable block for a block that isn't in the state.
#[test]
fn reading_a_damaged_block_is_not_a_missing_block() {
    let _init_guard = zakura_test::init();
    let network = Network::Mainnet;
    let finalized = FinalizedState::new(&Config::ephemeral(), &network)
        .expect("an ephemeral database can be opened");
    finalized.set_finalized_value_pool(ValueBalance::fake_populated_pool());
    // The children of a block before Heartwood need no history tree.
    let mut block: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_653599_BYTES
        .zcash_deserialize_into()
        .expect("the test vector is a valid block");
    let first = block.hash();
    let mut state = NonFinalizedState::new(&network);
    state
        .commit_new_chain(block.clone().prepare(), &finalized)
        .expect("the first block is valid");
    for _ in 0..NON_FINALIZED_IN_MEMORY_BODY_DEPTH {
        block = block.make_fake_child().set_work(10);
        state
            .commit_block(block.clone().prepare(), &finalized)
            .expect("each child is valid");
    }
    let chain = state.best_chain().expect("the state has a chain");
    chain.flush_body_spills();
    let read = || {
        read::block(Some(chain), &finalized.db, first.into())
            .expect("nothing else uses read memory")
    };
    assert_eq!(read().expect("the block is in the chain").hash(), first);

    let spilled = chain
        .block(first.into())
        .expect("the block is in the chain");
    let StoredBlockBody::Spilled(spilled) = spilled.body.snapshot() else {
        panic!("the disk has space");
    };
    write_all_at(&spilled.file, &[0; 32], spilled.block_offset).expect("the disk has space");

    assert!(catch_unwind(AssertUnwindSafe(read)).is_err());
}

/// A chain doesn't update its note commitment trees for a block without shielded data, so every
/// block that changes a tree must be marked, whatever the versions of its transactions.
#[test]
fn a_block_without_shielded_data_changes_no_note_commitment_tree() {
    let _init_guard = zakura_test::init();
    let (mut with_shielded_data, mut without_shielded_data) = (0, 0);

    for block in vector_blocks() {
        let (shielded, _) =
            BlockShieldedNullifiers::from_block_with_transactions_size(block.view());

        let mut trees = NoteCommitmentTrees::default();
        trees
            .update_trees_parallel(block.view())
            .expect("one block does not fill a tree");
        let changes_trees = trees != NoteCommitmentTrees::default();

        assert!(
            shielded.has_shielded_data || !changes_trees,
            "the block at {:?} changes a tree",
            block.coinbase_height(),
        );
        if shielded.has_shielded_data {
            with_shielded_data += 1;
        } else {
            without_shielded_data += 1;
        }
    }

    assert!(with_shielded_data > 0);
    assert!(without_shielded_data > 0);
}

/// The state reads a block with more than [`TRANSACTIONS_PER_TASK`] transactions in parallel.
#[test]
fn a_large_block_has_the_same_size_and_nullifiers_read_in_parallel() {
    let _init_guard = zakura_test::init();
    let blocks: Vec<Arc<Block>> = zakura_test::vectors::BLOCKS
        .iter()
        .map(|bytes| {
            bytes
                .zcash_deserialize_into()
                .expect("test vectors are valid blocks")
        })
        .collect();
    let transactions: Vec<_> = blocks
        .iter()
        .flat_map(|block| block.transactions.iter().cloned())
        .cycle()
        .take(3 * TRANSACTIONS_PER_TASK + 1)
        .collect();
    let block: BlockHandle = Arc::new(Block {
        header: blocks[0].header.clone(),
        transactions: transactions.clone(),
    })
    .into();

    let (shielded, size) = BlockShieldedNullifiers::from_block_with_transactions_size(block.view());

    assert!(shielded.has_shielded_data);
    let in_order = || transactions.iter();
    let sprout: Vec<_> = in_order()
        .flat_map(|tx| tx.sprout_nullifiers())
        .copied()
        .collect();
    let sapling: Vec<_> = in_order()
        .flat_map(|tx| tx.sapling_nullifiers())
        .copied()
        .collect();
    let orchard: Vec<_> = in_order()
        .flat_map(|tx| tx.orchard_nullifiers())
        .copied()
        .collect();
    assert!(!sprout.is_empty() && !sapling.is_empty() && !orchard.is_empty());
    assert_eq!(shielded.sprout, sprout);
    assert_eq!(shielded.sapling, sapling);
    assert_eq!(shielded.orchard, orchard);
    assert_eq!(
        serialized_block_size(block.view(), size),
        block.zcash_serialized_size()
    );
}

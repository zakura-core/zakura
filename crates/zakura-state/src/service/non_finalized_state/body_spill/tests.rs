//! Tests for block body spills and for the block data that chains keep in memory.

use std::sync::Arc;

use zakura_chain::{
    block::Block, parallel::tree::NoteCommitmentTrees, serialization::ZcashDeserializeInto,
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

/// A chain doesn't update its note commitment trees for a block without shielded data, so every
/// block that changes a tree must be marked, whatever the versions of its transactions.
#[test]
fn a_block_without_shielded_data_changes_no_note_commitment_tree() {
    let _init_guard = zakura_test::init();
    let (mut with_shielded_data, mut without_shielded_data) = (0, 0);

    for block in vector_blocks() {
        let shielded = BlockShieldedNullifiers::from_block(&block);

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
        for (nullifiers, expected) in [
            (
                shielded.sprout.len(),
                block
                    .view()
                    .transactions()
                    .flat_map(|tx| tx.sprout_nullifiers())
                    .count(),
            ),
            (
                shielded.sapling.len(),
                block
                    .view()
                    .transactions()
                    .flat_map(|tx| tx.sapling_nullifiers())
                    .count(),
            ),
            (
                shielded.orchard.len(),
                block
                    .view()
                    .transactions()
                    .flat_map(|tx| tx.orchard_nullifiers())
                    .count(),
            ),
        ] {
            assert_eq!(nullifiers, expected);
        }

        if shielded.has_shielded_data {
            with_shielded_data += 1;
        } else {
            without_shielded_data += 1;
        }
    }

    assert!(with_shielded_data > 0);
    assert!(without_shielded_data > 0);
}

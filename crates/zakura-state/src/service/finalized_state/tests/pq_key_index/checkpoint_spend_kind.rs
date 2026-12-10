//! A checkpoint-verified block skips contextual validation, so the block writer checks that
//! each input spends a coin of its own kind, and refuses the block with an error before
//! writing anything.

use super::*;
use crate::{CommitBlockError, CommitCheckpointVerifiedError, ValidateContextError};

fn legacy_out(zatoshis: i64, address: &Address) -> transparent::Output {
    transparent::Output::new(amount(zatoshis), address.script())
}

/// Commits heights 0 to 2, then tries a height 3 block holding `transaction`, and returns the
/// state with the commit error.
fn commit_height_3_with(
    chain: &TestChain,
    transaction: Arc<Transaction>,
) -> (FinalizedState, CommitCheckpointVerifiedError) {
    let mut state = FinalizedState::new(&Config::ephemeral(), &Network::Mainnet).unwrap();
    commit_checkpoint(&mut state, &chain.blocks[..3]);

    let block = child_block(
        &chain.blocks[2],
        vec![
            coinbase_tx(Height(3), amount(1), &chain.address),
            transaction,
        ],
    );
    let error = state
        .commit_finalized_direct(
            CheckpointVerifiedBlock::from(block).into(),
            None,
            None,
            "PQ key index tests",
        )
        .expect_err("the wrong-kind spend is refused");
    (state, error)
}

fn spend_kind_mismatch(error: &CommitCheckpointVerifiedError) -> Option<(OutPoint, bool)> {
    match error.inner() {
        CommitBlockError::ValidateContextError(inner) => match **inner {
            ValidateContextError::TransparentSpendKindMismatch { outpoint, pq_input } => {
                Some((outpoint, pq_input))
            }
            _ => None,
        },
        _ => None,
    }
}

#[test]
fn checkpoint_commit_refuses_a_pq_input_on_a_legacy_coin() {
    let _init_guard = zakura_test::init();
    let chain = test_chain();
    let legacy_coin = outpoint(&chain.fund, 0);

    let pq_spends_legacy = v7_tx(
        &[],
        vec![legacy_out(9_000, &chain.address)],
        &[legacy_coin],
        Vec::new(),
    );
    let (state, error) = commit_height_3_with(&chain, pq_spends_legacy);

    assert_eq!(spend_kind_mismatch(&error), Some((legacy_coin, true)));
    assert_eq!(state.db.finalized_tip_height(), Some(Height(2)));
    assert!(state.db.utxo(&legacy_coin).is_some(), "nothing was written");
}

#[test]
fn checkpoint_commit_refuses_a_legacy_input_on_a_pq_coin() {
    let _init_guard = zakura_test::init();
    let chain = test_chain();
    let pq_coin = outpoint(&chain.fund, 1);

    let legacy_spends_pq = v7_tx(
        &[pq_coin],
        vec![legacy_out(9_000, &chain.address)],
        &[],
        Vec::new(),
    );
    let (state, error) = commit_height_3_with(&chain, legacy_spends_pq);

    assert_eq!(spend_kind_mismatch(&error), Some((pq_coin, false)));
    assert_eq!(state.db.finalized_tip_height(), Some(Height(2)));
    assert!(state.db.utxo(&pq_coin).is_some(), "nothing was written");
    assert!(state.db.pq_key_balance(&chain.a).unwrap().is_some());
}

#[test]
fn checkpoint_commit_accepts_pq_inputs_on_pq_coins() {
    let _init_guard = zakura_test::init();
    let chain = test_chain();
    let mut state = FinalizedState::new(&Config::ephemeral(), &Network::Mainnet).unwrap();
    commit_checkpoint(&mut state, &chain.blocks);

    assert_eq!(state.db.finalized_tip_height(), Some(Height(3)));
    assert!(state.db.utxo(&outpoint(&chain.fund, 1)).is_none());
}

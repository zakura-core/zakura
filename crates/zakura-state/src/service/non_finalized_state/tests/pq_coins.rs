//! Post-quantum (PQ) coins in the one transparent UTXO set: creating, spending and
//! reorging them, and the rule that each input kind spends only its own coin kind.
//!
//! The blocks hold v7 transactions built directly, with a PQ transparent bundle where the
//! test needs one, and are added through [`Chain::push`] like the other fixtures here.

use std::sync::Arc;

use zakura_chain::{
    amount::Amount,
    block::{Block, Height},
    parameters::{Network, NetworkUpgrade},
    transaction::{
        v7::{CoinbaseBundle, PqBundle, V7Fields, ValueDeltas},
        LockTime, Transaction,
    },
    transparent,
};

use crate::{
    arbitrary::Prepare,
    service::{check, finalized_state::FinalizedState, non_finalized_state::Chain},
    tests::FakeChainHelper,
    Config, ContextuallyVerifiedBlock, ValidateContextError,
};

use super::deep_reorg::{
    address_script, fixtures, mixed_child, set_merkle_root, TRANSFER_VALUE, TRANSPARENT_TX_INDEX,
};

const COINBASE_VALUE: i64 = 5_000;

fn v7_transaction(
    height: Height,
    inputs: Vec<transparent::Input>,
    outputs: Vec<transparent::Output>,
    pq: Option<PqBundle>,
) -> Transaction {
    Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu7_1,
        lock_time: LockTime::unlocked(),
        expiry_height: height,
        inputs,
        outputs,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            pq,
            ..V7Fields::default()
        }),
    }
}

/// A v7 coinbase that issues `COINBASE_VALUE` to one legacy output.
fn v7_coinbase(height: Height) -> Transaction {
    let value = Amount::try_from(COINBASE_VALUE).unwrap();
    let mut coinbase = v7_transaction(
        height,
        Vec::new(),
        vec![transparent::Output::new(value, address_script(2, 9))],
        None,
    );
    let Transaction::V7 { v7_fields, .. } = &mut coinbase else {
        unreachable!("v7_transaction builds a V7 transaction");
    };
    v7_fields.coinbase = Some(
        CoinbaseBundle::new(height, value, Amount::zero(), b"pq".to_vec(), None)
            .expect("the coinbase bundle fields are in range"),
    );
    v7_fields.value_deltas = ValueDeltas {
        transparent: -value,
        coinbase: value.constrain().unwrap(),
        ..Default::default()
    };
    coinbase
}

fn pq_output() -> transparent::PqOutput {
    transparent::PqOutput {
        value: Amount::try_from(TRANSFER_VALUE).unwrap(),
        lock: transparent::PqLock {
            parameters: transparent::PqParameters::Bonsai,
            commitment: [3; 32],
        },
    }
}

fn legacy_input(outpoint: transparent::OutPoint) -> transparent::Input {
    transparent::Input::PrevOut {
        outpoint,
        unlock_script: transparent::Script::new(&[]),
        sequence: u32::MAX,
    }
}

fn pq_input(outpoint: transparent::OutPoint) -> transparent::PqInput {
    transparent::PqInput {
        outpoint,
        sequence: u32::MAX,
        unlock_script: transparent::Script::new(&[0x01]),
    }
}

/// A child of `parent` holding a v7 coinbase and `transaction`.
///
/// `shape` is a pre-v7 block at `parent`'s height, which the fake child helper needs to
/// derive the child's height from its coinbase input.
fn child_with(shape: &Arc<Block>, parent: &Arc<Block>, transaction: Transaction) -> Arc<Block> {
    let mut block = Block::clone(&shape.make_fake_child());
    Arc::make_mut(&mut block.header).previous_block_hash = parent.hash();
    let height = block.coinbase_height().unwrap();
    block.transactions = vec![Arc::new(v7_coinbase(height)), Arc::new(transaction)];
    set_merkle_root(&mut block);
    Arc::new(block)
}

fn contextual(
    block: Arc<Block>,
    chain: &Chain,
    finalized: &FinalizedState,
) -> Result<ContextuallyVerifiedBlock, ValidateContextError> {
    let prepared = block.prepare();
    let spent = check::utxo::transparent_spend(&prepared, Some(chain), &finalized.db)?;
    Ok(
        ContextuallyVerifiedBlock::with_block_and_spent_utxos(&Network::Mainnet, prepared, spent)
            .unwrap(),
    )
}

#[test]
fn pq_coins_are_created_spent_and_reorged_by_kind() {
    let _guard = zakura_test::init();

    let finalized = FinalizedState::new(&Config::ephemeral(), &Network::Mainnet).unwrap();
    let (chain, template, shielded) = fixtures(false);
    let (parent, parent_contextual) = mixed_child(&template, &shielded, 0, 0);
    let before = chain.push(parent_contextual.clone()).unwrap();
    let legacy_coin = transparent::OutPoint {
        hash: parent_contextual.transaction_hashes[TRANSPARENT_TX_INDEX],
        index: 0,
    };
    let height = parent.coinbase_height().unwrap().next().unwrap();

    // A PQ input cannot spend a legacy coin.
    let wrong_kind = child_with(
        &parent,
        &parent,
        v7_transaction(
            height,
            Vec::new(),
            Vec::new(),
            Some(PqBundle {
                inputs: vec![pq_input(legacy_coin)],
                outputs: vec![pq_output()],
                value_balance: Amount::zero(),
            }),
        ),
    );
    assert!(matches!(
        contextual(wrong_kind, &before, &finalized),
        Err(ValidateContextError::TransparentSpendKindMismatch { pq_input: true, .. })
    ));

    // A legacy input moves the legacy coin into a PQ output, which has no legacy outputs
    // before it, so it is output 0.
    let create = v7_transaction(
        height,
        vec![legacy_input(legacy_coin)],
        Vec::new(),
        Some(PqBundle {
            inputs: Vec::new(),
            outputs: vec![pq_output()],
            value_balance: (-TRANSFER_VALUE).try_into().unwrap(),
        }),
    );
    let block_a = child_with(&parent, &parent, create);
    let contextual_a = contextual(block_a.clone(), &before, &finalized).unwrap();
    let pq_coin = transparent::OutPoint {
        hash: contextual_a.transaction_hashes[1],
        index: 0,
    };
    let after_a = before.clone().push(contextual_a.clone()).unwrap();
    let created = after_a
        .created_utxo(&pq_coin)
        .expect("the PQ coin is unspent");
    assert_eq!(created.pq_output(), Some(pq_output()));

    // The PQ coin stays in the transparent chain value pool: moving the same value into a
    // legacy output leaves the same pools.
    let legacy_create = v7_transaction(
        height,
        vec![legacy_input(legacy_coin)],
        vec![transparent::Output::new(
            Amount::try_from(TRANSFER_VALUE).unwrap(),
            address_script(2, 10),
        )],
        None,
    );
    let after_legacy = before
        .clone()
        .push(
            contextual(
                child_with(&parent, &parent, legacy_create),
                &before,
                &finalized,
            )
            .unwrap(),
        )
        .unwrap();
    assert_eq!(after_a.chain_value_pools, after_legacy.chain_value_pools);
    assert_ne!(after_a.chain_value_pools, before.chain_value_pools);

    // A legacy input cannot spend the PQ coin.
    let shape_a = parent.make_fake_child();
    let next_height = height.next().unwrap();
    let legacy_spend = child_with(
        &shape_a,
        &block_a,
        v7_transaction(
            next_height,
            vec![legacy_input(pq_coin)],
            vec![transparent::Output::new(
                Amount::try_from(TRANSFER_VALUE).unwrap(),
                address_script(2, 11),
            )],
            None,
        ),
    );
    assert!(matches!(
        contextual(legacy_spend, &after_a, &finalized),
        Err(ValidateContextError::TransparentSpendKindMismatch {
            pq_input: false,
            ..
        })
    ));

    // A coinbase coin spent into PQ outputs alone is not shielded, so it is refused.
    let coinbase_coin = transparent::OutPoint {
        hash: contextual_a.transaction_hashes[0],
        index: 0,
    };
    let unshielded = child_with(
        &shape_a,
        &block_a,
        v7_transaction(
            next_height,
            vec![legacy_input(coinbase_coin)],
            Vec::new(),
            Some(PqBundle {
                inputs: Vec::new(),
                outputs: vec![transparent::PqOutput {
                    value: Amount::try_from(COINBASE_VALUE).unwrap(),
                    ..pq_output()
                }],
                value_balance: (-COINBASE_VALUE).try_into().unwrap(),
            }),
        ),
    );
    assert!(matches!(
        contextual(unshielded, &after_a, &finalized),
        Err(ValidateContextError::UnshieldedTransparentCoinbaseSpend { .. })
    ));

    // A PQ input can, and the spend is tracked like a legacy one.
    let pq_spend = child_with(
        &shape_a,
        &block_a,
        v7_transaction(
            next_height,
            Vec::new(),
            vec![transparent::Output::new(
                Amount::try_from(TRANSFER_VALUE).unwrap(),
                address_script(2, 12),
            )],
            Some(PqBundle {
                inputs: vec![pq_input(pq_coin)],
                outputs: Vec::new(),
                value_balance: TRANSFER_VALUE.try_into().unwrap(),
            }),
        ),
    );
    let contextual_b = contextual(pq_spend, &after_a, &finalized).unwrap();
    assert!(contextual_b.spent_outputs[&pq_coin].utxo.is_pq());
    let after_b = after_a.clone().push(contextual_b).unwrap();
    assert!(after_b.spent_utxos.contains_key(&pq_coin));
    assert!(!after_b.unspent_utxos().contains_key(&pq_coin));
    // A reorg back to the parent removes the PQ coin and its spend.
    let rolled_back = after_b.fork(parent.hash()).unwrap();
    assert!(rolled_back.eq_internal_state(&before));
    assert!(rolled_back.created_utxo(&pq_coin).is_none());
}

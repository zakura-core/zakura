//! Post-quantum (PQ) coins in the one transparent UTXO set: creating, spending and
//! reorging them, and the rule that each input kind spends only its own coin kind.
//!
//! The blocks hold v7 transactions built directly, with PQ inputs and outputs where the
//! test needs them, and are added through [`Chain::push`] like the other fixtures here.

use std::{collections::HashMap, sync::Arc};

use zakura_chain::{
    amount::Amount,
    block::{Block, Height},
    parameters::{Network, NetworkUpgrade},
    serialization::ZcashDeserializeInto,
    transaction::{
        self,
        arbitrary::with_coins_of,
        v7::{CoinbaseBundle, V7Fields, ValueDeltas},
        LockTime, Transaction,
    },
    transparent,
};

use crate::{
    arbitrary::Prepare,
    service::{check, finalized_state::FinalizedState, non_finalized_state::Chain},
    tests::FakeChainHelper,
    Config, ContextuallyVerifiedBlock, ParentUtxos, ValidateContextError,
};

use super::deep_reorg::{
    address_script, fixtures, mixed_child, set_merkle_root, TRANSFER_VALUE, TRANSPARENT_TX_INDEX,
};

const COINBASE_VALUE: i64 = 5_000;

pub(super) fn v7_transaction(
    height: Height,
    inputs: Vec<transparent::Input>,
    outputs: Vec<transparent::Output>,
    pq_inputs: Vec<transparent::PqInput>,
    pq_outputs: Vec<transparent::PqOutput>,
) -> Transaction {
    Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: height,
        inputs,
        outputs,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            pq_inputs,
            pq_outputs,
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
        Vec::new(),
        Vec::new(),
    );
    let Transaction::V7 { v7_fields, .. } = &mut coinbase else {
        unreachable!("v7_transaction builds a V7 transaction");
    };
    v7_fields.coinbase = Some(
        CoinbaseBundle::new(height, value, Vec::new(), b"pq".to_vec(), None)
            .expect("the coinbase bundle fields are in range"),
    );
    v7_fields.value_deltas = ValueDeltas {
        transparent: -value,
        coinbase: value.constrain().unwrap(),
        ..Default::default()
    };
    coinbase
}

pub(super) fn pq_output() -> transparent::PqOutput {
    transparent::PqOutput {
        value: Amount::try_from(TRANSFER_VALUE).unwrap(),
        lock: transparent::PqLock {
            parameters: transparent::PqParameters::Bonsai,
            commitment: [3; 32],
        },
    }
}

pub(super) fn legacy_input(outpoint: transparent::OutPoint) -> transparent::Input {
    transparent::Input::PrevOut {
        outpoint,
        unlock_script: transparent::Script::new(&[]),
        sequence: u32::MAX,
    }
}

pub(super) fn pq_input(outpoint: transparent::OutPoint) -> transparent::PqInput {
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
pub(super) fn child_with(
    shape: &Arc<Block>,
    parent: &Arc<Block>,
    transaction: Transaction,
) -> Arc<Block> {
    let mut block = Block::clone(&shape.make_fake_child());
    Arc::make_mut(&mut block.header).previous_block_hash = parent.hash();
    let height = block.coinbase_height().unwrap();
    block.transactions = vec![Arc::new(v7_coinbase(height)), Arc::new(transaction)];
    set_merkle_root(&mut block);
    Arc::new(block)
}

pub(super) fn contextual(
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
            vec![pq_input(legacy_coin)],
            vec![pq_output()],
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
        Vec::new(),
        vec![pq_output()],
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
        Vec::new(),
        Vec::new(),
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
            Vec::new(),
            Vec::new(),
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
            Vec::new(),
            vec![transparent::PqOutput {
                value: Amount::try_from(COINBASE_VALUE).unwrap(),
                ..pq_output()
            }],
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
            vec![pq_input(pq_coin)],
            Vec::new(),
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

/// Bonsai payments with different notes can spend the legacy and the PQ coin that another one made,
/// also in its block, but only one of them until a rollback.
#[test]
fn bonsai_payments_spend_their_coins_once_until_rollback() {
    let _guard = zakura_test::init();

    let finalized = FinalizedState::new(&Config::ephemeral(), &Network::Mainnet).unwrap();
    let (chain, template, shielded) = fixtures(false);
    let (parent, parent_contextual) = mixed_child(&template, &shielded, 0, 0);
    let before = chain.push(parent_contextual).unwrap();
    let height = parent.coinbase_height().unwrap().next().unwrap();
    let payment = |bytes: &[u8], coins: &Transaction| -> Transaction {
        let bytes = with_coins_of(bytes, coins, 0);
        bytes.zcash_deserialize_into().unwrap()
    };

    let value = Amount::try_from(TRANSFER_VALUE).unwrap();
    let outputs = vec![transparent::Output::new(value, address_script(2, 10))];
    let create = payment(
        include_bytes!("../../../../../zakura-chain/src/transaction/v7/tests/payment-2x2.bin"),
        &v7_transaction(height, Vec::new(), outputs, Vec::new(), vec![pq_output()]),
    );
    let coin = |index| transparent::OutPoint {
        hash: create.hash(),
        index,
    };
    let (legacy_coin, pq_coin) = (coin(0), coin(1));
    let spends = v7_transaction(
        height,
        vec![legacy_input(legacy_coin)],
        Vec::new(),
        vec![pq_input(pq_coin)],
        Vec::new(),
    );
    let [first, second] = [
        include_bytes!("../../../../../zakura-chain/src/transaction/v7/tests/payment-5x5.bin")
            .as_slice(),
        include_bytes!("../../../../../zakura-chain/src/transaction/v7/tests/mixed-payment.bin")
            .as_slice(),
    ]
    .map(|bytes| payment(bytes, &spends));

    // The same block can have the coins and one spend after them.
    let with_more = |transaction: &Transaction, more: &[&Transaction]| {
        let mut block = Block::clone(&child_with(&parent, &parent, transaction.clone()));
        let more = more
            .iter()
            .map(|&transaction| Arc::new(transaction.clone()));
        block.transactions.extend(more);
        set_merkle_root(&mut block);
        contextual(Arc::new(block), &before, &finalized)
    };
    let together = with_more(&create, &[&first]).unwrap();
    let together = before.clone().push(together).unwrap();
    assert!([legacy_coin, pq_coin]
        .iter()
        .all(|coin| together.spent_utxos.contains_key(coin)));
    assert!(matches!(
        with_more(&first, &[&create]),
        Err(ValidateContextError::EarlyTransparentSpend { .. })
    ));
    assert!(matches!(
        with_more(&create, &[&first, &second]),
        Err(ValidateContextError::DuplicateTransparentSpend { .. })
    ));

    // So can the next blocks.
    let block_a = child_with(&parent, &parent, create.clone());
    let contextual_a = contextual(block_a.clone(), &before, &finalized).unwrap();
    let after_a = before.clone().push(contextual_a).unwrap();
    assert!(!after_a.created_utxo(&legacy_coin).unwrap().is_pq());
    assert!(after_a.created_utxo(&pq_coin).unwrap().is_pq());
    let shape_a = parent.make_fake_child();
    let block_b = child_with(&shape_a, &block_a, first);
    let contextual_b = contextual(block_b.clone(), &after_a, &finalized).unwrap();
    let after_b = after_a.clone().push(contextual_b).unwrap();
    let again = child_with(&shape_a.make_fake_child(), &block_b, second.clone());
    assert!(matches!(
        contextual(again, &after_b, &finalized),
        Err(ValidateContextError::DuplicateTransparentSpend { .. })
    ));

    // A rollback makes the coins spendable again, and then removes them.
    let rolled_back = after_b.fork(block_a.hash()).unwrap();
    assert!(rolled_back.eq_internal_state(&after_a));
    let replacement = child_with(&shape_a, &block_a, second);
    contextual(replacement, &rolled_back, &finalized).unwrap();
    let rolled_back = after_b.fork(parent.hash()).unwrap();
    assert!(rolled_back.eq_internal_state(&before));
}

/// Checks contextual PQ and cross-kind double-spend rejection within the same block, across
/// non-finalized blocks, and against out-of-order intra-block PQ spends.
///
/// Properties: N-T10, PP-84, PP-87.
#[test]
fn pq_and_cross_kind_double_spends_are_rejected_in_block_and_across_blocks() {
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

    // Create a PQ coin at `height`.
    let create = v7_transaction(
        height,
        vec![legacy_input(legacy_coin)],
        Vec::new(),
        Vec::new(),
        vec![pq_output()],
    );
    let block_a = child_with(&parent, &parent, create);
    let contextual_a = contextual(block_a.clone(), &before, &finalized).unwrap();
    let pq_coin = transparent::OutPoint {
        hash: contextual_a.transaction_hashes[1],
        index: 0,
    };
    let after_a = before.clone().push(contextual_a).unwrap();

    let shape_a = parent.make_fake_child();
    let next_height = height.next().unwrap();
    let make_block_with_txs =
        |shape: &Arc<Block>, parent_blk: &Arc<Block>, txs: Vec<Transaction>| {
            let mut block = Block::clone(&shape.make_fake_child());
            Arc::make_mut(&mut block.header).previous_block_hash = parent_blk.hash();
            let h = block.coinbase_height().unwrap();
            let mut all = vec![Arc::new(v7_coinbase(h))];
            all.extend(txs.into_iter().map(Arc::new));
            block.transactions = all;
            set_merkle_root(&mut block);
            Arc::new(block)
        };

    // 1. Two transactions in the same block both spending `pq_coin` via PQ inputs ->
    //    DuplicateTransparentSpend in the same block.
    let spend1 = v7_transaction(
        next_height,
        Vec::new(),
        vec![transparent::Output::new(
            Amount::try_from(TRANSFER_VALUE).unwrap(),
            address_script(2, 20),
        )],
        vec![pq_input(pq_coin)],
        Vec::new(),
    );
    let spend2 = v7_transaction(
        next_height,
        Vec::new(),
        vec![transparent::Output::new(
            Amount::try_from(TRANSFER_VALUE).unwrap(),
            address_script(2, 21),
        )],
        vec![pq_input(pq_coin)],
        Vec::new(),
    );
    let same_block_dup = make_block_with_txs(&shape_a, &block_a, vec![spend1.clone(), spend2]);
    assert!(matches!(
        contextual(same_block_dup, &after_a, &finalized),
        Err(ValidateContextError::DuplicateTransparentSpend {
            outpoint,
            location: "the same block",
        }) if outpoint == pq_coin
    ));

    // 2. Two transactions in the same block where tx1 spends `pq_coin` via PQ input and tx2
    //    attempts to spend `pq_coin` via legacy input -> rejected (kind mismatch runs before
    //    same-block duplicate insert).
    let legacy_dup = v7_transaction(
        next_height,
        vec![legacy_input(pq_coin)],
        vec![transparent::Output::new(
            Amount::try_from(TRANSFER_VALUE).unwrap(),
            address_script(2, 22),
        )],
        Vec::new(),
        Vec::new(),
    );
    let cross_kind_same_block =
        make_block_with_txs(&shape_a, &block_a, vec![spend1.clone(), legacy_dup.clone()]);
    assert!(matches!(
        contextual(cross_kind_same_block, &after_a, &finalized),
        Err(ValidateContextError::TransparentSpendKindMismatch {
            outpoint,
            pq_input: false,
        }) if outpoint == pq_coin
    ));

    // 3. Out-of-order intra-block PQ spend: tx1 spends a PQ coin created by tx2 -> EarlyTransparentSpend.
    let later_create = v7_transaction(
        next_height,
        Vec::new(),
        Vec::new(),
        vec![pq_input(pq_coin)],
        vec![pq_output()],
    );
    let later_op = transparent::OutPoint {
        hash: later_create.hash(),
        index: 0,
    };
    let early_spend = v7_transaction(
        next_height,
        Vec::new(),
        vec![transparent::Output::new(
            Amount::try_from(TRANSFER_VALUE).unwrap(),
            address_script(2, 23),
        )],
        vec![pq_input(later_op)],
        Vec::new(),
    );
    let early_block = make_block_with_txs(&shape_a, &block_a, vec![early_spend, later_create]);
    assert!(matches!(
        contextual(early_block, &after_a, &finalized),
        Err(ValidateContextError::EarlyTransparentSpend { outpoint }) if outpoint == later_op
    ));

    // 4. Commit a valid spend of `pq_coin`, then attempt to double-spend it in the next block
    //    via both a PQ input and a legacy input -> DuplicateTransparentSpend in non-finalized chain.
    let block_b = make_block_with_txs(&shape_a, &block_a, vec![spend1.clone()]);
    let contextual_b = contextual(block_b.clone(), &after_a, &finalized).unwrap();
    let after_b = after_a.clone().push(contextual_b).unwrap();
    let shape_b = shape_a.make_fake_child();
    let height_c = next_height.next().unwrap();

    for (label, rival_tx) in [
        (
            "pq re-spend",
            v7_transaction(
                height_c,
                Vec::new(),
                vec![transparent::Output::new(
                    Amount::try_from(TRANSFER_VALUE).unwrap(),
                    address_script(2, 24),
                )],
                vec![pq_input(pq_coin)],
                Vec::new(),
            ),
        ),
        (
            "legacy re-spend of spent pq coin",
            v7_transaction(
                height_c,
                vec![legacy_input(pq_coin)],
                vec![transparent::Output::new(
                    Amount::try_from(TRANSFER_VALUE).unwrap(),
                    address_script(2, 25),
                )],
                Vec::new(),
                Vec::new(),
            ),
        ),
    ] {
        let double_spend_block = make_block_with_txs(&shape_b, &block_b, vec![rival_tx]);
        assert!(
            matches!(
                contextual(double_spend_block, &after_b, &finalized),
                Err(ValidateContextError::DuplicateTransparentSpend {
                    outpoint,
                    location: "the non-finalized chain",
                }) if outpoint == pq_coin
            ),
            "{label} must fail with DuplicateTransparentSpend"
        );
    }
}

/// Splitting a large block between tasks changes neither the reported error nor the value
/// balances: the first invalid spend in block order wins, whichever task finds it.
#[test]
fn large_blocks_report_the_first_invalid_spend_in_block_order() {
    let _guard = zakura_test::init();

    let finalized = FinalizedState::new(&Config::ephemeral(), &Network::Mainnet).unwrap();
    let (_, template, _) = fixtures(false);
    let height = template.coinbase_height().unwrap().next().unwrap();
    let task = check::utxo::TRANSACTIONS_PER_TASK;
    let coin = |index: usize| {
        let mut hash = [0; 32];
        hash[..8].copy_from_slice(&index.to_le_bytes());
        transparent::OutPoint {
            hash: transaction::Hash(hash),
            index: 0,
        }
    };
    let coins: HashMap<_, _> = (0..3 * task)
        .map(|index| {
            let coin_height = template.coinbase_height().unwrap();
            let output = transparent::OrderedUtxo::new_pq(pq_output(), coin_height, 1);
            (coin(index), output)
        })
        .collect();
    let missing = coin(3 * task);

    // Transaction `index + 1` spends coin `index`, unless `replaced` changes its input or value.
    // The last transaction spends the last two coins.
    let check = |retained: &HashMap<_, _>, replaced: &[(usize, transparent::OutPoint, i64)]| {
        let mut block = Block::clone(&child_with(
            &template,
            &template,
            v7_transaction(height, vec![], vec![], vec![], vec![]),
        ));
        block.transactions.truncate(1);
        block.transactions.extend((0..3 * task - 1).map(|index| {
            let (_, spent, value) = replaced
                .iter()
                .copied()
                .find(|(replaced, _, _)| *replaced == index)
                .unwrap_or((index, coin(index), TRANSFER_VALUE));
            let output = transparent::PqOutput {
                value: Amount::try_from(value).unwrap(),
                ..pq_output()
            };
            let mut inputs = vec![pq_input(spent)];
            if index == 3 * task - 2 {
                inputs.push(pq_input(coin(index + 1)));
            }
            Arc::new(v7_transaction(height, vec![], vec![], inputs, vec![output]))
        }));
        set_merkle_root(&mut block);
        let mut prepared = Arc::new(block).prepare();
        prepared.parent_utxos =
            Arc::new(ParentUtxos::new_for_test(template.hash(), retained.clone()));
        let result =
            check::utxo::transparent_spend_and_value_balances(&prepared, None, &finalized.db);
        (prepared, result)
    };

    let (prepared, result) = check(&coins, &[]);
    let (spent, value_balances) = result.expect("every spend is valid");
    assert_eq!(*spent, coins);
    // The block keeps the verifier's outputs instead of a copy of them.
    assert!(Arc::ptr_eq(&spent, prepared.parent_utxos.shared()));
    let block = prepared.block.view();
    let serial: Vec<_> = block
        .transactions()
        .map(|transaction| transaction.value_balance_from_ordered_utxos(&spent))
        .collect();
    assert_eq!(value_balances, serial);
    assert_eq!(
        block.chain_value_pool_change_from_transaction_balances(
            &Network::Mainnet,
            value_balances,
            None,
        ),
        block.chain_value_pool_change_from_ordered_utxos(&Network::Mainnet, &spent, None),
    );

    let (middle, last) = (task + 5, 2 * task + 5);

    // The block keeps only the outputs that it spends, even if the verifier passes on others.
    let mut more_coins = coins.clone();
    more_coins.insert(missing, coins[&coin(0)].clone());
    assert_eq!(*check(&more_coins, &[]).1.unwrap().0, coins);
    // As many spends as outputs, but not of the same coins.
    let mut other_coins = more_coins;
    other_coins.remove(&coin(last));
    let (_, result) = check(&other_coins, &[]);
    assert!(matches!(
        result,
        Err(ValidateContextError::MissingTransparentOutput { outpoint, .. })
            if outpoint == coin(last)
    ));

    let (_, result) = check(
        &coins,
        &[
            (middle, missing, TRANSFER_VALUE),
            (last, coin(0), TRANSFER_VALUE),
        ],
    );
    assert!(matches!(
        result,
        Err(ValidateContextError::MissingTransparentOutput { outpoint, .. }) if outpoint == missing
    ));
    let (_, result) = check(
        &coins,
        &[
            (middle, coin(0), TRANSFER_VALUE),
            (last, missing, TRANSFER_VALUE),
        ],
    );
    assert!(matches!(
        result,
        Err(ValidateContextError::DuplicateTransparentSpend { outpoint, .. })
            if outpoint == coin(0)
    ));

    // An overspend is reported after every spend is checked, at its own transaction index.
    let overspend = [
        (middle, coin(middle), TRANSFER_VALUE + 1),
        (last, coin(last), TRANSFER_VALUE + 1),
    ];
    assert!(matches!(
        check(&coins, &overspend).1,
        Err(ValidateContextError::NegativeRemainingTransactionValue { tx_index_in_block, .. })
            if tx_index_in_block == middle + 1
    ));

    // An invalid spend in a later task takes precedence over an earlier overspend.
    let (_, result) = check(
        &coins,
        &[
            (middle, coin(middle), TRANSFER_VALUE + 1),
            (last, missing, TRANSFER_VALUE),
        ],
    );
    assert!(matches!(
        result,
        Err(ValidateContextError::MissingTransparentOutput { outpoint, .. }) if outpoint == missing
    ));
}

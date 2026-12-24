//! Per-block transparent address indexes, and finalized entries left in shared chain indexes.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

use zakura_chain::{
    amount::{Amount, NegativeAllowed, NonNegative, MAX_MONEY},
    block::{Block, Height},
    parameters::Network,
    serialization::ZcashDeserializeInto,
    transaction::{self, LockTime, Transaction},
    transparent,
    value_balance::ValueBalance,
};

use crate::service::non_finalized_state::NON_FINALIZED_IN_MEMORY_BODY_DEPTH;

use crate::{
    arbitrary::Prepare, tests::FakeChainHelper, ContextuallyVerifiedBlock, OutputLocation,
    TransactionLocation,
};

use super::{
    super::{sum_balance_changes, Chain},
    AddressBlockTransfers, AddressKey,
};

const VALUE: i64 = 1_000;

#[test]
fn duplicate_spends_in_one_block_panic_during_push() {
    for starts_empty in [false, true] {
        let (chain, template) = chain_and_template(false);
        let chain = if starts_empty {
            empty_chain_at(template.coinbase_height().unwrap())
        } else {
            chain
        };
        let (mut block, _) = child_with_spends(&template, 0, 2);
        let transactions = &mut Arc::make_mut(&mut block).transactions;
        let inputs = transactions[1].inputs().to_vec();
        match Arc::make_mut(&mut transactions[2]) {
            Transaction::V4 { inputs: second, .. } => *second = inputs,
            _ => unreachable!("the fixture creates V4 transactions"),
        }
        let contextual = ContextuallyVerifiedBlock::with_block_and_spent_utxos(
            &Network::Mainnet,
            block.prepare(),
            HashMap::from([finalized_output(0)]),
        )
        .expect("each transaction preserves value");
        assert_push_panics(chain, contextual, "unexpected duplicate spent output");
    }
}

#[test]
fn duplicate_transactions_in_one_block_panic_during_push() {
    for starts_empty in [false, true] {
        let (chain, template) = chain_and_template(false);
        let chain = if starts_empty {
            empty_chain_at(template.coinbase_height().unwrap())
        } else {
            chain
        };
        let (mut block, _) = child_with_spends(&template, 0, 1);
        let transactions = &mut Arc::make_mut(&mut block).transactions;
        transactions.push(transactions[1].clone());
        let contextual = ContextuallyVerifiedBlock::with_block_and_spent_utxos(
            &Network::Mainnet,
            block.prepare(),
            HashMap::from([finalized_output(0)]),
        )
        .expect("each transaction preserves value");
        assert_push_panics(
            chain,
            contextual,
            "transactions must be unique within a single chain",
        );
    }
}

fn assert_push_panics(chain: Chain, block: ContextuallyVerifiedBlock, expected: &str) {
    let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| chain.push(block)))
    else {
        panic!("pushing the invalid block must trigger its index invariant");
    };
    let message = panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic.downcast_ref::<&str>().copied())
        .expect("the invariant panic has a string message");
    assert!(message.contains(expected), "unexpected panic: {message}");
}

#[test]
fn finalized_entries_can_be_replaced_before_they_are_swept() {
    let (chain, template) = chain_and_template(false);
    let (root, contextual) = child_with_spends(&template, 0, 300);
    let mut chain = push(chain, contextual);
    // Push enough descendants to compact `root` into a 32-block epoch so finalizing `root`
    // leaves finalized residue inside that epoch until the entire epoch is finalized.
    let mut tip = root.clone();
    for i in 0..65u32 {
        let (child, contextual) = child_with_spends(&tip, 10_000 + i * 2, 1);
        chain = push(chain, contextual);
        tip = child;
    }
    chain.pop_root();
    chain.pop_root();

    let (seed, transaction) = root
        .transactions
        .iter()
        .skip(1)
        .enumerate()
        .find(|(seed, tx)| {
            let outpoint = finalized_output(u32::try_from(*seed).unwrap()).0;
            chain.tx_loc_by_hash.get(&tx.hash()).is_some()
                && chain.spent_utxos.get(&outpoint).is_some()
        })
        .expect("compacted epoch still retains finalized residue until epoch drops");
    let mut block = tip.make_fake_child();
    Arc::make_mut(&mut block)
        .transactions
        .push(transaction.clone());
    let contextual = ContextuallyVerifiedBlock::with_block_and_spent_utxos(
        &Network::Mainnet,
        block.prepare(),
        HashMap::from([finalized_output(u32::try_from(seed).unwrap())]),
    )
    .expect("the repeated transaction preserves value");
    let height = contextual.height;
    // Exercise only the index backstop: full validation would reject spending an
    // already-finalized output, but finalized index residue must allow replacement.
    let chain = push(chain, contextual);
    assert_eq!(
        chain
            .transaction_location(&transaction.hash())
            .unwrap()
            .height,
        height
    );
    assert!(chain
        .spent_utxo(&finalized_output(u32::try_from(seed).unwrap()).0)
        .is_some());
}

#[test]
fn utxo_query_resolves_outputs_across_many_transactions() {
    let (chain, template) = chain_and_template(false);
    let (mut block, contextual) = child_with_spends(&template, 0, 256);
    let height = contextual.height;
    // Include two outputs to the same address in the last transaction.
    match Arc::make_mut(&mut Arc::make_mut(&mut block).transactions[256]) {
        Transaction::V4 { outputs, .. } => {
            outputs.push(transparent::Output::new(Amount::zero(), p2pkh(1_000_255).1))
        }
        _ => unreachable!("the fixture creates V4 transactions"),
    }
    let contextual = ContextuallyVerifiedBlock::with_block_and_spent_utxos(
        &Network::Mainnet,
        block.clone().prepare(),
        contextual.spent_outputs.as_ref().clone(),
    )
    .expect("adding a zero-value output preserves the transfer values");
    let chain = push(chain, contextual);

    for seeds in [(0..256).collect::<Vec<_>>(), vec![0, 31, 127, 255]] {
        let mut addresses: HashSet<_> =
            seeds.iter().map(|seed| p2pkh(1_000_000 + seed).0).collect();
        addresses.insert(p2pkh(9_000_000).0);
        let mut expected: BTreeMap<_, _> = seeds
            .iter()
            .map(|seed| {
                let transaction_index = usize::try_from(seed + 1).unwrap();
                (
                    OutputLocation::from_usize(height, transaction_index, 0),
                    block.transactions[transaction_index].outputs()[0].clone(),
                )
            })
            .collect();
        expected.insert(
            OutputLocation::from_usize(height, 256, 1),
            block.transactions[256].outputs()[1].clone(),
        );
        let (created, spent) = chain.partial_transparent_utxo_changes(&addresses);
        assert_eq!(created, expected);
        assert!(spent.is_empty());
    }
    let (created, spent) = chain.partial_transparent_utxo_changes(&HashSet::new());
    assert!(created.is_empty());
    assert!(spent.is_empty());
}

#[test]
fn balance_query_cancels_large_transfers_between_addresses() {
    for receiver_first in [true, false] {
        let (chain, template) = chain_and_template(false);
        let addresses = HashSet::from([p2pkh(7).0, p2pkh(8).0]);
        // Exercise both visit orders. Visiting the receiver first in the second block
        // counts the same funds twice before subtracting the spend.
        let mut order = addresses.iter().copied();
        let first_address = order.next().unwrap();
        let second_address = order.next().unwrap();
        let (receiver, sender) = if receiver_first {
            (first_address, second_address)
        } else {
            (second_address, first_address)
        };
        let script_for = |address| {
            if p2pkh(7).0 == address {
                p2pkh(7).1
            } else {
                p2pkh(8).1
            }
        };
        let value = 11_000_000 * zakura_chain::amount::COIN;
        let (funding, mut funding_output) = finalized_output(99);
        funding_output.utxo.output =
            transparent::Output::new(Amount::try_from(value).unwrap(), p2pkh(99).1);
        let transfer = |parent: &Arc<Block>, outpoint, output: transparent::OrderedUtxo, script| {
            let mut block = parent.make_fake_child();
            let transactions = &mut Arc::make_mut(&mut block).transactions;
            transactions.truncate(1);
            transactions.push(Arc::new(Transaction::V4 {
                inputs: vec![transparent::Input::PrevOut {
                    outpoint,
                    unlock_script: transparent::Script::new(&[]),
                    sequence: u32::MAX,
                }],
                outputs: vec![transparent::Output::new(output.utxo.output.value(), script)],
                lock_time: LockTime::unlocked(),
                expiry_height: Height(0),
                joinsplit_data: None,
                sapling_shielded_data: None,
            }));
            let contextual = ContextuallyVerifiedBlock::with_block_and_spent_utxos(
                &Network::Mainnet,
                block.clone().prepare(),
                HashMap::from([(outpoint, output)]),
            )
            .expect("the transfer preserves value");
            (block, contextual)
        };
        let (first, contextual) = transfer(&template, funding, funding_output, script_for(sender));
        let first_height = contextual.height;
        let outpoint = transparent::OutPoint {
            hash: first.transactions[1].hash(),
            index: 0,
        };
        let output = contextual.new_outputs[&outpoint].clone();
        let chain = push(chain, contextual);
        let (_, contextual) = transfer(&first, outpoint, output, script_for(receiver));
        let second_height = contextual.height;
        let chain = push(chain, contextual);

        assert_eq!(
            chain.partial_transparent_balance_change(&addresses, first_height),
            (
                Amount::try_from(value).unwrap(),
                u64::try_from(2 * value).unwrap()
            )
        );
        assert_eq!(
            chain.partial_transparent_balance_change(&addresses, second_height),
            (Amount::zero(), u64::try_from(value).unwrap())
        );
        assert_eq!(
            chain.partial_transparent_balance_change(&HashSet::from([sender]), first_height),
            (Amount::zero(), u64::try_from(value).unwrap())
        );
        assert_eq!(
            chain.partial_transparent_balance_change(&HashSet::from([receiver]), first_height),
            (
                Amount::try_from(value).unwrap(),
                u64::try_from(value).unwrap()
            )
        );
    }
}

/// A block that pays an address more than half of `MAX_MONEY`, then spends that coin back to
/// the same address, leaves the address with one coin. Crediting the second output before
/// debiting its input would count both coins and overflow the running balance.
#[test]
fn block_index_debits_a_self_spend_before_crediting_it() {
    let (chain, template) = chain_and_template(false);
    let (address, script) = p2pkh(7);
    let value = 11_000_000 * zakura_chain::amount::COIN;
    let fee = 1_000;
    let (funding, mut funding_output) = finalized_output(99);
    funding_output.utxo.output =
        transparent::Output::new(Amount::try_from(value).unwrap(), p2pkh(99).1);
    let pay = |outpoint, value| {
        Arc::new(Transaction::V4 {
            inputs: vec![transparent::Input::PrevOut {
                outpoint,
                unlock_script: transparent::Script::new(&[]),
                sequence: u32::MAX,
            }],
            outputs: vec![transparent::Output::new(
                Amount::try_from(value).unwrap(),
                script.clone(),
            )],
            lock_time: LockTime::unlocked(),
            expiry_height: Height(0),
            joinsplit_data: None,
            sapling_shielded_data: None,
        })
    };

    let receive = pay(funding, value);
    let coin = transparent::OutPoint {
        hash: receive.hash(),
        index: 0,
    };
    let mut block = template.make_fake_child();
    let transactions = &mut Arc::make_mut(&mut block).transactions;
    transactions.truncate(1);
    transactions.push(receive);
    transactions.push(pay(coin, value - fee));
    let prepared = block.prepare();
    let coin_output = prepared.new_outputs[&coin].clone();
    let height = prepared.height;
    let contextual = ContextuallyVerifiedBlock::with_block_and_spent_utxos(
        &Network::Mainnet,
        prepared,
        HashMap::from([(funding, funding_output), (coin, coin_output)]),
    )
    .expect("the block preserves value");
    let chain = push(chain, contextual);

    assert_eq!(
        chain.partial_transparent_balance_change(&HashSet::from([address]), height),
        (
            Amount::try_from(value - fee).unwrap(),
            u64::try_from(2 * value - fee).unwrap()
        )
    );
}

/// One block can respend a coin to its own address or key many times, and each respend
/// counts toward the received total again. The non-finalized totals saturate at
/// `u64::MAX`, as the finalized index does, instead of overflowing.
#[test]
fn received_totals_saturate_instead_of_overflowing() {
    let max_money = Amount::<NonNegative>::try_from(MAX_MONEY).unwrap();
    // Enough cycles of a `MAX_MONEY` coin to receive more than `u64::MAX` in total.
    let cycles = u64::MAX / u64::from(max_money) + 1;
    let mut transfers = AddressBlockTransfers::default();
    for _ in 0..cycles {
        transfers.receive(max_money);
        transfers.spend(max_money);
    }
    assert_eq!(transfers.received(), u64::MAX);
    assert_eq!(transfers.balance(), Amount::<NegativeAllowed>::zero());

    // One cycle per block, summed across blocks.
    let mut one_cycle = AddressBlockTransfers::default();
    one_cycle.receive(max_money);
    one_cycle.spend(max_money);
    let blocks = std::iter::repeat_n(&one_cycle, usize::try_from(cycles).unwrap())
        .zip(1..)
        .map(|(transfers, height)| (Height(height), transfers));
    assert_eq!(sum_balance_changes(blocks), (Amount::zero(), u64::MAX));
}

/// Returns a pay-to-public-key-hash address and its lock script.
fn p2pkh(seed: u32) -> (transparent::Address, transparent::Script) {
    let mut hash = [0; 20];
    hash[..4].copy_from_slice(&seed.to_le_bytes());
    let mut script = vec![0x76, 0xa9, 0x14];
    script.extend(hash);
    script.extend([0x88, 0xac]);
    let script = transparent::Script::new(&script);
    let address = transparent::Output::new(Amount::zero(), script.clone())
        .address(&Network::Mainnet)
        .expect("a P2PKH script has an address");
    (address, script)
}

/// A finalized output the tests treat as sent to `p2pkh(seed)`.
fn finalized_output(seed: u32) -> (transparent::OutPoint, transparent::OrderedUtxo) {
    let mut hash = [0xee; 32];
    hash[..4].copy_from_slice(&seed.to_le_bytes());
    let output = transparent::Output::new(
        Amount::try_from(VALUE).expect("the value is in range"),
        p2pkh(seed).1,
    );
    (
        transparent::OutPoint {
            hash: transaction::Hash(hash),
            index: 0,
        },
        transparent::OrderedUtxo::new(output, Height(1), 0),
    )
}

/// Returns a child of `parent` with `spends` transactions. Transaction `i` spends the
/// finalized output of `p2pkh(first_seed + i)` and pays `p2pkh(first_seed + i + 1_000_000)`.
fn child_with_spends(
    parent: &Arc<Block>,
    first_seed: u32,
    spends: u32,
) -> (Arc<Block>, ContextuallyVerifiedBlock) {
    let mut block = parent.make_fake_child();
    let mut spent = HashMap::new();
    let transactions = &mut Arc::make_mut(&mut block).transactions;
    transactions.truncate(1);
    for seed in first_seed..first_seed + spends {
        let (outpoint, utxo) = finalized_output(seed);
        spent.insert(outpoint, utxo);
        transactions.push(Arc::new(Transaction::V4 {
            inputs: vec![transparent::Input::PrevOut {
                outpoint,
                unlock_script: transparent::Script::new(&[]),
                sequence: u32::MAX,
            }],
            outputs: vec![transparent::Output::new(
                Amount::try_from(VALUE).expect("the value is in range"),
                p2pkh(seed + 1_000_000).1,
            )],
            lock_time: LockTime::unlocked(),
            expiry_height: Height(0),
            joinsplit_data: None,
            sapling_shielded_data: None,
        }));
    }
    let contextual = ContextuallyVerifiedBlock::with_block_and_spent_utxos(
        &Network::Mainnet,
        block.clone().prepare(),
        spent,
    )
    .expect("the spends and outputs balance");
    (block, contextual)
}

/// Returns an empty chain, and a coinbase-only copy of a historical block at its first height.
fn chain_and_template(skip_address_index: bool) -> (Chain, Arc<Block>) {
    let mut template = zakura_test::vectors::BLOCK_MAINNET_434873_BYTES
        .zcash_deserialize_into::<Arc<Block>>()
        .expect("the historical block vector deserializes");
    Arc::make_mut(&mut template).transactions.truncate(1);
    let finalized_tip =
        (template.coinbase_height().expect("the block has a height") - 1).expect("above genesis");
    let chain =
        empty_chain_at(finalized_tip).skipping_transparent_address_index(skip_address_index);
    let chain = push(
        chain,
        template.clone().prepare().test_with_zero_spent_utxos(),
    );
    (chain, template)
}

fn empty_chain_at(finalized_tip: Height) -> Chain {
    Chain::new(
        &Network::Mainnet,
        finalized_tip,
        Default::default(),
        Default::default(),
        Default::default(),
        Default::default(),
        Default::default(),
        ValueBalance::fake_populated_pool(),
    )
}

fn push(chain: Chain, block: ContextuallyVerifiedBlock) -> Chain {
    chain
        .push(block)
        .expect("test blocks are valid chain updates")
}

#[test]
fn block_index_records_each_address_transfers() {
    let (chain, template) = chain_and_template(false);
    let (block, contextual) = child_with_spends(&template, 7, 1);
    let height = contextual.height;
    let spending_hash = block.transactions[1].hash();
    let chain = push(chain, contextual);

    let (spender, _) = p2pkh(7);
    let (receiver, _) = p2pkh(1_000_007);
    let (_, transfers) = chain
        .block_transfers(height..=height)
        .next()
        .expect("the block has indexed transfers");

    let spent = transfers
        .get(&AddressKey::new(spender))
        .expect("the spender is indexed");
    assert_eq!(
        spent.balance(),
        Amount::<NegativeAllowed>::try_from(-VALUE).unwrap()
    );
    assert_eq!(spent.received(), 0);
    assert!(spent.created_locations().is_empty());
    let spent_location = OutputLocation::from_usize(Height(1), 0, 0);
    assert_eq!(spent.spent().collect::<Vec<_>>(), [&spent_location]);

    let received = transfers
        .get(&AddressKey::new(receiver))
        .expect("the receiver is indexed");
    assert_eq!(
        received.balance(),
        Amount::<NegativeAllowed>::try_from(VALUE).unwrap()
    );
    assert_eq!(received.received(), 1_000);
    let created_location = OutputLocation::from_usize(height, 1, 0);
    assert_eq!(received.created_locations(), [created_location]);
    assert_eq!(received.spent().count(), 0);

    let both = HashSet::from([spender, receiver]);
    assert_eq!(
        chain.partial_transparent_balance_change(&both, height),
        (Amount::zero(), 1_000)
    );
    let (created, spent) = chain.partial_transparent_utxo_changes(&both);
    assert_eq!(
        created.into_iter().collect::<Vec<_>>(),
        [(created_location, block.transactions[1].outputs()[0].clone())]
    );
    assert_eq!(spent.into_iter().collect::<Vec<_>>(), [spent_location]);
    assert_eq!(
        chain.partial_transparent_tx_ids(&HashSet::from([spender]), Height(0)..=Height::MAX),
        [(TransactionLocation::from_usize(height, 1), spending_hash)].into()
    );

    // Hashes are found by location alone, without going through an address index.
    assert_eq!(
        chain.transaction_hash_by_loc(TransactionLocation::from_usize(height, 1)),
        Some(spending_hash)
    );
    let transaction_count = block.transactions.len();
    assert_eq!(
        chain.transaction_hash_by_loc(TransactionLocation::from_usize(height, transaction_count)),
        None
    );
    let missing_height =
        (chain.non_finalized_tip_height() + 1).expect("the tip is below the maximum height");
    assert_eq!(
        chain.transaction_hash_by_loc(TransactionLocation::from_usize(missing_height, 0)),
        None
    );
}

/// Pushing a block defers its transfers. A reader or the write task builds them for every
/// snapshot that shares the block.
#[test]
fn block_transfers_are_built_by_the_first_reader_or_after_publication() {
    let (chain, template) = chain_and_template(false);
    let (block, contextual) = child_with_spends(&template, 0, 2);
    let height = contextual.height;
    let receiver = HashSet::from([p2pkh(1_000_000).0]);
    let received = (Amount::<NegativeAllowed>::try_from(VALUE).unwrap(), 1_000);
    let is_deferred = |chain: &Chain, height| {
        chain
            .transparent_transfers_by_height
            .get(&height)
            .expect("the chain indexes every block")
            .is_deferred()
    };

    let chain = push(chain, contextual);
    let snapshot = chain.clone();
    assert!(is_deferred(&chain, height));
    assert!(chain.eq_internal_state(&snapshot));

    // A reader that comes first sees the complete index.
    assert_eq!(
        snapshot.partial_transparent_balance_change(&receiver, height),
        received
    );
    assert!(!is_deferred(&chain, height));

    let child = child_with_spends(&block, 10, 2).1;
    let child_height = child.height;
    let chain = push(chain, child);
    let snapshot = chain.clone();
    assert!(is_deferred(&snapshot, child_height));
    chain.build_deferred_indexes();
    assert!(!is_deferred(&snapshot, child_height));
    assert_eq!(
        snapshot.partial_transparent_balance_change(&receiver, height),
        received
    );
}

#[test]
fn chains_share_block_indexes_and_finalizing_drops_the_root_index() {
    let (chain, template) = chain_and_template(false);
    let (first, contextual) = child_with_spends(&template, 0, 2);
    let first_height = contextual.height;
    let chain = push(chain, contextual);
    let (second, contextual) = child_with_spends(&first, 10, 2);
    let mut best = push(chain, contextual);
    let mut side = best.clone();
    best = push(best, child_with_spends(&second, 20, 2).1);

    assert!(Arc::ptr_eq(
        best.transparent_transfers_by_height
            .get(&first_height)
            .unwrap(),
        side.transparent_transfers_by_height
            .get(&first_height)
            .unwrap(),
    ));

    let first_receiver = HashSet::from([p2pkh(1_000_000).0]);
    assert_eq!(
        best.partial_transparent_balance_change(&first_receiver, first_height),
        (Amount::<NegativeAllowed>::try_from(VALUE).unwrap(), 1_000)
    );
    for chain in [&mut best, &mut side] {
        // The template, then the first spending block.
        chain.pop_root();
        chain.pop_root();
        assert!(chain
            .transparent_transfers_by_height
            .get(&first_height)
            .is_none());
        assert_eq!(
            chain.partial_transparent_balance_change(&first_receiver, first_height),
            (Amount::zero(), 0)
        );
        assert!(chain
            .partial_transparent_utxo_changes(&first_receiver)
            .0
            .is_empty());
    }
}

#[test]
fn finalized_entries_are_hidden_and_dropped_in_o1() {
    let (chain, template) = chain_and_template(false);
    let (root, contextual) = child_with_spends(&template, 0, 300);
    let mut chain = push(chain, contextual);
    chain.pop_root();
    let mut parent = root.clone();
    // Push enough blocks to trigger epoch compaction (2 * 32 = 64 segments) plus extra blocks.
    let extra_blocks = 70usize;
    for _ in 0..extra_blocks {
        let child = parent.make_fake_child();
        chain = push(chain, child.clone().prepare().test_with_zero_spent_utxos());
        parent = child;
    }

    let spent = finalized_output(0).0;
    let spending = root.transactions[1].hash();
    assert!(chain.spent_utxo(&spent).is_some());
    assert!(chain.contains_transaction(&spending));

    // Popping root immediately hides finalized entries even when compacted into a 32-block epoch.
    chain.pop_root();
    assert!(chain.spent_utxo(&spent).is_none());
    assert!(chain.transaction_location(&spending).is_none());
    assert!(!chain.contains_transaction(&spending));
    assert!(chain.transaction(spending).is_none());

    // Popping through the epoch boundary drops the entire finalized epoch in O(1).
    for _ in 1..40 {
        chain.pop_root();
    }
    assert_eq!(chain.spent_utxos.len(), 0);
    assert!(root
        .transactions
        .iter()
        .all(|transaction| chain.tx_loc_by_hash.get(&transaction.hash()).is_none()));
}

#[test]
fn push_and_finalizing_share_all_prior_segments_zero_copy() {
    let (chain, template) = chain_and_template(false);
    let (root, contextual) = child_with_spends(&template, 0, 4_000);
    let mut chain = push(chain, contextual);
    chain.pop_root();
    let (second, contextual) = child_with_spends(&root, 10_000, 1);
    let chain = push(chain, contextual);

    let snapshot = chain.clone();
    let initial_spent_segs = snapshot.spent_utxos.segment_count();
    let initial_tx_segs = snapshot.tx_loc_by_hash.segment_count();
    assert_eq!(
        chain.spent_utxos.shared_segments(&snapshot.spent_utxos),
        initial_spent_segs
    );

    // Pushing a new block appends ONE segment and copies ZERO prior segments.
    let (_, contextual3) = child_with_spends(&second, 20_000, 500);
    let mut grown = chain.clone().push(contextual3).expect("push succeeds");
    assert_eq!(
        grown.spent_utxos.shared_segments(&snapshot.spent_utxos),
        initial_spent_segs
    );
    assert_eq!(
        grown.tx_loc_by_hash.shared_segments(&snapshot.tx_loc_by_hash),
        initial_tx_segs
    );

    // Finalizing the root drops the root segment in O(1) and copies ZERO surviving segments.
    grown.pop_root();
    assert_eq!(
        grown.spent_utxos.shared_segments(&snapshot.spent_utxos),
        initial_spent_segs - 1
    );
    assert_eq!(
        grown.tx_loc_by_hash.shared_segments(&snapshot.tx_loc_by_hash),
        initial_tx_segs - 1
    );
}

#[test]
fn witness_spill_past_depth_16_concurrent_pread_reorg_and_finalization() {
    use zakura_chain::serialization::ZcashSerialize as _;

    let (mut chain, mut prev) = chain_and_template(false);
    let mut expected_blocks: Vec<Arc<Block>> = Vec::new();
    let mut expected_raw: Vec<Vec<u8>> = Vec::new();

    // Push 24 additional blocks (25 total > NON_FINALIZED_IN_MEMORY_BODY_DEPTH = 16).
    for idx in 0..24u32 {
        let (child, contextual) = child_with_spends(&prev, (idx + 1) * 10, 3);
        expected_raw.push(child.zcash_serialize_to_vec().unwrap());
        expected_blocks.push(child.clone());
        chain = push(chain, contextual);
        prev = child;
    }
    chain.flush_body_spills();

    // Verify exact spill boundary: top 16 blocks stay in RAM, older blocks are spilled.
    let tip_height = chain.non_finalized_tip_height();
    let mut in_mem_count = 0usize;
    let mut spilled_count = 0usize;
    for (&height, cv_block) in chain.blocks.iter() {
        let depth_from_tip = (tip_height.0 - height.0) as usize;
        if depth_from_tip < NON_FINALIZED_IN_MEMORY_BODY_DEPTH {
            assert!(
                !cv_block.is_spilled(),
                "tip-adjacent block at depth {depth_from_tip} must stay in RAM"
            );
            assert!(cv_block.in_memory_block().is_some());
            in_mem_count += 1;
        } else {
            assert!(
                cv_block.is_spilled(),
                "aged block at depth {depth_from_tip} must be spilled"
            );
            assert!(cv_block.in_memory_block().is_none());
            spilled_count += 1;
        }
    }
    assert_eq!(in_mem_count, NON_FINALIZED_IN_MEMORY_BODY_DEPTH);
    assert!(spilled_count >= 9);

    // Hammer concurrent lock-free `pread` from 8 reader threads across all spilled blocks,
    // verifying full blocks, raw serialized bytes, O(1) single-tx pread, and address queries.
    let shared_chain = Arc::new(chain.clone());
    let shared_expected = Arc::new(expected_blocks.clone());
    let shared_raw = Arc::new(expected_raw.clone());
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let chain_ref = Arc::clone(&shared_chain);
            let blocks_ref = Arc::clone(&shared_expected);
            let raw_ref = Arc::clone(&shared_raw);
            scope.spawn(move || {
                for (block, raw) in blocks_ref.iter().zip(raw_ref.iter()) {
                    let hash = block.hash();
                    let cv = chain_ref.block(hash.into()).expect("block present");
                    assert_eq!(*cv.header, *block.header);
                    assert_eq!(cv.serialized_size(), raw.len());
                    assert_eq!(cv.load_raw_block(), *raw);
                    assert_eq!(cv.load_block(), block.clone().into());

                    for tx in &block.transactions {
                        let tx_hash = tx.hash();
                        let (loaded_tx, height, time) = chain_ref
                            .transaction(tx_hash)
                            .expect("tx present via O(1) pread");
                        assert_eq!(loaded_tx.as_ref(), tx.as_ref());
                        assert_eq!(height, block.coinbase_height().unwrap());
                        assert_eq!(time, block.header.time);
                    }
                }
            });
        }
    });

    // Verify ReadService helpers (`any_block`, `block_and_size`, `raw_block`, `block_header`)
    // serve spilled blocks cleanly without touching WriteBlockWorkerTask.
    let finalized = crate::service::finalized_state::FinalizedState::new(
        &crate::Config::ephemeral(),
        &Network::Mainnet,
    )
    .expect("ephemeral finalized state opens");
    let db = &finalized.db;
    let spilled_block = &expected_blocks[0];
    let spilled_hash = spilled_block.hash();
    let chain_slice = [Arc::new(chain.clone())];
    let got_any = crate::service::read::any_block(
        chain_slice.iter(),
        db,
        spilled_hash.into(),
    )
    .expect("any_block succeeds")
    .expect("spilled block found");
    assert_eq!(got_any, spilled_block.clone().into());

    let (got_sized, got_size) = crate::service::read::block_and_size(
        Some(Arc::new(chain.clone())),
        db,
        spilled_hash.into(),
    )
    .expect("block_and_size succeeds")
    .expect("spilled block_and_size found");
    assert_eq!(got_sized, spilled_block.clone().into());
    assert_eq!(got_size, expected_raw[0].len());

    let got_raw = crate::service::read::raw_block(
        Some(Arc::new(chain.clone())),
        db,
        spilled_hash.into(),
    )
    .expect("raw_block succeeds")
    .expect("spilled raw_block found");
    assert_eq!(got_raw.as_slice(), expected_raw[0].as_slice());

    let got_header = crate::service::read::block_header(
        Some(Arc::new(chain.clone())),
        db,
        spilled_hash.into(),
    )
    .expect("spilled block_header found");
    assert_eq!(*got_header, *spilled_block.header);

    // Verify deep fork/reorg unwinding across BOTH in-memory and spilled blocks.
    let fork_target = expected_blocks[3].hash();
    let forked = chain.fork(fork_target).expect("fork to spilled block succeeds");
    assert_eq!(forked.non_finalized_tip_hash(), fork_target);
    assert_eq!(
        forked.tip_block().unwrap().load_block(),
        expected_blocks[3].clone().into()
    );
    // Reverted transactions and spends above the fork point must be absent.
    let reverted_tx = expected_blocks[20].transactions[1].hash();
    assert!(!forked.contains_transaction(&reverted_tx));
    assert!(forked.spent_utxo(&finalized_output(210).0).is_none());
    // Surviving spilled block's spends and transactions remain intact.
    assert!(forked.contains_transaction(&expected_blocks[3].transactions[1].hash()));
    assert!(forked.spent_utxo(&finalized_output(40).0).is_some());

    // Verify finalization (`pop_root`) on spilled blocks yields intact full blocks.
    let mut finalizing = chain.clone();
    // Pop template root first, then pop the first spilled child block.
    let (_template_cv, _) = finalizing.pop_root();
    let (spilled_cv, _) = finalizing.pop_root();
    assert!(spilled_cv.is_spilled());
    assert_eq!(spilled_cv.load_block(), expected_blocks[0].clone().into());
}

#[test]
fn witness_spill_bounds_retained_bodies_across_64_blocks() {
    let (mut chain, mut prev) = chain_and_template(true);
    let mut hashes = Vec::new();
    for idx in 0..64usize {
        let mut block = Block::clone(&prev);
        block.transactions.truncate(1);
        block = Arc::try_unwrap(Arc::new(block).make_fake_child()).unwrap();
        let mut hash_bytes = [0u8; 32];
        hash_bytes[..8].copy_from_slice(&((idx as u64) + 1).to_le_bytes());
        let outpoint = transparent::OutPoint {
            hash: transaction::Hash(hash_bytes),
            index: 0,
        };
        let output = transparent::Output {
            value: Amount::try_from(VALUE).unwrap(),
            lock_script: transparent::Script::new(&[0x51]),
        };
        let mut spent = HashMap::new();
        spent.insert(
            outpoint,
            transparent::OrderedUtxo::new(output.clone(), Height(1), 0),
        );
        // 256 KiB payload per block (16 MiB total across 64 blocks) to exercise spilling quickly.
        let tx = Transaction::V4 {
            inputs: vec![transparent::Input::PrevOut {
                outpoint,
                unlock_script: transparent::Script::new(&vec![(idx as u8).wrapping_add(1); 256 * 1024]),
                sequence: 0,
            }],
            outputs: vec![output],
            lock_time: LockTime::unlocked(),
            expiry_height: Height(0),
            joinsplit_data: None,
            sapling_shielded_data: None,
        };
        block.transactions.push(Arc::new(tx));
        let block = Arc::new(block);
        hashes.push(block.hash());
        let contextual = ContextuallyVerifiedBlock::with_block_and_spent_utxos(
            &Network::Mainnet,
            block.clone().prepare(),
            spent,
        )
        .unwrap();
        chain = chain.push(contextual).unwrap();
        prev = block;
    }
    chain.flush_body_spills();

    let in_mem = chain
        .blocks
        .values()
        .filter(|b| b.in_memory_block().is_some())
        .count();
    let spilled = chain.blocks.values().filter(|b| b.is_spilled()).count();
    assert_eq!(in_mem, NON_FINALIZED_IN_MEMORY_BODY_DEPTH);
    assert_eq!(spilled, chain.blocks.len() - NON_FINALIZED_IN_MEMORY_BODY_DEPTH);
    // Epoch compaction keeps segment count strictly bounded across 64+ blocks.
    assert!(chain.tx_loc_by_hash.segment_count() <= 64);
    assert!(chain.spent_utxos.segment_count() <= 64);

    // Every block (spilled or in-memory) still loads cleanly.
    for hash in [hashes[0], hashes[15], hashes[31], hashes[48], hashes[63]] {
        let cv = chain.block(hash.into()).unwrap();
        assert_eq!(cv.load_block().hash(), hash);
    }
}

#[test]
fn skipped_transparent_address_index_stays_empty_through_commit_and_revert() {
    for skip in [false, true] {
        let (chain, template) = chain_and_template(skip);
        let (_, contextual) = child_with_spends(&template, 0, 1);
        let height = contextual.height;
        let mut chain = push(chain, contextual);

        // Spending checks remain active even when address indexing is skipped.
        let spent = finalized_output(0).0;
        assert!(chain.spent_utxo(&spent).is_some());
        assert_eq!(
            chain.transparent_transfers_by_height.get(&height).is_some(),
            !skip
        );

        chain.pop_tip();
        assert!(chain.spent_utxo(&spent).is_none());
        assert!(chain.spent_utxos.get(&spent).is_none());
        assert!(chain.transparent_transfers_by_height.get(&height).is_none());
    }
}

#[ignore]
#[test]
fn bench_non_finalized_commit_and_rss_60_blocks() {
    use std::time::Instant;

    fn rss_mib() -> f64 {
        let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                let kb: f64 = rest
                    .split_whitespace()
                    .next()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0.0);
                return kb / 1024.0;
            }
        }
        0.0
    }

    // Build a block with `tx_count` transactions, each carrying a ~7,800-byte unlock script
    // (matching Bonsai 32 MB @ 4,004 txs and 128 MB @ 16,000 txs).
    fn bonsai_shaped_block(
        prev_block: &Block,
        block_idx: usize,
        tx_count: usize,
    ) -> (Arc<Block>, ContextuallyVerifiedBlock) {
        let mut block = Block::clone(prev_block);
        block.transactions.truncate(1);
        block = Arc::try_unwrap(Arc::new(block).make_fake_child()).unwrap();

        let script_bytes = vec![0xABu8; 7_800];
        let mut spent = HashMap::with_capacity(tx_count);
        for tx_i in 0..tx_count {
            let mut hash_bytes = [0u8; 32];
            hash_bytes[..8].copy_from_slice(&((block_idx as u64) * 100_000 + tx_i as u64 + 1).to_le_bytes());
            let outpoint = transparent::OutPoint {
                hash: transaction::Hash(hash_bytes),
                index: 0,
            };
            let output = transparent::Output {
                value: Amount::try_from(VALUE).unwrap(),
                lock_script: transparent::Script::new(&[0x51]),
            };
            spent.insert(
                outpoint,
                transparent::OrderedUtxo::new(output.clone(), Height(1), tx_i),
            );
            let mut tx_unlock = script_bytes.clone();
            tx_unlock[..8].copy_from_slice(&(tx_i as u64).to_le_bytes());
            let tx = Transaction::V4 {
                inputs: vec![transparent::Input::PrevOut {
                    outpoint,
                    unlock_script: transparent::Script::new(&tx_unlock),
                    sequence: 0,
                }],
                outputs: vec![output],
                lock_time: LockTime::unlocked(),
                expiry_height: Height(0),
                joinsplit_data: None,
                sapling_shielded_data: None,
            };
            block.transactions.push(Arc::new(tx));
        }

        let block = Arc::new(block);
        let contextual = ContextuallyVerifiedBlock::with_block_and_spent_utxos(
            &Network::Mainnet,
            block.clone().prepare(),
            spent,
        )
        .expect("bonsai-shaped block is contextually valid");
        (block, contextual)
    }

    let blocks_to_commit = 60usize;
    for (label, tx_count) in [
        ("32MB (4,004 txs x 60 blks)", 4_004usize),
        ("128MB (16,000 txs x 60 blks)", 16_000usize),
    ] {
        let rss_start = rss_mib();
        let (mut chain, template) = chain_and_template(true);
        let mut prev = template;
        let mut snapshot = chain.clone();
        let mut commit_ms = Vec::with_capacity(blocks_to_commit);

        for idx in 0..blocks_to_commit {
            let (block, contextual) = bonsai_shaped_block(&prev, idx, tx_count);
            prev = block;

            // Mirror WriteBlockWorkerTask: clone shared snapshot, push block, publish new snapshot.
            let t0 = Instant::now();
            let next_chain = chain.clone().push(contextual).expect("push succeeds");
            commit_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
            chain = next_chain;
            snapshot = chain.clone();
            // Let the background spill thread complete before next block (mirroring 12s block cadence).
            chain.flush_body_spills();

            if matches!(idx + 1, 1 | 16 | 30 | 60) {
                let in_mem = chain
                    .blocks
                    .values()
                    .filter(|b| b.in_memory_block().is_some())
                    .count();
                let spilled = chain.blocks.values().filter(|b| b.is_spilled()).count();
                println!(
                    "BENCH_STATE_RSS {label} after_blk={}: commit={:.2}ms in_mem={in_mem} spilled={spilled} VmRSS={:.1}MiB (delta=+{:.1}MiB)",
                    idx + 1,
                    commit_ms[idx],
                    rss_mib(),
                    rss_mib() - rss_start
                );
            }
        }
        let early_mean = commit_ms[..10].iter().sum::<f64>() / 10.0;
        let late_mean = commit_ms[50..60].iter().sum::<f64>() / 10.0;
        let rss_end = rss_mib();
        println!(
            "BENCH_STATE_SUMMARY {label}: blk1..10_mean={early_mean:.2}ms blk51..60_mean={late_mean:.2}ms VmRSS_delta=+{:.1}MiB (VmRSS={rss_end:.1}MiB)",
            rss_end - rss_start
        );
        drop(snapshot);
        drop(chain);
        drop(prev);
    }
}

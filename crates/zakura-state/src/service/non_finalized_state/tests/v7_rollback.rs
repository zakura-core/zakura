//! Rollback of a non-finalized block that contains ZIP 248 v7 transactions.
//!
//! The v7 transactions reuse the mixed fixture's shielded descriptions, so their
//! proofs and signatures do not verify. The block is added through [`Chain::push`]
//! and removed through [`Chain::fork`], which pops it like a reorg does.

use std::sync::Arc;
use zakura_chain::transaction::v7::PoolBundle;

use zakura_chain::{
    amount::Amount,
    block::{Block, Height},
    parameters::{Network, NetworkUpgrade},
    serialization::ZcashDeserializeInto,
    transaction::{
        v7::{CoinbaseBundle, V7Fields, ValueDeltas},
        LockTime, Transaction,
    },
    transparent,
};

use crate::{
    arbitrary::Prepare,
    error::ValidateContextError,
    service::{check, finalized_state::FinalizedState},
    tests::FakeChainHelper,
    Config, ContextuallyVerifiedBlock,
};

use super::deep_reorg::{
    address_script, assert_membership, fixtures, mixed_child, set_merkle_root, SHIELDED_TX_INDEX,
    TRANSFER_VALUE, TRANSPARENT_TX_INDEX,
};

const COINBASE_VALUE: i64 = 5_000;

#[test]
fn v7_block_rollback_restores_the_prior_chain_state() {
    let _guard = zakura_test::init();

    let finalized = FinalizedState::new(&Config::ephemeral(), &Network::Mainnet).unwrap();
    let (chain, template, shielded) = fixtures(false);
    let (parent, parent_contextual) = mixed_child(&template, &shielded, 0, 0);
    let before = chain.push(parent_contextual.clone()).unwrap();

    // The v7 block spends the parent's transparent output, so rollback must restore it,
    // and reuses a fresh mixed child's Sapling and Orchard bundles in a v7 transaction.
    let (child, _) = mixed_child(&parent, &shielded, 1, 0);
    let height = child.coinbase_height().unwrap();
    let spent_outpoint = transparent::OutPoint {
        hash: parent_contextual.transaction_hashes[TRANSPARENT_TX_INDEX],
        index: 0,
    };
    let mut block = Block::clone(&child);
    block.transactions = vec![
        Arc::new(v7_coinbase(height)),
        Arc::new(v7_transparent_spend(spent_outpoint, height)),
        Arc::new(v7_shielded(&child.transactions[SHIELDED_TX_INDEX], height)),
    ];
    set_merkle_root(&mut block);
    let block = Arc::new(block);
    assert_eq!(block.coinbase_height(), Some(height));
    assert!(block.sapling_nullifiers().next().is_some());
    assert!(block.orchard_nullifiers().next().is_some());

    let prepared = block.clone().prepare();
    let spent = check::utxo::transparent_spend(&prepared, Some(&before), &finalized.db).unwrap();
    let contextual =
        ContextuallyVerifiedBlock::with_block_and_spent_utxos(&Network::Mainnet, prepared, spent)
            .unwrap();
    let coinbase_outpoint = transparent::OutPoint {
        hash: contextual.transaction_hashes[0],
        index: 0,
    };

    let after = before.clone().push(contextual.clone()).unwrap();
    assert_membership(&after, &contextual, true);
    assert!(after.created_utxo(&coinbase_outpoint).is_some());
    assert_ne!(after.chain_value_pools, before.chain_value_pools);

    let rolled_back = after.fork(parent.hash()).unwrap();
    assert!(rolled_back.eq_internal_state(&before));
    assert_membership(&rolled_back, &contextual, false);
    assert!(rolled_back.created_utxo(&coinbase_outpoint).is_none());
    assert_eq!(rolled_back.chain_value_pools, before.chain_value_pools);

    // A sibling fork can spend the same notes after the first fork is removed.
    let replayed = rolled_back.push(contextual.clone()).unwrap();
    assert_membership(&replayed, &contextual, true);
}

#[test]
fn sapling_recovery_stays_spent_until_rollback() {
    assert_recovery_rollback(
        include_bytes!("../../../../../zakura-chain/src/transaction/v7/tests/sapling-one.bin"),
        |error| {
            matches!(
                error,
                ValidateContextError::DuplicateSaplingNullifier {
                    in_finalized_state: false,
                    ..
                }
            )
        },
    );
}

#[test]
fn orchard_recovery_stays_spent_until_rollback() {
    assert_recovery_rollback(
        include_bytes!("../../../../../zakura-chain/src/transaction/v7/tests/orchard-switch.bin"),
        |error| {
            matches!(
                error,
                ValidateContextError::DuplicateOrchardNullifier {
                    in_finalized_state: false,
                    ..
                }
            )
        },
    );
}

#[test]
fn ironwood_recovery_stays_spent_until_rollback() {
    for bytes in [
        include_bytes!("../../../../../zakura-chain/src/transaction/v7/tests/ironwood-switch.bin")
            .as_slice(),
        include_bytes!("../../../../../zakura-chain/src/transaction/v7/tests/mixed-payment.bin")
            .as_slice(),
        include_bytes!("../../../../../zakura-chain/src/transaction/v7/tests/payment-2x2.bin")
            .as_slice(),
        include_bytes!("../../../../../zakura-chain/src/transaction/v7/tests/payment-5x5.bin")
            .as_slice(),
    ] {
        assert_recovery_rollback(bytes, |error| {
            matches!(
                error,
                ValidateContextError::DuplicateIronwoodNullifier {
                    in_finalized_state: false,
                    ..
                }
            )
        });
    }
}

fn assert_recovery_rollback(bytes: &[u8], is_duplicate: fn(&ValidateContextError) -> bool) {
    let _guard = zakura_test::init();

    use super::super::ChainRecoveryPool;
    use zakura_chain::recovery_tree::{Ironwood, Orchard};

    let (mut chain, template, shielded) = fixtures(false);
    let (parent, parent_contextual) = mixed_child(&template, &shielded, 0, 0);
    let parent_height = parent_contextual.height;
    chain.start_test_recovery_trees(parent_height);
    let before = chain.push(parent_contextual).unwrap();
    let recovery: Arc<Transaction> = bytes.zcash_deserialize_into().unwrap();
    // Fake children only extend blocks from before v7, so they get their parent here.
    let with_recovery = |child: &Arc<Block>, parent: &Arc<Block>| {
        let mut block = Block::clone(child);
        Arc::make_mut(&mut block.header).previous_block_hash = parent.hash();
        let coinbase = v7_coinbase(block.coinbase_height().unwrap());
        block.transactions = vec![Arc::new(coinbase), recovery.clone()];
        set_merkle_root(&mut block);
        Arc::new(block)
    };
    let child = parent.make_fake_child();

    let block = with_recovery(&child, &parent);
    let mut duplicate = Block::clone(&block);
    duplicate.transactions.push(recovery.clone());
    set_merkle_root(&mut duplicate);
    let duplicate = Arc::new(duplicate)
        .prepare()
        .test_with_zero_chain_pool_change();
    let error = before.clone().push(duplicate).unwrap_err();
    assert!(is_duplicate(&error), "{error}");

    let contextual = block.clone().prepare().test_with_zero_chain_pool_change();
    let after = before.clone().push(contextual.clone()).unwrap();
    assert_membership(&after, &contextual, true);

    // The fixture contains only a transparent coinbase and the recovery transaction.
    // Each tree must match an independent append, including blocks without new leaves.
    let height = contextual.height;
    let mut orchard = (**Orchard::chain_trees(&before).tree(parent_height).unwrap()).clone();
    let mut ironwood = (**Ironwood::chain_trees(&before).tree(parent_height).unwrap()).clone();
    orchard.append_block(&block).unwrap();
    ironwood.append_block(&block).unwrap();
    assert_eq!(
        Orchard::chain_trees(&after).tree(height).unwrap().as_ref(),
        &orchard
    );
    assert_eq!(
        Ironwood::chain_trees(&after).tree(height).unwrap().as_ref(),
        &ironwood
    );
    assert_eq!(
        after.sapling_anchors_by_height.get(&height),
        before.sapling_anchors_by_height.get(&parent_height)
    );
    assert_eq!(
        after.orchard_anchors_by_height.get(&height),
        before.orchard_anchors_by_height.get(&parent_height)
    );
    assert_eq!(
        after.ironwood_anchors_by_height.get(&height)
            != before.ironwood_anchors_by_height.get(&parent_height),
        recovery.ironwood_note_commitments().next().is_some()
    );

    let withdrawal = transparent::OutPoint {
        hash: recovery.hash(),
        index: 0,
    };
    if !recovery.pq_outputs().is_empty() {
        assert!(after.created_utxo(&withdrawal).unwrap().is_pq());
    }

    // The mempool checks the same spend against the current best chain.
    let finalized = FinalizedState::new(&Config::ephemeral(), &Network::Mainnet).unwrap();
    let check_spend = |chain| {
        check::nullifier::tx_no_duplicates_in_chain(
            &finalized.db,
            Some(&Arc::new(chain)),
            &recovery,
        )
    };
    let error = check_spend(after.clone()).unwrap_err();
    assert!(is_duplicate(&error), "{error}");

    let again = with_recovery(&child.make_fake_child(), &block).prepare();
    let error = after
        .clone()
        .push(again.test_with_zero_chain_pool_change())
        .unwrap_err();
    assert!(is_duplicate(&error), "{error}");

    let rolled_back = after.fork(parent.hash()).unwrap();
    assert!(rolled_back.eq_internal_state(&before));
    assert_membership(&rolled_back, &contextual, false);
    assert!(rolled_back.created_utxo(&withdrawal).is_none());
    assert_eq!(
        Orchard::chain_trees(&rolled_back),
        Orchard::chain_trees(&before)
    );
    assert_eq!(
        Ironwood::chain_trees(&rolled_back),
        Ironwood::chain_trees(&before)
    );
    check_spend(rolled_back.clone()).unwrap();
    let reapplied = rolled_back.push(contextual).unwrap();
    assert!(reapplied.eq_internal_state(&after));
    assert_eq!(
        Orchard::chain_trees(&reapplied),
        Orchard::chain_trees(&after)
    );
    assert_eq!(
        Ironwood::chain_trees(&reapplied),
        Ironwood::chain_trees(&after)
    );
    assert!(is_duplicate(&check_spend(reapplied).unwrap_err()));
}

fn v7_transaction(
    height: Height,
    inputs: Vec<transparent::Input>,
    outputs: Vec<transparent::Output>,
    v7_fields: V7Fields,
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
        v7_fields: Box::new(v7_fields),
    }
}

/// A v7 coinbase that issues `COINBASE_VALUE` to one transparent output.
fn v7_coinbase(height: Height) -> Transaction {
    let value = Amount::try_from(COINBASE_VALUE).unwrap();
    let coinbase = CoinbaseBundle::new(height, value, Vec::new(), b"v7".to_vec(), None)
        .expect("the coinbase bundle fields are in range");
    v7_transaction(
        height,
        Vec::new(),
        vec![transparent::Output::new(value, address_script(1, 9))],
        V7Fields {
            value_deltas: ValueDeltas {
                transparent: -value,
                coinbase: value.constrain().unwrap(),
                ..Default::default()
            },
            coinbase: Some(coinbase),
            pq_inputs: Vec::new(),
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs: Vec::new(),
        },
    )
}

/// A fee-free v7 transfer of the `TRANSFER_VALUE` output at `outpoint`.
fn v7_transparent_spend(outpoint: transparent::OutPoint, height: Height) -> Transaction {
    v7_transaction(
        height,
        vec![transparent::Input::PrevOut {
            outpoint,
            unlock_script: transparent::Script::new(&[]),
            sequence: u32::MAX,
        }],
        vec![transparent::Output::new(
            Amount::try_from(TRANSFER_VALUE).unwrap(),
            address_script(1, 10),
        )],
        V7Fields::default(),
    )
}

/// A v7 transaction with the Sapling and Orchard bundles of the V5 `template`.
fn v7_shielded(template: &Transaction, height: Height) -> Transaction {
    let Transaction::V5 {
        sapling_shielded_data,
        orchard_shielded_data,
        ..
    } = template
    else {
        panic!("the mixed fixture's shielded transaction is V5");
    };
    let mut transaction = v7_transaction(height, Vec::new(), Vec::new(), V7Fields::default());
    let Transaction::V7 {
        sapling_shielded_data: sapling,
        orchard_shielded_data: orchard,
        ..
    } = &mut transaction
    else {
        unreachable!("v7_transaction builds a V7 transaction");
    };
    *sapling = sapling_shielded_data.clone().map(PoolBundle::Standard);
    *orchard = orchard_shielded_data.clone().map(PoolBundle::Standard);
    transaction
}

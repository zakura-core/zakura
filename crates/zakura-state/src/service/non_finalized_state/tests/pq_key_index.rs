//! The post-quantum (PQ) key index of non-finalized blocks: receives, spends, a coin created
//! and spent in one block, and reorgs that remove either block.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use zakura_chain::{
    amount::{Amount, NegativeAllowed},
    block::Height,
    parameters::Network,
    transaction, transparent,
};

use crate::{
    service::{finalized_state::FinalizedState, non_finalized_state::Chain},
    tests::FakeChainHelper,
    Config, OutputLocation, TransactionLocation,
};

use super::{
    deep_reorg::{address_script, fixtures, mixed_child, TRANSFER_VALUE, TRANSPARENT_TX_INDEX},
    pq_coins::{child_with, contextual, legacy_input, pq_input, pq_output, v7_transaction},
};

type UtxoChanges = (
    BTreeMap<OutputLocation, transparent::PqOutput>,
    BTreeSet<OutputLocation>,
);

fn keys() -> HashSet<transparent::PqLock> {
    HashSet::from([pq_output().lock])
}

fn utxo_changes(chain: &Chain) -> UtxoChanges {
    chain.partial_pq_utxo_changes(&keys())
}

fn tx_ids(chain: &Chain) -> BTreeMap<TransactionLocation, transaction::Hash> {
    chain.partial_pq_tx_ids(&keys(), Height(0)..=Height::MAX)
}

fn balance_change(chain: &Chain, from: Height) -> (Amount<NegativeAllowed>, u64) {
    chain.partial_pq_key_balance_change(&keys(), from)
}

/// Returns `zatoshis` as a balance change.
fn change(zatoshis: i64) -> Amount<NegativeAllowed> {
    Amount::try_from(zatoshis).unwrap()
}

#[test]
fn pq_key_index_tracks_receives_spends_and_reorgs() {
    let _guard = zakura_test::init();

    for skip_index in [false, true] {
        let finalized = FinalizedState::new(&Config::ephemeral(), &Network::Mainnet).unwrap();
        let (chain, template, shielded) = fixtures(skip_index);
        let (parent, parent_contextual) = mixed_child(&template, &shielded, 0, 0);
        let before = chain.push(parent_contextual.clone()).unwrap();
        let legacy_coin = transparent::OutPoint {
            hash: parent_contextual.transaction_hashes[TRANSPARENT_TX_INDEX],
            index: 0,
        };
        let height = parent.coinbase_height().unwrap().next().unwrap();

        // Block A receives a PQ coin. It has no legacy outputs, so the coin is output 0.
        let receive = v7_transaction(
            height,
            vec![legacy_input(legacy_coin)],
            Vec::new(),
            Vec::new(),
            vec![pq_output()],
        );
        let block_a = child_with(&parent, &parent, receive);
        let contextual_a = contextual(block_a.clone(), &before, &finalized).unwrap();
        let receive_txid = contextual_a.transaction_hashes[1];
        let pq_coin = transparent::OutPoint {
            hash: receive_txid,
            index: 0,
        };
        let after_a = before.clone().push(contextual_a).unwrap();

        // Block B spends it into a legacy output.
        let next_height = height.next().unwrap();
        let spend = v7_transaction(
            next_height,
            Vec::new(),
            vec![transparent::Output::new(
                Amount::try_from(TRANSFER_VALUE).unwrap(),
                address_script(2, 12),
            )],
            vec![pq_input(pq_coin)],
            Vec::new(),
        );
        let block_b = child_with(&parent.make_fake_child(), &block_a, spend);
        let contextual_b = contextual(block_b, &after_a, &finalized).unwrap();
        let spend_txid = contextual_b.transaction_hashes[1];
        let after_b = after_a.clone().push(contextual_b).unwrap();

        let coin_location = OutputLocation::from_usize(height, 1, 0);
        let receive_location = TransactionLocation::from_usize(height, 1);
        let spend_location = TransactionLocation::from_usize(next_height, 1);

        if skip_index {
            // A chain that skips transparent indexes skips the PQ key index too.
            assert_eq!(utxo_changes(&after_b), UtxoChanges::default());
            assert_eq!(tx_ids(&after_b), BTreeMap::new());
            assert_eq!(balance_change(&after_b, Height(0)), (change(0), 0));
            continue;
        }

        assert_eq!(utxo_changes(&before), UtxoChanges::default());
        assert_eq!(tx_ids(&before), BTreeMap::new());

        assert_eq!(
            utxo_changes(&after_a),
            ([(coin_location, pq_output())].into(), BTreeSet::new()),
        );
        assert_eq!(tx_ids(&after_a), [(receive_location, receive_txid)].into());
        assert_eq!(
            balance_change(&after_a, Height(0)),
            (change(TRANSFER_VALUE), TRANSFER_VALUE.unsigned_abs()),
        );

        assert_eq!(
            utxo_changes(&after_b),
            (
                [(coin_location, pq_output())].into(),
                [coin_location].into()
            ),
        );
        assert_eq!(
            tx_ids(&after_b),
            [
                (receive_location, receive_txid),
                (spend_location, spend_txid)
            ]
            .into(),
        );
        assert_eq!(
            balance_change(&after_b, Height(0)),
            (change(0), TRANSFER_VALUE.unsigned_abs()),
        );
        assert_eq!(
            balance_change(&after_b, next_height),
            (change(-TRANSFER_VALUE), 0),
            "the balance change starts at the requested height",
        );

        // A reorg that removes the spend keeps the receive.
        let without_spend = after_b.fork(block_a.hash()).unwrap();
        assert_eq!(utxo_changes(&without_spend), utxo_changes(&after_a));
        assert_eq!(tx_ids(&without_spend), tx_ids(&after_a));
        assert_eq!(
            balance_change(&without_spend, Height(0)),
            balance_change(&after_a, Height(0)),
        );

        // A reorg that removes the receive removes both.
        let without_receive = after_b.fork(parent.hash()).unwrap();
        assert_eq!(utxo_changes(&without_receive), UtxoChanges::default());
        assert_eq!(tx_ids(&without_receive), BTreeMap::new());
        assert_eq!(balance_change(&without_receive, Height(0)), (change(0), 0));
    }
}

#[test]
fn pq_key_index_tracks_a_coin_created_and_spent_in_one_block() {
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

    // The receive has one legacy output before its PQ output, so the coin is output 1.
    let receive = v7_transaction(
        height,
        vec![legacy_input(legacy_coin)],
        vec![transparent::Output::new(
            Amount::zero(),
            address_script(2, 13),
        )],
        Vec::new(),
        vec![pq_output()],
    );
    let pq_coin = transparent::OutPoint {
        hash: receive.hash(),
        index: 1,
    };
    let spend = v7_transaction(
        height,
        Vec::new(),
        vec![transparent::Output::new(
            Amount::try_from(TRANSFER_VALUE).unwrap(),
            address_script(2, 14),
        )],
        vec![pq_input(pq_coin)],
        Vec::new(),
    );
    let mut block = child_with(&parent, &parent, receive);
    let body = std::sync::Arc::make_mut(&mut block);
    body.transactions.push(std::sync::Arc::new(spend));
    super::deep_reorg::set_merkle_root(body);
    let contextual = contextual(block, &before, &finalized).unwrap();
    let (receive_txid, spend_txid) = (
        contextual.transaction_hashes[1],
        contextual.transaction_hashes[2],
    );
    let after = before.push(contextual).unwrap();

    let coin_location = OutputLocation::from_usize(height, 1, 1);
    assert_eq!(
        utxo_changes(&after),
        (
            [(coin_location, pq_output())].into(),
            [coin_location].into()
        ),
        "the block creates and spends the coin",
    );
    assert_eq!(
        tx_ids(&after),
        [
            (TransactionLocation::from_usize(height, 1), receive_txid),
            (TransactionLocation::from_usize(height, 2), spend_txid),
        ]
        .into(),
    );
}

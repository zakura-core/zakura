//! Post-quantum (PQ) inputs that spend the PQ outputs of unmined transactions, which the
//! mempool tracks, limits and removes as it does legacy dependencies.

use std::sync::Arc;

use zakura_chain::{
    amount::Amount,
    block::Height,
    parameters::{Network, NetworkUpgrade},
    transaction::{
        self,
        v7::{V7Fields, ValueDeltas},
        LockTime, Transaction, VerifiedUnminedTx,
    },
    transparent::{self, OutPoint, PqInput, PqLock, PqOutput, PqParameters},
};
use zakura_node_services::mempool::port::RemovalReason;

use super::{MempoolError, Storage};
use crate::storage::{verified_set::MAX_MEMPOOL_ANCESTORS, *};

/// A v7 transaction whose one PQ input spends `spends` and that creates `pq_outputs` PQ
/// outputs and no legacy outputs. `expiry` tells apart transactions that spend the same
/// outpoint.
fn pq_tx(spends: OutPoint, pq_outputs: usize, expiry: u32) -> VerifiedUnminedTx {
    let mut verified = Network::Mainnet
        .unmined_transactions_in_blocks(1..=10)
        .next()
        .expect("missing transaction");
    verified.transaction = Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(expiry),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            recovery: None,
            value_deltas: ValueDeltas::default(),
            coinbase: None,
            pq_inputs: vec![PqInput {
                outpoint: spends,
                sequence: u32::MAX,
                unlock_script: transparent::Script::new(&[0x51]),
            }],
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs: vec![
                PqOutput {
                    value: Amount::new(1_000),
                    lock: PqLock {
                        parameters: PqParameters::Bonsai,
                        commitment: [0x11; 32],
                    },
                };
                pq_outputs
            ],
        }),
    }
    .into();
    verified.spent_outputs = Arc::new(Vec::new());
    verified.legacy_sigop_count = 0;
    verified.p2sh_sigop_count = 1;
    verified
}

/// A coin in the best chain, which no pooled transaction creates.
fn mined_coin(byte: u8) -> OutPoint {
    OutPoint {
        hash: transaction::Hash([byte; 32]),
        index: 0,
    }
}

/// The output at `index` that `tx` creates.
fn output(tx: &VerifiedUnminedTx, index: usize) -> OutPoint {
    OutPoint::from_usize(tx.transaction.id().mined_id(), index)
}

fn insert(
    storage: &mut Storage,
    tx: &VerifiedUnminedTx,
    spent_mempool_outpoints: Vec<OutPoint>,
) -> Result<UnminedTxId, MempoolError> {
    storage.insert(
        tx.clone(),
        spent_mempool_outpoints,
        None,
        crate::Instant::now(),
        chrono::Utc::now(),
    )
}

#[test]
fn a_pq_input_spends_the_pq_output_of_a_pooled_transaction() {
    let _init_guard = zakura_test::init();
    let mut storage = Storage::new(&config::Config::default());
    let parent = pq_tx(mined_coin(1), 1, 100);
    let child = pq_tx(output(&parent, 0), 1, 100);

    // The parent's PQ output is a mempool output only while the parent is pooled. A rejected
    // transaction's effects are remembered, so a twin of the child tries first.
    let early_twin = pq_tx(output(&parent, 0), 1, 101);
    assert_eq!(
        insert(&mut storage, &early_twin, vec![output(&parent, 0)]),
        Err(MempoolError::StorageEffectsTip(
            SameEffectsTipRejectionError::MissingOutput
        ))
    );
    insert(&mut storage, &parent, Vec::new()).expect("the parent spends a mined coin");
    assert_eq!(
        storage.created_output(&output(&parent, 0)),
        Some(transparent::CreatedOutput::Pq(
            parent.transaction.transaction().pq_outputs()[0]
        ))
    );
    insert(&mut storage, &child, vec![output(&parent, 0)])
        .expect("a PQ child of a pooled PQ parent is stored");

    let parent_id = parent.transaction.id().mined_id();
    let child_id = child.transaction.id().mined_id();
    assert_eq!(
        storage
            .transaction_dependencies()
            .dependents()
            .get(&parent_id),
        Some(&[child_id].into())
    );
    storage.assert_invariants();
}

#[test]
fn mining_a_conflict_of_a_pq_parent_removes_its_pq_child() {
    let _init_guard = zakura_test::init();
    let mut storage = Storage::new(&config::Config::default());
    let parent = pq_tx(mined_coin(1), 1, 100);
    let child = pq_tx(output(&parent, 0), 1, 100);
    insert(&mut storage, &parent, Vec::new()).expect("the parent spends a mined coin");
    insert(&mut storage, &child, vec![output(&parent, 0)]).expect("the child spends the parent");

    // A block spends the parent's coin in another transaction.
    let conflict = pq_tx(mined_coin(1), 1, 101);
    let removed = storage.connect_block(
        &[conflict.transaction.id().mined_id()],
        [conflict.transaction.transaction().as_ref()],
        Height(10),
        crate::Instant::now(),
    );

    assert_eq!(
        removed.dropped,
        vec![
            (parent.transaction.id(), RemovalReason::Conflicted),
            (child.transaction.id(), RemovalReason::Invalidated),
        ]
    );
    assert_eq!(storage.transaction_count(), 0);
    assert_eq!(storage.created_output(&output(&parent, 0)), None);
    assert_eq!(storage.created_output(&output(&child, 0)), None);
    storage.assert_invariants();
}

#[test]
fn evicting_a_pq_parent_evicts_its_pq_child() {
    let _init_guard = zakura_test::init();
    let mut storage = Storage::new(&config::Config::default());
    let parent = pq_tx(mined_coin(1), 1, 100);
    let child = pq_tx(output(&parent, 0), 1, 100);
    let other = pq_tx(mined_coin(2), 1, 100);
    insert(&mut storage, &parent, Vec::new()).expect("the parent spends a mined coin");
    insert(&mut storage, &child, vec![output(&parent, 0)]).expect("the child spends the parent");
    insert(&mut storage, &other, Vec::new()).expect("an unrelated transaction");

    let (evicted, _) = storage.verified.evict([parent.transaction.id().mined_id()]);

    assert_eq!(
        evicted.into_iter().collect::<HashSet<_>>(),
        [parent.transaction.id(), child.transaction.id()].into()
    );
    assert_eq!(
        storage.tx_ids().collect::<Vec<_>>(),
        vec![other.transaction.id()]
    );
    assert_eq!(storage.created_output(&output(&child, 0)), None);
    storage.assert_invariants();
}

#[test]
fn pq_dependencies_share_the_package_limit() {
    let _init_guard = zakura_test::init();
    let mut storage = Storage::new(&config::Config::default());
    let parent = pq_tx(mined_coin(1), MAX_MEMPOOL_ANCESTORS + 1, 100);
    insert(&mut storage, &parent, Vec::new()).expect("the parent spends a mined coin");
    for index in 0..MAX_MEMPOOL_ANCESTORS {
        let child = pq_tx(output(&parent, index), 1, 100);
        insert(&mut storage, &child, vec![output(&parent, index)])
            .expect("the package has room for this child");
    }

    let before: HashSet<_> = storage.tx_ids().collect();
    let sibling = pq_tx(output(&parent, MAX_MEMPOOL_ANCESTORS), 1, 100);
    assert_eq!(
        insert(
            &mut storage,
            &sibling,
            vec![output(&parent, MAX_MEMPOOL_ANCESTORS)]
        ),
        Err(MempoolError::StorageEffectsTip(
            SameEffectsTipRejectionError::TooManyPackageTransactions
        ))
    );
    assert_eq!(storage.tx_ids().collect::<HashSet<_>>(), before);
    storage.assert_invariants();
}

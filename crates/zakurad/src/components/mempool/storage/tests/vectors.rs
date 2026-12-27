//! Fixed test vectors for mempool storage.

#![allow(clippy::unwrap_in_result)]

use std::{hint::black_box, iter, time::Instant};

use eyre::Result;

use transparent::OutPoint;
use zakura_chain::{
    amount::{Amount, NonNegative},
    block::{Block, Height},
    parameters::Network,
};

use zakura_chain::transparent;

use crate::components::mempool::storage::*;

use super::super::{config::Config, fixtures::TxFactory, verified_set::MAX_MEMPOOL_ANCESTORS};
use zakura_chain::transaction::MEMPOOL_TRANSACTION_COST_THRESHOLD;

/// Eviction memory time used for tests. Most tests won't care about this
/// so we use a large enough value that will never be reached in the tests.
const EVICTION_MEMORY_TIME: Duration = Duration::from_secs(60 * 60);

/// Transaction count used in some tests to derive the mempool test size.
const MEMPOOL_TX_COUNT: usize = 4;

fn ironwood_action() -> zakura_chain::ironwood::Action {
    use proptest::{
        prelude::any,
        strategy::{Strategy, ValueTree},
        test_runner::TestRunner,
    };

    let mut runner = TestRunner::default();
    any::<zakura_chain::ironwood::Action>()
        .new_tree(&mut runner)
        .expect("test action strategy creates a value")
        .current()
}

fn ironwood_v6_tx(
    expiry_height: Height,
    action: zakura_chain::ironwood::Action,
) -> std::sync::Arc<zakura_chain::transaction::Transaction> {
    use zakura_chain::{
        at_least_one, ironwood,
        orchard::{self, tree},
        parameters::NetworkUpgrade,
        primitives::Halo2Proof,
        transaction::{LockTime, Transaction},
    };

    std::sync::Arc::new(Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height,
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: Some(ironwood::ShieldedData::new(
            orchard::Flags::ENABLE_SPENDS,
            Amount::zero(),
            tree::Root::default(),
            Halo2Proof(vec![0; 4992]),
            at_least_one![ironwood::AuthorizedAction {
                action,
                spend_auth_sig: [0u8; 64].into(),
            }],
            [0u8; 64].into(),
        )),
    })
}

fn verified_ironwood_v6_tx(
    expiry_height: Height,
    action: zakura_chain::ironwood::Action,
) -> zakura_chain::transaction::VerifiedUnminedTx {
    let miner_fee = Amount::try_from(1_000_000).expect("valid test fee");

    zakura_chain::transaction::VerifiedUnminedTx::new(
        ironwood_v6_tx(expiry_height, action).into(),
        miner_fee,
        0,
        0,
        std::sync::Arc::new(vec![]),
    )
    .expect("test transaction has a valid mempool fee")
}

#[test]
fn sprout_joinsplits_are_rejected_before_eviction_and_cached() {
    let _init_guard = zakura_test::init();
    let mut factory = TxFactory::new();
    let incumbent = factory.tx(10_000);
    let incumbent_id = incumbent.transaction.id();
    let incumbent_cost = incumbent.cost();
    let mut storage = Storage::new(&config::Config {
        tx_cost_limit: incumbent_cost,
        ..Default::default()
    });
    storage.insert(incumbent, Vec::new(), None).unwrap();
    let sprout = Network::Mainnet
        .unmined_transactions_in_blocks(..)
        .find(|tx| {
            matches!(
                tx.transaction.transaction().as_ref(),
                Transaction::V4 {
                    joinsplit_data: Some(_),
                    ..
                }
            )
        })
        .expect("mainnet test vectors include V4 Sprout transfers");
    let sprout_id = sprout.transaction.id();

    assert_eq!(
        storage.insert(sprout.clone(), Vec::new(), None),
        Err(MempoolError::NonStandardTransaction(
            NonStandardTransactionError::SproutJoinSplit,
        )),
    );
    let cached = MempoolError::StorageExactTip(ExactTipRejectionError::FailedStandard(
        NonStandardTransactionError::SproutJoinSplit,
    ));
    assert_eq!(storage.rejection_error(&sprout_id), Some(cached.clone()));
    assert_eq!(storage.insert(sprout, Vec::new(), None), Err(cached));
    assert_eq!(
        storage.tx_ids().collect::<HashSet<_>>(),
        HashSet::from([incumbent_id])
    );
    assert_eq!(storage.total_cost(), incumbent_cost);
    storage.verified.assert_dependency_groups_are_bounded();
}

/// Today's pool refuses a transaction with a bundle in a listed pool, and caches the refusal.
#[test]
fn listed_shielded_pool_is_rejected_and_cached() {
    let _init_guard = zakura_test::init();
    let mut storage = Storage::new(&config::Config {
        reject_shielded_pools: vec![zakura_mempool::ShieldedPool::Sapling],
        ..Default::default()
    });
    let sapling = Network::Mainnet
        .unmined_transactions_in_blocks(..)
        .find(|tx| tx.transaction.transaction().has_sapling_shielded_data())
        .expect("mainnet test vectors include Sapling transfers");
    let sapling_id = sapling.transaction.id();
    let refused =
        NonStandardTransactionError::RejectedShieldedPool(zakura_mempool::ShieldedPool::Sapling);

    assert_eq!(
        storage.insert(sapling, Vec::new(), None),
        Err(MempoolError::NonStandardTransaction(refused.clone())),
    );
    assert_eq!(
        storage.rejection_error(&sapling_id),
        Some(MempoolError::StorageExactTip(
            ExactTipRejectionError::FailedStandard(refused)
        )),
    );
}

#[test]
fn oversized_policy_rejection_is_cached_by_exact_id() {
    let mut storage = Storage::new(&config::Config::default());
    let transaction = Network::Mainnet
        .unmined_transactions_in_blocks(..)
        .find(|transaction| transaction.transaction.id().auth_digest().is_some())
        .expect("mainnet test vectors contain a witnessed transaction");
    let tx_id = transaction.transaction.id();
    let rejection = NonStandardTransactionError::TransactionTooLarge {
        actual_bytes: 250_001,
        max_bytes: 250_000,
    };

    storage.reject_if_needed(
        tx_id,
        TransactionDownloadVerifyError::PolicyRejected(rejection.clone()),
    );

    assert_eq!(
        storage.rejection_error(&tx_id),
        Some(MempoolError::StorageExactTip(
            ExactTipRejectionError::FailedStandard(rejection)
        ))
    );

    let mut different_authorizing_data = tx_id;
    let different_auth_digest = different_authorizing_data
        .auth_digest_mut()
        .expect("test selected a witnessed transaction");
    different_auth_digest.0[0] ^= 1;
    assert_eq!(different_authorizing_data.mined_id(), tx_id.mined_id());
    assert!(!storage.contains_rejected(&different_authorizing_data));
}

#[test]
fn mempool_storage_crud_exact_mainnet() {
    let _init_guard = zakura_test::init();

    let network = Network::Mainnet;

    // Create an empty storage instance
    let mut storage: Storage = Storage::new(&config::Config {
        tx_cost_limit: u64::MAX,
        eviction_memory_time: EVICTION_MEMORY_TIME,
        ..Default::default()
    });

    // Get one (1) unmined transaction
    let unmined_tx = network
        .unmined_transactions_in_blocks(..)
        .next_back()
        .expect("at least one unmined transaction");

    // Insert unmined tx into the mempool.
    let _ = storage.insert(unmined_tx.clone(), Vec::new(), None);

    // Check that it is in the mempool, and not rejected.
    assert!(storage.contains_transaction_exact(&unmined_tx.transaction.id().mined_id()));

    // Remove tx
    let removal_count = storage.remove_exact(&iter::once(unmined_tx.transaction.id()).collect());

    // Check that it is /not/ in the mempool.
    assert_eq!(removal_count, 1);
    assert!(!storage.contains_transaction_exact(&unmined_tx.transaction.id().mined_id()));
}

/// `transactions_exact` must not return a same-effects variant whose authorizing
/// data differs from the requested ID.
#[test]
fn transactions_exact_ignores_different_authorizing_data() {
    let _init_guard = zakura_test::init();

    let mut storage: Storage = Storage::new(&config::Config {
        tx_cost_limit: u64::MAX,
        eviction_memory_time: EVICTION_MEMORY_TIME,
        ..Default::default()
    });
    let unmined_tx = Network::Mainnet
        .unmined_transactions_in_blocks(..)
        .find(|transaction| transaction.transaction.id().auth_digest().is_some())
        .expect("mainnet test vectors contain a witnessed transaction");
    let tx_id = unmined_tx.transaction.id();
    storage
        .insert(unmined_tx, Vec::new(), None)
        .expect("test transaction fits in the mempool");

    let mut different_authorizing_data = tx_id;
    different_authorizing_data
        .auth_digest_mut()
        .expect("test selected a witnessed transaction")
        .0[0] ^= 1;
    assert_eq!(different_authorizing_data.mined_id(), tx_id.mined_id());

    let exact: Vec<_> = storage
        .transactions_exact(HashSet::from([tx_id]))
        .map(UnminedTx::id)
        .collect();
    assert_eq!(exact, vec![tx_id]);
    assert_eq!(
        storage
            .transactions_exact(HashSet::from([different_authorizing_data]))
            .count(),
        0
    );
}

#[test]
fn mempool_storage_basic() -> Result<()> {
    let _init_guard = zakura_test::init();

    for network in Network::iter() {
        mempool_storage_basic_for_network(network)?;
    }

    Ok(())
}

fn mempool_storage_basic_for_network(network: Network) -> Result<()> {
    // Get transactions from the first 10 blocks of the Zcash blockchain
    let unmined_transactions: Vec<_> = network.unmined_transactions_in_blocks(..=10).collect();

    assert!(
        MEMPOOL_TX_COUNT < unmined_transactions.len(),
        "inconsistent MEMPOOL_TX_COUNT value for this test; decrease it"
    );

    // Use the sum of the costs of the first `MEMPOOL_TX_COUNT` transactions
    // as the cost limit
    let tx_cost_limit = unmined_transactions
        .iter()
        .take(MEMPOOL_TX_COUNT)
        .map(|tx| tx.cost())
        .sum();

    // Create an empty storage
    let mut storage: Storage = Storage::new(&config::Config {
        tx_cost_limit,
        ..Default::default()
    });

    // Insert them all to the storage
    let mut maybe_inserted_transactions = Vec::new();
    let mut some_rejected_transactions = Vec::new();
    for unmined_transaction in unmined_transactions.clone() {
        let result = storage.insert(unmined_transaction.clone(), Vec::new(), None);
        match result {
            Ok(_) => {
                // While the transaction was inserted here, it can be rejected later.
                maybe_inserted_transactions.push(unmined_transaction);
            }
            Err(_) => {
                // Other transactions can be evicted on a successful insert,
                // so not all rejected transactions will be added.
                some_rejected_transactions.push(unmined_transaction);
            }
        }
    }
    // We know the first MEMPOOL_TX_COUNT must have been inserted successfully.
    assert!(maybe_inserted_transactions.len() >= MEMPOOL_TX_COUNT);
    assert_eq!(
        some_rejected_transactions.len() + maybe_inserted_transactions.len(),
        unmined_transactions.len()
    );

    // Test if the actual number of inserted/rejected transactions is consistent.
    assert!(storage.verified.transaction_count() <= maybe_inserted_transactions.len());
    assert!(storage.rejected_transaction_count() >= some_rejected_transactions.len());

    // Test if rejected transactions were actually rejected.
    for tx in some_rejected_transactions.iter() {
        assert!(!storage.contains_transaction_exact(&tx.transaction.id().mined_id()));
    }

    // Query all the ids we have for rejected, get back `total - MEMPOOL_SIZE`
    let all_ids: HashSet<UnminedTxId> = unmined_transactions
        .iter()
        .map(|tx| tx.transaction.id())
        .collect();

    // Convert response to a `HashSet`, because the order of the response doesn't matter.
    let all_rejected_ids: HashSet<UnminedTxId> = storage.rejected_transactions(all_ids).collect();

    let some_rejected_ids = some_rejected_transactions
        .iter()
        .map(|tx| tx.transaction.id())
        .collect::<HashSet<_>>();

    // Test if the rejected transactions we have are a subset of the actually
    // rejected transactions.
    assert!(some_rejected_ids.is_subset(&all_rejected_ids));

    Ok(())
}

#[test]
fn mempool_storage_crud_same_effects_mainnet() {
    let _init_guard = zakura_test::init();

    let network = Network::Mainnet;

    // Create an empty storage instance
    let mut storage: Storage = Storage::new(&config::Config {
        tx_cost_limit: 160_000_000,
        eviction_memory_time: EVICTION_MEMORY_TIME,
        ..Default::default()
    });

    // Get one (1) unmined transaction
    let unmined_tx_1 = network
        .unmined_transactions_in_blocks(..)
        .next_back()
        .expect("at least one unmined transaction");

    // Insert unmined tx into the mempool.
    let _ = storage.insert(unmined_tx_1.clone(), Vec::new(), None);

    // Check that it is in the mempool, and not rejected.
    assert!(storage.contains_transaction_exact(&unmined_tx_1.transaction.id().mined_id()));

    // Reject and remove mined tx
    let removal_count = storage
        .reject_and_remove_same_effects(
            &iter::once(unmined_tx_1.transaction.id().mined_id()).collect(),
            vec![unmined_tx_1.transaction.transaction().clone()],
        )
        .total_len();

    // Check that it is /not/ in the mempool as a verified transaction.
    assert_eq!(removal_count, 1);
    assert!(!storage.contains_transaction_exact(&unmined_tx_1.transaction.id().mined_id()));

    // Check that it's rejection is cached in the chain_rejected_same_effects' `Mined` eviction list.
    assert_eq!(
        storage.rejection_error(&unmined_tx_1.transaction.id()),
        Some(SameEffectsChainRejectionError::Mined.into())
    );
    assert_eq!(
        storage.insert(unmined_tx_1, Vec::new(), None),
        Err(SameEffectsChainRejectionError::Mined.into())
    );

    // Get a different unmined transaction
    let unmined_tx_2 = network
        .unmined_transactions_in_blocks(1..)
        .find(|tx| {
            let transaction = tx.transaction.transaction();
            !transaction.has_sprout_joinsplit_data()
                && transaction.spent_outpoints().next().is_some()
        })
        .expect("test vectors contain a non-Sprout transaction spending a transparent outpoint");

    // Insert unmined tx into the mempool.
    assert_eq!(
        storage.insert(unmined_tx_2.clone(), Vec::new(), None),
        Ok(unmined_tx_2.transaction.id())
    );

    // Check that it is in the mempool, and not rejected.
    assert!(storage.contains_transaction_exact(&unmined_tx_2.transaction.id().mined_id()));

    // Reject and remove duplicate spend tx
    let removal_count = storage
        .reject_and_remove_same_effects(
            &HashSet::new(),
            vec![unmined_tx_2.transaction.transaction().clone()],
        )
        .total_len();

    // Check that it is /not/ in the mempool as a verified transaction.
    assert_eq!(removal_count, 1);
    assert!(!storage.contains_transaction_exact(&unmined_tx_2.transaction.id().mined_id()));

    // Check that it's rejection is cached in the chain_rejected_same_effects' `SpendConflict` eviction list.
    assert_eq!(
        storage.rejection_error(&unmined_tx_2.transaction.id()),
        Some(SameEffectsChainRejectionError::DuplicateSpend.into())
    );
    assert_eq!(
        storage.insert(unmined_tx_2, Vec::new(), None),
        Err(SameEffectsChainRejectionError::DuplicateSpend.into())
    );
}

#[test]
fn mempool_removes_ironwood_duplicate_spends() {
    let _init_guard = zakura_test::init();

    let mut storage: Storage = Storage::new(&config::Config {
        tx_cost_limit: 160_000_000,
        eviction_memory_time: EVICTION_MEMORY_TIME,
        ..Default::default()
    });

    let action = ironwood_action();
    let mempool_tx = verified_ironwood_v6_tx(Height(1), action.clone());
    let mempool_id = mempool_tx.transaction.id();

    assert_eq!(
        storage.insert(mempool_tx.clone(), Vec::new(), None),
        Ok(mempool_id)
    );
    assert!(storage.contains_transaction_exact(&mempool_id.mined_id()));

    let removal_count = storage
        .reject_and_remove_same_effects(&HashSet::new(), vec![ironwood_v6_tx(Height(2), action)])
        .total_len();

    assert_eq!(removal_count, 1);
    assert!(!storage.contains_transaction_exact(&mempool_id.mined_id()));
    assert_eq!(
        storage.rejection_error(&mempool_id),
        Some(SameEffectsChainRejectionError::DuplicateSpend.into())
    );
    assert_eq!(
        storage.insert(mempool_tx, Vec::new(), None),
        Err(SameEffectsChainRejectionError::DuplicateSpend.into())
    );
}

#[test]
fn mempool_rejects_ironwood_conflict_on_insert() {
    let _init_guard = zakura_test::init();

    let mut storage: Storage = Storage::new(&config::Config {
        tx_cost_limit: 160_000_000,
        eviction_memory_time: EVICTION_MEMORY_TIME,
        ..Default::default()
    });

    let action = ironwood_action();
    let first_mempool_tx = verified_ironwood_v6_tx(Height(1), action.clone());
    let second_mempool_tx = verified_ironwood_v6_tx(Height(2), action);

    let first_mempool_id = first_mempool_tx.transaction.id();
    let second_mempool_id = second_mempool_tx.transaction.id();

    assert_eq!(
        storage.insert(first_mempool_tx, Vec::new(), None),
        Ok(first_mempool_id)
    );

    assert_eq!(
        storage.insert(second_mempool_tx, Vec::new(), None),
        Err(SameEffectsTipRejectionError::SpendConflict.into())
    );

    assert!(storage.contains_transaction_exact(&first_mempool_id.mined_id()));
    assert!(!storage.contains_transaction_exact(&second_mempool_id.mined_id()));
    assert_eq!(
        storage.rejection_error(&second_mempool_id),
        Some(SameEffectsTipRejectionError::SpendConflict.into())
    );
}

/// A v7 transaction with one Ironwood action, and one transparent input spending
/// `spent` when it is set, stating a 1_000_000 zatoshi fee.
fn verified_v7_tx(
    action: zakura_chain::ironwood::Action,
    spent: Option<OutPoint>,
) -> zakura_chain::transaction::VerifiedUnminedTx {
    use zakura_chain::{
        at_least_one, ironwood,
        orchard::{self, tree},
        parameters::NetworkUpgrade,
        primitives::Halo2Proof,
        transaction::{
            v7::{V7Fields, ValueDeltas},
            LockTime, Transaction,
        },
    };

    let fee = Amount::try_from(1_000_000).expect("valid test fee");
    let inputs: Vec<_> = spent
        .into_iter()
        .map(|outpoint| transparent::Input::PrevOut {
            outpoint,
            // A signature and a public key, as a standard P2PKH spend pushes.
            unlock_script: transparent::Script::new(&[0x01, 0x00, 0x01, 0x00]),
            sequence: u32::MAX,
        })
        .collect();
    let spent_outputs = inputs
        .iter()
        .map(|_| transparent::Output {
            value: fee,
            lock_script: super::super::policy::p2pkh_lock_script(&[0; 20]),
        })
        .collect();
    let transparent_delta = if inputs.is_empty() {
        Amount::zero()
    } else {
        fee.constrain().unwrap()
    };
    let ironwood_delta = if inputs.is_empty() {
        fee.constrain().unwrap()
    } else {
        Amount::zero()
    };
    let tx = Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1_000),
        inputs,
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: Some(zakura_chain::transaction::v7::PoolBundle::Standard(
            Box::new(ironwood::ShieldedData::new(
                orchard::Flags::ENABLE_SPENDS,
                ironwood_delta,
                tree::Root::default(),
                Halo2Proof(vec![0; 4992]),
                at_least_one![ironwood::AuthorizedAction {
                    action,
                    spend_auth_sig: [0u8; 64].into(),
                }],
                [0u8; 64].into(),
            )),
        )),
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas {
                transparent: transparent_delta,
                fee: -fee
                    .constrain::<zakura_chain::amount::NegativeAllowed>()
                    .unwrap(),
                ..ValueDeltas::default()
            },
            coinbase: None,
            pq_inputs: Vec::new(),
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs: Vec::new(),
        }),
    };

    zakura_chain::transaction::VerifiedUnminedTx::new(
        std::sync::Arc::new(tx).into(),
        fee,
        0,
        0,
        std::sync::Arc::new(spent_outputs),
    )
    .expect("test transaction has a valid mempool fee")
}

/// The mempool tracks the nullifiers and transparent spends of v7 transactions like
/// those of earlier versions, so conflicts across versions are rejected.
#[test]
fn mempool_rejects_v7_spend_conflicts() {
    let _init_guard = zakura_test::init();
    let mut storage: Storage = Storage::new(&config::Config {
        tx_cost_limit: 160_000_000,
        eviction_memory_time: EVICTION_MEMORY_TIME,
        ..Default::default()
    });
    let outpoint = OutPoint {
        hash: zakura_chain::transaction::Hash([3; 32]),
        index: 0,
    };

    let action = ironwood_action();
    let v6 = verified_ironwood_v6_tx(Height(1), action.clone());
    let v6_id = v6.transaction.id();
    assert_eq!(storage.insert(v6, Vec::new(), None), Ok(v6_id));

    let same_nullifier = verified_v7_tx(action, None);
    let same_nullifier_id = same_nullifier.transaction.id();
    assert_eq!(
        storage.insert(same_nullifier, Vec::new(), None),
        Err(SameEffectsTipRejectionError::SpendConflict.into())
    );
    assert_eq!(
        storage.rejection_error(&same_nullifier_id),
        Some(SameEffectsTipRejectionError::SpendConflict.into())
    );

    let spender = verified_v7_tx(ironwood_action(), Some(outpoint));
    let spender_id = spender.transaction.id();
    assert_eq!(storage.insert(spender, Vec::new(), None), Ok(spender_id));
    assert!(storage.contains_transaction_exact(&spender_id.mined_id()));

    let double_spender = verified_v7_tx(ironwood_action(), Some(outpoint));
    assert_eq!(
        storage.insert(double_spender, Vec::new(), None),
        Err(SameEffectsTipRejectionError::SpendConflict.into())
    );
}

/// A NU9 v7 transaction whose Ironwood bundle has two actions with 1,600-byte opaque payloads
/// entries, and which states a fee of `fee` zatoshis from the Ironwood pool.
fn v7_opaque_payload_tx(fee: i64) -> zakura_chain::transaction::UnminedTx {
    use zakura_chain::{
        ironwood,
        orchard::{self, tree},
        parameters::NetworkUpgrade,
        primitives::Halo2Proof,
        transaction::{
            v7::{V7Fields, ValueDeltas},
            LockTime, Transaction,
        },
    };

    let actions: Vec<_> = (0..2)
        .map(|_| ironwood::AuthorizedAction {
            action: ironwood_action(),
            spend_auth_sig: [0u8; 64].into(),
        })
        .collect();
    let fee: Amount<zakura_chain::amount::NegativeAllowed> =
        Amount::try_from(fee).expect("valid test fee");
    let bundle = ironwood::ShieldedData::new(
        orchard::Flags::ENABLE_SPENDS,
        fee,
        tree::Root::default(),
        Halo2Proof(vec![0; 7264]),
        actions.try_into().expect("two actions"),
        [0u8; 64].into(),
    )
    .with_opaque_payloads(
        ironwood::OpaquePayloads::from_payloads([[0xd1; 1600], [0xd2; 1600]])
            .expect("valid entries"),
    )
    .expect("one entry per action");
    std::sync::Arc::new(Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu9,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1_000),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: Some(zakura_chain::transaction::v7::PoolBundle::Standard(
            Box::new(bundle),
        )),
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas {
                fee: -fee,
                ..ValueDeltas::default()
            },
            coinbase: None,
            pq_inputs: Vec::new(),
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs: Vec::new(),
        }),
    })
    .into()
}

/// A `(4, 2)` transaction that pays the marginal fee for each of its actions, but not for
/// its opaque payloads, underpays by exactly its payload chunks: four per 1,600-byte
/// entry. The mempool refuses it, and accepts the same transaction paying for them too.
#[test]
fn mempool_charges_payload_chunks_as_unpaid_actions() {
    use zakura_chain::transaction::zip317::{self, MARGINAL_FEE};

    let _init_guard = zakura_test::init();
    let per_action = 2 * MARGINAL_FEE;
    let underpaying = v7_opaque_payload_tx(i64::try_from(per_action).expect("small fee"));
    assert_eq!(zip317::payload_chunks(underpaying.transaction()), 8);
    assert_eq!(
        underpaying.conventional_fee(),
        Amount::<NonNegative>::try_from(10 * MARGINAL_FEE).expect("valid fee")
    );
    let per_action = Amount::try_from(per_action).expect("valid fee");
    assert_eq!(zip317::unpaid_actions(&underpaying, per_action), 8);
    assert_eq!(
        VerifiedUnminedTx::new(
            underpaying,
            per_action,
            0,
            0,
            std::sync::Arc::new(Vec::new())
        ),
        Err(zip317::Error::UnpaidActions)
    );

    let full_fee = 10 * MARGINAL_FEE;
    let paying = v7_opaque_payload_tx(i64::try_from(full_fee).expect("small fee"));
    let full_fee = Amount::try_from(full_fee).expect("valid fee");
    assert_eq!(zip317::unpaid_actions(&paying, full_fee), 0);
    let verified = VerifiedUnminedTx::new(paying, full_fee, 0, 0, std::sync::Arc::new(Vec::new()))
        .expect("a transaction paying for its payload chunks passes the fee checks");
    assert_eq!(verified.conventional_actions, 10);
    assert_eq!(verified.unpaid_actions, 0);

    let mut storage: Storage = Storage::new(&config::Config {
        tx_cost_limit: 160_000_000,
        eviction_memory_time: EVICTION_MEMORY_TIME,
        ..Default::default()
    });
    let id = verified.transaction.id();
    assert_eq!(storage.insert(verified, Vec::new(), None), Ok(id));
}

#[test]
fn mempool_expired_basic() -> Result<()> {
    let _init_guard = zakura_test::init();
    for network in Network::iter() {
        mempool_expired_basic_for_network(network)?;
    }
    Ok(())
}

fn mempool_expired_basic_for_network(network: Network) -> Result<()> {
    // Create an empty storage
    let mut storage: Storage = Storage::new(&config::Config {
        tx_cost_limit: 160_000_000,
        eviction_memory_time: EVICTION_MEMORY_TIME,
        ..Default::default()
    });

    let block: Block = network.test_block(982681, 925483).unwrap();

    // Get a test transaction
    let tx = &*(block.transactions[1]).clone();

    // Change the expiration height of the test transaction
    let mut tx = tx.clone();
    *tx.expiry_height_mut() = zakura_chain::block::Height(1);

    let tx_id = tx.unmined_id();

    // Insert the transaction into the mempool, with a fake zero miner fee and sigops
    storage.insert(
        VerifiedUnminedTx::new(
            tx.into(),
            Amount::try_from(1_000_000).expect("valid amount"),
            0,
            0,
            std::sync::Arc::new(vec![]),
        )
        .expect("verification should pass"),
        Vec::new(),
        None,
    )?;

    assert_eq!(storage.transaction_count(), 1);

    // Get everything available in mempool now
    let everything_in_mempool: HashSet<UnminedTxId> = storage.tx_ids().collect();
    assert_eq!(everything_in_mempool.len(), 1);
    assert!(everything_in_mempool.contains(&tx_id));

    // remove_expired_transactions() will return what was removed
    let expired = storage.remove_expired_transactions(Height(1));
    assert!(expired.contains(&tx_id));
    let everything_in_mempool: HashSet<UnminedTxId> = storage.tx_ids().collect();
    assert_eq!(everything_in_mempool.len(), 0);

    Ok(())
}

#[test]
fn mempool_expiration_reports_removed_dependent_transactions() -> Result<()> {
    let _init_guard = zakura_test::init();
    let mut storage = Storage::new(&config::Config {
        tx_cost_limit: 160_000_000,
        eviction_memory_time: EVICTION_MEMORY_TIME,
        ..Default::default()
    });
    let block: Block = Network::Mainnet.test_block(982681, 925483).unwrap();

    let mut parent = block.transactions[1].as_ref().clone();
    *parent.expiry_height_mut() = Height(1);
    let parent_id = parent.unmined_id();
    let parent_mined_id = parent_id.mined_id();
    assert!(
        !parent.outputs().is_empty(),
        "test parent transaction should have an output"
    );

    let mut dependent = block.transactions[2].as_ref().clone();
    *dependent.expiry_height_mut() = Height(2);
    let dependent_id = dependent.unmined_id();

    let verified = |tx| {
        VerifiedUnminedTx::new(
            tx,
            Amount::try_from(1_000_000).expect("valid amount"),
            0,
            0,
            std::sync::Arc::new(vec![]),
        )
        .expect("verification should pass")
    };

    storage.insert(verified(parent.into()), Vec::new(), None)?;
    storage.insert(
        verified(dependent.into()),
        vec![OutPoint::from_usize(parent_mined_id, 0)],
        None,
    )?;

    let removed = storage.remove_expired_transactions(Height(1));

    assert_eq!(removed, HashSet::from([parent_id, dependent_id]));
    assert_eq!(storage.transaction_count(), 0);

    Ok(())
}

/// Check that the transaction dependencies are updated when transactions with spent mempool outputs
/// are inserted into storage, and that the `Storage.remove()` method also removes any transactions
/// that directly or indirectly spend outputs of a removed transaction.
#[test]
fn mempool_removes_dependent_transactions() -> Result<()> {
    let network = Network::Mainnet;

    // Create an empty storage
    let mut storage: Storage = Storage::new(&config::Config {
        tx_cost_limit: 160_000_000,
        eviction_memory_time: EVICTION_MEMORY_TIME,
        ..Default::default()
    });

    // Each transaction spends the previous one, so the chain stops at the ancestor limit.
    let unmined_txs_with_transparent_outputs = || {
        network
            .unmined_transactions_in_blocks(..)
            .filter(|tx| {
                // treat outputs < 100 zatoshis as "dust" for these tests, we want them out
                let dust_threshold: Amount<NonNegative> =
                    Amount::try_from(100u64).expect("valid amount");
                !tx.transaction.transaction().outputs().is_empty()
                    && tx
                        .transaction
                        .transaction()
                        .outputs()
                        .iter()
                        .all(|out| out.value >= dust_threshold)
            })
            .take(MAX_MEMPOOL_ANCESTORS + 1)
    };

    let mut fake_spent_outpoints: Vec<OutPoint> = Vec::new();
    let mut expected_transaction_dependencies = HashMap::new();
    let mut expected_transaction_dependents = HashMap::new();
    for unmined_tx in unmined_txs_with_transparent_outputs() {
        let tx_id = unmined_tx.transaction.id().mined_id();
        let num_outputs = unmined_tx.transaction.transaction().outputs().len();

        if let Some(&fake_spent_outpoint) = fake_spent_outpoints.first() {
            expected_transaction_dependencies
                .insert(tx_id, [fake_spent_outpoint.hash].into_iter().collect());
            expected_transaction_dependents
                .insert(fake_spent_outpoint.hash, [tx_id].into_iter().collect());
        }

        storage
            .insert(unmined_tx.clone(), fake_spent_outpoints, None)
            .expect("should insert transaction");

        // Add up to 5 of this transaction's outputs as fake spent outpoints for the next transaction
        fake_spent_outpoints = (0..num_outputs.min(5))
            .map(|i| OutPoint::from_usize(tx_id, i))
            .collect();
    }

    assert_eq!(
        storage.transaction_dependencies().dependencies().len(),
        unmined_txs_with_transparent_outputs()
            .count()
            .checked_sub(1)
            .expect("at least one unmined transaction with transparent outputs"),
        "should have an entry all inserted txns except the first one"
    );

    assert_eq!(
        storage.transaction_dependencies().dependencies(),
        &expected_transaction_dependencies,
        "should have expected transaction dependencies"
    );

    assert_eq!(
        storage.transaction_dependencies().dependents(),
        &expected_transaction_dependents,
        "should have expected transaction dependents"
    );

    // Remove the first transaction and check that everything in storage is emptied.
    let first_tx = unmined_txs_with_transparent_outputs()
        .next()
        .expect("at least one unmined transaction with transparent outputs");

    let expected_num_removed = storage.transaction_count();
    let num_removed = storage.remove_exact(&[first_tx.transaction.id()].into_iter().collect());

    assert_eq!(
        num_removed, expected_num_removed,
        "remove_exact should total storage transaction count"
    );

    assert!(
        storage.transaction_dependencies().dependencies().is_empty(),
        "tx deps should be empty"
    );

    assert_eq!(
        storage.transaction_count(),
        0,
        "verified set should be empty"
    );

    Ok(())
}

#[test]
fn same_effects_lookup_returns_only_requested_stored_transactions() {
    let mut factory = TxFactory::new();
    let mut storage = Storage::new(&Config::default());
    let transactions = [factory.tx(10_000), factory.tx(10_000), factory.tx(10_000)];
    let ids = transactions.each_ref().map(|tx| tx.transaction.id());
    for tx in transactions {
        storage.insert(tx, Vec::new(), None).unwrap();
    }
    let missing = factory.tx(10_000).transaction.id().mined_id();
    let requested = HashSet::from([ids[0].mined_id(), missing, ids[2].mined_id()]);
    let found: HashSet<_> = storage
        .transactions_same_effects(requested)
        .map(UnminedTx::id)
        .collect();
    assert_eq!(found, HashSet::from([ids[0], ids[2]]));
    assert_eq!(storage.transactions_same_effects(HashSet::new()).count(), 0);
    assert_eq!(
        storage
            .transactions_same_effects(HashSet::from([missing]))
            .count(),
        0
    );
}

/// Compares selection cost at realistic pool sizes. Run the same harness on
/// control and candidate; request-set cloning is included in both timings.
#[test]
#[ignore = "manual performance measurement; run with --release --ignored --nocapture"]
#[allow(clippy::print_stdout, reason = "manual benchmark results")]
fn benchmark_mempool_txid_lookup() {
    const ITERATIONS: u32 = 500;
    const SAMPLES: usize = 21;
    let config = Config::default();
    let default_count = config.tx_cost_limit / MEMPOOL_TRANSACTION_COST_THRESHOLD;
    let mut factory = TxFactory::new();
    for count in [0, default_count / 8, default_count] {
        let mut storage = Storage::new(&config);
        let mut stored = Vec::new();
        for _ in 0..count {
            let tx = factory.tx(10_000);
            stored.push(tx.transaction.id().mined_id());
            storage.insert(tx, Vec::new(), None).unwrap();
        }
        let missing = factory.tx(10_000).transaction.id().mined_id();
        let hit = stored.first().copied().unwrap_or(missing);
        let mixed = stored.iter().copied().take(15).chain([missing]).collect();
        for (name, requested) in [
            ("hit", HashSet::from([hit])),
            ("miss", HashSet::from([missing])),
            ("mixed", mixed),
        ] {
            let expected = storage.transactions_same_effects(requested.clone()).count();
            let mut samples = Vec::with_capacity(SAMPLES);
            for _ in 0..SAMPLES {
                let start = Instant::now();
                for _ in 0..ITERATIONS {
                    let found = storage
                        .transactions_same_effects(black_box(requested.clone()))
                        .count();
                    assert_eq!(black_box(found), expected);
                }
                samples.push(start.elapsed() / ITERATIONS);
            }
            samples.sort();
            println!(
                "lookup transactions={count} case={name} median_ns={} min_ns={} max_ns={}",
                samples[SAMPLES / 2].as_nanos(),
                samples[0].as_nanos(),
                samples[SAMPLES - 1].as_nanos(),
            );
        }
    }
}

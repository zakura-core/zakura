//! Today's standardness vectors, run against the core's own copy of the
//! pool rules. Today's pool runs the same cases in zakurad's
//! `mempool/tests/vector.rs`. The first transaction is used where today's
//! picks one at random, since the pool crate takes its random numbers from
//! `zakura_rt`.

#![allow(clippy::unwrap_in_result)]

use std::sync::Arc;

use eyre::Result;
use zakura_chain::{
    amount::Amount,
    block::Height,
    parameters::{Network, NetworkUpgrade},
    transaction::{Transaction, VerifiedUnminedTx},
    transparent,
};

use super::{MempoolError, Storage};
use crate::storage::*;

/// Check that verified transactions are rejected if non-standard
#[test]
fn mempool_reject_non_standard() -> Result<()> {
    let network = Network::Mainnet;

    // pick a random transaction from the dummy Zcash blockchain
    let unmined_transactions = network.unmined_transactions_in_blocks(1..=10);
    let transactions = unmined_transactions.collect::<Vec<_>>();
    let mut last_transaction = transactions.first().expect("Missing transaction").clone();

    last_transaction.height = Some(Height(100_000));

    // Modify the transaction to make it non-standard.
    // This is done by replacing its outputs with a dust output.
    let mut tx = last_transaction.transaction.transaction().clone();
    let tx_mut = Arc::make_mut(&mut tx);
    *tx_mut.outputs_mut() = vec![transparent::Output {
        value: Amount::new(10), // this is below the dust threshold
        lock_script: p2pkh_script([0u8; 20]),
    }];
    last_transaction.transaction = tx.into();

    // Set cost limit to the cost of the transaction we will try to insert.
    let cost_limit = last_transaction.cost();

    let mut storage: Storage = Storage::new(&config::Config {
        tx_cost_limit: cost_limit,
        ..config::Config::default()
    });

    // Insert the modified transaction into the mempool storage.
    // Expect insertion to fail for non-standard transaction.
    let insert_err = storage
        .insert(
            last_transaction.clone(),
            Vec::new(),
            None,
            crate::Instant::now(),
            chrono::Utc::now(),
        )
        .expect_err("expected insert to fail for non-standard tx");

    assert_eq!(
        insert_err,
        MempoolError::NonStandardTransaction(NonStandardTransactionError::IsDust)
    );
    // RPC callers see only this text, so it has to name the reason.
    assert_eq!(
        insert_err.to_string(),
        "transaction is non-standard: transaction is dust"
    );

    Ok(())
}

/// A Sprout JoinSplit is refused as non-standard, before NU7 too, as today's
/// pool refuses it.
#[test]
fn mempool_reject_sprout_joinsplit() {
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
    let mut storage: Storage = Storage::new(&config::Config::default());

    assert_eq!(
        storage.standardness(&sprout),
        Err(NonStandardTransactionError::SproutJoinSplit)
    );
    let error = storage
        .insert(
            sprout,
            Vec::new(),
            None,
            crate::Instant::now(),
            chrono::Utc::now(),
        )
        .expect_err("a Sprout transfer is not stored");
    assert_eq!(
        error,
        MempoolError::NonStandardTransaction(NonStandardTransactionError::SproutJoinSplit)
    );
}

/// A transaction with a bundle in a pool the operator lists is refused, and a
/// list without that pool lets it through.
#[test]
fn mempool_reject_listed_shielded_pools() {
    use crate::ShieldedPool::{self, Ironwood, Orchard, Sapling};

    let find = |is_wanted: fn(&Transaction) -> bool| {
        Network::Mainnet
            .unmined_transactions_in_blocks(..)
            .find(|tx| is_wanted(tx.transaction.transaction()))
            .expect("mainnet test vectors include Sapling-only and Orchard-only transfers")
    };
    let sapling = find(|tx| {
        tx.has_standard_sapling_bundle()
            && !tx.has_standard_orchard_bundle()
            && !tx.has_sprout_joinsplit_data()
    });
    let orchard = find(|tx| tx.has_standard_orchard_bundle() && !tx.has_standard_sapling_bundle());

    // An Ironwood bundle has an Orchard bundle's shape, so the Orchard bundle stands in.
    let Transaction::V5 {
        lock_time,
        expiry_height,
        inputs,
        outputs,
        orchard_shielded_data,
        ..
    } = orchard.transaction.transaction().as_ref().clone()
    else {
        panic!("mainnet Orchard transfers before NU6.3 are V5");
    };
    let mut ironwood = orchard.clone();
    ironwood.transaction = Arc::new(Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time,
        expiry_height,
        inputs,
        outputs,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: orchard_shielded_data.map(|data| *data),
    })
    .into();

    let storage = |reject_shielded_pools: Vec<ShieldedPool>| -> Storage {
        Storage::new(&config::Config {
            reject_shielded_pools,
            ..config::Config::default()
        })
    };
    for (pool, tx) in [
        (Sapling, &sapling),
        (Orchard, &orchard),
        (Ironwood, &ironwood),
    ] {
        assert_eq!(
            storage(vec![pool]).standardness(tx),
            Err(NonStandardTransactionError::RejectedShieldedPool(pool)),
            "{pool}",
        );
        let others = [Sapling, Orchard, Ironwood]
            .into_iter()
            .filter(|other| *other != pool)
            .collect();
        assert_eq!(storage(others).standardness(tx), Ok(()), "{pool}");
    }
}

/// Check that standard OP_RETURN outputs are accepted when datacarrier is enabled.
#[test]
fn mempool_accept_standard_op_return() -> Result<()> {
    let network = Network::Mainnet;

    let mut last_transaction = network
        .unmined_transactions_in_blocks(1..=10)
        .next()
        .expect("missing transaction");

    last_transaction.height = Some(Height(100_000));

    let mut tx = last_transaction.transaction.transaction().clone();
    let tx_mut = Arc::make_mut(&mut tx);
    *tx_mut.outputs_mut() = vec![transparent::Output {
        value: Amount::new(0),
        lock_script: op_return_script(&[0x01]),
    }];
    last_transaction.transaction = tx.into();

    let cost_limit = last_transaction.cost();

    let mut storage: Storage = Storage::new(&config::Config {
        tx_cost_limit: cost_limit,
        ..config::Config::default()
    });

    storage.insert(
        last_transaction.clone(),
        Vec::new(),
        None,
        crate::Instant::now(),
        chrono::Utc::now(),
    )?;

    Ok(())
}

/// Check that oversized OP_RETURN scripts are rejected.
#[test]
fn mempool_reject_op_return_too_large() -> Result<()> {
    let network = Network::Mainnet;

    let mut last_transaction = network
        .unmined_transactions_in_blocks(1..=10)
        .next()
        .expect("missing transaction");

    last_transaction.height = Some(Height(100_000));

    let mut tx = last_transaction.transaction.transaction().clone();
    let tx_mut = Arc::make_mut(&mut tx);
    *tx_mut.outputs_mut() = vec![transparent::Output {
        value: Amount::new(0),
        lock_script: op_return_script(&[0x03]),
    }];
    last_transaction.transaction = tx.into();

    let cost_limit = last_transaction.cost();
    // Shrink the OP_RETURN size limit to trigger the oversized rejection path.
    let mempool_config = config::Config {
        tx_cost_limit: cost_limit,
        max_datacarrier_bytes: 2,
        ..Default::default()
    };

    let mut storage: Storage = Storage::new(&mempool_config);

    let insert_err = storage
        .insert(
            last_transaction.clone(),
            Vec::new(),
            None,
            crate::Instant::now(),
            chrono::Utc::now(),
        )
        .expect_err("expected insert to fail for non-standard tx");

    assert_eq!(
        insert_err,
        MempoolError::NonStandardTransaction(NonStandardTransactionError::DataCarrierTooLarge)
    );

    Ok(())
}

/// Check that multiple OP_RETURN outputs are rejected.
#[test]
fn mempool_reject_multi_op_return() -> Result<()> {
    let network = Network::Mainnet;

    let mut last_transaction = network
        .unmined_transactions_in_blocks(1..=10)
        .next()
        .expect("missing transaction");

    last_transaction.height = Some(Height(100_000));

    let mut tx = last_transaction.transaction.transaction().clone();
    let tx_mut = Arc::make_mut(&mut tx);
    *tx_mut.outputs_mut() = vec![
        transparent::Output {
            value: Amount::new(0),
            lock_script: op_return_script(&[0x04]),
        },
        transparent::Output {
            value: Amount::new(0),
            lock_script: op_return_script(&[0x05]),
        },
    ];
    last_transaction.transaction = tx.into();

    let cost_limit = last_transaction.cost();

    let mut storage: Storage = Storage::new(&config::Config {
        tx_cost_limit: cost_limit,
        ..config::Config::default()
    });

    let insert_err = storage
        .insert(
            last_transaction.clone(),
            Vec::new(),
            None,
            crate::Instant::now(),
            chrono::Utc::now(),
        )
        .expect_err("expected insert to fail for non-standard tx");

    assert_eq!(
        insert_err,
        MempoolError::NonStandardTransaction(NonStandardTransactionError::MultiOpReturn)
    );

    Ok(())
}

/// Check that non-standard scriptPubKeys are rejected.
#[test]
fn mempool_reject_non_standard_scriptpubkey() -> Result<()> {
    let network = Network::Mainnet;

    let mut last_transaction = network
        .unmined_transactions_in_blocks(1..=10)
        .next()
        .expect("missing transaction");

    last_transaction.height = Some(Height(100_000));

    let mut tx = last_transaction.transaction.transaction().clone();
    let tx_mut = Arc::make_mut(&mut tx);
    *tx_mut.outputs_mut() = vec![transparent::Output {
        value: Amount::new(1000),
        lock_script: transparent::Script::new(&[0x00]),
    }];
    last_transaction.transaction = tx.into();

    let cost_limit = last_transaction.cost();

    let mut storage: Storage = Storage::new(&config::Config {
        tx_cost_limit: cost_limit,
        ..config::Config::default()
    });

    let insert_err = storage
        .insert(
            last_transaction.clone(),
            Vec::new(),
            None,
            crate::Instant::now(),
            chrono::Utc::now(),
        )
        .expect_err("expected insert to fail for non-standard tx");

    assert_eq!(
        insert_err,
        MempoolError::NonStandardTransaction(NonStandardTransactionError::ScriptPubKeyNonStandard)
    );

    Ok(())
}

/// Check that bare multisig outputs are rejected.
#[test]
fn mempool_reject_bare_multisig() -> Result<()> {
    let network = Network::Mainnet;

    let mut last_transaction = network
        .unmined_transactions_in_blocks(1..=10)
        .next()
        .expect("missing transaction");

    last_transaction.height = Some(Height(100_000));

    let mut tx = last_transaction.transaction.transaction().clone();
    let tx_mut = Arc::make_mut(&mut tx);
    *tx_mut.outputs_mut() = vec![transparent::Output {
        value: Amount::new(1000),
        lock_script: multisig_script(1, 1),
    }];
    last_transaction.transaction = tx.into();

    let cost_limit = last_transaction.cost();

    let mut storage: Storage = Storage::new(&config::Config {
        tx_cost_limit: cost_limit,
        ..config::Config::default()
    });

    let insert_err = storage
        .insert(
            last_transaction.clone(),
            Vec::new(),
            None,
            crate::Instant::now(),
            chrono::Utc::now(),
        )
        .expect_err("expected insert to fail for non-standard tx");

    assert_eq!(
        insert_err,
        MempoolError::NonStandardTransaction(NonStandardTransactionError::BareMultiSig)
    );

    Ok(())
}

/// Check that oversized bare multisig outputs are rejected as non-standard.
#[test]
fn mempool_reject_large_multisig() -> Result<()> {
    let network = Network::Mainnet;

    let mut last_transaction = network
        .unmined_transactions_in_blocks(1..=10)
        .next()
        .expect("missing transaction");

    last_transaction.height = Some(Height(100_000));

    let mut tx = last_transaction.transaction.transaction().clone();
    let tx_mut = Arc::make_mut(&mut tx);
    *tx_mut.outputs_mut() = vec![transparent::Output {
        value: Amount::new(1000),
        lock_script: multisig_script(1, 4),
    }];
    last_transaction.transaction = tx.into();

    let cost_limit = last_transaction.cost();

    let mut storage: Storage = Storage::new(&config::Config {
        tx_cost_limit: cost_limit,
        ..config::Config::default()
    });

    let insert_err = storage
        .insert(
            last_transaction.clone(),
            Vec::new(),
            None,
            crate::Instant::now(),
            chrono::Utc::now(),
        )
        .expect_err("expected insert to fail for non-standard tx");

    assert_eq!(
        insert_err,
        MempoolError::NonStandardTransaction(NonStandardTransactionError::ScriptPubKeyNonStandard)
    );

    Ok(())
}

/// Check that oversized scriptSig inputs are rejected.
#[test]
fn mempool_reject_large_scriptsig() -> Result<()> {
    let network = Network::Mainnet;

    let mut last_transaction = pick_transaction_with_prevout(&network);

    last_transaction.height = Some(Height(100_000));

    let mut tx = last_transaction.transaction.transaction().clone();
    let tx_mut = Arc::make_mut(&mut tx);
    set_first_prevout_unlock_script(tx_mut, transparent::Script::new(&vec![0u8; 1651]));
    last_transaction.transaction = tx.into();

    let cost_limit = last_transaction.cost();

    let mut storage: Storage = Storage::new(&config::Config {
        tx_cost_limit: cost_limit,
        ..config::Config::default()
    });

    let insert_err = storage
        .insert(
            last_transaction.clone(),
            Vec::new(),
            None,
            crate::Instant::now(),
            chrono::Utc::now(),
        )
        .expect_err("expected insert to fail for non-standard tx");

    assert_eq!(
        insert_err,
        MempoolError::NonStandardTransaction(NonStandardTransactionError::ScriptSigTooLarge)
    );

    Ok(())
}

/// Check that non-push-only scriptSig inputs are rejected.
#[test]
fn mempool_reject_non_push_only_scriptsig() -> Result<()> {
    let network = Network::Mainnet;

    let mut last_transaction = pick_transaction_with_prevout(&network);

    last_transaction.height = Some(Height(100_000));

    let mut tx = last_transaction.transaction.transaction().clone();
    let tx_mut = Arc::make_mut(&mut tx);
    set_first_prevout_unlock_script(tx_mut, transparent::Script::new(&[0xac]));
    last_transaction.transaction = tx.into();

    let cost_limit = last_transaction.cost();

    let mut storage: Storage = Storage::new(&config::Config {
        tx_cost_limit: cost_limit,
        ..config::Config::default()
    });

    let insert_err = storage
        .insert(
            last_transaction.clone(),
            Vec::new(),
            None,
            crate::Instant::now(),
            chrono::Utc::now(),
        )
        .expect_err("expected insert to fail for non-standard tx");

    assert_eq!(
        insert_err,
        MempoolError::NonStandardTransaction(NonStandardTransactionError::ScriptSigNotPushOnly)
    );

    Ok(())
}

/// Check that transactions with too many sigops are rejected.
#[test]
fn mempool_reject_too_many_sigops() -> Result<()> {
    let network = Network::Mainnet;

    let mut last_transaction = network
        .unmined_transactions_in_blocks(1..=10)
        .next()
        .expect("missing transaction");

    last_transaction.height = Some(Height(100_000));

    // Set the legacy sigop count above the MAX_STANDARD_TX_SIGOPS limit of 4000.
    last_transaction.legacy_sigop_count = 4001;

    let cost_limit = last_transaction.cost();

    let mut storage: Storage = Storage::new(&config::Config {
        tx_cost_limit: cost_limit,
        ..config::Config::default()
    });

    let insert_err = storage
        .insert(
            last_transaction.clone(),
            Vec::new(),
            None,
            crate::Instant::now(),
            chrono::Utc::now(),
        )
        .expect_err("expected insert to fail for too many sigops");

    assert_eq!(
        insert_err,
        MempoolError::NonStandardTransaction(NonStandardTransactionError::TooManySigops)
    );

    Ok(())
}

/// Check that the sigop limit counts the signature checks of a transaction with no legacy
/// spent outputs, such as one whose inputs are all post-quantum (PQ). The verifier records
/// PQ signature checks in the P2SH count.
#[test]
fn mempool_reject_too_many_sigops_without_legacy_spent_outputs() -> Result<()> {
    let network = Network::Mainnet;

    let mut last_transaction = network
        .unmined_transactions_in_blocks(1..=10)
        .next()
        .expect("missing transaction");

    last_transaction.height = Some(Height(100_000));
    assert!(last_transaction.spent_outputs.is_empty());
    last_transaction.legacy_sigop_count = 0;
    last_transaction.p2sh_sigop_count = 4001;

    let cost_limit = last_transaction.cost();

    let mut storage: Storage = Storage::new(&config::Config {
        tx_cost_limit: cost_limit,
        ..config::Config::default()
    });

    let insert_err = storage
        .insert(
            last_transaction.clone(),
            Vec::new(),
            None,
            crate::Instant::now(),
            chrono::Utc::now(),
        )
        .expect_err("expected insert to fail for too many sigops");

    assert_eq!(
        insert_err,
        MempoolError::NonStandardTransaction(NonStandardTransactionError::TooManySigops)
    );

    Ok(())
}

/// A v7 transaction with one post-quantum (PQ) input whose script is `script_len` bytes and
/// one PQ output worth `pq_value` zatoshis, and no legacy transparent entries.
fn pq_transaction(script_len: usize, pq_value: i64) -> VerifiedUnminedTx {
    use zakura_chain::{
        transaction::{
            v7::{V7Fields, ValueDeltas},
            LockTime,
        },
        transparent::{PqInput, PqLock, PqOutput, PqParameters},
    };

    let mut verified = Network::Mainnet
        .unmined_transactions_in_blocks(1..=10)
        .next()
        .expect("missing transaction");
    let lock = PqLock {
        parameters: PqParameters::Bonsai,
        commitment: [0; 32],
    };
    let transaction = Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas::default(),
            coinbase: None,
            pq_inputs: vec![PqInput {
                outpoint: transparent::OutPoint {
                    hash: zakura_chain::transaction::Hash([1; 32]),
                    index: 0,
                },
                sequence: u32::MAX,
                unlock_script: transparent::Script::new(&vec![0; script_len]),
            }],
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs: vec![PqOutput {
                value: Amount::new(pq_value),
                lock,
            }],
        }),
    };
    verified.transaction = transaction.into();
    verified.spent_outputs = Arc::new(Vec::new());
    verified.legacy_sigop_count = 0;
    verified.p2sh_sigop_count = 1;
    verified
}

fn check_standardness(tx: &VerifiedUnminedTx) -> Result<(), NonStandardTransactionError> {
    Storage::new(&config::Config::default()).standardness(tx)
}

/// Check the mempool's 166,912-byte bound on a PQ input's script.
#[test]
fn mempool_limit_pq_input_script_size() {
    assert_eq!(check_standardness(&pq_transaction(166_912, 10_000)), Ok(()));
    assert_eq!(
        check_standardness(&pq_transaction(166_913, 10_000)),
        Err(NonStandardTransactionError::ScriptSigTooLarge),
    );
}

/// Check the ZIP's dust threshold for a PQ output: 57 zatoshis.
#[test]
fn mempool_reject_dust_pq_output() {
    assert_eq!(
        check_standardness(&pq_transaction(1_000, 56)),
        Err(NonStandardTransactionError::IsDust),
    );
    assert_eq!(check_standardness(&pq_transaction(1_000, 57)), Ok(()));
}

/// Checks mempool spend-conflict tracking across PQ inputs and legacy inputs sharing an
/// outpoint, both on insertion (`SpendConflict`) and when a mined block spends the outpoint
/// through a PQ input (`RemovalReason::Conflicted` + `DuplicateSpend`).
///
/// Properties: N-T10, PP-87.
#[test]
fn mempool_rejects_pq_and_cross_kind_double_spend_conflicts() {
    use zakura_chain::{
        transaction::{
            v7::{V7Fields, ValueDeltas},
            LockTime,
        },
        transparent::{Input, OutPoint, PqInput, PqLock, PqOutput, PqParameters},
    };
    use zakura_node_services::mempool::port::RemovalReason;

    let shared_outpoint = OutPoint {
        hash: zakura_chain::transaction::Hash([0x33; 32]),
        index: 0,
    };
    let pq_lock = PqLock {
        parameters: PqParameters::Bonsai,
        commitment: [0x11; 32],
    };

    let mut base = Network::Mainnet
        .unmined_transactions_in_blocks(1..=10)
        .next()
        .expect("missing transaction");
    base.spent_outputs = Arc::new(Vec::new());
    base.legacy_sigop_count = 0;
    base.p2sh_sigop_count = 1;

    let make_pq_spender = |expiry: u32| {
        let mut verified = base.clone();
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
                value_deltas: ValueDeltas::default(),
                coinbase: None,
                pq_inputs: vec![PqInput {
                    outpoint: shared_outpoint,
                    sequence: u32::MAX,
                    unlock_script: transparent::Script::new(&[0x51]),
                }],
                pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
                pq_outputs: vec![PqOutput {
                    value: Amount::new(1_000),
                    lock: pq_lock,
                }],
            }),
        }
        .into();
        verified
    };

    let mut legacy_rival = base.clone();
    legacy_rival.transaction = Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(200),
        inputs: vec![Input::PrevOut {
            outpoint: shared_outpoint,
            unlock_script: transparent::Script::new(&[0x51, 0x51]),
            sequence: u32::MAX,
        }],
        outputs: vec![transparent::Output {
            value: Amount::new(1_000),
            lock_script: p2pkh_script([0x22; 20]),
        }],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields::default()),
    }
    .into();
    legacy_rival.spent_outputs = Arc::new(vec![transparent::Output {
        value: Amount::new(2_000),
        lock_script: p2pkh_script([0x23; 20]),
    }]);

    let first_pq = make_pq_spender(100);
    let rival_pq = make_pq_spender(101);
    let mined_pq = make_pq_spender(102);

    let mut storage = Storage::new(&config::Config::default());
    storage
        .insert(
            first_pq.clone(),
            Vec::new(),
            None,
            crate::Instant::now(),
            chrono::Utc::now(),
        )
        .expect("first PQ spend inserts cleanly");

    // Rival PQ spend naming the same outpoint fails with SpendConflict.
    assert_eq!(
        storage.insert(
            rival_pq,
            Vec::new(),
            None,
            crate::Instant::now(),
            chrono::Utc::now(),
        ),
        Err(MempoolError::StorageEffectsTip(
            SameEffectsTipRejectionError::SpendConflict
        ))
    );

    // Cross-kind rival (legacy input naming the same outpoint) also fails with SpendConflict.
    assert_eq!(
        storage.insert(
            legacy_rival,
            Vec::new(),
            None,
            crate::Instant::now(),
            chrono::Utc::now(),
        ),
        Err(MempoolError::StorageEffectsTip(
            SameEffectsTipRejectionError::SpendConflict
        ))
    );

    // A block transaction spending the outpoint via PQ input evicts the pooled transaction
    // as Conflicted and caches DuplicateSpend.
    let removed = storage.connect_block(
        &[mined_pq.transaction.id().mined_id()],
        [mined_pq.transaction.transaction().as_ref()],
        Height(10),
        crate::Instant::now(),
    );
    assert_eq!(
        removed.dropped,
        vec![(first_pq.transaction.id(), RemovalReason::Conflicted)]
    );
    assert_eq!(
        storage.rejected_effects(&first_pq.transaction.id().mined_id(), crate::Instant::now()),
        Some(EffectsRejection::Chain(
            SameEffectsChainRejectionError::DuplicateSpend
        ))
    );
}

/// Verifies in mempool `Storage` that:
/// 1. Exact-tip rejections for five witness-mutated variants sharing the same `txid` (with
///    distinct `wtxid`s) do not block inserting the valid spend with that `txid`.
/// 2. Dust PQ outputs at 0 and 56 zatoshis fail with `IsDust`, while 57 zatoshis succeeds.
/// 3. `Storage::created_output` returns a pooled v7 transaction's legacy and PQ outputs, each
///    with its kind, at their shared output indexes.
///
/// Properties: N-T7, PP-31, PP-94.
#[test]
fn mempool_storage_same_txid_exact_rejections_dust_and_pq_output_lookup() {
    use std::collections::HashSet;
    use zakura_chain::{
        transaction::{
            v7::{V7Fields, ValueDeltas},
            LockTime,
        },
        transparent::{OutPoint, PqInput, PqLock, PqOutput, PqParameters},
    };

    let pq_lock = PqLock {
        parameters: PqParameters::Bonsai,
        commitment: [0x44; 32],
    };
    let spent_op = OutPoint {
        hash: zakura_chain::transaction::Hash([0x55; 32]),
        index: 0,
    };

    let mut base = Network::Mainnet
        .unmined_transactions_in_blocks(1..=10)
        .next()
        .expect("missing transaction");
    base.spent_outputs = Arc::new(Vec::new());
    base.legacy_sigop_count = 1;
    base.p2sh_sigop_count = 1;

    let make_variant = |unlock: Vec<u8>, pq_value: i64| {
        let mut verified = base.clone();
        verified.transaction = Transaction::V7 {
            network_upgrade: NetworkUpgrade::Nu8,
            lock_time: LockTime::unlocked(),
            expiry_height: Height(100),
            inputs: Vec::new(),
            outputs: vec![transparent::Output {
                value: Amount::new(10_000),
                lock_script: p2pkh_script([0x21; 20]),
            }],
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
            v7_fields: Box::new(V7Fields {
                value_deltas: ValueDeltas::default(),
                coinbase: None,
                pq_inputs: vec![PqInput {
                    outpoint: spent_op,
                    sequence: u32::MAX,
                    unlock_script: transparent::Script::new(&unlock),
                }],
                pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
                pq_outputs: vec![PqOutput {
                    value: Amount::new(pq_value),
                    lock: pq_lock,
                }],
            }),
        }
        .into();
        verified
    };

    // Dust boundary in Storage: 0 and 56 zatoshis -> IsDust; 57 zatoshis -> Ok.
    for dust_val in [0i64, 56] {
        assert_eq!(
            check_standardness(&make_variant(vec![0x51; 100], dust_val)),
            Err(NonStandardTransactionError::IsDust),
            "{dust_val}-zatoshi PQ output must be rejected as dust"
        );
    }
    let valid = make_variant(vec![0x51; 100], 57);
    assert_eq!(check_standardness(&valid), Ok(()));

    // Five same-txid, distinct-wtxid variants (4 verification failures + 1 oversized 166,913B).
    let v1_flipped = make_variant(vec![0x52; 100], 57);
    let v2_wrong_net = make_variant(vec![0x53; 100], 57);
    let v3_wrong_body = make_variant(vec![0x54; 100], 57);
    let v4_non_minimal = make_variant(vec![0x55; 100], 57);
    let v5_oversized = make_variant(vec![0x51; 166_913], 57);

    let mut wtxids = HashSet::new();
    for tx in [
        &valid,
        &v1_flipped,
        &v2_wrong_net,
        &v3_wrong_body,
        &v4_non_minimal,
        &v5_oversized,
    ] {
        assert_eq!(
            tx.transaction.id().mined_id(),
            valid.transaction.id().mined_id(),
            "variants differing only in PQ unlock_script must share txid"
        );
        assert!(wtxids.insert(tx.transaction.id()), "distinct wtxid");
    }

    let mut storage = Storage::new(&config::Config::default());
    let now = crate::Instant::now();
    for rejected in [&v1_flipped, &v2_wrong_net, &v3_wrong_body, &v4_non_minimal] {
        storage.reject_exact(
            rejected.transaction.id(),
            ExactTipRejectionError::FailedVerification(super::TestVerifyError),
        );
    }
    assert_eq!(
        storage.insert(
            v5_oversized.clone(),
            Vec::new(),
            None,
            now,
            chrono::Utc::now(),
        ),
        Err(MempoolError::NonStandardTransaction(
            NonStandardTransactionError::ScriptSigTooLarge
        ))
    );

    // None of the five same-txid exact rejections block the valid witness.
    assert_eq!(storage.rejection(&valid.transaction.id(), now), None);
    let inserted_id = storage
        .insert(valid.clone(), Vec::new(), None, now, chrono::Utc::now())
        .expect("valid witness with same txid inserts cleanly");
    assert_eq!(inserted_id, valid.transaction.id());

    // The pooled legacy output (index 0) and PQ output (index 1) are both spendable by an
    // unmined child, each with its kind.
    let txid = valid.transaction.id().mined_id();
    let pooled = valid.transaction.transaction();
    assert_eq!(
        storage.created_output(&OutPoint::from_usize(txid, 0)),
        Some(transparent::CreatedOutput::Legacy(
            pooled.outputs()[0].clone()
        )),
        "the legacy output at index 0 is a legacy mempool output"
    );
    assert_eq!(
        storage.created_output(&OutPoint::from_usize(txid, 1)),
        Some(transparent::CreatedOutput::Pq(pooled.pq_outputs()[0])),
        "the PQ output at index 1 is a PQ mempool output"
    );
    assert_eq!(storage.created_output(&OutPoint::from_usize(txid, 2)), None);
}

/// Check that transactions with non-standard inputs (non-standard spent output script)
/// are rejected.
#[test]
fn mempool_reject_non_standard_inputs() -> Result<()> {
    let network = Network::Mainnet;

    // Use a transaction that has at least one transparent PrevOut input.
    let mut last_transaction = pick_transaction_with_prevout(&network);

    last_transaction.height = Some(Height(100_000));

    // Provide a non-standard spent output script so are_inputs_standard() returns false.
    // Use a script that doesn't match any known template (OP_1 OP_2 OP_ADD).
    let non_standard_script = transparent::Script::new(&[0x51, 0x52, 0x93]);
    let non_standard_output = transparent::Output {
        value: 0u64.try_into().unwrap(),
        lock_script: non_standard_script,
    };
    // Provide one spent output per transparent input (including coinbase inputs in the count,
    // since are_inputs_standard expects spent_outputs.len() == tx.inputs().len()).
    let input_count = last_transaction.transaction.transaction().inputs().len();
    last_transaction.spent_outputs = std::sync::Arc::new(vec![non_standard_output; input_count]);

    let cost_limit = last_transaction.cost();

    let mut storage: Storage = Storage::new(&config::Config {
        tx_cost_limit: cost_limit,
        ..config::Config::default()
    });

    let insert_err = storage
        .insert(
            last_transaction.clone(),
            Vec::new(),
            None,
            crate::Instant::now(),
            chrono::Utc::now(),
        )
        .expect_err("expected insert to fail for non-standard inputs");

    assert_eq!(
        insert_err,
        MempoolError::NonStandardTransaction(NonStandardTransactionError::NonStandardInputs)
    );

    Ok(())
}

fn op_return_script(data: &[u8]) -> transparent::Script {
    // Build a minimal OP_RETURN script using small pushdata (<= 75 bytes).
    assert!(data.len() <= 75, "test helper only supports small pushdata");

    let mut bytes = Vec::with_capacity(2 + data.len());
    bytes.push(0x6a);
    bytes.push(data.len() as u8);
    bytes.extend_from_slice(data);
    transparent::Script::new(&bytes)
}

fn multisig_script(required: u8, key_count: usize) -> transparent::Script {
    // Construct a bare multisig output: OP_M <pubkeys> OP_N OP_CHECKMULTISIG.
    assert!(required >= 1 && required <= key_count as u8);
    assert!(key_count <= 16);

    let mut bytes = Vec::new();
    bytes.push(op_n(required));

    for i in 0..key_count {
        bytes.push(33u8);
        let mut pubkey = vec![0u8; 33];
        pubkey[0] = 0x02;
        pubkey[1] = i as u8;
        bytes.extend_from_slice(&pubkey);
    }

    bytes.push(op_n(key_count as u8));
    bytes.push(0xae);

    transparent::Script::new(&bytes)
}

fn p2pkh_script(pubkey_hash: [u8; 20]) -> transparent::Script {
    let mut bytes = Vec::with_capacity(25);
    bytes.push(0x76);
    bytes.push(0xa9);
    bytes.push(20);
    bytes.extend_from_slice(&pubkey_hash);
    bytes.push(0x88);
    bytes.push(0xac);
    transparent::Script::new(&bytes)
}

fn op_n(n: u8) -> u8 {
    if n == 0 {
        0x00
    } else {
        0x50 + n
    }
}

fn set_first_prevout_unlock_script(tx: &mut Transaction, script: transparent::Script) {
    for input in tx.inputs_mut() {
        if let transparent::Input::PrevOut { unlock_script, .. } = input {
            *unlock_script = script;
            return;
        }
    }

    panic!("missing prevout input");
}

fn pick_transaction_with_prevout(network: &Network) -> VerifiedUnminedTx {
    network
        .unmined_transactions_in_blocks(..)
        .find(|transaction| {
            let transaction = transaction.transaction.transaction();
            !transaction.has_sprout_joinsplit_data()
                && transaction
                    .inputs()
                    .iter()
                    .any(|input| matches!(input, transparent::Input::PrevOut { .. }))
        })
        .expect("test vectors contain a non-Sprout transaction with a transparent input")
}

#[test]
fn recovery_respects_local_shielded_pool_exclusions() {
    use crate::ShieldedPool::{Ironwood, Orchard, Sapling};
    use zakura_chain::{serialization::ZcashDeserialize, transaction::zip317};
    for (bytes, source) in [
        (
            include_bytes!(
                "../../../../zakura-chain/src/transaction/v7/tests/sapling-recovery.bin"
            )
            .as_slice(),
            Some(Sapling),
        ),
        (
            include_bytes!(
                "../../../../zakura-chain/src/transaction/v7/tests/orchard-recovery.bin"
            )
            .as_slice(),
            Some(Orchard),
        ),
        (
            include_bytes!(
                "../../../../zakura-chain/src/transaction/v7/tests/ironwood-joinsplit-2x2.bin"
            )
            .as_slice(),
            None,
        ),
        (
            include_bytes!("../../../../zakura-chain/src/transaction/v7/tests/key-switch.bin")
                .as_slice(),
            Some(Orchard),
        ),
        (
            include_bytes!("../../../../zakura-chain/src/transaction/v7/tests/bonsai-payment.bin")
                .as_slice(),
            None,
        ),
    ] {
        let tx = Transaction::zcash_deserialize(bytes).unwrap();
        let fee = zip317::conventional_fee(&tx);
        let verified = VerifiedUnminedTx::new(tx.into(), fee, 0, 0, Arc::default()).unwrap();
        for pool in [Sapling, Orchard, Ironwood] {
            let storage = Storage::new(&config::Config {
                reject_shielded_pools: vec![pool],
                ..Default::default()
            });
            let expected = if pool == Ironwood || Some(pool) == source {
                Err(NonStandardTransactionError::RejectedShieldedPool(pool))
            } else {
                Ok(())
            };
            assert_eq!(storage.standardness(&verified), expected);
        }
    }
}

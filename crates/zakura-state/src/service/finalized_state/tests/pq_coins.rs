//! Post-quantum (PQ) coins in the finalized UTXO set: written by the block commit path,
//! spent by later blocks, restored by offline rollback, and checked for coinbase maturity.
//!
//! The blocks are committed as checkpoint blocks, which skip transaction verification, so
//! they can hold PQ entries that the verifier still rejects.

use std::sync::Arc;

use tempfile::TempDir;

use zakura_chain::{
    amount::{Amount, NonNegative},
    block::{Block, Height},
    parameters::{Network, NetworkKind, NetworkUpgrade},
    serialization::ZcashDeserializeInto,
    transaction::{
        v7::{CoinbaseBundle, V7Fields},
        LockTime, Transaction,
    },
    transparent::{self, Address, Input, OutPoint, Output, PqInput, PqOutput, Script},
};

use crate::{
    rollback_finalized_state,
    service::{
        check,
        finalized_state::{CheckpointVerifiedBlock, FinalizedState},
    },
    RollbackFinalizedStateOptions, SemanticallyVerifiedBlock, ValidateContextError,
};

use super::rollback::{child_block, coinbase_tx, config_at};

fn amount(zatoshis: i64) -> Amount<NonNegative> {
    Amount::try_from(zatoshis).expect("test amounts are valid")
}

fn address() -> Address {
    Address::from_script_hash(NetworkKind::Mainnet, [0x42; 20])
}

fn pq_output(zatoshis: i64, commitment: u8) -> PqOutput {
    PqOutput {
        value: amount(zatoshis),
        lock: transparent::PqLock {
            parameters: transparent::PqParameters::Bonsai,
            commitment: [commitment; 32],
        },
    }
}

fn pq_input(outpoint: OutPoint) -> PqInput {
    PqInput {
        group_first: None,
        outpoint,
        sequence: u32::MAX,
        unlock_script: Script::new(&[0x01]),
    }
}

fn legacy_input(outpoint: OutPoint) -> Input {
    Input::PrevOut {
        outpoint,
        unlock_script: Script::new(&[]),
        sequence: u32::MAX,
    }
}

fn v7_tx(
    inputs: Vec<Input>,
    outputs: Vec<Output>,
    pq_inputs: Vec<PqInput>,
    pq_outputs: Vec<PqOutput>,
) -> Arc<Transaction> {
    Arc::new(Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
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
    })
}

fn outpoint(transaction: &Transaction, index: u32) -> OutPoint {
    OutPoint {
        hash: transaction.hash(),
        index,
    }
}

fn genesis() -> Arc<Block> {
    zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
        .zcash_deserialize_into()
        .expect("mainnet genesis test vector deserializes")
}

fn commit(state: &mut FinalizedState, block: &Arc<Block>) {
    state
        .commit_finalized_direct(
            CheckpointVerifiedBlock::from(block.clone()).into(),
            None,
            None,
            "PQ coin tests",
        )
        .expect("committing a test block succeeds");
}

/// Blocks that create, spend and re-create PQ coins, above a height 1 coinbase.
struct PqChain {
    blocks: Vec<Arc<Block>>,
    /// Height 2: one legacy output, then one PQ output at index 1.
    mixed: Arc<Transaction>,
    /// Height 3: creates a PQ coin.
    creator: Arc<Transaction>,
    /// Height 3: spends `creator`'s PQ coin, with a PQ input only.
    same_block_spender: Arc<Transaction>,
    /// Height 4: spends `mixed`'s PQ coin, with a PQ input only, and creates a legacy and
    /// a PQ coin.
    spender: Arc<Transaction>,
}

fn pq_chain() -> PqChain {
    let genesis = genesis();
    let coinbase1 = coinbase_tx(Height(1), amount(50_000), &address());
    let block1 = child_block(&genesis, vec![coinbase1.clone()]);

    let mixed = v7_tx(
        vec![legacy_input(outpoint(&coinbase1, 0))],
        vec![Output::new(amount(10_000), address().script())],
        Vec::new(),
        vec![pq_output(20_000, 1)],
    );
    let block2 = child_block(
        &block1,
        vec![coinbase_tx(Height(2), amount(1), &address()), mixed.clone()],
    );

    let creator = v7_tx(
        vec![legacy_input(outpoint(&mixed, 0))],
        Vec::new(),
        Vec::new(),
        vec![pq_output(9_000, 2)],
    );
    let same_block_spender = v7_tx(
        Vec::new(),
        vec![Output::new(amount(8_000), address().script())],
        vec![pq_input(outpoint(&creator, 0))],
        Vec::new(),
    );
    let block3 = child_block(
        &block2,
        vec![
            coinbase_tx(Height(3), amount(1), &address()),
            creator.clone(),
            same_block_spender.clone(),
        ],
    );

    let spender = v7_tx(
        Vec::new(),
        vec![Output::new(amount(5_000), address().script())],
        vec![pq_input(outpoint(&mixed, 1))],
        vec![pq_output(14_000, 3)],
    );
    let block4 = child_block(
        &block3,
        vec![
            coinbase_tx(Height(4), amount(1), &address()),
            spender.clone(),
        ],
    );

    PqChain {
        blocks: vec![genesis, block1, block2, block3, block4],
        mixed,
        creator,
        same_block_spender,
        spender,
    }
}

#[test]
fn committed_pq_coins_are_spent_and_restored_by_rollback() {
    let _init_guard = zakura_test::init();

    let network = Network::Mainnet;
    let chain = pq_chain();
    let mixed_pq = outpoint(&chain.mixed, 1);
    let original = Some(pq_output(20_000, 1));

    let dir = TempDir::new().expect("temp dir");
    let config = config_at(dir.path());
    {
        let mut state = FinalizedState::new(&config, &network).expect("state opens");
        for block in &chain.blocks[..3] {
            commit(&mut state, block);
        }
        let legacy = state
            .db
            .utxo(&outpoint(&chain.mixed, 0))
            .expect("the legacy coin is unspent");
        assert!(!legacy.utxo.is_pq());
        let pq = state.db.utxo(&mixed_pq).expect("the PQ coin is unspent");
        assert_eq!(pq.utxo.pq_output(), original);

        commit(&mut state, &chain.blocks[3]);
        assert!(state
            .db
            .utxo(&mixed_pq)
            .expect("still unspent")
            .utxo
            .is_pq());
        assert!(
            state.db.utxo(&outpoint(&chain.creator, 0)).is_none(),
            "a later transaction in the same block spent the PQ coin"
        );
        assert!(state
            .db
            .utxo(&outpoint(&chain.same_block_spender, 0))
            .is_some());

        commit(&mut state, &chain.blocks[4]);
        assert!(state.db.utxo(&mixed_pq).is_none(), "the PQ input spent it");
        assert!(!state
            .db
            .utxo(&outpoint(&chain.spender, 0))
            .expect("created")
            .utxo
            .is_pq());
        assert!(state
            .db
            .utxo(&outpoint(&chain.spender, 1))
            .expect("created")
            .utxo
            .is_pq());
    }

    rollback_finalized_state(
        config.clone(),
        &network,
        RollbackFinalizedStateOptions {
            target_height: Height(3),
            keep_rolled_back_blocks: false,
            max_checkpoint_height: None,
        },
    )
    .expect("rolling back PQ spends succeeds");

    let state = FinalizedState::new(&config, &network).expect("state reopens");
    assert_eq!(state.db.tip().map(|(height, _)| height), Some(Height(3)));
    let restored = state
        .db
        .utxo(&mixed_pq)
        .expect("rollback restores the coin");
    assert_eq!(
        restored.utxo,
        transparent::Utxo::new_pq(pq_output(20_000, 1), Height(2), false)
    );
    for index in [0, 1] {
        assert!(
            state.db.utxo(&outpoint(&chain.spender, index)).is_none(),
            "rollback removes output {index} of the rolled-back block"
        );
    }
    assert!(state.db.utxo(&outpoint(&chain.creator, 0)).is_none());
    assert!(state
        .db
        .utxo(&outpoint(&chain.same_block_spender, 0))
        .is_some());
}

/// Rebuilding the spender index finds spends by PQ inputs, including in transactions with
/// no legacy input.
#[cfg(feature = "indexer")]
#[test]
fn spender_index_rebuild_indexes_pq_inputs() {
    use crate::{
        service::finalized_state::disk_format::upgrade::{cancel_channel, track_tx_locs_by_spends},
        OutputLocation, Spend, TransactionLocation,
    };

    let _init_guard = zakura_test::init();

    let chain = pq_chain();
    let mut state =
        FinalizedState::new(&crate::Config::ephemeral(), &Network::Mainnet).expect("state opens");
    for block in &chain.blocks {
        commit(&mut state, block);
    }

    let spender_of = |outpoint| {
        state
            .db
            .spending_transaction_hash(&Spend::OutPoint(outpoint))
            .expect("the database has transparent indexes")
    };
    let expected = [
        (outpoint(&chain.mixed, 1), chain.spender.hash()),
        (outpoint(&chain.creator, 0), chain.same_block_spender.hash()),
    ];
    for (spent, spender) in expected {
        assert_eq!(
            spender_of(spent),
            Some(spender),
            "the block write indexes it"
        );
    }

    let _ = state
        .db
        .tx_loc_by_spent_output_loc_cf()
        .new_batch_for_writing()
        .zs_delete_range(
            &OutputLocation::from_output_index(TransactionLocation::MIN, 0),
            &OutputLocation::from_output_index(TransactionLocation::MAX, u32::MAX),
        )
        .write_batch();
    for (spent, _) in expected {
        assert_eq!(spender_of(spent), None);
    }

    let (_cancel, cancel_receiver) = cancel_channel();
    track_tx_locs_by_spends::run(Height(4), &state.db, &cancel_receiver)
        .expect("the rebuild is not cancelled");
    for (spent, spender) in expected {
        assert_eq!(spender_of(spent), Some(spender), "the rebuild indexes it");
    }
}

/// A coinbase PQ coin matures after `MIN_TRANSPARENT_COINBASE_MATURITY` blocks, like a
/// legacy coinbase coin.
#[test]
fn coinbase_pq_coins_mature_after_100_blocks() {
    let _init_guard = zakura_test::init();

    let genesis = genesis();
    let value = amount(5_000);
    let coinbase = Arc::new(Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            coinbase: Some(
                CoinbaseBundle::new(Height(1), value, Vec::new(), b"pq".to_vec(), None)
                    .expect("the coinbase bundle fields are in range"),
            ),
            pq_outputs: vec![pq_output(5_000, 4)],
            ..V7Fields::default()
        }),
    });
    let block1 = child_block(&genesis, vec![coinbase.clone()]);

    let mut state =
        FinalizedState::new(&crate::Config::ephemeral(), &Network::Mainnet).expect("state opens");
    commit(&mut state, &genesis);
    commit(&mut state, &block1);

    let coin = outpoint(&coinbase, 0);
    assert!(state.db.utxo(&coin).expect("unspent").utxo.from_coinbase);

    // The spend has no transparent outputs, so only maturity limits it.
    let spend_at = |height: Height| {
        let spender = v7_tx(Vec::new(), Vec::new(), vec![pq_input(coin)], Vec::new());
        let block = child_block(
            &block1,
            vec![coinbase_tx(height, amount(1), &address()), spender],
        );
        check::utxo::transparent_spend(&SemanticallyVerifiedBlock::from(block), None, &state.db)
    };

    assert!(matches!(
        spend_at(Height(1 + 99)),
        Err(ValidateContextError::ImmatureTransparentCoinbaseSpend {
            min_spend_height: Height(101),
            ..
        })
    ));
    assert!(spend_at(Height(1 + 100)).is_ok());
}

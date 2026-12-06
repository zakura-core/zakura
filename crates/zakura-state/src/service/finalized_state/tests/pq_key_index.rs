//! Tests for the post-quantum (PQ) key index in the finalized state: block writes, finalized
//! reads, reads merged with a non-finalized chain, location rows shared with the address
//! index, the transparent index skip flag, and finalized rollback.
//!
//! The blocks are Mainnet blocks committed through the checkpoint path, which doesn't check
//! PQ activation, so v7 transactions can carry PQ inputs and outputs at low heights.

use std::{collections::HashSet, sync::Arc};

use tempfile::TempDir;

use zakura_chain::{
    amount::{Amount, NonNegative},
    block::{self, Block, Height},
    parameters::{Network, NetworkUpgrade},
    transaction::{
        self,
        v7::{CoinbaseBundle, V7Fields, ValueDeltas},
        LockTime, Transaction,
    },
    transparent::{self, Address, OutPoint},
    value_balance::ValueBalance,
};

use crate::{
    arbitrary::Prepare,
    config::{Config, PruningConfig, StorageMode},
    rollback_finalized_state,
    service::{
        check,
        finalized_state::{
            zakura_db::transparent::{
                BALANCE_BY_PQ_KEY, BALANCE_BY_TRANSPARENT_ADDR, TX_LOC_BY_SPENT_OUT_LOC,
            },
            CheckpointVerifiedBlock, FinalizedState, ZakuraDb,
        },
        non_finalized_state::Chain,
        read,
    },
    ContextuallyVerifiedBlock, OutputLocation, RollbackFinalizedStateOptions, TransactionLocation,
    TransparentIndexesUnavailable,
};

use super::rollback::{child_block, coinbase_tx, config_at, spend_tx};

/// The column families that hold the PQ key index. The PQ key index shares the location
/// column families with the address index.
const PQ_KEY_INDEX_COLUMN_FAMILIES: [&str; 3] = [
    BALANCE_BY_PQ_KEY,
    "tx_loc_by_transparent_addr_loc",
    "utxo_loc_by_transparent_addr_loc",
];

fn amount(zatoshis: i64) -> Amount<NonNegative> {
    Amount::try_from(zatoshis).expect("test amounts are valid")
}

fn key(seed: u8) -> transparent::PqLock {
    transparent::PqLock {
        parameters: transparent::PqParameters::Bonsai,
        commitment: [seed; transparent::PQ_COMMITMENT_BYTES],
    }
}

fn pq_output(zatoshis: i64, key: transparent::PqLock) -> transparent::PqOutput {
    transparent::PqOutput {
        value: amount(zatoshis),
        lock: key,
    }
}

/// A v7 transaction that spends `legacy_inputs` and `pq_inputs`, and creates `legacy_outputs`
/// then `pq_outputs`.
fn v7_tx(
    legacy_inputs: &[OutPoint],
    legacy_outputs: Vec<transparent::Output>,
    pq_inputs: &[OutPoint],
    pq_outputs: Vec<transparent::PqOutput>,
) -> Arc<Transaction> {
    Arc::new(Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs: legacy_inputs
            .iter()
            .map(|outpoint| transparent::Input::PrevOut {
                outpoint: *outpoint,
                unlock_script: transparent::Script::new(&[]),
                sequence: u32::MAX,
            })
            .collect(),
        outputs: legacy_outputs,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            pq_inputs: pq_inputs
                .iter()
                .map(|outpoint| transparent::PqInput {
                    outpoint: *outpoint,
                    sequence: u32::MAX,
                    unlock_script: transparent::Script::new(&[0x01]),
                })
                .collect(),
            pq_outputs,
            ..V7Fields::default()
        }),
    })
}

/// A v7 coinbase at `height` that pays `zatoshis` to `address`. The non-finalized chain
/// refuses coinbases older than v5.
fn v7_coinbase(height: Height, zatoshis: i64, address: &Address) -> Arc<Transaction> {
    let value = Amount::try_from(zatoshis).expect("test amounts are valid");
    Arc::new(Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: height,
        inputs: Vec::new(),
        outputs: vec![transparent::Output::new(amount(zatoshis), address.script())],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            coinbase: Some(
                CoinbaseBundle::new(height, value, Vec::new(), b"pq".to_vec(), None)
                    .expect("the coinbase bundle fields are in range"),
            ),
            value_deltas: ValueDeltas {
                transparent: -value,
                coinbase: value.constrain().expect("a coinbase value is non-negative"),
                ..Default::default()
            },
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

/// A Mainnet chain that receives PQ coins at height 2, and at height 3 spends one, receives
/// another, and creates and spends a third in the same block.
struct TestChain {
    blocks: Vec<Arc<Block>>,
    /// Every coinbase pays this address, and so do `fund`, `spend_a` and `spend_c`.
    address: Address,
    /// Key A receives 30,000 at height 2, spent at height 3.
    a: transparent::PqLock,
    /// Key B receives 10,000 at height 2 and 25,000 at height 3, both unspent.
    b: transparent::PqLock,
    /// Key C receives 10,000 at height 3, spent in the same block.
    c: transparent::PqLock,
    /// Height 2: one legacy output, then PQ outputs to A and B.
    fund: Arc<Transaction>,
    /// Height 3: spends A's coin, pays one legacy output, then a PQ output to B.
    spend_a: Arc<Transaction>,
    /// Height 3: pays C.
    fund_c: Arc<Transaction>,
    /// Height 3: spends C's coin.
    spend_c: Arc<Transaction>,
}

fn test_chain() -> TestChain {
    test_chain_on(&Network::Mainnet)
}

fn test_chain_on(network: &Network) -> TestChain {
    let address = Address::from_script_hash(network.kind(), [0x42; 20]);
    let (a, b, c) = (key(0xa), key(0xb), key(0xc));

    let genesis: Arc<Block> =
        block::genesis::bundled_genesis_block(network).expect("test network has a genesis block");

    let coinbase1 = coinbase_tx(Height(1), amount(50_000), &address);
    let block1 = child_block(&genesis, vec![coinbase1.clone()]);

    let fund = v7_tx(
        &[outpoint(&coinbase1, 0)],
        vec![transparent::Output::new(amount(10_000), address.script())],
        &[],
        vec![pq_output(30_000, a), pq_output(10_000, b)],
    );
    let block2 = child_block(
        &block1,
        vec![
            coinbase_tx(Height(2), amount(1_000), &address),
            fund.clone(),
        ],
    );

    let spend_a = v7_tx(
        &[],
        vec![transparent::Output::new(amount(5_000), address.script())],
        &[outpoint(&fund, 1)],
        vec![pq_output(25_000, b)],
    );
    let fund_c = v7_tx(
        &[outpoint(&fund, 0)],
        Vec::new(),
        &[],
        vec![pq_output(10_000, c)],
    );
    let spend_c = v7_tx(
        &[],
        vec![transparent::Output::new(amount(10_000), address.script())],
        &[outpoint(&fund_c, 0)],
        Vec::new(),
    );
    let block3 = child_block(
        &block2,
        vec![
            v7_coinbase(Height(3), 2_000, &address),
            spend_a.clone(),
            fund_c.clone(),
            spend_c.clone(),
        ],
    );

    TestChain {
        blocks: vec![genesis, block1, block2, block3],
        address,
        a,
        b,
        c,
        fund,
        spend_a,
        fund_c,
        spend_c,
    }
}

fn commit_checkpoint(state: &mut FinalizedState, blocks: &[Arc<Block>]) {
    for block in blocks {
        state
            .commit_finalized_direct(
                CheckpointVerifiedBlock::from(block.clone()).into(),
                None,
                None,
                "PQ key index tests",
            )
            .expect("committing a test block succeeds");
    }
}

fn location(height: u32, tx_index: usize, output_index: usize) -> OutputLocation {
    OutputLocation::from_usize(Height(height), tx_index, output_index)
}

fn tx_location(height: u32, tx_index: usize) -> TransactionLocation {
    TransactionLocation::from_usize(Height(height), tx_index)
}

fn full_range() -> std::ops::RangeInclusive<Height> {
    Height(0)..=Height::MAX
}

/// Returns the raw rows of the column families that hold the PQ key index, address rows
/// included.
fn pq_key_index_rows(db: &ZakuraDb) -> Vec<Vec<(Vec<u8>, Vec<u8>)>> {
    PQ_KEY_INDEX_COLUMN_FAMILIES
        .iter()
        .map(|cf| db.raw_column_family_entries_for_test(cf))
        .collect()
}

/// Asserts the finalized PQ key index of a state synced to height 3 of [`test_chain`].
fn assert_index_at_height_3(db: &ZakuraDb, chain: &TestChain) {
    let TestChain { a, b, c, .. } = chain;

    // A received one coin, which height 3 spent.
    assert_eq!(db.pq_key_utxos(a), Ok(Default::default()));
    assert_eq!(db.pq_key_balance(a), Ok(Some((amount(0), 30_000))));
    assert_eq!(
        db.pq_key_tx_ids(a, full_range()).unwrap(),
        [
            (tx_location(2, 1), chain.fund.hash()),
            (tx_location(3, 1), chain.spend_a.hash()),
        ]
        .into(),
    );

    // B's coins follow each transaction's legacy outputs: `fund` has one legacy output before
    // the PQ outputs to A and B, and `spend_a` has one before its PQ output.
    assert_eq!(
        db.pq_key_utxos(b),
        Ok([
            (location(2, 1, 2), pq_output(10_000, *b)),
            (location(3, 1, 1), pq_output(25_000, *b)),
        ]
        .into()),
    );
    assert_eq!(db.pq_key_balance(b), Ok(Some((amount(35_000), 35_000))));
    assert_eq!(
        db.pq_key_tx_ids(b, full_range()).unwrap(),
        [
            (tx_location(2, 1), chain.fund.hash()),
            (tx_location(3, 1), chain.spend_a.hash()),
        ]
        .into(),
    );

    // C's coin was created and spent in the same block.
    assert_eq!(db.pq_key_utxos(c), Ok(Default::default()));
    assert_eq!(db.pq_key_balance(c), Ok(Some((amount(0), 10_000))));
    assert_eq!(
        db.pq_key_tx_ids(c, full_range()).unwrap(),
        [
            (tx_location(3, 2), chain.fund_c.hash()),
            (tx_location(3, 3), chain.spend_c.hash()),
        ]
        .into(),
    );

    // An unused key has no rows.
    assert_eq!(db.pq_key_utxos(&key(0xd)), Ok(Default::default()));
    assert_eq!(db.pq_key_balance(&key(0xd)), Ok(None));
}

#[test]
fn finalized_blocks_index_pq_receives_and_spends_by_key() {
    let _init_guard = zakura_test::init();
    let chain = test_chain();

    let mut state = FinalizedState::new(&Config::ephemeral(), &Network::Mainnet)
        .expect("test state database opens");
    commit_checkpoint(&mut state, &chain.blocks);

    assert_index_at_height_3(&state.db, &chain);

    // The height range filters transactions by block.
    assert_eq!(
        state
            .db
            .pq_key_tx_ids(&chain.b, Height(2)..=Height(2))
            .unwrap(),
        [(tx_location(2, 1), chain.fund.hash())].into(),
    );
    assert_eq!(
        state
            .db
            .pq_key_tx_ids(&chain.b, Height(3)..=Height(3))
            .unwrap(),
        [(tx_location(3, 1), chain.spend_a.hash())].into(),
    );
    assert_eq!(
        state
            .db
            .pq_key_tx_ids(&chain.c, Height(1)..=Height(2))
            .unwrap(),
        Default::default(),
    );
}

#[test]
fn finalized_reads_answer_pq_key_queries_in_chain_order() {
    let _init_guard = zakura_test::init();
    let chain = test_chain();

    let mut state = FinalizedState::new(&Config::ephemeral(), &Network::Mainnet)
        .expect("test state database opens");
    commit_checkpoint(&mut state, &chain.blocks);

    let keys = HashSet::from([chain.a, chain.b, chain.c]);
    let utxos = read::pq_key_utxos(None::<Arc<Chain>>, &state.db, keys.clone())
        .expect("the indexed database answers PQ queries");
    let utxos: Vec<_> = utxos
        .utxos()
        .map(|(output, txid, location)| (*output, *txid, *location))
        .collect();
    assert_eq!(
        utxos,
        [
            (
                pq_output(10_000, chain.b),
                chain.fund.hash(),
                location(2, 1, 2)
            ),
            (
                pq_output(25_000, chain.b),
                chain.spend_a.hash(),
                location(3, 1, 1)
            ),
        ],
    );

    assert_eq!(
        read::pq_key_balance(None, &state.db, keys.clone())
            .expect("the indexed database answers PQ queries"),
        (amount(35_000), 75_000),
        "B holds both unspent coins; A, B and C received 30,000, 35,000 and 10,000",
    );

    let tx_ids = read::pq_key_tx_ids(None::<Arc<Chain>>, &state.db, keys, full_range())
        .expect("the indexed database answers PQ queries");
    assert_eq!(
        tx_ids.into_values().collect::<Vec<_>>(),
        [
            chain.fund.hash(),
            chain.spend_a.hash(),
            chain.fund_c.hash(),
            chain.spend_c.hash(),
        ],
    );
}

/// The UTXO, balance and transaction ID reads apply a non-finalized block's PQ transfers to
/// the finalized index.
#[test]
fn reads_merge_the_finalized_index_with_the_best_chain() {
    let _init_guard = zakura_test::init();
    let chain = test_chain();
    let network = Network::Mainnet;

    let mut state =
        FinalizedState::new(&Config::ephemeral(), &network).expect("test state database opens");
    commit_checkpoint(&mut state, &chain.blocks[..3]);

    // Height 3 is non-finalized.
    let block3 = chain.blocks[3].clone().prepare();
    let spent_utxos = check::utxo::transparent_spend(&block3, None, &state.db)
        .expect("height 3 spends finalized and same-block coins");
    let block3 =
        ContextuallyVerifiedBlock::with_block_and_spent_utxos(&network, block3, spent_utxos)
            .expect("height 3 preserves value");
    let best_chain = Arc::new(
        Chain::new(
            &network,
            Height(2),
            Default::default(),
            Default::default(),
            Default::default(),
            Default::default(),
            Default::default(),
            ValueBalance::fake_populated_pool(),
        )
        .push(block3)
        .expect("height 3 extends the finalized tip"),
    );

    let keys = HashSet::from([chain.a, chain.b, chain.c]);
    let utxos = read::pq_key_utxos(Some(best_chain.clone()), &state.db, keys.clone())
        .expect("the indexed database answers PQ queries");
    let utxos: Vec<_> = utxos
        .utxos()
        .map(|(output, txid, location)| (*output, *txid, *location))
        .collect();
    assert_eq!(
        utxos,
        [
            (
                pq_output(10_000, chain.b),
                chain.fund.hash(),
                location(2, 1, 2)
            ),
            (
                pq_output(25_000, chain.b),
                chain.spend_a.hash(),
                location(3, 1, 1)
            ),
        ],
        "the chain spends A's finalized coin, adds B's second coin, and nets out C's coin",
    );

    let balance = |keys: &[transparent::PqLock]| {
        read::pq_key_balance(
            Some(best_chain.clone()),
            &state.db,
            keys.iter().copied().collect(),
        )
        .expect("the indexed database answers PQ queries")
    };
    assert_eq!(
        balance(&[chain.a]),
        (amount(0), 30_000),
        "the chain spends A's finalized coin",
    );
    assert_eq!(
        balance(&[chain.b]),
        (amount(35_000), 35_000),
        "the chain adds B's second coin to its finalized coin",
    );
    assert_eq!(
        balance(&[chain.c]),
        (amount(0), 10_000),
        "the chain creates and spends C's only coin",
    );
    assert_eq!(
        balance(&[chain.a, chain.b, chain.c]),
        (amount(35_000), 75_000)
    );

    let tx_ids = |range| {
        read::pq_key_tx_ids(Some(best_chain.clone()), &state.db, keys.clone(), range)
            .expect("the indexed database answers PQ queries")
            .into_values()
            .collect::<Vec<transaction::Hash>>()
    };
    assert_eq!(
        tx_ids(full_range()),
        [
            chain.fund.hash(),
            chain.spend_a.hash(),
            chain.fund_c.hash(),
            chain.spend_c.hash(),
        ],
    );
    assert_eq!(
        tx_ids(Height(3)..=Height(3)),
        [
            chain.spend_a.hash(),
            chain.fund_c.hash(),
            chain.spend_c.hash(),
        ],
    );
    assert_eq!(tx_ids(Height(0)..=Height(2)), [chain.fund.hash()]);
}

/// A non-finalized block that pays a key more than half of `MAX_MONEY`, then spends that coin
/// back to the same key, leaves the key with one coin. Crediting the second PQ output before
/// debiting its input would count both coins and overflow the running balance.
#[test]
fn best_chain_debits_a_pq_self_spend_before_crediting_it() {
    let _init_guard = zakura_test::init();
    let network = Network::Mainnet;
    let address = Address::from_script_hash(network.kind(), [0x42; 20]);
    let k = key(0xa);
    let value = 11_000_000 * zakura_chain::amount::COIN;
    let fee = 1_000;

    let genesis: Arc<Block> =
        block::genesis::bundled_genesis_block(&network).expect("Mainnet has a genesis block");
    let coinbase1 = coinbase_tx(Height(1), amount(value), &address);
    let block1 = child_block(&genesis, vec![coinbase1.clone()]);
    let mut state =
        FinalizedState::new(&Config::ephemeral(), &network).expect("test state database opens");
    commit_checkpoint(&mut state, &[genesis, block1.clone()]);

    // Height 2 is non-finalized.
    let funding = outpoint(&coinbase1, 0);
    let receive = v7_tx(&[funding], Vec::new(), &[], vec![pq_output(value, k)]);
    let pq_coin = outpoint(&receive, 0);
    let respend = v7_tx(&[], Vec::new(), &[pq_coin], vec![pq_output(value - fee, k)]);
    let block2 = child_block(
        &block1,
        vec![v7_coinbase(Height(2), 1_000, &address), receive, respend],
    )
    .prepare();
    // The contextual spend check refuses a spend of the immature height 1 coinbase, so the
    // test supplies the spent coins.
    let spent_utxos = [
        (
            funding,
            state.db.utxo(&funding).expect("height 1 is finalized"),
        ),
        (pq_coin, block2.new_outputs[&pq_coin].clone()),
    ]
    .into();
    let block2 =
        ContextuallyVerifiedBlock::with_block_and_spent_utxos(&network, block2, spent_utxos)
            .expect("height 2 preserves value");
    let best_chain = Chain::new(
        &network,
        Height(1),
        Default::default(),
        Default::default(),
        Default::default(),
        Default::default(),
        Default::default(),
        ValueBalance::fake_populated_pool(),
    )
    .push(block2)
    .expect("height 2 extends the finalized tip");

    assert_eq!(
        best_chain.partial_pq_key_balance_change(&HashSet::from([k]), Height(2)),
        (
            Amount::try_from(value - fee).unwrap(),
            u64::try_from(2 * value - fee).unwrap()
        ),
    );
}

/// A finalized state whose tip is a competing height 2, and the best chain that a read took
/// before finalization committed that block and dropped the chain's fork.
struct DroppedFork {
    chain: TestChain,
    state: FinalizedState,
    /// Heights 2 and 3 of the dropped fork. Height 2 funds the PQ keys and height 3 is the test
    /// chain's height 3, so the fork pays `chain.address` and the PQ keys.
    dropped_chain: Arc<Chain>,
    /// The finalized height 2, which only pays `chain.address`.
    winner: Arc<Block>,
}

fn dropped_fork() -> DroppedFork {
    let chain = test_chain();
    let network = Network::Mainnet;

    let mut state =
        FinalizedState::new(&Config::ephemeral(), &network).expect("test state database opens");
    commit_checkpoint(&mut state, &chain.blocks[..2]);
    let block1 = &chain.blocks[1];

    let contextual = |block: Arc<Block>, spent_utxos| {
        ContextuallyVerifiedBlock::with_block_and_spent_utxos(
            &network,
            block.prepare(),
            spent_utxos,
        )
        .expect("the fork preserves value")
    };

    // The non-finalized chain refuses v1 coinbases, so the fork's height 2 has a v7 coinbase.
    // The fork's height 2 spends the finalized height 1 coinbase, which the contextual spend
    // check refuses, so the test supplies that spent coin.
    let fork2 = child_block(
        block1,
        vec![
            v7_coinbase(Height(2), 1_000, &chain.address),
            chain.fund.clone(),
        ],
    );
    let coinbase1 = outpoint(&block1.transactions[0], 0);
    let fork2_spent_utxos = [(
        coinbase1,
        state.db.utxo(&coinbase1).expect("height 1 is finalized"),
    )]
    .into();
    let fork3 = child_block(&fork2, chain.blocks[3].transactions.clone());
    let dropped_chain = Chain::new(
        &network,
        Height(1),
        Default::default(),
        Default::default(),
        Default::default(),
        Default::default(),
        Default::default(),
        ValueBalance::fake_populated_pool(),
    )
    .push(contextual(fork2, fork2_spent_utxos))
    .expect("the fork's height 2 extends the finalized tip");
    let fork3_spent_utxos =
        check::utxo::transparent_spend(&fork3.clone().prepare(), Some(&dropped_chain), &state.db)
            .expect("the fork's height 3 spends coins from its height 2");
    let fork3 = contextual(fork3, fork3_spent_utxos);
    let dropped_chain = Arc::new(
        dropped_chain
            .push(fork3)
            .expect("the fork's height 3 extends its height 2"),
    );

    // `child_block` copies the parent's header, so the winner changes the time to get a hash
    // of its own.
    let mut winner = child_block(
        block1,
        vec![coinbase_tx(Height(2), amount(7_000), &chain.address)],
    );
    Arc::make_mut(&mut winner).header = Arc::new(block::Header {
        time: winner.header.time + chrono::Duration::seconds(1),
        ..*winner.header
    });
    commit_checkpoint(&mut state, std::slice::from_ref(&winner));

    DroppedFork {
        chain,
        state,
        dropped_chain,
        winner,
    }
}

/// The PQ key reads ignore a best chain whose fork finalization dropped during the read,
/// instead of applying its transfers over the competing finalized block.
#[test]
fn pq_key_reads_ignore_a_dropped_fork() {
    let _init_guard = zakura_test::init();
    let DroppedFork {
        chain,
        state,
        dropped_chain,
        ..
    } = dropped_fork();
    let keys = HashSet::from([chain.a, chain.b, chain.c]);

    assert!(
        !dropped_chain.partial_pq_utxo_changes(&keys).0.is_empty(),
        "the dropped fork pays the keys",
    );

    let utxos = read::pq_key_utxos(Some(dropped_chain.clone()), &state.db, keys.clone())
        .expect("the indexed database answers PQ queries");
    assert_eq!(
        utxos.utxos().count(),
        0,
        "the finalized chain pays no PQ key"
    );

    let balance = |keys: &[transparent::PqLock]| {
        read::pq_key_balance(
            Some(dropped_chain.clone()),
            &state.db,
            keys.iter().copied().collect(),
        )
        .expect("the indexed database answers PQ queries")
    };
    // The fork's height 3 pays B, and spends A's coin from the fork's height 2.
    assert_eq!(balance(&[chain.b]), (amount(0), 0));
    assert_eq!(balance(&[chain.a, chain.b, chain.c]), (amount(0), 0));

    let tx_ids = read::pq_key_tx_ids(Some(dropped_chain), &state.db, keys, full_range())
        .expect("the indexed database answers PQ queries");
    assert!(tx_ids.is_empty());
}

/// The address reads ignore a best chain whose fork finalization dropped during the read,
/// instead of applying its transfers over the competing finalized block.
#[test]
fn address_reads_ignore_a_dropped_fork() {
    let _init_guard = zakura_test::init();
    let network = Network::Mainnet;
    let DroppedFork {
        chain,
        state,
        dropped_chain,
        winner,
    } = dropped_fork();
    let addresses = HashSet::from([chain.address]);
    let coinbase1 = chain.blocks[1].transactions[0].hash();
    let coinbase2 = winner.transactions[0].hash();

    let utxos = read::address_utxos(
        &network,
        Some(dropped_chain.clone()),
        &state.db,
        addresses.clone(),
    )
    .expect("the indexed database answers address queries");
    assert_eq!(
        utxos
            .utxos()
            .map(|(_address, txid, location, output)| (*txid, *location, output.value()))
            .collect::<Vec<_>>(),
        [
            (coinbase1, location(1, 0, 0), amount(50_000)),
            (coinbase2, location(2, 0, 0), amount(7_000)),
        ],
        "the finalized coinbases are unspent, and the fork's coins are absent",
    );
    assert_eq!(
        *utxos.last_height_and_hash(),
        Some((Height(2), winner.hash()))
    );

    let balance =
        read::transparent_balance(Some(dropped_chain.clone()), &state.db, addresses.clone())
            .expect("the indexed database answers address queries");
    assert_eq!(balance, (amount(57_000), 57_000));

    let tx_ids = read::transparent_tx_ids(Some(dropped_chain), &state.db, addresses, full_range())
        .expect("the indexed database answers address queries");
    assert_eq!(
        tx_ids.into_values().collect::<Vec<_>>(),
        [coinbase1, coinbase2]
    );
}

/// PQ key rows and address rows share the location column families. Each reader returns only
/// its own rows, even for a transaction that pays both an address and PQ keys.
#[test]
fn pq_key_and_address_rows_share_the_location_column_families() {
    let _init_guard = zakura_test::init();
    let chain = test_chain();

    let mut state = FinalizedState::new(&Config::ephemeral(), &Network::Mainnet)
        .expect("test state database opens");
    commit_checkpoint(&mut state, &chain.blocks);
    let db = &state.db;

    // `fund` pays the address at output 0, then A and B at outputs 1 and 2. The address
    // location is a legacy output, and each key location is a PQ output.
    assert_eq!(db.address_location(&chain.address), Some(location(1, 0, 0)));
    assert_eq!(db.pq_key_location(&chain.a), Some(location(2, 1, 1)));
    assert_eq!(db.pq_key_location(&chain.b), Some(location(2, 1, 2)));
    assert_eq!(db.pq_key_location(&chain.c), Some(location(3, 2, 0)));

    // The address reads skip the PQ coins.
    let address_utxos = db
        .address_utxos(&chain.address)
        .expect("the indexed database answers address queries");
    assert_eq!(
        address_utxos.keys().copied().collect::<Vec<_>>(),
        [
            location(2, 0, 0),
            location(3, 0, 0),
            location(3, 1, 0),
            location(3, 3, 0),
        ],
    );
    assert!(address_utxos
        .values()
        .all(|output| output.address(&Network::Mainnet) == Some(chain.address)));
    assert_eq!(
        db.address_balance(&chain.address),
        Ok(Some((amount(18_000), 78_000)))
    );
    let address_tx_ids = db
        .address_tx_ids(&chain.address, full_range())
        .expect("the indexed database answers address queries");
    assert_eq!(
        address_tx_ids.keys().copied().collect::<Vec<_>>(),
        [
            tx_location(1, 0),
            tx_location(2, 0),
            tx_location(2, 1),
            tx_location(3, 0),
            tx_location(3, 1),
            tx_location(3, 2),
            tx_location(3, 3),
        ],
    );

    // The PQ key reads skip the legacy coins and the coinbases.
    assert_index_at_height_3(db, &chain);

    // The shared column families hold the address rows and the PQ key rows, and nothing else.
    let keys = [chain.a, chain.b, chain.c];
    let pq_utxo_count: usize = keys
        .iter()
        .map(|key| db.pq_key_utxos(key).unwrap().len())
        .sum();
    let pq_tx_count: usize = keys
        .iter()
        .map(|key| db.pq_key_tx_ids(key, full_range()).unwrap().len())
        .sum();
    assert_eq!(
        db.raw_column_family_entries_for_test("utxo_loc_by_transparent_addr_loc")
            .len(),
        address_utxos.len() + pq_utxo_count,
    );
    assert_eq!(
        db.raw_column_family_entries_for_test("tx_loc_by_transparent_addr_loc")
            .len(),
        address_tx_ids.len() + pq_tx_count,
    );
}

/// A database that skips transparent indexes writes no PQ key index rows, and refuses PQ
/// queries rather than answer them from partial data.
#[test]
fn skipped_transparent_indexes_skip_and_refuse_the_pq_key_index() {
    let _init_guard = zakura_test::init();
    let chain = test_chain();
    let dir = TempDir::new().expect("temp dir");
    let config = Config {
        cache_dir: dir.path().to_path_buf(),
        ephemeral: false,
        storage_mode: StorageMode::Pruned(PruningConfig::default()),
        checkpoint_sync: true,
        ..Config::default()
    };

    let mut state =
        FinalizedState::new(&config, &Network::Mainnet).expect("test state database opens");
    assert!(state.db.skips_transparent_indexes());
    commit_checkpoint(&mut state, &chain.blocks);

    assert!(pq_key_index_rows(&state.db).iter().all(Vec::is_empty));
    assert_eq!(
        state.db.pq_key_utxos(&chain.b),
        Err(TransparentIndexesUnavailable)
    );
    assert_eq!(
        state.db.pq_key_tx_ids(&chain.b, full_range()),
        Err(TransparentIndexesUnavailable)
    );
    assert_eq!(
        state.db.pq_key_balance(&chain.b),
        Err(TransparentIndexesUnavailable)
    );

    let keys = HashSet::from([chain.b]);
    let utxos = read::pq_key_utxos(None::<Arc<Chain>>, &state.db, keys.clone())
        .expect_err("the read refuses PQ queries");
    assert!(utxos.is::<TransparentIndexesUnavailable>());
    let balance = read::pq_key_balance(None, &state.db, keys.clone())
        .expect_err("the read refuses PQ queries");
    assert!(balance.is::<TransparentIndexesUnavailable>());
    let tx_ids = read::pq_key_tx_ids(None::<Arc<Chain>>, &state.db, keys, full_range())
        .expect_err("the read refuses PQ queries");
    assert!(tx_ids.is::<TransparentIndexesUnavailable>());
}

/// Rolling back undoes the PQ key index rows of the removed blocks, so the rolled-back
/// database holds the same rows as one synced to the target.
#[test]
fn rollback_undoes_the_pq_key_index() {
    let _init_guard = zakura_test::init();
    let chain = test_chain();
    let network = Network::Mainnet;

    let synced = |tip: usize| {
        let dir = TempDir::new().expect("temp dir");
        let config = config_at(dir.path());
        let mut state = FinalizedState::new(&config, &network).expect("test state opens");
        commit_checkpoint(&mut state, &chain.blocks[..=tip]);
        (dir, config, state)
    };

    for target in [2, 1] {
        let (_dir, config, state) = synced(3);
        assert_index_at_height_3(&state.db, &chain);
        drop(state);

        rollback_finalized_state(
            config.clone(),
            &network,
            RollbackFinalizedStateOptions {
                target_height: Height(target),
                keep_rolled_back_blocks: false,
                max_checkpoint_height: None,
            },
        )
        .expect("rolling back PQ transfers succeeds");

        let rolled = FinalizedState::new(&config, &network).expect("rolled-back state opens");
        let (_fresh_dir, _fresh_config, fresh) = synced(target as usize);
        assert_eq!(
            pq_key_index_rows(&rolled.db),
            pq_key_index_rows(&fresh.db),
            "rollback to height {target} matches a fresh sync",
        );

        if target == 2 {
            assert_eq!(
                rolled.db.pq_key_utxos(&chain.a),
                Ok([(location(2, 1, 1), pq_output(30_000, chain.a))].into()),
                "rollback restores the coin height 3 spent",
            );
            assert_eq!(
                rolled.db.pq_key_balance(&chain.b),
                Ok(Some((amount(10_000), 10_000)))
            );
            assert_eq!(rolled.db.pq_key_balance(&chain.c), Ok(None));
        } else {
            for key in [chain.a, chain.b, chain.c] {
                assert_eq!(rolled.db.pq_key_balance(&key), Ok(None));
                assert_eq!(
                    rolled.db.pq_key_tx_ids(&key, full_range()),
                    Ok(Default::default())
                );
            }
        }
    }
}

/// A coinbase PQ output is indexed under its key like any other PQ output.
#[test]
fn finalized_blocks_index_a_coinbase_pq_output() {
    let _init_guard = zakura_test::init();
    let chain = test_chain();
    let d = key(0xd);

    let mut state = FinalizedState::new(&Config::ephemeral(), &Network::Mainnet)
        .expect("test state database opens");
    commit_checkpoint(&mut state, &chain.blocks[..3]);

    let mut coinbase = v7_coinbase(Height(3), 2_000, &chain.address);
    let Transaction::V7 { v7_fields, .. } = Arc::make_mut(&mut coinbase) else {
        unreachable!("v7_coinbase builds a v7 transaction");
    };
    v7_fields.pq_outputs.push(pq_output(4_000, d));
    let block3 = child_block(&chain.blocks[2], vec![coinbase.clone()]);
    commit_checkpoint(&mut state, &[block3]);

    // The coinbase has one legacy output before its PQ output.
    assert_eq!(
        state.db.pq_key_balance(&d),
        Ok(Some((amount(4_000), 4_000)))
    );
    assert_eq!(
        state.db.pq_key_utxos(&d),
        Ok([(location(3, 0, 1), pq_output(4_000, d))].into()),
    );
    assert_eq!(
        state.db.pq_key_tx_ids(&d, full_range()).unwrap(),
        [(tx_location(3, 0), coinbase.hash())].into(),
    );
}

/// A finalized block that spends a key's coin with change to the same key leaves the change
/// as the key's only coin. Rolling the block back restores the spent coin.
#[test]
fn finalized_change_to_the_spent_key_rolls_back() {
    let _init_guard = zakura_test::init();
    let chain = test_chain();
    let network = Network::Mainnet;
    let dir = TempDir::new().expect("temp dir");
    let config = config_at(dir.path());

    let mut state = FinalizedState::new(&config, &network).expect("test state database opens");
    commit_checkpoint(&mut state, &chain.blocks[..3]);

    // Spends A's 30,000 coin, pays 5,000 to the address, then 25,000 change to A.
    let change = v7_tx(
        &[],
        vec![transparent::Output::new(
            amount(5_000),
            chain.address.script(),
        )],
        &[outpoint(&chain.fund, 1)],
        vec![pq_output(25_000, chain.a)],
    );
    let block3 = child_block(
        &chain.blocks[2],
        vec![
            v7_coinbase(Height(3), 2_000, &chain.address),
            change.clone(),
        ],
    );
    commit_checkpoint(&mut state, &[block3]);

    assert_eq!(
        state.db.pq_key_balance(&chain.a),
        Ok(Some((amount(25_000), 55_000)))
    );
    assert_eq!(
        state.db.pq_key_utxos(&chain.a),
        Ok([(location(3, 1, 1), pq_output(25_000, chain.a))].into()),
    );
    assert_eq!(
        state.db.pq_key_tx_ids(&chain.a, full_range()).unwrap(),
        [
            (tx_location(2, 1), chain.fund.hash()),
            (tx_location(3, 1), change.hash()),
        ]
        .into(),
    );
    drop(state);

    rollback_finalized_state(
        config.clone(),
        &network,
        RollbackFinalizedStateOptions {
            target_height: Height(2),
            keep_rolled_back_blocks: false,
            max_checkpoint_height: None,
        },
    )
    .expect("rolling back the change succeeds");

    let rolled = FinalizedState::new(&config, &network).expect("rolled-back state opens");
    assert_eq!(
        rolled.db.pq_key_balance(&chain.a),
        Ok(Some((amount(30_000), 30_000)))
    );
    assert_eq!(
        rolled.db.pq_key_utxos(&chain.a),
        Ok([(location(2, 1, 1), pq_output(30_000, chain.a))].into()),
    );
    assert_eq!(
        rolled.db.pq_key_tx_ids(&chain.a, full_range()).unwrap(),
        [(tx_location(2, 1), chain.fund.hash())].into(),
    );
}

/// The transparent column families that a finalized rollback rewrites: the UTXO set, both
/// balance indexes, the shared location indexes and the spender index.
const ROLLBACK_TRANSPARENT_COLUMN_FAMILIES: [&str; 6] = [
    "utxo_by_out_loc",
    BALANCE_BY_TRANSPARENT_ADDR,
    BALANCE_BY_PQ_KEY,
    "tx_loc_by_transparent_addr_loc",
    "utxo_loc_by_transparent_addr_loc",
    TX_LOC_BY_SPENT_OUT_LOC,
];

/// Asserts that `db` holds the same transparent rows as a new database that commits `blocks`.
fn assert_transparent_rows_match_a_fresh_sync(db: &ZakuraDb, blocks: &[Arc<Block>], step: &str) {
    let mut fresh = FinalizedState::new(&Config::ephemeral(), &Network::Mainnet)
        .expect("test state database opens");
    commit_checkpoint(&mut fresh, blocks);

    for cf in ROLLBACK_TRANSPARENT_COLUMN_FAMILIES {
        assert_eq!(
            db.raw_column_family_entries_for_test(cf),
            fresh.db.raw_column_family_entries_for_test(cf),
            "{step}: {cf} matches a fresh sync",
        );
    }
}

fn roll_back_to(config: &Config, target: u32) {
    rollback_finalized_state(
        config.clone(),
        &Network::Mainnet,
        RollbackFinalizedStateOptions {
            target_height: Height(target),
            keep_rolled_back_blocks: false,
            max_checkpoint_height: None,
        },
    )
    .unwrap_or_else(|error| panic!("rolling back to height {target} succeeds: {error:?}"));
}

/// Rolls a Mainnet database back across a live zero-value coin, spends the coin after a
/// reopen, rolls back across a later payment to the spent coin's address or key, then rolls
/// back below the coin.
///
/// `blocks` runs from genesis to height 3. Height 2 creates the zero-value `coin`, and height 3
/// pays the coin's address or key again. `spend` replaces height 3 and spends the coin.
/// `repay` is height 4 on top of `spend` and pays the address or key again. `balance` reads
/// the balance row of the coin's address or key.
fn assert_rollback_keeps_a_zero_value_coin_spendable(
    blocks: &[Arc<Block>],
    spend: Arc<Block>,
    repay: Arc<Block>,
    coin: OutPoint,
    balance: impl Fn(
        &ZakuraDb,
    ) -> Result<Option<(Amount<NonNegative>, u64)>, TransparentIndexesUnavailable>,
) {
    let network = Network::Mainnet;
    let dir = TempDir::new().expect("temp dir");
    let config = config_at(dir.path());
    {
        let mut state = FinalizedState::new(&config, &network).expect("test state opens");
        commit_checkpoint(&mut state, blocks);
    }

    // Height 2 keeps the zero-value coin unspent, so its balance row must stay.
    roll_back_to(&config, 2);
    let mut rolled = FinalizedState::new(&config, &network).expect("rolled-back state opens");
    assert!(
        rolled.db.utxo(&coin).is_some(),
        "the zero-value coin is unspent"
    );
    assert_eq!(balance(&rolled.db), Ok(Some((amount(0), 0))));
    assert_transparent_rows_match_a_fresh_sync(&rolled.db, &blocks[..=2], "rollback to height 2");

    // Spending the coin debits its balance row.
    commit_checkpoint(&mut rolled, std::slice::from_ref(&spend));
    assert!(
        rolled.db.utxo(&coin).is_none(),
        "the spend removes the coin"
    );
    assert_eq!(balance(&rolled.db), Ok(Some((amount(0), 0))));
    let spent_chain: Vec<_> = blocks[..=2].iter().cloned().chain([spend]).collect();
    assert_transparent_rows_match_a_fresh_sync(&rolled.db, &spent_chain, "spend after rollback");

    // The spent coin was the first output to the address or key, so the row stays when a
    // rollback reverses a later payment, even with no coin left and nothing received.
    commit_checkpoint(&mut rolled, std::slice::from_ref(&repay));
    drop(rolled);
    roll_back_to(&config, 3);
    let rolled = FinalizedState::new(&config, &network).expect("rolled-back state opens");
    assert_eq!(balance(&rolled.db), Ok(Some((amount(0), 0))));
    assert_transparent_rows_match_a_fresh_sync(&rolled.db, &spent_chain, "rollback to height 3");
    drop(rolled);

    // Rolling back below the coin reverses the spend and the coin, and removes the row.
    roll_back_to(&config, 1);
    let rolled = FinalizedState::new(&config, &network).expect("rolled-back state opens");
    assert_eq!(balance(&rolled.db), Ok(None));
    assert_transparent_rows_match_a_fresh_sync(&rolled.db, &blocks[..=1], "rollback to height 1");
}

/// A finalized rollback keeps the balance row of a PQ key that still holds a zero-value coin,
/// so the coin stays spendable and a deeper rollback can reverse it.
#[test]
fn rollback_keeps_the_key_row_of_a_zero_value_pq_coin() {
    let _init_guard = zakura_test::init();
    let network = Network::Mainnet;
    let address = Address::from_script_hash(network.kind(), [0x42; 20]);
    let k = key(0xe);

    let genesis: Arc<Block> =
        block::genesis::bundled_genesis_block(&network).expect("Mainnet has a genesis block");
    let coinbase1 = coinbase_tx(Height(1), amount(50_000), &address);
    let block1 = child_block(&genesis, vec![coinbase1.clone()]);

    // Consensus allows a zero-value PQ output.
    let fund = v7_tx(
        &[outpoint(&coinbase1, 0)],
        vec![transparent::Output::new(amount(50_000), address.script())],
        &[],
        vec![pq_output(0, k)],
    );
    let coin = outpoint(&fund, 1);
    let block2 = child_block(
        &block1,
        vec![
            coinbase_tx(Height(2), amount(1_000), &address),
            fund.clone(),
        ],
    );

    let pay = v7_tx(
        &[outpoint(&fund, 0)],
        vec![transparent::Output::new(amount(49_000), address.script())],
        &[],
        vec![pq_output(1_000, k)],
    );
    let block3 = child_block(
        &block2,
        vec![coinbase_tx(Height(3), amount(1_000), &address), pay.clone()],
    );

    let spend = child_block(
        &block2,
        vec![
            coinbase_tx(Height(3), amount(1_000), &address),
            v7_tx(&[], Vec::new(), &[coin], Vec::new()),
        ],
    );
    let repay = child_block(
        &spend,
        vec![coinbase_tx(Height(4), amount(1_000), &address), pay],
    );

    assert_rollback_keeps_a_zero_value_coin_spendable(
        &[genesis, block1, block2, block3],
        spend,
        repay,
        coin,
        |db| db.pq_key_balance(&k),
    );
}

/// A finalized rollback keeps the balance row of an address that still holds a zero-value
/// coin. The blocks use no PQ feature.
#[test]
fn rollback_keeps_the_address_row_of_a_zero_value_coin() {
    let _init_guard = zakura_test::init();
    let network = Network::Mainnet;
    let miner = Address::from_script_hash(network.kind(), [0x42; 20]);
    let receiver = Address::from_script_hash(network.kind(), [0x43; 20]);

    let genesis: Arc<Block> =
        block::genesis::bundled_genesis_block(&network).expect("Mainnet has a genesis block");
    let block1 = child_block(
        &genesis,
        vec![coinbase_tx(Height(1), amount(50_000), &miner)],
    );

    // Consensus allows a zero-value output.
    let zero_coinbase = coinbase_tx(Height(2), amount(0), &receiver);
    let coin = outpoint(&zero_coinbase, 0);
    let block2 = child_block(&block1, vec![zero_coinbase]);

    let block3 = child_block(
        &block2,
        vec![coinbase_tx(Height(3), amount(1_000), &receiver)],
    );

    let spend = child_block(
        &block2,
        vec![
            coinbase_tx(Height(3), amount(1_000), &miner),
            spend_tx(coin, amount(0), &miner),
        ],
    );
    let repay = child_block(
        &spend,
        vec![coinbase_tx(Height(4), amount(1_000), &receiver)],
    );

    assert_rollback_keeps_a_zero_value_coin_spendable(
        &[genesis, block1, block2, block3],
        spend,
        repay,
        coin,
        |db| db.address_balance(&receiver),
    );
}

#[test]
fn regtest_format_33_starts_a_fresh_database() {
    use crate::constants::{state_database_format_version_in_code, STATE_DATABASE_KIND};

    let _init_guard = zakura_test::init();
    let network = Network::new_regtest(Default::default());
    let mut chain = test_chain_on(&network);
    let dir = TempDir::new().unwrap();
    let config = config_at(dir.path());
    let current = state_database_format_version_in_code();
    let previous = semver::Version::new(33, 0, 0);
    let current_path = config.db_path(STATE_DATABASE_KIND, current.major, &network);
    let previous_path = config.db_path(STATE_DATABASE_KIND, previous.major, &network);
    {
        let mut state = FinalizedState::new(&config, &network).unwrap();
        commit_checkpoint(&mut state, &chain.blocks[..2]);
        for height in 2..chain.blocks.len() {
            let block = super::rollback::child_block_with_history_commitment(
                &chain.blocks[height - 1],
                chain.blocks[height].transactions.clone(),
                &network,
                &state.db.history_tree(),
            );
            commit_checkpoint(&mut state, std::slice::from_ref(&block));
            chain.blocks[height] = block;
        }
        crate::write_database_format_version_to_disk(
            &config,
            STATE_DATABASE_KIND,
            current.major,
            &previous,
            &network,
        )
        .unwrap();
    }
    std::fs::create_dir_all(previous_path.parent().unwrap()).unwrap();
    std::fs::rename(&current_path, &previous_path).unwrap();
    {
        let mut state = FinalizedState::new(&config, &network).unwrap();
        assert_eq!(state.db.finalized_tip_height(), None);
        assert!(previous_path.exists());
        commit_checkpoint(&mut state, &chain.blocks);
        assert_index_at_height_3(&state.db, &chain);
    }
    rollback_finalized_state(
        config.clone(),
        &network,
        RollbackFinalizedStateOptions {
            target_height: Height(2),
            keep_rolled_back_blocks: false,
            max_checkpoint_height: None,
        },
    )
    .unwrap();
    let mut state = FinalizedState::new(&config, &network).unwrap();
    assert_eq!(
        state.db.pq_key_utxos(&chain.a),
        Ok([(location(2, 1, 1), pq_output(30_000, chain.a))].into())
    );
    commit_checkpoint(&mut state, &chain.blocks[3..]);
    assert_index_at_height_3(&state.db, &chain);
}

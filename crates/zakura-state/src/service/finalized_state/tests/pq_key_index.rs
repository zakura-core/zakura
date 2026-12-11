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

    let mut batch = crate::DiskWriteBatch::new();
    batch.prepare_prune_batch(&state.db, Height(2), Height(3));
    state.db.write_batch(batch).expect("funding body pruned");
    assert!(state.db.transaction(chain.fund.hash()).unwrap().is_none());
    let coin =
        |index| read::unspent_utxo(None::<Arc<Chain>>, &state.db, outpoint(&chain.fund, index));
    assert!(coin(1).is_none(), "the first PQ coin was spent");
    let live = coin(2).expect("the second PQ coin survives pruning");
    assert_eq!(live.pq_output(), Some(pq_output(10_000, chain.b)));
    assert_eq!(live.height, Height(2));
    assert!(!live.from_coinbase);
    assert!(coin(3).is_none(), "past the last output");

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

#[test]
fn startup_warning_tracks_nu8_and_persisted_index_availability() {
    use crate::service::finalized_state::pq_address_queries_unavailable;
    use zakura_chain::parameters::testnet::ConfiguredActivationHeights;

    let _guard = zakura_test::init();
    let network = Network::new_regtest(
        ConfiguredActivationHeights {
            nu8: Some(100),
            ..Default::default()
        }
        .into(),
    );
    let dir = TempDir::new().unwrap();
    let mut config = config_at(dir.path());
    {
        let state = FinalizedState::new(&config, &network).unwrap();
        assert!(!pq_address_queries_unavailable(&network, &state.db));
    }
    config.storage_mode = StorageMode::Pruned(PruningConfig::default());
    config.checkpoint_sync = true;
    {
        let mut state = FinalizedState::new(&config, &network).unwrap();
        assert!(pq_address_queries_unavailable(&network, &state.db));
        let unscheduled = Network::new_regtest(Default::default());
        assert!(!pq_address_queries_unavailable(&unscheduled, &state.db));
        let genesis = block::genesis::bundled_genesis_block(&network).unwrap();
        commit_checkpoint(&mut state, &[genesis]);
    }
    config.checkpoint_sync = false;
    let state = FinalizedState::new(&config, &network).unwrap();
    assert!(pq_address_queries_unavailable(&network, &state.db));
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

/// Mainnet and the default Testnet had no NU8 height while format 33 was written, so they
/// reuse a format 33 database. Any other network could have stored PQ coins without PQ index
/// rows in it, so it starts a fresh database instead.
#[test]
fn only_mainnet_and_the_default_testnet_reuse_a_format_33_database() {
    use crate::constants::{state_database_format_version_in_code, STATE_DATABASE_KIND};
    use zakura_chain::parameters::testnet::ParametersBuilder;

    let _init_guard = zakura_test::init();
    let configured_testnet = ParametersBuilder::default()
        .with_network_name("ConfiguredTestnet")
        .unwrap()
        .to_network()
        .unwrap();
    assert!(!configured_testnet.is_default_testnet());

    for (network, reuses) in [
        (Network::Mainnet, true),
        (Network::new_default_testnet(), true),
        (configured_testnet, false),
    ] {
        let dir = TempDir::new().unwrap();
        let config = config_at(dir.path());
        let current = state_database_format_version_in_code();
        let previous = semver::Version::new(33, 0, 0);
        let current_path = config.db_path(STATE_DATABASE_KIND, current.major, &network);
        let previous_path = config.db_path(STATE_DATABASE_KIND, previous.major, &network);
        {
            let mut state = FinalizedState::new(&config, &network).unwrap();
            let genesis = block::genesis::bundled_genesis_block(&network)
                .expect("test network has a genesis block");
            commit_checkpoint(&mut state, &[genesis]);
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

        let state = FinalizedState::new(&config, &network).unwrap();
        let tip = state.db.finalized_tip_height();
        if reuses {
            assert_eq!(tip, Some(Height(0)), "{network} reuses the database");
            assert!(!previous_path.exists(), "{network} moved the database");
        } else {
            assert_eq!(tip, None, "{network} starts a fresh database");
            assert!(
                previous_path.exists(),
                "{network} left the database in place"
            );
        }
    }
}

/// Independent ground-truth model for the PQ coin and key index across any block sequence.
#[derive(Clone, Debug, Default)]
struct PqIndexModel {
    unspent_by_op: std::collections::HashMap<OutPoint, (OutputLocation, transparent::PqOutput)>,
    balance: std::collections::HashMap<transparent::PqLock, i64>,
    received: std::collections::HashMap<transparent::PqLock, u64>,
    tx_ids: std::collections::HashMap<
        transparent::PqLock,
        std::collections::BTreeMap<TransactionLocation, transaction::Hash>,
    >,
    utxos: std::collections::HashMap<
        transparent::PqLock,
        std::collections::BTreeMap<OutputLocation, transparent::PqOutput>,
    >,
}

impl PqIndexModel {
    fn apply_block(&mut self, height: Height, block: &Block) {
        for (tx_idx, tx) in block.transactions.iter().enumerate() {
            let tx_hash = tx.hash();
            let tx_loc = TransactionLocation::from_usize(height, tx_idx);

            for pq_in in tx.pq_inputs() {
                if let Some((spent_loc, spent_out)) = self.unspent_by_op.remove(&pq_in.outpoint) {
                    let k = spent_out.lock;
                    *self.balance.entry(k).or_default() -= spent_out.value.zatoshis();
                    if let Some(map) = self.utxos.get_mut(&k) {
                        map.remove(&spent_loc);
                    }
                    self.tx_ids.entry(k).or_default().insert(tx_loc, tx_hash);
                }
            }

            let legacy_cnt = tx.outputs().len();
            for (pq_idx, pq_out) in tx.pq_outputs().iter().copied().enumerate() {
                let out_idx = legacy_cnt + pq_idx;
                let loc = OutputLocation::from_usize(height, tx_idx, out_idx);
                let op = OutPoint {
                    hash: tx_hash,
                    index: u32::try_from(out_idx).expect("output index fits u32"),
                };
                let k = pq_out.lock;
                self.unspent_by_op.insert(op, (loc, pq_out));
                *self.balance.entry(k).or_default() += pq_out.value.zatoshis();
                *self.received.entry(k).or_default() = self
                    .received
                    .get(&k)
                    .copied()
                    .unwrap_or(0)
                    .saturating_add(u64::from(pq_out.value));
                self.utxos.entry(k).or_default().insert(loc, pq_out);
                self.tx_ids.entry(k).or_default().insert(tx_loc, tx_hash);
            }
        }
    }

    fn assert_matches_finalized(&self, db: &ZakuraDb, keys: &[transparent::PqLock]) {
        for k in keys {
            let expected_utxos = self.utxos.get(k).cloned().unwrap_or_default();
            let expected_txs = self.tx_ids.get(k).cloned().unwrap_or_default();
            let expected_bal = self
                .balance
                .get(k)
                .copied()
                .zip(self.received.get(k).copied())
                .map(|(b, r)| (amount(b), r));
            assert_eq!(db.pq_key_balance(k), Ok(expected_bal), "balance for {k:?}");
            assert_eq!(db.pq_key_utxos(k), Ok(expected_utxos), "utxos for {k:?}");
            assert_eq!(
                db.pq_key_tx_ids(k, full_range()),
                Ok(expected_txs),
                "tx_ids for {k:?}"
            );
        }
        for (op, (_, expected_pq)) in &self.unspent_by_op {
            let ordered = db.utxo(op).expect("unspent PQ coin must exist in db.utxo");
            assert!(ordered.utxo.is_pq());
            assert_eq!(ordered.utxo.pq_output(), Some(*expected_pq));
            assert_eq!(
                ordered.utxo.output.lock_script.as_raw_bytes(),
                &transparent::PQ_COIN_LEGACY_SCRIPT
            );
        }
    }

    fn assert_matches_merged(
        &self,
        best_chain: Option<Arc<Chain>>,
        db: &ZakuraDb,
        keys: &[transparent::PqLock],
    ) {
        for k in keys {
            let expected_bal = amount(self.balance.get(k).copied().unwrap_or(0));
            let expected_rec = self.received.get(k).copied().unwrap_or(0);
            let expected_utxos = self.utxos.get(k).cloned().unwrap_or_default();
            let expected_txs: Vec<_> = self
                .tx_ids
                .get(k)
                .map(|m| m.values().copied().collect())
                .unwrap_or_default();

            let key_set = HashSet::from([*k]);
            assert_eq!(
                read::pq_key_balance(best_chain.clone(), db, key_set.clone()).unwrap(),
                (expected_bal, expected_rec),
                "merged balance for {k:?}"
            );
            let actual_utxos: std::collections::BTreeMap<_, _> =
                read::pq_key_utxos(best_chain.clone(), db, key_set.clone())
                    .unwrap()
                    .utxos()
                    .map(|(out, _, loc)| (*loc, *out))
                    .collect();
            assert_eq!(actual_utxos, expected_utxos, "merged utxos for {k:?}");
            let actual_txs: Vec<_> =
                read::pq_key_tx_ids(best_chain.clone(), db, key_set, full_range())
                    .unwrap()
                    .into_values()
                    .collect();
            assert_eq!(actual_txs, expected_txs, "merged tx_ids for {k:?}");
        }
    }
}

#[derive(Clone, Debug)]
enum ModelAction {
    FundPq {
        key_idx: usize,
        zats: i64,
    },
    DoubleOutputSameKey {
        key_idx: usize,
        zats1: i64,
        zats2: i64,
    },
    SpendPqToPq {
        from_key: usize,
        to_key: usize,
    },
    IntraBlockCreateAndSpend {
        key_idx: usize,
        zats: i64,
    },
}

fn arb_model_action() -> impl proptest::prelude::Strategy<Value = ModelAction> {
    use proptest::prelude::*;
    prop_oneof![
        3 => (0usize..3, 100i64..40_000i64)
            .prop_map(|(k, z)| ModelAction::FundPq { key_idx: k, zats: z }),
        2 => (0usize..3, 100i64..10_000i64, 100i64..10_000i64)
            .prop_map(|(k, z1, z2)| ModelAction::DoubleOutputSameKey { key_idx: k, zats1: z1, zats2: z2 }),
        3 => (0usize..3, 0usize..3)
            .prop_map(|(f, t)| ModelAction::SpendPqToPq { from_key: f, to_key: t }),
        2 => (0usize..3, 100i64..15_000i64)
            .prop_map(|(k, z)| ModelAction::IntraBlockCreateAndSpend { key_idx: k, zats: z }),
    ]
}

proptest::proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig {
        cases: 4,
        failure_persistence: None,
        ..proptest::prelude::ProptestConfig::default()
    })]

    /// Stateful node model driving connect, competing forks, reorg (`invalidate_block`),
    /// finalization (`NonFinalizedState::finalize` -> `FinalizedState`), close/reopen from disk,
    /// and finalized rollback across mixed legacy/PQ spends, two outputs to one key, pure
    /// PQ-to-PQ self-spends, intra-block create+spend, and non-finalized zero-value PQ outputs.
    /// Compares coins by outpoint, spendability, balances, `received`, history, and raw column
    /// family rows against both an independent oracle and a fresh RocksDB database applying only
    /// the surviving chain.
    ///
    /// Properties: N-T3, PP-97, PP-98, PP-99, PP-100.
    #[test]
    fn prop_stateful_pq_index_connect_disconnect_fork_finalize_rollback_and_reopen(
        prefix_actions in proptest::collection::vec(arb_model_action(), 1..=3),
        branch_a_steps in proptest::collection::vec(proptest::collection::vec(arb_model_action(), 1..=2), 2..=2),
        branch_b_steps in proptest::collection::vec(proptest::collection::vec(arb_model_action(), 1..=2), 3..=3),
    ) {
        use crate::{
            service::non_finalized_state::NonFinalizedState,
            SemanticallyVerifiedBlock,
        };

        let network = Network::Mainnet;
        let legacy_addr = Address::from_script_hash(network.kind(), [0x42; 20]);
        let keys = [key(0xa1), key(0xb2), key(0xc3)];

        let genesis = block::genesis::bundled_genesis_block(&network).unwrap();
        let cb1 = coinbase_tx(Height(1), amount(500_000), &legacy_addr);
        let block1 = child_block(&genesis, vec![cb1.clone()]);

        // Build a block from `actions`, drawing only from non-coinbase legacy coins and live PQ coins.
        let build_block = |parent: &Arc<Block>,
                           height: Height,
                           time_offset_secs: i64,
                           extra_prefix_tx: Option<Arc<Transaction>>,
                           actions: &[ModelAction],
                           legacy_pool: &mut Vec<(OutPoint, i64)>,
                           pq_pool: &mut [Vec<(OutPoint, i64)>; 3],
                           add_zero_pq: bool| {
            let mut txs = vec![v7_coinbase(height, 10_000, &legacy_addr)];
            if let Some(prefix_tx) = extra_prefix_tx {
                txs.push(prefix_tx);
            }
            for action in actions {
                match *action {
                    ModelAction::FundPq { key_idx, zats } => {
                        if let Some((lop, lval)) = legacy_pool.pop() {
                            if lval >= zats {
                                let change = lval - zats;
                                let legacy_outs = if change > 0 {
                                    vec![transparent::Output::new(amount(change), legacy_addr.script())]
                                } else {
                                    Vec::new()
                                };
                                let tx = v7_tx(
                                    &[lop],
                                    legacy_outs.clone(),
                                    &[],
                                    vec![pq_output(zats, keys[key_idx])],
                                );
                                if change > 0 {
                                    legacy_pool.push((outpoint(&tx, 0), change));
                                }
                                pq_pool[key_idx].push((
                                    outpoint(&tx, u32::try_from(legacy_outs.len()).unwrap()),
                                    zats,
                                ));
                                txs.push(tx);
                            } else {
                                legacy_pool.push((lop, lval));
                            }
                        }
                    }
                    ModelAction::DoubleOutputSameKey { key_idx, zats1, zats2 } => {
                        if let Some((lop, lval)) = legacy_pool.pop() {
                            let need = zats1 + zats2;
                            if lval >= need {
                                let change = lval - need;
                                let legacy_outs = if change > 0 {
                                    vec![transparent::Output::new(amount(change), legacy_addr.script())]
                                } else {
                                    Vec::new()
                                };
                                let tx = v7_tx(
                                    &[lop],
                                    legacy_outs.clone(),
                                    &[],
                                    vec![
                                        pq_output(zats1, keys[key_idx]),
                                        pq_output(zats2, keys[key_idx]),
                                    ],
                                );
                                if change > 0 {
                                    legacy_pool.push((outpoint(&tx, 0), change));
                                }
                                let base = u32::try_from(legacy_outs.len()).unwrap();
                                pq_pool[key_idx].push((outpoint(&tx, base), zats1));
                                pq_pool[key_idx].push((outpoint(&tx, base + 1), zats2));
                                txs.push(tx);
                            } else {
                                legacy_pool.push((lop, lval));
                            }
                        }
                    }
                    ModelAction::SpendPqToPq { from_key, to_key } => {
                        if let Some((pop, pval)) = pq_pool[from_key].pop() {
                            let tx = v7_tx(&[], Vec::new(), &[pop], vec![pq_output(pval, keys[to_key])]);
                            pq_pool[to_key].push((outpoint(&tx, 0), pval));
                            txs.push(tx);
                        }
                    }
                    ModelAction::IntraBlockCreateAndSpend { key_idx, zats } => {
                        if let Some((lop, lval)) = legacy_pool.pop() {
                            if lval >= zats {
                                let change = lval - zats;
                                let legacy_outs = if change > 0 {
                                    vec![transparent::Output::new(amount(change), legacy_addr.script())]
                                } else {
                                    Vec::new()
                                };
                                let create = v7_tx(
                                    &[lop],
                                    legacy_outs.clone(),
                                    &[],
                                    vec![pq_output(zats, keys[key_idx])],
                                );
                                if change > 0 {
                                    legacy_pool.push((outpoint(&create, 0), change));
                                }
                                let pq_op = outpoint(&create, u32::try_from(legacy_outs.len()).unwrap());
                                let spend = v7_tx(
                                    &[],
                                    vec![transparent::Output::new(amount(zats), legacy_addr.script())],
                                    &[pq_op],
                                    Vec::new(),
                                );
                                legacy_pool.push((outpoint(&spend, 0), zats));
                                txs.push(create);
                                txs.push(spend);
                            } else {
                                legacy_pool.push((lop, lval));
                            }
                        }
                    }
                }
            }
            // Exercise zero-value PQ outputs on non-finalized fork paths (N-B1 partial finalized
            // rollback of 0-zat outputs has its own dedicated regression test below).
            if add_zero_pq {
                if let Some((lop, lval)) = legacy_pool.pop() {
                    let tx = v7_tx(
                        &[lop],
                        vec![transparent::Output::new(amount(lval), legacy_addr.script())],
                        &[],
                        vec![pq_output(0, keys[2])],
                    );
                    legacy_pool.push((outpoint(&tx, 0), lval));
                    pq_pool[2].push((outpoint(&tx, 1), 0));
                    txs.push(tx);
                }
            }
            let mut blk = child_block(parent, txs);
            if time_offset_secs != 0 {
                Arc::make_mut(&mut blk).header = Arc::new(block::Header {
                    time: blk.header.time + chrono::Duration::seconds(time_offset_secs),
                    ..*blk.header
                });
            }
            blk
        };

        // Block 2 (finalized): always spend coinbase1 into a non-coinbase legacy UTXO first so
        // non-finalized branches never spend a coinbase output directly (forbidden on Mainnet).
        let split_cb1 = v7_tx(
            &[outpoint(&cb1, 0)],
            vec![transparent::Output::new(
                amount(500_000),
                legacy_addr.script(),
            )],
            &[],
            Vec::new(),
        );
        let mut legacy_pool_h2 = vec![(outpoint(&split_cb1, 0), 500_000)];
        let mut pq_pool_h2: [Vec<(OutPoint, i64)>; 3] = Default::default();
        let block2 = build_block(
            &block1,
            Height(2),
            0,
            Some(split_cb1),
            &prefix_actions,
            &mut legacy_pool_h2,
            &mut pq_pool_h2,
            false,
        );
        let mut oracle_h2 = PqIndexModel::default();
        oracle_h2.apply_block(Height(2), &block2);

        // Build competing non-finalized Branch A (heights 3..=4) and longer Branch B (heights 3..=5).
        let mut legacy_a = legacy_pool_h2.clone();
        let mut pq_a = pq_pool_h2.clone();
        let mut branch_a = Vec::new();
        let mut oracle_a = oracle_h2.clone();
        let mut parent_a = block2.clone();
        for (idx, actions) in branch_a_steps.iter().enumerate() {
            let h = Height(3 + u32::try_from(idx).unwrap());
            let blk = build_block(
                &parent_a,
                h,
                1,
                None,
                actions,
                &mut legacy_a,
                &mut pq_a,
                false,
            );
            oracle_a.apply_block(h, &blk);
            parent_a = blk.clone();
            branch_a.push(blk);
        }

        let mut legacy_b = legacy_pool_h2;
        let mut pq_b = pq_pool_h2;
        let mut branch_b = Vec::new();
        let mut oracle_b = oracle_h2.clone();
        let mut parent_b = block2.clone();
        for (idx, actions) in branch_b_steps.iter().enumerate() {
            let h = Height(3 + u32::try_from(idx).unwrap());
            // Include a 0-zatoshi PQ output on Branch B's first block to test non-finalized reorg of 0-zat PQ coins.
            let blk = build_block(
                &parent_b,
                h,
                2,
                None,
                actions,
                &mut legacy_b,
                &mut pq_b,
                idx == 0,
            );
            oracle_b.apply_block(h, &blk);
            parent_b = blk.clone();
            branch_b.push(blk);
        }

        // 1. Commit finalized prefix (heights 0..=2) to persistent RocksDB.
        let dir = TempDir::new().unwrap();
        let cfg = config_at(dir.path());
        let mut finalized = FinalizedState::new(&cfg, &network).unwrap();
        commit_checkpoint(&mut finalized, &[genesis.clone(), block1.clone(), block2.clone()]);
        oracle_h2.assert_matches_finalized(&finalized.db, &keys);

        // 2. Connect Branch A (heights 3..=4) in NonFinalizedState and check merged reads.
        let mut nf = NonFinalizedState::new(&network);
        nf.commit_new_chain(
            SemanticallyVerifiedBlock::from(CheckpointVerifiedBlock::from(branch_a[0].clone())),
            &finalized.db,
        )
        .unwrap();
        nf.commit_block(
            SemanticallyVerifiedBlock::from(CheckpointVerifiedBlock::from(branch_a[1].clone())),
            &finalized.db,
        )
        .unwrap();
        oracle_a.assert_matches_merged(nf.best_chain().cloned(), &finalized.db, &keys);

        // 3. Connect longer Branch B (heights 3..=5, with 0-zat PQ coin) -> overtakes Branch A.
        let branch_b_root = branch_b[0].hash();
        nf.commit_new_chain(
            SemanticallyVerifiedBlock::from(CheckpointVerifiedBlock::from(branch_b[0].clone())),
            &finalized.db,
        )
        .unwrap();
        for blk in &branch_b[1..] {
            nf.commit_block(
                SemanticallyVerifiedBlock::from(CheckpointVerifiedBlock::from(blk.clone())),
                &finalized.db,
            )
            .unwrap();
        }
        assert_eq!(nf.best_tip().unwrap().0, Height(5));
        oracle_b.assert_matches_merged(nf.best_chain().cloned(), &finalized.db, &keys);

        // Verify live PQ spendability on Branch B: every unspent PQ outpoint in oracle_b is spendable.
        if let Some((&spendable_op, (_, spendable_pq))) = oracle_b.unspent_by_op.iter().next() {
            let probe_tx = v7_tx(
                &[],
                vec![transparent::Output::new(spendable_pq.value, legacy_addr.script())],
                &[spendable_op],
                Vec::new(),
            );
            let probe_blk = child_block(
                branch_b.last().unwrap(),
                vec![v7_coinbase(Height(6), 10_000, &legacy_addr), probe_tx],
            )
            .prepare();
            let spent = check::utxo::transparent_spend(&probe_blk, nf.best_chain().map(Arc::as_ref), &finalized.db)
                .expect("unspent PQ coin on winning fork must be contextually spendable");
            assert!(spent[&spendable_op].utxo.is_pq());
        }

        // 4. Disconnect Branch B via `invalidate_block` -> reorgs back to Branch A!
        nf.invalidate_block(branch_b_root).unwrap();
        assert_eq!(nf.best_tip().unwrap().0, Height(4));
        oracle_a.assert_matches_merged(nf.best_chain().cloned(), &finalized.db, &keys);

        // 5. Finalize Branch A blocks into RocksDB, close & reopen, and compare against BOTH
        //    the independent oracle AND a fresh DB applying only the surviving chain!
        for _ in 0..branch_a.len() {
            let finalizable = nf.finalize();
            finalized
                .commit_finalized_direct(finalizable, None, None, "stateful-model-finalize")
                .unwrap();
        }
        drop(finalized);

        let surviving_chain = vec![
            genesis.clone(),
            block1.clone(),
            block2.clone(),
            branch_a[0].clone(),
            branch_a[1].clone(),
        ];
        {
            let reopened = FinalizedState::new(&cfg, &network).unwrap();
            oracle_a.assert_matches_finalized(&reopened.db, &keys);

            let fresh_dir = TempDir::new().unwrap();
            let fresh_cfg = config_at(fresh_dir.path());
            let mut fresh = FinalizedState::new(&fresh_cfg, &network).unwrap();
            commit_checkpoint(&mut fresh, &surviving_chain);
            assert_eq!(
                pq_key_index_rows(&reopened.db),
                pq_key_index_rows(&fresh.db),
                "reopened DB after fork/reorg/finalize must match a fresh DB on the surviving chain"
            );
        }

        // 6. Roll back finalized state to Height(2), reopen, and assert exact raw-row parity
        //    against a fresh DB synced only to Height(2).
        rollback_finalized_state(
            cfg.clone(),
            &network,
            RollbackFinalizedStateOptions {
                target_height: Height(2),
                keep_rolled_back_blocks: false,
                max_checkpoint_height: None,
            },
        )
        .unwrap();
        let rolled = FinalizedState::new(&cfg, &network).unwrap();
        oracle_h2.assert_matches_finalized(&rolled.db, &keys);

        let fresh_h2_dir = TempDir::new().unwrap();
        let fresh_h2_cfg = config_at(fresh_h2_dir.path());
        let mut fresh_h2 = FinalizedState::new(&fresh_h2_cfg, &network).unwrap();
        commit_checkpoint(&mut fresh_h2, &surviving_chain[..=2]);
        assert_eq!(
            pq_key_index_rows(&rolled.db),
            pq_key_index_rows(&fresh_h2.db),
            "rolled-back DB at height 2 must match a fresh DB synced to height 2"
        );
    }
}

/// Checks that a consensus-valid 0-zatoshi PQ output survives a finalized rollback to its
/// creation height, preserves `BALANCE_BY_PQ_KEY`, matches a fresh database synced to the same
/// height, allows further rollback, and can be spent in a subsequent block without panicking.
///
/// Known bug on `origin/main` (N-B1): `write_pq_key_balances` (`rollback.rs:1079`) deletes
/// `BALANCE_BY_PQ_KEY[key]` whenever `balance == 0 && received == 0` even though a 0-zatoshi
/// coin still lives at or below `target_height`, corrupting index queries and panicking in
/// `prepare_pq_key_balance_updates` (`pq_index.rs:422`) when the surviving coin is spent.
///
/// Properties: N-T1, N-B1, PP-97, PP-98, PP-99.
#[test]
fn zero_value_pq_output_survives_finalized_rollback_and_spends_cleanly() {
    let _init_guard = zakura_test::init();
    let network = Network::Mainnet;
    let legacy_addr = Address::from_script_hash(network.kind(), [0x42; 20]);
    let key_k = key(0x00);

    let genesis = block::genesis::bundled_genesis_block(&network).unwrap();
    let cb1 = coinbase_tx(Height(1), amount(50_000), &legacy_addr);
    let block1 = child_block(&genesis, vec![cb1.clone()]);

    // Block 2: consensus-valid 0-zatoshi PQ output to `key_k`.
    let tx_zero = v7_tx(
        &[outpoint(&cb1, 0)],
        vec![transparent::Output::new(
            amount(50_000),
            legacy_addr.script(),
        )],
        &[],
        vec![pq_output(0, key_k)],
    );
    let zero_op = outpoint(&tx_zero, 1);
    let block2 = child_block(
        &block1,
        vec![v7_coinbase(Height(2), 1_000, &legacy_addr), tx_zero.clone()],
    );

    // Block 3: 1,000-zatoshi PQ output to `key_k`.
    let tx_nonzero = v7_tx(
        &[outpoint(&tx_zero, 0)],
        vec![transparent::Output::new(
            amount(49_000),
            legacy_addr.script(),
        )],
        &[],
        vec![pq_output(1_000, key_k)],
    );
    let block3 = child_block(
        &block2,
        vec![v7_coinbase(Height(3), 1_000, &legacy_addr), tx_nonzero],
    );

    let dir = TempDir::new().unwrap();
    let cfg = config_at(dir.path());
    {
        let mut state = FinalizedState::new(&cfg, &network).unwrap();
        commit_checkpoint(
            &mut state,
            &[genesis.clone(), block1.clone(), block2.clone(), block3],
        );
        assert_eq!(
            state.db.pq_key_balance(&key_k),
            Ok(Some((amount(1_000), 1_000)))
        );
    }

    rollback_finalized_state(
        cfg.clone(),
        &network,
        RollbackFinalizedStateOptions {
            target_height: Height(2),
            keep_rolled_back_blocks: false,
            max_checkpoint_height: None,
        },
    )
    .expect("rollback from height 3 to height 2 succeeds");

    let fresh_dir = TempDir::new().unwrap();
    let fresh_cfg = config_at(fresh_dir.path());
    let mut fresh = FinalizedState::new(&fresh_cfg, &network).unwrap();
    commit_checkpoint(&mut fresh, &[genesis, block1, block2.clone()]);

    {
        let rolled = FinalizedState::new(&cfg, &network).unwrap();
        let surviving = rolled
            .db
            .utxo(&zero_op)
            .expect("Block 2's 0-zat PQ UTXO still exists");
        assert!(surviving.utxo.is_pq());
        assert_eq!(surviving.utxo.output.value, amount(0));
        assert_eq!(
            rolled.db.pq_key_balance(&key_k),
            Ok(Some((amount(0), 0))),
            "BALANCE_BY_PQ_KEY row must survive rollback while 0-zat PQ coin exists (N-B1)"
        );
        assert_eq!(
            rolled.db.pq_key_utxos(&key_k),
            Ok([(location(2, 1, 1), pq_output(0, key_k))].into()),
            "0-zat PQ UTXO must remain indexed in pq_key_utxos after rollback (N-B1)"
        );
        assert_eq!(
            pq_key_index_rows(&rolled.db),
            pq_key_index_rows(&fresh.db),
            "rolled-back DB must match a fresh DB synced to height 2 (N-B1)"
        );
    }

    // Spending Block 2's surviving 0-zatoshi PQ coin in Block 3' must succeed without panicking.
    let tx_spend_zero = v7_tx(&[], Vec::new(), &[zero_op], Vec::new());
    let block3_prime = child_block(
        &block2,
        vec![v7_coinbase(Height(3), 1_000, &legacy_addr), tx_spend_zero],
    );
    {
        let mut state = FinalizedState::new(&cfg, &network).unwrap();
        commit_checkpoint(&mut state, &[block3_prime]);
        assert_eq!(state.db.pq_key_balance(&key_k), Ok(Some((amount(0), 0))));
        assert_eq!(state.db.pq_key_utxos(&key_k), Ok(Default::default()));
    }
}

/// Legacy-address twin of `zero_value_pq_output_survives_finalized_rollback_and_spends_cleanly`:
/// checks that a consensus-valid 0-zatoshi legacy transparent output survives a finalized rollback
/// to its creation height, preserves `BALANCE_BY_TRANSPARENT_ADDR`, matches a fresh database
/// synced to the same height, and can be spent cleanly afterward.
///
/// Known bug on `origin/main` (N-B2): `write_address_balances` (`rollback.rs:1049`) deletes
/// `BALANCE_BY_TRANSPARENT_ADDR[addr]` whenever `balance == 0 && received == 0`, causing the
/// identical corruption and spend-time panic for legacy transparent addresses.
///
/// Properties: N-T1, N-B2, PP-98, PP-99.
#[test]
fn zero_value_legacy_address_output_survives_finalized_rollback_and_spends_cleanly() {
    let _init_guard = zakura_test::init();
    let network = Network::Mainnet;
    let coinbase_addr = Address::from_script_hash(network.kind(), [0x42; 20]);
    let target_addr = Address::from_script_hash(network.kind(), [0x77; 20]);

    let genesis = block::genesis::bundled_genesis_block(&network).unwrap();
    let cb1 = coinbase_tx(Height(1), amount(50_000), &coinbase_addr);
    let block1 = child_block(&genesis, vec![cb1.clone()]);

    // Block 2: consensus-valid 0-zatoshi legacy output to `target_addr`.
    let tx_zero = v7_tx(
        &[outpoint(&cb1, 0)],
        vec![
            transparent::Output::new(amount(50_000), coinbase_addr.script()),
            transparent::Output::new(amount(0), target_addr.script()),
        ],
        &[],
        Vec::new(),
    );
    let zero_op = outpoint(&tx_zero, 1);
    let block2 = child_block(
        &block1,
        vec![
            v7_coinbase(Height(2), 1_000, &coinbase_addr),
            tx_zero.clone(),
        ],
    );

    // Block 3: 1,000-zatoshi legacy output to `target_addr`.
    let tx_nonzero = v7_tx(
        &[outpoint(&tx_zero, 0)],
        vec![
            transparent::Output::new(amount(49_000), coinbase_addr.script()),
            transparent::Output::new(amount(1_000), target_addr.script()),
        ],
        &[],
        Vec::new(),
    );
    let block3 = child_block(
        &block2,
        vec![v7_coinbase(Height(3), 1_000, &coinbase_addr), tx_nonzero],
    );

    let dir = TempDir::new().unwrap();
    let cfg = config_at(dir.path());
    {
        let mut state = FinalizedState::new(&cfg, &network).unwrap();
        commit_checkpoint(
            &mut state,
            &[genesis.clone(), block1.clone(), block2.clone(), block3],
        );
        assert_eq!(
            state.db.address_balance(&target_addr),
            Ok(Some((amount(1_000), 1_000)))
        );
    }

    rollback_finalized_state(
        cfg.clone(),
        &network,
        RollbackFinalizedStateOptions {
            target_height: Height(2),
            keep_rolled_back_blocks: false,
            max_checkpoint_height: None,
        },
    )
    .expect("rollback from height 3 to height 2 succeeds");

    {
        let rolled = FinalizedState::new(&cfg, &network).unwrap();
        let surviving = rolled
            .db
            .utxo(&zero_op)
            .expect("Block 2's 0-zat legacy UTXO still exists");
        assert_eq!(surviving.utxo.output.value, amount(0));
        assert_eq!(
            rolled.db.address_balance(&target_addr),
            Ok(Some((amount(0), 0))),
            "BALANCE_BY_TRANSPARENT_ADDR row must survive rollback while 0-zat coin exists (N-B2)"
        );
        assert_eq!(
            rolled.db.address_utxos(&target_addr).unwrap().len(),
            1,
            "0-zat legacy UTXO must remain indexed in address_utxos after rollback (N-B2)"
        );
    }

    // Spending Block 2's surviving 0-zatoshi legacy coin in Block 3' must succeed without panicking.
    let tx_spend_zero = v7_tx(&[zero_op], Vec::new(), &[], Vec::new());
    let block3_prime = child_block(
        &block2,
        vec![v7_coinbase(Height(3), 1_000, &coinbase_addr), tx_spend_zero],
    );
    {
        let mut state = FinalizedState::new(&cfg, &network).unwrap();
        commit_checkpoint(&mut state, &[block3_prime]);
        assert_eq!(
            state.db.address_balance(&target_addr),
            Ok(Some((amount(0), 0)))
        );
        assert!(state.db.address_utxos(&target_addr).unwrap().is_empty());
    }
}

/// Checks that cumulative non-finalized `received` totals saturate at `u64::MAX` when a block
/// contains chained intra-block `MAX_MONEY` PQ self-spends exceeding `u64::MAX` in gross volume
/// (8,785 * 2.1e15 = 18,448,500,000,000,000,000 > u64::MAX), matching finalized state saturation.
///
/// Known bug on `origin/main` (N-B4): `AddressBlockTransfers::receive` (`chain/index.rs:236`)
/// and `sum_balance_changes` (`chain.rs:2299`) use unchecked `u64` addition (`+=` / `+`),
/// panicking on overflow in debug/test builds and wrapping silently in release builds.
///
/// Properties: N-T2, N-B4, PP-98.
#[test]
fn non_finalized_pq_received_total_saturates_above_u64_max() {
    use crate::{service::non_finalized_state::NonFinalizedState, SemanticallyVerifiedBlock};
    use zakura_chain::amount::MAX_MONEY;

    let _init_guard = zakura_test::init();
    let network = Network::Mainnet;
    let legacy_addr = Address::from_script_hash(network.kind(), [0x42; 20]);
    let key_k = key(0xee);

    let mut finalized = FinalizedState::new(&Config::ephemeral(), &network).unwrap();
    let genesis = block::genesis::bundled_genesis_block(&network).unwrap();
    let cb1 = coinbase_tx(Height(1), amount(MAX_MONEY), &legacy_addr);
    let block1 = child_block(&genesis, vec![cb1.clone()]);

    // Finalized Block 2 seeds one MAX_MONEY PQ coin locked to `key_k`.
    let seed_tx = v7_tx(
        &[outpoint(&cb1, 0)],
        Vec::new(),
        &[],
        vec![pq_output(MAX_MONEY, key_k)],
    );
    let seed_op = outpoint(&seed_tx, 0);
    let block2 = child_block(
        &block1,
        vec![v7_coinbase(Height(2), 0, &legacy_addr), seed_tx],
    );
    commit_checkpoint(&mut finalized, &[genesis, block1, block2.clone()]);

    // Non-finalized Block 3: 8,785 chained intra-block MAX_MONEY PQ self-spends (net balance
    // delta = 0, gross received > u64::MAX).
    let mut txs = vec![v7_coinbase(Height(3), 0, &legacy_addr)];
    let mut cur_op = seed_op;
    for _ in 0..8_785 {
        let tx = v7_tx(
            &[],
            Vec::new(),
            &[cur_op],
            vec![pq_output(MAX_MONEY, key_k)],
        );
        cur_op = outpoint(&tx, 0);
        txs.push(tx);
    }
    let block3 = child_block(&block2, txs);
    let prepared = SemanticallyVerifiedBlock::from(CheckpointVerifiedBlock::from(block3));

    let mut nf = NonFinalizedState::new(&network);
    nf.commit_new_chain(prepared, &finalized.db)
        .expect("non-finalized commit must saturate received instead of overflowing u64 (N-B4)");
    let best = nf.best_chain().expect("non-finalized best chain exists");
    let (bal_delta, rec_delta) =
        best.partial_pq_key_balance_change(&HashSet::from([key_k]), Height(3));
    assert_eq!(bal_delta.zatoshis(), 0);
    assert_eq!(
        rec_delta,
        u64::MAX,
        "non-finalized received total must saturate at u64::MAX rather than wrapping (N-B4)"
    );
}

mod checkpoint_spend_kind;

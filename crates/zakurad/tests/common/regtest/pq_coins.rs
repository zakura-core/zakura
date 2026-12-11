//! Post-quantum (PQ) coins on a running Regtest node: across finalization, a restart, and a
//! reorg.
//!
//! The state tests cover these paths against the database directly. These tests drive them
//! through a real node, so they also cover what the address index RPCs, the mempool and the
//! block template do with PQ coins along the way.

use std::time::Duration;

use eyre::{eyre, Result};
use serde_json::{json, Value};
use tempfile::TempDir;

use zakura_chain::{
    block::{Block, Height},
    parameters::{Network, NetworkKind},
    transaction::{HashType, Transaction},
    transparent::{
        self, Address, Input, OutPoint, Output, PqAddress, PqInput, PqLock, PqOutput, PqParameters,
        Script,
    },
};
use zakura_node_services::rpc_client::RpcRequestClient;
use zakura_rpc::server::OPENED_RPC_ENDPOINT_MSG;
use zakura_state::constants::MAX_BLOCK_REORG_HEIGHT;
use zakura_test::{args, command::TestChild};
use zakurad::config::ZakuradConfig;
use zcash_transparent::pq::{output, single_key, ParameterSet};

use crate::common::{
    config::{os_assigned_rpc_port_config, read_listen_addr_from_logs, testdir},
    launch::{ZakuradTestDirExt, EXTENDED_LAUNCH_DELAY},
};

use super::{
    assert_pq_rpc_bytes, op_true_coinbase_output, pq_push, pq_regtest_network, pq_v7,
    wait_for_reorg_window_finalized, MiningRpcMethods, PqTestKey, OP_TRUE_SCRIPT_HASH,
};

/// The fee every transaction here pays, above the ZIP 317 fee of a single-key PQ spend.
const FEE: i64 = 100_000;

/// How long the node gets to move its best tip after a block is invalidated.
const TIP_CHANGE_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a transaction gets to reach the node's mempool after a reorg.
const MEMPOOL_TIMEOUT: Duration = Duration::from_secs(30);

/// The height NU8 activates at, a few blocks after the first coinbase output matures.
fn nu8_height() -> Height {
    Height(transparent::MIN_TRANSPARENT_COINBASE_MATURITY + 4)
}

/// A single-key PQ address that the tests pay and spend from.
struct PqWallet {
    key: PqTestKey,
    /// The script the address commits to, which every spend reveals.
    body: Vec<u8>,
    lock: PqLock,
    address: String,
}

impl PqWallet {
    fn new(seed: u8) -> Result<Self> {
        let key = PqTestKey::new(seed);
        let body = single_key::body(ParameterSet::Bonsai, &key.public_key())?;
        let lock = PqLock {
            parameters: PqParameters::Bonsai,
            commitment: *output::PqOutput::committing_to(ParameterSet::Bonsai, &body)?.commitment(),
        };

        Ok(Self {
            key,
            body: body.0,
            lock,
            address: PqAddress::new(NetworkKind::Regtest, lock).to_string(),
        })
    }

    /// Returns a coin of `value` zatoshis paid to this address.
    fn coin(&self, value: i64) -> Result<PqOutput> {
        Ok(PqOutput {
            value: value.try_into()?,
            lock: self.lock,
        })
    }

    /// Returns a signed transaction that spends this address's coin of `value` zatoshis at
    /// `outpoint` to `miner`, less the fee.
    fn spend(&self, outpoint: OutPoint, value: i64, miner: &Address) -> Result<Transaction> {
        let mut spend = pq_v7(
            Vec::new(),
            vec![Output::new((value - FEE).try_into()?, miner.script())],
            vec![PqInput {
                outpoint,
                sequence: u32::MAX,
                unlock_script: Script::new(&[]),
            }],
            Vec::new(),
            FEE,
        )?;
        let digest = spend
            .v7_pq_input_sighash(&[], &[self.coin(value)?], HashType::ALL, 0)
            .ok_or_else(|| eyre!("the PQ input has a signature digest"))?;
        let mut unlock = pq_push(&self.key.sign(&digest.0, output::SIGNING_CONTEXT));
        unlock.extend(pq_push(&self.body));
        if let Transaction::V7 { v7_fields, .. } = &mut spend {
            v7_fields.pq_inputs[0].unlock_script = Script::new(&unlock);
        }

        Ok(spend)
    }
}

/// A started node, its RPC client, and the threads that keep its log pipes drained.
struct RunningNode {
    child: TestChild<TempDir>,
    client: RpcRequestClient,
    log_readers: Vec<std::thread::JoinHandle<()>>,
}

impl RunningNode {
    /// Starts `zakurad` in `dir`, which already holds its config, and waits for its RPC
    /// server and mempool.
    // The node's log is printed, so a failure here can be read from the test output.
    #[allow(clippy::print_stdout)]
    fn start(dir: TempDir) -> Result<Self> {
        let mut child = dir
            .spawn_child(args!["start"])?
            .with_timeout(EXTENDED_LAUNCH_DELAY);
        let rpc = read_listen_addr_from_logs(&mut child, OPENED_RPC_ENDPOINT_MSG)?;
        child.expect_stdout_line_matches("activating mempool")?;

        // Keep child pipes drained while RPC work runs; a full log pipe can stall a node.
        let log_readers = [child.stdout.take(), child.stderr.take()]
            .into_iter()
            .flatten()
            .map(|output| {
                std::thread::spawn(move || {
                    for line in output {
                        println!("node: {}", line.expect("read node log"));
                    }
                })
            })
            .collect();

        Ok(Self {
            child,
            client: RpcRequestClient::new(rpc),
            log_readers,
        })
    }

    /// Kills the node and returns its directory, which holds the state it wrote.
    fn stop(mut self) -> Result<TempDir> {
        self.child.kill(false)?;
        let mut output = self.child.wait_with_output()?.assert_failure()?;
        output.assert_was_killed()?;
        for reader in self.log_readers {
            reader.join().expect("node log reader finished");
        }

        output
            .dir
            .take()
            .ok_or_else(|| eyre!("the stopped node keeps its test directory"))
    }
}

/// Returns the config of a Regtest node that mines to `miner`, verifies every block in full,
/// and has no peers.
fn pq_node_config(net: &Network, miner: &Address) -> Result<ZakuradConfig> {
    let mut config = os_assigned_rpc_port_config(false, net)?;
    config.mempool.debug_enable_at_height = Some(0);
    config.mining.miner_address = Some(miner.to_string().parse()?);
    config.consensus.checkpoint_sync = false;
    config.network.initial_testnet_peers.clear();
    config.network.cache_dir = false.into();

    Ok(config)
}

/// Mines until the next block is the first that can hold PQ outputs, then pays `values` to
/// `wallet` in one transaction from the first block's coinbase output, and mines it.
///
/// Returns the funding transaction and its block. PQ coin `j` of the funding transaction is
/// at [`pq_outpoint`]`(&funding, j)`.
async fn fund_pq_coins(
    client: &RpcRequestClient,
    net: &Network,
    miner: &Address,
    wallet: &PqWallet,
    values: &[i64],
) -> Result<(Transaction, Block)> {
    // NU8 activates after the first coinbase output matures, so that output is spendable in
    // the first block that can hold PQ outputs.
    let first = client.mine_proposed_block(net).await?;
    while client.mine_proposed_block(net).await?.coinbase_height()
        < Some(Height(nu8_height().0 - 1))
    {}

    let (outpoint, value) = op_true_coinbase_output(&first, miner)?;
    let change = i64::from(value) - values.iter().sum::<i64>() - FEE;
    let funding = pq_v7(
        vec![Input::PrevOut {
            outpoint,
            unlock_script: Script::new(&[0x01, 0x51]),
            sequence: u32::MAX,
        }],
        vec![Output::new(change.try_into()?, miner.script())],
        Vec::new(),
        values
            .iter()
            .map(|value| wallet.coin(*value))
            .collect::<Result<_>>()?,
        FEE,
    )?;
    client.send_raw_transaction(&funding).await?;
    let block = client.mine_proposed_block(net).await?;
    assert!(
        position_in(&block, &funding).is_some(),
        "the mined block includes the funding transaction"
    );

    Ok((funding, block))
}

/// Returns the outpoint of PQ output `index` of `transaction`. PQ outputs are numbered after
/// the transaction's legacy outputs.
fn pq_outpoint(transaction: &Transaction, index: usize) -> Result<OutPoint> {
    Ok(OutPoint {
        hash: transaction.hash(),
        index: u32::try_from(transaction.outputs().len() + index)?,
    })
}

/// Returns the position of `transaction` in `block`, if the block includes it.
fn position_in(block: &Block, transaction: &Transaction) -> Option<usize> {
    block
        .transactions
        .iter()
        .position(|mined| mined.hash() == transaction.hash())
}

/// Returns the height of a mined block.
fn height_of(block: &Block) -> Result<Height> {
    block
        .coinbase_height()
        .ok_or_else(|| eyre!("mined blocks have a coinbase height"))
}

/// What the address index RPCs answer for one address.
#[derive(Debug, PartialEq)]
struct AddressIndex {
    /// The `getaddressutxos` result.
    utxos: Value,
    /// The `getaddressbalance` result.
    balance: Value,
    /// The `getaddresstxids` result.
    txids: Value,
}

impl AddressIndex {
    /// Asks the node's address index RPCs about `address`.
    async fn read(client: &RpcRequestClient, address: &str) -> Result<Self> {
        let params = json!([{ "addresses": [address] }]).to_string();
        let call = |method: &'static str| {
            let params = params.clone();
            async move {
                client
                    .json_result_from_call::<Value>(method, params)
                    .await
                    .map_err(|error| eyre!(error))
            }
        };

        Ok(Self {
            utxos: call("getaddressutxos").await?,
            balance: call("getaddressbalance").await?,
            txids: call("getaddresstxids").await?,
        })
    }

    /// The answers for an address that holds `unspent`, has received `received` zatoshis in
    /// total, and appears in `transactions`, in chain order.
    fn expected(unspent: &[Value], received: i64, transactions: &[&Transaction]) -> Self {
        let balance: i64 = unspent
            .iter()
            .map(|coin| coin["satoshis"].as_i64().expect("coins state their value"))
            .sum();

        Self {
            utxos: json!(unspent),
            balance: json!({ "balance": balance, "received": received }),
            txids: transactions
                .iter()
                .map(|transaction| transaction.hash().to_string())
                .collect(),
        }
    }
}

/// Returns the `getaddressutxos` entry of a PQ coin of `value` zatoshis at `outpoint`, mined
/// at `height` and paid to `wallet`.
fn utxo_entry(wallet: &PqWallet, outpoint: OutPoint, value: i64, height: Height) -> Value {
    json!({
        "address": wallet.address,
        "txid": outpoint.hash.to_string(),
        "outputIndex": outpoint.index,
        "script": "",
        "satoshis": value,
        "height": height.0,
    })
}

/// Waits until the node's best tip is at `height`.
async fn wait_for_tip(client: &RpcRequestClient, height: Height) -> Result<()> {
    let deadline = tokio::time::Instant::now() + TIP_CHANGE_TIMEOUT;
    loop {
        let tip = client.blockchain_info().await?.blocks();
        if tip == height {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(eyre!(
                "the node's best tip stayed at {tip:?} for {TIP_CHANGE_TIMEOUT:?}, expected \
                 {height:?}"
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Invalidates `block` and waits for the best tip to move back to its parent.
async fn invalidate(client: &RpcRequestClient, block: &Block) -> Result<()> {
    let _: () = client
        .json_result_from_call(
            "invalidateblock",
            json!([block.hash().to_string()]).to_string(),
        )
        .await
        .map_err(|error| eyre!(error))?;
    let parent = (height_of(block)? - 1).ok_or_else(|| eyre!("the block has a parent"))?;

    wait_for_tip(client, parent).await
}

/// Returns `true` if `transaction` is in the node's mempool.
async fn in_mempool(client: &RpcRequestClient, transaction: &Transaction) -> Result<bool> {
    let mempool: Vec<String> = client
        .json_result_from_call("getrawmempool", "[]")
        .await
        .map_err(|error| eyre!(error))?;

    Ok(mempool.contains(&transaction.hash().to_string()))
}

/// Waits until `transaction` is in the node's mempool, sending it whenever it is not.
///
/// After a reorg the node queues transactions for its mempool again, and until that finishes
/// it refuses another copy of a queued transaction. The test needs the transaction in the
/// mempool, however it got there, so a refusal is only an error if the transaction never
/// arrives.
async fn ensure_in_mempool(client: &RpcRequestClient, transaction: &Transaction) -> Result<()> {
    let deadline = tokio::time::Instant::now() + MEMPOOL_TIMEOUT;
    let mut last_refusal = None;
    loop {
        if in_mempool(client, transaction).await? {
            return Ok(());
        }
        if let Err(refusal) = client.send_raw_transaction(transaction).await {
            last_refusal = Some(refusal);
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(eyre!(
                "transaction {} did not reach the mempool in {MEMPOOL_TIMEOUT:?}, last \
                 refusal: {last_refusal:?}",
                transaction.hash()
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// PQ coins answer the same through the address index RPCs before they are finalized, after
/// they are finalized, and after the node restarts. A coin that was finalized before the
/// restart is then spent.
///
/// One transaction pays two coins to one PQ address, and the first is spent. Both blocks are
/// mined out of the reorg window, so the node writes the receive, the spend and the remaining
/// coin to its finalized state. The node is killed and started again on the same state. The
/// remaining coin, which the restarted node only has on disk, is spent through the mempool
/// and mined.
pub(crate) async fn pq_coins_survive_finalization_and_restart_test() -> Result<()> {
    let _guard = zakura_test::init();
    let net = pq_regtest_network(nu8_height());
    let miner = Address::from_script_hash(NetworkKind::Regtest, OP_TRUE_SCRIPT_HASH);
    let wallet = PqWallet::new(1)?;
    let (spent_value, kept_value) = (10_000_000, 20_000_000);
    let received = spent_value + kept_value;

    let mut config = pq_node_config(&net, &miner)?;
    config.state.ephemeral = false;
    // Write every non-finalized block to disk as it is committed, so the restart restores
    // them all.
    config.state.debug_skip_non_finalized_state_backup_task = true;
    let node = RunningNode::start(testdir()?.with_config(&mut config)?)?;
    let client = &node.client;

    let (funding, funding_block) =
        fund_pq_coins(client, &net, &miner, &wallet, &[spent_value, kept_value]).await?;
    let spend = wallet.spend(pq_outpoint(&funding, 0)?, spent_value, &miner)?;
    client.send_raw_transaction(&spend).await?;
    let spend_block = client.mine_proposed_block(&net).await?;
    assert!(
        position_in(&spend_block, &spend).is_some(),
        "the mined block includes the PQ spend"
    );

    let kept_outpoint = pq_outpoint(&funding, 1)?;
    let kept_coin = utxo_entry(
        &wallet,
        kept_outpoint,
        kept_value,
        height_of(&funding_block)?,
    );
    let one_coin_left = AddressIndex::expected(&[kept_coin], received, &[&funding, &spend]);
    assert_eq!(
        AddressIndex::read(client, &wallet.address).await?,
        one_coin_left,
        "the address index answers for PQ coins in blocks that can still be reorged"
    );

    // Mine both blocks out of the reorg window, so they are written to the finalized state.
    for _ in 0..=MAX_BLOCK_REORG_HEIGHT {
        client.mine_proposed_block(&net).await?;
    }
    let tip = client.blockchain_info().await?.blocks();
    assert!(
        tip.0 > height_of(&spend_block)?.0 + MAX_BLOCK_REORG_HEIGHT,
        "the PQ spend is below the reorg window"
    );
    wait_for_reorg_window_finalized(config.mirrored_state_config(), &net, tip).await?;
    assert_eq!(
        AddressIndex::read(client, &wallet.address).await?,
        one_coin_left,
        "the address index answers the same once the PQ coins are finalized"
    );

    // Restart the node on the state it wrote.
    let dir = node.stop()?;
    let node = RunningNode::start(dir.replace_config(&mut config)?)?;
    let client = &node.client;
    assert_eq!(
        client.blockchain_info().await?.blocks(),
        tip,
        "the restarted node keeps its finalized and backed-up blocks"
    );
    assert_eq!(
        AddressIndex::read(client, &wallet.address).await?,
        one_coin_left,
        "the address index answers the same after a restart"
    );
    for transaction in [&funding, &spend] {
        assert_pq_rpc_bytes(client, transaction).await?;
    }

    // Spend the coin the restarted node only has in its finalized state.
    let second_spend = wallet.spend(kept_outpoint, kept_value, &miner)?;
    client.send_raw_transaction(&second_spend).await?;
    let block = client.mine_proposed_block(&net).await?;
    assert!(
        position_in(&block, &second_spend).is_some(),
        "the block mined after the restart includes the spend of the finalized PQ coin"
    );
    assert_eq!(
        AddressIndex::read(client, &wallet.address).await?,
        AddressIndex::expected(&[], received, &[&funding, &spend, &second_spend]),
        "the address index records the spend of a PQ coin that was read from disk"
    );

    node.stop()?;

    Ok(())
}

/// A reorg undoes a PQ spend and then the PQ coin itself, and both are mined again.
///
/// A PQ coin is funded in one block and spent in the next. Invalidating the spending block
/// makes the coin unspent again. Invalidating the funding block removes the coin and
/// everything the address received. The funding transaction and the spend of its unmined PQ
/// coin then go through the mempool together and are mined in one block, in that order.
pub(crate) async fn pq_spend_reorg_test() -> Result<()> {
    let _guard = zakura_test::init();
    let net = pq_regtest_network(nu8_height());
    let miner = Address::from_script_hash(NetworkKind::Regtest, OP_TRUE_SCRIPT_HASH);
    let wallet = PqWallet::new(2)?;
    let value = 10_000_000;

    let mut config = pq_node_config(&net, &miner)?;
    let node = RunningNode::start(testdir()?.with_config(&mut config)?)?;
    let client = &node.client;

    let (funding, funding_block) = fund_pq_coins(client, &net, &miner, &wallet, &[value]).await?;
    let coin = pq_outpoint(&funding, 0)?;
    let spend = wallet.spend(coin, value, &miner)?;
    client.send_raw_transaction(&spend).await?;
    let spend_block = client.mine_proposed_block(&net).await?;
    assert!(
        position_in(&spend_block, &spend).is_some(),
        "the mined block includes the PQ spend"
    );
    let spent = AddressIndex::expected(&[], value, &[&funding, &spend]);
    assert_eq!(
        AddressIndex::read(client, &wallet.address).await?,
        spent,
        "the address index records the mined PQ spend"
    );

    // Undo the spend: the coin is unspent again.
    invalidate(client, &spend_block).await?;
    let funded_height = height_of(&funding_block)?;
    assert_eq!(
        AddressIndex::read(client, &wallet.address).await?,
        AddressIndex::expected(
            &[utxo_entry(&wallet, coin, value, funded_height)],
            value,
            &[&funding]
        ),
        "the PQ coin is unspent again after its spending block is invalidated"
    );

    // Undo the funding: the address never received anything.
    invalidate(client, &funding_block).await?;
    assert_eq!(
        AddressIndex::read(client, &wallet.address).await?,
        AddressIndex::expected(&[], 0, &[]),
        "the PQ coin is gone after its funding block is invalidated"
    );

    // Mine both again, in one block. The spend's PQ coin is an output of an unmined
    // transaction when the mempool admits it.
    ensure_in_mempool(client, &funding).await?;
    ensure_in_mempool(client, &spend).await?;
    let block = client.mine_proposed_block(&net).await?;
    assert_eq!(
        height_of(&block)?,
        funded_height,
        "the new block replaces the invalidated funding block"
    );
    let (funding_position, spend_position) =
        (position_in(&block, &funding), position_in(&block, &spend));
    assert!(
        funding_position.is_some() && funding_position < spend_position,
        "the new block includes the funding transaction, then the spend of its PQ coin: \
         funding at {funding_position:?}, spend at {spend_position:?}"
    );
    assert_eq!(
        AddressIndex::read(client, &wallet.address).await?,
        spent,
        "the address index records the PQ coin and its spend, mined again in one block"
    );

    node.stop()?;

    Ok(())
}

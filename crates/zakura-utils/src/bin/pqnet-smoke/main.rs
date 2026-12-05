//! Funds and spends a post-quantum (PQ) output on a live pqnet Regtest node.
//!
//! pqnet pays every coinbase to the `OP_TRUE` P2SH address, and its JSON-RPC `generate`
//! method mines blocks for anyone. This tool:
//!
//! 1. picks a mature, unspent `OP_TRUE` output, mining blocks first if none is mature,
//! 2. funds one Bonsai PQ output from it in a v7 transaction and mines that transaction,
//! 3. unless `--no-spend` is given, spends the PQ coin back to the `OP_TRUE` address with a
//!    single-key PQ input and mines that transaction,
//! 4. prints what the address index RPCs return for the PQ address, and checks it.
//!
//! The last line of output is a JSON object with every result. Any failure exits nonzero.
//!
//! Usage: `pqnet-smoke --rpc http://127.0.0.1:18232 [--seed N] [--value ZATS] [--fee ZATS] [--no-spend]`

// This is a command-line tool: printing results is its job.
#![allow(clippy::print_stdout)]

use std::{
    collections::HashSet,
    hash::{BuildHasher, Hasher},
    net::{SocketAddr, ToSocketAddrs},
};

use clap::Parser;
use eyre::{ensure, eyre, Result, WrapErr};
use serde_json::{json, Value};

use zakura_chain::{
    amount::{Amount, NegativeAllowed, NonNegative},
    block::Height,
    parameters::{NetworkKind, NetworkUpgrade},
    serialization::{ZcashDeserializeInto, ZcashSerialize},
    transaction::{
        self,
        v7::{V7Fields, ValueDeltas},
        HashType, LockTime, Transaction,
    },
    transparent::{
        Address, Input, OutPoint, Output, PqAddress, PqInput, PqLock, PqOutput, PqParameters,
        Script, MIN_TRANSPARENT_COINBASE_MATURITY,
    },
};
use zakura_node_services::rpc_client::RpcRequestClient;
use zcash_protocol::consensus::NetworkType;
use zcash_transparent::pq::{bonsai, output, single_key, ParameterSet};

/// HASH160 of the one-byte redeem script `OP_TRUE`, which pqnet's coinbase pays.
const OP_TRUE_SCRIPT_HASH: [u8; 20] = [
    0xda, 0x17, 0x45, 0xe9, 0xb5, 0x49, 0xbd, 0x0b, 0xfa, 0x1a, 0x56, 0x99, 0x71, 0xc7, 0x7e, 0xba,
    0x30, 0xcd, 0x5a, 0x4b,
];

/// The unlock script that spends an `OP_TRUE` P2SH output: a push of the redeem script.
const OP_TRUE_UNLOCK: [u8; 2] = [0x01, 0x51];

/// The signature hash type byte that follows each PQ signature: `SIGHASH_ALL`.
const SIGHASH_ALL_BYTE: u8 = 0x01;

/// Command-line arguments.
#[derive(Debug, Parser)]
#[command(about = "Fund and spend a PQ output on a live pqnet Regtest node")]
struct Args {
    /// The node's JSON-RPC endpoint, such as `http://127.0.0.1:18232`.
    #[arg(long)]
    rpc: String,

    /// The seed of the Bonsai signing key that owns the PQ output.
    #[arg(long, default_value_t = 1)]
    seed: u64,

    /// The PQ output's value, in zatoshis.
    #[arg(long, default_value_t = 10_000_000)]
    value: i64,

    /// The fee each transaction pays, in zatoshis.
    #[arg(long, default_value_t = 100_000)]
    fee: i64,

    /// Fund the PQ output but leave it unspent.
    #[arg(long)]
    no_spend: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    ensure!(args.value > 0, "--value must be positive");
    ensure!(args.fee >= 0, "--fee must not be negative");
    if !args.no_spend {
        ensure!(
            args.value > args.fee,
            "--value must exceed --fee so the spend has an output"
        );
    }

    let rpc = Rpc::new(&args.rpc)?;
    let miner = Address::from_script_hash(NetworkKind::Regtest, OP_TRUE_SCRIPT_HASH);
    let key = PqKey::from_seed(args.seed);
    let body = single_key::body(ParameterSet::Bonsai, &key.public_key())
        .map_err(|e| eyre!("building the single-key PQ script: {e:?}"))?;
    let lock = PqLock {
        parameters: PqParameters::Bonsai,
        commitment: *output::PqOutput::committing_to(ParameterSet::Bonsai, &body)
            .map_err(|e| eyre!("committing to the single-key PQ script: {e:?}"))?
            .commitment(),
    };
    let pq_address = PqAddress::new(NetworkKind::Regtest, lock).to_string();
    println!("miner address: {miner}");
    println!("pq address: {pq_address}");

    // Fund the PQ output from a mature OP_TRUE output, paying the rest back as change.
    let (outpoint, coin_value) = pick_mature_op_true_output(&rpc, &miner, args.value + args.fee)
        .await
        .wrap_err("picking a mature OP_TRUE output")?;
    println!(
        "spending OP_TRUE output {}:{} worth {coin_value} zats",
        outpoint.hash, outpoint.index
    );
    let change = coin_value - args.value - args.fee;
    let change_outputs = if change > 0 {
        vec![Output::new(amount(change)?, miner.script())]
    } else {
        Vec::new()
    };
    let funding = v7(
        vec![Input::PrevOut {
            outpoint,
            unlock_script: Script::new(&OP_TRUE_UNLOCK),
            sequence: u32::MAX,
        }],
        change_outputs,
        Vec::new(),
        vec![PqOutput {
            value: amount(args.value)?,
            lock,
        }],
        args.fee,
    )?;
    let funding_block = rpc
        .send_and_mine(&funding)
        .await
        .wrap_err("sending and mining the funding transaction")?;
    // A PQ coin's output index follows the transaction's legacy outputs.
    let pq_outpoint = OutPoint {
        hash: funding.hash(),
        index: u32::try_from(funding.outputs().len())?,
    };
    println!("funding txid: {}", funding.hash());
    println!("funding block: {funding_block}");
    println!("pq outpoint: {}:{}", pq_outpoint.hash, pq_outpoint.index);

    let mut spend_txid = None;
    let mut spend_block = None;
    if !args.no_spend {
        let spend = pq_spend(&key, &body.0, lock, pq_outpoint, &args, &miner)?;
        let block = rpc
            .send_and_mine(&spend)
            .await
            .wrap_err("sending and mining the PQ spend")?;
        println!("spend txid: {}", spend.hash());
        println!("spend block: {block}");
        spend_txid = Some(spend.hash());
        spend_block = Some(block);
    }

    let addresses = json!([{ "addresses": [pq_address] }]);
    let utxos = rpc.call("getaddressutxos", addresses.clone()).await?;
    let balance = rpc.call("getaddressbalance", addresses.clone()).await?;
    let txids = rpc.call("getaddresstxids", addresses).await?;
    println!("getaddressutxos: {utxos}");
    println!("getaddressbalance: {balance}");
    println!("getaddresstxids: {txids}");
    check_address_index(
        &utxos,
        &balance,
        &txids,
        pq_outpoint,
        args.value,
        spend_txid,
    )
    .wrap_err("checking the PQ address index")?;

    println!(
        "{}",
        json!({
            "pq_address": pq_address,
            "funded_outpoint": format!("{}:{}", outpoint.hash, outpoint.index),
            "funding_txid": funding.hash().to_string(),
            "funding_block": funding_block,
            "pq_outpoint": format!("{}:{}", pq_outpoint.hash, pq_outpoint.index),
            "pq_value": args.value,
            "spend_txid": spend_txid.map(|hash| hash.to_string()),
            "spend_block": spend_block,
            "getaddressutxos": utxos,
            "getaddressbalance": balance,
            "getaddresstxids": txids,
        })
    );
    Ok(())
}

/// Returns a mature `OP_TRUE` output worth at least `min_value` that no mempool transaction
/// spends, chosen at random. If none is mature, mines blocks until one is.
async fn pick_mature_op_true_output(
    rpc: &Rpc,
    miner: &Address,
    min_value: i64,
) -> Result<(OutPoint, i64)> {
    let maturity = MIN_TRANSPARENT_COINBASE_MATURITY;
    let addresses = json!([{ "addresses": [miner.to_string()] }]);
    // The second pass runs after mining enough blocks to mature an output.
    for _ in 0..2 {
        let tip: u32 = serde_json::from_value(rpc.call("getblockcount", json!([])).await?)?;
        let spent_in_mempool = rpc.mempool_spent_outpoints().await?;
        let utxos = rpc.call("getaddressutxos", addresses.clone()).await?;
        let mut unspent = Vec::new();
        for utxo in utxos.as_array().ok_or_else(|| eyre!("expected an array"))? {
            let outpoint = OutPoint {
                hash: field::<String>(utxo, "txid")?.parse()?,
                index: field(utxo, "outputIndex")?,
            };
            let value: i64 = field(utxo, "satoshis")?;
            let height: u32 = field(utxo, "height")?;
            if value >= min_value && !spent_in_mempool.contains(&outpoint) {
                unspent.push((outpoint, value, height));
            }
        }
        let mature: Vec<_> = unspent
            .iter()
            .filter(|(_, _, height)| height.saturating_add(maturity) <= tip)
            .collect();
        println!(
            "tip {tip}: {} unspent OP_TRUE outputs worth at least {min_value} zats, {} mature",
            unspent.len(),
            mature.len()
        );
        if !mature.is_empty() {
            let pick = random_index(mature.len());
            let (outpoint, value, _) = mature[pick];
            return Ok((*outpoint, *value));
        }
        // Mine until the lowest unspent output matures, or a new coinbase output does.
        let lowest = unspent.iter().map(|(_, _, height)| *height).min();
        let blocks = match lowest {
            Some(height) => height.saturating_add(maturity).saturating_sub(tip),
            None => maturity.saturating_add(1),
        };
        println!("mining {blocks} blocks so an OP_TRUE output matures");
        rpc.generate(blocks).await?;
    }
    Err(eyre!("no OP_TRUE output matured after mining"))
}

/// Returns a random index below `len`, from the standard library's random hasher keys.
fn random_index(len: usize) -> usize {
    let random = std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish();
    // The remainder is below `len`, which is a `usize`.
    usize::try_from(random % u64::try_from(len).expect("usize fits in u64"))
        .expect("the remainder is below a usize")
}

/// Returns a signed v7 transaction that spends the PQ coin at `outpoint`, locked to `lock`,
/// back to `miner` with a single-key PQ input.
fn pq_spend(
    key: &PqKey,
    body: &[u8],
    lock: PqLock,
    outpoint: OutPoint,
    args: &Args,
    miner: &Address,
) -> Result<Transaction> {
    let spent = PqOutput {
        value: amount(args.value)?,
        lock,
    };
    let mut spend = v7(
        Vec::new(),
        vec![Output::new(amount(args.value - args.fee)?, miner.script())],
        vec![PqInput {
            outpoint,
            sequence: u32::MAX,
            unlock_script: Script::new(&[]),
        }],
        Vec::new(),
        args.fee,
    )?;
    let digest = spend
        .v7_pq_input_sighash(&[], &[spent], HashType::ALL, 0)
        .ok_or_else(|| eyre!("the PQ input has a signature digest"))?;
    let mut signature = key.sign(
        &digest.0,
        output::signing_context(NetworkType::Regtest, ParameterSet::Bonsai),
    )?;
    signature.push(SIGHASH_ALL_BYTE);
    let mut unlock = push(&signature);
    unlock.extend(push(body));
    if let Transaction::V7 { v7_fields, .. } = &mut spend {
        v7_fields.pq_inputs[0].unlock_script = Script::new(&unlock);
    }
    Ok(spend)
}

/// Checks the address index RPC results for the PQ address against this run's
/// transactions. Earlier runs with the same seed may have left other coins at the address.
fn check_address_index(
    utxos: &Value,
    balance: &Value,
    txids: &Value,
    pq_outpoint: OutPoint,
    pq_value: i64,
    spend_txid: Option<transaction::Hash>,
) -> Result<()> {
    let utxos = utxos
        .as_array()
        .ok_or_else(|| eyre!("getaddressutxos: expected an array"))?;
    let mut utxo_total = 0i64;
    let mut found = None;
    for utxo in utxos {
        let value: i64 = field(utxo, "satoshis")?;
        utxo_total = utxo_total.saturating_add(value);
        if field::<String>(utxo, "txid")? == pq_outpoint.hash.to_string()
            && field::<u32>(utxo, "outputIndex")? == pq_outpoint.index
        {
            found = Some(value);
        }
    }
    match spend_txid {
        Some(_) => ensure!(
            found.is_none(),
            "getaddressutxos still lists the spent PQ coin"
        ),
        None => ensure!(
            found == Some(pq_value),
            "getaddressutxos lists the PQ coin with value {pq_value}, got {found:?}"
        ),
    }

    let balance_now: i64 = field(balance, "balance")?;
    let received: i64 = field(balance, "received")?;
    ensure!(
        balance_now == utxo_total,
        "getaddressbalance balance {balance_now} equals the getaddressutxos total {utxo_total}"
    );
    ensure!(
        received >= pq_value,
        "getaddressbalance received {received} counts the {pq_value}-zat PQ coin"
    );

    let txids: Vec<String> = serde_json::from_value(txids.clone())
        .wrap_err("getaddresstxids: expected an array of strings")?;
    let funding_txid = pq_outpoint.hash.to_string();
    ensure!(
        txids.contains(&funding_txid),
        "getaddresstxids lists the funding transaction"
    );
    if let Some(spend_txid) = spend_txid {
        ensure!(
            txids.contains(&spend_txid.to_string()),
            "getaddresstxids lists the spend transaction"
        );
    }
    Ok(())
}

/// A JSON-RPC client for one node.
struct Rpc(RpcRequestClient);

impl Rpc {
    /// Returns a client for the endpoint `url`, such as `http://127.0.0.1:18232`.
    fn new(url: &str) -> Result<Self> {
        let host_port = url
            .strip_prefix("http://")
            .unwrap_or(url)
            .trim_end_matches('/');
        let address: SocketAddr = host_port
            .to_socket_addrs()
            .wrap_err_with(|| format!("resolving RPC endpoint {url}"))?
            .next()
            .ok_or_else(|| eyre!("RPC endpoint {url} resolves to no address"))?;
        Ok(Self(RpcRequestClient::new(address)))
    }

    /// Calls `method` with `params` and returns its result.
    async fn call(&self, method: &str, params: Value) -> Result<Value> {
        self.0
            .json_result_from_call(method, params.to_string())
            .await
            .map_err(|e| eyre!("{method}: {e}"))
    }

    /// Mines `blocks` blocks and returns their hashes.
    async fn generate(&self, blocks: u32) -> Result<Vec<String>> {
        let hashes: Vec<String> =
            serde_json::from_value(self.call("generate", json!([blocks])).await?)?;
        ensure!(
            hashes.len() == usize::try_from(blocks)?,
            "generate mined {} of {blocks} blocks",
            hashes.len()
        );
        Ok(hashes)
    }

    /// Returns every legacy outpoint that a mempool transaction spends.
    async fn mempool_spent_outpoints(&self) -> Result<HashSet<OutPoint>> {
        let txids: Vec<String> =
            serde_json::from_value(self.call("getrawmempool", json!([])).await?)?;
        let mut spent = HashSet::new();
        for txid in txids {
            // A transaction can leave the mempool between the two calls.
            let Ok(raw) = self.call("getrawtransaction", json!([txid, 0])).await else {
                continue;
            };
            let bytes = hex::decode(raw.as_str().ok_or_else(|| eyre!("expected hex"))?)?;
            let transaction: Transaction = bytes.as_slice().zcash_deserialize_into()?;
            spent.extend(
                transaction
                    .inputs()
                    .iter()
                    .filter_map(|input| input.outpoint()),
            );
        }
        Ok(spent)
    }

    /// Sends `transaction`, mines one block, and checks that the block carries the
    /// transaction with its complete authorization bytes. Returns the block's hash.
    async fn send_and_mine(&self, transaction: &Transaction) -> Result<String> {
        let bytes = transaction.zcash_serialize_to_vec()?;
        let txid = transaction.hash().to_string();
        let sent = self
            .call("sendrawtransaction", json!([hex::encode(&bytes)]))
            .await?;
        ensure!(
            sent.as_str() == Some(txid.as_str()),
            "sendrawtransaction returned {sent}, expected {txid}"
        );
        let block = self
            .generate(1)
            .await?
            .pop()
            .expect("generate checked that it mined one block");
        let mined = self.call("getblock", json!([block, 1])).await?;
        let mined_txids: Vec<String> = field(&mined, "tx")?;
        ensure!(
            mined_txids.contains(&txid),
            "block {block} does not carry transaction {txid}"
        );
        // A v7 transaction ID excludes authorization, so compare the full bytes.
        let raw = self.call("getrawtransaction", json!([txid, 0])).await?;
        ensure!(
            raw.as_str() == Some(hex::encode(&bytes).as_str()),
            "getrawtransaction returns different bytes for {txid}"
        );
        Ok(block)
    }
}

/// A Bonsai signing key.
struct PqKey(bonsai::SigningKey);

impl PqKey {
    /// Returns the key whose seed is `seed`'s little-endian bytes, repeated.
    fn from_seed(seed: u64) -> Self {
        let mut bytes = [0; bonsai::SEED_BYTES];
        for (byte, seed_byte) in bytes.iter_mut().zip(seed.to_le_bytes().iter().cycle()) {
            *byte = *seed_byte;
        }
        Self(bonsai::SigningKey::from_seed(
            bonsai::KeyMode::Regular,
            &bytes,
        ))
    }

    fn public_key(&self) -> Vec<u8> {
        self.0.public_key().to_vec()
    }

    fn sign(&self, message: &[u8], context: &[u8]) -> Result<Vec<u8>> {
        self.0
            .sign(message, context)
            .map_err(|e| eyre!("signing the PQ input: {e:?}"))
    }
}

/// Returns a v7 NU7.1 transaction with these legacy and PQ inputs and outputs, whose value
/// deltas say it pays `fee`. Its transparent delta counts legacy and PQ entries alike, so
/// it is the fee for a transaction with no shielded parts.
fn v7(
    inputs: Vec<Input>,
    outputs: Vec<Output>,
    pq_inputs: Vec<PqInput>,
    pq_outputs: Vec<PqOutput>,
    fee: i64,
) -> Result<Transaction> {
    Ok(Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu7_1,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs,
        outputs,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas {
                transparent: Amount::<NegativeAllowed>::try_from(fee)?,
                fee: Amount::<NegativeAllowed>::try_from(-fee)?,
                ..ValueDeltas::default()
            },
            coinbase: None,
            pq_inputs,
            pq_outputs,
        }),
    })
}

/// Pushes `bytes` with the shortest opcode that can carry them, which PQ inputs must use.
/// The pushed values here are a signature and a script, both longer than one byte.
fn push(bytes: &[u8]) -> Vec<u8> {
    let mut encoded = match bytes.len() {
        length @ 2..=0x4b => vec![u8::try_from(length).expect("matched range fits in u8")],
        length @ 0x4c..=0xff => vec![
            0x4c,
            u8::try_from(length).expect("matched range fits in u8"),
        ],
        length => {
            let mut prefix = vec![0x4d];
            prefix.extend(
                u16::try_from(length)
                    .expect("signatures and scripts are shorter than 64 KiB")
                    .to_le_bytes(),
            );
            prefix
        }
    };
    encoded.extend(bytes);
    encoded
}

/// Returns `zats` as a non-negative amount.
fn amount(zats: i64) -> Result<Amount<NonNegative>> {
    Amount::try_from(zats).wrap_err_with(|| format!("{zats} is not a valid amount"))
}

/// Returns the `name` field of the JSON object `value`.
fn field<T: serde::de::DeserializeOwned>(value: &Value, name: &str) -> Result<T> {
    let field = value
        .get(name)
        .ok_or_else(|| eyre!("missing field {name} in {value}"))?;
    serde_json::from_value(field.clone()).wrap_err_with(|| format!("field {name} in {value}"))
}

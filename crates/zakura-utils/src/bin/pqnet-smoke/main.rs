//! Funds and spends a post-quantum (PQ) output on a live pqnet Regtest node.
//!
//! pqnet pays every coinbase to the `OP_TRUE` P2SH address, and its JSON-RPC `generate`
//! method mines blocks for anyone. This tool:
//!
//! 1. picks a mature, unspent `OP_TRUE` output, mining blocks first if none is mature,
//! 2. funds one Bonsai PQ output from it in a v7 transaction and mines that transaction,
//! 3. unless `--no-spend` is given, spends the PQ coin back to the `OP_TRUE` address with a
//!    single-key PQ input and mines that transaction,
//! 4. checks what the address index RPCs and verbose `getrawtransaction` return for the PQ
//!    address and both transactions, against a snapshot taken before funding.
//!
//! The last line of output is a JSON object with every result. Any failure exits nonzero.
//!
//! With `--to ADDRESS`, the tool instead funds that PQ (`turegtest`) or legacy transparent
//! address with one coin (or `--count` coins), sends the transaction without mining it,
//! and checks nothing else. `--outpoint TXID:INDEX` names the `OP_TRUE` output to spend,
//! so a caller that runs several funders at once can give each its own coin.
//!
//! With `--case NAME`, the tool builds a chain-property case's transactions and prints
//! them without sending them, so it needs no `--rpc`: see the `cases` module. `--case list`
//! names every case.
//!
//! The ordinary smoke run signs with a regular (pruned) Bonsai key, the kind wallets use.
//! Use `--profile high-volume` to sign with an unpruned custody key instead. Run
//! `--address-only` with the same `--seed` and `--profile` to print the funding address
//! without a node, adding `--testnet` for a Testnet fork. Chain-property cases always use
//! regular keys.
//!
//! The node must:
//!
//! - run Regtest (`network = "Regtest"`), or a configured Testnet fork with its own
//!   `network_magic` and `allow_unshielded_coinbase_spends = true`, with NU8 active at the
//!   next block. PQ inputs and outputs activate with NU8, so the preflight's NU8 check
//!   covers them. On a Testnet fork, PQ addresses use the Testnet encoding and signing
//!   context, and `generate` needs the node's full RPC surface (cookie authentication),
//! - pay its coinbase to the `OP_TRUE` P2SH address (`[mining] miner_address`), which this
//!   tool prints,
//! - accept this tool's RPC credentials: zakurad enables cookie authentication by default,
//!   so pass its cookie file with `--rpc-cookie`.

// This is a command-line tool: printing results is its job.
#![allow(clippy::print_stdout)]

use std::{
    collections::HashSet,
    hash::{BuildHasher, Hasher},
    net::{SocketAddr, ToSocketAddrs},
    path::PathBuf,
};

use clap::{ArgGroup, Parser, ValueEnum};
use eyre::{ensure, eyre, Result, WrapErr};
use serde_json::{json, Value};

use zakura_chain::{
    amount::{Amount, NegativeAllowed, NonNegative},
    block::Height,
    parameters::{testnet, NetworkKind, NetworkUpgrade},
    serialization::{TrustedPreallocate, ZcashDeserializeInto, ZcashSerialize},
    transaction::{
        self,
        v7::{V7Fields, ValueDeltas},
        zip317, HashType, LockTime, Transaction,
    },
    transparent::{
        Address, Input, OutPoint, Output, PqAddress, PqAddressError, PqInput, PqLock, PqOutput,
        PqParameters, Script, MIN_TRANSPARENT_COINBASE_MATURITY,
    },
};
use zakura_node_services::rpc_client::RpcRequestClient;
use zcash_transparent::pq::{bonsai, output, single_key, ParameterSet};

mod cases;
mod reserve;

/// HASH160 of the one-byte redeem script `OP_TRUE`, which pqnet's coinbase pays.
const OP_TRUE_SCRIPT_HASH: [u8; 20] = [
    0xda, 0x17, 0x45, 0xe9, 0xb5, 0x49, 0xbd, 0x0b, 0xfa, 0x1a, 0x56, 0x99, 0x71, 0xc7, 0x7e, 0xba,
    0x30, 0xcd, 0x5a, 0x4b,
];

/// The unlock script that spends an `OP_TRUE` P2SH output: a push of the redeem script.
const OP_TRUE_UNLOCK: [u8; 2] = [0x01, 0x51];

#[derive(Clone, Copy, Debug, Default, ValueEnum)]
enum Profile {
    #[default]
    Regular,
    HighVolume,
}

impl From<Profile> for bonsai::KeyMode {
    fn from(profile: Profile) -> Self {
        match profile {
            Profile::HighVolume => Self::Custody,
            Profile::Regular => Self::Regular,
        }
    }
}

/// Command-line arguments.
#[derive(Debug, Parser)]
#[command(about = "Fund and spend a PQ output on a live pqnet Regtest node")]
#[command(group(ArgGroup::new("offline").args(["case", "address_only"]).multiple(true)))]
struct Args {
    /// The node's JSON-RPC endpoint, such as `http://127.0.0.1:18232`.
    /// Omit this for `--case` or `--address-only`.
    #[arg(long, required_unless_present_any = ["case", "address_only"])]
    rpc: Option<String>,

    /// The node's RPC cookie file, which holds `__cookie__:<password>`.
    #[arg(long, conflicts_with = "rpc_user")]
    rpc_cookie: Option<PathBuf>,

    /// The RPC user name, for a node configured with a fixed user and password.
    #[arg(long, requires = "rpc_password")]
    rpc_user: Option<String>,

    /// The RPC password that goes with `--rpc-user`.
    #[arg(long, requires = "rpc_user")]
    rpc_password: Option<String>,

    /// The seed of the Bonsai signing key that owns the PQ output.
    #[arg(long, default_value_t = 1)]
    seed: u64,

    /// The Bonsai profile for the ordinary smoke run. Regular uses the pruned key wallets use,
    /// and high-volume uses an unpruned custody key.
    #[arg(long, value_enum, default_value_t, conflicts_with_all = ["case", "to"])]
    profile: Profile,

    /// The PQ output's value, in zatoshis.
    #[arg(long, default_value_t = 10_000_000, value_parser = parse_value)]
    value: i64,

    /// The fee each transaction pays, in zatoshis. Defaults to each transaction's ZIP 317
    /// conventional fee.
    #[arg(long, value_parser = parse_amount)]
    fee: Option<i64>,

    /// Fund the PQ output but leave it unspent.
    #[arg(long)]
    no_spend: bool,

    /// Fund this PQ address of the node's network, or legacy transparent test-network
    /// address, instead, and send the funding
    /// transaction without mining it or checking the address index.
    #[arg(long, conflicts_with_all = ["seed", "no_spend"])]
    to: Option<String>,

    /// Funding output for --to, as TXID:INDEX. By default use a mature OP_TRUE coin.
    /// With --reserve-key-file, spend a confirmed ordinary output owned by the key.
    #[arg(long, requires = "to", value_parser = parse_outpoint)]
    outpoint: Option<OutPoint>,

    /// File containing the 32 raw bytes of the dedicated transparent reserve key.
    /// With --address-only, print its funding address. With --to, sign for --outpoint.
    #[arg(long, conflicts_with = "case")]
    reserve_key_file: Option<PathBuf>,

    /// With `--to`, the number of coins of `--value` to pay the address, in one
    /// transaction.
    #[arg(long, default_value_t = 1, value_parser = parse_count)]
    count: u32,

    /// Build this chain-property case's transactions instead, or `list` to name them all.
    /// See the `cases` module.
    #[arg(long, conflicts_with_all = ["to", "no_spend"])]
    case: Option<String>,

    /// Print the deterministic PQ funding address without connecting to a node.
    #[arg(long, conflicts_with = "to")]
    address_only: bool,

    /// With `--case`, the funded coin the case spends, as `TXID:INDEX:VALUE`.
    #[arg(long, requires = "case", value_parser = parse_coin)]
    coins: Vec<(OutPoint, i64)>,

    /// Use Testnet addresses for offline cases. The default is Regtest. Online runs use
    /// the network reported by the node.
    #[arg(long, requires = "offline")]
    testnet: bool,
    /// With `--case`, the lock height of a case that takes one, such as `locktime-at-height`.
    #[arg(long, requires = "case")]
    lock_height: Option<u32>,
}

#[tokio::main]
async fn main() -> Result<()> {
    if std::env::var_os("REGTEST_FIXTURE").is_some() {
        return regtest_fixture();
    }
    let args = Args::parse();

    if std::env::var_os("BONSAI_PRIVATE_BATCH").is_some() {
        return private_batch(args);
    }
    // Cases and `--address-only` need no node, so `--testnet` picks their network.
    let offline_network = if args.testnet {
        NetworkKind::Testnet
    } else {
        NetworkKind::Regtest
    };
    match args.case.as_deref() {
        Some("list") => {
            cases::list();
            return Ok(());
        }
        Some(name) if args.address_only => return cases::address(name, args.seed, offline_network),
        Some(name) => {
            let miner = Address::from_script_hash(offline_network, OP_TRUE_SCRIPT_HASH);
            return cases::build(name, args.seed, &args.coins, &miner, args.lock_height);
        }
        None => {}
    }
    ensure!(
        args.count >= 1 && (args.count == 1 || args.to.is_some()),
        "--count must be at least 1, and above 1 only with --to"
    );
    if let Some(path) = &args.reserve_key_file {
        ensure!(
            args.address_only || (args.to.is_some() && args.outpoint.is_some()),
            "--reserve-key-file needs --address-only or --to with --outpoint"
        );
        if args.address_only {
            println!(
                "{}",
                json!({"address": reserve::Signer::read(path)?.address(offline_network).to_string()})
            );
            return Ok(());
        }
    }
    if args.address_only {
        let key = PqKey::from_seed(args.seed, args.profile.into());
        let (_, lock) = key.single_key_lock()?;
        println!(
            "{}",
            json!({ "address": PqAddress::new(offline_network, lock).to_string() })
        );
        return Ok(());
    }
    let url = args
        .rpc
        .as_deref()
        .expect("clap requires --rpc after the offline modes return");
    let rpc = Rpc::new(url, credentials(&args)?)?;
    let network = preflight(&rpc).await.wrap_err("checking the node")?;
    let miner = Address::from_script_hash(network, OP_TRUE_SCRIPT_HASH);
    if let Some(to) = &args.to {
        return fund_address(&rpc, &args, to, &miner, network).await;
    }
    let setup = std::time::Instant::now();
    let key = PqKey::from_seed(args.seed, args.profile.into());
    println!("Bonsai key setup: {:.3} s", setup.elapsed().as_secs_f64());
    let (body, lock) = key.single_key_lock()?;
    let pq_address = PqAddress::new(network, lock).to_string();
    println!("miner address: {miner}");
    println!("pq address: {pq_address}");

    // Earlier runs with the same seed may have left coins and history at the address.
    let index = AddressIndex::new(&pq_address);
    let before = index
        .query(&rpc)
        .await
        .wrap_err("querying the PQ address index")?;
    println!("before funding: {}", before.json());

    // ZIP 317 counts input and output sizes, which do not depend on which coin the funding
    // transaction spends. Price it with a placeholder coin, and pick a coin that leaves
    // change, so the final transaction has the same inputs and outputs.
    let placeholder = OutPoint {
        hash: transaction::Hash([0; 32]),
        index: 0,
    };
    let funding_fee = match args.fee {
        Some(fee) => fee,
        None => conventional_fee(&funding_tx(
            placeholder,
            1,
            args.value,
            1,
            0,
            &Payee::Pq(lock),
            &miner,
        )?),
    };

    // Fund the PQ output from a mature OP_TRUE output, paying the rest back as change.
    let (outpoint, coin_value) =
        pick_mature_op_true_output(&rpc, &miner, args.value + funding_fee + 1)
            .await
            .wrap_err("picking a mature OP_TRUE output")?;
    println!(
        "spending OP_TRUE output {}:{} worth {coin_value} zats",
        outpoint.hash, outpoint.index
    );
    let funding = funding_tx(
        outpoint,
        coin_value - args.value - funding_fee,
        args.value,
        1,
        funding_fee,
        &Payee::Pq(lock),
        &miner,
    )?;
    check_fee("funding", &funding, funding_fee, args.fee.is_some())?;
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
    let funding_verbose = rpc.verbose_transaction(funding.hash()).await?;
    check_funding_fields(&funding_verbose, pq_outpoint, args.value, lock)
        .wrap_err("checking the funding transaction's verbose fields")?;
    let funded = index
        .query(&rpc)
        .await
        .wrap_err("querying the PQ address index")?;
    println!("after funding: {}", funded.json());
    check_funded(&before, &funded, pq_outpoint, args.value)
        .wrap_err("checking the PQ address index after funding")?;

    let mut spend_txid = None;
    let mut spend_block = None;
    let mut spent = None;
    if !args.no_spend {
        let spend = pq_spend(&key, &body, lock, pq_outpoint, &args, &miner)?;
        let block = rpc
            .send_and_mine(&spend)
            .await
            .wrap_err("sending and mining the PQ spend")?;
        println!("spend txid: {}", spend.hash());
        println!("spend block: {block}");
        let spend_verbose = rpc.verbose_transaction(spend.hash()).await?;
        check_spend_fields(
            &spend_verbose,
            pq_outpoint,
            &spend.pq_inputs()[0].unlock_script,
        )
        .wrap_err("checking the PQ spend's verbose fields")?;
        let after = index
            .query(&rpc)
            .await
            .wrap_err("querying the PQ address index")?;
        println!("after spending: {}", after.json());
        check_spent(
            &before,
            &funded,
            &after,
            pq_outpoint,
            args.value,
            spend.hash(),
        )
        .wrap_err("checking the PQ address index after the spend")?;
        spend_txid = Some(spend.hash());
        spend_block = Some(block);
        spent = Some(after.json());
    }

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
            "index_before": before.json(),
            "index_funded": funded.json(),
            "index_spent": spent,
        })
    );
    Ok(())
}

/// Returns the RPC user and password from the command line, if any. Never prints them.
fn credentials(args: &Args) -> Result<Option<(String, String)>> {
    if let Some(path) = &args.rpc_cookie {
        let cookie = std::fs::read_to_string(path)
            .wrap_err_with(|| format!("reading the RPC cookie file {}", path.display()))?;
        let (user, password) = cookie.trim_end().split_once(':').ok_or_else(|| {
            eyre!(
                "the RPC cookie file {} has no `user:password` pair",
                path.display()
            )
        })?;
        return Ok(Some((user.to_string(), password.to_string())));
    }
    Ok(args.rpc_user.clone().zip(args.rpc_password.clone()))
}

/// Checks that the node runs a test network with NU8 active at the next block, before the
/// tool mines or sends anything. Returns Regtest for a node on Regtest's genesis block, and
/// Testnet for any other test network, such as a configured Testnet fork.
async fn preflight(rpc: &Rpc) -> Result<NetworkKind> {
    let regtest = testnet::Parameters::new_regtest(Default::default())?.genesis_hash();
    let genesis: String = serde_json::from_value(rpc.call("getblockhash", json!([0])).await?)?;
    let info = rpc.call("getblockchaininfo", json!([])).await?;
    let chain: String = field(&info, "chain")?;
    ensure!(
        chain == "test",
        "the node runs chain {chain}, expected a test network"
    );
    check_nu8_next(&info)?;
    Ok(if genesis == regtest.to_string() {
        NetworkKind::Regtest
    } else {
        NetworkKind::Testnet
    })
}

/// Checks that a `getblockchaininfo` result has NU8 active at the next block.
fn check_nu8_next(info: &Value) -> Result<()> {
    let nu8 = NetworkUpgrade::Nu8
        .branch_id()
        .expect("NU8 has a consensus branch ID in every build");
    let next_height = field::<u32>(info, "blocks")?.saturating_add(1);
    let next: String = field(&field::<Value>(info, "consensus")?, "nextblock")?;
    ensure!(
        next == nu8.to_string(),
        "the block at height {next_height} uses branch ID {next}, expected NU8's {nu8}: \
         set the network's `activation_heights` \"NU8\" to {next_height} or lower"
    );
    Ok(())
}

/// Returns `transaction`'s ZIP 317 conventional fee.
fn conventional_fee(transaction: &Transaction) -> i64 {
    zip317::conventional_fee(transaction).into()
}

/// Prints the `fee` that the final `transaction` pays with its ZIP 317 action count. Unless
/// the fee is an `--fee` override, checks that it is the transaction's conventional fee.
fn check_fee(name: &str, transaction: &Transaction, fee: i64, overridden: bool) -> Result<()> {
    let conventional = conventional_fee(transaction);
    println!(
        "{name} fee: {fee} zats; ZIP 317 conventional fee {conventional} zats for {} actions",
        zip317::conventional_actions(transaction)
    );
    ensure!(
        overridden || fee == conventional,
        "the {name} transaction pays {fee} zats, expected its conventional fee {conventional}"
    );
    Ok(())
}

/// Where a funding transaction pays its coin.
enum Payee {
    /// A PQ output with this lock.
    Pq(PqLock),
    /// A legacy transparent output to this address.
    Legacy(Address),
}

impl Payee {
    /// Parses `address` as a PQ address of `network`, or else as a legacy transparent
    /// address for a test network.
    fn parse(address: &str, network: NetworkKind) -> Result<Self> {
        match PqAddress::parse(address, network) {
            Ok(pq) => Ok(Self::Pq(pq.lock().ok_or_else(|| {
                eyre!("{address} names a PQ scheme that has no lock")
            })?)),
            Err(PqAddressError::NotPqPrefix) => {
                let legacy: Address = address
                    .parse()
                    .wrap_err_with(|| format!("{address} is not a PQ or transparent address"))?;
                ensure!(
                    legacy.network_kind() != NetworkKind::Mainnet,
                    "{address} is a Mainnet address"
                );
                Ok(Self::Legacy(legacy))
            }
            Err(error) => Err(eyre!("{address} is not a {network:?} PQ address: {error}")),
        }
    }

    /// Returns the outpoints of the `count` coins that `funding` pays this payee. PQ coin
    /// indexes follow the transaction's legacy outputs, and legacy payments come first.
    fn outpoints(&self, funding: &Transaction, count: u32) -> Result<Vec<OutPoint>> {
        let first = match self {
            Self::Pq(_) => u32::try_from(funding.outputs().len())?,
            Self::Legacy(_) => 0,
        };
        let end = first
            .checked_add(count)
            .ok_or_else(|| eyre!("{count} coins after output {first} overflow the index"))?;
        Ok((first..end)
            .map(|index| OutPoint {
                hash: funding.hash(),
                index,
            })
            .collect())
    }
}

/// Returns a v7 transaction that spends the `OP_TRUE` output at `outpoint` into `count`
/// coins of `value` paid to `payee`, paying `fee` and `change` back to `miner`.
fn funding_tx(
    outpoint: OutPoint,
    change: i64,
    value: i64,
    count: u32,
    fee: i64,
    payee: &Payee,
    miner: &Address,
) -> Result<Transaction> {
    let mut outputs = Vec::new();
    let mut pq_outputs = Vec::new();
    for _ in 0..count {
        match payee {
            Payee::Pq(lock) => pq_outputs.push(PqOutput {
                value: amount(value)?,
                lock: *lock,
            }),
            Payee::Legacy(address) => outputs.push(Output::new(amount(value)?, address.script())),
        }
    }
    if change > 0 {
        outputs.push(Output::new(amount(change)?, miner.script()));
    }
    v7(
        vec![Input::PrevOut {
            outpoint,
            unlock_script: Script::new(&OP_TRUE_UNLOCK),
            sequence: u32::MAX,
        }],
        outputs,
        Vec::new(),
        pq_outputs,
        fee,
    )
}

/// Funds `to` with one coin of `--value` from an `OP_TRUE` output and sends the
/// transaction without mining it. Prints one JSON line naming the transaction and coin.
async fn fund_address(
    rpc: &Rpc,
    args: &Args,
    to: &str,
    miner: &Address,
    network: NetworkKind,
) -> Result<()> {
    let payee = Payee::parse(to, network)?;
    let signer = args
        .reserve_key_file
        .as_deref()
        .map(reserve::Signer::read)
        .transpose()?;
    let source = signer.as_ref().map(|key| key.address(network));
    let miner = source.as_ref().unwrap_or(miner);
    // As in `main`, price the final shape: one input, the payment, and change.
    let placeholder = OutPoint {
        hash: transaction::Hash([0; 32]),
        index: 0,
    };
    let fee = match args.fee {
        Some(fee) => fee,
        None => conventional_fee(&funding_tx(
            placeholder,
            1,
            args.value,
            args.count,
            0,
            &payee,
            miner,
        )?),
    };
    let overflow = || {
        eyre!(
            "{} coins of {} zats and a {fee}-zat fee overflow",
            args.count,
            args.value
        )
    };
    let total = args
        .value
        .checked_mul(i64::from(args.count))
        .ok_or_else(overflow)?;
    let needed = total
        .checked_add(fee)
        .and_then(|needed| needed.checked_add(1))
        .ok_or_else(overflow)?;
    let (outpoint, coin_value) = match args.outpoint {
        Some(outpoint) => named_output(rpc, miner, outpoint, needed, signer.is_some())
            .await
            .wrap_err_with(|| format!("checking funding output {outpoint:?}"))?,
        None => pick_mature_op_true_output(rpc, miner, needed)
            .await
            .wrap_err("picking a mature OP_TRUE output")?,
    };
    let mut funding = funding_tx(
        outpoint,
        coin_value - total - fee,
        args.value,
        args.count,
        fee,
        &payee,
        miner,
    )?;
    if let Some(key) = signer {
        key.sign(
            &mut funding,
            Output::new(amount(coin_value)?, miner.script()),
        )?;
    }
    check_fee("funding", &funding, fee, args.fee.is_some())?;
    rpc.send(&funding)
        .await
        .wrap_err("sending the funding transaction")?;
    let paid: Vec<String> = payee
        .outpoints(&funding, args.count)?
        .iter()
        .map(|paid| format!("{}:{}", paid.hash, paid.index))
        .collect();
    println!(
        "{}",
        json!({
            "to": to,
            "funded_outpoint": format!("{}:{}", outpoint.hash, outpoint.index),
            "txid": funding.hash().to_string(),
            "outpoint": paid[0],
            "outpoints": paid,
            "value": args.value,
            "fee": fee,
        })
    );
    Ok(())
}

/// Check ownership, value, and spendability of the selected funding output.
async fn named_output(
    rpc: &Rpc,
    miner: &Address,
    outpoint: OutPoint,
    min_value: i64,
    reserve: bool,
) -> Result<(OutPoint, i64)> {
    let tip: u32 = serde_json::from_value(rpc.call("getblockcount", json!([])).await?)?;
    let utxos = rpc
        .call(
            "getaddressutxos",
            json!([{ "addresses": [miner.to_string()] }]),
        )
        .await?;
    let utxo = utxos
        .as_array()
        .ok_or_else(|| eyre!("expected an array"))?
        .iter()
        .find(|utxo| {
            field::<String>(utxo, "txid").ok() == Some(outpoint.hash.to_string())
                && field::<u32>(utxo, "outputIndex").ok() == Some(outpoint.index)
        })
        .ok_or_else(|| eyre!("the output is spent or does not exist"))?;
    let value: i64 = field(utxo, "satoshis")?;
    let height: u32 = field(utxo, "height")?;
    ensure!(
        value >= min_value,
        "the output is worth {value} zats, expected at least {min_value}"
    );
    if reserve {
        let coin = rpc
            .call(
                "gettxout",
                json!([outpoint.hash.to_string(), outpoint.index, true]),
            )
            .await?;
        ensure!(
            coin["coinbase"] == false && field::<u32>(&coin, "confirmations")? > 0,
            "the reserve must be a confirmed ordinary output"
        );
    } else {
        ensure!(
            height.saturating_add(MIN_TRANSPARENT_COINBASE_MATURITY) <= tip,
            "the output at height {height} is not mature at tip {tip}"
        );
    }
    ensure!(
        !rpc.mempool_spent_outpoints().await?.contains(&outpoint),
        "a mempool transaction already spends the output"
    );
    Ok((outpoint, value))
}

/// Parses a coin written as `TXID:INDEX:VALUE`, where `VALUE` is an amount as
/// [`parse_amount`] takes it.
fn parse_coin(s: &str) -> Result<(OutPoint, i64), String> {
    let (outpoint, value) = s
        .rsplit_once(':')
        .ok_or_else(|| format!("{s} is not TXID:INDEX:VALUE"))?;
    Ok((parse_outpoint(outpoint)?, parse_amount(value)?))
}

/// Parses a valid amount of zatoshis, at most 21 million ZEC, so sums of a few values and
/// fees cannot overflow.
fn parse_amount(s: &str) -> Result<i64, String> {
    let zats: i64 = s.parse().map_err(|e| format!("{s}: {e}"))?;
    amount(zats).map_err(|e| e.to_string())?;
    Ok(zats)
}

/// Parses `--value`: a positive amount as [`parse_amount`] takes it.
fn parse_value(s: &str) -> Result<i64, String> {
    let zats = parse_amount(s)?;
    if zats == 0 {
        return Err("expected a positive value".to_string());
    }
    Ok(zats)
}

/// Parses `--count`: from one coin to as many outputs as a block can hold. Pricing the
/// funding transaction builds every output, so this bounds the work before it starts.
fn parse_count(s: &str) -> Result<u32, String> {
    let count: u32 = s.parse().map_err(|e| format!("{s}: {e}"))?;
    let max = Output::max_allocation();
    if count == 0 || u64::from(count) > max {
        return Err(format!(
            "{count} coins, expected 1 to {max}, the most outputs a block can hold"
        ));
    }
    Ok(count)
}

/// Parses an outpoint written as `TXID:INDEX`.
fn parse_outpoint(s: &str) -> Result<OutPoint, String> {
    let (txid, index) = s
        .split_once(':')
        .ok_or_else(|| format!("{s} is not TXID:INDEX"))?;
    Ok(OutPoint {
        hash: txid.parse().map_err(|e| format!("{txid}: {e}"))?,
        index: index.parse().map_err(|e| format!("{index}: {e}"))?,
    })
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
    let fee = match args.fee {
        Some(fee) => fee,
        None => {
            // Price the spend with a placeholder signature, so its script has its final length.
            let placeholder =
                single_key_unlock(&vec![0; ParameterSet::Bonsai.signature_bytes()], body);
            conventional_fee(&spend_tx(outpoint, args.value, 0, &placeholder, miner)?)
        }
    };
    let mut spend = spend_tx(outpoint, args.value, fee, &[], miner)?;
    let digest = spend
        .v7_pq_input_sighash(&[], &[spent], HashType::ALL, 0)
        .ok_or_else(|| eyre!("the PQ input has no signature digest"))?;
    let signature = key.sign(&digest.0, output::SIGNING_CONTEXT)?;
    let unlock = single_key_unlock(&signature, body);
    if let Transaction::V7 { v7_fields, .. } = &mut spend {
        v7_fields.pq_inputs[0].unlock_script = Script::new(&unlock);
    }
    check_fee("spend", &spend, fee, args.fee.is_some())?;
    Ok(spend)
}

/// Returns a v7 transaction that spends the PQ coin of `value` at `outpoint` with the input
/// script `unlock`, paying `fee` and the rest to `miner`.
fn spend_tx(
    outpoint: OutPoint,
    value: i64,
    fee: i64,
    unlock: &[u8],
    miner: &Address,
) -> Result<Transaction> {
    ensure!(
        value > fee,
        "the PQ coin is worth {value} zats, expected more than the {fee}-zat fee"
    );
    v7(
        Vec::new(),
        vec![Output::new(amount(value - fee)?, miner.script())],
        vec![PqInput {
            outpoint,
            sequence: u32::MAX,
            unlock_script: Script::new(unlock),
        }],
        Vec::new(),
        fee,
    )
}

/// Returns the input script that spends a single-key PQ output: a push of `signature`
/// followed by a push of the single-key `body`.
fn single_key_unlock(signature: &[u8], body: &[u8]) -> Vec<u8> {
    let mut unlock = push(signature);
    unlock.extend(push(body));
    unlock
}

/// Queries the address index RPCs for one address.
struct AddressIndex(Value);

impl AddressIndex {
    fn new(address: &str) -> Self {
        Self(json!([{ "addresses": [address] }]))
    }

    async fn query(&self, rpc: &Rpc) -> Result<IndexState> {
        Ok(IndexState {
            utxos: rpc.call("getaddressutxos", self.0.clone()).await?,
            balance: rpc.call("getaddressbalance", self.0.clone()).await?,
            txids: rpc.call("getaddresstxids", self.0.clone()).await?,
        })
    }
}

/// What the address index RPCs return for an address at one point in time.
struct IndexState {
    utxos: Value,
    balance: Value,
    txids: Value,
}

impl IndexState {
    fn json(&self) -> Value {
        json!({
            "getaddressutxos": self.utxos,
            "getaddressbalance": self.balance,
            "getaddresstxids": self.txids,
        })
    }

    /// Returns the `getaddressbalance` `balance` and `received` fields.
    fn balance(&self) -> Result<(i64, i64)> {
        Ok((
            field(&self.balance, "balance")?,
            field(&self.balance, "received")?,
        ))
    }

    /// Returns the value `getaddressutxos` lists for `outpoint`, if it lists it.
    fn utxo_value(&self, outpoint: OutPoint) -> Result<Option<i64>> {
        let utxos = self
            .utxos
            .as_array()
            .ok_or_else(|| eyre!("getaddressutxos returned {}, expected an array", self.utxos))?;
        for utxo in utxos {
            if field::<String>(utxo, "txid")? == outpoint.hash.to_string()
                && field::<u32>(utxo, "outputIndex")? == outpoint.index
            {
                return Ok(Some(field(utxo, "satoshis")?));
            }
        }
        Ok(None)
    }

    fn txids(&self) -> Result<Vec<String>> {
        serde_json::from_value(self.txids.clone()).wrap_err_with(|| {
            format!(
                "getaddresstxids returned {}, expected an array of strings",
                self.txids
            )
        })
    }
}

/// Checks that the index moved from `before` to `funded` by exactly the PQ coin of
/// `value` at `pq_outpoint`.
fn check_funded(
    before: &IndexState,
    funded: &IndexState,
    pq_outpoint: OutPoint,
    value: i64,
) -> Result<()> {
    let listed = funded.utxo_value(pq_outpoint)?;
    ensure!(
        listed == Some(value),
        "getaddressutxos lists the PQ coin with value {listed:?}, expected Some({value})"
    );
    let (balance_before, received_before) = before.balance()?;
    let (balance, received) = funded.balance()?;
    ensure!(
        balance == balance_before + value,
        "getaddressbalance balance is {balance}, expected {balance_before} + {value}"
    );
    ensure!(
        received == received_before + value,
        "getaddressbalance received is {received}, expected {received_before} + {value}"
    );
    check_new_txids(before, funded, pq_outpoint.hash)
}

/// Checks that the index moved from `funded` to `after` by exactly the spend of the PQ
/// coin of `value` at `pq_outpoint` in `spend_txid`, and that `after` matches `before`
/// apart from history.
fn check_spent(
    before: &IndexState,
    funded: &IndexState,
    after: &IndexState,
    pq_outpoint: OutPoint,
    value: i64,
    spend_txid: transaction::Hash,
) -> Result<()> {
    let listed = after.utxo_value(pq_outpoint)?;
    ensure!(
        listed.is_none(),
        "getaddressutxos lists the spent PQ coin with value {listed:?}, expected no entry"
    );
    let (balance_before, received_before) = before.balance()?;
    let (balance, received) = after.balance()?;
    ensure!(
        balance == balance_before,
        "getaddressbalance balance is {balance}, expected {balance_before} as before funding"
    );
    ensure!(
        received == received_before + value,
        "getaddressbalance received is {received}, expected {received_before} + {value}"
    );
    check_new_txids(funded, after, spend_txid)
}

/// Checks that `getaddresstxids` in `after` lists exactly `txid` beyond `before`.
fn check_new_txids(before: &IndexState, after: &IndexState, txid: transaction::Hash) -> Result<()> {
    let known: HashSet<String> = before.txids()?.into_iter().collect();
    let after = after.txids()?;
    let new: Vec<&String> = after.iter().filter(|id| !known.contains(*id)).collect();
    ensure!(
        new == [&txid.to_string()] && after.len() == known.len() + 1,
        "getaddresstxids gained {new:?} and lists {} txids, expected [{txid}] and {}",
        after.len(),
        known.len() + 1
    );
    Ok(())
}

/// Checks the funding transaction's verbose `pqvout`: one Bonsai output of `value` locked
/// to `lock` at `pq_outpoint`, and no `pqvin`.
fn check_funding_fields(
    verbose: &Value,
    pq_outpoint: OutPoint,
    value: i64,
    lock: PqLock,
) -> Result<()> {
    let pqvout: Vec<Value> = field(verbose, "pqvout")?;
    ensure!(
        pqvout.len() == 1,
        "pqvout has {} entries, expected 1",
        pqvout.len()
    );
    let entry = &pqvout[0];
    let expected = [
        ("n", json!(pq_outpoint.index)),
        ("valueZat", json!(value)),
        ("format", json!(0)),
        ("scheme", json!(1)),
        ("commitment", json!(hex::encode(lock.commitment))),
    ];
    for (name, expected) in expected {
        let got = field::<Value>(entry, name)?;
        ensure!(
            got == expected,
            "pqvout {name} is {got}, expected {expected}"
        );
    }
    ensure!(
        verbose.get("pqvin").is_none(),
        "the funding transaction has a pqvin, expected none"
    );
    Ok(())
}

/// Checks the spend's verbose `pqvin`: one individually authorized input spending
/// `pq_outpoint` with `unlock`, and no `pqvout`.
fn check_spend_fields(verbose: &Value, pq_outpoint: OutPoint, unlock: &Script) -> Result<()> {
    let pqvin: Vec<Value> = field(verbose, "pqvin")?;
    let expected = json!([{
        "txid": pq_outpoint.hash.to_string(),
        "vout": pq_outpoint.index,
        "sequence": u32::MAX,
        "scriptSig": { "hex": hex::encode(unlock.as_raw_bytes()) },
        "sighashVariant": "individual",
    }]);
    ensure!(
        Value::Array(pqvin.clone()) == expected,
        "pqvin is {pqvin:?}, expected {expected}"
    );
    ensure!(
        verbose.get("pqvout").is_none(),
        "the spend has a pqvout, expected none"
    );
    Ok(())
}

/// A JSON-RPC client for one node.
struct Rpc(RpcRequestClient);

impl Rpc {
    /// Returns a client for the endpoint `url`, such as `http://127.0.0.1:18232`, that
    /// authenticates with `credentials` if given.
    fn new(url: &str, credentials: Option<(String, String)>) -> Result<Self> {
        let host_port = url
            .strip_prefix("http://")
            .unwrap_or(url)
            .trim_end_matches('/');
        let address: SocketAddr = host_port
            .to_socket_addrs()
            .wrap_err_with(|| format!("resolving RPC endpoint {url}"))?
            .next()
            .ok_or_else(|| eyre!("RPC endpoint {url} resolves to no address"))?;
        let client = RpcRequestClient::new(address);
        Ok(Self(match credentials {
            Some((user, password)) => client.with_basic_auth(&user, &password),
            None => client,
        }))
    }

    /// Calls `method` with `params` and returns its result.
    async fn call(&self, method: &str, params: Value) -> Result<Value> {
        self.0
            .json_result_from_call(method, params.to_string())
            .await
            .map_err(|e| eyre!("{method}: {e}"))
    }

    /// Returns `getrawtransaction <txid> 1`.
    async fn verbose_transaction(&self, txid: transaction::Hash) -> Result<Value> {
        self.call("getrawtransaction", json!([txid.to_string(), 1]))
            .await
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

    /// Sends `transaction` and checks that the node returns its transaction ID.
    async fn send(&self, transaction: &Transaction) -> Result<()> {
        let bytes = transaction.zcash_serialize_to_vec()?;
        let txid = transaction.hash().to_string();
        let sent = self
            .call("sendrawtransaction", json!([hex::encode(&bytes)]))
            .await?;
        ensure!(
            sent.as_str() == Some(txid.as_str()),
            "sendrawtransaction returned {sent}, expected {txid}"
        );
        Ok(())
    }

    /// Sends `transaction`, mines one block, and checks that the block carries the
    /// transaction with its complete authorization bytes. Returns the block's hash.
    async fn send_and_mine(&self, transaction: &Transaction) -> Result<String> {
        let bytes = transaction.zcash_serialize_to_vec()?;
        let txid = transaction.hash().to_string();
        self.send(transaction).await?;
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
    fn from_seed(seed: u64, mode: bonsai::KeyMode) -> Self {
        let mut bytes = [0; bonsai::SEED_BYTES];
        for (byte, seed_byte) in bytes.iter_mut().zip(seed.to_le_bytes().iter().cycle()) {
            *byte = *seed_byte;
        }
        Self(bonsai::SigningKey::from_seed(mode, &bytes))
    }

    fn single_key_lock(&self) -> Result<(Vec<u8>, PqLock)> {
        let body = single_key::body(ParameterSet::Bonsai, &self.public_key())
            .map_err(|e| eyre!("building the single-key PQ script: {e:?}"))?;
        let commitment = *output::PqOutput::committing_to(ParameterSet::Bonsai, &body)
            .map_err(|e| eyre!("committing to the single-key PQ script: {e:?}"))?
            .commitment();
        let lock = PqLock {
            parameters: PqParameters::Bonsai,
            commitment,
        };
        Ok((body.0, lock))
    }

    fn public_key(&self) -> Vec<u8> {
        self.0.public_key().to_vec()
    }

    /// Returns the signature of `message` under `context`, without a hash type byte.
    fn sign(&self, message: &[u8], context: &[u8]) -> Result<Vec<u8>> {
        self.0
            .sign(message, context)
            .map_err(|e| eyre!("signing the PQ input: {e:?}"))
    }
}

/// Returns a v7 NU8 transaction with these legacy and PQ inputs and outputs, whose value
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
        network_upgrade: NetworkUpgrade::Nu8,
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
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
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

#[cfg(test)]
mod tests {
    use super::*;

    /// The single-key body from the ZIP's "Worked example".
    const ZIP_BODY: &str =
        "28c7dafd90b356690c2fc2e5f89bbe5174172acde077a719deace0852d8a65eec1bbb72d4c40759d07ba";

    /// A Bonsai signature's length, from the ZIP's parameter table.
    const ZIP_SIGNATURE_BYTES: usize = 7_812;

    fn outpoint() -> OutPoint {
        OutPoint {
            hash: transaction::Hash([7; 32]),
            index: 1,
        }
    }

    fn state(utxos: Value, balance: i64, received: i64, txids: &[transaction::Hash]) -> IndexState {
        IndexState {
            utxos,
            balance: json!({ "balance": balance, "received": received }),
            txids: json!(txids.iter().map(ToString::to_string).collect::<Vec<_>>()),
        }
    }

    fn utxo(outpoint: OutPoint, satoshis: i64) -> Value {
        json!([{
            "txid": outpoint.hash.to_string(),
            "outputIndex": outpoint.index,
            "satoshis": satoshis,
        }])
    }

    /// ZIP "Single-key body": the input script is `4d 84 1e`, the signature,
    /// then `2a` and the 42-byte body, 7,858 bytes in all.
    #[test]
    fn single_key_unlock_matches_the_zip() {
        let body = hex::decode(ZIP_BODY).unwrap();
        let unlock = single_key_unlock(&[0x55; ZIP_SIGNATURE_BYTES], &body);

        assert_eq!(unlock.len(), 7_858);
        assert_eq!(unlock[..3], [0x4d, 0x84, 0x1e]);
        assert_eq!(unlock[3 + ZIP_SIGNATURE_BYTES], 0x2a);
        assert_eq!(unlock[unlock.len() - body.len()..], body[..]);
        assert_eq!(ParameterSet::Bonsai.signature_bytes(), ZIP_SIGNATURE_BYTES);
    }

    #[test]
    fn funding_check_needs_the_listed_coin_and_exact_deltas() {
        let value = 10_000_000;
        let old = transaction::Hash([1; 32]);
        let before = state(json!([]), 5, 20, &[old]);
        let funded = state(
            utxo(outpoint(), value),
            5 + value,
            20 + value,
            &[old, outpoint().hash],
        );
        check_funded(&before, &funded, outpoint(), value).unwrap();

        // An index that never lists the coin, or never credits it.
        let empty = state(json!([]), 5 + value, 20 + value, &[old, outpoint().hash]);
        assert!(check_funded(&before, &empty, outpoint(), value).is_err());
        let zero = state(utxo(outpoint(), value), 0, 0, &[old, outpoint().hash]);
        assert!(check_funded(&before, &zero, outpoint(), value).is_err());
        // A rerun's `received` already covers `value` without crediting this run's coin.
        let stale = state(
            utxo(outpoint(), value),
            5 + value,
            20,
            &[old, outpoint().hash],
        );
        assert!(check_funded(&before, &stale, outpoint(), value).is_err());
        // History without the funding transaction.
        let no_history = state(utxo(outpoint(), value), 5 + value, 20 + value, &[old]);
        assert!(check_funded(&before, &no_history, outpoint(), value).is_err());
    }

    #[test]
    fn spend_check_needs_the_coin_gone_and_balance_restored() {
        let value = 10_000_000;
        let spend = transaction::Hash([9; 32]);
        let before = state(json!([]), 5, 20, &[]);
        let funded = state(
            utxo(outpoint(), value),
            5 + value,
            20 + value,
            &[outpoint().hash],
        );
        let after = state(json!([]), 5, 20 + value, &[outpoint().hash, spend]);
        check_spent(&before, &funded, &after, outpoint(), value, spend).unwrap();

        let still_listed = state(
            utxo(outpoint(), value),
            5,
            20 + value,
            &[outpoint().hash, spend],
        );
        assert!(check_spent(&before, &funded, &still_listed, outpoint(), value, spend).is_err());
        let zero = state(json!([]), 0, 0, &[outpoint().hash, spend]);
        assert!(check_spent(&before, &funded, &zero, outpoint(), value, spend).is_err());
        let no_history = state(json!([]), 5, 20 + value, &[outpoint().hash]);
        assert!(check_spent(&before, &funded, &no_history, outpoint(), value, spend).is_err());
    }

    #[test]
    fn verbose_fields_match_the_built_transactions() {
        let lock = PqLock {
            parameters: PqParameters::Bonsai,
            commitment: [0xaa; zakura_chain::transparent::PQ_COMMITMENT_BYTES],
        };
        let funding = json!({
            "pqvout": [{
                "value": 0.1,
                "valueZat": 10_000_000,
                "n": 1,
                "parameterSet": "bonsai",
                "format": 0,
                "scheme": 1,
                "commitment": "aa".repeat(32),
            }],
        });
        check_funding_fields(&funding, outpoint(), 10_000_000, lock).unwrap();
        assert!(check_funding_fields(&funding, outpoint(), 9_999_999, lock).is_err());
        assert!(check_funding_fields(&json!({}), outpoint(), 10_000_000, lock).is_err());

        let unlock = Script::new(&[0x02, 0xab, 0xcd]);
        let spend = json!({
            "pqvin": [{
                "txid": outpoint().hash.to_string(),
                "vout": 1,
                "scriptSig": { "hex": "02abcd" },
                "sighashVariant": "individual",
                "sequence": 4_294_967_295u32,
            }],
        });
        check_spend_fields(&spend, outpoint(), &unlock).unwrap();
        let mut with_pqvout = spend.clone();
        with_pqvout["pqvout"] = funding["pqvout"].clone();
        assert!(check_spend_fields(&with_pqvout, outpoint(), &unlock).is_err());
    }

    /// ZIP 273 counts ten actions for a single-key spend. The funding transaction
    /// has a 45-byte v7 input and 74 output bytes, so its outputs set the fee at three actions.
    #[test]
    fn fees_follow_the_final_encoded_sizes() {
        let body = hex::decode(ZIP_BODY).unwrap();
        let miner = Address::from_script_hash(NetworkKind::Regtest, OP_TRUE_SCRIPT_HASH);
        let unlock = single_key_unlock(&[0x55; ZIP_SIGNATURE_BYTES], &body);
        let spend = spend_tx(outpoint(), 10_000_000, 0, &unlock, &miner).unwrap();
        assert_eq!(zip317::conventional_actions(&spend), 10);

        let lock = PqLock {
            parameters: PqParameters::Bonsai,
            commitment: [0xaa; zakura_chain::transparent::PQ_COMMITMENT_BYTES],
        };
        let funding =
            funding_tx(outpoint(), 1, 10_000_000, 1, 0, &Payee::Pq(lock), &miner).unwrap();
        assert_eq!(zip317::conventional_actions(&funding), 3);
        check_fee("funding", &funding, conventional_fee(&funding), false).unwrap();
        assert!(check_fee("funding", &funding, conventional_fee(&funding) - 1, false).is_err());
    }

    /// `--to` accepts a Regtest PQ address or a test-network transparent address, and the
    /// funded coin's outpoint points at the payment rather than the change.
    #[test]
    fn fund_to_pays_pq_and_legacy_addresses() {
        let miner = Address::from_script_hash(NetworkKind::Regtest, OP_TRUE_SCRIPT_HASH);
        let lock = PqLock {
            parameters: PqParameters::Bonsai,
            commitment: [0xaa; zakura_chain::transparent::PQ_COMMITMENT_BYTES],
        };
        let pq = Payee::parse(
            &PqAddress::new(NetworkKind::Regtest, lock).to_string(),
            NetworkKind::Regtest,
        )
        .unwrap();
        assert!(matches!(pq, Payee::Pq(parsed) if parsed == lock));
        let funding = funding_tx(outpoint(), 5, 10, 1, 0, &pq, &miner).unwrap();
        assert_eq!(pq.outpoints(&funding, 1).unwrap()[0].index, 1);
        assert!(pq.outpoints(&funding, u32::MAX).is_err());
        assert_eq!(funding.pq_outputs()[0].value, amount(10).unwrap());

        let legacy = Payee::parse(&miner.to_string(), NetworkKind::Regtest).unwrap();
        let funding = funding_tx(outpoint(), 5, 10, 1, 0, &legacy, &miner).unwrap();
        assert_eq!(legacy.outpoints(&funding, 1).unwrap()[0].index, 0);
        assert_eq!(funding.outputs()[0].value, amount(10).unwrap());
        assert_eq!(funding.outputs()[1].value, amount(5).unwrap());

        let mainnet = Address::from_script_hash(NetworkKind::Mainnet, OP_TRUE_SCRIPT_HASH);
        assert!(Payee::parse(&mainnet.to_string(), NetworkKind::Regtest).is_err());
        let testnet_pq = PqAddress::new(NetworkKind::Testnet, lock).to_string();
        assert!(Payee::parse(&testnet_pq, NetworkKind::Regtest).is_err());
        // A Testnet fork takes its own PQ addresses.
        assert!(matches!(
            Payee::parse(&testnet_pq, NetworkKind::Testnet),
            Ok(Payee::Pq(parsed)) if parsed == lock
        ));
    }

    /// `--coins` takes only valid amounts, so a case's sums and fees cannot overflow.
    #[test]
    fn case_coins_are_valid_amounts() {
        let txid = transaction::Hash([7; 32]);
        let (coin, value) = parse_coin(&format!("{txid}:3:1000000")).unwrap();
        assert_eq!((coin.index, value), (3, 1_000_000));
        assert!(parse_coin(&format!("{txid}:3:-1")).is_err());
        assert!(parse_coin(&format!("{txid}:3:{}", i64::MAX)).is_err());
    }

    #[test]
    fn default_profile_derives_the_regular_address() {
        let parse = |flags: &[&str]| {
            Args::try_parse_from(
                ["pqnet-smoke", "--address-only"]
                    .into_iter()
                    .chain(flags.iter().copied()),
            )
            .unwrap()
        };
        for (args, mode) in [
            (parse(&[]), bonsai::KeyMode::Regular),
            (
                parse(&["--profile", "high-volume"]),
                bonsai::KeyMode::Custody,
            ),
        ] {
            let key = PqKey::from_seed(args.seed, args.profile.into());
            let (_, actual_lock) = key.single_key_lock().unwrap();
            let seed = std::array::from_fn(|index| u8::from(index % 8 == 0));
            let expected_key = bonsai::SigningKey::from_seed(mode, &seed);
            let body = single_key::body(ParameterSet::Bonsai, &expected_key.public_key()).unwrap();
            let expected_lock = PqLock {
                parameters: PqParameters::Bonsai,
                commitment: *output::PqOutput::committing_to(ParameterSet::Bonsai, &body)
                    .unwrap()
                    .commitment(),
            };
            assert_eq!(
                PqAddress::new(NetworkKind::Regtest, actual_lock),
                PqAddress::new(NetworkKind::Regtest, expected_lock),
            );
        }
    }

    /// `--value`, `--fee` and `--count` are bounded when parsed, before any work uses them.
    #[test]
    fn value_fee_and_count_are_bounded() {
        let parse = |extra: &[String]| {
            let base = ["pqnet-smoke", "--rpc", "http://127.0.0.1:1"].map(String::from);
            Args::try_parse_from(base.into_iter().chain(extra.iter().cloned()))
        };
        let args = |flags: &[&str]| flags.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let max = Output::max_allocation().to_string();
        parse(&args(&["--count", &max, "--fee", "0", "--value", "1"])).unwrap();
        let over = (Output::max_allocation() + 1).to_string();
        for bad in [
            args(&["--count", "0"]),
            args(&["--count", &over]),
            args(&["--count", &u32::MAX.to_string()]),
            args(&["--fee", "-1"]),
            args(&["--fee", &i64::MAX.to_string()]),
            args(&["--value", "0"]),
            args(&["--value", &i64::MAX.to_string()]),
        ] {
            assert!(parse(&bad).is_err(), "{bad:?} should be refused");
        }
    }

    /// NU8's branch ID 0x42e13092 comes from the NU8 deployment ZIP draft.
    #[test]
    fn preflight_needs_nu8_at_the_next_block() {
        let info = |next: &str| json!({ "blocks": 10, "consensus": { "nextblock": next } });
        check_nu8_next(&info("42e13092")).unwrap();
        assert!(check_nu8_next(&info("77190ad9")).is_err());
    }
}

/// Offline private-chain fixture. The controller submits signed rows over loopback.
fn private_batch(mut args: Args) -> Result<()> {
    use std::io::BufRead;
    ensure!(args.testnet && args.address_only, "use offline testnet mode");
    let key = PqKey::from_seed(args.seed, args.profile.into());
    let (body,lock)=key.single_key_lock()?;
    let miner=Address::from_script_hash(NetworkKind::Testnet,OP_TRUE_SCRIPT_HASH);
    for input in std::io::stdin().lock().lines() {
        let line=input?;
        let row:Value=serde_json::from_str(&line)?;
        let outpoint=parse_outpoint(row["outpoint"].as_str().ok_or_else(||eyre!("missing outpoint"))?)
            .map_err(|e|eyre!("{e}"))?;
        let tx=if let Some(path)=row["reserve"].as_str(){
            let signer=reserve::Signer::read(std::path::Path::new(path))?;
            let address=signer.address(NetworkKind::Testnet);
            let n:u32=field(&row,"count")?;
            ensure!((1..=4000).contains(&n),"bad batch size");
            let value:i64=field(&row,"amount")?;
            let fee=5000*i64::from(n+2);
            let change=value-args.value*i64::from(n)-fee;
            ensure!(change>0,"insufficient value");
            let mut tx=funding_tx(outpoint,change,args.value,n,fee,&Payee::Pq(lock),&address)?;
            signer.sign(&mut tx,Output::new(amount(value)?,address.script()))?;
            tx
        } else {
            let tier:i64=field(&row,"tier")?;
            ensure!((0..=500).contains(&tier),"tier out of range");
            let placeholder=single_key_unlock(&vec![0;ParameterSet::Bonsai.signature_bytes()],&body);
            let dummy=spend_tx(outpoint,args.value,0,&placeholder,&miner)?;
            let cost=dummy.zcash_serialize_to_vec()?.len().max(10000) as i64;
            args.fee=Some(conventional_fee(&dummy)+tier*((400*cost+9999)/10000));
            pq_spend(&key,&body,lock,outpoint,&args,&miner)?
        };
        let raw=tx.zcash_serialize_to_vec()?;
        println!("{}",json!({"txid":tx.hash().to_string(),"raw":hex::encode(&raw),"bytes":raw.len(),"fee":args.fee}));
    }
    Ok(())
}

/// Local benchmark fixture. Prints one funding transaction and `count` Bonsai spends of it.
///
/// Arguments: funding txid, output index, value in zats, spend count, key seed.
fn regtest_fixture() -> Result<()> {
    const COIN: i64 = 20_000;
    const SPEND_FEE: i64 = 4_000;
    let a: Vec<_> = std::env::args().collect();
    let prev = OutPoint { hash: a[1].parse()?, index: a[2].parse()? };
    let total: i64 = a[3].parse()?;
    let count: u32 = a[4].parse()?;
    let miner = Address::from_script_hash(NetworkKind::Regtest, OP_TRUE_SCRIPT_HASH);
    let key = PqKey::from_seed(a[5].parse()?, Profile::HighVolume.into());
    let (body, lock) = key.single_key_lock()?;
    let fee = 5_000 * i64::from(count + 2);
    let change = total - fee - COIN * i64::from(count);
    ensure!(change > 0, "coin too small: {total}");
    let fund = funding_tx(prev, change, COIN, count, fee, &Payee::Pq(lock), &miner)?;
    let hash = fund.hash();
    println!("{}", hex::encode(fund.zcash_serialize_to_vec()?));
    let make = |i: u32| -> Result<String> {
        let mut tx = spend_tx(OutPoint { hash, index: i + 1 }, COIN, SPEND_FEE, &[], &miner)?;
        let digest = tx
            .v7_pq_input_sighash(&[], &[PqOutput { value: amount(COIN)?, lock }], HashType::ALL, 0)
            .ok_or_else(|| eyre!("the spend has one PQ input"))?;
        let sig = key.sign(&digest.0, output::SIGNING_CONTEXT)?;
        if let Transaction::V7 { v7_fields, .. } = &mut tx {
            v7_fields.pq_inputs[0].unlock_script = Script::new(&single_key_unlock(&sig, &body));
        }
        Ok(hex::encode(tx.zcash_serialize_to_vec()?))
    };
    std::thread::scope(|s| -> Result<()> {
        let jobs: Vec<_> = (0..20)
            .map(|j| {
                let make = &make;
                s.spawn(move || (j..count).step_by(20).map(make).collect::<Result<Vec<_>>>())
            })
            .collect();
        for job in jobs {
            for line in job.join().map_err(|_| eyre!("a signing thread panicked"))?? {
                println!("{line}");
            }
        }
        Ok(())
    })
}

//! Test submitblock RPC method on Regtest.
//!
//! This test will get block templates via the `getblocktemplate` RPC method and submit them as new blocks
//! via the `submitblock` RPC method on Regtest.

use std::{sync::Arc, time::Duration};

use eyre::{eyre, Context, Result};
use tower::BoxError;

use zakura_chain::{
    amount::{Amount, NonNegative},
    block::{self, Block, Height},
    parameters::{testnet::ConfiguredActivationHeights, Network, NetworkKind, NetworkUpgrade},
    primitives::byte_array::increment_big_endian,
    serialization::{ZcashDeserializeInto, ZcashSerialize},
    transaction::{LockTime, Transaction},
    transparent::{self, Address, Input, OutPoint, Output, Script},
};
use zakura_node_services::rpc_client::{RpcError, RpcRequestClient};
use zakura_rpc::{
    client::{
        BlockProposalResponse, BlockTemplateResponse, BlockTemplateTimeSource,
        GetBlockchainInfoResponse, HexData, SubmitBlockResponse,
    },
    methods::GetBlockHashResponse,
    proposal_block_from_template,
    server::{self, OPENED_RPC_ENDPOINT_MSG},
};
use zakura_state::{
    constants::{min_pruning_retention, MAX_BLOCK_REORG_HEIGHT},
    PruningConfig, StorageMode, TransparentIndexesUnavailable,
};
use zakura_test::args;
use zakurad::components::mempool::config::Implementation;

use crate::common::{
    config::{os_assigned_rpc_port_config, read_listen_addr_from_logs, testdir},
    launch::{ZakuradTestDirExt, EXTENDED_LAUNCH_DELAY},
};

/// The early NU5 boundary used to cover pre-NU5 and NU5 block submissions.
const NU5_ACTIVATION_HEIGHT: u32 = 5;

/// Number of blocks submitted across the configured NU5 boundary.
const NUM_BLOCKS_TO_SUBMIT: usize = 10;

pub(crate) async fn submit_blocks_test() -> Result<()> {
    let _init_guard = zakura_test::init();

    let net = Network::new_regtest(
        ConfiguredActivationHeights {
            nu5: Some(NU5_ACTIVATION_HEIGHT),
            ..Default::default()
        }
        .into(),
    );
    let mut config = os_assigned_rpc_port_config(false, &net)?;
    config.mempool.debug_enable_at_height = Some(0);

    let mut zakurad = testdir()?
        .with_config(&mut config)?
        .spawn_child(args!["start"])?
        .with_timeout(EXTENDED_LAUNCH_DELAY);

    let rpc_address = read_listen_addr_from_logs(&mut zakurad, OPENED_RPC_ENDPOINT_MSG)?;
    zakurad.expect_stdout_line_matches("mempool activated")?;

    let client = RpcRequestClient::new(rpc_address);

    for _ in 1..=NUM_BLOCKS_TO_SUBMIT {
        let (mut block, height) = client.block_from_template(&net).await?;

        while !net.disable_pow()
            && zakura_consensus::difficulty_is_valid(&block.header, &net, &height, &block.hash())
                .is_err()
        {
            increment_big_endian(Arc::make_mut(&mut block.header).nonce.as_mut());
        }

        client.submit_block(block).await?;
    }

    zakurad.kill(false)?;

    let output = zakurad.wait_with_output()?;
    let output = output.assert_failure()?;

    output
        .assert_was_killed()
        .wrap_err("Possible port conflict. Are there other acceptance tests running?")
}

/// HASH160 of the one-byte redeem script `OP_TRUE`.
///
/// Coinbase outputs paid to this P2SH script can be spent with the unlock script
/// `[0x01, OP_TRUE]`, so the test needs no signing keys.
const OP_TRUE_SCRIPT_HASH: [u8; 20] = [
    0xda, 0x17, 0x45, 0xe9, 0xb5, 0x49, 0xbd, 0x0b, 0xfa, 0x1a, 0x56, 0x99, 0x71, 0xc7, 0x7e, 0xba,
    0x30, 0xcd, 0x5a, 0x4b,
];

/// The ZIP-317 conventional fee for a one-input, one-output transparent transaction.
const SPEND_FEE: i64 = 10_000;

/// The message every transparent index RPC returns on a node without those indexes.
const TRANSPARENT_INDEXES_UNAVAILABLE: &str =
    "transparent address and spender indexes are unavailable";

/// Seed the unchanged v29 chain encoding, then exercise migration through normal node startup.
pub(crate) async fn startup_upgrades_previous_database_test() -> Result<()> {
    let _init_guard = zakura_test::init();
    let net = Network::new_regtest(
        ConfiguredActivationHeights {
            nu5: Some(1),
            ..Default::default()
        }
        .into(),
    );
    let mut config = os_assigned_rpc_port_config(false, &net)?;
    config.state.ephemeral = false;
    config.state.storage_mode = StorageMode::Pruned(PruningConfig {
        tx_retention: min_pruning_retention(&net),
    });
    config.consensus.checkpoint_sync = false;
    let test_dir = testdir()?.with_config(&mut config)?;
    let mut seed_node = test_dir
        .spawn_child(args!["start"])?
        .with_timeout(EXTENDED_LAUNCH_DELAY);
    let seed_rpc = read_listen_addr_from_logs(&mut seed_node, OPENED_RPC_ENDPOINT_MSG)?;
    seed_node.expect_stdout_line_matches("mempool activated")?;
    let saved_block = RpcRequestClient::new(seed_rpc)
        .mine_proposed_block(&net)
        .await?;
    seed_node.kill(false)?;
    let mut output = seed_node.wait_with_output()?.assert_failure()?;
    output.assert_was_killed()?;
    let test_dir = output.dir.take().expect("the saved database is kept");
    let state_config = config.mirrored_state_config();
    let current_version = zakura_state::state_database_format_version_in_code();
    let previous_version = semver::Version::new(32, 0, 0);
    let kind = zakura_state::constants::STATE_DATABASE_KIND;
    let current_path = state_config.db_path(kind, current_version.major, &net);
    let previous_path = state_config.db_path(kind, previous_version.major, &net);
    {
        let mut state = zakura_state::FinalizedState::new(&state_config, &net)?;
        // The mined block is within the reorg window; finalize it to seed a nonzero saved tip.
        state.commit_finalized_direct(
            zakura_state::CheckpointVerifiedBlock::from(Arc::new(saved_block.clone())).into(),
            None,
            None,
            "startup upgrade test",
        )?;
        // v33 changes the version boundary, while retaining v32's chain row encodings.
        zakura_state::write_database_format_version_to_disk(
            &state_config,
            kind,
            current_version.major,
            &previous_version,
            &net,
        )
        .map_err(|error| eyre!("{error}"))?;
    }
    std::fs::create_dir_all(
        previous_path
            .parent()
            .expect("the database path has a version directory"),
    )?;
    std::fs::rename(&current_path, &previous_path)?;

    let mut zakurad = test_dir
        .spawn_child(args!["start"])?
        .with_timeout(EXTENDED_LAUNCH_DELAY);
    zakurad.expect_stdout_line_matches("loaded Zakura state cache.*finalized_tip_height=1")?;
    let rpc_address = read_listen_addr_from_logs(&mut zakurad, OPENED_RPC_ENDPOINT_MSG)?;
    zakurad.expect_stdout_line_matches("mempool activated")?;
    let client = RpcRequestClient::new(rpc_address);
    assert!(
        !previous_path.exists(),
        "startup reuses the previous database"
    );
    assert!(
        current_path.exists(),
        "startup opens the current version path"
    );
    assert_eq!(
        zakura_state::database_format_version_on_disk(
            &state_config,
            kind,
            current_version.major,
            &net,
        )
        .map_err(|error| eyre!("{error}"))?,
        Some(current_version),
        "startup completes the format upgrade before RPC opens"
    );
    assert_eq!(client.blockchain_info().await?.blocks(), Height(1));
    let saved_hash: GetBlockHashResponse = client
        .json_result_from_call("getblockhash", "[1]".to_owned())
        .await
        .map_err(|error| eyre!("{error}"))?;
    assert_eq!(saved_hash.hash(), saved_block.hash());
    let mined = client.mine_proposed_block(&net).await?;
    assert_eq!(mined.header.previous_block_hash, saved_block.hash());
    assert_eq!(client.blockchain_info().await?.blocks(), Height(2));

    zakurad.kill(false)?;
    zakurad
        .wait_with_output()?
        .assert_failure()?
        .assert_was_killed()?;
    Ok(())
}

/// Mines and spends on a pruned, checkpoint-syncing Regtest node, which creates a state database
/// without transparent address and spender indexes.
///
/// An indexed node first finalizes coinbase outputs, then restarts in pruned checkpoint mode
/// using the existing database. The node generates block templates, validates each as a proposal, and commits it with
/// `submitblock`. A mature coinbase output is spent through the mempool and mined, while a
/// double-spend, an immature coinbase spend, and a missing input are rejected. Every block is
/// above the Regtest checkpoint, so these commits are fully verified, and the spending blocks
/// are finalized in the state database. The node then restarts with checkpoint sync disabled,
/// keeps the same database, and mines another spend. Address index RPCs fail with an explicit
/// error throughout, and the offline database is checked after shutdown.
pub(crate) async fn pruned_checkpoint_sync_mining_without_transparent_indexes_test() -> Result<()> {
    let _init_guard = zakura_test::init();

    let net = Network::new_regtest(
        ConfiguredActivationHeights {
            nu5: Some(1),
            ..Default::default()
        }
        .into(),
    );
    let miner = Address::from_script_hash(NetworkKind::Regtest, OP_TRUE_SCRIPT_HASH);
    let maturity = transparent::MIN_TRANSPARENT_COINBASE_MATURITY;

    let mut config = os_assigned_rpc_port_config(false, &net)?;
    config.mempool.debug_enable_at_height = Some(0);
    config.mining.miner_address = Some(miner.to_string().parse()?);
    config.state.ephemeral = false;
    config.state.storage_mode = StorageMode::Pruned(PruningConfig {
        tx_retention: min_pruning_retention(&net),
    });
    // Restore every non-finalized block after the restart below.
    config.state.debug_skip_non_finalized_state_backup_task = true;
    config.consensus.checkpoint_sync = false;

    let mut zakurad = testdir()?
        .with_config(&mut config)?
        .spawn_child(args!["start"])?
        .with_timeout(EXTENDED_LAUNCH_DELAY);
    let cache_dir = config.state.cache_dir.clone();
    let rpc_address = read_listen_addr_from_logs(&mut zakurad, OPENED_RPC_ENDPOINT_MSG)?;
    zakurad.expect_stdout_line_matches("mempool activated")?;
    let client = RpcRequestClient::new(rpc_address);

    // Start with a complete indexed database and finalize at least the height 1 coinbase.
    let mut blocks = Vec::new();
    for _ in 0..maturity + MAX_BLOCK_REORG_HEIGHT {
        blocks.push(client.mine_proposed_block(&net).await?);
    }

    let indexed_tip = client.blockchain_info().await?.blocks();
    wait_for_reorg_window_finalized(config.mirrored_state_config(), &net, indexed_tip).await?;
    zakurad.kill(false)?;
    let mut output = zakurad.wait_with_output()?.assert_failure()?;
    output.assert_was_killed()?;
    let test_dir = output.dir.take().expect("the indexed database is kept");
    let first_skipped_height;
    {
        let state = zakura_state::FinalizedState::new(&config.mirrored_state_config(), &net)?;
        assert!(!state.db.skips_transparent_indexes());
        assert!(
            state.db.address_balance(&miner)?.is_some(),
            "the existing database has address index rows"
        );
        first_skipped_height = (state
            .db
            .finalized_tip_height()
            .expect("the indexed database has a finalized tip")
            + 1)
        .expect("the short test chain is below the maximum height");
    }
    config.consensus.checkpoint_sync = true;
    let mut zakurad = test_dir
        .replace_config(&mut config)?
        .spawn_child(args!["start"])?
        .with_timeout(EXTENDED_LAUNCH_DELAY);
    let rpc_address = read_listen_addr_from_logs(&mut zakurad, OPENED_RPC_ENDPOINT_MSG)?;
    zakurad.expect_stdout_line_matches("mempool activated")?;
    let client = RpcRequestClient::new(rpc_address);
    assert_eq!(
        client.blockchain_info().await?.blocks(),
        indexed_tip,
        "switching index writes off keeps the synced node and its backup"
    );

    let first_coinbase = op_true_coinbase_output(&blocks[0], &miner)?;
    let first_spend = spend_op_true_output(first_coinbase.0, first_coinbase.1, &miner)?;
    client.send_raw_transaction(&first_spend).await?;

    let spending_block = client.mine_proposed_block(&net).await?;
    assert!(
        spending_block
            .transactions
            .iter()
            .any(|transaction| transaction.hash() == first_spend.hash()),
        "the mined block includes the mature coinbase spend"
    );
    blocks.push(spending_block);

    // Invalid spends are rejected by the mempool's contextual checks.
    let double_spend = spend_op_true_output(first_coinbase.0, first_coinbase.1, &miner)
        .map(|transaction| with_extra_fee(transaction, 1))?;
    let immature = op_true_coinbase_output(blocks.last().expect("blocks were mined"), &miner)?;
    let immature_spend = spend_op_true_output(immature.0, immature.1, &miner)?;
    let missing_spend = spend_op_true_output(
        OutPoint {
            hash: zakura_chain::transaction::Hash([0xab; 32]),
            index: 0,
        },
        immature.1,
        &miner,
    )?;
    for (description, transaction) in [
        ("double-spend", double_spend),
        ("immature coinbase spend", immature_spend),
        ("missing input", missing_spend),
    ] {
        assert!(
            client.send_raw_transaction(&transaction).await.is_err(),
            "the {description} is rejected"
        );
    }

    // Mine past the reorg window, so the spending block is committed to the finalized state.
    for _ in 0..=MAX_BLOCK_REORG_HEIGHT {
        blocks.push(client.mine_proposed_block(&net).await?);
    }
    assert_transparent_index_rpcs_fail(&client, &miner).await?;

    let tip_before_restart = client.blockchain_info().await?.blocks();
    wait_for_reorg_window_finalized(config.mirrored_state_config(), &net, tip_before_restart)
        .await?;

    // Restart with checkpoint sync disabled. The node keeps the database without indexes.
    zakurad.kill(false)?;
    let mut output = zakurad.wait_with_output()?.assert_failure()?;
    output.assert_was_killed()?;
    let test_dir = output.dir.take().expect("the test directory is kept");

    config.consensus.checkpoint_sync = false;
    let mut zakurad = test_dir
        .replace_config(&mut config)?
        .spawn_child(args!["start"])?
        .with_timeout(EXTENDED_LAUNCH_DELAY);
    let rpc_address = read_listen_addr_from_logs(&mut zakurad, OPENED_RPC_ENDPOINT_MSG)?;
    zakurad.expect_stdout_line_matches("mempool activated")?;
    let client = RpcRequestClient::new(rpc_address);

    assert_eq!(
        client.blockchain_info().await?.blocks(),
        tip_before_restart,
        "the restarted node keeps its finalized and backed-up blocks"
    );

    let second_coinbase = op_true_coinbase_output(&blocks[1], &miner)?;
    let second_spend = spend_op_true_output(second_coinbase.0, second_coinbase.1, &miner)?;
    client.send_raw_transaction(&second_spend).await?;
    let spending_block = client.mine_proposed_block(&net).await?;
    assert!(
        spending_block
            .transactions
            .iter()
            .any(|transaction| transaction.hash() == second_spend.hash()),
        "the block mined after the restart includes the second spend"
    );
    for _ in 0..=MAX_BLOCK_REORG_HEIGHT {
        client.mine_proposed_block(&net).await?;
    }
    assert_transparent_index_rpcs_fail(&client, &miner).await?;
    let final_tip = client.blockchain_info().await?.blocks();
    wait_for_reorg_window_finalized(config.mirrored_state_config(), &net, final_tip).await?;

    zakurad.kill(false)?;
    let mut output = zakurad.wait_with_output()?.assert_failure()?;
    output.assert_was_killed()?;
    let test_dir = output.dir.take().expect("the test directory is kept");

    // Inspect the database offline.
    let major_version = zakura_state::state_database_format_version_in_code().major;
    let mut state_config = config.mirrored_state_config();
    state_config.cache_dir = cache_dir;
    assert!(state_config
        .db_path(
            zakura_state::constants::STATE_DATABASE_KIND,
            major_version,
            &net
        )
        .exists());

    let (_read_state, db, _sender) = zakura_state::init_read_only(state_config, &net)?;
    assert!(db.skips_transparent_indexes());
    assert_eq!(
        db.transparent_indexes_skipped_from(),
        Some(first_skipped_height)
    );
    assert!(db
        .finalized_tip_height()
        .is_some_and(|height| height.0 + MAX_BLOCK_REORG_HEIGHT >= final_tip.0));
    assert_eq!(
        db.address_balance(&miner),
        Err(TransparentIndexesUnavailable)
    );
    for (spend, spent) in [
        (&first_spend, first_coinbase.0),
        (&second_spend, second_coinbase.0),
    ] {
        assert!(db.utxo(&spent).is_none(), "the spent coinbase is gone");
        assert!(
            db.utxo(&OutPoint {
                hash: spend.hash(),
                index: 0
            })
            .is_some(),
            "the spend output is in the finalized UTXO set"
        );
    }

    drop(db);
    drop(test_dir);

    Ok(())
}

/// How long the node gets to finalize the blocks that left the reorg window.
const FINALIZATION_TIMEOUT: Duration = Duration::from_secs(60);

/// Waits until the running node has written every block more than [`MAX_BLOCK_REORG_HEIGHT`]
/// below `tip` to its finalized state on disk.
///
/// The state writer answers a block submission before it finalizes the block that falls out of
/// the reorg window, so the finalized tip on disk can still lag when the last `submitblock`
/// returns. This reads the node's database through a read-only secondary instance, which follows
/// the node's write-ahead log. Those writes survive the node being killed, so once this returns,
/// the database a later reader opens has at least the finalized tip the caller asked for.
pub(crate) async fn wait_for_reorg_window_finalized(
    state_config: zakura_state::Config,
    net: &Network,
    tip: Height,
) -> Result<()> {
    let target = Height(tip.0.saturating_sub(MAX_BLOCK_REORG_HEIGHT));
    let (_read_state, db, _sender) = zakura_state::init_read_only(state_config, net)?;
    let deadline = tokio::time::Instant::now() + FINALIZATION_TIMEOUT;
    loop {
        db.spawn_try_catch_up_with_primary().await?;
        let finalized = db.finalized_tip_height();
        if finalized.is_some_and(|height| height >= target) {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(eyre!(
                "the node's finalized tip on disk stayed at {finalized:?} for \
                 {FINALIZATION_TIMEOUT:?}, below {target:?}, the height it finalizes for best \
                 tip {tip:?}"
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Returns the outpoint and value of `block`'s coinbase output to `miner`.
fn op_true_coinbase_output(
    block: &Block,
    miner: &Address,
) -> Result<(OutPoint, Amount<NonNegative>)> {
    let coinbase = block
        .transactions
        .first()
        .ok_or_else(|| eyre!("blocks have a coinbase transaction"))?;
    let (index, output) = coinbase
        .outputs()
        .iter()
        .enumerate()
        .find(|(_, output)| output.lock_script == miner.script())
        .ok_or_else(|| eyre!("the coinbase pays the miner address"))?;

    Ok((
        OutPoint {
            hash: coinbase.hash(),
            index: u32::try_from(index)?,
        },
        output.value(),
    ))
}

/// Returns a v5 transaction that spends an `OP_TRUE` P2SH output back to `miner`.
fn spend_op_true_output(
    outpoint: OutPoint,
    value: Amount<NonNegative>,
    miner: &Address,
) -> Result<Transaction> {
    let value = (value - Amount::<NonNegative>::try_from(SPEND_FEE)?)?.constrain()?;

    Ok(Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs: vec![Input::PrevOut {
            outpoint,
            unlock_script: Script::new(&[0x01, 0x51]),
            sequence: u32::MAX,
        }],
        outputs: vec![Output::new(value, miner.script())],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    })
}

/// Returns `transaction` with its output reduced by `extra` zatoshis, so it has a different hash.
fn with_extra_fee(mut transaction: Transaction, extra: i64) -> Transaction {
    if let Transaction::V5 { outputs, .. } = &mut transaction {
        let value = (outputs[0].value() - Amount::<NonNegative>::try_from(extra).expect("valid"))
            .expect("the output covers the extra fee")
            .constrain()
            .expect("the output stays non-negative");
        outputs[0] = Output::new(value, outputs[0].lock_script.clone());
    }
    transaction
}

/// Checks that every transparent address index RPC returns the explicit unavailable error.
async fn assert_transparent_index_rpcs_fail(
    client: &RpcRequestClient,
    miner: &Address,
) -> Result<()> {
    let misc_error: i32 = server::error::LegacyCode::Misc.into();
    let addresses = format!(r#"[{{"addresses": ["{miner}"]}}]"#);

    for method in ["getaddressbalance", "getaddressutxos", "getaddresstxids"] {
        let response: serde_json::Value =
            serde_json::from_str(&client.text_from_call(method, addresses.clone()).await?)?;
        let error = response
            .get("error")
            .filter(|error| !error.is_null())
            .ok_or_else(|| eyre!("{method} returns a JSON-RPC error: {response}"))?;

        assert_eq!(
            error.get("code").and_then(serde_json::Value::as_i64),
            Some(i64::from(misc_error)),
            "{method} error code"
        );
        let message = error
            .get("message")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default();
        assert!(
            message.contains(TRANSPARENT_INDEXES_UNAVAILABLE),
            "{method} explains that the indexes are unavailable: {message}"
        );
    }

    Ok(())
}

#[allow(dead_code)]
pub trait MiningRpcMethods {
    async fn block_from_template(&self, net: &Network) -> Result<(Block, Height)>;
    async fn submit_block(&self, block: Block) -> Result<()>;
    async fn submit_block_response(&self, block: &Block) -> Result<SubmitBlockResponse>;
    async fn propose(&self, block: &Block) -> Result<BlockProposalResponse>;
    async fn get_block(&self, height: i32) -> Result<Option<Arc<Block>>, BoxError>;
    async fn generate(&self, num_blocks: u32) -> Result<Vec<block::Hash>>;
    async fn blockchain_info(&self) -> Result<GetBlockchainInfoResponse>;
    async fn mine_proposed_block(&self, net: &Network) -> Result<Block>;
    async fn send_raw_transaction(&self, transaction: &Transaction) -> Result<()>;
}

impl MiningRpcMethods for RpcRequestClient {
    async fn block_from_template(&self, net: &Network) -> Result<(Block, Height)> {
        let block_template: BlockTemplateResponse = self
            .json_result_from_call("getblocktemplate", "[]".to_string())
            .await
            .expect("response should be success output with a serialized `GetBlockTemplate`");

        Ok((
            proposal_block_from_template(&block_template, BlockTemplateTimeSource::default(), net)?,
            Height(block_template.height()),
        ))
    }

    async fn submit_block(&self, block: Block) -> Result<()> {
        match self.submit_block_response(&block).await? {
            SubmitBlockResponse::Accepted => Ok(()),
            SubmitBlockResponse::ErrorResponse(err) => {
                Err(eyre!("block submission failed: {err:?}"))
            }
        }
    }

    /// Submits `block` and returns the node's response, whether or not it accepts it.
    async fn submit_block_response(&self, block: &Block) -> Result<SubmitBlockResponse> {
        let block_data = hex::encode(block.zcash_serialize_to_vec()?);

        self.json_result_from_call("submitblock", format!(r#"["{block_data}"]"#))
            .await
            .map_err(|err| eyre!(err))
    }

    /// Checks `block` with `getblocktemplate` proposal mode.
    async fn propose(&self, block: &Block) -> Result<BlockProposalResponse> {
        let block_data = hex::encode(block.zcash_serialize_to_vec()?);

        self.json_result_from_call(
            "getblocktemplate",
            format!(r#"[{{"mode":"proposal","data":"{block_data}"}}]"#),
        )
        .await
        .map_err(|err| eyre!(err))
    }

    async fn get_block(&self, height: i32) -> Result<Option<Arc<Block>>, BoxError> {
        match self
            .json_result_from_call("getblock", format!(r#"["{height}", 0]"#))
            .await
        {
            Ok(HexData(raw_block)) => {
                let block = raw_block.zcash_deserialize_into::<Block>()?;
                Ok(Some(Arc::new(block)))
            }
            Err(err)
                if err.downcast_ref::<RpcError>().is_some_and(|err| {
                    let error: i32 = server::error::LegacyCode::InvalidParameter.into();
                    err.code == error
                }) =>
            {
                Ok(None)
            }
            Err(err) => Err(err),
        }
    }

    async fn generate(&self, num_blocks: u32) -> Result<Vec<block::Hash>> {
        self.json_result_from_call("generate", format!("[{num_blocks}]"))
            .await
            .map(|response: Vec<GetBlockHashResponse>| {
                response.into_iter().map(|rsp| rsp.hash()).collect()
            })
            .map_err(|err| eyre!(err))
    }

    async fn blockchain_info(&self) -> Result<GetBlockchainInfoResponse> {
        self.json_result_from_call("getblockchaininfo", "[]")
            .await
            .map_err(|err| eyre!(err))
    }

    /// Gets a block template, checks it with `getblocktemplate` proposal mode, then submits it.
    async fn mine_proposed_block(&self, net: &Network) -> Result<Block> {
        let (block, _height) = self.block_from_template(net).await?;

        let proposal = self.propose(&block).await?;
        if proposal != BlockProposalResponse::Valid {
            return Err(eyre!("block proposal was rejected: {proposal:?}"));
        }

        self.submit_block(block.clone()).await?;

        Ok(block)
    }

    async fn send_raw_transaction(&self, transaction: &Transaction) -> Result<()> {
        let transaction_data = hex::encode(transaction.zcash_serialize_to_vec()?);

        self.json_result_from_call::<serde_json::Value>(
            "sendrawtransaction",
            format!(r#"["{transaction_data}"]"#),
        )
        .await
        .map(|_| ())
        .map_err(|err| eyre!(err))
    }
}

/// Funds a post-quantum (PQ) output through RPC admission once NU8 activates PQ outputs,
/// spends it with a single-key PQ input, and mines both, on a node running the
/// `implementation` pool. Before NU8, and for an input of the wrong kind, the pool refuses
/// the transaction.
// The node's log is printed, so a failure here can be read from the test output.
#[allow(clippy::print_stdout)]
pub(crate) async fn pq_mempool_test(implementation: Implementation) -> Result<()> {
    use zakura_chain::{
        amount::NegativeAllowed,
        parameters::{
            subsidy::FundingStreamReceiver,
            testnet::{
                ConfiguredFundingStreamRecipient, ConfiguredFundingStreams,
                ConfiguredLockboxDisbursement, RegtestParameters,
            },
        },
        transaction::{
            v7::{V7Fields, ValueDeltas},
            HashType,
        },
        transparent::{PqAddress, PqInput, PqLock, PqOutput, PqParameters},
    };
    use zcash_transparent::pq::{output, single_key, ParameterSet};

    /// Pushes `bytes` with the shortest opcode that can carry them, which PQ inputs must
    /// use. The pushed values here are a signature and a script.
    fn push(bytes: &[u8]) -> Vec<u8> {
        let mut encoded = match bytes.len() {
            length @ 2..=0x4b => vec![u8::try_from(length).unwrap()],
            length @ 0x4c..=0xff => vec![0x4c, u8::try_from(length).unwrap()],
            length => {
                let mut prefix = vec![0x4d];
                prefix.extend(u16::try_from(length).unwrap().to_le_bytes());
                prefix
            }
        };
        encoded.extend(bytes);
        encoded
    }
    /// A v7 transaction with these legacy and PQ inputs and outputs, whose deltas say it
    /// pays `fee`. Its transparent delta counts legacy and PQ entries alike, so it is the
    /// fee for a transaction with no shielded parts.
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

    let _guard = zakura_test::init();
    let maturity = transparent::MIN_TRANSPARENT_COINBASE_MATURITY;
    // NU8, which activates v7 transactions and the PQ inputs and outputs they carry, activates
    // a few blocks after the first coinbase output matures, so the pool can refuse them first.
    let nu8 = Height(maturity + 4);
    let net = Network::new_regtest(RegtestParameters {
        activation_heights: ConfiguredActivationHeights {
            nu5: Some(1),
            nu8: Some(nu8.0),
            nu9: None,
            ..Default::default()
        },
        // NU8 is also this chain's NU6.1 activation block, whose coinbase pays a lockbox
        // disbursement out of that block's own lockbox deposit.
        funding_streams: Some(vec![ConfiguredFundingStreams {
            height_range: Some(nu8..Height(1_000)),
            recipients: Some(vec![ConfiguredFundingStreamRecipient {
                receiver: FundingStreamReceiver::Deferred,
                numerator: 1,
                addresses: None,
            }]),
        }]),
        lockbox_disbursements: Some(vec![ConfiguredLockboxDisbursement {
            address: "t2RnBRiqrN1nW4ecZs1Fj3WWjNdnSs4kiX8".to_string(),
            amount: Amount::new(1_000_000),
        }]),
        ..Default::default()
    });
    let miner = Address::from_script_hash(NetworkKind::Regtest, OP_TRUE_SCRIPT_HASH);
    let key = PqTestKey::new(1);
    let body = single_key::body(ParameterSet::Bonsai, &key.public_key())?;
    let lock = PqLock {
        parameters: PqParameters::Bonsai,
        commitment: *output::PqOutput::committing_to(ParameterSet::Bonsai, &body)?.commitment(),
    };
    let mut config = os_assigned_rpc_port_config(false, &net)?;
    config.mempool.debug_enable_at_height = Some(0);
    config.mempool.implementation = implementation;
    config.mining.miner_address = Some(miner.to_string().parse()?);
    config.consensus.checkpoint_sync = false;
    config.network.initial_testnet_peers.clear();
    config.network.cache_dir = false.into();
    // Writing and reading TOML is part of starting this real node.
    let mut node = testdir()?
        .with_config(&mut config)?
        .spawn_child(args!["start"])?
        .with_timeout(EXTENDED_LAUNCH_DELAY);
    let rpc = read_listen_addr_from_logs(&mut node, OPENED_RPC_ENDPOINT_MSG)?;
    // The core publishes its active snapshot after it starts activation.
    node.expect_stdout_line_matches("mempool activated")?;
    // Keep child pipes drained while RPC work runs; a full log pipe can stall a node.
    let mut log_readers = Vec::new();
    for output in [node.stdout.take(), node.stderr.take()]
        .into_iter()
        .flatten()
    {
        log_readers.push(std::thread::spawn(move || {
            for line in output {
                println!("node A: {}", line.expect("read node log"));
            }
        }));
    }
    let client = RpcRequestClient::new(rpc);
    let mut matured = Vec::new();
    for _ in 0..maturity {
        matured.push(client.mine_proposed_block(&net).await?);
    }

    // Fund a PQ output from a matured coinbase output, paying the rest back as change.
    let (outpoint, value) = op_true_coinbase_output(&matured[0], &miner)?;
    let fee: i64 = 100_000;
    let pq_value: i64 = 10_000_000;
    let change = i64::from(value) - pq_value - fee;
    let funding = v7(
        vec![Input::PrevOut {
            outpoint,
            unlock_script: Script::new(&[0x01, 0x51]),
            sequence: u32::MAX,
        }],
        vec![Output::new(change.try_into()?, miner.script())],
        Vec::new(),
        vec![PqOutput {
            value: pq_value.try_into()?,
            lock,
        }],
        fee,
    )?;

    // The next block is the last block before NU8, so the pool refuses the v7 funding with
    // its PQ output.
    while client.mine_proposed_block(&net).await?.coinbase_height() < Some(Height(nu8.0 - 2)) {}
    let refusal = client
        .send_raw_transaction(&funding)
        .await
        .expect_err("v7 transactions and PQ outputs are refused before NU8");
    let wrong_branch =
        zakura_consensus::error::TransactionError::WrongConsensusBranchId.to_string();
    assert!(refusal.to_string().contains(&wrong_branch), "{refusal}");
    client.mine_proposed_block(&net).await?;
    client.send_raw_transaction(&funding).await?;

    // The unmined funding transaction creates legacy change at 0 and a PQ
    // output at 1. Neither input kind can refer to an output at 2.
    let nonexistent = OutPoint {
        hash: funding.hash(),
        index: 2,
    };
    let legacy = Input::PrevOut {
        outpoint: nonexistent,
        unlock_script: Script::new(&[0x01, 0x51]),
        sequence: u32::MAX,
    };
    let pq = PqInput {
        outpoint: nonexistent,
        sequence: u32::MAX,
        unlock_script: Script::new(&[]),
    };
    for (inputs, pq_inputs) in [(vec![legacy], vec![]), (vec![], vec![pq])] {
        let invalid = v7(
            inputs,
            vec![Output::new((pq_value - fee).try_into()?, miner.script())],
            pq_inputs,
            vec![],
            fee,
        )?;
        let error = tokio::time::timeout(
            Duration::from_secs(4),
            client.send_raw_transaction(&invalid),
        )
        .await?
        .expect_err("the pooled parent has no third output")
        .to_string();
        assert!(
            error.starts_with("-25:") && error.contains("output never existed"),
            "{error}"
        );
    }

    let block = client.mine_proposed_block(&net).await?;
    assert!(block
        .transactions
        .iter()
        .any(|tx| tx.hash() == funding.hash()));
    assert_pq_rpc_bytes(&client, &funding).await?;

    // The PQ coin's outpoint follows the funding transaction's legacy outputs.
    let pq_outpoint = OutPoint {
        hash: funding.hash(),
        index: u32::try_from(funding.outputs().len())?,
    };

    // The address RPCs find the mined coin by its PQ address.
    let funded_height = block
        .coinbase_height()
        .ok_or_else(|| eyre!("mined blocks have a coinbase height"))?;
    let pq_address = PqAddress::new(NetworkKind::Regtest, lock).to_string();
    assert!(pq_address.starts_with("turegtest1"));
    let address_call = |method: &'static str, addresses: Vec<String>| {
        let client = &client;
        async move {
            let addresses = serde_json::json!([{ "addresses": addresses }]);
            client
                .json_result_from_call::<serde_json::Value>(method, addresses.to_string())
                .await
                .map_err(|e| eyre!(e))
        }
    };
    assert_eq!(
        address_call("getaddressutxos", vec![pq_address.clone()]).await?,
        serde_json::json!([{
            "address": pq_address,
            "txid": funding.hash().to_string(),
            "outputIndex": pq_outpoint.index,
            "script": "",
            "satoshis": pq_value,
            "height": funded_height.0,
        }]),
        "getaddressutxos returns the mined PQ coin"
    );
    assert_eq!(
        address_call("getaddressbalance", vec![pq_address.clone()]).await?,
        serde_json::json!({ "balance": pq_value, "received": pq_value }),
        "getaddressbalance counts the mined PQ coin"
    );

    // A request that names both kinds sums them.
    let miner_balance = address_call("getaddressbalance", vec![miner.to_string()]).await?;
    let both_balance = address_call(
        "getaddressbalance",
        vec![miner.to_string(), pq_address.clone()],
    )
    .await?;
    for field in ["balance", "received"] {
        assert_eq!(
            both_balance[field].as_i64(),
            miner_balance[field].as_i64().map(|value| value + pq_value),
            "getaddressbalance adds the PQ coin to the miner's {field}"
        );
    }

    // A legacy input may not spend the PQ coin.
    let wrong_kind = v7(
        vec![Input::PrevOut {
            outpoint: pq_outpoint,
            unlock_script: Script::new(&[0x01, 0x51]),
            sequence: u32::MAX,
        }],
        vec![Output::new((pq_value - fee).try_into()?, miner.script())],
        Vec::new(),
        Vec::new(),
        fee,
    )?;
    assert!(
        client.send_raw_transaction(&wrong_kind).await.is_err(),
        "a legacy input cannot spend a PQ coin"
    );

    // Spend the PQ coin with a single-key PQ input.
    let spent = PqOutput {
        value: pq_value.try_into()?,
        lock,
    };
    let mut spend = v7(
        Vec::new(),
        vec![Output::new((pq_value - fee).try_into()?, miner.script())],
        vec![PqInput {
            outpoint: pq_outpoint,
            sequence: u32::MAX,
            unlock_script: Script::new(&[]),
        }],
        Vec::new(),
        fee,
    )?;
    let digest = spend
        .v7_pq_input_sighash(&[], &[spent], HashType::ALL, 0)
        .ok_or_else(|| eyre!("the PQ input has a signature digest"))?;
    let signature = key.sign(&digest.0, output::SIGNING_CONTEXT);
    let mut unlock = push(&signature);
    unlock.extend(push(&body.0));
    if let Transaction::V7 { v7_fields, .. } = &mut spend {
        v7_fields.pq_inputs[0].unlock_script = Script::new(&unlock);
    }
    client.send_raw_transaction(&spend).await?;
    let block = client.mine_proposed_block(&net).await?;
    assert!(block
        .transactions
        .iter()
        .any(|tx| tx.hash() == spend.hash()));
    assert_pq_rpc_bytes(&client, &spend).await?;

    // The spend removes the coin from the index and adds the spending transaction.
    assert_eq!(
        address_call("getaddressutxos", vec![pq_address.clone()]).await?,
        serde_json::json!([]),
        "getaddressutxos omits spent PQ coins"
    );
    assert_eq!(
        address_call("getaddressbalance", vec![pq_address.clone()]).await?,
        serde_json::json!({ "balance": 0, "received": pq_value }),
        "getaddressbalance keeps the received total after the spend"
    );
    assert_eq!(
        address_call("getaddresstxids", vec![pq_address]).await?,
        serde_json::json!([funding.hash().to_string(), spend.hash().to_string()]),
        "getaddresstxids returns the receive and the spend in chain order"
    );

    // A spent input can be rejected before the transaction enters either queue.
    let legacy_spend = |outpoint: OutPoint, value: i64| {
        v7(
            vec![Input::PrevOut {
                outpoint,
                unlock_script: Script::new(&[0x01, 0x51]),
                sequence: u32::MAX,
            }],
            vec![Output::new((value - fee).try_into()?, miner.script())],
            Vec::new(),
            Vec::new(),
            fee,
        )
    };
    let pq_double_spend = v7(
        Vec::new(),
        vec![Output::new(
            (pq_value - 2 * fee).try_into()?,
            miner.script(),
        )],
        vec![PqInput {
            outpoint: pq_outpoint,
            sequence: u32::MAX,
            unlock_script: Script::new(&[]),
        }],
        Vec::new(),
        2 * fee,
    )?;
    let (parent_input, parent_value) = op_true_coinbase_output(&matured[1], &miner)?;
    let parent = legacy_spend(parent_input, i64::from(parent_value))?;
    let recipient = Address::from_script_hash(NetworkKind::Regtest, [42; 20]);
    let amount = 1_000_000i64;
    let pay = |outpoint: OutPoint, value: i64| {
        v7(
            vec![Input::PrevOut {
                outpoint,
                unlock_script: Script::new(&[0x01, 0x51]),
                sequence: u32::MAX,
            }],
            vec![
                Output::new(amount.try_into()?, recipient.script()),
                Output::new((value - amount - fee).try_into()?, miner.script()),
            ],
            Vec::new(),
            Vec::new(),
            fee,
        )
    };
    let child = pay(
        OutPoint {
            hash: parent.hash(),
            index: 0,
        },
        i64::from(parent_value) - fee,
    )?;
    let (other, other_value) = op_true_coinbase_output(&matured[2], &miner)?;
    let retry = pay(other, i64::from(other_value))?;
    let before = address_call("getaddressbalance", vec![recipient.to_string()]).await?;
    assert_eq!(before["balance"], 0);
    let at_once = Duration::from_secs(4);
    let spent = "a transparent input is already spent in the best chain";
    for (transaction, reason, limit) in [
        (legacy_spend(outpoint, i64::from(value))?, spent, at_once),
        (pq_double_spend, spent, at_once),
        // A mined transaction spent its own inputs, so the mempool answers.
        (spend.clone(), "committed to the best chain", at_once),
    ] {
        let sent = std::time::Instant::now();
        let rejection = client
            .send_raw_transaction(&transaction)
            .await
            .expect_err("the transaction can't be mined")
            .to_string();
        let elapsed = sent.elapsed();
        println!("took {elapsed:?}: {rejection}");
        assert!(rejection.contains(reason), "{rejection}");
        assert!(elapsed < limit, "took {elapsed:?}: {rejection}");
    }

    // A wallet might pay again from a different coin after an explicit rejection.
    // Once the parent arrives, only the replacement should pay the recipient.
    let sent = std::time::Instant::now();
    let rejection =
        tokio::time::timeout(Duration::from_secs(20), client.send_raw_transaction(&child))
            .await?
            .expect_err("the missing parent should cause cancellation")
            .to_string();
    assert!(
        rejection.starts_with("-25: verification cancelled"),
        "{rejection}"
    );
    assert!(sent.elapsed() >= Duration::from_secs(7));
    client.send_raw_transaction(&retry).await?;
    client.send_raw_transaction(&parent).await?;

    let block = client.mine_proposed_block(&net).await?;
    let mined = |tx: &Transaction| {
        block
            .transactions
            .iter()
            .any(|item| item.hash() == tx.hash())
    };
    assert!(mined(&parent));
    assert!(mined(&retry));
    assert!(!mined(&child));
    let remaining: Vec<String> = client
        .json_result_from_call("getrawmempool", "[]")
        .await
        .map_err(|e| eyre!(e))?;
    assert!(!remaining.contains(&child.hash().to_string()));
    let after = address_call("getaddressbalance", vec![recipient.to_string()]).await?;
    assert_eq!(after["received"], amount);

    // A parent that arrives inside the wait lets its child in. The node holds
    // the child's answer until then, so the wallet hears of the acceptance.
    let (late_input, late_value) = op_true_coinbase_output(&matured[3], &miner)?;
    let late_parent = legacy_spend(late_input, i64::from(late_value))?;
    let waiting_child = pay(
        OutPoint {
            hash: late_parent.hash(),
            index: 0,
        },
        i64::from(late_value) - fee,
    )?;
    let parent_delay = Duration::from_secs(2);
    let sent = std::time::Instant::now();
    let (accepted, parent_sent) = tokio::join!(
        tokio::time::timeout(
            Duration::from_secs(20),
            client.send_raw_transaction(&waiting_child),
        ),
        async {
            tokio::time::sleep(parent_delay).await;
            client.send_raw_transaction(&late_parent).await
        },
    );
    parent_sent?;
    accepted??;
    assert!(
        sent.elapsed() >= parent_delay,
        "the child can't be accepted before its parent is sent"
    );

    let block = client.mine_proposed_block(&net).await?;
    for transaction in [&late_parent, &waiting_child] {
        assert!(block
            .transactions
            .iter()
            .any(|item| item.hash() == transaction.hash()));
    }
    let after = address_call("getaddressbalance", vec![recipient.to_string()]).await?;
    assert_eq!(after["received"], 2 * amount);

    node.kill(false)?;
    node.wait_with_output()?
        .assert_failure()?
        .assert_was_killed()?;
    for reader in log_readers {
        reader.join().expect("node log reader finished");
    }
    Ok(())
}

/// A signing key of the one post-quantum parameter set.
struct PqTestKey(zcash_transparent::pq::bonsai::SigningKey);

impl PqTestKey {
    fn new(seed: u8) -> Self {
        use zcash_transparent::pq::bonsai;
        Self(bonsai::SigningKey::from_seed(
            bonsai::KeyMode::Regular,
            &[seed; bonsai::SEED_BYTES],
        ))
    }
    fn public_key(&self) -> Vec<u8> {
        self.0.public_key().to_vec()
    }
    fn sign(&self, message: &[u8], context: &[u8]) -> Vec<u8> {
        self.0.sign(message, context).unwrap()
    }
}

/// Checks the full serialized transaction, because its v7 transaction ID excludes authorization.
async fn assert_pq_rpc_bytes(client: &RpcRequestClient, transaction: &Transaction) -> Result<()> {
    let raw: HexData = client
        .json_result_from_call(
            "getrawtransaction",
            format!(r#"["{}", 0]"#, transaction.hash()),
        )
        .await
        .map_err(|e| eyre!(e))?;
    assert_eq!(
        raw.0,
        transaction.zcash_serialize_to_vec()?,
        "RPC preserves complete authorization bytes"
    );
    let decoded: Transaction = raw.0.as_slice().zcash_deserialize_into()?;
    assert_eq!(decoded, *transaction);
    Ok(())
}

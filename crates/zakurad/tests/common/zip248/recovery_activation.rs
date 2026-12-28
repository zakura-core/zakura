//! Regtest coverage of ordinary spends and withdrawals across recovery activation.

use std::sync::Arc;

use eyre::{eyre, Result};

use zakura_chain::{
    block::Height,
    parameters::{
        testnet::{self, ConfiguredActivationHeights},
        Network,
    },
    serialization::ZcashDeserializeInto,
    transaction::{v7::PqShieldedOperation, Transaction},
};
use zakura_rpc::client::{BlockProposalResponse, SubmitBlockErrorResponse, SubmitBlockResponse};
use zakurad::components::mempool::MempoolError;

use super::super::{config::testdir, regtest::MiningRpcMethods};
use super::{
    node_config, regtest_parameters, template_block_with, template_block_with_coinbase, wallet,
    Node, TEST_TIMEOUT,
};

/// The height at which recovery activates.
const ACTIVATION: Height = Height(4);

/// The same Orchard spend is valid in the last block before recovery activates, and refused in the
/// next one, by the mempool and in a block.
pub(crate) async fn recovery_activation_ends_orchard_spends_test() -> Result<()> {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        let net = recovering_regtest(None)?;
        let node = Node::start(testdir()?, node_config(&net)?).await?;

        let (coinbase, note) = wallet::orchard_coinbase()?;
        let block = template_block_with_coinbase(&node.template().await?, &net, |tx| {
            *tx = coinbase;
            Ok(())
        })?;
        node.rpc.submit_block(block).await?;
        node.rpc.generate(1).await?;

        // The next block is the last one before activation.
        let last_height = Height(ACTIVATION.0 - 1);
        let spend = wallet::move_from_orchard_to_ironwood(&net, last_height, &note)?;
        let last_block = template_block_with(&node.template().await?, &net, |_| Ok(()))?;

        node.rpc.send_raw_transaction(&spend).await?;
        let template = node.template().await?;
        assert_eq!(template.height(), last_height.0);
        assert!(
            template
                .transactions()
                .iter()
                .any(|tx| tx.hash() == spend.hash()),
            "the template includes the spend below activation",
        );
        let response = node
            .rpc
            .propose(&template_block_with(&template, &net, |_| Ok(()))?)
            .await?;
        assert!(
            matches!(response, BlockProposalResponse::Valid),
            "a block with the spend is valid below activation: {response:?}",
        );

        // Leave the spend in the mempool, and mine a block without it.
        node.rpc.submit_block(last_block).await?;
        node.wait_until(|node| async move {
            let mempool = node.call("getrawmempool", "[]".to_owned()).await?;
            Ok(mempool.as_array().is_some_and(Vec::is_empty))
        })
        .await
        .map_err(|error| eyre!("the mempool drops the spend: {error}"))?;

        // A tip reset empties the mempool before it finishes rechecking the old spend.
        // Retry only while that same spend is still queued for verification.
        node.wait_until(|node| {
            let spend = &spend;
            async move {
                let message = node.send_rejected(spend).await?;
                if message == MempoolError::AlreadyQueued.to_string() {
                    return Ok(false);
                }
                assert!(
                    message.contains("only recovery can spend Orchard notes now"),
                    "the mempool refuses the spend from activation on: {message}",
                );
                Ok(true)
            }
        })
        .await
        .map_err(|error| eyre!("waiting for the Orchard spend to finish revalidation: {error}"))?;

        let template = node.template().await?;
        assert_eq!(template.height(), ACTIVATION.0);
        let block = template_block_with(&template, &net, |transactions| {
            transactions.push(Arc::new(spend));
            Ok(())
        })?;
        let response = node.rpc.propose(&block).await?;
        assert!(
            matches!(&response, BlockProposalResponse::Rejected(reason)
                if reason.contains("orchardafterrecoveryactivation")),
            "a block with the spend is refused at activation: {response:?}",
        );
        assert_eq!(
            node.rpc.submit_block_response(&block).await?,
            SubmitBlockResponse::ErrorResponse(SubmitBlockErrorResponse::Rejected),
        );

        // The chain goes on without Orchard transactions.
        node.rpc.generate(2).await?;

        node.stop()?;
        Ok(())
    })
    .await?
}

async fn sapling_balance(node: &Node) -> Result<u64> {
    let info = node.call("getblockchaininfo", "[]".to_owned()).await?;
    info["valuePools"]
        .as_array()
        .and_then(|pools| pools.iter().find(|pool| pool["id"] == "sapling"))
        .and_then(|pool| pool["chainValueZat"].as_u64())
        .ok_or_else(|| eyre!("missing Sapling pool balance"))
}

/// Exercise unpinned Sapling recovery through the mempool, block template and block verifier.
pub(crate) async fn sapling_withdrawal_test() -> Result<()> {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        let net = recovering_regtest(Some(ACTIVATION.0))?;
        let mut config = node_config(&net)?;
        config.state.recovery_trees = true;
        let node = Node::start(testdir()?, config).await?;

        // Common's NU6.2 coinbase builder pays the two notes from its v7/tests/sapling_recovery.rs
        // in order. Both pay 100,000 zatoshis to the default address of hardened child 1 of
        // [9; 32], with ZIP 212 seeds [1; 32] and [2; 32]. The rest pays the Regtest miner
        // and the lockbox disbursement. Recording it keeps proving parameters out of this test.
        //
        // To record it again, build that coinbase for height 1 of `recovering_regtest` and write
        // it to `sapling_coinbase.txt` in hex. The withdrawal in `sapling-paid.bin` spends both of
        // the two notes against the root of exactly this tree, so a coinbase with other notes
        // needs a new withdrawal too.
        let block = template_block_with_coinbase(&node.template().await?, &net, |tx| {
            *tx = hex::decode(include_str!("sapling_coinbase.txt").trim())?
                .as_slice()
                .zcash_deserialize_into()?;
            Ok(())
        })?;
        let funding_hash = block.hash();
        node.rpc.submit_block(block).await?;
        node.rpc.generate(ACTIVATION.0 - 2).await?;
        assert_eq!(sapling_balance(&node).await?, 200_000);

        // Let admission reconstruct the root before any RPC can populate the cache.
        let withdrawal: Transaction =
            include_bytes!("../../../../zakura-chain/src/transaction/v7/tests/sapling-paid.bin")
                .as_slice()
                .zcash_deserialize_into()?;
        let (block, fees) = node.mine_with(&net, &[&withdrawal]).await?;
        assert_eq!(block.coinbase_height(), Some(ACTIVATION));
        assert_eq!(fees, 56_000);
        assert_eq!(sapling_balance(&node).await?, 0);
        assert_eq!(u64::from(withdrawal.pq_outputs()[0].value), 144_000);

        let PqShieldedOperation::SaplingWithdrawal(payment) =
            withdrawal.checked_pq_shielded()?.unwrap().operation()
        else {
            panic!("expected a Sapling withdrawal")
        };
        let params = format!(r#"["{}"]"#, ACTIVATION.0 - 1);
        let trees = node.call("z_getrecoverytreestate", params.clone()).await?;
        assert_eq!(trees["sapling"]["size"], 2);
        assert_eq!(trees["sapling"]["root"], hex::encode(payment.anchor()));

        // The withdrawal pays Common's single-key Bonsai test address with seed [8; 32].
        let spend = super::shared::spend_first_pq_output(&withdrawal, 7)?;
        node.mine_with(&net, &[&spend]).await?;
        let recipient = super::Coin::of(&spend, 0)?.outpoint;
        assert!(!node.tx_out(recipient).await?.is_null());

        // Replace the funding block and its descendants with a chain without Sapling notes.
        node.call("invalidateblock", format!(r#"["{funding_hash}"]"#))
            .await?;
        node.rpc.generate(ACTIVATION.0 - 1).await?;
        assert!(node.tx_out(recipient).await?.is_null());
        assert_eq!(sapling_balance(&node).await?, 0);

        // Keep the valid coinbase and withdrawal, changing only the parent and header
        // commitments. Check the block before an RPC can refresh the cached Sapling root.
        let proposal = template_block_with(&node.template().await?, &net, |transactions| {
            transactions.clone_from(&block.transactions);
            Ok(())
        })?;
        let response = node.rpc.propose(&proposal).await?;
        assert!(
            matches!(&response, BlockProposalResponse::Rejected(reason)
                if reason.contains("invalidrecoveryspend")),
            "a withdrawal from the other branch must fail the parent check: {response:?}"
        );
        let reason = node.send_rejected(&withdrawal).await?;
        assert!(
            reason.contains(
                "invalid recovery spend on the parent chain: \
                 the anchor is not a valid root of the sapling recovery tree"
            ),
            "{reason}"
        );

        let replacement = node.call("z_getrecoverytreestate", params).await?;
        assert_ne!(replacement["hash"], trees["hash"]);
        assert_eq!(replacement["sapling"]["size"], 0);
        assert!(replacement["sapling"].get("root").is_none());

        node.stop()?;
        Ok(())
    })
    .await?
}

/// Regtest with Orchard from height 1, Ironwood from height 2, and recovery from [`ACTIVATION`].
fn recovering_regtest(nu9: Option<u32>) -> Result<Network> {
    testnet::Parameters::new_regtest(regtest_parameters(ConfiguredActivationHeights {
        nu6_2: Some(1),
        nu6_3: Some(2),
        nu9,
        ..Default::default()
    }))?
    .with_recovery_activation_height(ACTIVATION)
    .map(Network::new_configured_testnet)
    .ok_or_else(|| eyre!("recovery can activate on Regtest"))
}

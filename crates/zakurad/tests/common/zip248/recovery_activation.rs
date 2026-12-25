//! Regtest coverage of the end of ordinary Orchard transactions when post-quantum recovery activates.

use std::sync::Arc;

use eyre::{eyre, Result};

use zakura_chain::{
    block::Height,
    parameters::{
        testnet::{self, ConfiguredActivationHeights},
        Network,
    },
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
        let net = recovering_regtest()?;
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

/// Regtest with Orchard from height 1, Ironwood from height 2, and recovery from [`ACTIVATION`].
fn recovering_regtest() -> Result<Network> {
    testnet::Parameters::new_regtest(regtest_parameters(ConfiguredActivationHeights {
        nu6_2: Some(1),
        nu6_3: Some(2),
        ..Default::default()
    }))?
    .with_recovery_activation_height(ACTIVATION)
    .map(Network::new_configured_testnet)
    .ok_or_else(|| eyre!("recovery can activate on Regtest"))
}

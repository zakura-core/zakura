//! A node whose state lacks genesis fetches it with `GetBlocks { start_height: 0, count: 1 }`.

use super::*;
use zakura_chain::block::genesis::regtest_genesis_block;
use zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES;

/// Generous for a request that needs one claim poll.
const GENESIS_REQUEST_WAIT: Duration = Duration::from_secs(5);

/// A reactor whose peer routines serve `fetch`, with a service attached to it.
fn spawn_genesis_fetch_service(
    fetch: GenesisFetch,
) -> (BlockSyncService, tokio::task::JoinHandle<()>) {
    let config = ZakuraBlockSyncConfig::default();
    let (_tip_tx, tip_rx) = genesis_tip_channel();
    let (handle, _actions, reactor_task) =
        spawn_block_sync_reactor(genesis_startup(tip_rx, config.clone()).with_genesis_fetch(fetch))
            .expect("valid block-sync config");
    let service = BlockSyncService::new_with_handle_for_test(config, handle);
    (service, reactor_task)
}

/// The status of a peer that serves only genesis.
fn genesis_status(genesis_hash: block::Hash) -> BlockSyncStatus {
    BlockSyncStatus {
        servable_low: block::Height(0),
        servable_high: block::Height(0),
        tip_hash: genesis_hash,
        ..ZakuraBlockSyncConfig::default().initial_status()
    }
}

/// Read `outbound` until the node requests genesis, skipping `Status` refreshes.
async fn expect_genesis_request(outbound: &mut FramedRecv) {
    let request = tokio::time::timeout(GENESIS_REQUEST_WAIT, async {
        loop {
            let frame = outbound.recv().await.expect("outbound channel is live");
            match BlockSyncMessage::decode_frame(frame).expect("outbound frame decodes") {
                BlockSyncMessage::Status(_) => {}
                message => return message,
            }
        }
    })
    .await
    .expect("the node requests genesis");
    assert_eq!(
        request,
        BlockSyncMessage::GetBlocks {
            start_height: block::Height(0),
            count: 1,
        }
    );
}

/// Answer a genesis request with `block` and the range's ending.
async fn serve(inbound: &FramedSend, block: Arc<block::Block>) {
    for message in [
        BlockSyncMessage::Block(block),
        BlockSyncMessage::BlocksDone {
            start_height: block::Height(0),
            returned: 1,
        },
    ] {
        inbound
            .send(message.encode_frame().expect("message encodes"))
            .await
            .expect("frame queues");
    }
}

#[tokio::test]
async fn a_node_without_genesis_fetches_it_from_a_native_peer() {
    let genesis = mainnet_block(&BLOCK_MAINNET_GENESIS_BYTES);
    let fetch = GenesisFetch::new(genesis.hash());
    let waiting = tokio::spawn({
        let fetch = fetch.clone();
        async move { fetch.fetch().await }
    });
    let (service, reactor_task) = spawn_genesis_fetch_service(fetch);
    let (_actions_tx, mut actions) = mpsc::channel(1);

    let (_peer, inbound, mut outbound) =
        connect_peer_with_status_message(&service, &mut actions, 1, genesis_status(genesis.hash()))
            .await;
    expect_genesis_request(&mut outbound).await;
    serve(&inbound, genesis.clone()).await;

    let fetched = tokio::time::timeout(GENESIS_REQUEST_WAIT, waiting)
        .await
        .expect("the fetch completes")
        .expect("the waiting task does not panic");
    assert_eq!(fetched, genesis);
    reactor_task.abort();
}

#[tokio::test]
async fn a_wrong_genesis_is_refused_and_another_peer_serves_the_real_one() {
    let genesis = mainnet_block(&BLOCK_MAINNET_GENESIS_BYTES);
    let fetch = GenesisFetch::new(genesis.hash());
    let waiting = tokio::spawn({
        let fetch = fetch.clone();
        async move { fetch.fetch().await }
    });
    let (service, reactor_task) = spawn_genesis_fetch_service(fetch);
    let (_actions_tx, mut actions) = mpsc::channel(1);

    let (_liar, liar_inbound, mut liar_outbound) =
        connect_peer_with_status_message(&service, &mut actions, 1, genesis_status(genesis.hash()))
            .await;
    expect_genesis_request(&mut liar_outbound).await;
    let (_honest, honest_inbound, mut honest_outbound) =
        connect_peer_with_status_message(&service, &mut actions, 2, genesis_status(genesis.hash()))
            .await;

    // A different network's genesis has a valid coinbase height and Merkle
    // root, so only the expected hash refuses it.
    serve(&liar_inbound, regtest_genesis_block()).await;
    expect_genesis_request(&mut honest_outbound).await;
    serve(&honest_inbound, genesis.clone()).await;

    let fetched = tokio::time::timeout(GENESIS_REQUEST_WAIT, waiting)
        .await
        .expect("the fetch completes")
        .expect("the waiting task does not panic");
    assert_eq!(fetched, genesis, "only the expected genesis is delivered");
    reactor_task.abort();
}

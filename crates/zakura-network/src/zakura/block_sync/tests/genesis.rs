//! A node whose state lacks genesis fetches it with `GetBlocks { start_height: 0, count: 1 }`.

use super::*;
use zakura_chain::block::genesis::regtest_genesis_block;
use zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES;

/// Generous for a request that follows a peer's `Status` at once.
const GENESIS_REQUEST_WAIT: Duration = Duration::from_secs(5);

/// A reactor whose peer routines serve `fetch`, with a service attached to it.
fn spawn_genesis_fetch_service(
    fetch: &GenesisFetch,
) -> (BlockSyncService, tokio::task::JoinHandle<()>) {
    let config = ZakuraBlockSyncConfig::default();
    let (_tip_tx, tip_rx) = genesis_tip_channel();
    let (handle, _actions, reactor_task) = spawn_block_sync_reactor(
        genesis_startup(tip_rx, config.clone()).with_genesis_fetch(fetch.handle()),
    )
    .expect("valid block-sync config");
    let service = BlockSyncService::new_with_handle_for_test(config, handle);
    (service, reactor_task)
}

/// Wait for `fetch` to deliver a block, in a task.
fn spawn_fetch(mut fetch: GenesisFetch) -> tokio::task::JoinHandle<Arc<block::Block>> {
    tokio::spawn(async move { fetch.fetch().await })
}

/// The block the fetch delivers within [`GENESIS_REQUEST_WAIT`].
async fn fetched(waiting: tokio::task::JoinHandle<Arc<block::Block>>) -> Arc<block::Block> {
    tokio::time::timeout(GENESIS_REQUEST_WAIT, waiting)
        .await
        .expect("the fetch completes")
        .expect("the waiting task does not panic")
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

/// Connect peer `byte`, which serves only `genesis`.
async fn connect(
    service: &BlockSyncService,
    byte: u8,
    genesis: &block::Block,
) -> (ZakuraPeerId, FramedSend, FramedRecv) {
    let (_actions_tx, mut actions) = mpsc::channel(1);
    connect_peer_with_status_message(service, &mut actions, byte, genesis_status(genesis.hash()))
        .await
}

/// The next non-`Status` message on `outbound` within `wait`, or `None` if the
/// session closed or nothing came.
async fn next_request(outbound: &mut FramedRecv, wait: Duration) -> Option<BlockSyncMessage> {
    tokio::time::timeout(wait, async {
        loop {
            let frame = outbound.recv().await?;
            match BlockSyncMessage::decode_frame(frame).expect("outbound frame decodes") {
                BlockSyncMessage::Status(_) => {}
                message => return Some(message),
            }
        }
    })
    .await
    .ok()
    .flatten()
}

/// Read `outbound` until the node requests genesis, skipping `Status` refreshes.
async fn expect_genesis_request(outbound: &mut FramedRecv) {
    assert_eq!(
        next_request(outbound, GENESIS_REQUEST_WAIT).await,
        Some(BlockSyncMessage::GetBlocks {
            start_height: block::Height(0),
            count: 1,
        }),
        "the node requests genesis"
    );
}

/// Assert the session sends no other request within `wait`.
async fn expect_no_retry(outbound: &mut FramedRecv, wait: Duration) {
    if let Some(message) = next_request(outbound, wait).await {
        panic!("the session asked again after its genesis request failed: {message:?}");
    }
}

/// Wait up to `wait` for the node to end the session on `outbound`.
async fn expect_session_end(outbound: &mut FramedRecv, wait: Duration) {
    tokio::time::timeout(wait, async {
        while let Some(frame) = outbound.recv().await {
            let message = BlockSyncMessage::decode_frame(frame).expect("outbound frame decodes");
            assert!(
                matches!(message, BlockSyncMessage::Status(_)),
                "the session asked again after a refused answer: {message:?}"
            );
        }
    })
    .await
    .expect("the node ends the session");
}

async fn send(inbound: &FramedSend, message: BlockSyncMessage) {
    inbound
        .send(message.encode_frame().expect("message encodes"))
        .await
        .expect("frame queues");
}

/// Answer a genesis request with `block` and the range's ending.
async fn serve(inbound: &FramedSend, block: Arc<block::Block>) {
    send(inbound, BlockSyncMessage::Block(block)).await;
    send(
        inbound,
        BlockSyncMessage::BlocksDone {
            start_height: block::Height(0),
            returned: 1,
        },
    )
    .await;
}

fn mainnet_genesis() -> Arc<block::Block> {
    mainnet_block(&BLOCK_MAINNET_GENESIS_BYTES)
}

#[tokio::test]
async fn a_node_without_genesis_fetches_it_from_a_native_peer() {
    let genesis = mainnet_genesis();
    let fetch = GenesisFetch::new(genesis.hash());
    let (service, reactor_task) = spawn_genesis_fetch_service(&fetch);
    let waiting = spawn_fetch(fetch);

    let (_peer, inbound, mut outbound) = connect(&service, 1, &genesis).await;
    expect_genesis_request(&mut outbound).await;
    serve(&inbound, genesis.clone()).await;

    assert_eq!(fetched(waiting).await, genesis);
    reactor_task.abort();
}

#[tokio::test]
async fn a_wrong_genesis_is_refused_and_its_session_does_not_ask_again() {
    let genesis = mainnet_genesis();
    let fetch = GenesisFetch::new(genesis.hash());
    let (service, reactor_task) = spawn_genesis_fetch_service(&fetch);
    let waiting = spawn_fetch(fetch);

    let (_liar, liar_inbound, mut liar_outbound) = connect(&service, 1, &genesis).await;
    let (_honest, honest_inbound, mut honest_outbound) = connect(&service, 2, &genesis).await;
    expect_genesis_request(&mut liar_outbound).await;
    expect_genesis_request(&mut honest_outbound).await;

    // A different network's genesis has a valid coinbase height and Merkle
    // root, so only the expected hash refuses it.
    serve(&liar_inbound, regtest_genesis_block()).await;
    expect_session_end(&mut liar_outbound, GENESIS_REQUEST_WAIT).await;
    serve(&honest_inbound, genesis.clone()).await;

    assert_eq!(
        fetched(waiting).await,
        genesis,
        "only the expected genesis is delivered"
    );
    reactor_task.abort();
}

#[tokio::test]
async fn a_right_hash_with_a_bad_body_is_refused() {
    let genesis = mainnet_genesis();
    let fetch = GenesisFetch::new(genesis.hash());
    let (service, reactor_task) = spawn_genesis_fetch_service(&fetch);
    let waiting = spawn_fetch(fetch);

    let (_liar, liar_inbound, mut liar_outbound) = connect(&service, 1, &genesis).await;
    let (_honest, honest_inbound, mut honest_outbound) = connect(&service, 2, &genesis).await;
    expect_genesis_request(&mut liar_outbound).await;
    expect_genesis_request(&mut honest_outbound).await;

    // The header hashes to genesis, but a repeated coinbase misses its Merkle root.
    let forged = Arc::new(block::Block {
        header: genesis.header.clone(),
        transactions: [genesis.transactions.clone(), genesis.transactions.clone()].concat(),
    });
    assert_eq!(forged.hash(), genesis.hash());
    serve(&liar_inbound, forged).await;
    expect_session_end(&mut liar_outbound, GENESIS_REQUEST_WAIT).await;
    serve(&honest_inbound, genesis.clone()).await;

    assert_eq!(
        fetched(waiting).await,
        genesis,
        "the forged body is not delivered"
    );
    reactor_task.abort();
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_request_expires_and_its_session_does_not_ask_again() {
    let genesis = mainnet_genesis();
    let fetch = GenesisFetch::new(genesis.hash());
    let (service, reactor_task) = spawn_genesis_fetch_service(&fetch);
    let waiting = spawn_fetch(fetch);

    let (_stalled, _stalled_inbound, mut stalled_outbound) = connect(&service, 1, &genesis).await;
    expect_genesis_request(&mut stalled_outbound).await;
    // The expired request waits for its ending like any abandoned exchange,
    // so the session ends once that wait runs out, without asking again.
    let config = ZakuraBlockSyncConfig::default();
    expect_session_end(
        &mut stalled_outbound,
        config.request_timeout + config.effective_liveness_timeout() + GENESIS_REQUEST_WAIT,
    )
    .await;

    let (_honest, honest_inbound, mut honest_outbound) = connect(&service, 2, &genesis).await;
    expect_genesis_request(&mut honest_outbound).await;
    serve(&honest_inbound, genesis.clone()).await;
    assert_eq!(fetched(waiting).await, genesis);
    reactor_task.abort();
}

#[tokio::test(start_paused = true)]
async fn a_range_unavailable_answer_is_not_retried_on_its_session() {
    let genesis = mainnet_genesis();
    let fetch = GenesisFetch::new(genesis.hash());
    let (service, reactor_task) = spawn_genesis_fetch_service(&fetch);
    let waiting = spawn_fetch(fetch);

    let (_empty, empty_inbound, mut empty_outbound) = connect(&service, 1, &genesis).await;
    expect_genesis_request(&mut empty_outbound).await;
    send(
        &empty_inbound,
        BlockSyncMessage::RangeUnavailable {
            start_height: block::Height(0),
            count: 1,
        },
    )
    .await;
    let request_timeout = ZakuraBlockSyncConfig::default().request_timeout;
    expect_no_retry(&mut empty_outbound, request_timeout * 4).await;

    let (_honest, honest_inbound, mut honest_outbound) = connect(&service, 2, &genesis).await;
    expect_genesis_request(&mut honest_outbound).await;
    serve(&honest_inbound, genesis.clone()).await;
    assert_eq!(fetched(waiting).await, genesis);
    reactor_task.abort();
}

/// A peer that lacked genesis in one round is asked again in the next, so a
/// node whose only peers answered `RangeUnavailable` does not stall once one
/// of them gets genesis.
#[tokio::test(start_paused = true)]
async fn a_new_round_asks_a_peer_that_lacked_genesis_again() {
    let genesis = mainnet_genesis();
    let mut fetch = GenesisFetch::new(genesis.hash());
    let (service, reactor_task) = spawn_genesis_fetch_service(&fetch);

    let (_peer, inbound, mut outbound) = connect(&service, 1, &genesis).await;
    expect_genesis_request(&mut outbound).await;
    send(
        &inbound,
        BlockSyncMessage::RangeUnavailable {
            start_height: block::Height(0),
            count: 1,
        },
    )
    .await;
    let request_timeout = ZakuraBlockSyncConfig::default().request_timeout;
    expect_no_retry(&mut outbound, request_timeout * 4).await;

    fetch.ask_again();
    let waiting = spawn_fetch(fetch);
    expect_genesis_request(&mut outbound).await;
    serve(&inbound, genesis.clone()).await;
    assert_eq!(fetched(waiting).await, genesis);
    reactor_task.abort();
}

#[tokio::test]
async fn a_session_that_drops_mid_request_is_asked_again_after_reconnecting() {
    let genesis = mainnet_genesis();
    let fetch = GenesisFetch::new(genesis.hash());
    let (service, reactor_task) = spawn_genesis_fetch_service(&fetch);
    let waiting = spawn_fetch(fetch);

    let (peer, _inbound, mut outbound) = connect(&service, 1, &genesis).await;
    expect_genesis_request(&mut outbound).await;
    service.remove_peer(&peer, 0);
    drop(outbound);

    let (_peer, inbound, mut outbound) = connect(&service, 1, &genesis).await;
    expect_genesis_request(&mut outbound).await;
    serve(&inbound, genesis.clone()).await;
    assert_eq!(fetched(waiting).await, genesis);
    reactor_task.abort();
}

#[tokio::test(start_paused = true)]
async fn a_stalled_peer_does_not_delay_an_honest_one() {
    let genesis = mainnet_genesis();
    let fetch = GenesisFetch::new(genesis.hash());
    let (service, reactor_task) = spawn_genesis_fetch_service(&fetch);
    let waiting = spawn_fetch(fetch);
    let started = Instant::now();

    let (_stalled, _stalled_inbound, mut stalled_outbound) = connect(&service, 1, &genesis).await;
    expect_genesis_request(&mut stalled_outbound).await;
    let (_honest, honest_inbound, mut honest_outbound) = connect(&service, 2, &genesis).await;
    expect_genesis_request(&mut honest_outbound).await;
    serve(&honest_inbound, genesis.clone()).await;

    assert_eq!(fetched(waiting).await, genesis);
    assert!(
        started.elapsed() < ZakuraBlockSyncConfig::default().request_timeout,
        "the honest peer was asked without waiting out the stalled one: {:?}",
        started.elapsed()
    );
    reactor_task.abort();
}

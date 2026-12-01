//! A node whose state lacks genesis fetches it with `GetBlocks { start_height: 0, count: 1 }`.

use super::*;
use crate::zakura::{regulation::PrecheckSlot, CloseCause, CloseOutcome, CloseRow, FrameRejection};
use zakura_chain::{block::genesis::regtest_genesis_block, parameters::Network};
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
fn spawn_fetch(mut fetch: GenesisFetch) -> tokio::task::JoinHandle<DeliveredGenesis> {
    tokio::spawn(async move { fetch.fetch().await })
}

/// The delivery the fetch produces within [`GENESIS_REQUEST_WAIT`].
async fn fetched_delivery(waiting: tokio::task::JoinHandle<DeliveredGenesis>) -> DeliveredGenesis {
    tokio::time::timeout(GENESIS_REQUEST_WAIT, waiting)
        .await
        .expect("the fetch completes")
        .expect("the waiting task does not panic")
}

/// The block the fetch delivers within [`GENESIS_REQUEST_WAIT`].
async fn fetched(waiting: tokio::task::JoinHandle<DeliveredGenesis>) -> Arc<block::Block> {
    fetched_delivery(waiting).await.into_block()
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

/// Handles for a test peer connected with explicit connection close/precheck tracking.
struct ConnectedGenesisPeer {
    peer_id: ZakuraPeerId,
    inbound: FramedSend,
    outbound: FramedRecv,
    connection_cancel: CancellationToken,
    close_cause: CloseCause,
    precheck: PrecheckSlot,
}

impl ConnectedGenesisPeer {
    /// Admit a frame through the attached transport precheck (when installed)
    /// and enqueue it on the inbound stream.
    async fn send_frame(&self, frame: Frame) -> Result<(), FrameRejection> {
        if let Some(precheck) = self.precheck.get() {
            precheck.check(frame.message_type, frame.payload.len())?;
        }
        self.inbound
            .send(frame)
            .await
            .expect("frame queues on test channel");
        Ok(())
    }

    async fn send_message(&self, message: BlockSyncMessage) -> Result<(), FrameRejection> {
        self.send_frame(message.encode_frame().expect("message encodes"))
            .await
    }
}

/// Connect peer `byte` with explicit `status`, close tracking, and optional
/// transport `PrecheckSlot`.
async fn connect_with_status(
    service: &BlockSyncService,
    byte: u8,
    status: BlockSyncStatus,
    attach_precheck: bool,
) -> ConnectedGenesisPeer {
    let peer_id = peer(byte);
    let (inbound, inbound_rx) = framed_channel(16);
    let precheck = PrecheckSlot::default();
    let inbound_rx = if attach_precheck {
        inbound_rx.with_precheck(precheck.clone())
    } else {
        inbound_rx
    };
    let (outbound_tx, mut outbound) = framed_channel(16);
    let connection_cancel = CancellationToken::new();
    let close_cause = CloseCause::new();
    let streams = HashMap::from([(ZAKURA_STREAM_BLOCK_SYNC, (inbound_rx, outbound_tx))]);
    service.add_peer(Peer::new_with_conn_id_and_direction_and_close_cause(
        u64::from(byte),
        peer_id.clone(),
        None,
        ZAKURA_CAP_BLOCK_SYNC_REGULATED,
        ServicePeerDirection::Outbound,
        streams,
        connection_cancel.clone(),
        close_cause.clone(),
    ));
    wait_for_outbound_status(&mut outbound).await;
    let connected = ConnectedGenesisPeer {
        peer_id,
        inbound,
        outbound,
        connection_cancel,
        close_cause,
        precheck,
    };
    connected
        .send_message(BlockSyncMessage::Status(status))
        .await
        .expect("status passes precheck");
    connected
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

fn mainnet_fetch() -> GenesisFetch {
    GenesisFetch::for_network(&Network::Mainnet)
}

#[tokio::test]
async fn a_node_without_genesis_fetches_it_from_a_native_peer() {
    let genesis = mainnet_genesis();
    let fetch = mainnet_fetch();
    let (service, reactor_task) = spawn_genesis_fetch_service(&fetch);
    let waiting = spawn_fetch(fetch);

    let (_peer, inbound, mut outbound) = connect(&service, 1, &genesis).await;
    expect_genesis_request(&mut outbound).await;
    serve(&inbound, genesis.clone()).await;

    assert_eq!(fetched(waiting).await, genesis);
    reactor_task.abort();
}

#[tokio::test]
async fn a_wrong_genesis_closes_the_connection_with_bsync_close_19() {
    let genesis = mainnet_genesis();
    let fetch = mainnet_fetch();
    let (service, reactor_task) = spawn_genesis_fetch_service(&fetch);
    let waiting = spawn_fetch(fetch);

    let mut liar = connect_with_status(&service, 1, genesis_status(genesis.hash()), false).await;
    let (_honest, honest_inbound, mut honest_outbound) = connect(&service, 2, &genesis).await;
    expect_genesis_request(&mut liar.outbound).await;
    expect_genesis_request(&mut honest_outbound).await;

    // A different network's genesis has a valid coinbase height and Merkle
    // root, so only the expected hash refuses it. Height 0 has no forks on a
    // chain_id-authenticated connection, so the liar's connection closes with
    // BSYNC_CLOSE_19 rather than resetting neutrally.
    serve(&liar.inbound, regtest_genesis_block()).await;
    expect_session_end(&mut liar.outbound, GENESIS_REQUEST_WAIT).await;
    assert!(
        liar.connection_cancel.is_cancelled(),
        "a wrong genesis closes the connection so the peer cannot loop stream reopens"
    );
    assert_eq!(
        liar.close_cause.get(),
        Some(CloseOutcome::fault(
            ZAKURA_STREAM_BLOCK_SYNC,
            ZAKURA_REGULATED_BLOCK_SYNC_STREAM_VERSION,
            CloseRow::BSYNC_CLOSE_19,
        ))
    );

    serve(&honest_inbound, genesis.clone()).await;
    assert_eq!(
        fetched(waiting).await,
        genesis,
        "only the expected genesis is delivered"
    );
    reactor_task.abort();
}

#[tokio::test]
async fn an_oversized_genesis_body_is_rejected_at_precheck_and_body_cap_before_decode() {
    let genesis = mainnet_genesis();
    let genesis_len = BLOCK_MAINNET_GENESIS_BYTES.len();
    assert_eq!(genesis_len, 1_692);
    let fetch = mainnet_fetch();
    let (service, reactor_task) = spawn_genesis_fetch_service(&fetch);

    let mut attacker = connect_with_status(&service, 1, genesis_status(genesis.hash()), true).await;
    expect_genesis_request(&mut attacker.outbound).await;

    // Transport precheck caps the whole response at 1,692 + 1 tag + 9 ending = 1,702 B,
    // rejecting a 2 MB or 1,703 B Block frame before allocating a payload buffer.
    let precheck = attacker
        .precheck
        .get()
        .expect("routine attached response precheck");
    assert_eq!(
        precheck.check(u16::from(MSG_BS_BLOCK), genesis_len + 11),
        Err(FrameRejection::AboveReservation {
            bytes: u64::try_from(genesis_len + 10).unwrap(),
        })
    );
    assert_eq!(
        precheck.check(u16::from(MSG_BS_BLOCK), 2_000_001),
        Err(FrameRejection::AboveReservation {
            bytes: u64::try_from(genesis_len + 10).unwrap(),
        })
    );

    // A frame with 1,693 body bytes (1 byte over Mainnet genesis) fits the
    // 1,702 B precheck frame budget, then fails `claim_block` before decode
    // with `BSYNC_CLOSE_14`.
    let mut one_byte_over = Vec::with_capacity(1 + genesis_len + 1);
    one_byte_over.push(MSG_BS_BLOCK);
    one_byte_over.extend_from_slice(&BLOCK_MAINNET_GENESIS_BYTES);
    one_byte_over.push(0x00);
    attacker
        .send_frame(Frame {
            message_type: u16::from(MSG_BS_BLOCK),
            flags: 0,
            payload: one_byte_over,
        })
        .await
        .expect("1,694-byte frame fits the 1,702-byte precheck cap");
    tokio::time::timeout(GENESIS_REQUEST_WAIT, attacker.connection_cancel.cancelled())
        .await
        .expect("oversized genesis body cancels the connection");
    assert_eq!(
        attacker.close_cause.get(),
        Some(CloseOutcome::fault(
            ZAKURA_STREAM_BLOCK_SYNC,
            ZAKURA_REGULATED_BLOCK_SYNC_STREAM_VERSION,
            CloseRow::BSYNC_CLOSE_14,
        ))
    );
    // Dropping the transport reader's precheck releases the session sender.
    drop(attacker.precheck);
    expect_session_end(&mut attacker.outbound, GENESIS_REQUEST_WAIT).await;
    reactor_task.abort();
}

#[tokio::test]
async fn a_wrong_coinbase_height_genesis_body_disconnects_with_bsync_close_16() {
    let genesis = mainnet_genesis();
    let height_one = mainnet_block(&zakura_test::vectors::BLOCK_MAINNET_1_BYTES);
    // Uncapped fetch so the height-1 coinbase block reaches the coinbase-height check.
    let fetch = GenesisFetch::new(genesis.hash(), 2_000_000);
    let (service, reactor_task) = spawn_genesis_fetch_service(&fetch);
    let _waiting = spawn_fetch(fetch);

    let mut liar = connect_with_status(&service, 1, genesis_status(genesis.hash()), false).await;
    expect_genesis_request(&mut liar.outbound).await;

    let wrong_height = Arc::new(block::Block {
        header: genesis.header.clone(),
        transactions: height_one.transactions.clone(),
    });
    assert_eq!(wrong_height.hash(), genesis.hash());
    serve(&liar.inbound, wrong_height).await;
    expect_session_end(&mut liar.outbound, GENESIS_REQUEST_WAIT).await;
    assert!(liar.connection_cancel.is_cancelled());
    assert_eq!(
        liar.close_cause.get(),
        Some(CloseOutcome::fault(
            ZAKURA_STREAM_BLOCK_SYNC,
            ZAKURA_REGULATED_BLOCK_SYNC_STREAM_VERSION,
            CloseRow::BSYNC_CLOSE_16,
        ))
    );
    reactor_task.abort();
}

#[tokio::test(start_paused = true)]
async fn a_peer_advertising_too_small_max_response_bytes_is_skipped_until_it_raises_it() {
    let genesis = mainnet_genesis();
    let fetch = mainnet_fetch();
    let (service, reactor_task) = spawn_genesis_fetch_service(&fetch);
    let waiting = spawn_fetch(fetch);

    let mut small = genesis_status(genesis.hash());
    small.max_response_bytes = 500;
    let mut peer = connect_with_status(&service, 1, small, false).await;
    expect_no_retry(&mut peer.outbound, Duration::from_secs(2)).await;

    // Raising max_response_bytes to the exact genesis size unlocks the request.
    let mut sufficient = genesis_status(genesis.hash());
    sufficient.max_response_bytes = 1_692;
    peer.send_message(BlockSyncMessage::Status(sufficient))
        .await
        .expect("status sends");
    expect_genesis_request(&mut peer.outbound).await;
    serve(&peer.inbound, genesis.clone()).await;
    assert_eq!(fetched(waiting).await, genesis);
    reactor_task.abort();
}

#[tokio::test]
async fn a_right_hash_with_a_bad_body_is_refused() {
    let genesis = mainnet_genesis();
    // Use an uncapped fetch here so the two-transaction forged block (larger
    // than 1,692 B) reaches the Merkle check rather than the genesis byte cap.
    let fetch = GenesisFetch::new(genesis.hash(), 2_000_000);
    let (service, reactor_task) = spawn_genesis_fetch_service(&fetch);
    let waiting = spawn_fetch(fetch);

    let mut liar = connect_with_status(&service, 1, genesis_status(genesis.hash()), false).await;
    let (_honest, honest_inbound, mut honest_outbound) = connect(&service, 2, &genesis).await;
    expect_genesis_request(&mut liar.outbound).await;
    expect_genesis_request(&mut honest_outbound).await;

    // The header hashes to genesis, but a repeated coinbase misses its Merkle root.
    let forged = Arc::new(block::Block {
        header: genesis.header.clone(),
        transactions: [genesis.transactions.clone(), genesis.transactions.clone()].concat(),
    });
    assert_eq!(forged.hash(), genesis.hash());
    serve(&liar.inbound, forged).await;
    expect_session_end(&mut liar.outbound, GENESIS_REQUEST_WAIT).await;
    assert!(liar.connection_cancel.is_cancelled());
    assert_eq!(
        liar.close_cause.get(),
        Some(CloseOutcome::fault(
            ZAKURA_STREAM_BLOCK_SYNC,
            ZAKURA_REGULATED_BLOCK_SYNC_STREAM_VERSION,
            CloseRow::BSYNC_CLOSE_17,
        ))
    );
    serve(&honest_inbound, genesis.clone()).await;

    assert_eq!(
        fetched(waiting).await,
        genesis,
        "the forged body is not delivered"
    );
    reactor_task.abort();
}

#[tokio::test(start_paused = true)]
async fn a_malformed_genesis_body_disconnects_even_after_request_timeout() {
    let genesis = mainnet_genesis();
    let fetch = mainnet_fetch();
    let (service, reactor_task) = spawn_genesis_fetch_service(&fetch);
    let _waiting = spawn_fetch(fetch);

    let mut liar = connect_with_status(&service, 1, genesis_status(genesis.hash()), false).await;
    expect_genesis_request(&mut liar.outbound).await;

    // Expire `request_timeout` so the height-0 reservation is abandoned but
    // still awaiting its ending.
    let request_timeout = ZakuraBlockSyncConfig::default().request_timeout;
    tokio::time::advance(request_timeout + Duration::from_secs(1)).await;
    tokio::task::yield_now().await;

    // Valid genesis header followed by truncated/corrupt transaction bytes
    // (fits within 1,692 B). Must still fail decode with BSYNC_CLOSE_15.
    let mut corrupt = Vec::with_capacity(1 + 1_487 + 2);
    corrupt.push(MSG_BS_BLOCK);
    corrupt.extend_from_slice(&BLOCK_MAINNET_GENESIS_BYTES[..1_487]);
    corrupt.extend_from_slice(&[0x01, 0xff]);
    liar.send_frame(Frame {
        message_type: u16::from(MSG_BS_BLOCK),
        flags: 0,
        payload: corrupt,
    })
    .await
    .expect("frame queues");
    expect_session_end(&mut liar.outbound, GENESIS_REQUEST_WAIT).await;
    assert!(liar.connection_cancel.is_cancelled());
    assert_eq!(
        liar.close_cause.get(),
        Some(CloseOutcome::fault(
            ZAKURA_STREAM_BLOCK_SYNC,
            ZAKURA_REGULATED_BLOCK_SYNC_STREAM_VERSION,
            CloseRow::BSYNC_CLOSE_15,
        ))
    );
    reactor_task.abort();
}

#[tokio::test(start_paused = true)]
async fn a_valid_late_genesis_body_after_request_timeout_still_delivers() {
    let genesis = mainnet_genesis();
    let fetch = mainnet_fetch();
    let (service, reactor_task) = spawn_genesis_fetch_service(&fetch);
    let waiting = spawn_fetch(fetch);

    let (_slow, slow_inbound, mut slow_outbound) = connect(&service, 1, &genesis).await;
    expect_genesis_request(&mut slow_outbound).await;

    // Advance past `request_timeout` (8 s), still well inside the 32 s ending
    // retirement deadline.
    let request_timeout = ZakuraBlockSyncConfig::default().request_timeout;
    tokio::time::advance(request_timeout + Duration::from_secs(2)).await;
    tokio::task::yield_now().await;

    serve(&slow_inbound, genesis.clone()).await;
    assert_eq!(
        fetched(waiting).await,
        genesis,
        "a valid genesis body arriving on a live abandoned reservation still completes the fetch"
    );
    reactor_task.abort();
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_request_expires_and_its_session_does_not_ask_again() {
    let genesis = mainnet_genesis();
    let fetch = mainnet_fetch();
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
async fn a_new_round_while_previous_genesis_exchange_retires_sends_no_overlap() {
    let genesis = mainnet_genesis();
    let mut fetch = mainnet_fetch();
    let (service, reactor_task) = spawn_genesis_fetch_service(&fetch);

    let mut stalled = connect_with_status(&service, 1, genesis_status(genesis.hash()), false).await;
    expect_genesis_request(&mut stalled.outbound).await;

    // Advance past request_timeout (8 s) and trigger round 2 at 30 s while
    // round 1 is still retiring (retirement deadline is 8 + 32 = 40 s).
    let config = ZakuraBlockSyncConfig::default();
    tokio::time::advance(config.request_timeout + Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    fetch.ask_again();
    // Poke the routine with an inbound Status so `drive_genesis` runs.
    stalled
        .send_message(BlockSyncMessage::Status(genesis_status(genesis.hash())))
        .await
        .expect("status sends");
    expect_no_retry(&mut stalled.outbound, Duration::from_secs(1)).await;

    // The retiring exchange still ends the session at its retirement deadline
    // without ever sending an overlapping GetBlocks{0,1}.
    expect_session_end(
        &mut stalled.outbound,
        config.effective_liveness_timeout() + GENESIS_REQUEST_WAIT,
    )
    .await;
    reactor_task.abort();
}

#[tokio::test(start_paused = true)]
async fn a_withheld_blocks_done_after_genesis_body_retires_the_session() {
    let genesis = mainnet_genesis();
    let fetch = mainnet_fetch();
    let (service, reactor_task) = spawn_genesis_fetch_service(&fetch);
    let waiting = spawn_fetch(fetch);

    let mut peer = connect_with_status(&service, 1, genesis_status(genesis.hash()), false).await;
    expect_genesis_request(&mut peer.outbound).await;

    // Send Block(genesis) but withhold BlocksDone.
    send(&peer.inbound, BlockSyncMessage::Block(genesis.clone())).await;
    assert_eq!(fetched(waiting).await, genesis);

    let config = ZakuraBlockSyncConfig::default();
    expect_session_end(
        &mut peer.outbound,
        config.effective_liveness_timeout() + GENESIS_REQUEST_WAIT,
    )
    .await;
    reactor_task.abort();
}

#[tokio::test]
async fn a_peer_that_closes_the_stream_mid_genesis_request_is_parked() {
    let genesis = mainnet_genesis();
    let fetch = mainnet_fetch();
    let (service, reactor_task) = spawn_genesis_fetch_service(&fetch);
    let _waiting = spawn_fetch(fetch);

    let peer = connect_with_status(&service, 1, genesis_status(genesis.hash()), false).await;
    let peer_id = peer.peer_id.clone();
    let mut outbound = peer.outbound;
    expect_genesis_request(&mut outbound).await;

    // Remote closes the stream while height 0 is unanswered.
    drop(peer.inbound);
    expect_session_end(&mut outbound, GENESIS_REQUEST_WAIT).await;
    assert!(
        !service.wants_peer(
            &peer_id,
            ZAKURA_CAP_BLOCK_SYNC_REGULATED,
            ServicePeerDirection::Outbound,
        ),
        "dropping the stream mid-genesis-request parks the peer"
    );
    reactor_task.abort();
}

#[tokio::test]
async fn rejecting_a_tampered_genesis_delivery_closes_the_delivering_peers_connection() {
    let genesis = mainnet_genesis();
    let fetch = mainnet_fetch();
    let (service, reactor_task) = spawn_genesis_fetch_service(&fetch);
    let waiting = spawn_fetch(fetch);

    let mut supplier =
        connect_with_status(&service, 1, genesis_status(genesis.hash()), false).await;
    expect_genesis_request(&mut supplier.outbound).await;
    serve(&supplier.inbound, genesis.clone()).await;

    let delivered = fetched_delivery(waiting).await;
    assert_eq!(delivered.block(), &genesis);
    assert!(!supplier.connection_cancel.is_cancelled());

    delivered.reject_tampered();
    assert!(supplier.connection_cancel.is_cancelled());
    assert_eq!(
        supplier.close_cause.get(),
        Some(CloseOutcome::fault(
            ZAKURA_STREAM_BLOCK_SYNC,
            ZAKURA_REGULATED_BLOCK_SYNC_STREAM_VERSION,
            CloseRow::BSYNC_CLOSE_18,
        ))
    );
    reactor_task.abort();
}

#[tokio::test(start_paused = true)]
async fn a_range_unavailable_answer_is_not_retried_on_its_session() {
    let genesis = mainnet_genesis();
    let fetch = mainnet_fetch();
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
    let mut fetch = mainnet_fetch();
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
    let fetch = mainnet_fetch();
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
    let fetch = mainnet_fetch();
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

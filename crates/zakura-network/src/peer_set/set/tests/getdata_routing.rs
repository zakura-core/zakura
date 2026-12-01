//! Block `getdata` routing around connections that are awaiting a transaction response.
//!
//! A legacy connection handles one outbound request at a time. While it awaits a response, it
//! reads peer messages but does not take the next request from its client channel. These tests use
//! real connections, so they observe when a routed block request is actually written to a peer.

use std::{collections::HashSet, iter, sync::Arc, time::Duration};

use futures::{
    channel::mpsc,
    future::BoxFuture,
    stream::{self, BoxStream},
    FutureExt, SinkExt, StreamExt,
};
use tower::{discover::Change, util::BoxCloneSyncService, Service, ServiceExt};

use zakura_chain::{
    block::{self, Block},
    chain_tip::mock::{MockChainTip, MockChainTipSender},
    parameters::Network,
    serialization::ZcashDeserializeInto,
    transaction::{self, UnminedTx, UnminedTxId},
};

use crate::{
    peer::{
        ClientTestHarness, ConnectedAddr, ConnectedClient, LoadTrackedClient, MinimumPeerVersion,
    },
    peer_set::{inventory_registry::InventoryStatus, InventoryChange, PeerSet},
    protocol::external::{types::PeerServices, InventoryHash, Message},
    BoxError, PeerSocketAddr, Request, Response,
};

use zakura_test::mock_service::{MockService, PanicAssertion};

use super::{PeerSetBuilder, PeerSetGuard};

/// The block that peers advertise in these tests.
const BLOCK_HASH: block::Hash = block::Hash([0x77; 32]);

/// A peer connection under test: the peer set's service plus the remote peer's channels.
struct TestPeer {
    addr: PeerSocketAddr,
    /// The peer's service, until it is handed to the peer set.
    client: Option<LoadTrackedClient>,
    peer_inbound: mpsc::Sender<Result<Message, zakura_chain::serialization::SerializationError>>,
    peer_outbound: mpsc::Receiver<Message>,
    inbound_service: MockService<Request, Response, PanicAssertion>,
    /// The connection's request slot, which records missed announcements.
    slot: crate::peer::RequestSlot,
}

impl TestPeer {
    fn spawn(port: u16) -> Self {
        Self::spawn_with_services(port, PeerServices::NODE_NETWORK, None)
    }

    fn spawn_with_services(
        port: u16,
        services: PeerServices,
        inventory: Option<tokio::sync::broadcast::Sender<InventoryChange>>,
    ) -> Self {
        let addr: PeerSocketAddr = format!("127.0.0.1:{port}")
            .parse()
            .expect("test peer address is valid");
        let ConnectedClient {
            mut client,
            peer_inbound,
            peer_outbound,
            inbound_service,
        } = ConnectedClient::spawn_with_services(addr, services);
        if let Some(inventory) = inventory {
            client.inv_collector = inventory;
        }
        let slot = client.request_slot.clone();

        TestPeer {
            addr,
            client: Some(client.into()),
            peer_inbound,
            peer_outbound,
            inbound_service,
            slot,
        }
    }

    /// Hands this peer's service to the peer set.
    fn discovered(&mut self) -> (PeerSocketAddr, LoadTrackedClient) {
        let client = self.client.take().expect("peer is discovered once");
        (self.addr, client)
    }

    /// Returns the next message the connection has already written to the peer, if any.
    async fn written_now(&mut self) -> Option<Message> {
        // Let the connection task run without advancing the paused clock.
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        self.peer_outbound.try_recv().ok()
    }

    /// Sends a request through this peer's own load-tracked client, outside the peer set, and
    /// waits until the connection writes it.
    async fn send_direct(
        &mut self,
        request: Request,
    ) -> (
        impl std::future::Future<Output = Result<Response, crate::SharedPeerError>>,
        Message,
    ) {
        let response = self
            .client
            .as_mut()
            .expect("peer is not yet in the peer set")
            .ready()
            .await
            .expect("test connection is ready")
            .call(request);
        let written = self
            .peer_outbound
            .next()
            .await
            .expect("connection writes the request");
        (response, written)
    }
}

/// Returns a transaction to use as the delayed response.
fn test_transaction() -> UnminedTx {
    let block: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_1_BYTES
        .zcash_deserialize_into()
        .expect("test vector is a valid block");
    block.transactions[0].clone().into()
}

/// Puts `peers` in a discovery stream for the peer set.
fn discover(peers: Vec<(PeerSocketAddr, LoadTrackedClient)>) -> TestDiscover {
    stream::iter(
        peers
            .into_iter()
            .map(|(addr, client)| Ok(Change::Insert(addr, client))),
    )
    .chain(stream::pending())
    .boxed()
}

/// The peer discovery stream used by these tests.
type TestDiscover = BoxStream<'static, Result<Change<PeerSocketAddr, LoadTrackedClient>, BoxError>>;

/// Tells the peer set that this node has reached the network tip.
///
/// A mock chain tip starts with no distance estimate, which the peer set reads as still syncing.
fn reach_network_tip(tip: &MockChainTipSender) {
    tip.send_best_tip_height(block::Height(1));
    tip.send_estimated_distance_to_network_chain_tip(Some(0));
}

/// Tells the peer set that this node has a chain tip, but is far behind the network tip.
fn fall_behind_network_tip(tip: &MockChainTipSender) {
    tip.send_best_tip_height(block::Height(1));
    tip.send_estimated_distance_to_network_chain_tip(Some(1000));
}

/// An archive and a pruned peer connected through the real request/response machinery.
///
/// The node is still syncing, as its chain tip has no distance estimate.
struct StoragePeers {
    set: PeerSet<TestDiscover, MockChainTip>,
    _guard: PeerSetGuard,
    tip: MockChainTipSender,
    archive: TestPeer,
    pruned: TestPeer,
    inventory: tokio::sync::broadcast::Sender<InventoryChange>,
}

impl StoragePeers {
    async fn new() -> Self {
        let (inventory, receiver) = tokio::sync::broadcast::channel(16);
        let mut archive =
            TestPeer::spawn_with_services(1, PeerServices::NODE_NETWORK, Some(inventory.clone()));
        let mut pruned = TestPeer::spawn_with_services(
            2,
            PeerServices::NODE_NETWORK | PeerServices::NODE_PRUNED,
            Some(inventory.clone()),
        );
        let (minimum, tip) = MinimumPeerVersion::with_mock_chain_tip(&Network::Mainnet);
        let mut builder = PeerSetBuilder::new();
        builder.inv_stream = Some(receiver);
        let (mut set, guard) = builder
            .with_discover(discover(vec![archive.discovered(), pruned.discovered()]))
            .with_minimum_peer_version(minimum)
            .max_conns_per_ip(2)
            .build();
        set.ready().await.expect("both peers are ready");
        assert_eq!(set.ready_services.len(), 2);
        Self {
            set,
            _guard: guard,
            tip,
            archive,
            pruned,
            inventory,
        }
    }

    async fn next_message(peer: &mut TestPeer) -> Message {
        tokio::time::timeout(Duration::from_secs(1), peer.peer_outbound.next())
            .await
            .expect("the selected peer receives the request promptly")
            .expect("the connection stays open")
    }

    fn block_request() -> Request {
        Self::block_request_for(BLOCK_HASH)
    }

    fn block_request_for(hash: block::Hash) -> Request {
        Request::BlocksByHash(iter::once(hash).collect())
    }

    /// Returns true if the peer set does not become ready to route a request.
    async fn waits_for_a_peer(&mut self) -> bool {
        tokio::time::timeout(Duration::from_secs(1), self.set.ready())
            .await
            .is_err()
    }
}

/// How often a test repeats a choice between two equally loaded peers, so that a random choice
/// cannot pass by chance.
const REPEATS: usize = 16;

#[tokio::test(start_paused = true)]
async fn pruned_routing_prefers_archive_without_an_advertiser() {
    let _init_guard = zakura_test::init();
    for _ in 0..REPEATS {
        let mut peers = StoragePeers::new().await;
        let _response = peers.set.call(StoragePeers::block_request());
        assert_eq!(
            StoragePeers::next_message(&mut peers.archive).await,
            Message::GetData(vec![BLOCK_HASH.into()])
        );
        assert_eq!(peers.pruned.written_now().await, None);
    }
}

#[tokio::test(start_paused = true)]
async fn pruned_routing_falls_back_without_an_archive() {
    let _init_guard = zakura_test::init();
    let mut peers = StoragePeers::new().await;
    peers
        .set
        .call(Request::DisconnectPeer(peers.archive.addr))
        .await
        .unwrap();
    peers.set.ready().await.unwrap();
    let _response = peers.set.call(StoragePeers::block_request());
    assert_eq!(
        StoragePeers::next_message(&mut peers.pruned).await,
        Message::GetData(vec![BLOCK_HASH.into()])
    );
}

#[tokio::test(start_paused = true)]
async fn pruned_routing_batch_prefers_archive_and_falls_back() {
    let _init_guard = zakura_test::init();
    let with_archive = iter::repeat_n(true, REPEATS);
    for archive_present in with_archive.chain([false]) {
        let mut peers = StoragePeers::new().await;
        if !archive_present {
            peers
                .set
                .call(Request::DisconnectPeer(peers.archive.addr))
                .await
                .unwrap();
            peers.set.ready().await.unwrap();
        }
        let hashes = [BLOCK_HASH, block::Hash([0x88; 32])];
        let _response = peers
            .set
            .call(Request::BlocksByHash(hashes.into_iter().collect()));
        let selected = if archive_present {
            &mut peers.archive
        } else {
            &mut peers.pruned
        };
        let Message::GetData(inventory) = StoragePeers::next_message(selected).await else {
            panic!("a batch block request writes getdata");
        };
        assert_eq!(
            inventory.into_iter().collect::<HashSet<_>>(),
            hashes.into_iter().map(Into::into).collect()
        );
    }
}

#[tokio::test(start_paused = true)]
async fn pruned_routing_preserves_advertiser_and_known_source_priority() {
    let _init_guard = zakura_test::init();
    for advertised in [false, true] {
        let mut peers = StoragePeers::new().await;
        if advertised {
            peers
                .inventory
                .send(InventoryStatus::new_available(
                    BLOCK_HASH.into(),
                    peers.pruned.addr,
                ))
                .unwrap();
        }
        let request = if advertised {
            StoragePeers::block_request()
        } else {
            Request::BlocksByHashFrom {
                hashes: iter::once(BLOCK_HASH).collect(),
                source: crate::PeerSource::LegacySocket(peers.pruned.addr),
            }
        };
        let _response = peers.set.ready().await.unwrap().call(request);
        assert_eq!(
            StoragePeers::next_message(&mut peers.pruned).await,
            Message::GetData(vec![BLOCK_HASH.into()])
        );
        assert_eq!(peers.archive.written_now().await, None);
    }
}

#[tokio::test(start_paused = true)]
async fn pruned_routing_notfound_excludes_archive_but_keeps_connection() {
    let _init_guard = zakura_test::init();
    let mut peers = StoragePeers::new().await;
    let response = peers.set.call(StoragePeers::block_request());
    StoragePeers::next_message(&mut peers.archive).await;
    peers
        .archive
        .peer_inbound
        .send(Ok(Message::NotFound(vec![BLOCK_HASH.into()])))
        .await
        .unwrap();
    assert!(response.await.is_err());
    let _retry = peers
        .set
        .ready()
        .await
        .unwrap()
        .call(StoragePeers::block_request());
    assert_eq!(
        StoragePeers::next_message(&mut peers.pruned).await,
        Message::GetData(vec![BLOCK_HASH.into()])
    );
    assert!(
        peers.set.ready_services.contains_key(&peers.archive.addr),
        "notfound does not disconnect the archive"
    );
    assert_eq!(peers.archive.written_now().await, None);
}

/// Catch-up can request blocks a pruned peer still holds. A silent archive must not capture
/// retries forever, including when the downloader cancels before the connection's timeout.
#[tokio::test(start_paused = true)]
async fn pruned_routing_retries_unanswered_archive_with_pruned_peer() {
    let _init_guard = zakura_test::init();
    let first: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_1_BYTES
        .zcash_deserialize_into()
        .unwrap();
    let second: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_2_BYTES
        .zcash_deserialize_into()
        .unwrap();

    for cancel in [false, true] {
        for batch in [false, true] {
            let mut peers = StoragePeers::new().await;
            peers.tip.send_best_tip_height(block::Height(3_500_000));
            peers
                .tip
                .send_estimated_distance_to_network_chain_tip(Some(100));
            let blocks = if batch {
                vec![first.clone(), second.clone()]
            } else {
                vec![first.clone()]
            };
            let hashes: HashSet<_> = blocks.iter().map(|block| block.hash()).collect();
            let request = Request::BlocksByHash(hashes.iter().copied().collect());
            let response = peers.set.call(request.clone());
            assert!(matches!(
                StoragePeers::next_message(&mut peers.archive).await,
                Message::GetData(_)
            ));
            if cancel {
                tokio::time::advance(crate::constants::REQUEST_TIMEOUT / 2).await;
                drop(response);
            } else {
                tokio::time::advance(crate::constants::REQUEST_TIMEOUT).await;
                assert!(response.await.is_err());
            }
            // Let the connection process cancellation without advancing the clock.
            assert_eq!(peers.archive.written_now().await, None);

            let retry = peers.set.ready().await.unwrap().call(request);
            let Message::GetData(inventory) = StoragePeers::next_message(&mut peers.pruned).await
            else {
                panic!("the retry asks the pruned peer for the blocks");
            };
            assert_eq!(
                inventory.into_iter().collect::<HashSet<_>>(),
                hashes.iter().copied().map(Into::into).collect()
            );
            for block in blocks {
                peers
                    .pruned
                    .peer_inbound
                    .send(Ok(Message::Block(block.into())))
                    .await
                    .unwrap();
            }
            let Response::Blocks(received) = retry.await.unwrap() else {
                panic!("the retry returns the requested blocks");
            };
            assert_eq!(received.len(), hashes.len());
            assert_eq!(
                received
                    .into_iter()
                    .map(|block| block.available().unwrap().0.hash())
                    .collect::<HashSet<_>>(),
                hashes
            );
            peers.set.ready().await.unwrap();
            assert!(peers.set.ready_services.contains_key(&peers.archive.addr));
            assert_eq!(peers.archive.written_now().await, None);

            // A known source still gets a chance to serve a block. Success restores its
            // archive preference for subsequent requests without a known source.
            for source in [Some(peers.archive.addr), None] {
                let hashes = iter::once(first.hash()).collect();
                let request = match source {
                    Some(addr) => Request::BlocksByHashFrom {
                        hashes,
                        source: crate::PeerSource::LegacySocket(addr),
                    },
                    None => Request::BlocksByHash(hashes),
                };
                let response = peers.set.ready().await.unwrap().call(request);
                assert_eq!(
                    StoragePeers::next_message(&mut peers.archive).await,
                    Message::GetData(vec![first.hash().into()])
                );
                assert_eq!(peers.pruned.written_now().await, None);
                peers
                    .archive
                    .peer_inbound
                    .send(Ok(Message::Block(first.clone().into())))
                    .await
                    .unwrap();
                assert!(matches!(response.await, Ok(Response::Blocks(_))));
            }
        }
    }
}

/// Failed peers remain usable when every candidate has left a block request unanswered.
#[tokio::test(start_paused = true)]
async fn pruned_routing_retries_when_all_candidates_left_blocks_unanswered() {
    let _init_guard = zakura_test::init();
    let mut peers = StoragePeers::new().await;
    for addr in [peers.archive.addr, peers.pruned.addr] {
        let response = peers
            .set
            .ready()
            .await
            .unwrap()
            .call(Request::BlocksByHashFrom {
                hashes: iter::once(BLOCK_HASH).collect(),
                source: crate::PeerSource::LegacySocket(addr),
            });
        let peer = if addr == peers.archive.addr {
            &mut peers.archive
        } else {
            &mut peers.pruned
        };
        StoragePeers::next_message(peer).await;
        tokio::time::advance(crate::constants::REQUEST_TIMEOUT).await;
        assert!(response.await.is_err());
    }

    let _retry = peers
        .set
        .ready()
        .await
        .unwrap()
        .call(StoragePeers::block_request());
    assert_eq!(
        StoragePeers::next_message(&mut peers.archive).await,
        Message::GetData(vec![BLOCK_HASH.into()])
    );
}

impl StoragePeers {
    fn find_blocks_request() -> Request {
        Request::FindBlocks {
            known_blocks: vec![BLOCK_HASH],
            stop: None,
        }
    }

    /// An `inv` with several blocks, which answers `getblocks` without advertising any of them.
    fn find_blocks_reply() -> Message {
        Message::Inv(vec![BLOCK_HASH.into(), block::Hash([0x88; 32]).into()])
    }
}

/// A pruned peer leaves a `getblocks` from below its retained range unanswered, so a syncing
/// node sends `getblocks` to the archive peer.
#[tokio::test(start_paused = true)]
async fn pruned_routing_findblocks_prefers_archive_while_syncing() {
    let _init_guard = zakura_test::init();
    let mut peers = StoragePeers::new().await;

    for _ in 0..REPEATS {
        let response = peers
            .set
            .ready()
            .await
            .unwrap()
            .call(StoragePeers::find_blocks_request());
        assert!(matches!(
            StoragePeers::next_message(&mut peers.archive).await,
            Message::GetBlocks { .. }
        ));
        assert_eq!(peers.pruned.written_now().await, None);
        peers
            .archive
            .peer_inbound
            .send(Ok(StoragePeers::find_blocks_reply()))
            .await
            .unwrap();
        response.await.unwrap();
    }
}

/// With no archive peer connected, a syncing node still sends `getblocks` to a pruned peer.
#[tokio::test(start_paused = true)]
async fn pruned_routing_findblocks_falls_back_without_an_archive() {
    let _init_guard = zakura_test::init();
    let mut peers = StoragePeers::new().await;
    peers
        .set
        .call(Request::DisconnectPeer(peers.archive.addr))
        .await
        .unwrap();
    let _response = peers
        .set
        .ready()
        .await
        .unwrap()
        .call(StoragePeers::find_blocks_request());
    assert!(matches!(
        StoragePeers::next_message(&mut peers.pruned).await,
        Message::GetBlocks { .. }
    ));
}

/// Near the network tip a `getblocks` locator is inside every pruned peer's retained range, so
/// pruned peers share `getblocks` requests with the archive peer.
#[tokio::test(start_paused = true)]
async fn pruned_routing_findblocks_reaches_pruned_peers_near_the_tip() {
    let _init_guard = zakura_test::init();
    const REQUESTS: usize = 32;

    let mut peers = StoragePeers::new().await;
    reach_network_tip(&peers.tip);
    let request = StoragePeers::find_blocks_request();
    let found = StoragePeers::find_blocks_reply();

    // Both peers have the same load, so each request picks one of them at random.
    let mut pruned_requests = 0;
    for _ in 0..REQUESTS {
        let response = peers.set.ready().await.unwrap().call(request.clone());
        let selected = if peers.pruned.written_now().await.is_some() {
            pruned_requests += 1;
            &mut peers.pruned
        } else {
            assert!(matches!(
                StoragePeers::next_message(&mut peers.archive).await,
                Message::GetBlocks { .. }
            ));
            &mut peers.archive
        };
        selected.peer_inbound.send(Ok(found.clone())).await.unwrap();
        response.await.unwrap();
    }

    assert!(
        pruned_requests > 0,
        "the pruned peer received none of {REQUESTS} getblocks requests near the tip"
    );
}

#[tokio::test(start_paused = true)]
async fn pruned_routing_pruned_notfound_retries_archive_without_disconnect() {
    let _init_guard = zakura_test::init();
    let mut peers = StoragePeers::new().await;
    peers
        .inventory
        .send(InventoryStatus::new_available(
            BLOCK_HASH.into(),
            peers.pruned.addr,
        ))
        .unwrap();
    let response = peers
        .set
        .ready()
        .await
        .unwrap()
        .call(StoragePeers::block_request());
    StoragePeers::next_message(&mut peers.pruned).await;
    peers
        .pruned
        .peer_inbound
        .send(Ok(Message::NotFound(vec![BLOCK_HASH.into()])))
        .await
        .unwrap();
    assert!(response.await.is_err());
    let _retry = peers
        .set
        .ready()
        .await
        .unwrap()
        .call(StoragePeers::block_request());
    assert_eq!(
        StoragePeers::next_message(&mut peers.archive).await,
        Message::GetData(vec![BLOCK_HASH.into()])
    );
    assert!(peers.set.ready_services.contains_key(&peers.pruned.addr));
    assert_eq!(peers.pruned.written_now().await, None);
}

/// One archive peer among several pruned peers, all ready and equally loaded.
struct ArchiveAmongPruned {
    set: PeerSet<TestDiscover, MockChainTip>,
    _guard: PeerSetGuard,
    tip: MockChainTipSender,
    archive: PeerSocketAddr,
    candidates: HashSet<PeerSocketAddr>,
    /// The peers' ends of the connections, which keep them open.
    _peers: Vec<TestPeer>,
}

impl ArchiveAmongPruned {
    const PRUNED_PEERS: u16 = 9;

    async fn new() -> Self {
        let mut peers = vec![TestPeer::spawn_with_services(
            1,
            PeerServices::NODE_NETWORK,
            None,
        )];
        peers.extend((0..Self::PRUNED_PEERS).map(|i| {
            TestPeer::spawn_with_services(
                2 + i,
                PeerServices::NODE_NETWORK | PeerServices::NODE_PRUNED,
                None,
            )
        }));
        let archive = peers[0].addr;
        let (minimum, tip) = MinimumPeerVersion::with_mock_chain_tip(&Network::Mainnet);
        let (mut set, guard) = PeerSetBuilder::new()
            .with_discover(discover(
                peers.iter_mut().map(TestPeer::discovered).collect(),
            ))
            .with_minimum_peer_version(minimum)
            .max_conns_per_ip(peers.len())
            .build();
        set.ready().await.expect("all peers are ready");
        let candidates: HashSet<_> = set.ready_services.keys().copied().collect();
        assert_eq!(candidates.len(), peers.len());

        Self {
            set,
            _guard: guard,
            tip,
            archive,
            candidates,
            _peers: peers,
        }
    }

    /// Returns how many of `selections` block body selections pick the archive peer.
    fn archive_selections(&self, selections: usize) -> usize {
        (0..selections)
            .filter(|_| self.set.select_block_body_peer(&self.candidates) == Some(self.archive))
            .count()
    }
}

/// A syncing node can ask for blocks pruned peers have deleted, so an unflagged peer that has
/// not left a block request unanswered keeps priority.
#[tokio::test(start_paused = true)]
async fn pruned_routing_skips_pruned_peers_while_syncing() {
    let _init_guard = zakura_test::init();
    const SELECTIONS: usize = 200;

    let peers = ArchiveAmongPruned::new().await;
    assert_eq!(
        peers.archive_selections(SELECTIONS),
        SELECTIONS,
        "a pruned peer was selected before this node had a chain tip",
    );

    fall_behind_network_tip(&peers.tip);
    assert_eq!(
        peers.archive_selections(SELECTIONS),
        SELECTIONS,
        "a pruned peer was selected while this node was far behind the network tip",
    );
}

/// Near the network tip pruned peers hold every block this node asks for, so they share block
/// requests with the archive peer like any other peer.
#[tokio::test(start_paused = true)]
async fn pruned_routing_treats_pruned_peers_alike_near_the_tip() {
    let _init_guard = zakura_test::init();
    const SELECTIONS: usize = 4000;

    let peers = ArchiveAmongPruned::new().await;
    reach_network_tip(&peers.tip);

    // The archive is one of 10 equally loaded peers, so expect about 400 of 4000 selections.
    // If it also won whenever it was one of the two sampled peers, it would take about 800.
    // The bound is many standard deviations away from both.
    let archive_selections = peers.archive_selections(SELECTIONS);
    assert!(
        archive_selections < SELECTIONS * 3 / 20,
        "the archive took {archive_selections} of {SELECTIONS} selections near the tip"
    );
}

/// While syncing, `getblocks` goes to the one archive peer among many pruned peers.
#[tokio::test(start_paused = true)]
async fn pruned_routing_findblocks_skips_pruned_peers_while_syncing() {
    let _init_guard = zakura_test::init();
    const SELECTIONS: usize = 200;

    let peers = ArchiveAmongPruned::new().await;
    fall_behind_network_tip(&peers.tip);
    let request = StoragePeers::find_blocks_request();
    let archive_selections = (0..SELECTIONS)
        .filter(|_| peers.set.select_ready_p2c_peer(&request) == Some(peers.archive))
        .count();
    assert_eq!(
        archive_selections, SELECTIONS,
        "a pruned peer was selected for getblocks while this node was far behind the network tip",
    );
}

/// Pruned peers keep every header, so `getheaders` has no storage preference even while syncing.
#[tokio::test(start_paused = true)]
async fn pruned_routing_findheaders_reaches_pruned_peers_while_syncing() {
    let _init_guard = zakura_test::init();
    const SELECTIONS: usize = 4000;

    let peers = ArchiveAmongPruned::new().await;
    fall_behind_network_tip(&peers.tip);
    let request = Request::FindHeaders {
        known_blocks: vec![BLOCK_HASH],
        stop: None,
    };

    // The archive is one of 10 equally loaded peers, so expect about 400 of 4000 selections.
    let archive_selections = (0..SELECTIONS)
        .filter(|_| peers.set.select_ready_p2c_peer(&request) == Some(peers.archive))
        .count();
    assert!(
        archive_selections < SELECTIONS * 3 / 20,
        "the archive took {archive_selections} of {SELECTIONS} getheaders selections while syncing"
    );
}

/// While syncing, block requests wait for an archive peer that has no room for another request,
/// although an idle pruned peer is ready: the pruned peer would answer `notfound`.
#[tokio::test(start_paused = true)]
async fn pruned_routing_waits_for_busy_archive_while_syncing() {
    let _init_guard = zakura_test::init();
    let [first, second, third] = [0x01, 0x02, 0x03].map(|byte| block::Hash([byte; 32]));

    let mut peers = StoragePeers::new().await;

    // A connection holds one request it has written and one it has not taken yet.
    let first_response = peers.set.call(StoragePeers::block_request_for(first));
    assert_eq!(
        StoragePeers::next_message(&mut peers.archive).await,
        Message::GetData(vec![first.into()])
    );
    let _second_response = peers
        .set
        .ready()
        .await
        .expect("the archive peer has room for one more request")
        .call(StoragePeers::block_request_for(second));

    assert!(
        peers.waits_for_a_peer().await,
        "requests wait while the only archive peer is full",
    );
    assert_eq!(
        peers.pruned.written_now().await,
        None,
        "the idle pruned peer is not asked for a block",
    );

    // The archive answers its first request, which makes room for the third.
    peers
        .archive
        .peer_inbound
        .send(Ok(Message::NotFound(vec![first.into()])))
        .await
        .expect("connection is open");
    assert!(first_response.await.is_err());
    assert_eq!(
        StoragePeers::next_message(&mut peers.archive).await,
        Message::GetData(vec![second.into()])
    );
    let _third_response = peers
        .set
        .ready()
        .await
        .expect("the archive peer has room again")
        .call(StoragePeers::block_request_for(third));

    assert_eq!(peers.pruned.written_now().await, None);
}

/// A second announcement can finish the original download even before the registry sees it.
#[tokio::test(start_paused = true)]
async fn another_announcer_serves_transaction_after_miss_or_disconnect() {
    for (disconnect, second_has_body) in [(false, true), (true, true), (false, false)] {
        let mut first = TestPeer::spawn(8233);
        let mut second = TestPeer::spawn(8234);
        let (set, mut guard) =
            peer_set_with_peers(&mut [&mut first, &mut second], crate::Config::default());
        let observed = set.tx_announcers.clone();
        let (driver, _adverts) =
            crate::peer_set::driver::spawn(set, zakura_rt::sync::CancellationToken::new());
        let tx = test_transaction();
        let id = tx.id();
        let response = tokio::spawn(driver.clone().oneshot(Request::TransactionsByIdFrom {
            ids: [id].into(),
            source: crate::PeerSource::LegacySocket(first.addr),
        }));
        assert_eq!(
            StoragePeers::next_message(&mut first).await,
            Message::GetData(vec![id.into()])
        );
        second
            .peer_inbound
            .send(Ok(Message::Inv(vec![id.into()])))
            .await
            .unwrap();
        let advert = second
            .inbound_service
            .expect_request(Request::AdvertiseTransactionIds(
                [id].into(),
                Some(crate::PeerSource::LegacySocket(second.addr)),
            ))
            .await;
        // Exercise both delivery orders. On disconnect only the inventory update has arrived.
        if disconnect {
            guard
                .inventory_sender()
                .as_ref()
                .unwrap()
                .send(InventoryStatus::new_available(id.into(), second.addr))
                .unwrap();
        } else {
            observed.observe(advert.request());
        }
        advert.respond(Response::Nil);
        assert_eq!(second.written_now().await, None);
        if disconnect {
            drop(first.peer_inbound);
        } else {
            first
                .peer_inbound
                .send(Ok(Message::NotFound(vec![id.into()])))
                .await
                .unwrap();
        }
        assert_eq!(
            StoragePeers::next_message(&mut second).await,
            Message::GetData(vec![id.into()])
        );
        if !second_has_body {
            second
                .peer_inbound
                .send(Ok(Message::NotFound(vec![id.into()])))
                .await
                .unwrap();
            assert!(response.await.unwrap().is_err());
            assert_eq!(second.written_now().await, None);
            continue;
        }
        second
            .peer_inbound
            .send(Ok(Message::Tx(tx.clone())))
            .await
            .unwrap();
        assert!(
            matches!(response.await.unwrap().unwrap(), Response::Transactions(items)
            if matches!(&items[..], [crate::InventoryResponse::Available((body, _))] if body.id() == id))
        );
    }
}

/// Waiting for an archive peer to serve a block must not delay a transaction that a
/// ready pruned peer can serve after the advertiser wait expires.
#[tokio::test(start_paused = true)]
async fn held_transaction_falls_back_while_archive_readiness_is_pending() {
    let _init_guard = zakura_test::init();
    let mut peers = StoragePeers::new().await;
    reach_network_tip(&peers.tip);

    let [first, second, held] =
        [1, 2, 3].map(|byte| UnminedTxId::Legacy(transaction::Hash([byte; 32])));
    let archive = peers.archive.addr;
    let from_archive = |id| Request::TransactionsByIdFrom {
        ids: [id].into(),
        source: crate::PeerSource::LegacySocket(archive),
    };
    let _first = peers.set.call(from_archive(first));
    assert_eq!(
        StoragePeers::next_message(&mut peers.archive).await,
        Message::GetData(vec![first.into()])
    );
    let _second = peers.set.ready().await.unwrap().call(from_archive(second));
    let _held = peers.set.ready().await.unwrap().call(from_archive(held));
    assert_eq!(peers.set.held_tx_requests.len(), 1);

    fall_behind_network_tip(&peers.tip);
    assert!(peers.set.awaits_archive_block_source());
    let (mut driver, _adverts) =
        crate::peer_set::driver::spawn(peers.set, zakura_rt::sync::CancellationToken::new());
    // Let the idle driver arm the held transaction's deadline before queuing the block.
    assert_eq!(peers.pruned.written_now().await, None);
    let _block = driver
        .ready()
        .await
        .unwrap()
        .call(StoragePeers::block_request());
    assert_eq!(peers.pruned.written_now().await, None);

    tokio::time::advance(Duration::from_millis(1999)).await;
    assert_eq!(peers.pruned.written_now().await, None);
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(
        peers.pruned.written_now().await,
        Some(Message::GetData(vec![held.into()]))
    );
}

/// Near the network tip a full archive peer does not hold requests back: the idle pruned peer
/// keeps the recent blocks, so it takes the next block request.
#[tokio::test(start_paused = true)]
async fn pruned_routing_uses_idle_pruned_peer_near_the_tip() {
    let _init_guard = zakura_test::init();
    let [first, second, third] = [0x01, 0x02, 0x03].map(|byte| block::Hash([byte; 32]));

    let mut peers = StoragePeers::new().await;

    // While this node is syncing, both requests go to the archive peer and fill it.
    let _first_response = peers.set.call(StoragePeers::block_request_for(first));
    assert_eq!(
        StoragePeers::next_message(&mut peers.archive).await,
        Message::GetData(vec![first.into()])
    );
    let _second_response = peers
        .set
        .ready()
        .await
        .expect("the archive peer has room for one more request")
        .call(StoragePeers::block_request_for(second));

    reach_network_tip(&peers.tip);

    assert!(
        !peers.waits_for_a_peer().await,
        "near the tip, requests do not wait for the archive peer",
    );
    let _third_response = peers.set.call(StoragePeers::block_request_for(third));
    assert_eq!(
        StoragePeers::next_message(&mut peers.pruned).await,
        Message::GetData(vec![third.into()])
    );
}

/// A zcashd sidecar that has no block this node lacks is not an archive block source, although
/// it does not advertise the pruned hint: zcashd would leave the request unanswered.
#[tokio::test(start_paused = true)]
async fn pruned_routing_does_not_treat_the_sidecar_as_an_archive() {
    let _init_guard = zakura_test::init();
    const SELECTIONS: usize = 200;

    let sidecar_ip = std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
    let sidecar_addr: PeerSocketAddr = std::net::SocketAddr::new(sidecar_ip, 1).into();
    let archive_addr: PeerSocketAddr = "10.0.0.1:2".parse().expect("valid address");

    let (sidecar, _sidecar_harness) = ClientTestHarness::build()
        .with_version(crate::constants::CURRENT_NETWORK_PROTOCOL_VERSION)
        .with_connected_addr(ConnectedAddr::new_inbound_direct(sidecar_addr))
        .finish();
    let (archive, _archive_harness) = ClientTestHarness::build()
        .with_version(crate::constants::CURRENT_NETWORK_PROTOCOL_VERSION)
        .with_connected_addr(ConnectedAddr::new_outbound_direct(archive_addr))
        .finish();

    let (minimum, _tip) = MinimumPeerVersion::with_mock_chain_tip(&Network::Mainnet);
    let (mut set, _guard) = PeerSetBuilder::new()
        .with_block_gossip_peer_ips(vec![sidecar_ip])
        .with_discover(discover(vec![
            (sidecar_addr, sidecar.into()),
            (archive_addr, archive.into()),
        ]))
        .with_minimum_peer_version(minimum)
        .max_conns_per_ip(2)
        .build();
    set.ready().await.expect("both peers are ready");
    let candidates: HashSet<_> = set.ready_services.keys().copied().collect();
    assert_eq!(candidates.len(), 2);

    let archive_selections = (0..SELECTIONS)
        .filter(|_| set.select_block_body_peer(&candidates) == Some(archive_addr))
        .count();

    assert_eq!(
        archive_selections, SELECTIONS,
        "the sidecar was selected for a block while an archive peer was ready",
    );
}

/// A peer that advertises no services, such as an older Zakura pruned node, lacks the pruned hint,
/// so a syncing node treats it as an archive candidate and asks it instead of a peer with the hint.
#[tokio::test(start_paused = true)]
async fn pruned_routing_treats_peers_without_services_as_archive() {
    let _init_guard = zakura_test::init();
    const SELECTIONS: usize = 200;

    let mut no_services = TestPeer::spawn_with_services(1, PeerServices::empty(), None);
    let mut pruned = TestPeer::spawn_with_services(
        2,
        PeerServices::NODE_NETWORK | PeerServices::NODE_PRUNED,
        None,
    );
    let (minimum, _tip) = MinimumPeerVersion::with_mock_chain_tip(&Network::Mainnet);
    let (mut set, _guard) = PeerSetBuilder::new()
        .with_discover(discover(vec![
            no_services.discovered(),
            pruned.discovered(),
        ]))
        .with_minimum_peer_version(minimum)
        .max_conns_per_ip(2)
        .build();
    set.ready().await.expect("both peers are ready");
    let candidates: HashSet<_> = set.ready_services.keys().copied().collect();
    assert_eq!(candidates.len(), 2);

    let no_services_selections = (0..SELECTIONS)
        .filter(|_| set.select_block_body_peer(&candidates) == Some(no_services.addr))
        .count();

    // While syncing, the peer with the pruned hint is left out of the candidates.
    assert_eq!(
        no_services_selections, SELECTIONS,
        "the peer without services must win every selection against a pruned peer",
    );
}

#[tokio::test(start_paused = true)]
async fn pruned_routing_transactions_still_use_pruned_advertisers() {
    let _init_guard = zakura_test::init();
    let mut peers = StoragePeers::new().await;
    let txid = test_transaction().id();
    peers
        .inventory
        .send(InventoryStatus::new_available(
            txid.into(),
            peers.pruned.addr,
        ))
        .unwrap();
    let _response = peers
        .set
        .ready()
        .await
        .unwrap()
        .call(Request::TransactionsById(iter::once(txid).collect()));
    assert_eq!(
        StoragePeers::next_message(&mut peers.pruned).await,
        Message::GetData(vec![txid.into()])
    );
    assert_eq!(peers.archive.written_now().await, None);
}

/// One source: the only advertiser of a block is awaiting a transaction response.
///
/// The peer set treats that client as ready, because its request channel has capacity. The block
/// request is routed to it, but the connection cannot write the `getdata` until the transaction
/// response arrives. Routing cannot avoid this wait, because no other peer advertised the block,
/// so the peer set falls back to the busy advertiser.
#[tokio::test(start_paused = true)]
async fn block_getdata_waits_behind_tx_response_on_only_advertiser() {
    let _init_guard = zakura_test::init();

    let mut source = TestPeer::spawn(1);
    let tx = test_transaction();

    let (tx_response, tx_getdata) = source
        .send_direct(Request::TransactionsById(iter::once(tx.id()).collect()))
        .await;
    assert_eq!(tx_getdata, Message::GetData(vec![tx.id().into()]));

    // The source advertises a block while its transaction response is outstanding.
    // The connection still reads peer messages, so the advert reaches the inbound service.
    source
        .peer_inbound
        .send(Ok(Message::Inv(vec![BLOCK_HASH.into()])))
        .await
        .expect("connection is open");
    source
        .inbound_service
        .expect_request_that(
            |request| matches!(request, Request::AdvertiseBlock(advert, _) if advert.hash == BLOCK_HASH),
        )
        .await
        .respond(Response::Nil);

    let (minimum_peer_version, _tip) = MinimumPeerVersion::with_mock_chain_tip(&Network::Mainnet);
    let (mut peer_set, mut guard) = PeerSetBuilder::new()
        .with_discover(discover(vec![source.discovered()]))
        .with_minimum_peer_version(minimum_peer_version)
        .build();
    guard
        .inventory_sender()
        .as_mut()
        .expect("guard has an inventory sender")
        .send(InventoryStatus::new_available(
            InventoryHash::Block(BLOCK_HASH),
            source.addr,
        ))
        .expect("peer set receives inventory");

    let peer_set = peer_set.ready().await.expect("peer set is ready");
    assert!(
        peer_set.ready_services.contains_key(&source.addr),
        "a client awaiting a response still reports ready",
    );
    assert!(
        !peer_set.ready_services[&source.addr].can_send_request_now(),
        "but its connection cannot write a request now",
    );

    let _block_response = peer_set.call(Request::BlocksByHash(iter::once(BLOCK_HASH).collect()));

    tokio::time::advance(Duration::from_millis(300)).await;
    assert_eq!(
        source.written_now().await,
        None,
        "block getdata is not written while the transaction response is outstanding",
    );

    source
        .peer_inbound
        .send(Ok(Message::Tx(tx.clone())))
        .await
        .expect("connection is open");
    let tx_response = tx_response.await.expect("transaction response arrives");
    assert!(matches!(tx_response, Response::Transactions(_)));

    assert_eq!(
        source.written_now().await,
        Some(Message::GetData(vec![BLOCK_HASH.into()])),
        "block getdata is written as soon as the transaction response arrives",
    );
}

/// Two connected peers: one awaiting a transaction response, one idle.
struct BusyAndIdleAdvertisers {
    peer_set: PeerSet<TestDiscover, MockChainTip>,
    _guard: PeerSetGuard,
    busy: TestPeer,
    idle: TestPeer,
    /// The transaction the busy peer has not answered yet.
    tx: UnminedTx,
    tx_response: BoxFuture<'static, Result<Response, crate::SharedPeerError>>,
}

/// Connects a busy and an idle advertiser of `inventory`, and adds them to a peer set.
///
/// Both peers have been connected for a while. The idle peer's last response took one second, so
/// its peak-EWMA load is higher than the busy peer's load, even though the busy peer has one request
/// outstanding. Load alone therefore selects the busy peer.
async fn busy_and_idle_advertisers(inventory: InventoryHash) -> BusyAndIdleAdvertisers {
    let mut busy = TestPeer::spawn(1);
    let mut idle = TestPeer::spawn(2);
    let tx = test_transaction();

    // Let the default RTT estimates decay, then give the idle peer a slow round trip.
    tokio::time::advance(Duration::from_secs(1000)).await;
    let nonce = Default::default();
    let (pong, ping) = idle.send_direct(Request::Ping(nonce)).await;
    assert_eq!(ping, Message::Ping(nonce));
    tokio::time::advance(Duration::from_secs(1)).await;
    idle.peer_inbound
        .send(Ok(Message::Pong(nonce)))
        .await
        .expect("connection is open");
    assert!(matches!(pong.await, Ok(Response::Pong(_))));

    let (tx_response, tx_getdata) = busy
        .send_direct(Request::TransactionsById(iter::once(tx.id()).collect()))
        .await;
    assert_eq!(tx_getdata, Message::GetData(vec![tx.id().into()]));

    let (minimum_peer_version, _tip) = MinimumPeerVersion::with_mock_chain_tip(&Network::Mainnet);
    let (mut peer_set, mut guard) = PeerSetBuilder::new()
        .with_discover(discover(vec![busy.discovered(), idle.discovered()]))
        .with_minimum_peer_version(minimum_peer_version)
        .max_conns_per_ip(2)
        .build();

    // The test inventory channel holds one change, so register each advert before the next.
    for addr in [busy.addr, idle.addr] {
        guard
            .inventory_sender()
            .as_mut()
            .expect("guard has an inventory sender")
            .send(InventoryStatus::new_available(inventory, addr))
            .expect("peer set receives inventory");
        peer_set.ready().await.expect("peer set is ready");
    }

    assert_eq!(
        peer_set
            .inventory_registry
            .advertising_peers(inventory)
            .copied()
            .collect::<HashSet<_>>(),
        HashSet::from([busy.addr, idle.addr]),
    );
    assert_eq!(
        peer_set
            .ready_services
            .keys()
            .copied()
            .collect::<HashSet<_>>(),
        HashSet::from([busy.addr, idle.addr]),
        "a client awaiting a response still reports ready",
    );
    assert!(
        peer_set.query_load(&busy.addr) < peer_set.query_load(&idle.addr),
        "load alone prefers the busy peer",
    );
    assert!(!peer_set.ready_services[&busy.addr].can_send_request_now());
    assert!(peer_set.ready_services[&idle.addr].can_send_request_now());

    BusyAndIdleAdvertisers {
        peer_set,
        _guard: guard,
        busy,
        idle,
        tx,
        tx_response: tx_response.boxed(),
    }
}

/// Alternate source: one advertiser is awaiting a transaction response, and another is idle.
///
/// The block `getdata` leaves immediately through the idle advertiser, and the busy peer's
/// transaction response still completes.
#[tokio::test(start_paused = true)]
async fn block_getdata_routes_to_idle_alternate_advertiser() {
    let _init_guard = zakura_test::init();

    let BusyAndIdleAdvertisers {
        mut peer_set,
        _guard,
        mut busy,
        mut idle,
        tx,
        tx_response,
    } = busy_and_idle_advertisers(InventoryHash::Block(BLOCK_HASH)).await;

    let _block_response = peer_set
        .ready()
        .await
        .expect("peer set is ready")
        .call(Request::BlocksByHash(iter::once(BLOCK_HASH).collect()));

    assert_eq!(
        idle.written_now().await,
        Some(Message::GetData(vec![BLOCK_HASH.into()])),
        "block getdata leaves through the idle advertiser without waiting",
    );

    busy.peer_inbound
        .send(Ok(Message::Tx(tx.clone())))
        .await
        .expect("connection is open");
    assert!(matches!(tx_response.await, Ok(Response::Transactions(_))));
    assert_eq!(
        busy.written_now().await,
        None,
        "the busy advertiser never receives the block request",
    );
}

/// A client marks an idle connection's slot busy when it sends a request.
///
/// Once the connection takes the request, the client is ready again, and the peer set can read the
/// slot before the connection task runs its next instruction.
#[tokio::test(start_paused = true)]
async fn sending_a_request_marks_an_idle_connection_busy() {
    let _init_guard = zakura_test::init();

    let mut peer = TestPeer::spawn(1);
    assert_eq!(peer.written_now().await, None);

    let client = peer.client.as_mut().expect("peer is not in a peer set");
    assert!(client.can_send_request_now());

    let _response = client
        .ready()
        .await
        .expect("test connection is ready")
        .call(Request::BlocksByHash(iter::once(BLOCK_HASH).collect()));

    // This test task has not yielded, so the connection task has not run.
    assert!(!client.can_send_request_now());
}

/// A peer that left its last block request unanswered does not win over a busy advertiser.
///
/// The peer's connection is free again after the request times out. Load balancing still applies,
/// and the timeout gave the peer a high load, so the block request goes to the busy advertiser.
#[tokio::test(start_paused = true)]
async fn withholding_advertiser_is_not_preferred_over_busy_advertiser() {
    let _init_guard = zakura_test::init();

    let mut busy = TestPeer::spawn(1);
    let mut withholder = TestPeer::spawn(2);
    let tx = test_transaction();

    // Let the default RTT estimates decay, so the timeout decides the load difference.
    tokio::time::advance(Duration::from_secs(1000)).await;

    let (withheld_response, withheld_getdata) = withholder
        .send_direct(Request::BlocksByHash(iter::once(BLOCK_HASH).collect()))
        .await;
    assert_eq!(withheld_getdata, Message::GetData(vec![BLOCK_HASH.into()]));
    tokio::time::advance(crate::constants::REQUEST_TIMEOUT).await;
    assert!(withheld_response.await.is_err());

    let (tx_response, _tx_getdata) = busy
        .send_direct(Request::TransactionsById(iter::once(tx.id()).collect()))
        .await;

    let inventory = InventoryHash::Block(BLOCK_HASH);
    let (minimum_peer_version, _tip) = MinimumPeerVersion::with_mock_chain_tip(&Network::Mainnet);
    let (mut peer_set, mut guard) = PeerSetBuilder::new()
        .with_discover(discover(vec![busy.discovered(), withholder.discovered()]))
        .with_minimum_peer_version(minimum_peer_version)
        .max_conns_per_ip(2)
        .build();
    for addr in [busy.addr, withholder.addr] {
        guard
            .inventory_sender()
            .as_mut()
            .expect("guard has an inventory sender")
            .send(InventoryStatus::new_available(inventory, addr))
            .expect("peer set receives inventory");
        peer_set.ready().await.expect("peer set is ready");
    }
    assert!(peer_set.ready_services[&withholder.addr].can_send_request_now());
    assert!(!peer_set.ready_services[&busy.addr].can_send_request_now());

    let _block_response = peer_set
        .ready()
        .await
        .expect("peer set is ready")
        .call(Request::BlocksByHash(iter::once(BLOCK_HASH).collect()));

    assert_eq!(
        withholder.written_now().await,
        None,
        "the withholding advertiser does not receive the retry",
    );

    busy.peer_inbound
        .send(Ok(Message::Tx(tx.clone())))
        .await
        .expect("connection is open");
    assert!(matches!(tx_response.await, Ok(Response::Transactions(_))));
    assert_eq!(
        busy.written_now().await,
        Some(Message::GetData(vec![BLOCK_HASH.into()])),
    );
}

/// Transaction requests keep today's load-based routing, so they still use a busy advertiser.
///
/// Only block requests avoid connections that are awaiting a response, so transaction downloads
/// are not pushed onto a smaller set of peers.
#[tokio::test(start_paused = true)]
async fn tx_getdata_routing_ignores_request_slot() {
    let _init_guard = zakura_test::init();

    let other_txid = UnminedTxId::Legacy(transaction::Hash([0x55; 32]));
    let BusyAndIdleAdvertisers {
        mut peer_set,
        _guard,
        mut busy,
        mut idle,
        tx,
        tx_response,
    } = busy_and_idle_advertisers(other_txid.into()).await;

    let _other_tx_response = peer_set
        .ready()
        .await
        .expect("peer set is ready")
        .call(Request::TransactionsById(iter::once(other_txid).collect()));

    assert_eq!(idle.written_now().await, None);

    busy.peer_inbound
        .send(Ok(Message::Tx(tx.clone())))
        .await
        .expect("connection is open");
    assert!(matches!(tx_response.await, Ok(Response::Transactions(_))));
    assert_eq!(
        busy.written_now().await,
        Some(Message::GetData(vec![other_txid.into()])),
        "the transaction request is written after the earlier response",
    );
}

/// Registers `peer` in `registry`, and records one answer of `answer_ms` for it if given.
fn measured_peer(
    peer: &mut TestPeer,
    registry: &crate::peer_registry::PeerRegistry,
    answer_ms: Option<u64>,
) -> (
    crate::peer_registry::PeerRegistryGuard,
    crate::peer_registry::PeerRegistryUpdater,
) {
    let (guard, updater) = registry.register_legacy(crate::peer_registry::ConnectedPeer {
        addr: peer.addr,
        user_agent: "test".into(),
        version: crate::constants::CURRENT_NETWORK_PROTOCOL_VERSION,
        start_height: block::Height(0),
        is_inbound: false,
        rtt: None,
        ping_sent_at: None,
    });
    if let Some(answer_ms) = answer_ms {
        updater.record_delivery_sample(
            crate::peer_registry::DeliverySampleKind::Block,
            Duration::from_millis(answer_ms),
            std::time::Instant::now(),
        );
    }
    peer.client
        .as_mut()
        .expect("peer is not yet in the peer set")
        .block_gossip
        .registry = Some(updater.clone());
    (guard, updater)
}

/// Builds a peer set from `peers`, each of which announced `BLOCK_HASH`, with
/// `[network.block_download_score_and_hedge]` set to `scored`.
async fn peer_set_with_block_advertisers(
    peers: &mut [&mut TestPeer],
    scored: bool,
) -> (PeerSet<TestDiscover, MockChainTip>, PeerSetGuard) {
    let mut config = crate::Config::default();
    config.block_download_score_and_hedge.enabled = scored;
    let (mut peer_set, mut guard) = peer_set_with_peers(peers, config);
    for peer in peers.iter() {
        announce_block(&mut peer_set, &mut guard, peer).await;
    }
    (peer_set, guard)
}

/// Builds a peer set from `peers` with `config`. No peer has announced anything yet.
fn peer_set_with_peers(
    peers: &mut [&mut TestPeer],
    config: crate::Config,
) -> (PeerSet<TestDiscover, MockChainTip>, PeerSetGuard) {
    let (minimum_peer_version, _tip) = MinimumPeerVersion::with_mock_chain_tip(&Network::Mainnet);
    PeerSetBuilder::new()
        .with_config(config)
        .with_discover(discover(
            peers.iter_mut().map(|peer| peer.discovered()).collect(),
        ))
        .with_minimum_peer_version(minimum_peer_version)
        .max_conns_per_ip(peers.len())
        .build()
}

/// Makes `peer` announce `BLOCK_HASH` to `peer_set`.
///
/// The test inventory channel holds one change, so each announcement is registered before the
/// next is sent.
async fn announce_block(
    peer_set: &mut PeerSet<TestDiscover, MockChainTip>,
    guard: &mut PeerSetGuard,
    peer: &TestPeer,
) {
    guard
        .inventory_sender()
        .as_mut()
        .expect("guard has an inventory sender")
        .send(InventoryStatus::new_available(
            InventoryHash::Block(BLOCK_HASH),
            peer.addr,
        ))
        .expect("peer set receives inventory");
    peer_set.ready().await.expect("peer set is ready");
}

/// Requests `BLOCK_HASH` through `peer_set`, and returns the response future.
async fn request_block(
    peer_set: &mut PeerSet<TestDiscover, MockChainTip>,
) -> impl std::future::Future<Output = Result<Response, BoxError>> {
    peer_set
        .ready()
        .await
        .expect("peer set is ready")
        .call(Request::BlocksByHash(iter::once(BLOCK_HASH).collect()))
}

/// With scoring on, of two idle announcers the one expected to answer sooner is asked.
#[tokio::test(start_paused = true)]
async fn scored_block_routing_asks_the_announcer_expected_to_answer_sooner() {
    let _init_guard = zakura_test::init();
    let registry = crate::peer_registry::PeerRegistry::default();
    let mut slow = TestPeer::spawn(1);
    let mut fast = TestPeer::spawn(2);
    let _measured = [
        measured_peer(&mut slow, &registry, Some(200)),
        measured_peer(&mut fast, &registry, Some(10)),
    ];

    let (mut peer_set, _guard) =
        peer_set_with_block_advertisers(&mut [&mut slow, &mut fast], true).await;
    let _response = request_block(&mut peer_set).await;

    assert_eq!(
        fast.written_now().await,
        Some(Message::GetData(vec![BLOCK_HASH.into()]))
    );
    assert_eq!(slow.written_now().await, None);
}

/// With scoring on, an announcer whose answers have not been measured loses to one whose have,
/// however slow.
#[tokio::test(start_paused = true)]
async fn scored_block_routing_prefers_a_measured_announcer() {
    let _init_guard = zakura_test::init();
    let registry = crate::peer_registry::PeerRegistry::default();
    let mut unmeasured = TestPeer::spawn(1);
    let mut measured = TestPeer::spawn(2);
    let _measured = [
        measured_peer(&mut unmeasured, &registry, None),
        measured_peer(&mut measured, &registry, Some(900)),
    ];

    let (mut peer_set, _guard) =
        peer_set_with_block_advertisers(&mut [&mut unmeasured, &mut measured], true).await;
    let _response = request_block(&mut peer_set).await;

    assert_eq!(
        measured.written_now().await,
        Some(Message::GetData(vec![BLOCK_HASH.into()]))
    );
    assert_eq!(unmeasured.written_now().await, None);
}

/// With scoring off, the choice between equally loaded announcers ignores their scores, so the
/// slower one is still sometimes asked.
#[tokio::test(start_paused = true)]
async fn unscored_block_routing_ignores_answer_times() {
    let _init_guard = zakura_test::init();
    let mut slow_was_asked = false;
    // Each trial asks the slower peer with probability 1/2.
    for _ in 0..20 {
        let registry = crate::peer_registry::PeerRegistry::default();
        let mut slow = TestPeer::spawn(1);
        let mut fast = TestPeer::spawn(2);
        let _measured = [
            measured_peer(&mut slow, &registry, Some(200)),
            measured_peer(&mut fast, &registry, Some(10)),
        ];
        let (mut peer_set, _guard) =
            peer_set_with_block_advertisers(&mut [&mut slow, &mut fast], false).await;
        let _response = request_block(&mut peer_set).await;

        if slow.written_now().await.is_some() {
            slow_was_asked = true;
            break;
        }
    }
    assert!(slow_was_asked, "load-based routing does not read scores");
}

/// Another block, for checking how a peer is treated after it missed `BLOCK_HASH`.
const OTHER_BLOCK_HASH: block::Hash = block::Hash([0x78; 32]);

/// Makes `peer` announce `hash` to `peer_set`.
async fn announce_hash(
    peer_set: &mut PeerSet<TestDiscover, MockChainTip>,
    guard: &mut PeerSetGuard,
    peer: &TestPeer,
    hash: block::Hash,
) {
    guard
        .inventory_sender()
        .as_mut()
        .expect("guard has an inventory sender")
        .send(InventoryStatus::new_available(
            InventoryHash::Block(hash),
            peer.addr,
        ))
        .expect("peer set receives inventory");
    peer_set.ready().await.expect("peer set is ready");
}

/// With scoring enabled, an announcer that replied `notfound` keeps its score and loses
/// preference until a subsequent delivery verifies or the miss expires.
#[tokio::test(start_paused = true)]
async fn an_announcer_that_does_not_deliver_its_block_is_not_preferred_next() {
    let _init_guard = zakura_test::init();
    let registry = crate::peer_registry::PeerRegistry::default();
    let mut missing = TestPeer::spawn(1);
    let mut other = TestPeer::spawn(2);
    let (_missing_guard, missing_score) = measured_peer(&mut missing, &registry, Some(10));
    let _other = measured_peer(&mut other, &registry, Some(100));

    let mut config = crate::Config::default();
    config.block_download_score_and_hedge.enabled = true;
    let (mut peer_set, mut guard) = peer_set_with_peers(&mut [&mut missing, &mut other], config);
    announce_block(&mut peer_set, &mut guard, &missing).await;
    let response = request_block(&mut peer_set).await;
    assert_eq!(
        missing.written_now().await,
        Some(Message::GetData(vec![BLOCK_HASH.into()]))
    );
    missing
        .peer_inbound
        .send(Ok(Message::NotFound(vec![BLOCK_HASH.into()])))
        .await
        .expect("connection is open");
    assert!(response.await.is_err(), "the peer did not have the block");
    assert_eq!(
        missing_score.delivery_score(),
        Some(Duration::from_millis(10)),
        "a missed block leaves the score alone"
    );

    announce_hash(&mut peer_set, &mut guard, &missing, OTHER_BLOCK_HASH).await;
    announce_hash(&mut peer_set, &mut guard, &other, OTHER_BLOCK_HASH).await;
    let _next = peer_set
        .ready()
        .await
        .expect("peer set is ready")
        .call(Request::BlocksByHash(
            iter::once(OTHER_BLOCK_HASH).collect(),
        ));
    assert_eq!(
        other.written_now().await,
        Some(Message::GetData(vec![OTHER_BLOCK_HASH.into()])),
        "the slower announcer is asked, because the faster one missed its last block"
    );
    assert_eq!(missing.written_now().await, None);
}

/// With block source scoring off, an announcer that answers its block request with `notfound`
/// is still offered for the next announced block, as without scoring.
#[tokio::test(start_paused = true)]
async fn without_scoring_an_announcer_that_missed_its_block_is_still_preferred() {
    let _init_guard = zakura_test::init();
    let mut missing = TestPeer::spawn(1);
    let mut other = TestPeer::spawn(2);

    let (mut peer_set, mut guard) =
        peer_set_with_peers(&mut [&mut missing, &mut other], crate::Config::default());
    announce_block(&mut peer_set, &mut guard, &missing).await;
    let response = request_block(&mut peer_set).await;
    assert_eq!(
        missing.written_now().await,
        Some(Message::GetData(vec![BLOCK_HASH.into()]))
    );
    missing
        .peer_inbound
        .send(Ok(Message::NotFound(vec![BLOCK_HASH.into()])))
        .await
        .expect("connection is open");
    assert!(response.await.is_err(), "the peer did not have the block");

    peer_set.ready().await.expect("peer set is ready");
    let missed = &peer_set.ready_services[&missing.addr];
    assert!(
        !missed.is_preferred_block_source(true),
        "the miss is recorded, for when scoring is switched on"
    );
    assert!(missed.is_preferred_block_source(peer_set.block_download_score_and_hedge));
    let (_, choice) = peer_set
        .select_block_advertiser(&HashSet::from([missing.addr, other.addr]))
        .expect("both announcers are idle");
    assert_eq!(
        choice.candidates, 2,
        "both announcers are offered, including the one that missed"
    );
}

/// A peer that announced a block and does not deliver it to a second request is not preferred
/// for the next announced block either.
#[tokio::test(start_paused = true)]
async fn an_announcer_that_does_not_deliver_a_second_request_is_not_preferred_next() {
    let _init_guard = zakura_test::init();
    let registry = crate::peer_registry::PeerRegistry::default();
    let mut far = TestPeer::spawn(1);
    let mut near = TestPeer::spawn(2);
    let mut other = TestPeer::spawn(3);
    let _far = measured_peer(&mut far, &registry, Some(230));
    let (_near_guard, near_score) = measured_peer(&mut near, &registry, Some(10));
    let _other = measured_peer(&mut other, &registry, Some(100));
    let (mut peer_set, mut guard) =
        peer_set_with_second_requests(&mut [&mut far, &mut near, &mut other]);

    announce_block(&mut peer_set, &mut guard, &far).await;
    let attempt = crate::BlockHedge::new(tokio::time::Instant::now());
    let _first = request_primary(&mut peer_set, &attempt).await;
    assert!(far.written_now().await.is_some(), "the first peer is asked");
    announce_block(&mut peer_set, &mut guard, &near).await;
    let second = request_second(&mut peer_set, &attempt, 30).await;
    assert_eq!(
        near.written_now().await,
        Some(Message::GetData(vec![BLOCK_HASH.into()]))
    );
    near.peer_inbound
        .send(Ok(Message::NotFound(vec![BLOCK_HASH.into()])))
        .await
        .expect("connection is open");
    assert!(second.await.is_err(), "the peer did not have the block");
    assert_eq!(
        near_score.delivery_score(),
        Some(Duration::from_millis(10)),
        "a missed block leaves the score alone"
    );

    announce_hash(&mut peer_set, &mut guard, &near, OTHER_BLOCK_HASH).await;
    announce_hash(&mut peer_set, &mut guard, &other, OTHER_BLOCK_HASH).await;
    let _next = peer_set
        .ready()
        .await
        .expect("peer set is ready")
        .call(Request::BlocksByHash(
            iter::once(OTHER_BLOCK_HASH).collect(),
        ));
    assert_eq!(
        other.written_now().await,
        Some(Message::GetData(vec![OTHER_BLOCK_HASH.into()])),
        "the near announcer that missed its last block is passed over"
    );
    assert_eq!(near.written_now().await, None);
}

/// A peer set built from `peers` with `[network.block_download_score_and_hedge]` enabled, so it
/// chooses announcers by score and sends second block requests.
fn peer_set_with_second_requests(
    peers: &mut [&mut TestPeer],
) -> (PeerSet<TestDiscover, MockChainTip>, PeerSetGuard) {
    let mut config = crate::Config::default();
    config.block_download_score_and_hedge.enabled = true;
    peer_set_with_peers(peers, config)
}

/// Start the primary with the same download state that its second request will use.
async fn request_primary(
    peer_set: &mut PeerSet<TestDiscover, MockChainTip>,
    attempt: &crate::BlockHedge,
) -> impl std::future::Future<Output = Result<Response, BoxError>> {
    peer_set
        .ready()
        .await
        .unwrap()
        .call(Request::BlockByHashPrimary {
            hash: BLOCK_HASH,
            source: None,
            attempt: attempt.clone(),
        })
}

/// Advances the paused clock, then asks for a second request as the block downloader does,
/// once per download. The peer set holds the request and considers it on the maintenance pass
/// that follows, as its owner task does after every request.
async fn request_second(
    peer_set: &mut PeerSet<TestDiscover, MockChainTip>,
    attempt: &crate::BlockHedge,
    advance_ms: u64,
) -> BoxFuture<'static, Result<Response, BoxError>> {
    tokio::time::advance(Duration::from_millis(advance_ms)).await;
    let response = peer_set
        .ready()
        .await
        .unwrap()
        .call(Request::BlockByHashHedge {
            hash: BLOCK_HASH,
            attempt: attempt.clone(),
        });
    maintain(peer_set).await;
    response
}

/// Runs one maintenance pass, standing in for the owner task waking on a peer event or a timer.
async fn maintain(peer_set: &mut PeerSet<TestDiscover, MockChainTip>) {
    futures::future::poll_fn(|cx| std::task::Poll::Ready(peer_set.maintain(cx)))
        .await
        .expect("peer set maintenance succeeds");
}

/// Advances the paused clock, then runs one maintenance pass.
async fn maintain_after(peer_set: &mut PeerSet<TestDiscover, MockChainTip>, advance_ms: u64) {
    tokio::time::advance(Duration::from_millis(advance_ms)).await;
    maintain(peer_set).await;
}

/// Asserts that the peer set is still holding a second request, having asked no peer.
fn assert_held(response: &mut BoxFuture<'static, Result<Response, BoxError>>) {
    assert!(
        response.now_or_never().is_none(),
        "the second request is held until a peer qualifies"
    );
}

/// Asserts that a second request ended without asking any peer.
async fn assert_no_faster_source(
    response: impl std::future::Future<Output = Result<Response, BoxError>>,
) {
    let error = response
        .now_or_never()
        .expect("a second request that can no longer be sent ends at once")
        .expect_err("no block was requested");
    assert!(
        error.is::<crate::NoFasterBlockSource>(),
        "the answer says no faster peer was found: {error}"
    );
}

/// A peer that announces a block after the first request went out is asked too, once, when it
/// should deliver clearly sooner.
#[tokio::test(start_paused = true)]
async fn a_later_announcer_expected_to_deliver_sooner_gets_one_second_request() {
    let _init_guard = zakura_test::init();
    let registry = crate::peer_registry::PeerRegistry::default();
    let mut far = TestPeer::spawn(1);
    let mut near = TestPeer::spawn(2);
    let mut also_near = TestPeer::spawn(3);
    let _measured = [
        measured_peer(&mut far, &registry, Some(230)),
        measured_peer(&mut near, &registry, Some(50)),
        measured_peer(&mut also_near, &registry, Some(60)),
    ];
    let (mut peer_set, mut guard) =
        peer_set_with_second_requests(&mut [&mut far, &mut near, &mut also_near]);

    announce_block(&mut peer_set, &mut guard, &far).await;
    let attempt = crate::BlockHedge::new(tokio::time::Instant::now());
    let _first = request_primary(&mut peer_set, &attempt).await;
    assert_eq!(
        far.written_now().await,
        Some(Message::GetData(vec![BLOCK_HASH.into()]))
    );

    announce_block(&mut peer_set, &mut guard, &near).await;
    announce_block(&mut peer_set, &mut guard, &also_near).await;
    let _second = request_second(&mut peer_set, &attempt, 70).await;
    assert_eq!(
        near.written_now().await,
        Some(Message::GetData(vec![BLOCK_HASH.into()])),
        "the announcer expected to answer soonest is asked"
    );
    assert_eq!(
        far.written_now().await,
        None,
        "the first peer is not asked again"
    );

    assert_no_faster_source(request_second(&mut peer_set, &attempt, 10).await).await;
    assert_eq!(
        also_near.written_now().await,
        None,
        "a download gets at most one second request"
    );
    assert!(attempt.close(), "native fallback keeps a dispatched hedge");
    assert!(attempt.close(), "the downloader can still await that hedge");
}

/// A full block can take longer than the dual-stack legacy deadline to transfer. Once a legacy
/// connection owns the request, the deadline must not abandon it: no native peer may have the
/// block, as when a Zebra miner's block reaches dual nodes only over legacy connections.
#[tokio::test(start_paused = true)]
async fn dual_stack_deadline_keeps_a_block_request_a_legacy_peer_owns() -> Result<(), BoxError> {
    use crate::zakura::{ZakuraDualStackService, ZakuraSupervisorHandle};
    let _init_guard = zakura_test::init();
    let block: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_1_BYTES.zcash_deserialize_into()?;
    let hash = block.hash();
    let mut miner = TestPeer::spawn(1);
    let (mut peers, mut guard) = peer_set_with_peers(&mut [&mut miner], crate::Config::default());
    announce_hash(&mut peers, &mut guard, &miner, hash).await;
    let router = ZakuraDualStackService::new(
        tower::buffer::Buffer::new(peers, 4),
        ZakuraSupervisorHandle::new(1),
        true,
    );

    let mut download = tokio::spawn(router.oneshot(Request::block_by_hash(hash, None)));
    assert_eq!(
        miner.written_now().await,
        Some(Message::GetData(vec![hash.into()]))
    );
    tokio::time::advance(Duration::from_secs(10)).await;
    assert!(
        futures::poll!(&mut download).is_pending(),
        "the transfer outlives the dual-stack deadline"
    );

    miner
        .peer_inbound
        .send(Ok(Message::Block(block.into())))
        .await?;
    let Response::Blocks(blocks) = download.await?? else {
        panic!("expected a block response");
    };
    assert!(
        matches!(blocks.as_slice(), [crate::InventoryResponse::Available((block, _))] if block.hash() == hash),
        "the legacy peer delivered the block"
    );
    assert_eq!(miner.written_now().await, None, "the request was sent once");
    assert!(
        !miner.slot.announced_block_missed(),
        "the peer that delivered is not charged a miss"
    );
    Ok(())
}

/// Once a legacy connection owns the request, a native peer that has the block still gets
/// asked, so a silent legacy announcer cannot hold the block until the caller's timeout. The
/// silent announcer is charged a miss.
#[tokio::test(start_paused = true)]
async fn dual_stack_deadline_races_zakura_when_a_legacy_peer_stays_silent() -> Result<(), BoxError>
{
    use crate::zakura::{scripted_peer_handle, ZakuraDualStackService, ZakuraSupervisorHandle};
    let _init_guard = zakura_test::init();
    let block: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_1_BYTES.zcash_deserialize_into()?;
    let hash = block.hash();
    let mut silent = TestPeer::spawn(1);
    let (mut peers, mut guard) = peer_set_with_peers(&mut [&mut silent], crate::Config::default());
    announce_hash(&mut peers, &mut guard, &silent, hash).await;
    let supervisor = ZakuraSupervisorHandle::new(1);
    supervisor
        .register_handle_for_tests(scripted_peer_handle(
            Duration::ZERO,
            Some(Response::Blocks(vec![crate::InventoryResponse::Available(
                (block.into(), None),
            )])),
        ))
        .await;
    let router =
        ZakuraDualStackService::new(tower::buffer::Buffer::new(peers, 4), supervisor, true);

    let started = tokio::time::Instant::now();
    let download = tokio::spawn(router.oneshot(Request::block_by_hash(hash, None)));
    assert_eq!(
        silent.written_now().await,
        Some(Message::GetData(vec![hash.into()]))
    );
    let Response::Blocks(blocks) =
        tokio::time::timeout(crate::constants::REQUEST_TIMEOUT / 2, download).await???
    else {
        panic!("expected a block response");
    };
    assert!(
        matches!(blocks.as_slice(), [crate::InventoryResponse::Available((block, _))] if block.hash() == hash),
        "the native peer delivered the block"
    );
    assert!(started.elapsed() >= Duration::from_secs(3));
    let _ = silent.written_now().await;
    assert!(
        silent.slot.announced_block_missed(),
        "the silent announcer is charged a miss"
    );
    Ok(())
}

/// The dual-stack deadline still falls back to Zakura when the buffered legacy peer set holds
/// the request without handing it to a peer.
#[tokio::test(start_paused = true)]
async fn dual_stack_deadline_falls_back_when_no_legacy_peer_takes_the_request(
) -> Result<(), BoxError> {
    use crate::zakura::{ZakuraDualStackService, ZakuraSupervisorHandle};
    let _init_guard = zakura_test::init();
    let waiting_for_peers =
        tower::service_fn(|_: Request| futures::future::pending::<Result<Response, BoxError>>());
    let router = ZakuraDualStackService::new(
        tower::buffer::Buffer::new(waiting_for_peers, 4),
        ZakuraSupervisorHandle::new(1),
        true,
    );

    // The legacy wait ends at the 3 s deadline. The Zakura path then waits for a
    // ready peer and answers well within this bound.
    let started = tokio::time::Instant::now();
    let download = router.oneshot(Request::block_by_hash(BLOCK_HASH, None));
    let _ = tokio::time::timeout(Duration::from_secs(60), download)
        .await
        .expect("the deadline ends the legacy wait");
    assert!(started.elapsed() >= Duration::from_secs(3));
    Ok(())
}

/// A faster legacy announcer arriving during native fallback must not race a legacy
/// request that already returned notfound.
#[tokio::test(start_paused = true)]
async fn native_fallback_closes_the_legacy_hedge_window() -> Result<(), BoxError> {
    use crate::zakura::{
        ZakuraDualStackService, ZakuraPeerHandle, ZakuraPeerId, ZakuraSupervisorHandle,
    };
    use tokio::time::timeout;

    let registry = crate::peer_registry::PeerRegistry::default();
    let mut first = TestPeer::spawn(1);
    let mut later = TestPeer::spawn(2);
    let _measurements = [
        measured_peer(&mut first, &registry, Some(230)),
        measured_peer(&mut later, &registry, Some(5)),
    ];
    let (mut peers, mut guard) = peer_set_with_second_requests(&mut [&mut first, &mut later]);
    announce_block(&mut peers, &mut guard, &first).await;

    let supervisor = ZakuraSupervisorHandle::new(1);
    let (sender, mut native_requests) = zakura_rt::sync::mpsc::channel(1);
    supervisor
        .register_handle_for_tests(ZakuraPeerHandle::new_for_tests(
            ZakuraPeerId::new(vec![1; 32])?,
            sender,
        ))
        .await;
    let legacy = tower::buffer::Buffer::new(peers, 4);
    let router = ZakuraDualStackService::new(legacy, supervisor, true);
    let attempt = crate::BlockHedge::new(tokio::time::Instant::now());
    let primary = tokio::spawn(router.clone().oneshot(Request::BlockByHashPrimary {
        hash: BLOCK_HASH,
        source: None,
        attempt: attempt.clone(),
    }));
    let limit = Duration::from_millis(100);
    assert_eq!(
        timeout(limit, first.peer_outbound.next()).await?,
        Some(Message::GetData(vec![BLOCK_HASH.into()]))
    );
    first
        .peer_inbound
        .send(Ok(Message::NotFound(vec![BLOCK_HASH.into()])))
        .await?;
    let _native_request = timeout(limit, native_requests.recv())
        .await?
        .expect("native fallback was dispatched");

    guard
        .inventory_sender()
        .as_mut()
        .unwrap()
        .send(InventoryStatus::new_available(
            InventoryHash::Block(BLOCK_HASH),
            later.addr,
        ))?;
    let check = router.oneshot(Request::BlockByHashHedge {
        hash: BLOCK_HASH,
        attempt: attempt.clone(),
    });
    let result = timeout(limit, check).await;
    assert_eq!(
        later.written_now().await,
        None,
        "a late announcer must receive no getdata after the primary switched to native"
    );
    let error = result?.expect_err("native fallback closed the window");
    assert!(error.is::<crate::NoFasterBlockSource>());
    assert!(
        !attempt.close(),
        "the downloader has no dispatched hedge to drain"
    );
    primary.abort();
    Ok(())
}

/// A later announcer that is not clearly faster than the first request's remaining time is not
/// asked, until the first request stalls.
#[tokio::test(start_paused = true)]
async fn a_later_announcer_that_is_not_clearly_faster_is_asked_only_after_a_stall() {
    let _init_guard = zakura_test::init();
    let registry = crate::peer_registry::PeerRegistry::default();
    let mut far = TestPeer::spawn(1);
    let mut other = TestPeer::spawn(2);
    let _measured = [
        measured_peer(&mut far, &registry, Some(230)),
        measured_peer(&mut other, &registry, Some(120)),
    ];
    let (mut peer_set, mut guard) = peer_set_with_second_requests(&mut [&mut far, &mut other]);

    announce_block(&mut peer_set, &mut guard, &far).await;
    let attempt = crate::BlockHedge::new(tokio::time::Instant::now());
    let _first = request_primary(&mut peer_set, &attempt).await;
    announce_block(&mut peer_set, &mut guard, &other).await;

    let mut second = request_second(&mut peer_set, &attempt, 70).await;
    assert_held(&mut second);
    assert_eq!(other.written_now().await, None);

    // 730 ms is the stall point for a peer expected to answer in 230 ms.
    maintain_after(&mut peer_set, 660).await;
    assert_eq!(
        other.written_now().await,
        Some(Message::GetData(vec![BLOCK_HASH.into()])),
        "a stalled first request gets a second one"
    );
}

/// A stall can use a measured peer that announces after an unmeasured one.
#[tokio::test(start_paused = true)]
async fn a_stall_waits_for_a_measured_second_announcer() {
    let registry = crate::peer_registry::PeerRegistry::default();
    let mut first = TestPeer::spawn(1);
    let mut unknown = TestPeer::spawn(2);
    let mut measured = TestPeer::spawn(3);
    let _scores = [
        measured_peer(&mut first, &registry, Some(50)),
        measured_peer(&mut unknown, &registry, None),
        measured_peer(&mut measured, &registry, Some(100)),
    ];
    let (mut peers, mut guard) =
        peer_set_with_second_requests(&mut [&mut first, &mut unknown, &mut measured]);
    let attempt = crate::BlockHedge::new(tokio::time::Instant::now());
    assert!(
        attempt.elapsed_if_open().is_some(),
        "queueing does not fix the first score"
    );
    announce_block(&mut peers, &mut guard, &first).await;
    let _primary = request_primary(&mut peers, &attempt).await;
    announce_block(&mut peers, &mut guard, &unknown).await;
    let mut hedge = request_second(&mut peers, &attempt, 550).await;
    assert_held(&mut hedge);
    assert_eq!(unknown.written_now().await, None);
    announce_block(&mut peers, &mut guard, &measured).await;
    assert_eq!(
        measured.written_now().await,
        Some(Message::GetData(vec![BLOCK_HASH.into()]))
    );
    assert_eq!(unknown.written_now().await, None);
}

/// A first peer whose answers have not been measured gets no second request, even from a much
/// faster announcer and long after a measured peer's request would have stalled.
#[tokio::test(start_paused = true)]
async fn an_unmeasured_first_peer_gets_no_second_request() {
    let _init_guard = zakura_test::init();
    let registry = crate::peer_registry::PeerRegistry::default();
    let mut unmeasured = TestPeer::spawn(1);
    let mut near = TestPeer::spawn(2);
    let _measured = [
        measured_peer(&mut unmeasured, &registry, None),
        measured_peer(&mut near, &registry, Some(5)),
    ];
    let (mut peer_set, mut guard) =
        peer_set_with_second_requests(&mut [&mut unmeasured, &mut near]);

    announce_block(&mut peer_set, &mut guard, &unmeasured).await;
    let attempt = crate::BlockHedge::new(tokio::time::Instant::now());
    let _first = request_primary(&mut peer_set, &attempt).await;
    assert!(
        attempt.elapsed_if_open().is_none(),
        "the window closes once the unmeasured primary is dispatched"
    );
    announce_block(&mut peer_set, &mut guard, &near).await;

    assert_no_faster_source(request_second(&mut peer_set, &attempt, 10).await).await;
    assert_no_faster_source(request_second(&mut peer_set, &attempt, 2_000).await).await;
    assert_eq!(
        near.written_now().await,
        None,
        "nothing says the near announcer is faster than an unmeasured first peer"
    );
}

/// With second requests off, no second request is held or sent, however slow the first request.
#[tokio::test(start_paused = true)]
async fn without_second_requests_no_peer_is_asked_again() {
    let _init_guard = zakura_test::init();
    let registry = crate::peer_registry::PeerRegistry::default();
    let mut far = TestPeer::spawn(1);
    let mut near = TestPeer::spawn(2);
    let _measured = [
        measured_peer(&mut far, &registry, Some(230)),
        measured_peer(&mut near, &registry, Some(50)),
    ];
    let (mut peer_set, _guard) =
        peer_set_with_block_advertisers(&mut [&mut far, &mut near], false).await;

    let attempt = crate::BlockHedge::new(tokio::time::Instant::now());
    assert_no_faster_source(request_second(&mut peer_set, &attempt, 4_900).await).await;
    assert_eq!(far.written_now().await, None);
    assert_eq!(near.written_now().await, None);
}

#[tokio::test(start_paused = true)]
async fn a_closed_or_expired_window_gets_no_second_request() {
    let _init_guard = zakura_test::init();
    for (closed, age, should_send) in [(true, 10, false), (false, 5000, false), (false, 4999, true)]
    {
        let registry = crate::peer_registry::PeerRegistry::default();
        let mut far = TestPeer::spawn(1);
        let mut near = TestPeer::spawn(2);
        let _measured = [
            measured_peer(&mut far, &registry, Some(230)),
            measured_peer(&mut near, &registry, Some(50)),
        ];
        let (mut peer_set, mut guard) = peer_set_with_second_requests(&mut [&mut far, &mut near]);
        announce_block(&mut peer_set, &mut guard, &far).await;
        let attempt = crate::BlockHedge::new(tokio::time::Instant::now());
        let _primary = request_primary(&mut peer_set, &attempt).await;
        assert!(far.written_now().await.is_some());
        announce_block(&mut peer_set, &mut guard, &near).await;
        if closed {
            assert!(!attempt.close());
        }
        let response = request_second(&mut peer_set, &attempt, age).await;
        if !should_send {
            assert_no_faster_source(response).await;
        }
        assert_eq!(
            near.written_now().await,
            should_send.then(|| Message::GetData(vec![BLOCK_HASH.into()]))
        );
    }
}

#[tokio::test(start_paused = true)]
async fn queue_time_does_not_make_a_just_dispatched_request_stall() {
    let registry = crate::peer_registry::PeerRegistry::default();
    let mut first = TestPeer::spawn(1);
    let mut slower = TestPeer::spawn(2);
    let _measurements = [
        measured_peer(&mut first, &registry, Some(100)),
        measured_peer(&mut slower, &registry, Some(200)),
    ];
    let (mut peer_set, mut guard) = peer_set_with_second_requests(&mut [&mut first, &mut slower]);
    let trace_dir = tempfile::tempdir().unwrap();
    let trace = zakura_jsonl_trace::JsonlTracer::spawn_guard(trace_dir.path().to_owned());
    peer_set.legacy_peer_trace =
        crate::peer_set::legacy_peer_trace::LegacyPeerTrace::for_tests(&trace, false);
    let attempt = crate::BlockHedge::new(tokio::time::Instant::now());
    tokio::time::advance(Duration::from_millis(650)).await;
    announce_block(&mut peer_set, &mut guard, &first).await;
    let _first = request_primary(&mut peer_set, &attempt).await;
    announce_block(&mut peer_set, &mut guard, &slower).await;
    let mut second = request_second(&mut peer_set, &attempt, 0).await;
    assert_held(&mut second);
    maintain_after(&mut peer_set, 599).await;
    assert_held(&mut second);
    assert_eq!(slower.written_now().await, None);
    maintain_after(&mut peer_set, 1).await;
    assert_eq!(
        slower.written_now().await,
        Some(Message::GetData(vec![BLOCK_HASH.into()]))
    );
    slower
        .peer_inbound
        .send(Ok(Message::NotFound(vec![BLOCK_HASH.into()])))
        .await
        .unwrap();
    assert!(second.await.is_err());
    trace.shutdown().await;
    let rows = std::fs::read_to_string(trace_dir.path().join("legacy_peer_request.jsonl")).unwrap();
    let row = rows
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .find(|row| row["route"] == "hedge")
        .expect("the dispatched second request was traced");
    assert_eq!(row["first_request_waited_ms"], 600);
}

/// The connection processes replies in order even if the downloader reads them in reverse.
async fn assert_late_miss_keeps_recovered_announcer(hedge: bool) {
    let _init_guard = zakura_test::init();
    let registry = crate::peer_registry::PeerRegistry::default();
    let mut near = TestPeer::spawn(1);
    let mut other = TestPeer::spawn(2);
    let mut far = TestPeer::spawn(3);
    let _scores = [
        measured_peer(&mut near, &registry, Some(10)),
        measured_peer(&mut other, &registry, Some(100)),
        measured_peer(&mut far, &registry, Some(230)),
    ];
    let (mut set, mut guard) =
        peer_set_with_second_requests(&mut [&mut near, &mut other, &mut far]);
    let attempt = crate::BlockHedge::new(tokio::time::Instant::now());
    let _primary;
    let miss = if hedge {
        announce_block(&mut set, &mut guard, &far).await;
        _primary = request_primary(&mut set, &attempt).await;
        assert_eq!(
            far.written_now().await,
            Some(Message::GetData(vec![BLOCK_HASH.into()]))
        );
        announce_block(&mut set, &mut guard, &near).await;
        request_second(&mut set, &attempt, 30).await
    } else {
        announce_block(&mut set, &mut guard, &near).await;
        request_block(&mut set).await.boxed()
    };
    assert_eq!(
        near.written_now().await,
        Some(Message::GetData(vec![BLOCK_HASH.into()]))
    );
    near.peer_inbound
        .send(Ok(Message::NotFound(vec![BLOCK_HASH.into()])))
        .await
        .unwrap();

    // Keep the miss future alive and unpolled until this same connection delivers a block.
    let block: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_1_BYTES
        .zcash_deserialize_into()
        .unwrap();
    let hash = block.hash();
    announce_hash(&mut set, &mut guard, &near, hash).await;
    let recovery = set
        .ready()
        .await
        .unwrap()
        .call(StoragePeers::block_request_for(hash));
    assert_eq!(
        near.written_now().await,
        Some(Message::GetData(vec![hash.into()]))
    );
    near.peer_inbound
        .send(Ok(Message::Block(block.into())))
        .await
        .unwrap();
    let Response::Blocks(replies) = recovery.await.unwrap() else {
        panic!("expected a block response");
    };
    let (delivered, _) = replies[0]
        .available()
        .expect("the requested body was delivered");
    let probe: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
        .zcash_deserialize_into()
        .unwrap();
    let probe_hash = probe.hash();
    announce_hash(&mut set, &mut guard, &near, probe_hash).await;
    announce_hash(&mut set, &mut guard, &other, probe_hash).await;
    let before_verification = set
        .ready()
        .await
        .unwrap()
        .call(StoragePeers::block_request_for(probe_hash));
    assert_eq!(
        other.written_now().await,
        Some(Message::GetData(vec![probe_hash.into()])),
        "receiving a body leaves the faster announcer deprioritized until verification"
    );
    other
        .peer_inbound
        .send(Ok(Message::Block(probe.into())))
        .await
        .unwrap();
    assert!(matches!(before_verification.await, Ok(Response::Blocks(_))));
    delivered.record_verified();
    assert!(miss.await.is_err());

    announce_hash(&mut set, &mut guard, &near, OTHER_BLOCK_HASH).await;
    announce_hash(&mut set, &mut guard, &other, OTHER_BLOCK_HASH).await;
    let _next = set
        .ready()
        .await
        .unwrap()
        .call(StoragePeers::block_request_for(OTHER_BLOCK_HASH));
    assert_eq!(
        near.written_now().await,
        Some(Message::GetData(vec![OTHER_BLOCK_HASH.into()])),
        "the faster peer supplied a verified block after its miss and is preferred again"
    );
}

#[tokio::test(start_paused = true)]
async fn late_primary_miss_keeps_recovered_announcer() {
    assert_late_miss_keeps_recovered_announcer(false).await;
}

#[tokio::test(start_paused = true)]
async fn late_hedge_miss_keeps_recovered_announcer() {
    assert_late_miss_keeps_recovered_announcer(true).await;
}

/// Three single-transaction downloads from one advert, with the advertiser busy for the third.
struct BusyTxAdvertiser {
    /// The peer set, run by its owner task as in production, which routes held requests.
    peers: BoxCloneSyncService<Request, Response, BoxError>,
    _guard: PeerSetGuard,
    advertiser: TestPeer,
    other: TestPeer,
    /// The third transaction, which the advertiser can serve.
    tx: UnminedTx,
    txids: [UnminedTxId; 3],
    /// Kept so the advertiser's connection does not see the first two requests cancelled.
    _earlier: [BoxFuture<'static, Result<Response, BoxError>>; 2],
    third: BoxFuture<'static, Result<Response, BoxError>>,
}

/// How the third request in [`busy_tx_advertiser`] knows its advertiser.
#[derive(Clone, Copy)]
enum ThirdTxRequest {
    /// The peer set has seen the advertiser's advert for the third transaction.
    Advertised,
    /// Only the request names the advertiser, as the peer that sent the advert.
    NamesItsSource,
}

/// Connects an advertiser of three transactions and a peer that did not advertise them, then
/// asks for each transaction on its own, as the mempool does.
///
/// The advertiser's connection writes the first `getdata`, and its client holds the second until
/// the first response arrives. So the advertiser is busy when the third request is routed, while
/// the other peer is ready. Checks that the third request has not gone to the other peer.
///
/// With [`ThirdTxRequest::NamesItsSource`], the advert the peer set has seen lists only the first
/// two transactions, and the third request names the advertiser as the peer that sent its advert.
/// This is the mempool's request for a transaction whose advert reached it before the peer set's
/// inventory list.
async fn busy_tx_advertiser(third_request: ThirdTxRequest) -> BusyTxAdvertiser {
    let mut advertiser = TestPeer::spawn(1);
    let mut other = TestPeer::spawn(2);
    let tx = test_transaction();
    let txids = [
        UnminedTxId::Legacy(transaction::Hash([0x51; 32])),
        UnminedTxId::Legacy(transaction::Hash([0x52; 32])),
        tx.id(),
    ];
    let request = |txid: UnminedTxId| Request::TransactionsById(iter::once(txid).collect());

    let (peer_set, mut guard) =
        peer_set_with_peers(&mut [&mut advertiser, &mut other], crate::Config::default());
    let advertised = match third_request {
        ThirdTxRequest::Advertised => &txids[..],
        ThirdTxRequest::NamesItsSource => &txids[..2],
    };
    let advert: Vec<InventoryHash> = advertised.iter().copied().map(Into::into).collect();
    guard
        .inventory_sender()
        .as_mut()
        .expect("guard has an inventory sender")
        .send(
            InventoryChange::new_available_multi(&advert, advertiser.addr)
                .expect("the advert names transactions"),
        )
        .expect("peer set receives inventory");
    let (mut peers, _adverts) =
        crate::peer_set::driver::spawn(peer_set, zakura_rt::sync::CancellationToken::new());

    let first = peers
        .ready()
        .await
        .expect("peer set is ready")
        .call(request(txids[0]));
    assert_eq!(
        advertiser.written_now().await,
        Some(Message::GetData(vec![txids[0].into()])),
    );
    let second = peers
        .ready()
        .await
        .expect("peer set is ready")
        .call(request(txids[1]));
    assert_eq!(
        advertiser.written_now().await,
        None,
        "the second request waits behind the first response",
    );
    let third_request = match third_request {
        ThirdTxRequest::Advertised => request(txids[2]),
        ThirdTxRequest::NamesItsSource => Request::TransactionsByIdFrom {
            ids: iter::once(txids[2]).collect(),
            source: crate::PeerSource::LegacySocket(advertiser.addr),
        },
    };
    let third = peers
        .ready()
        .await
        .expect("peer set is ready")
        .call(third_request);
    assert_eq!(
        other.written_now().await,
        None,
        "the third request is not sent to a peer that never advertised it",
    );

    BusyTxAdvertiser {
        peers,
        _guard: guard,
        advertiser,
        other,
        tx,
        txids,
        _earlier: [first, second],
        third,
    }
}

/// A transaction request waits for its busy advertiser instead of going to a peer that never
/// advertised the transaction.
#[tokio::test(start_paused = true)]
async fn tx_getdata_waits_for_busy_advertiser() {
    let _init_guard = zakura_test::init();
    let mut batch = busy_tx_advertiser(ThirdTxRequest::Advertised).await;

    for answered in 0..2 {
        batch
            .advertiser
            .peer_inbound
            .send(Ok(Message::NotFound(vec![batch.txids[answered].into()])))
            .await
            .expect("connection is open");
        assert_eq!(
            batch.advertiser.written_now().await,
            Some(Message::GetData(vec![batch.txids[answered + 1].into()])),
            "the advertiser's connection takes its next request after each response",
        );
    }

    batch
        .advertiser
        .peer_inbound
        .send(Ok(Message::Tx(batch.tx)))
        .await
        .expect("connection is open");
    assert!(
        matches!(batch.third.await, Ok(Response::Transactions(_))),
        "the advertiser serves the held request",
    );
    assert_eq!(batch.other.written_now().await, None);
}

/// A held transaction request is routed as before once it has waited for its advertiser too long.
#[tokio::test(start_paused = true)]
async fn held_tx_getdata_asks_another_peer_after_the_wait() {
    let _init_guard = zakura_test::init();
    let mut batch = busy_tx_advertiser(ThirdTxRequest::Advertised).await;

    // The owner wakes itself at the deadline, without another request.
    tokio::time::advance(super::super::TX_ADVERTISER_WAIT).await;
    assert_eq!(
        batch.other.written_now().await,
        Some(Message::GetData(vec![batch.txids[2].into()])),
    );
    assert_eq!(batch.advertiser.written_now().await, None);
}

/// A held transaction request is routed as before when its only advertiser leaves the peer set.
#[tokio::test(start_paused = true)]
async fn held_tx_getdata_asks_another_peer_when_advertiser_disconnects() {
    let _init_guard = zakura_test::init();
    let mut batch = busy_tx_advertiser(ThirdTxRequest::Advertised).await;

    batch
        .peers
        .ready()
        .await
        .expect("peer set is ready")
        .call(Request::DisconnectPeer(batch.advertiser.addr))
        .await
        .expect("disconnect succeeds");
    assert_eq!(
        batch.other.written_now().await,
        Some(Message::GetData(vec![batch.txids[2].into()])),
    );
}

/// A transaction request waits for the busy peer it names as the advert's sender, even before
/// the peer set has seen that advert, instead of going to a peer that never advertised it.
///
/// Observed on mainnet: a wallet's transaction announced by one peer was asked of another, which
/// answered `notfound`, and the announcing peer never announced it again.
#[tokio::test(start_paused = true)]
async fn tx_getdata_waits_for_busy_request_source() {
    let _init_guard = zakura_test::init();
    let mut batch = busy_tx_advertiser(ThirdTxRequest::NamesItsSource).await;

    for answered in 0..2 {
        batch
            .advertiser
            .peer_inbound
            .send(Ok(Message::NotFound(vec![batch.txids[answered].into()])))
            .await
            .expect("connection is open");
        assert_eq!(
            batch.advertiser.written_now().await,
            Some(Message::GetData(vec![batch.txids[answered + 1].into()])),
            "the advertiser's connection takes its next request after each response",
        );
    }

    batch
        .advertiser
        .peer_inbound
        .send(Ok(Message::Tx(batch.tx)))
        .await
        .expect("connection is open");
    assert!(
        matches!(batch.third.await, Ok(Response::Transactions(_))),
        "the advertiser serves the held request",
    );
    assert_eq!(batch.other.written_now().await, None);
}

/// A request that waits for the peer it names still goes to another peer once it has waited too
/// long, as one that waits for a registered advertiser does.
#[tokio::test(start_paused = true)]
async fn tx_getdata_for_busy_request_source_asks_another_peer_after_the_wait() {
    let _init_guard = zakura_test::init();
    let mut batch = busy_tx_advertiser(ThirdTxRequest::NamesItsSource).await;

    tokio::time::advance(super::super::TX_ADVERTISER_WAIT).await;
    assert_eq!(
        batch.other.written_now().await,
        Some(Message::GetData(vec![batch.txids[2].into()])),
    );
    assert_eq!(batch.advertiser.written_now().await, None);
}

/// A transaction request goes to the ready peer it names as the advert's sender, even before the
/// peer set has seen that advert, rather than to a random ready peer.
#[tokio::test(start_paused = true)]
async fn tx_getdata_goes_to_ready_request_source() {
    let _init_guard = zakura_test::init();
    let mut source = TestPeer::spawn(1);
    let mut others = [TestPeer::spawn(2), TestPeer::spawn(3)];
    let [first, second] = &mut others;
    let (peer_set, guard) =
        peer_set_with_peers(&mut [&mut source, first, second], crate::Config::default());
    let (mut peers, _adverts) =
        crate::peer_set::driver::spawn(peer_set, zakura_rt::sync::CancellationToken::new());

    // With three idle peers, a random choice would miss the source at least once in eight.
    for byte in 0x61..0x69 {
        let txid = UnminedTxId::Legacy(transaction::Hash([byte; 32]));
        let response =
            peers
                .ready()
                .await
                .expect("peer set is ready")
                .call(Request::TransactionsByIdFrom {
                    ids: iter::once(txid).collect(),
                    source: crate::PeerSource::LegacySocket(source.addr),
                });
        assert_eq!(
            source.written_now().await,
            Some(Message::GetData(vec![txid.into()])),
            "the request goes to the peer that sent the advert",
        );
        source
            .peer_inbound
            .send(Ok(Message::NotFound(vec![txid.into()])))
            .await
            .expect("connection is open");
        assert!(response.await.is_err(), "the source did not have it");
    }
    for other in &mut others {
        assert_eq!(other.written_now().await, None);
    }
    drop(guard);
}

/// A request is not sent to the peer it names once that peer has said it does not have the
/// transaction, so a source cannot hold a request it will not answer.
#[tokio::test(start_paused = true)]
async fn tx_getdata_skips_request_source_that_is_missing_it() {
    let _init_guard = zakura_test::init();
    let mut source = TestPeer::spawn(1);
    let mut other = TestPeer::spawn(2);
    let txid = UnminedTxId::Legacy(transaction::Hash([0x71; 32]));
    let (peer_set, mut guard) =
        peer_set_with_peers(&mut [&mut source, &mut other], crate::Config::default());
    guard
        .inventory_sender()
        .as_mut()
        .expect("guard has an inventory sender")
        .send(InventoryStatus::new_missing(txid.into(), source.addr))
        .expect("peer set receives inventory");
    let (mut peers, _adverts) =
        crate::peer_set::driver::spawn(peer_set, zakura_rt::sync::CancellationToken::new());

    let _response =
        peers
            .ready()
            .await
            .expect("peer set is ready")
            .call(Request::TransactionsByIdFrom {
                ids: iter::once(txid).collect(),
                source: crate::PeerSource::LegacySocket(source.addr),
            });
    assert_eq!(
        other.written_now().await,
        Some(Message::GetData(vec![txid.into()])),
    );
    assert_eq!(source.written_now().await, None);
}

/// A peer set with second requests on, run by its owner task as in production.
///
/// Apart from the requests a test sends through it, only peer events and timers make the peer
/// set act, so a second request that goes out later was sent by one of those alone.
struct OwnedPeerSet {
    service: tower::util::BoxCloneSyncService<Request, Response, BoxError>,
    guard: PeerSetGuard,
    /// Stops the owner task when this drops.
    shutdown: zakura_rt::sync::CancellationToken,
}

impl Drop for OwnedPeerSet {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

type ResponseTask = tokio::task::JoinHandle<Result<Response, BoxError>>;

impl OwnedPeerSet {
    /// Hands a peer set built from `peers` to its owner task.
    fn spawn(peers: &mut [&mut TestPeer]) -> Self {
        let (peer_set, guard) = peer_set_with_second_requests(peers);
        let shutdown = zakura_rt::sync::CancellationToken::new();
        let (service, _advertiser) = crate::peer_set::driver::spawn(peer_set, shutdown.clone());
        Self {
            service,
            guard,
            shutdown,
        }
    }

    /// Makes `peer` announce `hash`. This sends the peer set no request.
    ///
    /// The test inventory channel holds one change, so the peer set has to take each
    /// announcement before the next: with the first request, or while it holds a second one.
    fn announce(&mut self, hash: block::Hash, peer: &TestPeer) {
        self.guard
            .inventory_sender()
            .as_mut()
            .expect("guard has an inventory sender")
            .send(InventoryStatus::new_available(
                InventoryHash::Block(hash),
                peer.addr,
            ))
            .expect("peer set receives inventory");
    }

    /// Downloads `hash` as the block downloader does: the first request, which goes to
    /// `first_peer`, then the one request for a second copy, which the peer set holds.
    ///
    /// Returns the download's shared state, and the tasks awaiting both responses.
    async fn download(
        &self,
        hash: block::Hash,
        first_peer: &mut TestPeer,
    ) -> (crate::BlockHedge, ResponseTask, ResponseTask) {
        let attempt = crate::BlockHedge::new(tokio::time::Instant::now());
        let first = tokio::spawn(self.service.clone().oneshot(Request::BlockByHashPrimary {
            hash,
            source: None,
            attempt: attempt.clone(),
        }));
        assert_eq!(
            first_peer.written_now().await,
            Some(Message::GetData(vec![hash.into()])),
            "the first announcer is asked"
        );
        let second = tokio::spawn(self.service.clone().oneshot(Request::BlockByHashHedge {
            hash,
            attempt: attempt.clone(),
        }));
        // Let the owner task take the second request.
        assert_eq!(first_peer.written_now().await, None);
        (attempt, first, second)
    }
}

/// A faster peer's announcement alone sends the held second request, and only one is sent.
#[tokio::test(start_paused = true)]
async fn a_held_second_request_is_sent_when_a_faster_peer_announces() {
    let _init_guard = zakura_test::init();
    let registry = crate::peer_registry::PeerRegistry::default();
    let mut far = TestPeer::spawn(1);
    let mut near = TestPeer::spawn(2);
    let mut also_near = TestPeer::spawn(3);
    let _measured = [
        measured_peer(&mut far, &registry, Some(230)),
        measured_peer(&mut near, &registry, Some(5)),
        measured_peer(&mut also_near, &registry, Some(6)),
    ];
    let mut peers = OwnedPeerSet::spawn(&mut [&mut far, &mut near, &mut also_near]);

    peers.announce(BLOCK_HASH, &far);
    let (attempt, _first, _second) = peers.download(BLOCK_HASH, &mut far).await;
    tokio::time::advance(Duration::from_millis(70)).await;
    assert_eq!(
        near.written_now().await,
        None,
        "nobody else has announced the block"
    );

    peers.announce(BLOCK_HASH, &near);
    assert_eq!(
        near.written_now().await,
        Some(Message::GetData(vec![BLOCK_HASH.into()])),
        "the announcement alone sends the held request"
    );
    assert!(attempt.close(), "the second request was dispatched");

    peers.announce(BLOCK_HASH, &also_near);
    assert_eq!(
        also_near.written_now().await,
        None,
        "a download gets at most one second request"
    );
    assert_eq!(far.written_now().await, None);
}

/// A faster announcer that is still answering another request is asked as soon as that answer
/// arrives, with no new announcement.
#[tokio::test(start_paused = true)]
async fn a_held_second_request_is_sent_when_a_busy_announcer_becomes_free() {
    let _init_guard = zakura_test::init();
    let registry = crate::peer_registry::PeerRegistry::default();
    let mut far = TestPeer::spawn(1);
    let mut near = TestPeer::spawn(2);
    let _measured = [
        measured_peer(&mut far, &registry, Some(230)),
        measured_peer(&mut near, &registry, Some(5)),
    ];
    let tx = test_transaction();
    let (tx_response, tx_getdata) = near
        .send_direct(Request::TransactionsById(iter::once(tx.id()).collect()))
        .await;
    assert_eq!(tx_getdata, Message::GetData(vec![tx.id().into()]));
    let mut peers = OwnedPeerSet::spawn(&mut [&mut far, &mut near]);

    peers.announce(BLOCK_HASH, &far);
    let (_attempt, _first, _second) = peers.download(BLOCK_HASH, &mut far).await;
    peers.announce(BLOCK_HASH, &near);
    assert_eq!(
        near.written_now().await,
        None,
        "an announcer awaiting a response is not asked"
    );

    near.peer_inbound
        .send(Ok(Message::Tx(tx.clone())))
        .await
        .expect("connection is open");
    assert_eq!(
        near.written_now().await,
        Some(Message::GetData(vec![BLOCK_HASH.into()])),
        "the announcer is asked once its connection is free"
    );
    assert!(matches!(tx_response.await, Ok(Response::Transactions(_))));
}

/// An announcer passed over for leaving a block request unanswered is asked as soon as it
/// delivers a block.
///
/// The mark has no wake-up of its own. The reply that clears it also frees the connection, and
/// that wakes the peer set.
#[tokio::test(start_paused = true)]
async fn a_held_second_request_is_sent_when_an_unanswered_announcer_delivers_a_block() {
    let _init_guard = zakura_test::init();
    let registry = crate::peer_registry::PeerRegistry::default();
    let mut far = TestPeer::spawn(1);
    let mut near = TestPeer::spawn(2);
    let _measured = [
        measured_peer(&mut far, &registry, Some(230)),
        measured_peer(&mut near, &registry, Some(3)),
    ];

    let (unanswered, getdata) = near
        .send_direct(Request::BlocksByHash(
            iter::once(OTHER_BLOCK_HASH).collect(),
        ))
        .await;
    assert_eq!(getdata, Message::GetData(vec![OTHER_BLOCK_HASH.into()]));
    tokio::time::advance(crate::constants::REQUEST_TIMEOUT).await;
    assert!(unanswered.await.is_err());
    let near_client = near
        .client
        .as_ref()
        .expect("peer is not yet in the peer set");
    assert!(near_client.has_unanswered_block_request());
    assert!(near_client.can_send_request_now());

    // The near peer is asked for another block, and has not answered yet.
    let block: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_1_BYTES
        .zcash_deserialize_into()
        .expect("test vector is a valid block");
    let (delivered, getdata) = near
        .send_direct(Request::BlocksByHash(iter::once(block.hash()).collect()))
        .await;
    assert_eq!(getdata, Message::GetData(vec![block.hash().into()]));
    let mut peers = OwnedPeerSet::spawn(&mut [&mut far, &mut near]);

    peers.announce(BLOCK_HASH, &far);
    let (_attempt, _first, _second) = peers.download(BLOCK_HASH, &mut far).await;
    peers.announce(BLOCK_HASH, &near);
    assert_eq!(
        near.written_now().await,
        None,
        "an announcer that left a block request unanswered is not asked"
    );

    near.peer_inbound
        .send(Ok(Message::Block(block.into())))
        .await
        .expect("connection is open");
    assert_eq!(
        near.written_now().await,
        Some(Message::GetData(vec![BLOCK_HASH.into()])),
        "the announcer is asked once it delivers a block"
    );
    assert!(matches!(delivered.await, Ok(Response::Blocks(_))));
}

/// An idle announcer with no measured answers is asked once its first answer is measured.
#[tokio::test(start_paused = true)]
async fn a_held_second_request_is_sent_when_an_announcer_is_first_measured() {
    let _init_guard = zakura_test::init();
    let registry = crate::peer_registry::PeerRegistry::default();
    let mut far = TestPeer::spawn(1);
    let mut near = TestPeer::spawn(2);
    let _far = measured_peer(&mut far, &registry, Some(230));
    let (_near_guard, near_score) = measured_peer(&mut near, &registry, None);
    let mut peers = OwnedPeerSet::spawn(&mut [&mut far, &mut near]);

    peers.announce(BLOCK_HASH, &far);
    let (_attempt, _first, _second) = peers.download(BLOCK_HASH, &mut far).await;
    peers.announce(BLOCK_HASH, &near);
    assert_eq!(
        near.written_now().await,
        None,
        "an unmeasured announcer is not asked"
    );

    near_score.record_delivery_sample(
        crate::peer_registry::DeliverySampleKind::Ping,
        Duration::from_millis(5),
        std::time::Instant::now(),
    );
    assert_eq!(
        near.written_now().await,
        Some(Message::GetData(vec![BLOCK_HASH.into()])),
        "the new measurement alone sends the held request"
    );
}

/// With no new peer event, a held second request is sent when the first request becomes
/// overdue, or, for a candidate that is not clearly faster, when it stalls.
///
/// The first case is the one seen on mainnet: a far peer expected in 242 ms was still sending a
/// large block when a same-city peer announced at 195 ms, too late to beat the time left.
#[tokio::test(start_paused = true)]
async fn a_held_second_request_is_sent_when_the_first_request_is_overdue_or_stalls() {
    let _init_guard = zakura_test::init();
    for (near_ms, sent_at_ms, when) in [(3, 242, "overdue"), (190, 742, "stalled")] {
        let registry = crate::peer_registry::PeerRegistry::default();
        let mut far = TestPeer::spawn(1);
        let mut near = TestPeer::spawn(2);
        let _measured = [
            measured_peer(&mut far, &registry, Some(242)),
            measured_peer(&mut near, &registry, Some(near_ms)),
        ];
        let mut peers = OwnedPeerSet::spawn(&mut [&mut far, &mut near]);

        peers.announce(BLOCK_HASH, &far);
        let (_attempt, _first, _second) = peers.download(BLOCK_HASH, &mut far).await;
        tokio::time::advance(Duration::from_millis(195)).await;
        peers.announce(BLOCK_HASH, &near);
        assert_eq!(
            near.written_now().await,
            None,
            "too little of the first request's expected time is left"
        );

        tokio::time::advance(Duration::from_millis(sent_at_ms - 195 - 1)).await;
        assert_eq!(
            near.written_now().await,
            None,
            "the first request is not {when} yet"
        );
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(
            near.written_now().await,
            Some(Message::GetData(vec![BLOCK_HASH.into()])),
            "the {when} first request alone sends the held request"
        );
    }
}

/// Withdrawing the earlier of two held requests leaves the owner scheduled for the other.
#[tokio::test(start_paused = true)]
async fn cancelling_the_earlier_second_request_preserves_the_later_deadline() {
    let _init_guard = zakura_test::init();
    let registry = crate::peer_registry::PeerRegistry::default();
    let mut early = TestPeer::spawn(1);
    let mut late = TestPeer::spawn(2);
    let mut alternate = TestPeer::spawn(3);
    let _measured = [
        measured_peer(&mut early, &registry, Some(100)),
        measured_peer(&mut late, &registry, Some(200)),
        measured_peer(&mut alternate, &registry, Some(180)),
    ];
    let mut peers = OwnedPeerSet::spawn(&mut [&mut early, &mut late, &mut alternate]);

    peers.announce(BLOCK_HASH, &early);
    let (_early_attempt, _early_first, early_second) = peers.download(BLOCK_HASH, &mut early).await;
    let block: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_1_BYTES
        .zcash_deserialize_into()
        .unwrap();
    let hash = block.hash();
    peers.announce(hash, &late);
    let (_late_attempt, _late_first, late_second) = peers.download(hash, &mut late).await;

    // Both first requests are overdue. This alternate qualifies for each only at its stall deadline.
    tokio::time::advance(Duration::from_millis(250)).await;
    peers.announce(BLOCK_HASH, &alternate);
    assert_eq!(alternate.written_now().await, None);
    peers.announce(hash, &alternate);
    assert_eq!(alternate.written_now().await, None);
    early_second.abort();
    assert!(early_second.await.unwrap_err().is_cancelled());

    tokio::time::advance(Duration::from_millis(350)).await;
    assert_eq!(
        alternate.written_now().await,
        None,
        "the withdrawn request reached its stall deadline"
    );
    tokio::time::advance(Duration::from_millis(99)).await;
    assert_eq!(
        alternate.written_now().await,
        None,
        "the remaining request is still waiting"
    );
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(
        alternate.written_now().await,
        Some(Message::GetData(vec![hash.into()]))
    );
    alternate
        .peer_inbound
        .send(Ok(Message::Block(block.clone().into())))
        .await
        .unwrap();
    assert_eq!(
        late_second.await.unwrap().unwrap(),
        Response::Blocks(vec![crate::InventoryResponse::Available((
            block.into(),
            Some(alternate.addr)
        ))])
    );
}

/// An announcer's earlier miss can expire after the first request stalls, with no new peer event.
#[tokio::test(start_paused = true)]
async fn a_held_second_request_is_sent_when_an_announcers_miss_expires() {
    let _init_guard = zakura_test::init();
    let registry = crate::peer_registry::PeerRegistry::default();
    let mut far = TestPeer::spawn(1);
    let mut near = TestPeer::spawn(2);
    let _measured = [
        measured_peer(&mut far, &registry, Some(100)),
        measured_peer(&mut near, &registry, Some(5)),
    ];

    let missed = near
        .client
        .as_mut()
        .unwrap()
        .ready()
        .await
        .unwrap()
        .call_routed(
            Request::BlocksByHash([OTHER_BLOCK_HASH].into()),
            Some(crate::peer::AdvertisedBlockRequest::Primary),
        );
    assert_eq!(
        near.written_now().await,
        Some(Message::GetData(vec![OTHER_BLOCK_HASH.into()]))
    );
    near.peer_inbound
        .send(Ok(Message::NotFound(vec![OTHER_BLOCK_HASH.into()])))
        .await
        .unwrap();
    assert!(missed.await.is_err());

    // Start a new download with one second left on the ten-minute miss.
    tokio::time::advance(Duration::from_secs(599)).await;
    let mut peers = OwnedPeerSet::spawn(&mut [&mut far, &mut near]);
    peers.announce(BLOCK_HASH, &far);
    let (_attempt, _first, _second) = peers.download(BLOCK_HASH, &mut far).await;
    peers.announce(BLOCK_HASH, &near);
    assert_eq!(near.written_now().await, None);
    tokio::time::advance(Duration::from_millis(999)).await;
    assert_eq!(near.written_now().await, None, "the miss still applies");
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(
        near.written_now().await,
        Some(Message::GetData(vec![BLOCK_HASH.into()])),
        "expiry alone makes the idle announcer eligible again"
    );
}

/// A held second request ends with no peer asked when its window closes.
#[tokio::test(start_paused = true)]
async fn a_held_second_request_ends_when_its_window_closes() {
    let _init_guard = zakura_test::init();
    let registry = crate::peer_registry::PeerRegistry::default();
    let mut far = TestPeer::spawn(1);
    let mut near = TestPeer::spawn(2);
    let _measured = [
        measured_peer(&mut far, &registry, Some(230)),
        measured_peer(&mut near, &registry, Some(5)),
    ];
    let mut peers = OwnedPeerSet::spawn(&mut [&mut far, &mut near]);

    peers.announce(BLOCK_HASH, &far);
    let (_attempt, _first, mut second) = peers.download(BLOCK_HASH, &mut far).await;
    let window = crate::BlockHedge::WINDOW;
    tokio::time::advance(window - Duration::from_millis(1)).await;
    assert_eq!(near.written_now().await, None);
    assert!(
        (&mut second).now_or_never().is_none(),
        "the request is held while its window is open"
    );

    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(near.written_now().await, None);
    let error = second
        .now_or_never()
        .expect("the request ends with its window")
        .expect("the response task ran")
        .expect_err("no peer was asked");
    assert!(error.is::<crate::NoFasterBlockSource>(), "{error}");

    peers.announce(BLOCK_HASH, &near);
    assert_eq!(
        near.written_now().await,
        None,
        "a faster announcer after the window is not asked"
    );
}

/// A second request that the download no longer wants is never sent: the first request
/// finished, or the download dropped its response.
#[tokio::test(start_paused = true)]
async fn a_withdrawn_second_request_is_never_sent() {
    let _init_guard = zakura_test::init();
    for first_request_finished in [true, false] {
        let registry = crate::peer_registry::PeerRegistry::default();
        let mut far = TestPeer::spawn(1);
        let mut near = TestPeer::spawn(2);
        let _measured = [
            measured_peer(&mut far, &registry, Some(230)),
            measured_peer(&mut near, &registry, Some(5)),
        ];
        let mut peers = OwnedPeerSet::spawn(&mut [&mut far, &mut near]);

        peers.announce(BLOCK_HASH, &far);
        let (attempt, _first, second) = peers.download(BLOCK_HASH, &mut far).await;
        if first_request_finished {
            assert!(!attempt.close(), "no second request was dispatched");
        } else {
            second.abort();
        }

        peers.announce(BLOCK_HASH, &near);
        assert_eq!(
            near.written_now().await,
            None,
            "first request finished: {first_request_finished}"
        );
    }
}

//! Subscription recovery against a gRPC server that can omit session metadata.

use std::{
    convert::Infallible,
    task::{Context, Poll},
};

use futures::future::BoxFuture;
use tokio::sync::{mpsc, oneshot, watch};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{body::Body, codegen::http, transport::server::TcpIncoming, Response};
use tower::Service;
use zakura_chain::{
    chain_tip::ChainTip,
    parameters::{
        subsidy::{block_subsidy, funding_stream_values, FundingStreamReceiver},
        testnet::{ConfiguredFundingStreamRecipient, ConfiguredFundingStreams},
    },
    serialization::ZcashDeserializeInto,
};

use super::*;

type BlockStream = ReceiverStream<Result<BlockAndHash, Status>>;
type Subscription = (
    NonFinalizedStateChangeRequest,
    oneshot::Sender<Response<BlockStream>>,
);

/// Exposes only the subscription RPC, allowing the test to emulate older servers.
#[derive(Clone)]
struct SubscriptionServer(mpsc::Sender<Subscription>);

impl tonic::server::NamedService for SubscriptionServer {
    const NAME: &'static str = "zebra.indexer.rpc.Indexer";
}

impl Service<http::Request<Body>> for SubscriptionServer {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let service = self.clone();
        Box::pin(async move {
            let codec = tonic_prost::ProstCodec::default();
            Ok(tonic::server::Grpc::new(codec)
                .server_streaming(service, request)
                .await)
        })
    }
}

impl tonic::server::ServerStreamingService<NonFinalizedStateChangeRequest> for SubscriptionServer {
    type Response = BlockAndHash;
    type ResponseStream = BlockStream;
    type Future = BoxFuture<'static, Result<Response<BlockStream>, Status>>;

    fn call(&mut self, request: tonic::Request<NonFinalizedStateChangeRequest>) -> Self::Future {
        let requests = self.0.clone();
        Box::pin(async move {
            let (sender, receiver) = oneshot::channel();
            requests
                .send((request.into_inner(), sender))
                .await
                .map_err(|_| Status::cancelled("test request receiver closed"))?;
            receiver
                .await
                .map_err(|_| Status::cancelled("test response sender closed"))
        })
    }
}

fn chain_fixture(
    funding_streams: Vec<ConfiguredFundingStreams>,
) -> (Network, Arc<Block>, Arc<Block>) {
    use zakura_chain::{
        parameters::{
            testnet::{ConfiguredActivationHeights, ConfiguredCheckpoints, Parameters},
            NetworkUpgrade,
        },
        transaction::{LockTime, Transaction},
    };

    let genesis: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
        .zcash_deserialize_into()
        .unwrap();
    let network = Parameters::build()
        .with_genesis_hash(genesis.hash())
        .unwrap()
        .with_checkpoints(ConfiguredCheckpoints::HeightsAndHashes(vec![(
            Height(0),
            genesis.hash(),
        )]))
        .unwrap()
        .with_activation_heights(ConfiguredActivationHeights {
            nu5: Some(1),
            ..Default::default()
        })
        .unwrap()
        .clear_funding_streams()
        .with_slow_start_interval(Height::MIN)
        .with_disable_pow(true)
        .with_target_difficulty_limit(genesis.header.difficulty_threshold.to_expanded().unwrap())
        .unwrap()
        .with_funding_streams(funding_streams)
        .to_network()
        .unwrap();
    let mut block: Block = zakura_test::vectors::BLOCK_MAINNET_1_BYTES
        .zcash_deserialize_into()
        .unwrap();
    block.transactions = vec![Arc::new(Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: block.transactions[0].inputs().to_vec(),
        outputs: block.transactions[0].outputs().to_vec(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    })];
    let commitment = block::ChainHistoryBlockTxAuthCommitmentHash::from_commitments(
        &block::CHAIN_HISTORY_ACTIVATION_RESERVED.into(),
        &block.auth_data_root(),
    );
    let header = Arc::make_mut(&mut block.header);
    header.merkle_root = block.transactions.iter().collect();
    header.commitment_bytes = <[u8; 32]>::from(commitment).into();
    (network, genesis, Arc::new(block))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn receipt_sessions_reset_orders_before_replaying_known_blocks() {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(Duration::from_secs(10), async {
        for (previous_session, next_session) in [
            (Some("old-primary"), None),
            (Some("old-primary"), Some("new-primary")),
            (None, Some("new-primary")),
            (Some("same-primary"), Some("same-primary")),
            (None, None),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let (requests, mut received) = mpsc::channel(1);
            let server = tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .serve_with_incoming(SubscriptionServer(requests), TcpIncoming::from(listener))
                    .await
                    .unwrap();
            });
            let (network, genesis, block) = chain_fixture(Vec::new());
            let mut finalized =
                zakura_state::FinalizedState::new(&zakura_state::Config::ephemeral(), &network)
                    .unwrap();
            finalized
                .commit_finalized_direct(
                    CheckpointVerifiedBlock::from(genesis).into(),
                    None,
                    None,
                    "subscription test",
                )
                .unwrap();
            let mut state = NonFinalizedState::new(&network);
            let mut prepared = SemanticallyVerifiedBlock::from(block.clone());
            prepared.receipt_order = previous_session.map(|_| 1);
            state.commit_new_chain(prepared, &finalized.db).unwrap();
            let (tip_sender, _tip, _tip_change) = ChainTipSender::new(None, &network);
            let (state_sender, state_receiver) = watch::channel(state.clone());
            let (started, _) = watch::channel(true);
            let mut syncer = TrustedChainSync {
                indexer_rpc_client: IndexerClient::connect(endpoint).await.unwrap(),
                db: finalized.db.clone(),
                non_finalized_state: state,
                chain_tip_sender: tip_sender,
                non_finalized_state_sender: state_sender,
                started_sync_sender: started,
                finalized_tip_updater: None,
                receipt_session: previous_session.map(str::to_owned),
            };
            let sync = tokio::spawn(async move { syncer.sync().await });

            let (request, response) = received.recv().await.unwrap();
            assert_eq!(
                request.chain_tip_hashes,
                vec![block.hash().bytes_in_display_order().to_vec()]
            );
            assert_eq!(request.receipt_session.as_deref(), previous_session);
            let response = if previous_session != next_session {
                // An idle response must trigger a reset before any block arrives.
                let (_idle_sender, idle_receiver) = mpsc::channel(1);
                let mut reply = Response::new(ReceiverStream::new(idle_receiver));
                if let Some(session) = next_session {
                    reply.metadata_mut().insert(
                        crate::indexer::RECEIPT_SESSION_HEADER,
                        session.parse().unwrap(),
                    );
                }
                response.send(reply).unwrap();
                let (request, response) = received.recv().await.unwrap();
                assert!(request.chain_tip_hashes.is_empty());
                assert_eq!(request.receipt_session.as_deref(), next_session);
                response
            } else {
                response
            };
            let (blocks, receiver) = mpsc::channel(1);
            let mut reply = Response::new(ReceiverStream::new(receiver));
            if let Some(session) = next_session {
                reply.metadata_mut().insert(
                    crate::indexer::RECEIPT_SESSION_HEADER,
                    session.parse().unwrap(),
                );
            }
            response.send(reply).unwrap();
            let mut message = BlockAndHash::new(block.hash(), block.clone());
            message.receipt_order = Some(7);
            blocks.send(Ok(message)).await.unwrap();
            // End this stream. The next request proves the replay was consumed.
            drop(blocks);
            let (_, next_response) = received.recv().await.unwrap();
            let (_idle_sender, idle_receiver) = mpsc::channel(1);
            let mut reply = Response::new(ReceiverStream::new(idle_receiver));
            if let Some(session) = next_session {
                reply.metadata_mut().insert(
                    crate::indexer::RECEIPT_SESSION_HEADER,
                    session.parse().unwrap(),
                );
            }
            next_response.send(reply).unwrap();
            let expected_order = if previous_session == next_session {
                previous_session.map(|_| 1)
            } else {
                next_session.map(|_| 7)
            };
            let state = state_receiver.borrow();
            let retained: SemanticallyVerifiedBlock = state
                .best_chain()
                .unwrap()
                .tip_block()
                .unwrap()
                .clone()
                .into();
            assert_eq!(retained.receipt_order, expected_order);
            assert_eq!(state.best_tip().unwrap().1, block.hash());
            assert_eq!(state.chain_iter().count(), 1);
            assert!(!sync.is_finished());
            sync.abort();
            server.abort();
        }
    })
    .await
    .expect("session changes must recover without waiting for a new block");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_new_session_clears_old_orders_and_tracks_finalized_tip() {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(Duration::from_secs(15), async {
        for next_session in [Some("new-primary"), None] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let (requests, mut received) = mpsc::channel(1);
            let server = tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .serve_with_incoming(SubscriptionServer(requests), TcpIncoming::from(listener))
                    .await
                    .unwrap();
            });
            let (network, genesis, block) = chain_fixture(Vec::new());
            let mut finalized =
                zakura_state::FinalizedState::new(&zakura_state::Config::ephemeral(), &network)
                    .unwrap();
            finalized
                .commit_finalized_direct(
                    CheckpointVerifiedBlock::from(genesis.clone()).into(),
                    None,
                    None,
                    "legacy reset test",
                )
                .unwrap();
            let mut state = NonFinalizedState::new(&network);
            let mut prepared = SemanticallyVerifiedBlock::from(block.clone());
            prepared.receipt_order = Some(1);
            state.commit_new_chain(prepared, &finalized.db).unwrap();
            let (tip_sender, tip, mut tip_change) = ChainTipSender::new(None, &network);
            let (state_sender, mut state_receiver) = watch::channel(state.clone());
            let (started, _) = watch::channel(true);
            let mut syncer = TrustedChainSync {
                indexer_rpc_client: IndexerClient::connect(endpoint).await.unwrap(),
                db: finalized.db.clone(),
                non_finalized_state: state,
                chain_tip_sender: tip_sender,
                non_finalized_state_sender: state_sender,
                started_sync_sender: started,
                finalized_tip_updater: None,
                receipt_session: Some("previous-primary".into()),
            };
            syncer.update_channels();
            assert_eq!(tip.best_tip_hash(), Some(block.hash()));
            let sync = tokio::spawn(async move { syncer.sync().await });
            let (_, response) = received.recv().await.unwrap();
            let (_first_sender, first_stream) = mpsc::channel(1);
            let mut reply = Response::new(ReceiverStream::new(first_stream));
            if let Some(session) = next_session {
                reply.metadata_mut().insert(
                    crate::indexer::RECEIPT_SESSION_HEADER,
                    session.parse().unwrap(),
                );
            }
            response.send(reply).unwrap();
            let (request, response) = received.recv().await.unwrap();
            assert!(request.chain_tip_hashes.is_empty());
            let (_idle_sender, idle_stream) = mpsc::channel(1);
            let mut reply = Response::new(ReceiverStream::new(idle_stream));
            if let Some(session) = next_session {
                reply.metadata_mut().insert(
                    crate::indexer::RECEIPT_SESSION_HEADER,
                    session.parse().unwrap(),
                );
            }
            response.send(reply).unwrap();
            state_receiver
                .wait_for(|state| state.is_chain_set_empty())
                .await
                .unwrap();
            while tip.best_tip_hash() != Some(genesis.hash()) {
                tip_change.wait_for_tip_change().await.unwrap();
            }

            // The new session stays empty while the shared finalized database advances.
            let mut next = block.as_ref().clone();
            Arc::make_mut(&mut next.header).nonce.0[0] ^= 1;
            let next = Arc::new(next);
            finalized
                .commit_finalized_direct(
                    CheckpointVerifiedBlock::from(next.clone()).into(),
                    None,
                    None,
                    "legacy reset test",
                )
                .unwrap();
            while tip.best_tip_hash() != Some(next.hash()) {
                tip_change.wait_for_tip_change().await.unwrap();
            }
            assert!(state_receiver.borrow().is_chain_set_empty());
            assert!(!sync.is_finished());
            sync.abort();
            server.abort();
        }
    })
    .await
    .expect("a session reset must clear published receipts even without a block message");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mirror_prefers_primary_receipt_over_delivery_order_and_hash() {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(Duration::from_secs(10), async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (requests, mut received) = mpsc::channel(1);
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .serve_with_incoming(SubscriptionServer(requests), TcpIncoming::from(listener))
                .await
                .unwrap();
        });
        let (network, genesis, block) = chain_fixture(Vec::new());
        let mut alternative = block.as_ref().clone();
        Arc::make_mut(&mut alternative.header).nonce.0[0] ^= 1;
        let alternative = Arc::new(alternative);
        let (early, late) = if block.hash().0 < alternative.hash().0 {
            (block, alternative)
        } else {
            (alternative, block)
        };
        let mut finalized =
            zakura_state::FinalizedState::new(&zakura_state::Config::ephemeral(), &network)
                .unwrap();
        finalized
            .commit_finalized_direct(
                CheckpointVerifiedBlock::from(genesis).into(),
                None,
                None,
                "receipt test",
            )
            .unwrap();
        let (tip_sender, _tip, _tip_change) = ChainTipSender::new(None, &network);
        let state = NonFinalizedState::new(&network);
        let (state_sender, mut state_receiver) = watch::channel(state.clone());
        let (started, _) = watch::channel(true);
        let mut syncer = TrustedChainSync {
            indexer_rpc_client: IndexerClient::connect(endpoint).await.unwrap(),
            db: finalized.db.clone(),
            non_finalized_state: state,
            chain_tip_sender: tip_sender,
            non_finalized_state_sender: state_sender,
            started_sync_sender: started,
            finalized_tip_updater: None,
            receipt_session: Some("primary".into()),
        };
        let sync = tokio::spawn(async move { syncer.sync().await });
        let (_, response) = received.recv().await.unwrap();
        let (blocks, stream) = mpsc::channel(2);
        let mut reply = Response::new(ReceiverStream::new(stream));
        reply.metadata_mut().insert(
            crate::indexer::RECEIPT_SESSION_HEADER,
            "primary".parse().unwrap(),
        );
        response.send(reply).unwrap();
        // Deliver the higher-hash block first, opposite to the primary's order.
        for (block, order) in [(late, 2), (early.clone(), 1)] {
            let mut message = BlockAndHash::new(block.hash(), block);
            message.receipt_order = Some(order);
            blocks.send(Ok(message)).await.unwrap();
        }
        state_receiver
            .wait_for(|state| state.chain_iter().count() == 2)
            .await
            .unwrap();
        assert_eq!(state_receiver.borrow().best_tip().unwrap().1, early.hash());
        sync.abort();
        server.abort();
    })
    .await
    .expect("the mirror must apply the primary's receipt order before timeout");
}

/// A streamed block's deferred funding stream lands in the secondary's lockbox pool, as it
/// does on the primary, whose block verifier computes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streamed_block_credits_deferred_pool() {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(Duration::from_secs(10), async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (requests, mut received) = mpsc::channel(1);
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .serve_with_incoming(SubscriptionServer(requests), TcpIncoming::from(listener))
                .await
                .unwrap();
        });
        let (network, genesis, block) = chain_fixture(vec![ConfiguredFundingStreams {
            height_range: Some(Height(1)..Height(100)),
            recipients: Some(vec![ConfiguredFundingStreamRecipient {
                receiver: FundingStreamReceiver::Deferred,
                numerator: 12,
                addresses: None,
            }]),
        }]);
        let height = Height(1);
        let expected_deferred = funding_stream_values(
            height,
            &network,
            block_subsidy(height, &network, None).unwrap(),
        )
        .unwrap()
        .remove(&FundingStreamReceiver::Deferred)
        .unwrap();
        assert!(!expected_deferred.is_zero());

        let mut finalized =
            zakura_state::FinalizedState::new(&zakura_state::Config::ephemeral(), &network)
                .unwrap();
        finalized
            .commit_finalized_direct(
                CheckpointVerifiedBlock::from(genesis).into(),
                None,
                None,
                "deferred pool test",
            )
            .unwrap();
        let (tip_sender, _tip, _tip_change) = ChainTipSender::new(None, &network);
        let state = NonFinalizedState::new(&network);
        let (state_sender, mut state_receiver) = watch::channel(state.clone());
        let (started, _) = watch::channel(true);
        let mut syncer = TrustedChainSync {
            indexer_rpc_client: IndexerClient::connect(endpoint).await.unwrap(),
            db: finalized.db.clone(),
            non_finalized_state: state,
            chain_tip_sender: tip_sender,
            non_finalized_state_sender: state_sender,
            started_sync_sender: started,
            finalized_tip_updater: None,
            receipt_session: None,
        };
        let sync = tokio::spawn(async move { syncer.sync().await });
        let (_, response) = received.recv().await.unwrap();
        let (blocks, stream) = mpsc::channel(1);
        response
            .send(Response::new(ReceiverStream::new(stream)))
            .unwrap();
        blocks
            .send(Ok(BlockAndHash::new(block.hash(), block)))
            .await
            .unwrap();

        let state = state_receiver
            .wait_for(|state| state.best_chain().is_some())
            .await
            .unwrap();
        let (_, _, pools) = state
            .best_chain()
            .unwrap()
            .non_finalized_tip_with_value_balance();
        assert_eq!(pools.deferred_amount(), expected_deferred);
        drop(state);
        sync.abort();
        server.abort();
    })
    .await
    .expect("the secondary must commit the streamed block before timeout");
}

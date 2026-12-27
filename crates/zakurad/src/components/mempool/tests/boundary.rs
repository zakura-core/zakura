//! Today's pool and the pool core at the service boundary.
//!
//! These tests drive the mempool only through `Service<Request>` and its
//! collaborators: the verifier, the peer set, the state and the sync status.
//! They pin what callers see today, and hold the pool core's adapter to the
//! same answers. [`pool`] is the one place that builds the service under
//! test, for either [`Mode`].
//!
//! Each test runs against both pools, through [`both_pools!`]. Where the
//! core answers differently on purpose, the test says so and checks the
//! core's answer.

#![allow(clippy::unwrap_in_result)]

use std::{collections::HashSet, sync::Arc, time::Duration};

use futures::future::BoxFuture;
use tokio::{
    sync::{oneshot, watch},
    time::{self, timeout},
};
use tower::{
    util::{BoxCloneService, BoxCloneSyncService, BoxService},
    Service, ServiceBuilder, ServiceExt,
};

use zakura_chain::{
    amount::Amount,
    block::{Block, Height},
    chain_tip::ChainTip,
    parameters::{Network, NetworkUpgrade},
    serialization::ZcashDeserializeInto,
    transaction::{self, LockTime, Transaction, UnminedTx, UnminedTxId, VerifiedUnminedTx},
    transparent::{self, OutPoint},
};
use zakura_consensus::{error::TransactionError, transaction as tx};
use zakura_network as zn;
use zakura_node_services::mempool::{
    CreatedOrSpent, Gossip, MempoolChange, MempoolChangeKind, MempoolDisabledError,
    MempoolTxSubscriber, QueueSource, Request, Response,
};
use zakura_state::{self as zs, ChainTipChange, LatestChainTip};
use zakura_test::mock_service::{MockService, PanicAssertion};

use super::super::{
    core::{self, Exempt, MempoolService},
    downloads::MAX_INBOUND_CONCURRENCY,
    downloads::MAX_INBOUND_CONCURRENCY_PER_PEER,
    pending_outputs::{PendingOutputsFull, MAX_PENDING_OUTPUTS},
    Config, ExactTipRejectionError, Mempool, MempoolError, SameEffectsChainRejectionError,
    SameEffectsTipRejectionError,
};
use super::{Readings, UnboxMempoolError};
use crate::{components::sync::RecentSyncLengths, BoxError};

/// A [`MockService`] standing in for the peer set.
type MockPeerSet = MockService<zn::Request, zn::Response, PanicAssertion>;

/// A [`MockService`] standing in for the transaction verifier.
type MockTxVerifier = MockService<tx::Request, tx::Response, PanicAssertion, TransactionError>;

/// The real state service, as the mempool takes it.
type StateService =
    tower::buffer::Buffer<zs::Request, BoxFuture<'static, Result<zs::Response, zs::BoxError>>>;

/// The receiver a `Queue` item's second answer arrives on.
type Receiver = oneshot::Receiver<Result<(), BoxError>>;

/// How long a double waits for a request the pool should make.
const REQUEST_DELAY: Duration = Duration::from_secs(10);

/// How long a test waits for an answer it expects.
const ANSWER_WAIT: Duration = Duration::from_secs(10);

/// How long a test waits before it concludes that an answer is not coming.
const SILENCE: Duration = Duration::from_millis(300);

/// Which peer set the pool talks to.
#[derive(Clone, Debug)]
enum Peers {
    /// A [`MockPeerSet`] the test answers.
    Mock,
    /// A peer set that never answers, so every fetch stays in flight.
    Silent,
    /// A peer set that serves each of these bodies whenever it is asked for
    /// it, and nothing else.
    Serving(Arc<std::collections::HashMap<UnminedTxId, transaction::UnminedTx>>),
}

/// Which pool a test runs against.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum Mode {
    /// Today's pool.
    Classic,
    /// The pool core, behind its adapter.
    Core,
}

/// The service under test.
enum PoolUnderTest {
    /// Today's pool, which the test drives directly.
    Classic(Box<Mempool>),
    /// The pool core's adapter, and the switch that turns the core on.
    Core {
        /// The adapter, buffered as `start.rs` buffers it.
        service: MempoolService,
        /// The transaction verifier's pool handle.
        verifier_pool: MempoolService,
        /// Whether the core is on. The test sets it, where the node would
        /// decide it from its sync status.
        active: watch::Sender<bool>,
    },
}

/// Runs a test, an async function that takes a [`Mode`], against both pools.
macro_rules! both_pools {
    ($($test:ident),* $(,)?) => {
        $(
            mod $test {
                use super::Mode;

                #[tokio::test(flavor = "multi_thread")]
                async fn classic() {
                    super::$test(Mode::Classic).await;
                }

                #[tokio::test(flavor = "multi_thread")]
                async fn core() {
                    super::$test(Mode::Core).await;
                }
            }
        )*
    };
}

/// The pool under test and the controls a test drives it with.
struct Harness {
    /// The service under test.
    pool: PoolUnderTest,
    /// The peer set, when it is [`Peers::Mock`].
    peers: MockPeerSet,
    /// The verifier.
    verifier: MockTxVerifier,
    /// The state the pool reads, for committing blocks.
    state: StateService,
    /// The state's tip changes, for waiting on a commit.
    tip_change: ChainTipChange,
    /// The state's latest tip.
    latest_tip: LatestChainTip,
    /// The sync status the pool turns on from.
    syncs: RecentSyncLengths,
    /// The indexer's change stream.
    changes: MempoolTxSubscriber,
}

/// A transaction verifier, as the pools take it before buffering.
type VerifierService = BoxService<tx::Request, tx::Response, TransactionError>;

/// Build today's pool on Mainnet with the genesis block committed. The pool
/// starts inactive.
async fn pool(config: Config, peers: Peers, mode: Mode) -> Harness {
    let genesis: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
        .as_slice()
        .zcash_deserialize_into()
        .expect("block test vectors are valid");
    pool_on(config, peers, mode, None, Network::Mainnet, genesis).await
}

/// [`pool`] on `network` from its `genesis` block, verifying with
/// `verifier_service` instead of the harness's mock if one is given.
async fn pool_on(
    config: Config,
    peers: Peers,
    mode: Mode,
    verifier_service: Option<VerifierService>,
    network: Network,
    genesis: Arc<Block>,
) -> Harness {
    let mock_peers: MockPeerSet = MockService::build()
        .with_max_request_delay(REQUEST_DELAY)
        .for_unit_tests();
    let verifier: MockTxVerifier = MockService::build()
        .with_max_request_delay(REQUEST_DELAY)
        .for_unit_tests();

    let zs::InitializedState {
        state,
        read_state,
        latest_chain_tip,
        chain_tip_change,
        ..
    } = zs::init(zs::Config::ephemeral(), &network, Height::MAX, 0)
        .await
        .expect("ephemeral state initialization succeeds");
    let state = ServiceBuilder::new().buffer(10).service(state);

    let outbound = match peers {
        Peers::Mock => BoxCloneSyncService::new(tower::buffer::Buffer::new(
            BoxService::new(mock_peers.clone()),
            1,
        )),
        Peers::Silent => BoxCloneSyncService::new(tower::service_fn(|_: zn::Request| {
            futures::future::pending::<Result<zn::Response, zn::BoxError>>()
        })),
        Peers::Serving(bodies) => {
            BoxCloneSyncService::new(tower::service_fn(move |request: zn::Request| {
                let bodies = bodies.clone();
                async move {
                    let ids = match request {
                        zn::Request::TransactionsById(ids)
                        | zn::Request::TransactionsByIdFrom { ids, .. } => ids,
                        _ => return futures::future::pending().await,
                    };
                    Ok::<_, zn::BoxError>(zn::Response::Transactions(
                        ids.iter()
                            .filter_map(|id| bodies.get(id).cloned())
                            .map(|body| zn::InventoryResponse::Available((body, None)))
                            .collect(),
                    ))
                }
            }))
        }
    };

    let (sync_status, syncs) = crate::components::sync::SyncStatus::new();
    let tx_verifier = tower::buffer::Buffer::new(
        verifier_service.unwrap_or_else(|| BoxService::new(verifier.clone())),
        1,
    );
    let (pool, subscriber) = match mode {
        Mode::Classic => {
            let (pool, subscriber) = Mempool::new(
                &config,
                false,
                outbound,
                state.clone(),
                BoxCloneService::new(read_state),
                tx_verifier,
                sync_status,
                latest_chain_tip.clone(),
                chain_tip_change.clone(),
                crate::components::test_misbehavior::reporter(),
                Vec::new(),
                zn::UnconditionalPeers::default(),
            );
            (PoolUnderTest::Classic(Box::new(pool)), subscriber)
        }
        Mode::Core => {
            let (active, active_rx) = watch::channel(false);
            // The announcer's advertisements are answered here, so the peer
            // set only sees the requests these tests name.
            let outbound = BoxCloneSyncService::new(tower::service_fn(move |request| {
                let outbound = outbound.clone();
                async move {
                    match request {
                        zn::Request::AdvertiseTransactionIds(..) => Ok(zn::Response::Nil),
                        request => outbound.oneshot(request).await,
                    }
                }
            }));
            let assembled = core::assemble(
                &config,
                false,
                outbound,
                BoxCloneService::new(read_state),
                chain_tip_change.clone(),
                tx_verifier,
                Arc::new(|_| true),
                {
                    let latest_chain_tip = latest_chain_tip.clone();
                    Arc::new(move || latest_chain_tip.best_tip_hash())
                },
                crate::components::test_misbehavior::reporter(),
                Exempt::default(),
                active_rx,
                None,
            );
            tokio::spawn(assembled.core.run());
            tokio::spawn(assembled.follower.run());
            (
                PoolUnderTest::Core {
                    service: assembled.mempool,
                    verifier_pool: assembled.verifier_pool,
                    active,
                },
                assembled.subscriber,
            )
        }
    };
    let mut changes = subscriber.subscribe();
    tokio::spawn(async move { while changes.recv().await.is_ok() {} });

    let mut harness = Harness {
        pool,
        peers: mock_peers,
        verifier,
        state,
        tip_change: chain_tip_change,
        latest_tip: latest_chain_tip,
        syncs,
        changes: subscriber,
    };
    harness.commit_block(genesis).await;
    harness
}

/// [`pool`] with the default config and a [`Peers::Mock`] peer set, turned on.
async fn active_pool(mode: Mode) -> Harness {
    let mut harness = pool(Config::default(), Peers::Mock, mode).await;
    harness.activate().await;
    harness
}

impl Harness {
    /// Turn the pool on, as a node close to the tip does.
    async fn activate(&mut self) {
        match &mut self.pool {
            PoolUnderTest::Classic(pool) => pool.enable(&mut self.syncs).await,
            PoolUnderTest::Core { active, .. } => {
                active.send_replace(true);
                self.caught_up().await;
            }
        }
        assert!(self.is_enabled().await, "the pool turns on near the tip");
    }

    /// Whether the pool is on, as callers see it: an inactive pool refuses
    /// `FullTransactions`.
    async fn is_enabled(&mut self) -> bool {
        match &self.pool {
            PoolUnderTest::Classic(pool) => pool.is_enabled(),
            PoolUnderTest::Core { .. } => self.call(Request::FullTransactions).await.is_ok(),
        }
    }

    /// Waits until an active core has applied the state's tip. Today's pool
    /// applies it on its next call instead.
    async fn caught_up(&mut self) {
        for _ in 0..(ANSWER_WAIT.as_millis() / 10) {
            let tip = self.latest_tip.best_tip_hash();
            if let Ok(Response::FullTransactions {
                last_seen_tip_hash, ..
            }) = self.call(Request::FullTransactions).await
            {
                if Some(last_seen_tip_hash) == tip {
                    return;
                }
            }
            time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the pool core applies the state's tip within {ANSWER_WAIT:?}");
    }

    /// Starts `request` without awaiting it. Today's pool registers what the
    /// request asks for when it is called. The core does when the returned
    /// future is first polled.
    async fn start_call(
        &mut self,
        request: Request,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Response, BoxError>> + Send>>
    {
        match &mut self.pool {
            PoolUnderTest::Classic(pool) => pool
                .ready()
                .await
                .expect("the pool is always ready")
                .call(request),
            PoolUnderTest::Core { service, .. } => Box::pin(
                service
                    .ready()
                    .await
                    .expect("the pool is always ready")
                    .call(request),
            ),
        }
    }

    /// Commit the serialized block `bytes` and wait for the tip to change.
    async fn commit(&mut self, bytes: &[u8]) {
        let block: Arc<Block> = bytes
            .zcash_deserialize_into()
            .expect("block test vectors are valid");
        self.commit_block(block).await;
    }

    /// Commit `block` and wait for the tip to change.
    async fn commit_block(&mut self, block: Arc<Block>) {
        self.state
            .ready()
            .await
            .expect("the state is ready")
            .call(zs::Request::CommitCheckpointVerifiedBlock(block.into()))
            .await
            .expect("the test vector commits");
        timeout(ANSWER_WAIT, self.tip_change.wait_for_tip_change())
            .await
            .expect("the tip changes after a commit")
            .expect("the tip channel stays open");
        match &mut self.pool {
            PoolUnderTest::Classic(pool) => pool.dummy_call().await,
            PoolUnderTest::Core { .. } => {
                if self.is_enabled().await {
                    self.caught_up().await;
                }
            }
        }
    }

    /// Send `request` and return its answer.
    async fn call(&mut self, request: Request) -> Result<Response, BoxError> {
        self.start_call(request).await.await
    }

    /// Send `request` and return its answer, which must be `Ok`.
    async fn ask(&mut self, request: Request) -> Response {
        self.call(request).await.expect("the pool answers")
    }

    /// Queue `items` and return the first-stage answer for each.
    async fn queue(&mut self, items: Vec<Gossip>) -> Vec<Result<Receiver, BoxError>> {
        let Response::Queued(answers) = self.ask(Request::Queue(items)).await else {
            panic!("a queue request is answered with `Queued`");
        };
        answers
    }

    /// Queue one item and return its first-stage answer.
    async fn queue_one(&mut self, item: impl Into<Gossip>) -> Result<Receiver, BoxError> {
        let mut answers = self.queue(vec![item.into()]).await;
        assert_eq!(answers.len(), 1, "one answer for each queued item");
        answers.remove(0)
    }

    /// Wait for a queued item's second answer, polling today's pool
    /// meanwhile, as the queue checker does. The core needs no polling.
    ///
    /// Today's pool answers a refused item from its download task, before
    /// the pool records the rejection. So for today's pool this also waits
    /// until no download is left, and its rejection list is up to date.
    async fn outcome(&mut self, mut receiver: Receiver) -> Result<(), BoxError> {
        for _ in 0..(ANSWER_WAIT.as_millis() / 50) {
            if let PoolUnderTest::Classic(pool) = &mut self.pool {
                pool.dummy_call().await;
            }
            if let Ok(answer) = timeout(Duration::from_millis(50), &mut receiver).await {
                if let PoolUnderTest::Classic(pool) = &mut self.pool {
                    timeout(ANSWER_WAIT, async {
                        while pool.tx_downloads().in_flight() != 0 {
                            pool.dummy_call().await;
                            tokio::time::sleep(Duration::from_millis(1)).await;
                        }
                    })
                    .await
                    .expect("today's pool records a verdict it has answered");
                }
                return answer.expect("the pool answers each queued item");
            }
        }
        panic!("a queued item is answered within {ANSWER_WAIT:?}");
    }

    /// Answer the next verification with `answer`.
    async fn verify(&mut self, answer: Result<tx::Response, TransactionError>) {
        self.verifier
            .expect_request_that(|request| matches!(request, tx::Request::Mempool { .. }))
            .await
            .respond(answer);
    }

    /// Queue `tx`'s body and pass its verification, claiming it spends
    /// `pool_outpoints` from pooled transactions. Returns the second answer.
    async fn submit(
        &mut self,
        tx: &VerifiedUnminedTx,
        pool_outpoints: Vec<OutPoint>,
    ) -> Result<(), BoxError> {
        let receiver = self
            .queue_one(tx.transaction.clone())
            .await
            .expect("a new body passes the first stage");
        self.verify(Ok(passed(tx, pool_outpoints))).await;
        self.outcome(receiver).await
    }

    /// Queue `tx`'s body and pass its verification. It must be admitted.
    async fn admit(&mut self, tx: &VerifiedUnminedTx) {
        self.submit(tx, Vec::new())
            .await
            .expect("a verified transaction is admitted");
    }

    /// The pool's transaction ids.
    async fn ids(&mut self) -> HashSet<UnminedTxId> {
        let Response::TransactionIds(ids) = self.ask(Request::TransactionIds).await else {
            panic!("`TransactionIds` is answered with ids");
        };
        ids
    }

    /// Which of `ids` a cached rejection covers.
    async fn rejected(
        &mut self,
        ids: impl IntoIterator<Item = UnminedTxId>,
    ) -> HashSet<UnminedTxId> {
        let request = Request::RejectedTransactionIds(ids.into_iter().collect());
        let Response::RejectedTransactionIds(ids) = self.ask(request).await else {
            panic!("`RejectedTransactionIds` is answered with ids");
        };
        ids
    }

    /// The `FullTransactions` answer: the transactions and the tip hash.
    async fn full(&mut self) -> (Vec<VerifiedUnminedTx>, zakura_chain::block::Hash) {
        let Response::FullTransactions {
            transactions,
            last_seen_tip_hash,
            ..
        } = self.ask(Request::FullTransactions).await
        else {
            panic!("`FullTransactions` is answered with transactions");
        };
        (transactions, last_seen_tip_hash)
    }

    /// The current best tip hash.
    fn tip_hash(&self) -> zakura_chain::block::Hash {
        self.latest_tip
            .best_tip_hash()
            .expect("the state has a tip")
    }
}

/// The verifier's passing answer for `tx`.
fn passed(tx: &VerifiedUnminedTx, spent_mempool_outpoints: Vec<OutPoint>) -> tx::Response {
    tx::Response::Mempool {
        transaction: tx.clone(),
        spent_mempool_outpoints,
    }
}

/// Distinct Mainnet transactions that create at least one transparent output.
fn samples(count: usize) -> Vec<VerifiedUnminedTx> {
    let samples: Vec<_> = Network::Mainnet
        .unmined_transactions_in_blocks(1..=10)
        .filter(|tx| !tx.transaction.transaction().outputs().is_empty())
        .take(count)
        .collect();
    assert_eq!(samples.len(), count, "the test vectors hold enough samples");
    samples
}

/// Two v5 transactions with the same effects and different authorizing
/// data, so the same mined id and different full ids. Verification is
/// mocked, so neither script has to be valid.
fn v5_pair() -> (VerifiedUnminedTx, VerifiedUnminedTx) {
    let output = samples(1).remove(0).transaction.transaction().outputs()[0].clone();
    let with_unlock_script = |byte: u8| {
        let tx = Transaction::V5 {
            network_upgrade: NetworkUpgrade::Nu5,
            lock_time: LockTime::unlocked(),
            expiry_height: Height(0),
            inputs: vec![transparent::Input::PrevOut {
                outpoint: OutPoint::from_usize(unknown_id(0).mined_id(), 0),
                // A push of one byte, so the script is push-only.
                unlock_script: transparent::Script::new(&[0x01, byte]),
                sequence: u32::MAX,
            }],
            outputs: vec![output.clone()],
            sapling_shielded_data: None,
            orchard_shielded_data: None,
        };
        VerifiedUnminedTx::new(
            UnminedTx::from(tx),
            Amount::try_from(1_000_000).expect("a valid fee"),
            0,
            0,
            Arc::new(Vec::new()),
        )
        .expect("the fee pays for one input and one output")
    };
    let (a, b) = (with_unlock_script(0xaa), with_unlock_script(0xbb));
    assert_eq!(a.transaction.id().mined_id(), b.transaction.id().mined_id());
    assert_ne!(a.transaction.id(), b.transaction.id());
    (a, b)
}

/// The first output `tx` creates.
fn first_output(tx: &VerifiedUnminedTx) -> OutPoint {
    OutPoint::from_usize(tx.transaction.id().mined_id(), 0)
}

/// A transaction id that no test vector has.
fn unknown_id(index: usize) -> UnminedTxId {
    let mut bytes = [0xee; 32];
    bytes[..8].copy_from_slice(&u64::try_from(index).expect("small index").to_le_bytes());
    UnminedTxId::Legacy(transaction::Hash(bytes))
}

/// A legacy peer.
fn legacy_peer(last_octet: u8) -> QueueSource {
    QueueSource::LegacySocket(([192, 0, 2, last_octet], 8233).into())
}

/// Whether `error` is the disabled pool's error.
fn is_disabled(error: &BoxError) -> bool {
    error.downcast_ref::<MempoolDisabledError>().is_some()
}

async fn inactive_pool_answers_each_request_as_today(mode: Mode) {
    let mut harness = pool(Config::default(), Peers::Mock, mode).await;
    assert!(!harness.is_enabled().await, "a far-behind pool starts off");
    let sample = samples(1).remove(0);
    let id = sample.transaction.id();
    let outpoint = first_output(&sample);

    for request in [
        Request::TransactionIds,
        Request::TakePendingGossipTransactionIds { limit: 10 },
    ] {
        assert!(
            matches!(harness.ask(request).await, Response::TransactionIds(ids) if ids.is_empty())
        );
    }
    for request in [
        Request::TransactionsById([id].into()),
        Request::TransactionsByMinedId([id.mined_id()].into()),
    ] {
        assert!(
            matches!(harness.ask(request).await, Response::Transactions(txs) if txs.is_empty())
        );
    }
    for request in [
        Request::TransactionWithDepsByMinedId(id.mined_id()),
        Request::AwaitOutput(outpoint),
        Request::UnspentOutput(outpoint),
        Request::FullTransactions,
    ] {
        let error = harness
            .call(request)
            .await
            .expect_err("an inactive pool refuses this request");
        assert!(is_disabled(&error), "{error:?}");
    }
    assert!(matches!(
        harness.ask(Request::RejectedTransactionIds([id].into())).await,
        Response::RejectedTransactionIds(ids) if ids.is_empty()
    ));

    // Each queued item is refused at the first stage, in order.
    let answers = harness
        .queue(vec![id.into(), sample.transaction.clone().into()])
        .await;
    assert_eq!(answers.len(), 2);
    for answer in answers {
        assert_eq!(answer.unbox_mempool_error(), MempoolError::Disabled);
    }

    let request = Request::QueueFromPeer {
        transactions: vec![id.into()],
        source: legacy_peer(1),
    };
    assert!(matches!(harness.ask(request).await, Response::Queued(answers) if answers.is_empty()));
    assert!(matches!(
        harness.ask(Request::CheckForVerifiedTransactions).await,
        Response::CheckedForVerifiedTransactions
    ));
    assert!(matches!(
        harness.ask(Request::QueueStats).await,
        Response::QueueStats {
            size: 0,
            bytes: 0,
            usage: 0,
            fully_notified: None,
        }
    ));

    // Nothing reached the peer set or the verifier.
    harness.peers.expect_no_requests().await;
    harness.verifier.expect_no_requests().await;
}

async fn empty_active_pool_answers_each_query_as_today(mode: Mode) {
    let mut harness = active_pool(mode).await;
    let sample = samples(1).remove(0);
    let id = sample.transaction.id();
    let outpoint = first_output(&sample);

    assert!(harness.ids().await.is_empty());
    assert!(matches!(
        harness.ask(Request::TakePendingGossipTransactionIds { limit: 10 }).await,
        Response::TransactionIds(ids) if ids.is_empty()
    ));
    for request in [
        Request::TransactionsById([id].into()),
        Request::TransactionsByMinedId([id.mined_id()].into()),
    ] {
        assert!(
            matches!(harness.ask(request).await, Response::Transactions(txs) if txs.is_empty())
        );
    }
    let error = harness
        .call(Request::TransactionWithDepsByMinedId(id.mined_id()))
        .await
        .expect_err("an absent transaction has no dependencies");
    assert_eq!(error.to_string(), "transaction not found in mempool");

    let (transactions, tip_hash) = harness.full().await;
    assert!(transactions.is_empty());
    assert_eq!(tip_hash, harness.tip_hash(), "the tip the pool last saw");

    assert!(harness.rejected([id]).await.is_empty());
    assert!(matches!(
        harness.ask(Request::QueueStats).await,
        Response::QueueStats {
            size: 0,
            bytes: 0,
            usage: 0,
            fully_notified: None,
        }
    ));
    assert!(matches!(
        harness.ask(Request::UnspentOutput(outpoint)).await,
        Response::TransparentOutput(None)
    ));
    assert!(matches!(
        harness.ask(Request::CheckForVerifiedTransactions).await,
        Response::CheckedForVerifiedTransactions
    ));

    match mode {
        // A wait for an output nobody created stays open.
        Mode::Classic => {
            let wait = harness.start_call(Request::AwaitOutput(outpoint)).await;
            assert!(timeout(SILENCE, wait).await.is_err());
        }
        // The core does not wait. Its one caller, the transaction verifier,
        // is answered at once, as its own pool handle answers it.
        Mode::Core => {
            let error = harness
                .call(Request::AwaitOutput(outpoint))
                .await
                .expect_err("nothing in the pool creates the output");
            assert!(
                error
                    .downcast_ref::<zakura_node_services::mempool::OutputNotInPool>()
                    .is_some(),
                "{error:?}"
            );
        }
    }
}

async fn admitted_body_is_served_by_every_query(mode: Mode) {
    let mut harness = active_pool(mode).await;
    let sample = samples(1).remove(0);
    let id = sample.transaction.id();
    let outpoint = first_output(&sample);
    let output =
        transparent::CreatedOutput::Legacy(sample.transaction.transaction().outputs()[0].clone());

    // Today's pool answers a waiter registered before the admission when the
    // transaction is admitted. The core does not hold waiters.
    let waiter = match mode {
        Mode::Classic => Some(tokio::spawn(
            harness.start_call(Request::AwaitOutput(outpoint)).await,
        )),
        Mode::Core => None,
    };
    harness.admit(&sample).await;
    if let Some(waiter) = waiter {
        let answer = timeout(ANSWER_WAIT, waiter)
            .await
            .expect("the waiter is answered at admission")
            .expect("the waiter task does not panic")
            .expect("the waiter gets the output");
        assert!(matches!(answer, Response::UnspentOutput(answered) if answered == output));
    }

    // A wait for an output already in the pool is answered at once.
    let answer = timeout(ANSWER_WAIT, harness.call(Request::AwaitOutput(outpoint)))
        .await
        .expect("a present output is answered at once")
        .expect("the output is present");
    assert!(matches!(answer, Response::UnspentOutput(answered) if answered == output));

    assert_eq!(harness.ids().await, [id].into());
    for request in [
        Request::TransactionsById([id, unknown_id(0)].into()),
        Request::TransactionsByMinedId([id.mined_id()].into()),
    ] {
        assert!(matches!(
            harness.ask(request).await,
            Response::Transactions(txs) if txs == vec![sample.transaction.clone()]
        ));
    }
    let Response::TransactionWithDeps {
        transaction,
        dependencies,
    } = harness
        .ask(Request::TransactionWithDepsByMinedId(id.mined_id()))
        .await
    else {
        panic!("a pooled transaction is answered with its dependencies");
    };
    assert_eq!(transaction.transaction, sample.transaction);
    assert!(dependencies.is_empty());

    let (transactions, tip_hash) = harness.full().await;
    assert_eq!(
        transactions
            .iter()
            .map(|tx| tx.transaction.id())
            .collect::<Vec<_>>(),
        vec![id]
    );
    assert_eq!(tip_hash, harness.tip_hash());

    let expected_bytes = sample.transaction.size();
    assert!(matches!(
        harness.ask(Request::QueueStats).await,
        Response::QueueStats { size: 1, bytes, usage, fully_notified: None }
            if bytes == expected_bytes && usage == expected_bytes
    ));
    let tip = harness.tip_hash();
    assert!(matches!(
        harness.ask(Request::UnspentOutput(outpoint)).await,
        Response::TransparentOutput(Some(CreatedOrSpent::Created { output: answered, tx_version, last_seen_hash }))
            if transparent::CreatedOutput::Legacy(answered.clone()) == output
                && tx_version == sample.transaction.transaction().version()
                && last_seen_hash == tip
    ));

    // Today's admission waits for gossip until it is taken, a limit at a
    // time. The core announces from its change log, so it has nothing to
    // take here: a difference made on purpose.
    let gossiped: HashSet<UnminedTxId> = match mode {
        Mode::Classic => [id].into(),
        Mode::Core => HashSet::new(),
    };
    assert!(matches!(
        harness.ask(Request::TakePendingGossipTransactionIds { limit: 0 }).await,
        Response::TransactionIds(ids) if ids.is_empty()
    ));
    assert!(matches!(
        harness.ask(Request::TakePendingGossipTransactionIds { limit: 1 }).await,
        Response::TransactionIds(ids) if ids == gossiped
    ));
    assert!(matches!(
        harness.ask(Request::TakePendingGossipTransactionIds { limit: 1 }).await,
        Response::TransactionIds(ids) if ids.is_empty()
    ));

    // A pooled transaction is refused at the first stage, as a body or an id.
    assert_eq!(
        harness
            .queue_one(sample.transaction.clone())
            .await
            .unbox_mempool_error(),
        MempoolError::InMempool
    );
    assert_eq!(
        harness.queue_one(id).await.unbox_mempool_error(),
        MempoolError::InMempool
    );

    // A peer that offers it again is not asked for it.
    let request = Request::QueueFromPeer {
        transactions: vec![id.into()],
        source: legacy_peer(1),
    };
    assert!(matches!(harness.ask(request).await, Response::Queued(answers) if answers.is_empty()));
    harness.peers.expect_no_requests().await;
    harness.verifier.expect_no_requests().await;
}

async fn legacy_announcer_is_sent_to_network_download_request(mode: Mode) {
    let mut harness = active_pool(mode).await;
    let sample = samples(1).remove(0);
    let id = sample.transaction.id();
    let addr = std::net::SocketAddr::from(([192, 0, 2, 1], 48233));

    harness
        .ask(Request::QueueFromPeer {
            transactions: vec![id.into()],
            source: QueueSource::LegacySocket(addr),
        })
        .await;
    let fetch = harness
        .peers
        .expect_request(zn::Request::TransactionsByIdFrom {
            ids: [id].into(),
            source: zn::PeerSource::LegacySocket(addr.into()),
        })
        .await;
    harness
        .ask(Request::QueueFromPeer {
            transactions: vec![id.into()],
            source: legacy_peer(2),
        })
        .await;
    fetch.respond(zn::Response::Transactions(vec![
        zn::InventoryResponse::Available((sample.transaction.clone(), None)),
    ]));
    harness.verify(Ok(passed(&sample, Vec::new()))).await;
    timeout(ANSWER_WAIT, async {
        while !harness.ids().await.contains(&id) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the original download is admitted");
    harness.peers.expect_no_requests().await;
    harness.verifier.expect_no_requests().await;
}

async fn queued_id_is_fetched_then_verified(mode: Mode) {
    let mut harness = active_pool(mode).await;
    let sample = samples(1).remove(0);
    let id = sample.transaction.id();

    let receiver = harness
        .queue_one(id)
        .await
        .expect("a new id passes the first stage");
    harness
        .peers
        .expect_request(zn::Request::TransactionsById([id].into()))
        .await
        .respond(zn::Response::Transactions(vec![
            zn::InventoryResponse::Available((sample.transaction.clone(), None)),
        ]));
    harness.verify(Ok(passed(&sample, Vec::new()))).await;
    harness
        .outcome(receiver)
        .await
        .expect("a fetched and verified transaction is admitted");
    assert_eq!(harness.ids().await, [id].into());
}

async fn failed_fetch_answers_the_receiver_and_caches_nothing(mode: Mode) {
    let mut harness = active_pool(mode).await;
    let id = samples(1).remove(0).transaction.id();

    let receiver = harness
        .queue_one(id)
        .await
        .expect("a new id passes the first stage");
    harness
        .peers
        .expect_request(zn::Request::TransactionsById([id].into()))
        .await
        .respond(zn::Response::Transactions(Vec::new()));
    let error = harness
        .outcome(receiver)
        .await
        .expect_err("a fetch that returns nothing fails");
    assert!(
        error.to_string().starts_with("failed to validate tx: "),
        "{error}"
    );

    assert!(harness.rejected([id]).await.is_empty());
    harness
        .queue_one(id)
        .await
        .expect("a failed fetch leaves the id free to queue again");
}

async fn failed_verification_is_answered_then_cached_for_the_tip(mode: Mode) {
    let mut harness = active_pool(mode).await;
    let sample = samples(1).remove(0);
    let id = sample.transaction.id();

    let receiver = harness
        .queue_one(sample.transaction.clone())
        .await
        .expect("a new body passes the first stage");
    harness.verify(Err(TransactionError::BadBalance)).await;
    let error = harness
        .outcome(receiver)
        .await
        .expect_err("an invalid transaction is refused");
    assert!(
        error.to_string().starts_with("failed to validate tx: "),
        "{error}"
    );

    assert_eq!(harness.rejected([id, unknown_id(0)]).await, [id].into());
    for item in [Gossip::from(id), sample.transaction.clone().into()] {
        assert!(matches!(
            harness.queue_one(item).await.unbox_mempool_error(),
            MempoolError::StorageExactTip(ExactTipRejectionError::FailedVerification(
                TransactionError::BadBalance
            ))
        ));
    }
    assert!(harness.ids().await.is_empty());
}

/// A verifier failure on this node says nothing about the transaction, so
/// neither pool caches it, and the same body is admitted at the same tip.
async fn local_verifier_failures_are_not_cached(mode: Mode) {
    let local_failures = [
        TransactionError::StateUnavailable("read capacity exhausted".into()),
        TransactionError::ValidateMempoolLockTimeError("median-time lookup failed".into()),
        TransactionError::InternalDowncastError("unknown verifier error".into()),
    ];
    for failure in local_failures {
        let mut harness = active_pool(mode).await;
        let sample = samples(1).remove(0);
        let id = sample.transaction.id();

        let receiver = harness
            .queue_one(sample.transaction.clone())
            .await
            .expect("a new body passes the first stage");
        harness.verify(Err(failure.clone())).await;
        harness
            .outcome(receiver)
            .await
            .expect_err("a local verifier failure refuses the transaction");
        assert!(harness.rejected([id]).await.is_empty(), "{failure:?}");

        harness.admit(&sample).await;
        assert_eq!(harness.ids().await, [id].into(), "{failure:?}");
    }
}

/// A failed verification is remembered for its exact authorizing data, so
/// the same effects with other authorizing data are verified and admitted.
async fn rejection_is_kept_for_the_exact_authorization(mode: Mode) {
    let mut harness = active_pool(mode).await;
    let (a, b) = v5_pair();
    let (a_id, b_id) = (a.transaction.id(), b.transaction.id());

    let receiver = harness
        .queue_one(a.transaction.clone())
        .await
        .expect("a new body passes the first stage");
    harness.verify(Err(TransactionError::BadBalance)).await;
    harness
        .outcome(receiver)
        .await
        .expect_err("an invalid transaction is refused");
    harness.admit(&b).await;

    assert_eq!(harness.rejected([a_id, b_id]).await, [a_id].into());
    assert_eq!(harness.ids().await, [b_id].into());
}

async fn too_large_rejection_is_answered_at_the_receiver_stage(mode: Mode) {
    let config = Config {
        max_transaction_bytes: 1,
        ..Config::default()
    };
    let mut harness = pool(config, Peers::Mock, mode).await;
    harness.activate().await;
    let sample = samples(1).remove(0);
    let id = sample.transaction.id();

    let receiver = harness
        .queue_one(sample.transaction.clone())
        .await
        .expect("the size check comes after the first stage");
    let error = harness
        .outcome(receiver)
        .await
        .expect_err("an oversized transaction is refused");
    assert!(
        error
            .to_string()
            .contains("exceeding the configured mempool maximum"),
        "{error}"
    );
    assert_eq!(harness.rejected([id]).await, [id].into());

    // The cached rejection still passes the first stage, as a body or an id,
    // and completes the receiver with the cached error.
    for item in [sample.transaction.clone().into(), Gossip::from(id)] {
        let receiver = harness
            .queue_one(item)
            .await
            .expect("a cached size rejection is a receiver-stage answer");
        let error = harness
            .outcome(receiver)
            .await
            .expect_err("the cached rejection is the answer");
        assert!(
            error
                .to_string()
                .contains("exceeding the configured mempool maximum"),
            "{error}"
        );
    }
    harness.peers.expect_no_requests().await;
    harness.verifier.expect_no_requests().await;
}

async fn pool_dependency_limits_are_answered_then_cached_for_the_tip(mode: Mode) {
    let mut harness = active_pool(mode).await;
    let [a, b, c, d, e, f]: [VerifiedUnminedTx; 6] = samples(6).try_into().expect("six samples");

    // A parent the pool does not hold. Today's pool refuses it and caches
    // the refusal. The core verifies it again instead, because the parent
    // may have been mined since the verifier looked: a difference made on
    // purpose, which the machine tests cover.
    if mode == Mode::Classic {
        let error = harness
            .submit(&a, vec![OutPoint::from_usize(unknown_id(0).mined_id(), 0)])
            .await
            .expect_err("a missing pool parent is refused");
        let missing = MempoolError::StorageEffectsTip(SameEffectsTipRejectionError::MissingOutput);
        assert_eq!(error.unbox_mempool_error(), missing);
        assert_eq!(
            harness
                .queue_one(a.transaction.id())
                .await
                .unbox_mempool_error(),
            missing
        );
    }

    // A chain of three: b, then c spending b, then d spending c.
    harness.admit(&b).await;
    harness
        .submit(&c, vec![first_output(&b)])
        .await
        .expect("one pooled ancestor is allowed");
    harness
        .submit(&d, vec![first_output(&c)])
        .await
        .expect("two pooled ancestors are allowed");
    let Response::TransactionWithDeps { dependencies, .. } = harness
        .ask(Request::TransactionWithDepsByMinedId(
            d.transaction.id().mined_id(),
        ))
        .await
    else {
        panic!("a pooled transaction is answered with its dependencies");
    };
    assert_eq!(dependencies, [c.transaction.id().mined_id()].into());

    // A third ancestor is refused.
    let error = harness
        .submit(&e, vec![first_output(&d)])
        .await
        .expect_err("three pooled ancestors are refused");
    assert_eq!(
        error.unbox_mempool_error(),
        MempoolError::StorageEffectsTip(SameEffectsTipRejectionError::TooManyAncestors)
    );

    // A fourth member of a full package is refused.
    let error = harness
        .submit(&f, vec![first_output(&b)])
        .await
        .expect_err("a package holds at most three transactions");
    let package =
        MempoolError::StorageEffectsTip(SameEffectsTipRejectionError::TooManyPackageTransactions);
    assert_eq!(error.unbox_mempool_error(), package);
    assert_eq!(
        harness
            .queue_one(f.transaction.clone())
            .await
            .unbox_mempool_error(),
        package
    );

    assert_eq!(
        harness.ids().await,
        [b.transaction.id(), c.transaction.id(), d.transaction.id()].into()
    );
}

async fn mined_transaction_is_rejected_for_the_chain_and_tip_rejections_end(mode: Mode) {
    let mut harness = pool(Config::default(), Peers::Silent, mode).await;
    harness.activate().await;
    // Block 1 starts an upgrade, which resets the pool, so the test starts
    // after it.
    harness
        .commit(zakura_test::vectors::BLOCK_MAINNET_1_BYTES.as_slice())
        .await;
    let mined = Network::Mainnet
        .unmined_transactions_in_blocks(2..=2)
        .next()
        .expect("block 2 has a transaction");
    let mined_id = mined.transaction.id();
    let invalid = Network::Mainnet
        .unmined_transactions_in_blocks(3..=3)
        .next()
        .expect("block 3 has a transaction");
    let invalid_id = invalid.transaction.id();

    harness.admit(&mined).await;
    let receiver = harness
        .queue_one(invalid.transaction.clone())
        .await
        .expect("a new body passes the first stage");
    harness.verify(Err(TransactionError::BadBalance)).await;
    harness
        .outcome(receiver)
        .await
        .expect_err("an invalid transaction is refused");
    assert_eq!(
        harness.rejected([mined_id, invalid_id]).await,
        [invalid_id].into()
    );

    harness
        .commit(zakura_test::vectors::BLOCK_MAINNET_2_BYTES.as_slice())
        .await;

    // The mined transaction left the pool and is rejected while the chain
    // grows. The tip-scoped rejection ended with the tip.
    assert!(harness.ids().await.is_empty());
    assert_eq!(
        harness.rejected([mined_id, invalid_id]).await,
        [mined_id].into()
    );
    assert_eq!(
        harness.queue_one(mined_id).await.unbox_mempool_error(),
        MempoolError::StorageEffectsChain(SameEffectsChainRejectionError::Mined)
    );
    harness
        .queue_one(invalid_id)
        .await
        .expect("a tip-scoped rejection ends with the tip");

    let (transactions, tip_hash) = harness.full().await;
    assert!(transactions.is_empty());
    assert_eq!(tip_hash, harness.tip_hash(), "the new tip's hash");
}

async fn same_id_twice_is_already_queued_at_the_first_stage(mode: Mode) {
    let mut harness = pool(Config::default(), Peers::Silent, mode).await;
    harness.activate().await;
    let sample = samples(1).remove(0);
    let id = sample.transaction.id();

    let mut answers = harness.queue(vec![id.into(), id.into()]).await;
    assert_eq!(answers.len(), 2);
    assert_eq!(
        answers.pop().expect("two answers").unbox_mempool_error(),
        MempoolError::AlreadyQueued
    );
    answers
        .pop()
        .expect("two answers")
        .expect("the first copy is queued");

    assert_eq!(
        harness.queue_one(id).await.unbox_mempool_error(),
        MempoolError::AlreadyQueued
    );
    // A body of an id that is being fetched is refused too.
    let body = harness.queue_one(sample.transaction.clone()).await;
    assert_eq!(body.unbox_mempool_error(), MempoolError::AlreadyQueued);
}

async fn full_queue_is_refused_at_the_first_stage(mode: Mode) {
    let mut harness = pool(Config::default(), Peers::Silent, mode).await;
    harness.activate().await;

    let answers = harness
        .queue(
            (0..MAX_INBOUND_CONCURRENCY)
                .map(|i| unknown_id(i).into())
                .collect(),
        )
        .await;
    assert_eq!(answers.len(), MAX_INBOUND_CONCURRENCY);
    assert!(answers.iter().all(Result::is_ok), "500 fetches fit");

    let extra = MAX_INBOUND_CONCURRENCY;
    for item in [
        Gossip::from(unknown_id(extra)),
        samples(1).remove(0).transaction.into(),
    ] {
        assert_eq!(
            harness.queue_one(item).await.unbox_mempool_error(),
            MempoolError::FullQueue
        );
    }
    // A peer's offer is dropped without an answer.
    let request = Request::QueueFromPeer {
        transactions: vec![unknown_id(extra).into()],
        source: legacy_peer(1),
    };
    assert!(matches!(harness.ask(request).await, Response::Queued(answers) if answers.is_empty()));
    assert!(harness.ids().await.is_empty());
}

async fn one_peer_holds_at_most_five_fetches(mode: Mode) {
    let mut harness = pool(Config::default(), Peers::Silent, mode).await;
    harness.activate().await;
    let offered: Vec<_> = (0..=MAX_INBOUND_CONCURRENCY_PER_PEER)
        .map(unknown_id)
        .collect();

    let request = Request::QueueFromPeer {
        transactions: offered.iter().copied().map(Gossip::from).collect(),
        source: legacy_peer(1),
    };
    assert!(matches!(harness.ask(request).await, Response::Queued(answers) if answers.is_empty()));

    // The first five are in flight. The sixth was dropped, so the crawler can
    // still queue it.
    assert_eq!(
        harness.queue_one(offered[0]).await.unbox_mempool_error(),
        MempoolError::AlreadyQueued
    );
    harness
        .queue_one(offered[MAX_INBOUND_CONCURRENCY_PER_PEER])
        .await
        .expect("the peer's sixth offer was not queued");

    // Another peer has its own five.
    let others: Vec<_> = (100..100 + MAX_INBOUND_CONCURRENCY_PER_PEER)
        .map(unknown_id)
        .collect();
    let request = Request::QueueFromPeer {
        transactions: others.iter().copied().map(Gossip::from).collect(),
        source: legacy_peer(2),
    };
    harness.ask(request).await;
    for id in others {
        assert_eq!(
            harness.queue_one(id).await.unbox_mempool_error(),
            MempoolError::AlreadyQueued
        );
    }
}

/// An id another peer is already fetching takes none of a peer's five
/// slots, so a peer that advertises five such ids and one new one still has
/// the new one fetched.
async fn ids_another_peer_is_fetching_take_none_of_a_peers_slots(mode: Mode) {
    let mut harness = pool(Config::default(), Peers::Silent, mode).await;
    harness.activate().await;
    let fetching: Vec<_> = (0..MAX_INBOUND_CONCURRENCY_PER_PEER)
        .map(unknown_id)
        .collect();
    let new = unknown_id(MAX_INBOUND_CONCURRENCY_PER_PEER);
    let request = Request::QueueFromPeer {
        transactions: fetching.iter().copied().map(Gossip::from).collect(),
        source: legacy_peer(1),
    };
    harness.ask(request).await;

    let mut offered: Vec<Gossip> = fetching.iter().copied().map(Gossip::from).collect();
    offered.push(new.into());
    let request = Request::QueueFromPeer {
        transactions: offered,
        source: legacy_peer(2),
    };
    harness.ask(request).await;
    assert_eq!(
        harness.queue_one(new).await.unbox_mempool_error(),
        MempoolError::AlreadyQueued,
        "the second peer's new id is being fetched"
    );
}

/// The core only: a body that earns its legacy peer a cooldown silences that
/// peer. Its next push is ignored and never verified, and another peer's push
/// still is. The adapter keeps the cooldown, since the core knows no peers.
///
/// Today's pool does the same, and its own tests cover it
/// (`sprout_deposits_start_cooldowns` and the peer cooldown tests). This
/// harness cannot show it for today's pool: that pool starts cooldowns only
/// while its tip is recent, and the harness's tip is the genesis block. The
/// core's adapter is told it is current here.
#[tokio::test(flavor = "multi_thread")]
async fn a_cooldown_failure_silences_the_peer_that_sent_it() {
    let mut harness = active_pool(Mode::Core).await;
    let mut bodies = samples(3);
    let (failing, ignored, other) = (bodies.remove(0), bodies.remove(0), bodies.remove(0));

    let push = |tx: &VerifiedUnminedTx, peer: u8| Request::QueueFromPeer {
        transactions: vec![tx.transaction.clone().into()],
        source: legacy_peer(peer),
    };
    harness.ask(push(&failing, 1)).await;
    harness
        .verify(Err(TransactionError::DisabledAddToSproutPool))
        .await;
    // The rejection is cached once the failure is handled. The cooldown
    // starts with it, so the next push sees it.
    let id = failing.transaction.id();
    for _ in 0..100 {
        if harness.rejected([id]).await.contains(&id) {
            break;
        }
        time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(harness.rejected([id]).await, [id].into());
    time::sleep(Duration::from_millis(200)).await;

    harness.ask(push(&ignored, 1)).await;
    harness.verifier.expect_no_requests().await;

    harness.ask(push(&other, 2)).await;
    harness.verify(Ok(passed(&other, Vec::new()))).await;
}

/// A block that mines an id a peer's fetch is waiting on frees that fetch's
/// slot, as today's pool cancels the download, so the peer's next offer is
/// taken.
async fn a_mined_id_frees_its_fetch_slot(mode: Mode) {
    let mut harness = pool(Config::default(), Peers::Silent, mode).await;
    harness.activate().await;
    // Block 1 starts an upgrade, which resets today's pool.
    harness
        .commit(zakura_test::vectors::BLOCK_MAINNET_1_BYTES.as_slice())
        .await;
    let mined = Network::Mainnet
        .unmined_transactions_in_blocks(2..=2)
        .next()
        .expect("block 2 has a transaction")
        .transaction
        .id();
    let mut offered = vec![mined];
    offered.extend((1..MAX_INBOUND_CONCURRENCY_PER_PEER).map(unknown_id));
    let request = Request::QueueFromPeer {
        transactions: offered.iter().copied().map(Gossip::from).collect(),
        source: legacy_peer(1),
    };
    harness.ask(request).await;
    assert_eq!(
        harness.queue_one(mined).await.unbox_mempool_error(),
        MempoolError::AlreadyQueued,
        "the peer's five fetches are out"
    );

    harness
        .commit(zakura_test::vectors::BLOCK_MAINNET_2_BYTES.as_slice())
        .await;

    // The mined id's fetch is gone, so the peer has room for one more. Its
    // slot frees a moment after the block, so each try offers a fresh id: a
    // try that came too early leaves its id queued by this node instead.
    let mut taken = false;
    for attempt in 0..(ANSWER_WAIT.as_millis() / 50) {
        let next = unknown_id(9 + usize::try_from(attempt).expect("few attempts"));
        let request = Request::QueueFromPeer {
            transactions: vec![Gossip::from(next)],
            source: legacy_peer(1),
        };
        harness.ask(request).await;
        if let Err(error) = harness.queue_one(next).await {
            if error.unbox_mempool_error() == MempoolError::AlreadyQueued {
                taken = true;
                break;
            }
        }
        time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        taken,
        "the peer's next offer is fetched once the mined id's slot is free"
    );
}

/// An id a block mines while the pool is still fetching it is answered at
/// the second stage as today's pool answers a cancelled task.
async fn a_transaction_mined_while_it_is_brought_in_is_answered_as_cancelled(mode: Mode) {
    let mut harness = pool(Config::default(), Peers::Mock, mode).await;
    harness.activate().await;
    // Block 1 starts an upgrade, which resets today's pool.
    harness
        .commit(zakura_test::vectors::BLOCK_MAINNET_1_BYTES.as_slice())
        .await;
    let fetched = Network::Mainnet
        .unmined_transactions_in_blocks(2..=2)
        .next()
        .expect("block 2 has a transaction")
        .transaction;
    let fetching = harness
        .queue_one(fetched.id())
        .await
        .expect("the id is queued");
    // The pool fetches only after it checks that the id isn't mined, so
    // waiting for the fetch keeps block 2 from landing before that check.
    // The fetch is never answered.
    let _unanswered = harness
        .peers
        .expect_request(zn::Request::TransactionsById([fetched.id()].into()))
        .await;

    harness
        .commit(zakura_test::vectors::BLOCK_MAINNET_2_BYTES.as_slice())
        .await;
    let answer = harness
        .outcome(fetching)
        .await
        .expect_err("the fetch is cancelled");
    assert_eq!(
        answer.to_string(),
        "verification cancelled",
        "a cancelled fetch"
    );
}

/// A body a block mines while the pool is still verifying it is answered
/// at the second stage as today's pool answers a cancelled task.
async fn a_body_mined_while_it_is_verified_is_answered_as_cancelled(mode: Mode) {
    let mut harness = pool(Config::default(), Peers::Silent, mode).await;
    harness.activate().await;
    harness
        .commit(zakura_test::vectors::BLOCK_MAINNET_1_BYTES.as_slice())
        .await;
    let body = Network::Mainnet
        .unmined_transactions_in_blocks(2..=2)
        .next()
        .expect("block 2 has a transaction")
        .transaction;
    let verifying = harness.queue_one(body).await.expect("the body is queued");
    let _unanswered = harness
        .verifier
        .expect_request_that(|request| matches!(request, tx::Request::Mempool { .. }))
        .await;

    harness
        .commit(zakura_test::vectors::BLOCK_MAINNET_2_BYTES.as_slice())
        .await;
    let answer = harness
        .outcome(verifying)
        .await
        .expect_err("the verification is cancelled");
    assert_eq!(
        answer.to_string(),
        "verification cancelled",
        "a cancelled verification"
    );
}

/// Today's pool only. Its waits register when the request is called, so the
/// test can hold 65,536 of them without polling. The core holds no waits: it
/// answers an output lookup at once, from its snapshot.
async fn output_waits_are_limited_to_distinct_outpoints(mode: Mode) {
    if mode == Mode::Core {
        return;
    }
    let mut harness = active_pool(mode).await;
    let outpoint = |index: usize| OutPoint::from_usize(unknown_id(index).mined_id(), 0);

    // Each wait holds its place while its future is alive.
    let mut waits = Vec::with_capacity(MAX_PENDING_OUTPUTS);
    for index in 0..MAX_PENDING_OUTPUTS {
        waits.push(
            harness
                .start_call(Request::AwaitOutput(outpoint(index)))
                .await,
        );
    }

    let error = harness
        .call(Request::AwaitOutput(outpoint(MAX_PENDING_OUTPUTS)))
        .await
        .expect_err("a new outpoint past the limit is refused");
    assert!(
        error.downcast_ref::<PendingOutputsFull>().is_some(),
        "{error:?}"
    );

    // Another wait for an outpoint already waited on is accepted.
    let again = harness.start_call(Request::AwaitOutput(outpoint(0))).await;
    assert!(timeout(SILENCE, again).await.is_err());

    // Abandoned waits keep their places until the next scheduled prune, so a
    // new outpoint is still refused right after every waiter left.
    drop(waits);
    time::sleep(Duration::from_millis(10)).await;
    let error = harness
        .call(Request::AwaitOutput(outpoint(MAX_PENDING_OUTPUTS)))
        .await
        .expect_err("abandoned waits are not pruned before the refusal");
    assert!(
        error.downcast_ref::<PendingOutputsFull>().is_some(),
        "{error:?}"
    );
}

/// The indexer's change stream reports an admission as added and a refused
/// verification as invalidated, one event each.
async fn change_stream_reports_admissions_and_refusals(mode: Mode) {
    let mut harness = active_pool(mode).await;
    let mut changes = harness.changes.subscribe();
    let [admitted, refused]: [VerifiedUnminedTx; 2] = samples(2).try_into().expect("two samples");

    harness.admit(&admitted).await;
    let receiver = harness
        .queue_one(refused.transaction.clone())
        .await
        .expect("a new body passes the first stage");
    harness.verify(Err(TransactionError::BadBalance)).await;
    harness
        .outcome(receiver)
        .await
        .expect_err("an invalid transaction is refused");

    let mut events: Vec<(MempoolChangeKind, HashSet<UnminedTxId>)> = Vec::new();
    while events.len() < 2 {
        // Today's pool reports a refusal on its next poll, after it answered
        // the receiver, so it is polled as the queue checker polls it.
        harness.ask(Request::CheckForVerifiedTransactions).await;
        let change: MempoolChange = timeout(ANSWER_WAIT, changes.recv())
            .await
            .expect("the change stream reports both")
            .expect("the change stream stays open");
        events.push((change.kind(), change.tx_ids().clone()));
    }
    assert_eq!(
        events,
        vec![
            (MempoolChangeKind::Added, [admitted.transaction.id()].into()),
            (
                MempoolChangeKind::Invalidated,
                [refused.transaction.id()].into()
            ),
        ]
    );
}

/// Transactions in the recovery gate.
const RECOVERY_POOL: usize = 1_500;

/// How long the recovery gate's verifier takes for each transaction.
const RECOVERY_VERIFY_DELAY: Duration = Duration::from_millis(40);

/// `count` distinct transactions with no spends that conflict: copies of one
/// sample that differ in their lock time.
fn distinct(count: usize) -> Vec<VerifiedUnminedTx> {
    use zakura_chain::transaction::{LockTime, Transaction, UnminedTx};

    let template = samples(1).remove(0);
    (0..count)
        .map(|n| {
            let mut transaction = Transaction::clone(template.transaction.transaction());
            let height = Height(u32::try_from(n + 1).expect("few transactions"));
            match &mut transaction {
                Transaction::V7Recovery(_) => {
                    unreachable!("the sample transaction has a lock time")
                }
                Transaction::V1 { lock_time, .. }
                | Transaction::V2 { lock_time, .. }
                | Transaction::V3 { lock_time, .. }
                | Transaction::V4 { lock_time, .. }
                | Transaction::V5 { lock_time, .. }
                | Transaction::V6 { lock_time, .. }
                | Transaction::V7Standard { lock_time, .. } => {
                    *lock_time = LockTime::Height(height)
                }
            }
            VerifiedUnminedTx {
                transaction: UnminedTx::from(transaction),
                ..template.clone()
            }
        })
        .collect()
}

/// A verifier that passes each of `txs`, taking [`RECOVERY_VERIFY_DELAY`]
/// for each, and the most verifications it ran at once.
fn delayed_verifier(
    txs: &[VerifiedUnminedTx],
) -> (VerifierService, Arc<std::sync::atomic::AtomicUsize>) {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let txs: Arc<std::collections::HashMap<UnminedTxId, VerifiedUnminedTx>> = Arc::new(
        txs.iter()
            .map(|tx| (tx.transaction.id(), tx.clone()))
            .collect(),
    );
    let running = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let service = {
        let peak = peak.clone();
        BoxService::new(tower::service_fn(move |request: tx::Request| {
            let (txs, running, peak) = (txs.clone(), running.clone(), peak.clone());
            async move {
                let tx::Request::Mempool { transaction, .. } = request else {
                    unreachable!("the pools verify only for the mempool");
                };
                let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                time::sleep(RECOVERY_VERIFY_DELAY).await;
                running.fetch_sub(1, Ordering::SeqCst);
                Ok(passed(&txs[&transaction.id()], Vec::new()))
            }
        }))
    };
    (service, peak)
}

/// Queues every one of `txs` that `harness`'s pool does not hold, and
/// returns how many it held before.
async fn fill(harness: &mut Harness, txs: &[VerifiedUnminedTx]) -> usize {
    let held = harness.ids().await;
    let missing: Vec<Gossip> = txs
        .iter()
        .filter(|tx| !held.contains(&tx.transaction.id()))
        .map(|tx| tx.transaction.clone().into())
        .collect();
    let _answers = harness.queue(missing).await;
    held.len()
}

/// How a pool recovered from a reset: how long until it showed a
/// transaction again, how long until it held every one, how long a new
/// transaction submitted just after the reset took to be admitted from its
/// submission (`None` if it was refused), and the most verifications run at
/// once while it recovered.
#[derive(Debug)]
struct Recovery {
    first: Option<Duration>,
    full: Option<Duration>,
    fresh: Option<Duration>,
    peak: usize,
}

/// Fills `mode`'s pool with [`RECOVERY_POOL`] transactions, resets it with a
/// network upgrade, and times its recovery. If `reannounce`, peers announce
/// the id of every transaction the pool lacks again until it holds them all,
/// and the pool fetches each body from the network, which today's pool
/// needs: it requeues only as many as its queue holds and drops the rest.
async fn recover(mode: Mode, reannounce: bool) -> Recovery {
    use std::sync::atomic::Ordering;

    use super::vector::{
        generate_test_chain, nu_activation_test_network, NU5_ACTIVATION_TEST_HEIGHT,
    };

    let mut txs = distinct(RECOVERY_POOL + 1);
    let (verifier, peak) = delayed_verifier(&txs);
    // Submitted at the reset, to time an admission while the pool recovers.
    let fresh = txs.pop().expect("one more than the pool");
    // A Testnet that activates NU5 low, so one block resets today's pool and
    // hides the core's, as an upgrade does.
    let network = nu_activation_test_network();
    let reset_height = usize::try_from(NU5_ACTIVATION_TEST_HEIGHT).expect("a small height");
    let mut blocks = generate_test_chain(&network, reset_height).into_iter();
    let genesis = blocks.next().expect("the chain has a genesis block");
    let mut harness = pool_on(
        Config::default(),
        Peers::Serving(Arc::new(
            txs.iter()
                .map(|tx| (tx.transaction.id(), tx.transaction.clone()))
                .collect(),
        )),
        mode,
        Some(verifier),
        network,
        genesis,
    )
    .await;
    harness.activate().await;
    // Every block before the one that resets.
    for _ in 2..reset_height {
        harness
            .commit_block(blocks.next().expect("the chain reaches the reset"))
            .await;
    }

    let deadline = time::Instant::now() + Duration::from_secs(120);
    while fill(&mut harness, &txs).await < RECOVERY_POOL {
        assert!(time::Instant::now() < deadline, "the pool fills");
        time::sleep(RECOVERY_VERIFY_DELAY / 4).await;
    }
    peak.store(0, Ordering::SeqCst);

    // The next block activates NU5 for the block after it, which resets
    // today's pool and hides the core's pool to be verified again.
    let reset = time::Instant::now();
    harness
        .commit_block(blocks.next().expect("the chain reaches the reset"))
        .await;
    // Timed from the submission, not the reset, so the block commit's own
    // time does not count against the admission's bound.
    let submitted_at = time::Instant::now();
    let submitted = harness
        .start_call(Request::Queue(vec![fresh.transaction.clone().into()]))
        .await;
    let fresh = tokio::spawn(async move {
        let Ok(Response::Queued(mut answers)) = submitted.await else {
            return None;
        };
        let receiver = answers.pop()?.ok()?;
        matches!(receiver.await, Ok(Ok(()))).then(|| submitted_at.elapsed())
    });
    let (mut first, mut full) = (None, None);
    let deadline = reset + Duration::from_secs(60);
    // One announcement round at a time, in the background, so a slow answer
    // to it does not delay the samples.
    let mut announcing: Option<tokio::task::JoinHandle<()>> = None;
    while full.is_none() && time::Instant::now() < deadline {
        let ids = harness.ids().await;
        let held = txs
            .iter()
            .filter(|tx| ids.contains(&tx.transaction.id()))
            .count();
        if reannounce && announcing.as_ref().is_none_or(|round| round.is_finished()) {
            // Peers announce the ids the pool lacks, five to a peer as each
            // peer's limit allows, and the pool fetches each body from the
            // network, as after a real reset.
            let missing: Vec<UnminedTxId> = txs
                .iter()
                .map(|tx| tx.transaction.id())
                .filter(|id| !ids.contains(id))
                .collect();
            let mut calls = Vec::new();
            for (peer, chunk) in missing.chunks(MAX_INBOUND_CONCURRENCY_PER_PEER).enumerate() {
                let [high, low] = u16::try_from(peer).expect("few peers").to_be_bytes();
                calls.push(
                    harness
                        .start_call(Request::QueueFromPeer {
                            transactions: chunk.iter().copied().map(Gossip::Id).collect(),
                            source: QueueSource::LegacySocket(([10, 9, high, low], 8233).into()),
                        })
                        .await,
                );
            }
            if !calls.is_empty() {
                announcing = Some(tokio::spawn(async move {
                    let _answers = futures::future::join_all(calls).await;
                }));
            }
        }
        if held > 0 && first.is_none() {
            first = Some(reset.elapsed());
        }
        if held == RECOVERY_POOL {
            full = Some(reset.elapsed());
        }
        time::sleep(RECOVERY_VERIFY_DELAY / 4).await;
    }
    Recovery {
        first,
        full,
        fresh: fresh.await.expect("the submission task does not panic"),
        peak: peak.load(Ordering::SeqCst),
    }
}

/// The recovery gate: after a reset with 1,500 pooled transactions, the core
/// shows a transaction again and holds every one no later than today's pool
/// does with every transaction announced again. Without the announcements,
/// the core alone gets every still-valid transaction back as soon. A new
/// transaction submitted just after the reset is admitted within a few
/// verifications of its submission, because the pool being verified again
/// leaves part of the core's slots free. A reorg is the same reset to both
/// pools as this upgrade.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "times the two pools against each other on a real clock, so it runs with the ignored tests, not on every pull request"]
async fn the_core_recovers_from_a_reset_no_later_than_todays_pool() {
    let classic = recover(Mode::Classic, true).await;
    let core = recover(Mode::Core, true).await;
    let core_alone = recover(Mode::Core, false).await;
    // Allow for scheduling noise: one verification's delay on top.
    let slack = RECOVERY_VERIFY_DELAY;
    let (Some(classic_full), Some(core_full), Some(alone_full)) =
        (classic.full, core.full, core_alone.full)
    else {
        panic!("every run recovers: {classic:?} {core:?} {core_alone:?}");
    };
    assert!(
        core.first.expect("shown") <= classic.first.expect("shown") + slack,
        "first transaction: core {core:?}, today's {classic:?}"
    );
    assert!(
        core_full <= classic_full + slack,
        "every transaction: core {core:?}, today's {classic:?}"
    );
    assert!(
        alone_full <= classic_full + slack,
        "the core alone: {core_alone:?}, today's {classic:?}"
    );
    assert!(
        core_alone.first.expect("shown") <= classic.first.expect("shown") + slack,
        "first transaction, the core alone: {core_alone:?}, today's {classic:?}"
    );
    for run in [&core, &core_alone] {
        assert!(
            run.fresh
                .is_some_and(|admitted| admitted <= RECOVERY_VERIFY_DELAY * 3),
            "a new transaction is admitted while the core recovers: {run:?}, today's {classic:?}"
        );
    }
    for run in [&core, &core_alone] {
        assert!(
            // The share, plus the new transaction's own verification.
            run.peak <= zakura_node_services::mempool::port::MAX_READMITTING + 1,
            "the core verifies again within its share: {run:?}"
        );
    }
}

/// The core only: an admission and a rejection emit today's metric names,
/// from the adapter, the core's task and its storage. Today's pool's metrics
/// have their own tests.
#[tokio::test(flavor = "current_thread")]
async fn core_mode_emits_todays_metrics() {
    let readings = Readings::default();
    let _recording = metrics::set_default_local_recorder(&readings);
    let mut harness = active_pool(Mode::Core).await;
    let mut bodies = samples(2);
    let (admitted, refused) = (bodies.remove(0), bodies.remove(0));

    harness.admit(&admitted).await;
    let receiver = harness
        .queue_one(refused.transaction.clone())
        .await
        .expect("a new body passes the first stage");
    harness.verify(Err(TransactionError::BadBalance)).await;
    harness
        .outcome(receiver)
        .await
        .expect_err("an invalid transaction is refused");
    harness.ids().await;

    for (key, value) in [
        ("mempool.queued.transactions.total", 2.0),
        ("mempool.currently.queued.transactions", 0.0),
        ("mempool.failed.verify.tasks.total{reason=invalid}", 1.0),
        ("zcash.mempool.size.transactions", 1.0),
    ] {
        assert_eq!(readings.get(key), Some(value), "{key}");
    }
}

/// The core only: the transaction verifier's pool handle answers an output
/// lookup at once, with the output or `OutputNotInPool`, where today's pool
/// makes it wait.
#[tokio::test(flavor = "multi_thread")]
async fn the_verifiers_pool_handle_answers_at_once() {
    let mut harness = active_pool(Mode::Core).await;
    let sample = samples(1).remove(0);
    harness.admit(&sample).await;
    let PoolUnderTest::Core { verifier_pool, .. } = &harness.pool else {
        unreachable!("the harness runs the core");
    };

    let present = verifier_pool
        .clone()
        .oneshot(Request::AwaitOutput(first_output(&sample)))
        .await
        .expect("a pooled output is answered");
    assert!(matches!(present, Response::UnspentOutput(_)));

    let missing = OutPoint::from_usize(unknown_id(0).mined_id(), 0);
    let error = timeout(
        SILENCE,
        verifier_pool.clone().oneshot(Request::AwaitOutput(missing)),
    )
    .await
    .expect("a missing output is answered at once")
    .expect_err("nothing creates it");
    assert!(
        error
            .downcast_ref::<zakura_node_services::mempool::OutputNotInPool>()
            .is_some(),
        "{error:?}"
    );
}

/// The core only: its size gauges are exported from the start, as zeros
/// while it is empty, then follow what it holds.
#[tokio::test(flavor = "current_thread")]
async fn core_size_gauges_start_at_zero_and_follow_the_pool() {
    let readings = Readings::default();
    let _recording = metrics::set_default_local_recorder(&readings);
    let mut harness = active_pool(Mode::Core).await;
    let gauges = |readings: &Readings| {
        ["pooled", "readmitting"]
            .map(|gauge| readings.get(&format!("mempool.core.transactions.{gauge}")))
    };
    assert_eq!(
        gauges(&readings),
        [Some(0.0); 2],
        "an empty pool exports zeros"
    );

    harness.admit(&samples(1)[0]).await;
    harness.ids().await;
    assert_eq!(gauges(&readings), [Some(1.0), Some(0.0)]);
}

/// An id another peer's fetch already has takes none of an advertiser's
/// five slots: with it and five fresh ids, the advertiser's five fresh ids
/// are all fetched and nothing is refused.
async fn a_queued_id_takes_no_peer_slot(mode: Mode) {
    let readings = Readings::default();
    let _recording = metrics::set_default_local_recorder(&readings);
    let mut harness = pool(Config::default(), Peers::Silent, mode).await;
    harness.activate().await;
    let pending = unknown_id(0);
    harness
        .ask(Request::QueueFromPeer {
            transactions: vec![pending.into()],
            source: legacy_peer(1),
        })
        .await;
    let fresh: Vec<_> = (1..=MAX_INBOUND_CONCURRENCY_PER_PEER)
        .map(unknown_id)
        .collect();
    harness
        .ask(Request::QueueFromPeer {
            transactions: std::iter::once(pending)
                .chain(fresh.iter().copied())
                .map(Gossip::from)
                .collect(),
            source: legacy_peer(2),
        })
        .await;

    assert_eq!(
        readings
            .get("mempool.full_queue.per_peer.total")
            .unwrap_or(0.0),
        0.0,
        "nothing was refused"
    );
    for id in fresh {
        assert_eq!(
            harness.queue_one(id).await.unbox_mempool_error(),
            MempoolError::AlreadyQueued,
            "each fresh id is in flight"
        );
    }
}

/// [`a_queued_id_takes_no_peer_slot`] against both pools, each on one
/// thread so the test's recorder sees every task's metrics.
mod a_queued_id_takes_no_peer_slot {
    use super::Mode;

    #[tokio::test(flavor = "current_thread")]
    async fn classic() {
        super::a_queued_id_takes_no_peer_slot(Mode::Classic).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn core() {
        super::a_queued_id_takes_no_peer_slot(Mode::Core).await;
    }
}

both_pools!(
    a_mined_id_frees_its_fetch_slot,
    change_stream_reports_admissions_and_refusals,
    inactive_pool_answers_each_request_as_today,
    empty_active_pool_answers_each_query_as_today,
    admitted_body_is_served_by_every_query,
    queued_id_is_fetched_then_verified,
    legacy_announcer_is_sent_to_network_download_request,
    failed_fetch_answers_the_receiver_and_caches_nothing,
    failed_verification_is_answered_then_cached_for_the_tip,
    local_verifier_failures_are_not_cached,
    rejection_is_kept_for_the_exact_authorization,
    too_large_rejection_is_answered_at_the_receiver_stage,
    pool_dependency_limits_are_answered_then_cached_for_the_tip,
    mined_transaction_is_rejected_for_the_chain_and_tip_rejections_end,
    same_id_twice_is_already_queued_at_the_first_stage,
    full_queue_is_refused_at_the_first_stage,
    one_peer_holds_at_most_five_fetches,
    ids_another_peer_is_fetching_take_none_of_a_peers_slots,
    output_waits_are_limited_to_distinct_outpoints,
    a_transaction_mined_while_it_is_brought_in_is_answered_as_cancelled,
    a_body_mined_while_it_is_verified_is_answered_as_cancelled,
);

/// One step of a replayed trace, and what each pool answered.
#[derive(Debug, Eq, PartialEq)]
enum Answered {
    /// A submission: its first-stage answer, then its second if it passed
    /// the first. Errors are compared by their text, which RPC returns.
    Submitted(Result<Result<(), String>, String>),
    /// A block was committed.
    Committed,
}

/// A small deterministic generator for the replay traces.
struct Trace(u64);

impl Trace {
    /// A number below `n`.
    fn pick(&mut self, n: usize) -> usize {
        // xorshift64, enough to vary a trace.
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        usize::try_from(self.0 % u64::try_from(n).expect("a small bound")).expect("a small pick")
    }
}

impl Harness {
    /// Submits `tx` and answers its verification with `pass`, if the pool
    /// asks for one. Returns both stages' answers.
    async fn replay_submit(&mut self, tx: &VerifiedUnminedTx, pass: bool) -> Answered {
        let receiver = match self.queue_one(tx.transaction.clone()).await {
            Ok(receiver) => receiver,
            Err(error) => return Answered::Submitted(Err(error.to_string())),
        };
        let answer = if pass {
            Ok(passed(tx, Vec::new()))
        } else {
            Err(TransactionError::BadBalance)
        };
        self.verify(answer).await;
        Answered::Submitted(Ok(self
            .outcome(receiver)
            .await
            .map_err(|error| error.to_string())))
    }
}

/// The replay test from the M1 plan: today's pool and the pool core are
/// driven with one generated trace, step by step, and compared after each
/// step settles. The trace leaves out the differences the plan makes on
/// purpose: a second submission of an id that is being verified, a parent
/// missing from the pool, and gossip draining.
#[tokio::test(flavor = "multi_thread")]
async fn both_pools_answer_a_replayed_trace_alike() {
    let samples = || -> Vec<VerifiedUnminedTx> {
        let (a, b) = v5_pair();
        Network::Mainnet
            .unmined_transactions_in_blocks(2..=10)
            .chain([a, b])
            .collect()
    };
    let all: Vec<UnminedTxId> = samples().iter().map(|tx| tx.transaction.id()).collect();
    // What the traces reached: admissions, refusals after verification,
    // first-stage refusals, and blocks that emptied part of the pool.
    let (mut admitted, mut refused, mut first_stage, mut mined) = (0, 0, 0, 0);
    for seed in 1..=8u64 {
        let mut trace = Trace(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let mut classic = pool(Config::default(), Peers::Silent, Mode::Classic).await;
        let mut core = pool(Config::default(), Peers::Silent, Mode::Core).await;
        for harness in [&mut classic, &mut core] {
            harness.activate().await;
            // Block 1 starts an upgrade, which resets today's pool.
            harness
                .commit(zakura_test::vectors::BLOCK_MAINNET_1_BYTES.as_slice())
                .await;
        }
        let txs = samples();
        let mut next_block = 2u32;
        for step in 0..30 {
            let commit = next_block <= 10 && trace.pick(5) == 0;
            let (tx, pass) = (txs[trace.pick(txs.len())].clone(), trace.pick(4) != 0);
            let mut answers = Vec::new();
            for harness in [&mut classic, &mut core] {
                let answer = if commit {
                    let bytes = zakura_test::vectors::MAINNET_BLOCKS
                        .get(&next_block)
                        .expect("the vectors hold the first ten blocks");
                    harness.commit(bytes).await;
                    Answered::Committed
                } else {
                    harness.replay_submit(&tx, pass).await
                };
                let (transactions, tip) = harness.full().await;
                let ids: HashSet<UnminedTxId> =
                    transactions.iter().map(|tx| tx.transaction.id()).collect();
                let rejected = harness.rejected(all.clone()).await;
                answers.push((answer, ids, rejected, tip));
            }
            if commit {
                next_block += 1;
            }
            match &answers[0].0 {
                Answered::Submitted(Ok(Ok(()))) => admitted += 1,
                Answered::Submitted(Ok(Err(_))) => refused += 1,
                Answered::Submitted(Err(_)) => first_stage += 1,
                Answered::Committed => mined += 1,
            }
            assert_eq!(
                answers[0], answers[1],
                "seed {seed}, step {step}: today's pool, then the core"
            );
        }
    }
    assert!(
        admitted > 0 && refused > 0 && first_stage > 0 && mined > 0,
        "the traces reach each kind of step: {admitted} admitted, {refused} refused, \
         {first_stage} refused at the first stage, {mined} blocks"
    );
}

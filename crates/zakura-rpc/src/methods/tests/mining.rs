//! Regressions for parent-dependent mining RPC work and failures.

use std::{
    future::Future,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    task::{Context, Poll},
};

use futures::{future::BoxFuture, FutureExt};
use zakura_chain::{
    block::Hash,
    block_info::BlockInfo,
    chain_sync_status::MockSyncStatus,
    chain_tip::mock::MockChainTip,
    parameters::testnet::{ConfiguredActivationHeights, RegtestParameters},
    serialization::{DateTime32, Duration32, ZcashDeserializeInto},
    transaction::VerifiedUnminedTx,
    transparent::OutPoint,
};
use zakura_network::address_book_peers::MockAddressBookPeers;
use zakura_node_services::{mempool::TransactionDependencies, BoxError};
use zakura_state::GetBlockTemplateChainInfo;
use zakura_test::mock_service::{MockService, PanicAssertion};
use zcash_address::{ToAddress, ZcashAddress};

use super::super::*;
use super::utils::fake_history_tree;
use crate::{
    server::{
        jsonrpc::{Id, MethodResponse, Params},
        rpc_service::RpcMethods,
    },
    tests::test_rpc::TestRpcImpl,
};

type Mock<Req, Resp> = MockService<Req, Resp, PanicAssertion, BoxError>;
type Verifier = Mock<zakura_consensus::Request, Hash>;

fn network() -> Network {
    Network::new_regtest(RegtestParameters {
        activation_heights: ConfiguredActivationHeights {
            nu7: Some(1),
            ..Default::default()
        },
        test_nsm_reissuance_height: Some(Height(3)),
        ..Default::default()
    })
}

fn rpc<M: MempoolService, R: ReadStateService>(
    network: Network,
    mempool: M,
    read: R,
    tip: MockChainTip,
) -> (TestRpcImpl, Verifier) {
    // Template construction can wait for the build slot and can exceed the mock
    // default of 300 ms on busy CI runners. Use the enclosing test deadline.
    let verifier: Verifier = MockService::build()
        .with_max_request_delay(Duration::from_secs(10))
        .for_unit_tests();
    let miner_address = ZcashAddress::from_transparent_p2pkh(network.network_type(), [0x7e; 20]);
    let mut sync_status = MockSyncStatus::default();
    sync_status.set_is_close_to_tip(true);
    let (_, rx) = watch::channel(None);
    let (rpc, queue) = TestRpcImpl::new_for_tests(
        network,
        config::mining::Config {
            miner_address: Some(miner_address),
            internal_miner: true,
            optimistic_block_inventory: true,
            ..Default::default()
        },
        false,
        "test",
        "mining regression",
        mempool,
        MockService::build().for_unit_tests(),
        read,
        verifier.clone(),
        sync_status,
        tip,
        MockAddressBookPeers::default(),
        rx,
        None,
    );
    queue.abort();
    (rpc, verifier)
}

/// A permanently stalled service distinguishes readiness waits from response waits.
#[derive(Clone)]
struct StalledRead {
    ready: bool,
}
impl Service<ReadRequest> for StalledRead {
    type Response = ReadResponse;
    type Error = BoxError;
    type Future = BoxFuture<'static, std::result::Result<ReadResponse, BoxError>>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<std::result::Result<(), BoxError>> {
        if self.ready {
            Poll::Ready(Ok(()))
        } else {
            Poll::Pending
        }
    }
    fn call(&mut self, _: ReadRequest) -> Self::Future {
        futures::future::pending().boxed()
    }
}

#[tokio::test(start_paused = true)]
async fn subsidy_timeout_covers_readiness_and_response() {
    for ready in [false, true] {
        let (tip, _) = MockChainTip::new();
        let (rpc, _) = rpc(
            network(),
            MockService::build().for_unit_tests(),
            StalledRead { ready },
            tip,
        );
        let request = rpc.get_block_subsidy(Some(3));
        tokio::pin!(request);
        assert!(futures::poll!(&mut request).is_pending());
        tokio::time::advance(Duration::from_secs(29)).await;
        assert!(futures::poll!(&mut request).is_pending());
        tokio::time::advance(Duration::from_secs(1)).await;
        let Poll::Ready(Err(error)) = futures::poll!(&mut request) else {
            panic!("the entire parent lookup must expire at its deadline");
        };
        assert_eq!(error.code(), -1);
        assert_eq!(
            error.message(),
            "timed out waiting for parent block information"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn subsidy_lookup_preserves_success_and_service_errors() {
    for fail in [false, true] {
        let read = tower::service_fn(move |request| async move {
            assert!(matches!(request, ReadRequest::BlockInfo(_)));
            tokio::time::sleep(Duration::from_secs(29)).await;
            if fail {
                Err::<ReadResponse, BoxError>("state read failed".into())
            } else {
                Ok(ReadResponse::BlockInfo(Some(BlockInfo::new(
                    Default::default(),
                    0,
                ))))
            }
        });
        let (tip, _) = MockChainTip::new();
        let (rpc, _) = rpc(network(), MockService::build().for_unit_tests(), read, tip);
        let result = rpc.get_block_subsidy(Some(3)).await;
        if fail {
            let error = result.unwrap_err();
            assert_eq!(error.code(), -1);
            assert_eq!(error.message(), "state read failed");
        } else {
            result.unwrap();
        }
    }
}

/// `getblocksubsidy` reports the ZIP 214 Revision 2 streams until ZIP 218 moves the third
/// halving, which is 4,656,000 on Testnet with NU7 at 4,386,000.
#[tokio::test]
async fn subsidy_reports_revision_2_streams_until_the_zip_218_third_halving() {
    let mut activation_heights: ConfiguredActivationHeights = Network::new_default_testnet()
        .parameters()
        .expect("Testnet has parameters")
        .activation_heights()
        .into();
    activation_heights.nu7 = Some(4_386_000);
    let network = zakura_chain::parameters::testnet::Parameters::build()
        .with_activation_heights(activation_heights)
        .expect("activation heights are valid")
        .to_network()
        .expect("configured network is valid");

    // A zero NSM value balance adds no reissuance to the block subsidy.
    let read = tower::service_fn(|request| async move {
        assert!(matches!(request, ReadRequest::BlockInfo(_)));
        Ok::<_, BoxError>(ReadResponse::BlockInfo(Some(BlockInfo::new(
            Default::default(),
            0,
        ))))
    });
    let (tip, _) = MockChainTip::new();
    let (rpc, _) = rpc(network, MockService::build().for_unit_tests(), read, tip);
    let zatoshis = |zec: Zec<zakura_chain::amount::NonNegative>| i64::from(zec);

    // 4,476,000 is the third halving before ZIP 218.
    for height in [4_476_000, 4_655_999] {
        let subsidy = rpc
            .get_block_subsidy(Some(height))
            .await
            .expect("the subsidy is available");
        assert_eq!(zatoshis(subsidy.total_block_subsidy()), 52_083_333);
        assert_eq!(zatoshis(subsidy.funding_streams_total()), 4_166_666);
        assert_eq!(zatoshis(subsidy.lockbox_total()), 6_249_999);
        assert_eq!(zatoshis(subsidy.miner()), 41_666_668);
    }

    let subsidy = rpc
        .get_block_subsidy(Some(4_656_000))
        .await
        .expect("the subsidy is available");
    assert_eq!(zatoshis(subsidy.total_block_subsidy()), 26_041_666);
    assert_eq!(zatoshis(subsidy.funding_streams_total()), 0);
    assert_eq!(zatoshis(subsidy.lockbox_total()), 0);
    assert_eq!(zatoshis(subsidy.miner()), 26_041_666);
}

#[tokio::test]
async fn subsidy_before_activation_does_not_read_parent() {
    let (tip, _) = MockChainTip::new();
    let (rpc, _) = rpc(
        network(),
        MockService::build().for_unit_tests(),
        StalledRead { ready: false },
        tip,
    );
    assert!(rpc
        .get_block_subsidy(Some(2))
        .now_or_never()
        .unwrap()
        .is_ok());
}

/// Every upgrade from NU6 onwards keeps the NU6-era funding stream metadata, while pre-NU6
/// upgrades keep the ZIP 214 metadata, and NU8 lists lockboxes in ZIP 248 `lockboxId` order.
#[tokio::test]
async fn subsidy_uses_post_nu6_metadata_and_orders_lockboxes_by_id() {
    let read_zero_pools = || {
        tower::service_fn(|request| async move {
            assert!(matches!(request, ReadRequest::BlockInfo(_)));
            Ok::<_, BoxError>(ReadResponse::BlockInfo(Some(BlockInfo::new(
                Default::default(),
                0,
            ))))
        })
    };

    // Pre-NU6 (NU5) keeps the pre-NU6 Major Grants label and ZIP 214 URL.
    let (tip, _) = MockChainTip::new();
    let (mainnet_rpc, _) = rpc(
        Network::Mainnet,
        MockService::build().for_unit_tests(),
        read_zero_pools(),
        tip,
    );
    let nu5_height = NetworkUpgrade::Nu5
        .activation_height(&Network::Mainnet)
        .expect("NU5 is activated on Mainnet");
    let nu5_subsidy = mainnet_rpc
        .get_block_subsidy(Some(nu5_height.0))
        .await
        .expect("NU5 subsidy should succeed");
    assert!(
        nu5_subsidy.funding_streams().iter().any(|stream| {
            stream.recipient() == "Major Grants"
                && stream.specification() == "https://zips.z.cash/zip-0214"
        }),
        "NU5 must keep pre-NU6 metadata: {:?}",
        nu5_subsidy.funding_streams()
    );

    // NU6, NU6.1, NU6.2, NU6.3, and NU7 all keep the NU6-era ZIP 1015 metadata.
    for upgrade in [
        NetworkUpgrade::Nu6,
        NetworkUpgrade::Nu6_1,
        NetworkUpgrade::Nu6_2,
        NetworkUpgrade::Nu6_3,
        NetworkUpgrade::Nu7,
    ] {
        let Some(height) = upgrade.activation_height(&Network::Mainnet) else {
            continue;
        };
        let subsidy = mainnet_rpc
            .get_block_subsidy(Some(height.0))
            .await
            .expect("post-NU6 subsidy should succeed");

        assert!(
            subsidy.funding_streams().iter().any(|stream| {
                stream.recipient() == "Zcash Community Grants NU6"
                    && stream.specification() == "https://zips.z.cash/zip-1015"
            }),
            "{upgrade:?} must keep post-NU6 ZCG metadata: {:?}",
            subsidy.funding_streams()
        );
        assert!(
            subsidy.lockbox_streams().iter().any(|stream| {
                stream.recipient() == "Lockbox NU6"
                    && stream.specification() == "https://zips.z.cash/zip-1015"
            }),
            "{upgrade:?} must keep post-NU6 lockbox metadata: {:?}",
            subsidy.lockbox_streams()
        );
    }

    // At NU8 with both lockboxes active, Deferred (ID 0, ZIP 1015) precedes FDLDF (ID 1, ZIP 1018).
    let mut activation_heights: ConfiguredActivationHeights = Network::new_default_testnet()
        .parameters()
        .expect("Testnet has parameters")
        .activation_heights()
        .into();
    activation_heights.nu7 = Some(4_386_000);
    activation_heights.nu8 = Some(4_400_000);
    let nu8_net = zakura_chain::parameters::testnet::Parameters::build()
        .with_activation_heights(activation_heights)
        .expect("activation heights are valid")
        .to_network()
        .expect("configured network is valid");
    let (tip, _) = MockChainTip::new();
    let (nu8_rpc, _) = rpc(
        nu8_net,
        MockService::build().for_unit_tests(),
        read_zero_pools(),
        tip,
    );
    let nu8_subsidy = nu8_rpc
        .get_block_subsidy(Some(4_400_000))
        .await
        .expect("NU8 subsidy should succeed");
    assert!(nu8_subsidy.funding_streams().is_empty());
    let lockbox_meta: Vec<(&str, &str)> = nu8_subsidy
        .lockbox_streams()
        .iter()
        .map(|s| (s.recipient().as_str(), s.specification().as_str()))
        .collect();
    assert_eq!(
        lockbox_meta,
        vec![
            ("Lockbox NU6", "https://zips.z.cash/zip-1015"),
            (
                "Future Dev and Legal Defense Fund Lockbox",
                "https://zips.z.cash/zip-1018",
            ),
        ]
    );
}

/// From NU8 on Mainnet every active stream pays a lockbox, so the reply has an empty
/// `fundingstreams` list, and a client parses it back with or without that field.
#[tokio::test]
async fn mainnet_nu8_subsidy_keeps_empty_funding_streams_and_round_trips() {
    let read = tower::service_fn(|request| async move {
        assert!(matches!(request, ReadRequest::BlockInfo(_)));
        Ok::<_, BoxError>(ReadResponse::BlockInfo(Some(BlockInfo::new(
            Default::default(),
            0,
        ))))
    });
    let (tip, _) = MockChainTip::new();
    let (rpc, _) = rpc(
        Network::Mainnet,
        MockService::build().for_unit_tests(),
        read,
        tip,
    );
    let nu8_height = NetworkUpgrade::Nu8
        .activation_height(&Network::Mainnet)
        .expect("NU8 activates on Mainnet");

    let subsidy = rpc
        .get_block_subsidy(Some(nu8_height.0))
        .await
        .expect("the NU8 subsidy is available");
    assert!(subsidy.funding_streams().is_empty());
    assert_eq!(subsidy.lockbox_streams().len(), 2);

    let mut json = serde_json::to_value(&subsidy).expect("the reply serializes");
    assert_eq!(json["fundingstreams"], serde_json::json!([]));
    assert_eq!(json["fundingstreamstotal"], serde_json::json!(0.0));
    assert_eq!(json["lockboxstreams"].as_array().map(Vec::len), Some(2));

    let parsed: GetBlockSubsidyResponse =
        serde_json::from_value(json.clone()).expect("a client parses the reply");
    assert_eq!(parsed, subsidy);

    // zcashd omits the field when it is empty.
    json.as_object_mut()
        .expect("the reply is an object")
        .remove("fundingstreams");
    let parsed: GetBlockSubsidyResponse =
        serde_json::from_value(json).expect("a client parses a zcashd-style reply");
    assert_eq!(parsed, subsidy);
}

fn chain_info(height: u32, hash: u8, balance: i64) -> GetBlockTemplateChainInfo {
    let mut pools = ValueBalance::default();
    pools.set_nsm_value_balance_amount(balance.try_into().unwrap());
    GetBlockTemplateChainInfo {
        value_pools: pools,
        expected_difficulty: CompactDifficulty::from(ExpandedDifficulty::from(U256::one())),
        tip_height: Height(height),
        tip_hash: Hash([hash; 32]),
        cur_time: 1654008617.into(),
        min_time: 1654008606.into(),
        max_time: 1654008728.into(),
        chain_history_root: fake_history_tree(&Network::Mainnet).hash(),
    }
}

fn mining_rpc(
    info: watch::Receiver<GetBlockTemplateChainInfo>,
) -> (
    TestRpcImpl,
    zakura_chain::chain_tip::mock::MockChainTipSender,
    Verifier,
) {
    mining_rpc_with_pool(info, vec![], Default::default())
}

/// Returns [`mining_rpc`]'s RPC with a mempool that holds `transactions`.
fn mining_rpc_with_pool(
    info: watch::Receiver<GetBlockTemplateChainInfo>,
    transactions: Vec<Arc<VerifiedUnminedTx>>,
    transaction_dependencies: TransactionDependencies,
) -> (
    TestRpcImpl,
    zakura_chain::chain_tip::mock::MockChainTipSender,
    Verifier,
) {
    let (tip, sender) = MockChainTip::new();
    sender.send_best_tip_height(info.borrow().tip_height);
    sender.send_best_tip_hash(info.borrow().tip_hash);
    let mempool_info = info.clone();
    let mempool = tower::service_fn(move |_| {
        let response = mempool::Response::FullTransactions {
            transactions: transactions.clone(),
            transaction_dependencies: transaction_dependencies.clone(),
            last_seen_tip_hash: mempool_info.borrow().tip_hash,
        };
        async move { Ok::<_, BoxError>(response) }
    });
    let read = tower::service_fn(move |request| {
        let info = info.borrow().clone();
        async move {
            Ok::<_, BoxError>(match request {
                ReadRequest::ChainInfo => ReadResponse::ChainInfo(info),
                // The fallback path confirms a failed proposal against committed
                // state, which can be ahead of both watches.
                ReadRequest::Tip => ReadResponse::Tip(Some((info.tip_height, info.tip_hash))),
                other => unreachable!("unexpected read request: {other:?}"),
            })
        }
    });
    let (rpc, verifier) = rpc(network(), mempool, read, tip);
    (rpc, sender, verifier)
}

/// Test only: how long the fake mempool in [`counting_mining_rpc`] takes to answer when
/// asked to be slow. It isn't a node setting. It must outlast the refresh deadline in
/// `long_poll_refresh_deadline_survives_slow_mempool_fetch`.
const TEST_SLOW_MEMPOOL_FETCH: Duration = Duration::from_secs(5);

/// Returns a mining RPC whose state reads come from `info`, with its tip sender, a count of
/// chain info reads, and a flag that makes the next mempool fetch last [`TEST_SLOW_MEMPOOL_FETCH`].
fn counting_mining_rpc(
    info: watch::Receiver<GetBlockTemplateChainInfo>,
) -> (
    TestRpcImpl,
    zakura_chain::chain_tip::mock::MockChainTipSender,
    Arc<AtomicUsize>,
    Arc<AtomicBool>,
) {
    let (tip, sender) = MockChainTip::new();
    sender.send_best_tip_height(info.borrow().tip_height);
    sender.send_best_tip_hash(info.borrow().tip_hash);
    let read_count = Arc::new(AtomicUsize::new(0));
    let reads = read_count.clone();
    let read_info = info.clone();
    let read = tower::service_fn(move |request| {
        let info = read_info.borrow().clone();
        if matches!(request, ReadRequest::ChainInfo) {
            reads.fetch_add(1, Ordering::SeqCst);
        }
        async move {
            Ok::<_, BoxError>(match request {
                ReadRequest::ChainInfo => ReadResponse::ChainInfo(info),
                ReadRequest::Tip => ReadResponse::Tip(Some((info.tip_height, info.tip_hash))),
                other => unreachable!("unexpected read request: {other:?}"),
            })
        }
    });
    let slow_mempool = Arc::new(AtomicBool::new(false));
    let slow = slow_mempool.clone();
    let mempool = tower::service_fn(move |_| {
        let hash = info.borrow().tip_hash;
        let slow = slow.swap(false, Ordering::SeqCst);
        async move {
            if slow {
                tokio::time::sleep(TEST_SLOW_MEMPOOL_FETCH).await;
            }
            Ok::<_, BoxError>(mempool::Response::FullTransactions {
                transactions: vec![],
                transaction_dependencies: Default::default(),
                last_seen_tip_hash: hash,
            })
        }
    });
    let (rpc, _) = rpc(network(), mempool, read, tip);
    (rpc, sender, read_count, slow_mempool)
}

async fn bounded<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .expect("test work must complete")
}

/// A single blocking thread lets these tests hold construction at its scheduling
/// boundary without adding instrumentation to the RPC implementation.
fn mining_runtime(test: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(test);
}

struct BlockingPoolGate {
    release: Option<std::sync::mpsc::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl BlockingPoolGate {
    async fn new() -> Self {
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        let task = tokio::task::spawn_blocking(move || {
            entered.send(()).unwrap();
            // An OS deadline also bounds runtime shutdown if a test fails.
            released.recv_timeout(Duration::from_secs(10)).unwrap();
        });
        let gate = Self {
            release: Some(release),
            task: Some(task),
        };
        bounded(started).await.unwrap();
        gate
    }

    async fn release(mut self) {
        self.release.take().unwrap().send(()).unwrap();
        bounded(self.task.take().unwrap()).await.unwrap();
    }
}

impl Drop for BlockingPoolGate {
    fn drop(&mut self) {
        if let Some(release) = self.release.take() {
            let _ = release.send(());
        }
    }
}

/// Holds the one template build slot, so these tests can stop construction where it is
/// admitted without adding instrumentation to the RPC implementation.
struct TemplateBuildGate {
    release: Option<std::sync::mpsc::Sender<()>>,
    build: Option<JoinHandle<Result<()>>>,
}

impl TemplateBuildGate {
    async fn new(rpc: &TestRpcImpl) -> Self {
        let handler = rpc.gbt.clone();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        let build = tokio::spawn(async move {
            handler
                .run_template_build(TemplateBuildWork::Proof, move || {
                    entered.send(()).unwrap();
                    // An OS deadline also bounds runtime shutdown if a test fails.
                    released.recv_timeout(Duration::from_secs(10)).unwrap();
                })
                .await
        });
        let gate = Self {
            release: Some(release),
            build: Some(build),
        };
        bounded(started).await.unwrap();
        gate
    }

    async fn release(mut self) {
        self.release.take().unwrap().send(()).unwrap();
        bounded(self.build.take().unwrap()).await.unwrap().unwrap();
    }
}

impl Drop for TemplateBuildGate {
    fn drop(&mut self) {
        if let Some(release) = self.release.take() {
            let _ = release.send(());
        }
    }
}

/// A miner paid to a transparent address has no proof to create, so its template is built
/// where it was asked for, however busy the blocking threads are.
#[test]
fn proof_free_template_does_not_wait_for_a_blocking_thread() {
    mining_runtime(async {
        let (_, info) = watch::channel(chain_info(2, 1, 400_000_000));
        let (rpc, _, _) = mining_rpc(info);
        let gate = BlockingPoolGate::new().await;
        let response = bounded(encoded_template(&rpc)).await;
        assert!(!response.is_error(), "{}", response.as_str());
        gate.release().await;
    });
}

/// Calls `getblocktemplate` as the RPC server does, up to the encoded response.
async fn encoded_template(rpc: &TestRpcImpl) -> MethodResponse {
    rpc.call(
        "getblocktemplate",
        Params::new(None),
        Id::Number(1),
        usize::MAX,
    )
    .expect("the RPC has the method")
    .await
}

/// Work that grows with the block or the pool leaves the async worker: encoding a template that
/// has transactions, and indexing a pool that has dependencies.
#[test]
fn bulk_template_work_waits_for_a_blocking_thread() {
    use zakura_chain::transaction::arbitrary::fake_v6_with_orchard_and_ironwood_actions;

    async fn waits<T>(request: impl Future<Output = T>, gate: BlockingPoolGate) -> T {
        tokio::pin!(request);
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut request)
                .await
                .is_err(),
            "bulk work must not run on the async worker"
        );
        gate.release().await;
        bounded(request).await
    }

    let tx = VerifiedUnminedTx::new(
        fake_v6_with_orchard_and_ironwood_actions(NetworkUpgrade::Nu7, 0, 1).into(),
        100_000i64.try_into().unwrap(),
        0,
        0,
        Arc::default(),
    )
    .map(Arc::new)
    .unwrap();
    let mut dependencies = TransactionDependencies::default();
    dependencies.add(
        tx.transaction.id().mined_id(),
        vec![OutPoint {
            hash: transaction::Hash([1; 32]),
            index: 0,
        }],
    );

    mining_runtime(async {
        let (_, info) = watch::channel(chain_info(2, 1, 400_000_000));
        let (rpc, _, _) = mining_rpc_with_pool(info.clone(), vec![tx.clone()], Default::default());
        let gate = BlockingPoolGate::new().await;
        // The template itself is built in place, so only its encoding waits.
        let template = bounded(rpc.get_block_template(None)).await.unwrap();
        assert!(template.has_transactions());
        let response = waits(encoded_template(&rpc), gate).await;
        assert!(!response.is_error(), "{}", response.as_str());

        let (rpc, _, _) = mining_rpc_with_pool(info, vec![tx], dependencies);
        let gate = BlockingPoolGate::new().await;
        waits(rpc.get_block_template(None), gate).await.unwrap();
    });
}

/// Templates are still built one at a time when they are built in place.
#[test]
fn proof_free_template_waits_for_the_build_slot() {
    mining_runtime(async {
        let (_, info) = watch::channel(chain_info(2, 1, 400_000_000));
        let (rpc, _, _) = mining_rpc(info);
        let gate = TemplateBuildGate::new(&rpc).await;
        let request = rpc.get_block_template(None);
        tokio::pin!(request);
        assert!(
            futures::poll!(&mut request).is_pending(),
            "construction must wait for the build in progress"
        );
        gate.release().await;
        bounded(request).await.unwrap();
    });
}

#[test]
fn only_a_shielded_miner_reward_needs_a_proof_build() {
    use config::mining::{default_miner_address, MinerAddressType};
    use types::get_block_template::MinerParams;

    let net = network();
    let miner = |address_type| {
        MinerParams::new(
            &net,
            config::mining::Config {
                miner_address: Some(
                    default_miner_address(net.kind(), &address_type)
                        .parse()
                        .unwrap(),
                ),
                ..Default::default()
            },
        )
        .unwrap()
    };
    let transparent = miner(MinerAddressType::Transparent);
    let unified = miner(MinerAddressType::Unified);

    assert_eq!(
        TemplateBuildWork::for_coinbase(&net, Height(2), &transparent),
        TemplateBuildWork::ProofFree
    );
    assert_eq!(
        TemplateBuildWork::for_coinbase(&net, Height(2), &unified),
        TemplateBuildWork::Proof
    );
    // Before shielded rewards are payable, a unified address is paid at its transparent
    // receiver.
    assert_eq!(
        TemplateBuildWork::for_coinbase(&net, Height(0), &unified),
        TemplateBuildWork::ProofFree
    );
}

#[test]
fn precomputed_template_does_not_wait_for_proof_capacity() {
    mining_runtime(async {
        let chain = chain_info(1, 1, 0);
        let (_, info) = watch::channel(chain.clone());
        let (rpc, _, _) = mining_rpc(info);
        let params = rpc.gbt.miner_params().unwrap();
        let coinbase = TransactionTemplate::new_coinbase(
            &network(),
            Height(2),
            params,
            Amount::zero(),
            None,
            None,
        )
        .unwrap();
        let expected_coinbase = coinbase.data.clone();
        let gate = BlockingPoolGate::new().await;
        let handler = rpc.gbt.clone();
        let mut proof = Box::pin(handler.run_template_build(TemplateBuildWork::Proof, || ()));
        assert!(futures::poll!(&mut proof).is_pending());

        let mut template = Box::pin(rpc.build_mining_template(
            Some(types::get_block_template::PrecomputedCoinbase {
                coinbase,
                bpv1_commitment: None,
            }),
            params,
            &chain,
            template_id(&chain),
            vec![],
            Some(false),
            None,
        ));
        let Poll::Ready(Ok((template, _))) = futures::poll!(&mut template) else {
            panic!("a precomputed coinbase must not wait behind proof construction");
        };
        assert_eq!(template.coinbase_txn.data, expected_coinbase);
        assert_eq!(template.previous_block_hash, chain.tip_hash);
        gate.release().await;
        bounded(proof).await.unwrap();
    });
}

/// The payload [`RecordingBpv1Proposer`] commits every template to.
const BPV1_PAYLOAD: [u8; zakura_node_services::bpv1_proposer::BPV1_COMMITMENT_NULL_DATA_LEN] =
    [0x42; zakura_node_services::bpv1_proposer::BPV1_COMMITMENT_NULL_DATA_LEN];

/// One `prepare_template_commitment` call: the light-client root, the height, the number of
/// transactions after the coinbase and the length of their serialization.
type PreparedTemplate = ([u8; 32], Height, usize, usize);

/// A BPv1 proposer that accepts every template, commits it to [`BPV1_PAYLOAD`] and records
/// each preparation.
#[derive(Debug, Default)]
struct RecordingBpv1Proposer {
    expected_lengths: Vec<u32>,
    prepared: std::sync::Mutex<Vec<PreparedTemplate>>,
}

impl RecordingBpv1Proposer {
    fn prepared(&self) -> Vec<PreparedTemplate> {
        self.prepared.lock().unwrap().clone()
    }
}

impl zakura_node_services::bpv1_proposer::Bpv1ProposerHook for RecordingBpv1Proposer {
    fn prepare_template_with_lengths(
        &self,
        root: [u8; 32],
        height: Height,
        ids: &[zakura_chain::transaction::UnminedTxId],
        lengths: &[u32],
        body: &[u8],
    ) -> Option<[u8; zakura_node_services::bpv1_proposer::BPV1_COMMITMENT_NULL_DATA_LEN]> {
        assert_eq!(lengths, self.expected_lengths);
        assert_eq!(lengths.len(), ids.len());
        assert_eq!(lengths.iter().sum::<u32>() as usize, body.len());
        self.prepare_template_commitment(root, height, ids, body)
    }

    fn prepare_template_commitment(
        &self,
        light_client_root: [u8; 32],
        height: Height,
        after_coinbase: &[zakura_chain::transaction::UnminedTxId],
        body_after_coinbase: &[u8],
    ) -> Option<[u8; zakura_node_services::bpv1_proposer::BPV1_COMMITMENT_NULL_DATA_LEN]> {
        self.prepared.lock().unwrap().push((
            light_client_root,
            height,
            after_coinbase.len(),
            body_after_coinbase.len(),
        ));
        Some(BPV1_PAYLOAD)
    }

    fn empty_template_commitment(
        &self,
        _height: Height,
    ) -> Option<[u8; zakura_node_services::bpv1_proposer::BPV1_COMMITMENT_NULL_DATA_LEN]> {
        Some(BPV1_PAYLOAD)
    }

    fn publish_solved_block(
        &self,
        _block: Arc<zakura_chain::block::Block>,
        _height: Height,
    ) -> bool {
        false
    }

    fn retire_failed_block(&self, _hash: zakura_chain::block::Hash) {}
}

/// Whether `template`'s coinbase carries [`BPV1_PAYLOAD`].
fn commits_bpv1_payload(template: &BlockTemplateResponse) -> bool {
    template
        .coinbase_txn
        .data
        .as_ref()
        .windows(BPV1_PAYLOAD.len())
        .any(|window| window == BPV1_PAYLOAD)
}

/// With BPv1 active, an empty template keeps a precomputed coinbase that carries its
/// commitment, so it does not wait for proof capacity. It registers the body under the new
/// parent's light-client root.
#[test]
fn precomputed_bpv1_template_does_not_wait_for_proof_capacity() {
    mining_runtime(async {
        let chain = chain_info(1, 1, 0);
        let (_, info) = watch::channel(chain.clone());
        let (rpc, _, _) = mining_rpc(info);
        let proposer = Arc::new(RecordingBpv1Proposer::default());
        let params = rpc.gbt.miner_params().unwrap();
        let coinbase = TransactionTemplate::new_coinbase(
            &network(),
            Height(2),
            params,
            Amount::zero(),
            None,
            Some(&BPV1_PAYLOAD),
        )
        .unwrap();
        let expected_coinbase = coinbase.data.clone();
        let gate = BlockingPoolGate::new().await;
        let handler = rpc.gbt.clone();
        let mut proof = Box::pin(handler.run_template_build(TemplateBuildWork::Proof, || ()));
        assert!(futures::poll!(&mut proof).is_pending());

        let mut template = Box::pin(rpc.build_mining_template(
            Some(types::get_block_template::PrecomputedCoinbase {
                coinbase,
                bpv1_commitment: Some(BPV1_PAYLOAD),
            }),
            params,
            &chain,
            template_id(&chain),
            vec![],
            Some(false),
            Some(proposer.clone()),
        ));
        let Poll::Ready(Ok((template, _))) = futures::poll!(&mut template) else {
            panic!("a precomputed BPv1 coinbase must not wait behind proof construction");
        };
        assert_eq!(template.coinbase_txn.data, expected_coinbase);
        assert_eq!(template.previous_block_hash, chain.tip_hash);
        let root: [u8; 32] = chain.chain_history_root.unwrap().into();
        assert_eq!(proposer.prepared(), vec![(root, Height(2), 0, 0)]);
        gate.release().await;
        bounded(proof).await.unwrap();
    });
}

/// With BPv1 active, a precomputed coinbase without the commitment is rebuilt with it.
#[test]
fn precomputed_coinbase_without_the_bpv1_commitment_is_rebuilt() {
    mining_runtime(async {
        let chain = chain_info(1, 1, 0);
        let (_, info) = watch::channel(chain.clone());
        let (rpc, _, _) = mining_rpc(info);
        let proposer = Arc::new(RecordingBpv1Proposer::default());
        let params = rpc.gbt.miner_params().unwrap();
        let coinbase = TransactionTemplate::new_coinbase(
            &network(),
            Height(2),
            params,
            Amount::zero(),
            None,
            None,
        )
        .unwrap();

        let (template, _) = bounded(rpc.build_mining_template(
            Some(types::get_block_template::PrecomputedCoinbase {
                coinbase,
                bpv1_commitment: None,
            }),
            params,
            &chain,
            template_id(&chain),
            vec![],
            Some(false),
            Some(proposer),
        ))
        .await
        .unwrap();
        assert!(commits_bpv1_payload(&template));
    });
}

/// A long poll with BPv1 active precomputes the next empty block's coinbase with its
/// commitment, and returns it on the new tip without waiting for the build slot.
#[test]
fn long_poll_keeps_the_precomputed_bpv1_coinbase_on_a_new_parent() {
    mining_runtime(async {
        let old = chain_info(0, 1, 0);
        let (info_tx, info) = watch::channel(old.clone());
        let (rpc, tip, _) = mining_rpc(info);
        let proposer = Arc::new(RecordingBpv1Proposer::default());
        let rpc = rpc.with_bpv1_proposer(proposer.clone());
        let initial = bounded(rpc.get_block_template(None))
            .await
            .unwrap()
            .try_into_template()
            .unwrap();
        assert!(commits_bpv1_payload(&initial));
        let request = rpc.get_block_template(Some(GetBlockTemplateParameters {
            long_poll_id: Some(initial.long_poll_id),
            ..Default::default()
        }));
        tokio::pin!(request);
        assert!(futures::poll!(&mut request).is_pending());

        let gate = TemplateBuildGate::new(&rpc).await;
        let mut next = chain_info(1, 2, 0);
        next.chain_history_root = Some([0x5a; 32].into());
        info_tx.send_replace(next.clone());
        tip.send_best_tip_height(next.tip_height);
        tip.send_best_tip_hash(next.tip_hash);
        let Poll::Ready(response) = futures::poll!(&mut request) else {
            panic!("a precomputed BPv1 coinbase must not wait for the build slot");
        };
        gate.release().await;

        let template = response.unwrap().try_into_template().unwrap();
        assert_eq!(template.previous_block_hash, next.tip_hash);
        assert_eq!(template.height, 2);
        assert!(commits_bpv1_payload(&template));
        // The precompute registers nothing, so the initial template's registration
        // under the old parent's root comes right before the new-tip template's
        // registration under the new parent's root (F-880).
        let old_root: [u8; 32] = old.chain_history_root.unwrap().into();
        assert_eq!(
            proposer.prepared(),
            [(old_root, Height(1), 0, 0), ([0x5a; 32], Height(2), 0, 0)]
        );
    });
}

/// Every path that builds a template waits for the one build slot, and a caller that stops
/// waiting leaves the slot free for the next build.
#[test]
fn template_build_paths_wait_for_the_build_slot() {
    mining_runtime(async {
        for path in ["normal", "precompute", "tip change", "recovery"] {
            let old_height = if path == "precompute" { 0 } else { 2 };
            let chain = chain_info(old_height, 1, 0);
            let (info_tx, info) = watch::channel(chain.clone());
            let (rpc, tip, _) = mining_rpc(info);
            let initial = bounded(rpc.get_block_template(None))
                .await
                .unwrap()
                .try_into_template()
                .unwrap();
            let gate = TemplateBuildGate::new(&rpc).await;

            let mut request = match path {
                "normal" => rpc.get_block_template(None).boxed(),
                "recovery" => {
                    rpc.gbt.template_rejections.send_modify(|state| {
                        state.reject(chain.tip_hash, "rejected-work");
                    });
                    rpc.finish_mining_template(initial, &chain, rpc.gbt.miner_params().unwrap())
                        .map(|result| {
                            result.map(|template| {
                                template.expect(
                                    "recovery parent is unchanged, so finish returns a template",
                                )
                            })
                        })
                        .boxed()
                }
                _ => rpc
                    .get_block_template(Some(GetBlockTemplateParameters {
                        long_poll_id: Some(initial.long_poll_id),
                        ..Default::default()
                    }))
                    .boxed(),
            };
            assert!(futures::poll!(&mut request).is_pending(), "{path}");
            if path == "tip change" {
                let next = chain_info(3, 2, 400_000_000);
                info_tx.send_replace(next.clone());
                tip.send_best_tip_height(next.tip_height);
                tip.send_best_tip_hash(next.tip_hash);
                assert!(futures::poll!(&mut request).is_pending());
            }
            // The build is waiting for the slot. Its caller disconnects.
            drop(request);
            gate.release().await;
            bounded(rpc.gbt.run_template_build(TemplateBuildWork::Proof, || ()))
                .await
                .unwrap();
        }
    });
}

#[test]
fn running_template_build_retains_capacity_when_cancelled() {
    mining_runtime(async {
        let (_, info) = watch::channel(chain_info(2, 1, 0));
        let (rpc, _, _) = mining_rpc(info);
        let handler = rpc.gbt.clone();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        let build = tokio::spawn(async move {
            handler
                .run_template_build(TemplateBuildWork::Proof, move || {
                    entered.send(()).unwrap();
                    released.recv_timeout(Duration::from_secs(10)).unwrap();
                })
                .await
        });
        bounded(started).await.unwrap();
        build.abort();
        assert!(bounded(build).await.unwrap_err().is_cancelled());

        // A cancelled waiter must be removed before any blocking job is spawned for it.
        let (ran, cancelled) = tokio::sync::oneshot::channel();
        let mut waiter = Box::pin(
            rpc.gbt
                .run_template_build(TemplateBuildWork::Proof, move || ran.send(())),
        );
        assert!(futures::poll!(&mut waiter).is_pending());
        drop(waiter);
        assert!(bounded(cancelled).await.is_err());

        tokio::time::pause();
        let mut contender = Box::pin(rpc.gbt.run_template_build(TemplateBuildWork::Proof, || ()));
        assert!(futures::poll!(&mut contender).is_pending());
        tokio::time::advance(Duration::from_secs(29)).await;
        assert!(futures::poll!(&mut contender).is_pending());
        tokio::time::advance(Duration::from_secs(2)).await;
        let Poll::Ready(Err(error)) = futures::poll!(&mut contender) else {
            panic!("a running build must retain capacity after its caller disconnects");
        };
        assert_eq!(error.code(), -1);
        assert!(error.message().contains("construction capacity"));
        release.send(()).unwrap();
        bounded(rpc.gbt.run_template_build(TemplateBuildWork::Proof, || ()))
            .await
            .unwrap();
    });
}

fn template_id(info: &GetBlockTemplateChainInfo) -> types::long_poll::LongPollId {
    types::long_poll::LongPollInput::new(info.tip_height, info.tip_hash, info.max_time, vec![])
        .generate_id()
}

#[tokio::test]
async fn template_worker_panic_is_an_rpc_error() {
    let (_, info) = watch::channel(chain_info(2, 1, 0));
    let (rpc, _, _) = mining_rpc(info);
    // The synchronous constructor requires a parent below Height::MAX. Exercise
    // its actual invariant panic rather than injecting a panic into production.
    let invalid_parent = chain_info(Height::MAX.0, 1, 0);
    let error = bounded(rpc.build_mining_template(
        None,
        rpc.gbt.miner_params().unwrap(),
        &invalid_parent,
        template_id(&invalid_parent),
        vec![],
        None,
        None,
    ))
    .await
    .unwrap_err();
    assert_eq!(error.code(), -1);
    assert!(error
        .message()
        .contains("chain tip must be below Height::MAX"));
    // A worker panic must also release construction capacity.
    bounded(rpc.get_block_template(None)).await.unwrap();
}

/// A template superseded during construction is rebuilt on the new tip, not returned
/// and not reported as an error. The tip change here is an equal-height reorg: same
/// height, different hash.
#[test]
fn tip_change_during_construction_rebuilds_on_new_parent() {
    mining_runtime(async {
        let (info_tx, info) = watch::channel(chain_info(2, 1, 0));
        let (rpc, tip, _) = mining_rpc(info);
        let gate = TemplateBuildGate::new(&rpc).await;
        let request = rpc.get_block_template(None);
        tokio::pin!(request);
        assert!(futures::poll!(&mut request).is_pending());

        let next = chain_info(2, 2, 0);
        info_tx.send_replace(next.clone());
        tip.send_best_tip_hash(next.tip_hash);
        gate.release().await;

        let template = bounded(request).await.unwrap().try_into_template().unwrap();
        assert_eq!(template.previous_block_hash, next.tip_hash);
        assert_eq!(template.height, 3);
        assert_eq!(
            rpc.gbt.template_rejections.borrow().parent,
            Some(next.tip_hash)
        );
    });
}

/// Pathological churn is bounded: after the configured number of rebuilds, the
/// RPC preserves the previous transient error instead of rebuilding forever.
#[tokio::test]
async fn template_rebuild_limit_returns_parent_changed_error() {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    let initial = chain_info(2, 1, 0);
    let (info_tx, info) = watch::channel(initial.clone());
    let (tip, tip_sender) = MockChainTip::new();
    tip_sender.send_best_tip_height(initial.tip_height);
    tip_sender.send_best_tip_hash(initial.tip_hash);
    let tip_sender = Arc::new(tip_sender);
    let attempts = Arc::new(AtomicUsize::new(0));

    let mempool_info = info.clone();
    let mempool_info_tx = info_tx.clone();
    let mempool_tip_sender = tip_sender.clone();
    let mempool_attempts = attempts.clone();
    let mempool = tower::service_fn(move |_| {
        let current_tip = mempool_info.borrow().tip_hash;
        let attempt = mempool_attempts.fetch_add(1, Ordering::SeqCst);
        let next_hash =
            u8::try_from(attempt + 2).expect("test rebuild count fits in a block hash byte");
        let next = chain_info(2, next_hash, 0);
        mempool_info_tx.send_replace(next.clone());
        mempool_tip_sender.send_best_tip_hash(next.tip_hash);
        async move {
            Ok::<_, BoxError>(mempool::Response::FullTransactions {
                transactions: vec![],
                transaction_dependencies: Default::default(),
                last_seen_tip_hash: current_tip,
            })
        }
    });
    let read_info = info.clone();
    let read = tower::service_fn(move |request| {
        assert!(matches!(request, ReadRequest::ChainInfo));
        let info = read_info.borrow().clone();
        async move { Ok::<_, BoxError>(ReadResponse::ChainInfo(info)) }
    });
    let (rpc, _) = rpc(network(), mempool, read, tip);

    let error = bounded(rpc.get_block_template(None)).await.unwrap_err();
    assert_eq!(error.code(), 0);
    assert_eq!(error.message(), "template parent changed; retry");
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        MAX_TEMPLATE_REBUILDS + 1,
        "the initial build plus every permitted rebuild must be attempted"
    );
}

/// Two callers race across a tip change. The slow caller fetched chain info for the old
/// parent; the fast caller selects the new parent while the slow one is still building.
/// Both must return work on the new parent, and the slow caller must not clobber the
/// parent the fast caller selected.
#[test]
fn concurrent_caller_selecting_new_parent_makes_slow_caller_rebuild() {
    mining_runtime(async {
        let (info_tx, info) = watch::channel(chain_info(2, 1, 0));
        let (rpc, tip, mut verifier) = mining_rpc(info);
        let gate = TemplateBuildGate::new(&rpc).await;

        let slow = rpc.get_block_template(None);
        tokio::pin!(slow);
        assert!(futures::poll!(&mut slow).is_pending());

        let next = chain_info(2, 2, 0);
        info_tx.send_replace(next.clone());
        tip.send_best_tip_hash(next.tip_hash);

        let fast = rpc.get_block_template(None);
        tokio::pin!(fast);
        assert!(futures::poll!(&mut fast).is_pending());
        assert_eq!(
            rpc.gbt.template_rejections.borrow().parent,
            Some(next.tip_hash),
            "the fast caller selects the new parent before building"
        );
        rpc.gbt.template_rejections.send_modify(|state| {
            assert!(state.reject(next.tip_hash, "rejected-work"));
        });

        gate.release().await;
        let (slow, fast, ()) = bounded(async {
            tokio::join!(slow, fast, async {
                for _ in 0..2 {
                    verifier
                        .expect_request_that(|req| {
                            matches!(req, zakura_consensus::Request::Prepare { .. })
                        })
                        .await
                        .respond(Hash([9; 32]));
                }
            })
        })
        .await;
        for response in [slow, fast] {
            let template = response.unwrap().try_into_template().unwrap();
            assert_eq!(template.previous_block_hash, next.tip_hash);
        }
        assert_eq!(
            rpc.gbt.template_rejections.borrow().parent,
            Some(next.tip_hash),
            "the slow caller's rebuild must not reset the parent"
        );
        assert!(
            rpc.gbt
                .template_rejections
                .borrow()
                .contains("rejected-work"),
            "the slow caller must not clear the new parent's rejection records"
        );
    });
}

/// A caller whose chain info is already behind the tip watch cannot select its stale
/// parent, even if the parent was selected earlier by someone else.
#[tokio::test]
async fn stale_parent_selection_is_refused() {
    let (_, info) = watch::channel(chain_info(2, 1, 0));
    let (rpc, tip, _) = mining_rpc(info);
    assert!(rpc
        .track_template_parent(Hash([1; 32]), &mut rpc.gbt.template_rejections.subscribe())
        .is_some());
    tip.send_best_tip_hash(Hash([2; 32]));
    assert!(!rpc
        .track_template_parent(Hash([1; 32]), &mut rpc.gbt.template_rejections.subscribe())
        .is_some());
    assert_eq!(
        rpc.gbt.template_rejections.borrow().parent,
        Some(Hash([1; 32])),
        "a refused selection leaves the state untouched"
    );
    assert!(rpc
        .track_template_parent(Hash([2; 32]), &mut rpc.gbt.template_rejections.subscribe())
        .is_some());
}

#[tokio::test]
async fn preactivation_template_accepts_negative_balance() {
    let (_, info) = watch::channel(chain_info(1, 1, -1));
    let (rpc, _, _) = mining_rpc(info);
    bounded(rpc.get_block_template(None)).await.unwrap();
}

fn assert_reward(template: &BlockTemplateResponse, balance: i64) {
    use zakura_chain::parameters::subsidy::halving_block_subsidy;
    let base = halving_block_subsidy(Height(template.height), &network()).unwrap();
    // Independent Regtest NU7 payout oracle, including rounding up.
    let bonus = (i128::from(balance) * 8_022_777 + 9_999_999_999) / 10_000_000_000;
    let expected = i64::from(base)
        + if template.height >= 3 {
            i64::try_from(bonus).unwrap()
        } else {
            0
        };
    let coinbase: Transaction = template
        .coinbase_txn
        .data
        .as_ref()
        .zcash_deserialize_into()
        .unwrap();
    let paid: i64 = coinbase
        .outputs()
        .iter()
        .map(|output| i64::from(output.value()))
        .sum();
    assert_eq!(paid, expected);
}

#[test]
fn long_poll_builds_on_new_parent_without_blocking_runtime() {
    mining_runtime(async {
        for (old_height, new_height) in [(0, 1), (0, 2), (2, 3), (1, 2), (2, 5), (4, 2)] {
            let (info_tx, info) = watch::channel(chain_info(old_height, 1, 0));
            let (rpc, tip, _) = mining_rpc(info);
            let initial = bounded(rpc.get_block_template(None))
                .await
                .unwrap()
                .try_into_template()
                .unwrap();
            let request = rpc.get_block_template(Some(GetBlockTemplateParameters {
                long_poll_id: Some(initial.long_poll_id),
                ..Default::default()
            }));
            tokio::pin!(request);
            assert!(
                futures::poll!(&mut request).is_pending(),
                "matching long poll must wait"
            );
            let gate = TemplateBuildGate::new(&rpc).await;
            let next = chain_info(new_height, 2, 400_000_000);
            info_tx.send_replace(next.clone());
            tip.send_best_tip_height(next.tip_height);
            tip.send_best_tip_hash(next.tip_hash);
            let response = match futures::poll!(&mut request) {
                Poll::Ready(response) if (old_height, new_height) == (0, 1) => Some(response),
                Poll::Pending if (old_height, new_height) != (0, 1) => None,
                _ => panic!("only a matching precomputed coinbase can bypass the blocking pool"),
            };
            gate.release().await;
            let response = match response {
                Some(response) => response,
                None => bounded(request).await,
            };
            let template = response.unwrap().try_into_template().unwrap();
            assert_eq!(template.previous_block_hash, next.tip_hash);
            assert_eq!(template.height, new_height + 1);
            assert_reward(&template, 400_000_000);
        }
    });
}

/// Testnet long polling fetches fresh state when minimum difficulty becomes valid, before the
/// next mempool poll, and an already expired time range doesn't cause a refresh loop.
#[test]
fn long_poll_refreshes_testnet_difficulty_after_time_limit() {
    mining_runtime(async {
        let (info_tx, info) = watch::channel(chain_info(300_000, 1, 0));
        let (rpc, _tip, read_count, _) = counting_mining_rpc(info);
        bounded(rpc.get_block_template(None)).await.unwrap();
        let gate = TemplateBuildGate::new(&rpc).await;
        tokio::time::pause();

        // A timestamp clamped at a past consensus ceiling must not cause a
        // one-second refresh loop after that ceiling has expired.
        let mut expired = chain_info(300_000, 1, 0);
        expired.cur_time = expired.max_time;
        expired.expected_difficulty = network().target_difficulty_limit().to_compact();
        info_tx.send_replace(expired.clone());
        {
            let request = rpc.get_block_template(Some(GetBlockTemplateParameters {
                long_poll_id: Some(template_id(&expired)),
                ..Default::default()
            }));
            tokio::pin!(request);
            assert!(futures::poll!(&mut request).is_pending());
            let reads = read_count.load(Ordering::SeqCst);
            tokio::time::advance(Duration::from_millis(1500)).await;
            assert!(futures::poll!(&mut request).is_pending());
            assert_eq!(read_count.load(Ordering::SeqCst), reads);
        }

        // Minimum difficulty becomes valid within one second, before the next mempool poll,
        // so a fresh state read proves the time-limit timer woke this request.
        let clock = DateTime32::now();
        let mut standard = chain_info(300_000, 1, 0);
        standard.cur_time = clock;
        standard.max_time = clock;
        let gap: Duration32 = NetworkUpgrade::minimum_difficulty_spacing_for_height(
            &network(),
            standard.tip_height.next().unwrap(),
        )
        .unwrap()
        .try_into()
        .unwrap();
        let spacing: Duration32 = NetworkUpgrade::target_spacing_for_height(
            &network(),
            standard.tip_height.next().unwrap(),
        )
        .try_into()
        .unwrap();
        let parent_time = standard.max_time.checked_sub(gap).unwrap();
        let median_time = parent_time
            .checked_sub(Duration32::from_seconds(5 * spacing.seconds()))
            .unwrap();
        standard.min_time = median_time
            .checked_add(Duration32::from_seconds(1))
            .unwrap();
        standard.expected_difficulty = (network().target_difficulty_limit() / 4_u32).to_compact();
        let old_id = template_id(&standard);
        info_tx.send_replace(standard.clone());
        let request = rpc.get_block_template(Some(GetBlockTemplateParameters {
            long_poll_id: Some(old_id),
            ..Default::default()
        }));
        tokio::pin!(request);
        assert!(futures::poll!(&mut request).is_pending());
        let reads_before_expiry = read_count.load(Ordering::SeqCst);

        let mut minimum = standard.clone();
        minimum.cur_time = standard
            .max_time
            .checked_add(Duration32::from_seconds(1))
            .unwrap();
        minimum.min_time = minimum.cur_time;
        minimum.max_time = median_time
            .checked_add(Duration32::from_minutes(90))
            .unwrap();
        minimum.expected_difficulty = network().target_difficulty_limit().to_compact();
        info_tx.send_replace(minimum.clone());
        tokio::time::advance(Duration::from_secs(1) + Duration::from_millis(1)).await;
        assert!(futures::poll!(&mut request).is_pending());
        assert!(
            read_count.load(Ordering::SeqCst) > reads_before_expiry,
            "the time-limit timer must fetch fresh state before the mempool timer"
        );
        tokio::time::resume();
        gate.release().await;
        let template = bounded(request).await.unwrap().try_into_template().unwrap();
        assert_eq!(template.previous_block_hash, standard.tip_hash);
        assert_eq!(template.cur_time, minimum.cur_time);
        assert!(template.cur_time > standard.max_time);
        assert_ne!(template.bits, standard.expected_difficulty);
        assert_eq!(template.bits, minimum.expected_difficulty);
        assert_ne!(template.long_poll_id, old_id);
        assert_eq!(template.submit_old, Some(false));
    });
}

/// A testnet refresh deadline that passes during a slow mempool fetch refreshes the template as
/// soon as the fetch returns, instead of waiting for the next mempool poll.
#[test]
fn long_poll_refresh_deadline_survives_slow_mempool_fetch() {
    mining_runtime(async {
        let (info_tx, info) = watch::channel(chain_info(300_000, 1, 0));
        let (rpc, _tip, read_count, slow_mempool) = counting_mining_rpc(info);
        bounded(rpc.get_block_template(None)).await.unwrap();
        let gate = TemplateBuildGate::new(&rpc).await;
        tokio::time::pause();

        // Minimum difficulty becomes valid a few seconds from now, before the slow
        // mempool fetch below finishes.
        let clock = DateTime32::now();
        let mut standard = chain_info(300_000, 1, 0);
        standard.cur_time = clock;
        standard.max_time = clock.checked_add(Duration32::from_seconds(3)).unwrap();
        let old_id = template_id(&standard);
        info_tx.send_replace(standard.clone());
        let mut minimum = standard.clone();
        minimum.cur_time = standard
            .max_time
            .checked_add(Duration32::from_seconds(1))
            .unwrap();
        minimum.min_time = minimum.cur_time;
        minimum.max_time = minimum
            .cur_time
            .checked_add(Duration32::from_minutes(90))
            .unwrap();
        minimum.expected_difficulty = network().target_difficulty_limit().to_compact();

        slow_mempool.store(true, Ordering::SeqCst);
        let request = rpc.get_block_template(Some(GetBlockTemplateParameters {
            long_poll_id: Some(old_id),
            ..Default::default()
        }));
        tokio::pin!(request);
        assert!(futures::poll!(&mut request).is_pending());
        let reads_before_expiry = read_count.load(Ordering::SeqCst);
        info_tx.send_replace(minimum.clone());
        tokio::time::advance(TEST_SLOW_MEMPOOL_FETCH + Duration::from_millis(1)).await;
        assert!(futures::poll!(&mut request).is_pending());
        assert!(
            read_count.load(Ordering::SeqCst) > reads_before_expiry,
            "a deadline that passed during the mempool fetch must refresh right away"
        );

        tokio::time::resume();
        gate.release().await;
        let template = bounded(request).await.unwrap().try_into_template().unwrap();
        assert_eq!(template.cur_time, minimum.cur_time);
        assert_eq!(template.bits, minimum.expected_difficulty);
        assert_ne!(template.long_poll_id, old_id);
        assert_eq!(template.submit_old, Some(false));
    });
}

/// Mainnet starts its relative timeout after fetching the clock sample from state.
#[test]
fn long_poll_mainnet_deadline_survives_slow_state_fetch() {
    mining_runtime(async {
        let clock = DateTime32::now();
        let mut original = chain_info(3_000_000, 1, 0);
        original.cur_time = clock;
        original.max_time = clock.checked_add(Duration32::from_seconds(7)).unwrap();
        original.min_time = original
            .max_time
            .checked_sub(Duration32::from_seconds(90 * 60 - 1))
            .unwrap();
        let (info_tx, info) = watch::channel(original.clone());
        let (tip, sender) = MockChainTip::new();
        sender.send_best_tip_height(original.tip_height);
        sender.send_best_tip_hash(original.tip_hash);
        sender.send_estimated_distance_to_network_chain_tip(0);
        sender.send_best_tip_block_time(chrono::Utc::now());
        let read_count = Arc::new(AtomicUsize::new(0));
        let reads = read_count.clone();
        let slow_read = Arc::new(AtomicBool::new(false));
        let slow = slow_read.clone();
        let read = tower::service_fn(move |request| {
            assert!(matches!(request, ReadRequest::ChainInfo));
            reads.fetch_add(1, Ordering::SeqCst);
            let slow = slow.swap(false, Ordering::SeqCst);
            let info = info.clone();
            async move {
                if slow {
                    tokio::time::sleep(Duration::from_secs(6)).await;
                }
                // State samples the clock after its potentially slow database reads.
                Ok::<_, BoxError>(ReadResponse::ChainInfo(info.borrow().clone()))
            }
        });
        let mempool = tower::service_fn(move |_| async move {
            Ok::<_, BoxError>(mempool::Response::FullTransactions {
                transactions: vec![],
                transaction_dependencies: Default::default(),
                last_seen_tip_hash: original.tip_hash,
            })
        });
        let (rpc, _) = rpc(Network::Mainnet, mempool, read, tip);
        let initial = bounded(rpc.get_block_template(None))
            .await
            .unwrap()
            .try_into_template()
            .unwrap();
        let gate = TemplateBuildGate::new(&rpc).await;
        tokio::time::pause();
        slow_read.store(true, Ordering::SeqCst);

        let request = rpc.get_block_template(Some(GetBlockTemplateParameters {
            long_poll_id: Some(initial.long_poll_id),
            ..Default::default()
        }));
        tokio::pin!(request);
        assert!(futures::poll!(&mut request).is_pending());
        let reads_before_deadline = read_count.load(Ordering::SeqCst);
        tokio::time::advance(Duration::from_secs(6) + Duration::from_millis(1)).await;
        let mut sampled = info_tx.borrow().clone();
        sampled.cur_time = clock.checked_add(Duration32::from_seconds(6)).unwrap();
        info_tx.send_replace(sampled.clone());
        assert!(futures::poll!(&mut request).is_pending());

        // One second remains after the fetch, less than the mempool poll interval.
        // Starting that wait before the fetch would already have expired it and
        // forced a premature replacement.
        tokio::time::advance(Duration::from_millis(500)).await;
        assert!(futures::poll!(&mut request).is_pending());
        assert_eq!(read_count.load(Ordering::SeqCst), reads_before_deadline);

        sampled.cur_time = sampled.max_time;
        info_tx.send_replace(sampled);
        tokio::time::advance(Duration::from_millis(500) + Duration::from_millis(1)).await;
        assert!(futures::poll!(&mut request).is_pending());
        assert!(read_count.load(Ordering::SeqCst) > reads_before_deadline);
        tokio::time::resume();
        gate.release().await;
        let template = bounded(request).await.unwrap().try_into_template().unwrap();
        assert_eq!(template.long_poll_id, initial.long_poll_id);
        assert_eq!(template.cur_time, initial.max_time);
        assert_eq!(template.submit_old, Some(false));
    });
}

/// A rebuild must remember that the long-poll deadline already woke the request.
/// Otherwise, restoring the original tip and long-poll ID can make it wait forever
/// because a clamped current time disables the deadline timer.
#[test]
fn superseded_deadline_build_does_not_resume_long_polling() {
    mining_runtime(async {
        let mut original = chain_info(2, 1, 0);
        original.cur_time = 1654008727.into();
        let deadline = original
            .max_time
            .saturating_duration_since(original.cur_time)
            .to_std();
        let (info_tx, info) = watch::channel(original.clone());
        let (rpc, tip, _) = mining_rpc(info);
        let initial = bounded(rpc.get_block_template(None))
            .await
            .unwrap()
            .try_into_template()
            .unwrap();
        let gate = TemplateBuildGate::new(&rpc).await;
        tokio::time::pause();

        let request = rpc.get_block_template(Some(GetBlockTemplateParameters {
            long_poll_id: Some(initial.long_poll_id),
            ..Default::default()
        }));
        tokio::pin!(request);
        assert!(futures::poll!(&mut request).is_pending());
        tokio::time::advance(deadline + Duration::from_millis(1)).await;
        assert!(
            futures::poll!(&mut request).is_pending(),
            "the deadline build must wait for blocking-pool capacity"
        );

        let other = chain_info(2, 2, 0);
        info_tx.send_replace(other.clone());
        tip.send_best_tip_hash(other.tip_hash);
        assert!(rpc
            .track_template_parent(other.tip_hash, &mut rpc.gbt.template_rejections.subscribe())
            .is_some());

        let mut restored = original;
        restored.cur_time = restored.max_time;
        info_tx.send_replace(restored.clone());
        tip.send_best_tip_hash(restored.tip_hash);

        gate.release().await;
        tokio::time::resume();
        let template = bounded(request).await.unwrap().try_into_template().unwrap();
        assert_eq!(template.previous_block_hash, restored.tip_hash);
        assert_eq!(template.submit_old, Some(false));
    });
}

#[test]
fn simultaneous_long_polls_remain_responsive() {
    mining_runtime(async {
        let (info_tx, info) = watch::channel(chain_info(2, 1, 0));
        let (rpc, tip, _) = mining_rpc(info);
        let initial = bounded(rpc.get_block_template(None))
            .await
            .unwrap()
            .try_into_template()
            .unwrap();
        let mut requests: Vec<_> = (0..4)
            .map(|_| {
                Box::pin(rpc.get_block_template(Some(GetBlockTemplateParameters {
                    long_poll_id: Some(initial.long_poll_id),
                    ..Default::default()
                })))
            })
            .collect();
        for request in &mut requests {
            assert!(futures::poll!(request).is_pending());
        }
        let gate = TemplateBuildGate::new(&rpc).await;
        let next = chain_info(3, 2, 400_000_000);
        info_tx.send_replace(next.clone());
        tip.send_best_tip_height(next.tip_height);
        tip.send_best_tip_hash(next.tip_hash);
        for request in &mut requests {
            assert!(
                futures::poll!(request).is_pending(),
                "each awakened request must yield to the blocking pool"
            );
        }
        gate.release().await;
        let responses = bounded(futures::future::join_all(requests)).await;
        for response in responses {
            let template = response.unwrap().try_into_template().unwrap();
            assert_eq!(template.previous_block_hash, next.tip_hash);
            assert_reward(&template, 400_000_000);
        }
    });
}

#[tokio::test]
async fn long_poll_preserves_negative_balance_error() {
    let (info_tx, info) = watch::channel(chain_info(2, 1, 0));
    let (rpc, tip, _) = mining_rpc(info);
    let initial = bounded(rpc.get_block_template(None))
        .await
        .unwrap()
        .try_into_template()
        .unwrap();
    let request = rpc.get_block_template(Some(GetBlockTemplateParameters {
        long_poll_id: Some(initial.long_poll_id),
        ..Default::default()
    }));
    tokio::pin!(request);
    assert!(futures::poll!(&mut request).is_pending());
    let next = chain_info(3, 2, -1);
    info_tx.send_replace(next.clone());
    tip.send_best_tip_height(next.tip_height);
    tip.send_best_tip_hash(next.tip_hash);
    let error = bounded(request).await.unwrap_err();
    assert_eq!(error.code(), -1);
    assert!(error.message().contains("NSM value balance is negative"));
}

#[test]
fn rejection_during_construction_rebuilds_template() {
    mining_runtime(async {
        let (_, info) = watch::channel(chain_info(2, 1, 400_000_000));
        // Recovery treats a closed tip channel as a stale parent, so keep the sender alive.
        let (rpc, _tip, mut verifier) = mining_rpc(info);
        let gate = TemplateBuildGate::new(&rpc).await;
        let request = rpc.get_block_template(None);
        tokio::pin!(request);
        assert!(futures::poll!(&mut request).is_pending());
        rpc.gbt.template_rejections.send_modify(|state| {
            assert!(state.reject(Hash([1; 32]), "rejected-work"));
        });
        let (response, (), ()) = bounded(async {
            tokio::join!(
                request,
                async {
                    verifier
                        .expect_request_that(|req| {
                            matches!(req, zakura_consensus::Request::Prepare { .. })
                        })
                        .await
                        .respond(Hash([9; 32]));
                },
                async {
                    // Reproduce construction taking longer than the default mock
                    // deadline before the verifier can receive its request.
                    tokio::time::sleep(zakura_test::mock_service::DEFAULT_MAX_REQUEST_DELAY * 2)
                        .await;
                    gate.release().await;
                }
            )
        })
        .await;
        let template = response.unwrap().try_into_template().unwrap();
        assert_eq!(template.long_poll_id.revision, 1);
        assert_eq!(template.submit_old, Some(false));
        assert_reward(&template, 400_000_000);
        assert!(rpc
            .gbt
            .template_rejections
            .borrow()
            .is_prepared(template.work_id()));
    });
}

#[test]
fn recovery_construction_yields_and_rebuilds_on_parent_change() {
    mining_runtime(async {
        for change_tip in [false, true] {
            let chain = chain_info(2, 1, 400_000_000);
            let (_, info) = watch::channel(chain.clone());
            let (rpc, tip, mut verifier) = mining_rpc(info);
            let params = rpc.gbt.miner_params().unwrap();
            let (template, _) = bounded(rpc.build_mining_template(
                None,
                params,
                &chain,
                template_id(&chain),
                vec![],
                None,
                None,
            ))
            .await
            .unwrap();
            rpc.gbt.template_rejections.send_modify(|state| {
                state.set_parent(chain.tip_hash);
                state.reject(chain.tip_hash, "rejected-work");
            });
            let gate = TemplateBuildGate::new(&rpc).await;
            let request = rpc.finish_mining_template(template, &chain, params);
            tokio::pin!(request);
            assert!(futures::poll!(&mut request).is_pending());
            // Recovery must wait for construction before asking the verifier.
            assert!(verifier.try_next_request().now_or_never().is_none());
            if change_tip {
                tip.send_best_tip_hash(Hash([2; 32]));
            }
            gate.release().await;
            let response = if change_tip {
                // Recovery stops at the tip change before it dispatches validation.
                let response = bounded(request).await;
                assert!(verifier.try_next_request().now_or_never().is_none());
                response
            } else {
                let (response, ()) = bounded(async {
                    tokio::join!(request, async {
                        verifier
                            .expect_request_that(|req| {
                                matches!(req, zakura_consensus::Request::Prepare { .. })
                            })
                            .await
                            .respond(Hash([9; 32]));
                    })
                })
                .await;
                response
            };
            if change_tip {
                assert!(
                    response
                        .expect("a superseded recovery is not an error")
                        .is_none(),
                    "a tip change during recovery must ask the caller to rebuild, \
                     not surface a transient error to the miner"
                );
            } else {
                let template = response
                    .unwrap()
                    .expect("parent is unchanged, so recovery returns a template")
                    .try_into_template()
                    .unwrap();
                assert_reward(&template, 400_000_000);
                assert!(rpc
                    .gbt
                    .template_rejections
                    .borrow()
                    .is_prepared(template.work_id()));
            }
        }
    });
}

#[test]
fn failed_recovery_validation_rebuilds_when_committed_state_moved_on() {
    mining_runtime(async {
        let chain = chain_info(2, 1, 400_000_000);
        let (info_tx, info) = watch::channel(chain.clone());
        let (rpc, _tip, mut verifier) = mining_rpc(info);
        let params = rpc.gbt.miner_params().unwrap();
        let (template, _) = bounded(rpc.build_mining_template(
            None,
            params,
            &chain,
            template_id(&chain),
            vec![],
            None,
            None,
        ))
        .await
        .unwrap();
        rpc.gbt.template_rejections.send_modify(|state| {
            state.set_parent(chain.tip_hash);
            state.reject(chain.tip_hash, "rejected-work");
        });

        // Committed state moves on while both watches still name the old parent, so
        // the context re-check passes and only the committed-tip read can tell that
        // the proposal failed because the tip moved rather than because it is bad.
        info_tx.send_modify(|current| current.tip_hash = Hash([7; 32]));

        let (response, ()) = bounded(async {
            tokio::join!(
                rpc.finish_mining_template(template, &chain, params),
                async {
                    verifier
                        .expect_request_that(|req| {
                            matches!(req, zakura_consensus::Request::Prepare { .. })
                        })
                        .await
                        .respond_error(
                            "proposal is not based on the current best chain tip".into(),
                        );
                }
            )
        })
        .await;

        assert!(
            response
                .expect("a stale proposal failure is not the miner's error to see")
                .is_none(),
            "when committed state has moved past the template's parent, the caller \
             must rebuild instead of receiving the verifier's own error"
        );
    });
}

#[tokio::test]
async fn recovery_preserves_negative_balance_error() {
    let (_, info) = watch::channel(chain_info(2, 1, 0));
    let (rpc, _, _) = mining_rpc(info);
    let template = bounded(rpc.get_block_template(None))
        .await
        .unwrap()
        .try_into_template()
        .unwrap();
    rpc.gbt.template_rejections.send_modify(|state| {
        state.reject(Hash([1; 32]), "rejected-work");
    });
    let error = bounded(rpc.finish_mining_template(
        template,
        &chain_info(2, 1, -1),
        rpc.gbt.miner_params().unwrap(),
    ))
    .await
    .unwrap_err();
    assert_eq!(error.code(), -1);
    assert!(error.message().contains("NSM value balance is negative"));
}

/// Real proof smoke coverage complements the deterministic scheduling tests.
/// Run explicitly: cargo test -p zakura-rpc --release shielded_template_rewards -- --ignored
#[tokio::test]
#[ignore = "generates a real shielded proof"]
async fn shielded_template_rewards() {
    use config::mining::{default_miner_address, MinerAddressType};
    use types::{get_block_template::MinerParams, long_poll::LongPollInput};
    use zakura_chain::parameters::subsidy::halving_block_subsidy;
    let _guard = zakura_test::init();
    let net = network();
    let (_, info) = watch::channel(chain_info(2, 1, 400_000_000));
    let (mut rpc, _, _) = mining_rpc(info);
    rpc.network = net.clone();
    let params = MinerParams::new(
        &net,
        config::mining::Config {
            miner_address: Some(
                default_miner_address(net.kind(), &MinerAddressType::Unified)
                    .parse()
                    .unwrap(),
            ),
            ..Default::default()
        },
    )
    .unwrap();
    let chain = chain_info(2, 1, 400_000_000);
    let id =
        LongPollInput::new(chain.tip_height, chain.tip_hash, chain.max_time, vec![]).generate_id();
    let (template, _) = tokio::time::timeout(
        Duration::from_secs(300),
        rpc.build_mining_template(None, &params, &chain, id, vec![], None, None),
    )
    .await
    .unwrap()
    .unwrap();
    let tx: Transaction = template
        .coinbase_txn
        .data
        .as_ref()
        .zcash_deserialize_into()
        .unwrap();
    let base = i64::from(halving_block_subsidy(Height(3), &net).unwrap());
    // Independent Regtest NU7 payout oracle for the 400,000,000 zatoshi balance: the
    // 8,022,777 / 10^10 fraction, rounded up.
    let expected = base + 320_912;
    let (sapling, orchard, ironwood) = (
        i64::from(tx.sapling_value_balance().sapling_amount()),
        i64::from(tx.orchard_value_balance().orchard_amount()),
        i64::from(tx.ironwood_value_balance().ironwood_amount()),
    );
    assert_eq!((sapling, orchard, ironwood), (0, 0, -expected));
}

/// bpv1-6: `submitblock` publishes to BPv1 only after consensus admits the
/// block, at most once, and never for a block consensus rejects.
#[test]
fn bpv1_6_submit_block_publishes_only_after_consensus_admission_or_commit() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use zakura_chain::block::Block;
    use zakura_node_services::bpv1_proposer::{Bpv1ProposerHook, BPV1_COMMITMENT_NULL_DATA_LEN};

    #[derive(Debug, Default)]
    struct CountingBpv1Proposer {
        published: AtomicUsize,
    }

    impl Bpv1ProposerHook for CountingBpv1Proposer {
        fn should_prepare_template(&self, _height: Height) -> bool {
            false
        }

        fn prepare_template_commitment(
            &self,
            _light_client_root: [u8; 32],
            _height: Height,
            _after_coinbase: &[zakura_chain::transaction::UnminedTxId],
            _body_after_coinbase: &[u8],
        ) -> Option<[u8; BPV1_COMMITMENT_NULL_DATA_LEN]> {
            None
        }

        fn empty_template_commitment(
            &self,
            _height: Height,
        ) -> Option<[u8; BPV1_COMMITMENT_NULL_DATA_LEN]> {
            None
        }

        fn publish_solved_block(&self, _block: Arc<Block>, _height: Height) -> bool {
            self.published.fetch_add(1, Ordering::AcqRel);
            true
        }

        fn retire_failed_block(&self, _hash: zakura_chain::block::Hash) {}
    }

    mining_runtime(async {
        let (_, info) = watch::channel(chain_info(2, 1, 0));
        let (rpc, _, mut verifier) = mining_rpc(info);
        let proposer = Arc::new(CountingBpv1Proposer::default());
        let rpc = rpc.with_bpv1_proposer(proposer.clone());

        let block_bytes = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES.to_vec();
        let block_hash = zakura_chain::block::Block::zcash_deserialize(block_bytes.as_slice())
            .unwrap()
            .hash();

        // 1. Consensus rejection -> ZERO BPv1 publication calls!
        let reject_task = tokio::spawn({
            let rpc = rpc.clone();
            let bytes = block_bytes.clone();
            async move { rpc.submit_block(HexData(bytes), None).await }
        });
        let req = verifier
            .expect_request_that(|r| matches!(r, zakura_consensus::Request::CommitMined { .. }))
            .await;
        assert_eq!(
            proposer.published.load(Ordering::Acquire),
            0,
            "no BPv1 publication while CommitMined is pending"
        );
        req.respond_error("invalid proof of work".into());
        let _ = reject_task.await.unwrap();
        assert_eq!(
            proposer.published.load(Ordering::Acquire),
            0,
            "a rejected block is never published to BPv1"
        );

        // 2. Consensus admission authorizes optimistic relay -> publishes ONCE,
        //    and subsequent CommitMined Ok does NOT double-publish!
        let admit_task = tokio::spawn({
            let rpc = rpc.clone();
            let bytes = block_bytes.clone();
            async move { rpc.submit_block(HexData(bytes), None).await }
        });
        let req = verifier
            .expect_request_that(|r| matches!(r, zakura_consensus::Request::CommitMined { .. }))
            .await;
        let admission = match req.request() {
            zakura_consensus::Request::CommitMined { admission, .. } => admission.clone(),
            _ => unreachable!(),
        };
        assert_eq!(proposer.published.load(Ordering::Acquire), 0);
        admission.authorize_optimistic_relay();
        admission.admit_for_test();
        let wait_deadline = std::time::Instant::now() + Duration::from_secs(2);
        while std::time::Instant::now() < wait_deadline
            && proposer.published.load(Ordering::Acquire) == 0
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            proposer.published.load(Ordering::Acquire),
            1,
            "admitted block publishes once immediately on admission"
        );
        req.respond(block_hash);
        let _ = admit_task.await.unwrap();
        assert_eq!(
            proposer.published.load(Ordering::Acquire),
            1,
            "final commit must not publish a second time"
        );
    });
}

/// Selection decides whether a template carries a BPv1 commitment, and the build
/// follows that decision, even when the proposer becomes eligible in between.
#[test]
fn bpv1_commitment_follows_the_selection_decision() {
    use zakura_chain::block::Block;
    use zakura_node_services::bpv1_proposer::{Bpv1ProposerHook, BPV1_COMMITMENT_NULL_DATA_LEN};

    const PAYLOAD: [u8; BPV1_COMMITMENT_NULL_DATA_LEN] = [0x42; BPV1_COMMITMENT_NULL_DATA_LEN];

    /// Declines the first eligibility question and accepts every later one.
    #[derive(Debug, Default)]
    struct LateBpv1Proposer {
        asked: AtomicUsize,
        prepared: AtomicUsize,
    }

    impl Bpv1ProposerHook for LateBpv1Proposer {
        fn should_prepare_template(&self, _height: Height) -> bool {
            self.asked.fetch_add(1, Ordering::SeqCst) > 0
        }

        fn prepare_template_commitment(
            &self,
            _light_client_root: [u8; 32],
            _height: Height,
            _after_coinbase: &[zakura_chain::transaction::UnminedTxId],
            _body_after_coinbase: &[u8],
        ) -> Option<[u8; BPV1_COMMITMENT_NULL_DATA_LEN]> {
            self.prepared.fetch_add(1, Ordering::SeqCst);
            Some(PAYLOAD)
        }

        fn empty_template_commitment(
            &self,
            _height: Height,
        ) -> Option<[u8; BPV1_COMMITMENT_NULL_DATA_LEN]> {
            Some(PAYLOAD)
        }

        fn publish_solved_block(&self, _block: Arc<Block>, _height: Height) -> bool {
            false
        }

        fn retire_failed_block(&self, _hash: zakura_chain::block::Hash) {}
    }

    let commits = |template: &BlockTemplateResponse| {
        template
            .coinbase_txn
            .data
            .as_ref()
            .windows(PAYLOAD.len())
            .any(|window| window == PAYLOAD)
    };

    mining_runtime(async {
        let (_, info) = watch::channel(chain_info(2, 1, 0));
        let (rpc, _, _) = mining_rpc(info);
        let proposer = Arc::new(LateBpv1Proposer::default());
        let rpc = rpc.with_bpv1_proposer(proposer.clone());

        let declined = bounded(rpc.get_block_template(None))
            .await
            .unwrap()
            .try_into_template()
            .unwrap();
        assert!(
            !commits(&declined),
            "a selection without the reservation must not get a commitment"
        );
        assert_eq!(proposer.prepared.load(Ordering::SeqCst), 0);

        let accepted = bounded(rpc.get_block_template(None))
            .await
            .unwrap()
            .try_into_template()
            .unwrap();
        assert!(
            commits(&accepted),
            "a selection with the reservation gets the commitment"
        );
        assert_eq!(proposer.prepared.load(Ordering::SeqCst), 1);
    });
}

#[test]
fn bpv1_records_each_transaction_length_in_template_order() {
    use zakura_chain::{
        parameters::NetworkUpgrade,
        transaction::{arbitrary::fake_v6_with_orchard_and_ironwood_actions, VerifiedUnminedTx},
    };

    let txs = [2, 1].map(|actions| {
        let tx = fake_v6_with_orchard_and_ironwood_actions(NetworkUpgrade::Nu7, 0, actions);
        VerifiedUnminedTx::new(
            tx.into(),
            100_000i64.try_into().unwrap(),
            0,
            0,
            Arc::default(),
        )
        .map(Arc::new)
        .unwrap()
    });
    let proposer = RecordingBpv1Proposer {
        expected_lengths: txs
            .iter()
            .map(|tx| u32::try_from(tx.transaction.size()).unwrap())
            .collect(),
        ..Default::default()
    };
    assert_ne!(proposer.expected_lengths[0], proposer.expected_lengths[1]);
    let result = types::get_block_template::bpv1_template_commitment(
        &proposer,
        Some([3; 32].into()),
        Height(1),
        &txs,
    );
    assert_eq!(result, Some(BPV1_PAYLOAD));
    assert_eq!(proposer.prepared().len(), 1);
    let templates = txs.iter().map(|tx| (&**tx).into()).collect::<Vec<_>>();
    let cached = types::get_block_template::bpv1_template_commitment_from_templates(
        &proposer,
        Some([3; 32].into()),
        Height(1),
        &txs,
        &templates,
    );
    assert_eq!(cached, result);
    assert_eq!(proposer.prepared().len(), 2);
}

#[test]
fn early_bpv1_sweep_waits_for_server_preparation_and_reports_failure() {
    mining_runtime(async {
        for succeeds in [true, false] {
            let chain = chain_info(2, 1, 400_000_000);
            let (_, info) = watch::channel(chain.clone());
            let (rpc, _tip, mut verifier) = mining_rpc(info);
            let (template, _) = bounded(rpc.build_mining_template(
                None,
                rpc.gbt.miner_params().unwrap(),
                &chain,
                template_id(&chain),
                vec![],
                None,
                None,
            ))
            .await
            .unwrap();
            rpc.gbt.template_rejections.send_modify(|state| {
                state.set_parent(chain.tip_hash);
            });
            let work_id = template.work_id().to_owned();
            let request = rpc.finish_sweep_template(template, &chain);
            tokio::pin!(request);
            assert!(futures::poll!(&mut request).is_pending());
            let pending = verifier
                .expect_request_that(|req| matches!(req, zakura_consensus::Request::Prepare { .. }))
                .await;
            if succeeds {
                pending.respond(Hash([9; 32]));
                assert!(bounded(request).await.unwrap().is_some());
            } else {
                pending.respond_error("template verification failure".into());
                let err = bounded(request).await.unwrap_err();
                assert!(err.message().contains("template verification failure"));
            }
            assert_eq!(
                rpc.gbt.template_rejections.borrow().is_prepared(&work_id),
                succeeds
            );
        }
    });
}

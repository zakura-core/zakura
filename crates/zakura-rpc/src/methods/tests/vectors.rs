//! Fixed test vectors for RPC methods.

use std::{str::FromStr, sync::Arc};
use zakura_node_services::block_memory::HeaderHandle;

use futures::FutureExt;
use tower::buffer::Buffer;

use zcash_address::{ToAddress, ZcashAddress};
use zcash_protocol::consensus::NetworkType;
use zcash_transparent::address::TransparentAddress;

use zakura_chain::{
    amount::{Amount, NonNegative},
    block::{Block, Hash, MAX_BLOCK_BYTES, ZCASH_BLOCK_VERSION},
    block_info::BlockInfo,
    chain_sync_status::MockSyncStatus,
    chain_tip::{mock::MockChainTip, NoChainTip},
    history_tree::HistoryTree,
    parameters::{
        testnet::{self, Parameters},
        Network::*,
        NetworkKind,
    },
    serialization::{DateTime32, ZcashDeserializeInto, ZcashSerialize},
    transaction::{zip317, VerifiedUnminedTx},
    work::difficulty::{CompactDifficulty, ExpandedDifficulty, ParameterDifficulty, U256},
};
use zakura_consensus::MAX_BLOCK_SIGOPS;
use zakura_network::{
    address_book_peers::MockAddressBookPeers, types::PeerServices, ConnectedPeer, PeerSocketAddr,
    Version,
};
use zakura_node_services::BoxError;
use zakura_state::{
    ChainTipInfo, ChainTipStatus, GetBlockTemplateChainInfo, IntoDisk, ReadRequest, ReadResponse,
    ReadStateService,
};
use zakura_test::mock_service::{MockService, PanicAssertion};

use crate::server::rpc_service::{call_method, RpcMethods};

use crate::methods::{
    hex_data::HexData,
    tests::utils::fake_history_tree,
    types::get_block_template::{
        constants::{CAPABILITIES_FIELD, MUTABLE_FIELD, NONCE_RANGE_FIELD},
        GetBlockTemplateRequestMode, MinerAddress,
    },
};

use super::super::*;
use crate::tests::test_rpc::{TestChainTip, TestRpcImpl};

use config::mining;
use types::long_poll::LONG_POLL_ID_LENGTH;

pub(super) fn mock_rpc<Mempool, State, ReadState>(
    network: Network,
    mempool: Mempool,
    state: State,
    read_state: ReadState,
    tip: impl Into<TestChainTip>,
    last_warn_error_log_rx: LoggedLastEvent,
) -> (TestRpcImpl, tokio::task::JoinHandle<()>)
where
    Mempool: MempoolService,
    State: zakura_state::State,
    ReadState: zakura_state::ReadState,
{
    TestRpcImpl::new_for_tests(
        network,
        Default::default(),
        Default::default(),
        "0.0.1",
        "RPC test",
        mempool,
        state,
        read_state,
        MockService::build().for_unit_tests(),
        MockSyncStatus::default(),
        tip,
        MockAddressBookPeers::default(),
        last_warn_error_log_rx,
        None,
    )
}

#[test]
fn header_chain_info_exposes_mode_frontiers_and_persistent_alarms() {
    let now = chrono::DateTime::parse_from_rfc3339("2026-07-23T12:00:00Z")
        .expect("the fixed time is valid")
        .with_timezone(&chrono::Utc);
    let finalized = zakura_state::HeaderChainFrontier::new(Height(10), Hash([0x10; 32]));
    let verified = zakura_state::HeaderChainFrontier::new(Height(12), Hash([0x12; 32]));
    let header_best = zakura_state::HeaderChainFrontier::new(Height(15), Hash([0x15; 32]));
    let migrated_pin = zakura_state::HeaderChainFrontier::new(Height(9), Hash([0x09; 32]));
    let snapshot = zakura_state::HeaderChainSnapshot {
        mode: zakura_state::HeaderChainMode::HeadersOnly,
        state_version: zakura_state::HeaderChainStateVersion::new(21),
        header_generation: zakura_state::HeaderChainGeneration::new(22),
        verified_generation: zakura_state::HeaderChainVerifiedGeneration::new(23),
        frontiers: zakura_state::HeaderChainFrontierSet {
            finalized,
            header_best,
            verified_best: verified,
        },
        header_best_score: zakura_state::HeaderChainScore::new(
            zakura_state::HeaderChainSuffixWork::zero(),
            header_best.hash,
        ),
        oldest_retained_height: finalized.height,
        alarms: zakura_state::HeaderChainAlarmSet {
            resource_stalled: true,
            header_best_body_unavailable: Some(zakura_state::HeaderChainBodyUnavailableSummary {
                started_at: now - chrono::Duration::seconds(12),
                attempts: 10,
                suppliers: 3,
                supplier_set_digest: [0x44; 32],
                alarmed: true,
                next_probe_at: now + chrono::Duration::minutes(10),
            }),
            migrated_pin_refuted: Some(migrated_pin),
        },
    };

    let info = HeaderChainInfo::from_snapshot(snapshot, now);
    assert_eq!(info.mode(), "headers-only");
    assert_eq!(info.state_version(), 21);
    assert_eq!(
        info.header_best_semantics(),
        "best eligible header chain; not a fully valid Zcash chain or body-validity claim"
    );
    assert_eq!(info.header_best().height(), Height(15));
    assert_eq!(info.verified_best().height(), Height(12));
    assert_eq!(info.finalized().height(), Height(10));
    let warning = info
        .finality_warning()
        .as_ref()
        .expect("headers-only mode must disclose its irreversible local trust decision");
    for required_disclosure in [
        "irreversible local trust decision",
        "eclipsed or incomplete view",
        "conflicting greater-work branches are rejected",
        "durable finality history",
        "settled-upgrade pins still apply",
        "deleting the migrated header store and resynchronizing",
    ] {
        assert!(
            warning.contains(required_disclosure),
            "headers-only warning must disclose {required_disclosure:?}"
        );
    }
    assert!(info.alarms().resource_stalled());
    let unavailable = info
        .alarms()
        .header_best_body_unavailable()
        .as_ref()
        .expect("the persistent body alarm is visible");
    assert_eq!(unavailable.height(), Height(15));
    assert_eq!(unavailable.hash(), Hash([0x15; 32]));
    assert_eq!(unavailable.age_seconds(), 12);
    assert_eq!(unavailable.attempts(), 10);
    assert_eq!(unavailable.suppliers(), 3);
    assert_eq!(
        info.alarms()
            .migrated_pin_refuted()
            .as_ref()
            .expect("the migrated-pin incident is visible")
            .height(),
        Height(9)
    );

    let json = serde_json::to_value(info).expect("header-chain status serializes");
    assert_eq!(json["mode"], "headers-only");
    assert_eq!(
        json["header_best_semantics"],
        "best eligible header chain; not a fully valid Zcash chain or body-validity claim"
    );
    assert_eq!(json["header_best"]["height"], 15);
    assert_eq!(json["verified_best"]["height"], 12);
    assert_eq!(json["finalized"]["height"], 10);
    assert_eq!(
        json["alarms"]["header_best_body_unavailable"]["suppliers"],
        3
    );
}

#[test]
fn integrated_header_chain_info_omits_headers_only_warning_and_inactive_alarm() {
    let now = chrono::Utc::now();
    let frontier = zakura_state::HeaderChainFrontier::new(Height(0), Hash([0x01; 32]));
    let snapshot = zakura_state::HeaderChainSnapshot {
        mode: zakura_state::HeaderChainMode::Integrated,
        state_version: zakura_state::HeaderChainStateVersion::new(1),
        header_generation: zakura_state::HeaderChainGeneration::new(1),
        verified_generation: zakura_state::HeaderChainVerifiedGeneration::new(1),
        frontiers: zakura_state::HeaderChainFrontierSet {
            finalized: frontier,
            header_best: frontier,
            verified_best: frontier,
        },
        header_best_score: zakura_state::HeaderChainScore::new(
            zakura_state::HeaderChainSuffixWork::zero(),
            frontier.hash,
        ),
        oldest_retained_height: frontier.height,
        alarms: zakura_state::HeaderChainAlarmSet {
            header_best_body_unavailable: Some(zakura_state::HeaderChainBodyUnavailableSummary {
                alarmed: false,
                ..Default::default()
            }),
            ..Default::default()
        },
    };

    let info = HeaderChainInfo::from_snapshot(snapshot, now);
    assert_eq!(info.mode(), "integrated");
    assert!(info.finality_warning().is_none());
    assert!(
        info.alarms().header_best_body_unavailable().is_none(),
        "only a fired persistent alarm is user-visible"
    );
    let json = serde_json::to_value(info).expect("header-chain status serializes");
    assert!(json.get("finality_warning").is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getinfo() {
    let _init_guard = zakura_test::init();

    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx,
    );

    let getinfo_future = tokio::spawn(async move { rpc.get_info().await });

    // Make the mock service respond with
    let response_handler = read_state
        .expect_request(zakura_state::ReadRequest::ChainInfo)
        .await;
    response_handler.respond(zakura_state::ReadResponse::ChainInfo(
        GetBlockTemplateChainInfo {
            value_pools: Default::default(),
            tip_hash: Mainnet.genesis_hash(),
            tip_height: Height::MIN,
            chain_history_root: HistoryTree::default().hash(),
            expected_difficulty: Default::default(),
            cur_time: zakura_chain::serialization::DateTime32::now(),
            min_time: zakura_chain::serialization::DateTime32::now(),
            max_time: zakura_chain::serialization::DateTime32::now(),
        },
    ));

    let get_info = getinfo_future
        .await
        .expect("getinfo future should not panic")
        .expect("getinfo future should not return an error");

    // make sure there is a `build` field in the response,
    // and that is equal to the provided string, with an added 'v' version prefix.
    assert_eq!(get_info.build, "v0.0.1");

    // make sure there is a `subversion` field,
    // and that is equal to the Zebra user agent.
    assert_eq!(get_info.subversion, "RPC test");

    mempool.expect_no_requests().await;
    read_state.expect_no_requests().await;

    // The queue task should continue without errors or panics
    let rpc_tx_queue_task_result = rpc_tx_queue.now_or_never();
    assert!(rpc_tx_queue_task_result.is_none());
}

/// `getnetworkinfo` reports the services the node sends in its handshake, such as the pruned hint.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_getnetworkinfo_reports_configured_local_services() {
    let _init_guard = zakura_test::init();

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx,
    );

    let rpc = rpc.with_local_services(PeerServices::NODE_NETWORK | PeerServices::NODE_PRUNED);
    let network_info = rpc
        .get_network_info()
        .await
        .expect("getnetworkinfo should succeed");

    assert_eq!(network_info.local_services, "0000000002000001");
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getdeprecationinfo_uses_latest_checkpoint_without_tip() {
    let _init_guard = zakura_test::init();

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx,
    );

    let deprecation_info = rpc
        .get_deprecation_info()
        .await
        .expect("getdeprecationinfo should succeed");
    assert_eq!(deprecation_info.end_of_service, None);

    let checkpoint_height = Mainnet.checkpoint_list().max_height();
    let end_of_support_height = Height(
        checkpoint_height
            .0
            .checked_add(100_000)
            .expect("test checkpoint height is far below the maximum height"),
    );
    let rpc = rpc.with_end_of_support_height(Some(end_of_support_height));
    // The estimated span crosses the NU7 spacing change, so each block counts
    // with the target spacing at its height.
    let expected_offset =
        target_seconds_between_heights(&Mainnet, checkpoint_height, end_of_support_height)
            - END_OF_SERVICE_ESTIMATE_SAFETY_MARGIN;

    let before = Utc::now().timestamp();
    let end_of_service = rpc
        .get_deprecation_info()
        .await
        .expect("getdeprecationinfo should succeed")
        .end_of_service
        .expect("end_of_service should be present when a height is set");
    let after = Utc::now().timestamp();

    assert_eq!(end_of_service.block_height, end_of_support_height.0);
    assert!(end_of_service.estimated_time >= before + expected_offset);
    assert!(end_of_service.estimated_time <= after + expected_offset);
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getdeprecationinfo_estimates_time_from_tip_with_safety_margin() {
    let _init_guard = zakura_test::init();

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    let (latest_chain_tip, latest_chain_tip_sender) = MockChainTip::new();
    let tip_height = Height(3_000_000);
    latest_chain_tip_sender.send_best_tip_height(tip_height);

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        latest_chain_tip,
        rx,
    );

    let end_of_support_height = Height(3_546_440);
    let rpc = rpc.with_end_of_support_height(Some(end_of_support_height));
    // The estimated span crosses the NU7 spacing change, so each block counts
    // with the target spacing at its height.
    let expected_offset =
        target_seconds_between_heights(&Mainnet, tip_height, end_of_support_height)
            - END_OF_SERVICE_ESTIMATE_SAFETY_MARGIN;

    let before = Utc::now().timestamp();
    let end_of_service = rpc
        .get_deprecation_info()
        .await
        .expect("getdeprecationinfo should succeed")
        .end_of_service
        .expect("end_of_service should be present when a height is set");
    let after = Utc::now().timestamp();

    assert_eq!(end_of_service.block_height, end_of_support_height.0);
    assert!(end_of_service.estimated_time >= before + expected_offset);
    assert!(end_of_service.estimated_time <= after + expected_offset);
}

/// The end-of-service estimate counts each block with the target spacing at its
/// height.
#[test]
fn end_of_service_estimate_follows_target_spacing() {
    let _init_guard = zakura_test::init();
    let pre_blossom_spacing = NetworkUpgrade::Genesis.target_spacing().num_seconds();
    let post_blossom_spacing = NetworkUpgrade::Blossom.target_spacing().num_seconds();

    assert_eq!(
        target_seconds_between_heights(&Mainnet, Height(653_589), Height(653_609)),
        10 * pre_blossom_spacing + 10 * post_blossom_spacing,
    );

    const BLOSSOM: u32 = 1_000;
    let genesis = Network::new_regtest(Default::default()).genesis_hash();
    let network = Network::new_regtest(testnet::RegtestParameters {
        activation_heights: testnet::ConfiguredActivationHeights {
            blossom: Some(BLOSSOM),
            ..Default::default()
        },
        // Canopy defaults to Blossom, so the checkpoints must cover the block before it.
        checkpoints: Some(testnet::ConfiguredCheckpoints::HeightsAndHashes(vec![
            (Height(0), genesis),
            (Height(BLOSSOM - 1), Hash([1; 32])),
        ])),
        ..Default::default()
    });

    // 10 blocks before Blossom, and 20 blocks from Blossom onwards.
    let expected = 10 * pre_blossom_spacing + 20 * post_blossom_spacing;
    assert_eq!(
        target_seconds_between_heights(&network, Height(BLOSSOM - 11), Height(BLOSSOM + 19),),
        expected,
    );
    assert_eq!(
        target_seconds_between_heights(&network, Height(BLOSSOM + 19), Height(BLOSSOM - 11),),
        -expected,
    );
    assert_eq!(
        target_seconds_between_heights(&network, Height(BLOSSOM), Height(BLOSSOM)),
        0,
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getdeprecationinfo_omits_end_of_service_off_mainnet() {
    let _init_guard = zakura_test::init();

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _rpc_tx_queue) = mock_rpc(
        Network::new_default_testnet(),
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx,
    );

    let rpc = rpc.with_end_of_support_height(Some(Height(100)));
    let deprecation_info = rpc
        .get_deprecation_info()
        .await
        .expect("getdeprecationinfo should succeed");
    assert_eq!(deprecation_info.end_of_service, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getdeprecationinfo_estimated_time_is_never_negative() {
    let _init_guard = zakura_test::init();

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    let (latest_chain_tip, latest_chain_tip_sender) = MockChainTip::new();
    latest_chain_tip_sender.send_best_tip_height(Height::MAX);

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        latest_chain_tip,
        rx,
    );
    let rpc = rpc.with_end_of_support_height(Some(Height(1)));

    let end_of_service = rpc
        .get_deprecation_info()
        .await
        .expect("getdeprecationinfo should succeed")
        .end_of_service
        .expect("end_of_service should be present when a height is set");

    assert_eq!(end_of_service.block_height, 1);
    assert_eq!(end_of_service.estimated_time, 0);
}

// Helper function that returns the nonce, final sapling root and
// block commitments of a given Block.
async fn get_block_data(
    read_state: &ReadStateService,
    block: Arc<Block>,
    height: usize,
    prev_block_info: Option<BlockInfo>,
) -> (
    [u8; 32],
    [u8; 32],
    [u8; 32],
    Option<BlockInfo>,
    Option<ValueBalance<NegativeAllowed>>,
) {
    let zakura_state::ReadResponse::SaplingTree(sapling_tree) = read_state
        .clone()
        .oneshot(zakura_state::ReadRequest::SaplingTree(
            HashOrHeight::Height((height as u32).try_into().unwrap()),
        ))
        .await
        .expect("should have sapling tree for block hash")
    else {
        panic!("unexpected response to SaplingTree request")
    };

    let mut expected_nonce = *block.header.nonce;
    expected_nonce.reverse();
    let sapling_tree = sapling_tree.expect("should always have sapling root");
    let expected_final_sapling_root: [u8; 32] = if sapling_tree.position().is_some() {
        let mut root: [u8; 32] = sapling_tree.root().into();
        root.reverse();
        root
    } else {
        [0; 32]
    };

    let expected_block_commitments = match block
        .commitment(&Mainnet)
        .expect("Unexpected failure while parsing the blockcommitments field in get_block_data")
    {
        Commitment::PreSaplingReserved(bytes) => bytes,
        Commitment::FinalSaplingRoot(_) => expected_final_sapling_root,
        Commitment::ChainHistoryActivationReserved => [0; 32],
        Commitment::ChainHistoryRoot(root) => root.bytes_in_display_order(),
        Commitment::ChainHistoryBlockTxAuthCommitment(hash) => hash.bytes_in_display_order(),
    };

    let zakura_state::ReadResponse::BlockInfo(block_info) = read_state
        .clone()
        .oneshot(zakura_state::ReadRequest::BlockInfo(HashOrHeight::Height(
            (height as u32).try_into().unwrap(),
        )))
        .await
        .expect("should have block info for block hash")
    else {
        panic!("unexpected response to BlockInfo request")
    };

    let delta = block_info.as_ref().and_then(|d| {
        let value_pools = d.value_pools().constrain::<NegativeAllowed>().ok()?;
        let prev_value_pools = prev_block_info
            .map(|d| d.value_pools().constrain::<NegativeAllowed>())
            .unwrap_or(Ok(ValueBalance::<NegativeAllowed>::zero()))
            .ok()?;
        (value_pools - prev_value_pools).ok()
    });

    (
        expected_nonce,
        expected_final_sapling_root,
        expected_block_commitments,
        block_info,
        delta,
    )
}

/// Returns the `nsmValueBalance` entry that verbose `getblock` reports for the Mainnet test block
/// at `height`, with its stored balances and change from [`get_block_data`].
fn expected_nsm_value_balance(
    height: usize,
    block_info: &Option<BlockInfo>,
    delta: Option<ValueBalance<NegativeAllowed>>,
) -> Option<GetBlockchainInfoBalance> {
    block_info.as_ref().map(|d| {
        GetBlockchainInfoBalance::nsm(
            &Mainnet,
            Height(height.try_into().expect("valid u32")),
            d.value_pools()
                .nsm_value_balance_amount()
                .constrain()
                .expect("the test blocks are before NU7, so their NSM value balance is zero"),
            delta.map(|delta| delta.nsm_value_balance_amount()),
        )
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getblock() {
    let _init_guard = zakura_test::init();

    // Create a continuous chain of mainnet blocks from genesis
    let blocks: Vec<Arc<Block>> = zakura_test::vectors::CONTINUOUS_MAINNET_BLOCKS
        .values()
        .map(|block_bytes| block_bytes.zcash_deserialize_into().unwrap())
        .collect();

    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    // Create a populated state service
    let (state, read_state, tip, _) = zakura_state::populated_state(blocks.clone(), &Mainnet).await;

    // Init RPC
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        tip,
        rx,
    );

    // Make height calls with verbosity=0 and check response
    for (i, block) in blocks.iter().enumerate() {
        let expected_result = GetBlockResponse::Raw(block.clone().into());

        let get_block = rpc
            .get_block(i.to_string(), Some(0u8))
            .await
            .expect("We should have a GetBlock struct");

        assert_eq!(get_block, expected_result);

        let get_block = rpc
            .get_block(block.hash().to_string(), Some(0u8))
            .await
            .expect("We should have a GetBlock struct");

        assert_eq!(get_block, expected_result);
    }

    // Make hash calls with verbosity=0 and check response
    for (i, block) in blocks.iter().enumerate() {
        let expected_result = GetBlockResponse::Raw(block.clone().into());

        let get_block = rpc
            .get_block(blocks[i].hash().to_string(), Some(0u8))
            .await
            .expect("We should have a GetBlock struct");

        assert_eq!(get_block, expected_result);

        let get_block = rpc
            .get_block(block.hash().to_string(), Some(0u8))
            .await
            .expect("We should have a GetBlock struct");

        assert_eq!(get_block, expected_result);
    }

    // Test negative heights: -1 should return block 10, -2 block 9, etc.
    for neg_height in (-10..=-1).rev() {
        // Convert negative height to corresponding index
        let index = (neg_height + (blocks.len() as i32)) as usize;

        let expected_result = GetBlockResponse::Raw(blocks[index].clone().into());

        let get_block = rpc
            .get_block(neg_height.to_string(), Some(0u8))
            .await
            .expect("We should have a GetBlock struct");

        assert_eq!(get_block, expected_result);
    }

    // Create empty note commitment tree information.
    let sapling = SaplingTrees { size: 0 };
    let orchard = OrchardTrees { size: 0 };
    let trees = GetBlockTrees {
        sapling,
        orchard,
        // These mainnet vector blocks are before Ironwood activation. The
        // NU6.3-active Ironwood tree case is covered by the focused test below.
        ironwood: None,
    };

    // Make height calls with verbosity=1 and check response
    let mut prev_block_info: Option<BlockInfo> = None;
    for (i, block) in blocks.iter().enumerate() {
        let get_block = rpc
            .get_block(i.to_string(), Some(1u8))
            .await
            .expect("We should have a GetBlock struct");

        let (
            expected_nonce,
            expected_final_sapling_root,
            expected_block_commitments,
            block_info,
            delta,
        ) = get_block_data(&read_state, block.clone(), i, prev_block_info).await;
        prev_block_info = block_info.clone();

        assert_eq!(
            get_block,
            GetBlockResponse::Object(Box::new(BlockObject {
                hash: block.hash(),
                confirmations: (blocks.len() - i).try_into().expect("valid i64"),
                height: Some(Height(i.try_into().expect("valid u32"))),
                time: Some(block.header.time.timestamp()),
                n_tx: block.transactions.len(),
                tx: block
                    .transactions
                    .iter()
                    .map(|tx| GetBlockTransaction::Hash(tx.hash()))
                    .collect(),
                trees,
                size: Some(block.zcash_serialized_size() as i64),
                version: Some(block.header.version),
                merkle_root: Some(block.header.merkle_root),
                block_commitments: Some(expected_block_commitments),
                final_sapling_root: Some(expected_final_sapling_root),
                final_orchard_root: None,
                nonce: Some(expected_nonce),
                bits: Some(block.header.difficulty_threshold),
                difficulty: Some(
                    block
                        .header
                        .difficulty_threshold
                        .relative_to_network(&Mainnet)
                ),
                previous_block_hash: Some(block.header.previous_block_hash),
                next_block_hash: blocks.get(i + 1).map(|b| b.hash()),
                solution: Some(block.header.solution),
                chain_supply: block_info
                    .as_ref()
                    .map(|d| GetBlockchainInfoBalance::chain_supply(*d.value_pools())),
                value_pools: block_info
                    .as_ref()
                    .map(|d| GetBlockchainInfoBalance::value_pools(*d.value_pools(), delta)),
                nsm_value_balance: expected_nsm_value_balance(i, &block_info, delta),
            }))
        );
    }

    // Make hash calls with verbosity=1 and check response
    let mut prev_block_info: Option<BlockInfo> = None;
    for (i, block) in blocks.iter().enumerate() {
        let get_block = rpc
            .get_block(blocks[i].hash().to_string(), Some(1u8))
            .await
            .expect("We should have a GetBlock struct");

        let (
            expected_nonce,
            expected_final_sapling_root,
            expected_block_commitments,
            block_info,
            delta,
        ) = get_block_data(&read_state, block.clone(), i, prev_block_info).await;
        prev_block_info = block_info.clone();

        assert_eq!(
            get_block,
            GetBlockResponse::Object(Box::new(BlockObject {
                hash: block.hash(),
                confirmations: (blocks.len() - i).try_into().expect("valid i64"),
                height: Some(Height(i.try_into().expect("valid u32"))),
                time: Some(block.header.time.timestamp()),
                n_tx: block.transactions.len(),
                tx: block
                    .transactions
                    .iter()
                    .map(|tx| GetBlockTransaction::Hash(tx.hash()))
                    .collect(),
                trees,
                size: Some(block.zcash_serialized_size() as i64),
                version: Some(block.header.version),
                merkle_root: Some(block.header.merkle_root),
                block_commitments: Some(expected_block_commitments),
                final_sapling_root: Some(expected_final_sapling_root),
                final_orchard_root: None,
                nonce: Some(expected_nonce),
                bits: Some(block.header.difficulty_threshold),
                difficulty: Some(
                    block
                        .header
                        .difficulty_threshold
                        .relative_to_network(&Mainnet)
                ),
                previous_block_hash: Some(block.header.previous_block_hash),
                next_block_hash: blocks.get(i + 1).map(|b| b.hash()),
                solution: Some(block.header.solution),
                chain_supply: block_info
                    .as_ref()
                    .map(|d| GetBlockchainInfoBalance::chain_supply(*d.value_pools())),
                nsm_value_balance: expected_nsm_value_balance(i, &block_info, delta),
                value_pools: block_info
                    .map(|d| GetBlockchainInfoBalance::value_pools(*d.value_pools(), delta)),
            }))
        );
    }

    // Make height calls with verbosity=2 and check response
    let mut prev_block_info: Option<BlockInfo> = None;
    for (i, block) in blocks.iter().enumerate() {
        let get_block = rpc
            .get_block(i.to_string(), Some(2u8))
            .await
            .expect("We should have a GetBlock struct");

        let (
            expected_nonce,
            expected_final_sapling_root,
            expected_block_commitments,
            block_info,
            delta,
        ) = get_block_data(&read_state, block.clone(), i, prev_block_info).await;
        prev_block_info = block_info.clone();

        // partially compare the expected and actual GetBlock structs
        if let GetBlockResponse::Object(obj) = &get_block {
            let BlockObject {
                hash,
                confirmations,
                height,
                time,
                n_tx,
                tx,
                trees: _,
                size,
                version,
                merkle_root,
                block_commitments,
                final_sapling_root,
                final_orchard_root,
                nonce,
                bits,
                difficulty,
                previous_block_hash,
                next_block_hash,
                solution,
                chain_supply,
                value_pools,
                nsm_value_balance,
            } = &**obj;
            assert_eq!(hash, &block.hash());
            assert_eq!(confirmations, &((blocks.len() - i) as i64));
            assert_eq!(height, &Some(Height(i.try_into().expect("valid u32"))));
            assert_eq!(time, &Some(block.header.time.timestamp()));
            assert_eq!(*n_tx, block.transactions.len());
            assert_eq!(size, &Some(block.zcash_serialized_size() as i64));
            assert_eq!(version, &Some(block.header.version));
            assert_eq!(merkle_root, &Some(block.header.merkle_root));
            assert_eq!(block_commitments, &Some(expected_block_commitments));
            assert_eq!(final_sapling_root, &Some(expected_final_sapling_root));
            assert_eq!(final_orchard_root, &None);
            assert_eq!(nonce, &Some(expected_nonce));
            assert_eq!(bits, &Some(block.header.difficulty_threshold));
            assert_eq!(
                difficulty,
                &Some(
                    block
                        .header
                        .difficulty_threshold
                        .relative_to_network(&Mainnet)
                )
            );
            assert_eq!(previous_block_hash, &Some(block.header.previous_block_hash));
            assert_eq!(next_block_hash, &blocks.get(i + 1).map(|b| b.hash()));
            assert_eq!(solution, &Some(block.header.solution));
            assert_eq!(
                *chain_supply,
                block_info
                    .as_ref()
                    .map(|d| GetBlockchainInfoBalance::chain_supply(*d.value_pools()))
            );
            assert_eq!(
                *nsm_value_balance,
                expected_nsm_value_balance(i, &block_info, delta)
            );
            assert_eq!(
                *value_pools,
                block_info.map(|d| GetBlockchainInfoBalance::value_pools(*d.value_pools(), delta))
            );

            for (actual_tx, expected_tx) in tx.iter().zip(block.transactions.iter()) {
                if let GetBlockTransaction::Object(boxed_transaction_object) = actual_tx {
                    let TransactionObject {
                        hex,
                        height,
                        confirmations,
                        ..
                    } = &**boxed_transaction_object; // Dereference the Box
                    assert_eq!(hex, &(*expected_tx).clone().into());
                    assert_eq!(height, &Some(i.try_into().expect("valid u32")));
                    assert_eq!(
                        confirmations,
                        &Some((blocks.len() - i).try_into().expect("valid i64"))
                    );
                }
            }
        } else {
            panic!("Expected GetBlock::Object");
        }
    }

    // Make hash calls with verbosity=2 and check response
    let mut prev_block_info: Option<BlockInfo> = None;
    for (i, block) in blocks.iter().enumerate() {
        let get_block = rpc
            .get_block(blocks[i].hash().to_string(), Some(2u8))
            .await
            .expect("We should have a GetBlock struct");

        let (
            expected_nonce,
            expected_final_sapling_root,
            expected_block_commitments,
            block_info,
            delta,
        ) = get_block_data(&read_state, block.clone(), i, prev_block_info).await;
        prev_block_info = block_info.clone();

        // partially compare the expected and actual GetBlock structs
        if let GetBlockResponse::Object(obj) = &get_block {
            let BlockObject {
                hash,
                confirmations,
                height,
                time,
                n_tx,
                tx,
                trees: _,
                size,
                version,
                merkle_root,
                block_commitments,
                final_sapling_root,
                final_orchard_root,
                nonce,
                bits,
                difficulty,
                previous_block_hash,
                next_block_hash,
                solution,
                chain_supply,
                value_pools,
                nsm_value_balance,
            } = &**obj;
            assert_eq!(hash, &block.hash());
            assert_eq!(confirmations, &((blocks.len() - i) as i64));
            assert_eq!(height, &Some(Height(i.try_into().expect("valid u32"))));
            assert_eq!(time, &Some(block.header.time.timestamp()));
            assert_eq!(*n_tx, block.transactions.len());
            assert_eq!(size, &Some(block.zcash_serialized_size() as i64));
            assert_eq!(version, &Some(block.header.version));
            assert_eq!(merkle_root, &Some(block.header.merkle_root));
            assert_eq!(block_commitments, &Some(expected_block_commitments));
            assert_eq!(final_sapling_root, &Some(expected_final_sapling_root));
            assert_eq!(final_orchard_root, &None);
            assert_eq!(nonce, &Some(expected_nonce));
            assert_eq!(bits, &Some(block.header.difficulty_threshold));
            assert_eq!(
                difficulty,
                &Some(
                    block
                        .header
                        .difficulty_threshold
                        .relative_to_network(&Mainnet)
                )
            );
            assert_eq!(previous_block_hash, &Some(block.header.previous_block_hash));
            assert_eq!(next_block_hash, &blocks.get(i + 1).map(|b| b.hash()));
            assert_eq!(solution, &Some(block.header.solution));
            assert_eq!(
                *chain_supply,
                block_info
                    .as_ref()
                    .map(|d| GetBlockchainInfoBalance::chain_supply(*d.value_pools()))
            );
            assert_eq!(
                *nsm_value_balance,
                expected_nsm_value_balance(i, &block_info, delta)
            );
            assert_eq!(
                *value_pools,
                block_info.map(|d| GetBlockchainInfoBalance::value_pools(*d.value_pools(), delta))
            );

            for (actual_tx, expected_tx) in tx.iter().zip(block.transactions.iter()) {
                if let GetBlockTransaction::Object(boxed_transaction_object) = actual_tx {
                    let TransactionObject {
                        hex,
                        height,
                        confirmations,
                        ..
                    } = &**boxed_transaction_object; // Dereference the Box
                    assert_eq!(hex, &(*expected_tx).clone().into());
                    assert_eq!(height, &Some(i.try_into().expect("valid u32")));
                    assert_eq!(
                        confirmations,
                        &Some((blocks.len() - i).try_into().expect("valid i64"))
                    );
                }
            }
        } else {
            panic!("Expected GetBlock::Object");
        }
    }

    // Make height calls with no verbosity (defaults to 1) and check response
    let mut prev_block_info: Option<BlockInfo> = None;
    for (i, block) in blocks.iter().enumerate() {
        let get_block = rpc
            .get_block(i.to_string(), None)
            .await
            .expect("We should have a GetBlock struct");

        let (
            expected_nonce,
            expected_final_sapling_root,
            expected_block_commitments,
            block_info,
            delta,
        ) = get_block_data(&read_state, block.clone(), i, prev_block_info).await;
        prev_block_info = block_info.clone();

        assert_eq!(
            get_block,
            GetBlockResponse::Object(Box::new(BlockObject {
                hash: block.hash(),
                confirmations: (blocks.len() - i).try_into().expect("valid i64"),
                height: Some(Height(i.try_into().expect("valid u32"))),
                time: Some(block.header.time.timestamp()),
                n_tx: block.transactions.len(),
                tx: block
                    .transactions
                    .iter()
                    .map(|tx| GetBlockTransaction::Hash(tx.hash()))
                    .collect(),
                trees,
                size: Some(block.zcash_serialized_size() as i64),
                version: Some(block.header.version),
                merkle_root: Some(block.header.merkle_root),
                block_commitments: Some(expected_block_commitments),
                final_sapling_root: Some(expected_final_sapling_root),
                final_orchard_root: None,
                nonce: Some(expected_nonce),
                bits: Some(block.header.difficulty_threshold),
                difficulty: Some(
                    block
                        .header
                        .difficulty_threshold
                        .relative_to_network(&Mainnet)
                ),
                previous_block_hash: Some(block.header.previous_block_hash),
                next_block_hash: blocks.get(i + 1).map(|b| b.hash()),
                solution: Some(block.header.solution),
                chain_supply: block_info
                    .as_ref()
                    .map(|d| GetBlockchainInfoBalance::chain_supply(*d.value_pools())),
                nsm_value_balance: expected_nsm_value_balance(i, &block_info, delta),
                value_pools: block_info
                    .map(|d| GetBlockchainInfoBalance::value_pools(*d.value_pools(), delta)),
            }))
        );
    }

    // Make hash calls with no verbosity (defaults to 1) and check response
    let mut prev_block_info: Option<BlockInfo> = None;
    for (i, block) in blocks.iter().enumerate() {
        let get_block = rpc
            .get_block(blocks[i].hash().to_string(), None)
            .await
            .expect("We should have a GetBlock struct");

        let (
            expected_nonce,
            expected_final_sapling_root,
            expected_block_commitments,
            block_info,
            delta,
        ) = get_block_data(&read_state, block.clone(), i, prev_block_info).await;
        prev_block_info = block_info.clone();

        assert_eq!(
            get_block,
            GetBlockResponse::Object(Box::new(BlockObject {
                hash: block.hash(),
                confirmations: (blocks.len() - i).try_into().expect("valid i64"),
                height: Some(Height(i.try_into().expect("valid u32"))),
                time: Some(block.header.time.timestamp()),
                n_tx: block.transactions.len(),
                tx: block
                    .transactions
                    .iter()
                    .map(|tx| GetBlockTransaction::Hash(tx.hash()))
                    .collect(),
                trees,
                size: Some(block.zcash_serialized_size() as i64),
                version: Some(block.header.version),
                merkle_root: Some(block.header.merkle_root),
                block_commitments: Some(expected_block_commitments),
                final_sapling_root: Some(expected_final_sapling_root),
                final_orchard_root: None,
                nonce: Some(expected_nonce),
                bits: Some(block.header.difficulty_threshold),
                difficulty: Some(
                    block
                        .header
                        .difficulty_threshold
                        .relative_to_network(&Mainnet)
                ),
                previous_block_hash: Some(block.header.previous_block_hash),
                next_block_hash: blocks.get(i + 1).map(|b| b.hash()),
                solution: Some(block.header.solution),
                chain_supply: block_info
                    .as_ref()
                    .map(|d| GetBlockchainInfoBalance::chain_supply(*d.value_pools())),
                nsm_value_balance: expected_nsm_value_balance(i, &block_info, delta),
                value_pools: block_info
                    .map(|d| GetBlockchainInfoBalance::value_pools(*d.value_pools(), delta)),
            }))
        );
    }

    mempool.expect_no_requests().await;

    // The queue task should continue without errors or panics
    let rpc_tx_queue_task_result = rpc_tx_queue.now_or_never();
    assert!(rpc_tx_queue_task_result.is_none());
}

/// A header read refused for lack of capacity reports a retryable error, not a missing
/// block. A block that is not in the best chain keeps the `zcashd` missing-block error.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_getblockheader_reports_read_capacity_refusal_as_retryable() {
    let _init_guard = zakura_test::init();

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool, 1),
        Buffer::new(state, 1),
        Buffer::new(read_state.clone(), 8),
        NoChainTip,
        rx,
    );

    for (state_error, code) in [
        (
            BoxError::from(zakura_node_services::block_memory::ReadMemoryExhausted),
            crate::server::error::LegacyCode::OutOfMemory,
        ),
        (
            BoxError::from(zakura_state::BlockHeaderNotFound {
                hash_or_height: Height(1).into(),
            }),
            crate::server::error::LegacyCode::InvalidParameter,
        ),
    ] {
        let rpc = rpc.clone();
        let header = tokio::spawn(async move { rpc.get_block_header("1".to_string(), None).await });
        read_state
            .expect_request(ReadRequest::BlockHeader(Height(1).into()))
            .await
            .respond(Err::<ReadResponse, _>(state_error));
        let error = header
            .await
            .expect("the RPC task does not panic")
            .expect_err("a failed header read fails the RPC");
        assert_eq!(error.code(), ErrorCode::from(code).code());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getblock_includes_empty_ironwood_tree_after_nu6_3_activation() {
    let _init_guard = zakura_test::init();

    let network = Parameters::build()
        .with_network_name("nu6_3_testnet")
        .expect("failed to set network name")
        .with_activation_heights(testnet::ConfiguredActivationHeights {
            nu6_3: Some(1),
            ..Default::default()
        })
        .expect("failed to set activation heights")
        .clear_funding_streams()
        .to_network()
        .expect("failed to build configured network");

    let block: Arc<Block> = zakura_test::vectors::CONTINUOUS_MAINNET_BLOCKS
        .get(&1)
        .expect("test vector should contain block 1")
        .zcash_deserialize_into()
        .expect("test block should deserialize");
    let hash = block.hash();
    let height = Height(1);
    let hash_or_height = HashOrHeight::from(height);
    let tx_hashes = block
        .transactions
        .iter()
        .map(|tx| tx.hash())
        .collect::<Vec<_>>();

    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, rpc_tx_queue) = mock_rpc(
        network,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 8),
        NoChainTip,
        rx,
    );

    let block_future =
        tokio::spawn(async move { rpc.get_block(height.0.to_string(), Some(1)).await });

    read_state
        .expect_request(ReadRequest::BlockHeader(hash_or_height))
        .await
        .respond(ReadResponse::BlockHeader {
            header: HeaderHandle::Shared(block.header.clone()),
            hash,
            height,
            next_block_hash: None,
        });

    // The header was requested by height, but follow-up reads must use its
    // resolved hash so a reorg cannot substitute another block at this height.
    read_state
        .expect_request(ReadRequest::SaplingTree(hash.into()))
        .await
        .respond(ReadResponse::SaplingTree(Some(Arc::new(
            zakura_chain::sapling::tree::NoteCommitmentTree::default(),
        ))));

    read_state
        .expect_request(ReadRequest::Depth(hash))
        .await
        .respond(ReadResponse::Depth(Some(0)));

    read_state
        .expect_request(ReadRequest::TransactionIdsForBlock(hash.into()))
        .await
        .respond(ReadResponse::TransactionIdsForBlock(Some(Arc::from(
            tx_hashes.into_boxed_slice(),
        ))));

    read_state
        .expect_request(ReadRequest::OrchardTree(hash.into()))
        .await
        .respond(ReadResponse::OrchardTree(Some(Arc::new(
            zakura_chain::orchard::tree::NoteCommitmentTree::default(),
        ))));

    read_state
        .expect_request(ReadRequest::IronwoodTree(hash.into()))
        .await
        .respond(ReadResponse::IronwoodTree(Some(Arc::new(
            zakura_chain::ironwood::tree::NoteCommitmentTree::default(),
        ))));

    read_state
        .expect_request(ReadRequest::BlockInfo(
            block.header.previous_block_hash.into(),
        ))
        .await
        .respond(ReadResponse::BlockInfo(Some(BlockInfo::default())));

    read_state
        .expect_request(ReadRequest::BlockInfo(hash.into()))
        .await
        .respond(ReadResponse::BlockInfo(Some(BlockInfo::new(
            Default::default(),
            block.zcash_serialized_size() as u32,
        ))));

    let get_block = block_future
        .await
        .expect("block future should not panic")
        .expect("NU6.3 getblock should succeed");
    let GetBlockResponse::Object(block) = get_block else {
        panic!("expected a verbose getblock object");
    };

    assert_eq!(block.trees.ironwood(), Some(0));

    let json = serde_json::to_value(block).expect("getblock object should serialize");
    assert_eq!(json["trees"]["ironwood"]["size"], 0);

    mempool.expect_no_requests().await;
    read_state.expect_no_requests().await;

    let rpc_tx_queue_task_result = rpc_tx_queue.now_or_never();
    assert!(rpc_tx_queue_task_result.is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getblock_parse_error() {
    let _init_guard = zakura_test::init();

    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    // Init RPC
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx,
    );

    // Make sure we get an error if Zebra can't parse the block height.
    assert!(rpc
        .get_block("not parsable as height".to_string(), Some(0u8))
        .await
        .is_err());

    assert!(rpc
        .get_block("not parsable as height".to_string(), Some(1u8))
        .await
        .is_err());

    assert!(rpc
        .get_block("not parsable as height".to_string(), None)
        .await
        .is_err());

    mempool.expect_no_requests().await;
    read_state.expect_no_requests().await;

    // The queue task should continue without errors or panics
    let rpc_tx_queue_task_result = rpc_tx_queue.now_or_never();
    assert!(rpc_tx_queue_task_result.is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getblock_missing_error() {
    let _init_guard = zakura_test::init();

    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx,
    );

    // Make sure Zebra returns the correct error code `-8` for missing blocks
    // https://github.com/zcash/lightwalletd/blob/v0.4.16/common/common.go#L287-L290
    let block_future = tokio::spawn(async move { rpc.get_block("0".to_string(), Some(0u8)).await });

    // Make the mock service respond with no block
    let response_handler = read_state
        .expect_request(zakura_state::ReadRequest::RawBlock(Height(0).into()))
        .await;
    response_handler.respond(zakura_state::ReadResponse::RawBlock(None));

    let block_response = block_future.await.expect("block future should not panic");
    let block_response =
        block_response.expect_err("unexpected success from missing block state response");
    assert_eq!(block_response.code(), ErrorCode::ServerError(-8).code());

    // Now check the error string the way `lightwalletd` checks it
    assert_eq!(
        serde_json::to_string(&block_response)
            .expect("unexpected error serializing JSON error")
            .split(':')
            .nth(1)
            .expect("unexpectedly low number of error fields")
            .split(',')
            .next(),
        Some("-8")
    );

    mempool.expect_no_requests().await;
    read_state.expect_no_requests().await;

    // The queue task should continue without errors or panics
    let rpc_tx_queue_task_result = rpc_tx_queue.now_or_never();
    assert!(rpc_tx_queue_task_result.is_none());
}

/// Verbose `getblockheader` must preserve the typed historical-tree error from state.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_getblockheader_preserves_historical_tree_error() {
    let _init_guard = zakura_test::init();
    let block: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
        .zcash_deserialize_into()
        .unwrap();
    let hash = block.hash();
    let height = Height(0);
    let last_checkpoint = Height(3_418_406);

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool, 1),
        Buffer::new(state, 1),
        Buffer::new(read_state.clone(), 2),
        NoChainTip,
        rx,
    );

    let header_future =
        tokio::spawn(async move { rpc.get_block_header(height.0.to_string(), Some(true)).await });

    read_state
        .expect_request(ReadRequest::BlockHeader(height.into()))
        .await
        .respond(ReadResponse::BlockHeader {
            header: HeaderHandle::Shared(block.header.clone()),
            hash,
            height,
            next_block_hash: None,
        });
    read_state
        .expect_request(ReadRequest::SaplingTree(hash.into()))
        .await
        .respond_error(Box::new(zakura_state::HistoricalTreeUnavailable {
            hash_or_height: hash.into(),
            last_checkpoint,
        }));

    let error = header_future
        .await
        .expect("getblockheader future should not panic")
        .expect_err("an absent historical tree must fail getblockheader");
    assert!(error.message().contains("historical note commitment tree"));
    assert!(!error.message().contains("missing Sapling tree"));

    read_state.expect_no_requests().await;
    assert!(rpc_tx_queue.now_or_never().is_none());
}

/// Verbose `getblock` must serve a pre-activation block from the empty frontier.
///
/// Below a pool's activation height the note commitment tree is the consensus-defined empty
/// frontier, so a fast-synced node's absent per-height tree is not missing history: the read
/// handler answers with the empty tree rather than the archive-mode error, exactly as a
/// legacy node answers from its backward tree search. This pins the reported values, because
/// the claim this behaviour rests on is equivalence with a legacy node, not merely "no error".
#[tokio::test(flavor = "multi_thread")]
async fn rpc_getblock_serves_pre_activation_empty_trees() {
    let _init_guard = zakura_test::init();
    let block: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
        .zcash_deserialize_into()
        .unwrap();
    let hash = block.hash();
    let height = Height(0);
    let tx_hashes = block
        .transactions
        .iter()
        .map(|transaction| transaction.hash())
        .collect::<Vec<_>>();

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool, 1),
        Buffer::new(state, 1),
        Buffer::new(read_state.clone(), 8),
        NoChainTip,
        rx,
    );

    let block_future =
        tokio::spawn(async move { rpc.get_block(height.0.to_string(), Some(1)).await });

    read_state
        .expect_request(ReadRequest::BlockHeader(height.into()))
        .await
        .respond(ReadResponse::BlockHeader {
            header: HeaderHandle::Shared(block.header.clone()),
            hash,
            height,
            next_block_hash: None,
        });
    // Genesis is below Sapling and NU5 activation, so both reads resolve to the empty frontier
    // on a fast-synced node instead of returning the absent-band error.
    read_state
        .expect_request(ReadRequest::SaplingTree(hash.into()))
        .await
        .respond(ReadResponse::SaplingTree(Some(Arc::new(
            zakura_chain::sapling::tree::NoteCommitmentTree::default(),
        ))));
    read_state
        .expect_request(ReadRequest::Depth(hash))
        .await
        .respond(ReadResponse::Depth(Some(0)));
    read_state
        .expect_request(ReadRequest::TransactionIdsForBlock(hash.into()))
        .await
        .respond(ReadResponse::TransactionIdsForBlock(Some(Arc::from(
            tx_hashes.into_boxed_slice(),
        ))));
    read_state
        .expect_request(ReadRequest::OrchardTree(hash.into()))
        .await
        .respond(ReadResponse::OrchardTree(Some(Arc::new(
            zakura_chain::orchard::tree::NoteCommitmentTree::default(),
        ))));
    read_state
        .expect_request(ReadRequest::BlockInfo(
            block.header.previous_block_hash.into(),
        ))
        .await
        .respond(ReadResponse::BlockInfo(None));
    read_state
        .expect_request(ReadRequest::BlockInfo(hash.into()))
        .await
        .respond(ReadResponse::BlockInfo(None));

    let response = block_future
        .await
        .expect("getblock future should not panic")
        .expect("a pre-activation block is served, not reported as missing history");

    let GetBlockResponse::Object(block_object) = response else {
        panic!("verbosity 1 returns a block object");
    };

    let trees = block_object.trees;
    assert_eq!(
        trees.sapling(),
        0,
        "an empty Sapling frontier has no commitments"
    );
    assert_eq!(
        trees.orchard(),
        0,
        "an empty Orchard frontier has no commitments"
    );
    // NU5 is inactive at genesis, so `getblock` omits the final Orchard root entirely rather
    // than reporting the empty tree's root.
    assert_eq!(block_object.final_orchard_root, None);

    read_state.expect_no_requests().await;
    assert!(rpc_tx_queue.now_or_never().is_none());
}

/// Returns block balances with an NSM value balance of `nsm_zat` zatoshis.
fn block_info_with_nsm(nsm_zat: i64) -> BlockInfo {
    let mut value_pools = ValueBalance::zero();
    value_pools.set_nsm_value_balance_amount(Amount::try_from(nsm_zat).expect("valid amount"));
    BlockInfo::new(value_pools, 0)
}

/// Calls verbose `getblock` for `block` on Mainnet, with a mock state that reports it at `height`
/// in the best chain, and the parent and block balances as `prev_block_info` and `block_info`.
async fn getblock_with_block_info(
    block: Arc<Block>,
    height: Height,
    prev_block_info: Option<BlockInfo>,
    block_info: BlockInfo,
) -> BlockObject {
    let hash = block.hash();
    let tx_hashes = block
        .transactions
        .iter()
        .map(|transaction| transaction.hash())
        .collect::<Vec<_>>();

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool, 1),
        Buffer::new(state, 1),
        Buffer::new(read_state.clone(), 8),
        NoChainTip,
        rx,
    );

    let block_future = tokio::spawn(async move { rpc.get_block(hash.to_string(), Some(1)).await });

    read_state
        .expect_request(ReadRequest::BlockHeader(hash.into()))
        .await
        .respond(ReadResponse::BlockHeader {
            header: HeaderHandle::Shared(block.header.clone()),
            hash,
            height,
            next_block_hash: None,
        });
    read_state
        .expect_request(ReadRequest::SaplingTree(hash.into()))
        .await
        .respond(ReadResponse::SaplingTree(Some(Arc::new(
            zakura_chain::sapling::tree::NoteCommitmentTree::default(),
        ))));
    read_state
        .expect_request(ReadRequest::Depth(hash))
        .await
        .respond(ReadResponse::Depth(Some(0)));
    read_state
        .expect_request(ReadRequest::TransactionIdsForBlock(hash.into()))
        .await
        .respond(ReadResponse::TransactionIdsForBlock(Some(Arc::from(
            tx_hashes.into_boxed_slice(),
        ))));
    read_state
        .expect_request(ReadRequest::OrchardTree(hash.into()))
        .await
        .respond(ReadResponse::OrchardTree(Some(Arc::new(
            zakura_chain::orchard::tree::NoteCommitmentTree::default(),
        ))));
    if NetworkUpgrade::Nu6_3
        .activation_height(&Mainnet)
        .is_some_and(|activation_height| height >= activation_height)
    {
        read_state
            .expect_request(ReadRequest::IronwoodTree(hash.into()))
            .await
            .respond(ReadResponse::IronwoodTree(Some(Arc::new(
                zakura_chain::ironwood::tree::NoteCommitmentTree::default(),
            ))));
    }
    read_state
        .expect_request(ReadRequest::BlockInfo(
            block.header.previous_block_hash.into(),
        ))
        .await
        .respond(ReadResponse::BlockInfo(prev_block_info));
    read_state
        .expect_request(ReadRequest::BlockInfo(hash.into()))
        .await
        .respond(ReadResponse::BlockInfo(Some(block_info)));

    let response = block_future
        .await
        .expect("getblock future should not panic")
        .expect("getblock should succeed");
    let GetBlockResponse::Object(block_object) = response else {
        panic!("verbosity 1 returns a block object");
    };
    *block_object
}

/// The NSM value balance is monitored from the block before NU7 activation, also when it is zero.
#[test]
fn nsm_value_balance_is_monitored_from_the_block_before_nu7_activation() {
    let nu7 = NetworkUpgrade::Nu7
        .activation_height(&Mainnet)
        .expect("NU7 is scheduled");
    let monitored = |height: Height| {
        GetBlockchainInfoBalance::nsm(&Mainnet, height, Amount::zero(), None).monitored()
    };

    assert!(!monitored((nu7 - 2).expect("valid height")));
    assert!(monitored((nu7 - 1).expect("valid height")));
    assert!(monitored(nu7));
}

/// Verbose `getblock` reports the NSM value balance and the block's change to it, and omits the
/// change when the parent's balances are missing.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_getblock_reports_nsm_value_balance_changes() {
    let _init_guard = zakura_test::init();

    let block: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_1_BYTES
        .zcash_deserialize_into()
        .unwrap();
    let nu7 = NetworkUpgrade::Nu7
        .activation_height(&Mainnet)
        .expect("NU7 is scheduled");
    let initial = 36_858_445_520;

    // (height, parent NSM, block NSM, expected change), in zatoshis.
    let cases = [
        // ZIP 237 sets the balance after the block before NU7 activation to the initial balance.
        (
            (nu7 - 1).expect("valid height"),
            Some(0),
            initial,
            Some(initial),
        ),
        // The NU7 activation block's change is its own, not the initial balance.
        (nu7, Some(initial), initial - 12_500_000, Some(-12_500_000)),
        // A parent missing after a reorg leaves the change unknown.
        (Height(1), None, 200, None),
    ];

    for (height, parent_nsm, nsm, change) in cases {
        let obj = getblock_with_block_info(
            block.clone(),
            height,
            parent_nsm.map(block_info_with_nsm),
            block_info_with_nsm(nsm),
        )
        .await;

        let nsm_balance = obj
            .nsm_value_balance()
            .as_ref()
            .expect("has the NSM balance");
        assert_eq!(nsm_balance.chain_value_zat().zatoshis(), nsm);
        assert_eq!(nsm_balance.value_delta_zat().map(|d| d.zatoshis()), change);
        assert!(obj
            .value_pools()
            .as_ref()
            .expect("has value pools")
            .iter()
            .all(|pool| pool.value_delta_zat().is_none() == change.is_none()));
    }
}

/// Verbose `getblock` must preserve the typed Orchard-tree error from state.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_getblock_preserves_historical_tree_error() {
    let _init_guard = zakura_test::init();
    let block: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
        .zcash_deserialize_into()
        .unwrap();
    let hash = block.hash();
    let height = Height(0);
    let last_checkpoint = Height(3_418_406);
    let tx_hashes = block
        .transactions
        .iter()
        .map(|transaction| transaction.hash())
        .collect::<Vec<_>>();

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool, 1),
        Buffer::new(state, 1),
        Buffer::new(read_state.clone(), 8),
        NoChainTip,
        rx,
    );

    let block_future =
        tokio::spawn(async move { rpc.get_block(height.0.to_string(), Some(1)).await });

    read_state
        .expect_request(ReadRequest::BlockHeader(height.into()))
        .await
        .respond(ReadResponse::BlockHeader {
            header: HeaderHandle::Shared(block.header.clone()),
            hash,
            height,
            next_block_hash: None,
        });
    read_state
        .expect_request(ReadRequest::SaplingTree(hash.into()))
        .await
        .respond(ReadResponse::SaplingTree(Some(Arc::new(
            zakura_chain::sapling::tree::NoteCommitmentTree::default(),
        ))));
    read_state
        .expect_request(ReadRequest::Depth(hash))
        .await
        .respond(ReadResponse::Depth(Some(0)));
    read_state
        .expect_request(ReadRequest::TransactionIdsForBlock(hash.into()))
        .await
        .respond(ReadResponse::TransactionIdsForBlock(Some(Arc::from(
            tx_hashes.into_boxed_slice(),
        ))));
    let orchard_response = read_state
        .expect_request(ReadRequest::OrchardTree(hash.into()))
        .await;
    // Receive concurrent requests before returning the error, which can cancel them.
    read_state
        .expect_request(ReadRequest::BlockInfo(
            block.header.previous_block_hash.into(),
        ))
        .await
        .respond(ReadResponse::BlockInfo(None));
    read_state
        .expect_request(ReadRequest::BlockInfo(hash.into()))
        .await
        .respond(ReadResponse::BlockInfo(None));

    orchard_response.respond_error(Box::new(zakura_state::HistoricalTreeUnavailable {
        hash_or_height: hash.into(),
        last_checkpoint,
    }));

    let error = block_future
        .await
        .expect("getblock future should not panic")
        .expect_err("an absent historical tree must fail getblock");
    assert!(error.message().contains("historical note commitment tree"));
    assert!(!error.message().contains("missing Orchard tree"));

    read_state.expect_no_requests().await;
    assert!(rpc_tx_queue.now_or_never().is_none());
}

/// A `z_gettreestate` inside a fast-synced node's absent band must fail loudly.
///
/// Before this, an absent per-height tree became a JSON `null` treestate. Clients following
/// the lightwalletd contract read that as the *empty* tree and derive a wallet birthday anchor
/// asserting an empty commitment tree deep in the chain, with no error at the point of
/// corruption. The read handler now returns [`zakura_state::HistoricalTreeUnavailable`], which
/// the RPC surfaces as an error.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_z_get_treestate_absent_band_is_an_error() {
    let _init_guard = zakura_test::init();

    let block: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
        .zcash_deserialize_into()
        .unwrap();
    let block_hash = block.hash();

    // Sapling is active here and NU5 is not, so the Sapling tree is the only tree requested.
    let height = Height(1_000_000);
    let last_checkpoint = Height(3_418_406);

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx,
    );

    let treestate_future =
        tokio::spawn(async move { rpc.z_get_treestate(height.0.to_string()).await });

    read_state
        .expect_request(ReadRequest::BlockHeader(height.into()))
        .await
        .respond(ReadResponse::BlockHeader {
            header: HeaderHandle::Shared(block.header.clone()),
            hash: block_hash,
            height,
            next_block_hash: None,
        });

    read_state
        .expect_request(ReadRequest::SaplingTree(block_hash.into()))
        .await
        .respond_error(Box::new(zakura_state::HistoricalTreeUnavailable {
            hash_or_height: block_hash.into(),
            last_checkpoint,
        }));

    let treestate_response = treestate_future
        .await
        .expect("treestate future should not panic")
        .expect_err("an absent-band treestate must be an error, not a null treestate");

    assert_eq!(treestate_response.code(), ErrorCode::ServerError(-1).code());
    assert!(
        treestate_response.message().contains("fast-synced"),
        "the error must name the cause, got: {}",
        treestate_response.message()
    );

    read_state.expect_no_requests().await;

    let rpc_tx_queue_task_result = rpc_tx_queue.now_or_never();
    assert!(rpc_tx_queue_task_result.is_none());
}

/// A pruned node must serve `z_gettreestate` below its prune height.
///
/// Pruning removes the block bodies. It keeps the headers, the hash index and the note
/// commitment trees. Thus a pruned node must give the same treestate as an archive node. A
/// wallet server asks for the treestate at the wallet birthday. This height is usually much
/// lower than the prune height.
///
/// In this test, the checkpoint commits do not keep the bodies of the old blocks.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_z_get_treestate_serves_pruned_heights() {
    let _init_guard = zakura_test::init();

    // Sapling activates at height 2. Thus most test heights have a Sapling tree.
    let network = Parameters::build()
        .with_activation_heights(testnet::ConfiguredActivationHeights {
            sapling: Some(2),
            nu5: Some(11),
            ..Default::default()
        })
        .expect("failed to set activation heights")
        .clear_funding_streams()
        .with_network_name("pruned_treestate_testnet")
        .expect("failed to set network name")
        .to_network()
        .expect("failed to build configured network");

    let blocks: Vec<Arc<Block>> = network
        .blockchain_iter()
        .map(|(_, block_bytes)| block_bytes.zcash_deserialize_into().unwrap())
        .collect();
    let tip_height = Height(u32::try_from(blocks.len() - 1).expect("test chain fits in a u32"));

    // In pruned mode, a checkpoint commit does not keep the bodies of blocks below
    // `max_checkpoint_height - tx_retention + 1`. This value puts that height at the test chain
    // tip.
    let max_checkpoint_height =
        Height(zakura_state::PruningConfig::default().tx_retention + tip_height.0 - 1);
    let (pruned_read_state, pruned_tip) =
        pruned_state(&network, &blocks, max_checkpoint_height).await;

    assert_pruned_node_serves_archive_treestates(&network, &blocks, pruned_read_state, pruned_tip)
        .await;
}

/// A pruned node must serve the Orchard treestate below its prune height.
///
/// In this test, the node first keeps all the block bodies. Then the pruning batch deletes them.
/// Online pruning and offline pruning write the same batch.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_z_get_treestate_serves_pruned_orchard_heights() {
    let _init_guard = zakura_test::init();

    // NU5 activates below the tip of this chain, and the blocks after NU5 have Orchard note
    // commitments.
    let chain = zakura_state::VctFastSyncedChain::generate();
    let network = chain.network().clone();
    let tip_height = chain.handoff_height();
    let blocks: Vec<Arc<Block>> = (0..=tip_height.0)
        .map(|height| chain.block(Height(height)))
        .collect();

    // The tip is below the retention window. Thus the commits keep all the block bodies.
    let (pruned_read_state, pruned_tip) = pruned_state(&network, &blocks, tip_height).await;

    // Delete the bodies from height 1 to the height below the tip.
    let db = pruned_read_state.db();
    let mut batch = zakura_state::DiskWriteBatch::new();
    batch.prepare_prune_batch(db, Height(1), tip_height);
    db.write_batch(batch).expect("the pruning batch writes");

    let treestates = assert_pruned_node_serves_archive_treestates(
        &network,
        &blocks,
        pruned_read_state,
        pruned_tip,
    )
    .await;

    assert!(
        treestates.iter().any(|treestate| treestate
            .orchard()
            .commitments()
            .final_state()
            .is_some()),
        "the test chain must have Orchard trees below the prune height"
    );
}

/// Commits `blocks` to a new state service in pruned storage mode.
///
/// Returns the read service and the chain tip of the new state.
async fn pruned_state(
    network: &Network,
    blocks: &[Arc<Block>],
    max_checkpoint_height: Height,
) -> (ReadStateService, zakura_state::LatestChainTip) {
    let config = zakura_state::Config {
        storage_mode: zakura_state::StorageMode::Pruned(zakura_state::PruningConfig::default()),
        ..zakura_state::Config::ephemeral()
    };
    let zakura_state::InitializedState {
        state,
        read_state,
        latest_chain_tip,
        ..
    } = zakura_state::init(config, network, max_checkpoint_height, 0)
        .await
        .expect("ephemeral state initialization succeeds");
    let state = Buffer::new(state, 1);

    for block in blocks {
        state
            .clone()
            .oneshot(zakura_state::Request::CommitCheckpointVerifiedBlock(
                block.clone().into(),
            ))
            .await
            .expect("test chain blocks are valid");
    }

    (read_state, latest_chain_tip)
}

/// Makes sure that a pruned node gives the same treestates as an archive node with `blocks`.
///
/// The pruned node must not have the bodies from height 1 to the height below the tip. The
/// function examines these heights by height and by hash, and returns the archive treestates.
async fn assert_pruned_node_serves_archive_treestates(
    network: &Network,
    blocks: &[Arc<Block>],
    pruned_read_state: ReadStateService,
    pruned_tip: zakura_state::LatestChainTip,
) -> Vec<GetTreestateResponse> {
    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    // Create an archive state service.
    let (_, archive_read_state, archive_tip, _) =
        zakura_state::populated_state(blocks.to_vec(), network).await;

    // Make one RPC handler for each state service.
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (archive_rpc, archive_rpc_tx_queue) = mock_rpc(
        network.clone(),
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(archive_read_state, 1),
        archive_tip,
        rx.clone(),
    );
    let (pruned_rpc, pruned_rpc_tx_queue) = mock_rpc(
        network.clone(),
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(pruned_read_state.clone(), 1),
        pruned_tip,
        rx,
    );

    let mut treestates = Vec::new();

    // Genesis and the tip keep their bodies. Thus examine only the heights between them.
    for (i, block) in blocks.iter().enumerate().take(blocks.len() - 1).skip(1) {
        let hash = block.hash();
        let height = Height(u32::try_from(i).expect("test chain fits in a u32"));

        let zakura_state::ReadResponse::Block(pruned_block) = pruned_read_state
            .clone()
            .oneshot(zakura_state::ReadRequest::Block(height.into()))
            .await
            .expect("block read succeeds")
        else {
            panic!("unexpected response to Block request")
        };
        assert!(
            pruned_block.is_none(),
            "the pruned node must not have the body at height {height:?}"
        );

        for hash_or_height in [HashOrHeight::from(height), hash.into()] {
            let expected_result = archive_rpc
                .z_get_treestate(hash_or_height.to_string())
                .await
                .expect("an archive node has the treestate");

            let treestate = pruned_rpc
                .z_get_treestate(hash_or_height.to_string())
                .await
                .expect("a pruned node keeps the treestate below the prune height");

            assert_eq!(treestate, expected_result);
            treestates.push(expected_result);
        }
    }

    mempool.expect_no_requests().await;
    state.expect_no_requests().await;

    // The queue tasks must continue to run without errors or panics.
    assert!(archive_rpc_tx_queue.now_or_never().is_none());
    assert!(pruned_rpc_tx_queue.now_or_never().is_none());

    treestates
}

/// A `z_gettreestate` for a block that is not in the best chain must return `-8`.
///
/// The header read returns [`zakura_state::BlockHeaderNotFound`] for this block. The RPC maps
/// only this error to `InvalidParameter`, as `zcashd` does.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_z_get_treestate_missing_block_is_invalid_parameter() {
    let _init_guard = zakura_test::init();

    let height = Height(1_000_000);

    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx,
    );

    let treestate_future =
        tokio::spawn(async move { rpc.z_get_treestate(height.0.to_string()).await });

    read_state
        .expect_request(ReadRequest::BlockHeader(height.into()))
        .await
        .respond_error(Box::new(zakura_state::BlockHeaderNotFound {
            hash_or_height: height.into(),
        }));

    let treestate_response = treestate_future
        .await
        .expect("treestate future should not panic")
        .expect_err("a missing block must be an error");

    assert_eq!(treestate_response.code(), ErrorCode::ServerError(-8).code());
    assert_eq!(
        treestate_response.message(),
        "the requested block is not in the main chain"
    );

    mempool.expect_no_requests().await;
    state.expect_no_requests().await;
    read_state.expect_no_requests().await;

    // The queue task must continue to run without errors or panics.
    assert!(rpc_tx_queue.now_or_never().is_none());
}

/// A `z_gettreestate` must not report a failure of the state service as a missing block.
///
/// Only [`zakura_state::BlockHeaderNotFound`] tells that the block is missing. All other errors
/// from the header read are failures of the state service. The RPC returns them as `-1` with
/// the original message. Thus the client knows that it can try the request again.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_z_get_treestate_state_failure_is_misc_error() {
    let _init_guard = zakura_test::init();

    let height = Height(1_000_000);

    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx.clone(),
    );

    // The state service returns an error that is not `BlockHeaderNotFound`.
    let treestate_future =
        tokio::spawn(async move { rpc.z_get_treestate(height.0.to_string()).await });

    read_state
        .expect_request(ReadRequest::BlockHeader(height.into()))
        .await
        .respond_error(BoxError::from("state read failed"));

    let treestate_response = treestate_future
        .await
        .expect("treestate future should not panic")
        .expect_err("a failed state read must be an error");

    assert_eq!(treestate_response.code(), ErrorCode::ServerError(-1).code());
    assert_eq!(treestate_response.message(), "state read failed");

    // The buffer worker of the state service is closed, thus the request does not get to the
    // state service.
    let closed_read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (closed_read_state, worker) = Buffer::pair(closed_read_state, 1);
    drop(worker);

    let (closed_rpc, closed_rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        closed_read_state,
        NoChainTip,
        rx,
    );

    let treestate_response = closed_rpc
        .z_get_treestate(height.0.to_string())
        .await
        .expect_err("a closed state service must be an error");

    assert_eq!(treestate_response.code(), ErrorCode::ServerError(-1).code());
    assert_eq!(
        treestate_response.message(),
        "buffer's worker closed unexpectedly"
    );

    mempool.expect_no_requests().await;
    state.expect_no_requests().await;
    read_state.expect_no_requests().await;

    // The queue tasks must continue to run without errors or panics.
    assert!(rpc_tx_queue.now_or_never().is_none());
    assert!(closed_rpc_tx_queue.now_or_never().is_none());
}

/// A `getblockheader` for a block that is not in the best chain must return the `zcashd` codes.
///
/// The header read returns [`zakura_state::BlockHeaderNotFound`] for this block. The RPC maps
/// only this error to a not-found code: `-5` for a hash and `-8` for a height.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_get_block_header_missing_block_is_not_found() {
    let _init_guard = zakura_test::init();

    let hash = Hash([0x01; 32]);
    let height = Height(1_000_000);

    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx,
    );

    for (parameter, hash_or_height, expected_code) in [
        (hash.to_string(), HashOrHeight::from(hash), -5),
        (height.0.to_string(), HashOrHeight::from(height), -8),
    ] {
        let header_rpc = rpc.clone();
        let header_future =
            tokio::spawn(async move { header_rpc.get_block_header(parameter, Some(true)).await });

        read_state
            .expect_request(ReadRequest::BlockHeader(hash_or_height))
            .await
            .respond_error(Box::new(zakura_state::BlockHeaderNotFound {
                hash_or_height,
            }));

        let header_response = header_future
            .await
            .expect("block header future should not panic")
            .expect_err("a missing block must be an error");

        assert_eq!(
            header_response.code(),
            ErrorCode::ServerError(expected_code).code()
        );
        assert_eq!(header_response.message(), "block height not in best chain");
    }

    mempool.expect_no_requests().await;
    state.expect_no_requests().await;
    read_state.expect_no_requests().await;

    // The queue task must continue to run without errors or panics.
    assert!(rpc_tx_queue.now_or_never().is_none());
}

/// A `getblockheader` must not report a failure of the state service as a missing block.
///
/// Only [`zakura_state::BlockHeaderNotFound`] tells that the block is missing. All other errors
/// from the header read are failures of the state service. The RPC returns them as `-1` with
/// the original message. Thus the client knows that it can try the request again.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_get_block_header_state_failure_is_misc_error() {
    let _init_guard = zakura_test::init();

    let height = Height(1_000_000);

    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx.clone(),
    );

    // The state service returns an error that is not `BlockHeaderNotFound`.
    let header_future =
        tokio::spawn(async move { rpc.get_block_header(height.0.to_string(), Some(true)).await });

    read_state
        .expect_request(ReadRequest::BlockHeader(height.into()))
        .await
        .respond_error(BoxError::from("state read failed"));

    let header_response = header_future
        .await
        .expect("block header future should not panic")
        .expect_err("a failed state read must be an error");

    assert_eq!(header_response.code(), ErrorCode::ServerError(-1).code());
    assert_eq!(header_response.message(), "state read failed");

    // The buffer worker of the state service is closed, thus the request does not get to the
    // state service.
    let closed_read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (closed_read_state, worker) = Buffer::pair(closed_read_state, 1);
    drop(worker);

    let (closed_rpc, closed_rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        closed_read_state,
        NoChainTip,
        rx,
    );

    let header_response = closed_rpc
        .get_block_header(height.0.to_string(), Some(true))
        .await
        .expect_err("a closed state service must be an error");

    assert_eq!(header_response.code(), ErrorCode::ServerError(-1).code());
    assert_eq!(
        header_response.message(),
        "buffer's worker closed unexpectedly"
    );

    mempool.expect_no_requests().await;
    state.expect_no_requests().await;
    read_state.expect_no_requests().await;

    // The queue tasks must continue to run without errors or panics.
    assert!(rpc_tx_queue.now_or_never().is_none());
    assert!(closed_rpc_tx_queue.now_or_never().is_none());
}

/// A `getblock` must not report a failure of the state service as a missing block.
///
/// With verbosity 1 or 2, `getblock` reads the header through `getblockheader`. Thus a state
/// error that is not [`zakura_state::BlockHeaderNotFound`] must give `-1` with the original
/// message, and a missing block must give `-5` for a hash.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_get_block_state_failure_is_misc_error() {
    let _init_guard = zakura_test::init();

    let hash = Hash([0x01; 32]);

    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx,
    );

    for verbosity in [1, 2] {
        // The state service returns an error that is not `BlockHeaderNotFound`.
        let block_rpc = rpc.clone();
        let block_future =
            tokio::spawn(
                async move { block_rpc.get_block(hash.to_string(), Some(verbosity)).await },
            );

        read_state
            .expect_request(ReadRequest::BlockHeader(hash.into()))
            .await
            .respond_error(BoxError::from("state read failed"));

        let block_response = block_future
            .await
            .expect("block future should not panic")
            .expect_err("a failed state read must be an error");

        assert_eq!(block_response.code(), ErrorCode::ServerError(-1).code());
        assert_eq!(block_response.message(), "state read failed");

        // The state service returns `BlockHeaderNotFound`.
        let block_rpc = rpc.clone();
        let block_future =
            tokio::spawn(
                async move { block_rpc.get_block(hash.to_string(), Some(verbosity)).await },
            );

        read_state
            .expect_request(ReadRequest::BlockHeader(hash.into()))
            .await
            .respond_error(Box::new(zakura_state::BlockHeaderNotFound {
                hash_or_height: hash.into(),
            }));

        let block_response = block_future
            .await
            .expect("block future should not panic")
            .expect_err("a missing block must be an error");

        assert_eq!(block_response.code(), ErrorCode::ServerError(-5).code());
        assert_eq!(block_response.message(), "block height not in best chain");
    }

    mempool.expect_no_requests().await;
    state.expect_no_requests().await;
    read_state.expect_no_requests().await;

    // The queue task must continue to run without errors or panics.
    assert!(rpc_tx_queue.now_or_never().is_none());
}

/// A `z_getsubtreesbyindex` inside a fast-synced node's absent band must fail loudly.
///
/// The subtree read path returns an empty list when the starting index is absent, which is
/// indistinguishable from "this chain has no subtrees there". A client seeds nothing and fails
/// later without a clear cause, so the read handler returns
/// [`zakura_state::HistoricalSubtreeUnavailable`] instead.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_z_get_subtrees_by_index_absent_band_is_an_error() {
    let _init_guard = zakura_test::init();

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx,
    );

    let start_index = NoteCommitmentSubtreeIndex(0);
    let subtrees_rpc = rpc.clone();
    let subtrees_future = tokio::spawn(async move {
        subtrees_rpc
            .z_get_subtrees_by_index("sapling".to_string(), start_index, Some(1u16.into()))
            .await
    });

    read_state
        .expect_request(ReadRequest::SaplingSubtrees {
            start_index,
            limit: Some(1u16.into()),
        })
        .await
        .respond_error(Box::new(zakura_state::HistoricalSubtreeUnavailable {
            pool: "sapling",
            index: start_index,
            last_checkpoint: Height(3_418_406),
            reason: zakura_state::HistoricalSubtreeUnavailableReason::NotStored,
        }));

    let subtrees_response = subtrees_future
        .await
        .expect("subtrees future should not panic")
        .expect_err("an absent-band subtree list must be an error, not an empty list");

    assert_eq!(subtrees_response.code(), ErrorCode::ServerError(-1).code());
    assert!(
        subtrees_response
            .message()
            .contains("continuing synchronization will not restore it"),
        "the error must identify the failure as permanent, got: {}",
        subtrees_response.message()
    );

    let subtrees_future = tokio::spawn(async move {
        rpc.z_get_subtrees_by_index("sapling".to_string(), start_index, Some(1u16.into()))
            .await
    });

    read_state
        .expect_request(ReadRequest::SaplingSubtrees {
            start_index,
            limit: Some(1u16.into()),
        })
        .await
        .respond_error(Box::new(zakura_state::HistoricalSubtreeUnavailable {
            pool: "sapling",
            index: start_index,
            last_checkpoint: Height(3_418_406),
            reason: zakura_state::HistoricalSubtreeUnavailableReason::Indeterminate,
        }));

    let indeterminate_response = subtrees_future
        .await
        .expect("subtrees future should not panic")
        .expect_err("a subtree missing during sync must be an error, not an empty list");

    assert_eq!(
        indeterminate_response.code(),
        ErrorCode::ServerError(-1).code()
    );
    assert!(
        indeterminate_response
            .message()
            .contains("cannot yet tell whether the subtree was skipped"),
        "the error must identify the availability as undecided, got: {}",
        indeterminate_response.message()
    );
    assert!(
        !indeterminate_response.message().contains("retry"),
        "a subtree skipped below the last checkpoint never arrives, so the error must not advise a \
         retry, got: {}",
        indeterminate_response.message()
    );
    assert_ne!(
        subtrees_response.message(),
        indeterminate_response.message()
    );

    read_state.expect_no_requests().await;

    let rpc_tx_queue_task_result = rpc_tx_queue.now_or_never();
    assert!(rpc_tx_queue_task_result.is_none());
}

/// Regression test for GHSA-x6v8-c2xp-928m — panics (aborts) before the fix.
///
/// When `Depth` returns `None` (side-chain block), `get_block_header` sets
/// `confirmations = -1`:
/// https://github.com/ZcashFoundation/zebra/blob/v5.2.0/zebra-rpc/src/methods.rs#L1508
/// The old code narrowed that to `u32` via `.try_into().expect()`, which panicked.
///
/// The fix changes `TransactionObject.confirmations` from `u32` to `i64`, matching
/// zcashd's signed `int`:
/// https://github.com/zcash/zcash/blob/v6.3.0/src/rpc/rawtransaction.cpp#L311
/// https://github.com/zcash/zcash/blob/v6.3.0/src/rpc/blockchain.cpp#L404
#[tokio::test(flavor = "multi_thread")]
async fn rpc_getblock_side_chain_verbosity2_does_not_panic() {
    let _init_guard = zakura_test::init();

    let block: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
        .zcash_deserialize_into()
        .unwrap();
    let block_hash = block.hash();
    let block_header = block.header.clone();
    let block_size = block.zcash_serialized_size();

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build()
        .with_max_request_delay(std::time::Duration::from_secs(5))
        .for_unit_tests();

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx,
    );

    let rpc_clone = rpc.clone();
    let hash_str = block_hash.to_string();
    let block_future = tokio::spawn(async move { rpc_clone.get_block(hash_str, Some(2u8)).await });

    // get_block_header: BlockHeader, SaplingTree, Depth (None = side chain)
    read_state
        .expect_request(ReadRequest::BlockHeader(block_hash.into()))
        .await
        .respond(ReadResponse::BlockHeader {
            header: HeaderHandle::Shared(block_header),
            hash: block_hash,
            height: zakura_chain::block::Height(0),
            next_block_hash: None,
        });
    read_state
        .expect_request_that(|req| matches!(req, ReadRequest::SaplingTree(_)))
        .await
        .respond(ReadResponse::SaplingTree(Some(Default::default())));
    read_state
        .expect_request(ReadRequest::Depth(block_hash))
        .await
        .respond(ReadResponse::Depth(None));

    // get_block: BlockAndSize, OrchardTree, BlockInfo x2
    read_state
        .expect_request_that(|req| matches!(req, ReadRequest::BlockAndSize(_)))
        .await
        .respond(ReadResponse::BlockAndSize(Some((block.into(), block_size))));
    read_state
        .expect_request_that(|req| matches!(req, ReadRequest::OrchardTree(_)))
        .await
        .respond(ReadResponse::OrchardTree(Some(Default::default())));
    read_state
        .expect_request_that(|req| matches!(req, ReadRequest::BlockInfo(_)))
        .await
        .respond(ReadResponse::BlockInfo(None));
    read_state
        .expect_request_that(|req| matches!(req, ReadRequest::BlockInfo(_)))
        .await
        .respond(ReadResponse::BlockInfo(Some(BlockInfo::default())));

    block_future
        .await
        .expect("task should not panic")
        .expect("getblock should succeed for side-chain blocks");
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getblockheader() {
    let _init_guard = zakura_test::init();

    // Create a continuous chain of mainnet blocks from genesis
    let blocks: Vec<Arc<Block>> = zakura_test::vectors::CONTINUOUS_MAINNET_BLOCKS
        .values()
        .map(|block_bytes| block_bytes.zcash_deserialize_into().unwrap())
        .collect();

    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (state, read_state, tip, _) = zakura_state::populated_state(blocks.clone(), &Mainnet).await;

    // Init RPC
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        tip,
        rx,
    );

    // Make height calls with verbose=false and check response
    for (i, block) in blocks.iter().enumerate() {
        let expected_result = GetBlockHeaderResponse::Raw(HexData(
            block
                .header
                .clone()
                .zcash_serialize_to_vec()
                .expect("test block header should serialize"),
        ));

        let hash = block.hash();
        let height = Height(i as u32);

        for hash_or_height in [HashOrHeight::from(height), hash.into()] {
            let get_block_header = rpc
                .get_block_header(hash_or_height.to_string(), Some(false))
                .await
                .expect("we should have a GetBlockHeader struct");
            assert_eq!(get_block_header, expected_result);
        }

        let zakura_state::ReadResponse::SaplingTree(sapling_tree) = read_state
            .clone()
            .oneshot(zakura_state::ReadRequest::SaplingTree(height.into()))
            .await
            .expect("should have sapling tree for block hash")
        else {
            panic!("unexpected response to SaplingTree request")
        };

        let mut expected_nonce = *block.header.nonce;
        expected_nonce.reverse();
        let sapling_tree = sapling_tree.expect("should always have sapling root");
        let expected_final_sapling_root: [u8; 32] = if sapling_tree.position().is_some() {
            let mut root: [u8; 32] = sapling_tree.root().into();
            root.reverse();
            root
        } else {
            [0; 32]
        };

        let expected_result = GetBlockHeaderResponse::Object(Box::new(BlockHeaderObject {
            hash,
            confirmations: 11 - i as i64,
            height,
            version: 4,
            merkle_root: block.header.merkle_root,
            block_commitments: block.header.commitment_bytes.0,
            final_sapling_root: expected_final_sapling_root,
            sapling_tree_size: sapling_tree.count(),
            time: block.header.time.timestamp(),
            nonce: expected_nonce,
            solution: block.header.solution,
            bits: block.header.difficulty_threshold,
            difficulty: block
                .header
                .difficulty_threshold
                .relative_to_network(&Mainnet),
            previous_block_hash: block.header.previous_block_hash,
            next_block_hash: blocks.get(i + 1).map(|b| b.hash()),
        }));

        for hash_or_height in [HashOrHeight::from(Height(i as u32)), block.hash().into()] {
            let get_block_header = rpc
                .get_block_header(hash_or_height.to_string(), Some(true))
                .await
                .expect("we should have a GetBlockHeader struct");
            assert_eq!(get_block_header, expected_result);
        }
    }

    // Test negative heights: -1 should return a header for block 10, -2 block header 9, etc.
    for neg_height in (-10..=-1).rev() {
        // Convert negative height to corresponding index
        let index = (neg_height + (blocks.len() as i32)) as usize;

        let expected_result =
            GetBlockHeaderResponse::Raw(HexData(blocks[index].header.clone().as_bytes()));

        let get_block = rpc
            .get_block_header(neg_height.to_string(), Some(false))
            .await
            .expect("We should have a GetBlock struct");

        assert_eq!(get_block, expected_result);
    }

    mempool.expect_no_requests().await;

    // The queue task should continue without errors or panics
    let rpc_tx_queue_task_result = rpc_tx_queue.now_or_never();
    assert!(rpc_tx_queue_task_result.is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getbestblockhash() {
    let _init_guard = zakura_test::init();

    // Create a continuous chain of mainnet blocks from genesis
    let blocks: Vec<Arc<Block>> = zakura_test::vectors::CONTINUOUS_MAINNET_BLOCKS
        .values()
        .map(|block_bytes| block_bytes.zcash_deserialize_into().unwrap())
        .collect();

    // Get the hash of the block at the tip using hardcoded block tip bytes.
    // We want to test the RPC response is equal to this hash
    let tip_block = blocks.last().unwrap();
    let tip_block_hash = tip_block.hash();

    // Get a mempool handle
    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    // Create a populated state service, the tip will be in `NUMBER_OF_BLOCKS`.
    let (state, read_state, tip, _) = zakura_state::populated_state(blocks.clone(), &Mainnet).await;

    // Init RPC
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        tip,
        rx,
    );

    // Get the tip hash using RPC method `get_best_block_hash`
    let get_best_block_hash = rpc
        .get_best_block_hash()
        .expect("We should have a GetBlockHash struct");
    let response_hash = get_best_block_hash.0;

    // Check if response is equal to block 10 hash.
    assert_eq!(response_hash, tip_block_hash);

    mempool.expect_no_requests().await;

    // The queue task should continue without errors or panics
    let rpc_tx_queue_task_result = rpc_tx_queue.now_or_never();
    assert!(rpc_tx_queue_task_result.is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getrawtransaction() {
    let _init_guard = zakura_test::init();

    // Create a continuous chain of mainnet blocks from genesis
    let blocks: Vec<Arc<Block>> = zakura_test::vectors::CONTINUOUS_MAINNET_BLOCKS
        .values()
        .map(|block_bytes| block_bytes.zcash_deserialize_into().unwrap())
        .collect();

    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (state, read_state, _, _) = zakura_state::populated_state(blocks.clone(), &Mainnet).await;

    let (tip, tip_sender) = MockChainTip::new();
    tip_sender.send_best_tip_height(Height(10));

    // Init RPC
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        tip,
        rx,
    );

    // Test case where transaction is in mempool.
    // Skip genesis because its tx is not indexed.
    for block in blocks.iter().skip(1) {
        for tx in block.transactions.iter() {
            let mempool_req = mempool
                .expect_request_that(|request| {
                    if let mempool::Request::TransactionsByMinedId(ids) = request {
                        ids.len() == 1 && ids.contains(&tx.hash())
                    } else {
                        false
                    }
                })
                .map(|responder| {
                    responder.respond(mempool::Response::Transactions(vec![tx.clone().into()]));
                });

            let rpc_req = rpc.get_raw_transaction(tx.hash().encode_hex(), Some(0u8), None);

            let (rsp, _) = futures::join!(rpc_req, mempool_req);
            let get_tx = rsp.expect("we should have a `GetRawTransaction` struct");

            if let GetRawTransactionResponse::Raw(raw_tx) = get_tx {
                assert_eq!(raw_tx.as_ref(), tx.zcash_serialize_to_vec().unwrap());
            } else {
                unreachable!("Should return a Raw enum")
            }
        }
    }

    let make_mempool_req = |tx_hash: transaction::Hash| {
        let mut mempool = mempool.clone();

        async move {
            mempool
                .expect_request_that(|request| {
                    if let mempool::Request::TransactionsByMinedId(ids) = request {
                        ids.len() == 1 && ids.contains(&tx_hash)
                    } else {
                        false
                    }
                })
                .await
                .respond(mempool::Response::Transactions(vec![]));
        }
    };

    let run_state_test_case = |block_idx: usize, block: Arc<Block>, tx: Arc<Transaction>| {
        let read_state = read_state.clone();
        let txid = tx.hash();
        let hex_txid = txid.encode_hex::<String>();

        let get_tx_verbose_0_req = rpc.get_raw_transaction(hex_txid.clone(), Some(0u8), None);
        let get_tx_verbose_1_req = rpc.get_raw_transaction(hex_txid, Some(1u8), None);

        async move {
            let (response, _) = futures::join!(get_tx_verbose_0_req, make_mempool_req(txid));
            let get_tx = response.expect("We should have a GetRawTransaction struct");
            if let GetRawTransactionResponse::Raw(raw_tx) = get_tx {
                assert_eq!(raw_tx.as_ref(), tx.zcash_serialize_to_vec().unwrap());
            } else {
                unreachable!("Should return a Raw enum")
            }

            let (response, _) = futures::join!(get_tx_verbose_1_req, make_mempool_req(txid));

            let transaction_object =
                match response.expect("We should have a GetRawTransaction struct") {
                    GetRawTransactionResponse::Object(transaction_object) => transaction_object,
                    GetRawTransactionResponse::Raw(_) => {
                        panic!("Expected GetRawTransaction::Object, got Raw")
                    }
                };
            let TransactionObject {
                hex,
                height,
                confirmations,
                ..
            } = *transaction_object;

            let height = height.expect("state requests should have height");
            let confirmations = confirmations.expect("state requests should have confirmations");

            assert_eq!(hex.as_ref(), tx.zcash_serialize_to_vec().unwrap());
            assert_eq!(height, block_idx as i32);

            let depth_response = read_state
                .oneshot(zakura_state::ReadRequest::Depth(block.hash()))
                .await
                .expect("state request should succeed");

            let zakura_state::ReadResponse::Depth(depth) = depth_response else {
                panic!("unexpected response to Depth request");
            };

            let expected_confirmations: i64 = (1 + depth.expect("depth should be Some")).into();

            (confirmations, expected_confirmations)
        }
    };

    // Test case where transaction is _not_ in mempool.
    // Skip genesis because its tx is not indexed.
    for (block_idx, block) in blocks.iter().enumerate().skip(1) {
        for tx in block.transactions.iter() {
            let (confirmations, expected_confirmations) =
                run_state_test_case(block_idx, block.clone(), tx.clone()).await;
            assert_eq!(confirmations, expected_confirmations);
        }
    }

    // Test case where transaction is _not_ in mempool with a fake chain tip height of 0
    // Skip genesis because its tx is not indexed.
    tip_sender.send_best_tip_height(Height(0));
    for (block_idx, block) in blocks.iter().enumerate().skip(1) {
        for tx in block.transactions.iter() {
            let (confirmations, expected_confirmations) =
                run_state_test_case(block_idx, block.clone(), tx.clone()).await;

            let is_confirmations_within_bounds = confirmations <= expected_confirmations;

            assert!(
                is_confirmations_within_bounds,
                "confirmations should be at or below depth + 1"
            );
        }
    }

    // Test case where transaction is _not_ in mempool with a fake chain tip height of 0
    // Skip genesis because its tx is not indexed.
    tip_sender.send_best_tip_height(Height(20));
    for (block_idx, block) in blocks.iter().enumerate().skip(1) {
        for tx in block.transactions.iter() {
            let (confirmations, expected_confirmations) =
                run_state_test_case(block_idx, block.clone(), tx.clone()).await;

            let is_confirmations_within_bounds = confirmations <= expected_confirmations;

            assert!(
                is_confirmations_within_bounds,
                "confirmations should be at or below depth + 1"
            );
        }
    }

    // The queue task should continue without errors or panics
    let rpc_tx_queue_task_result = rpc_tx_queue.now_or_never();
    assert!(rpc_tx_queue_task_result.is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getaddresstxids_invalid_arguments() {
    let _init_guard = zakura_test::init();

    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    // Create a continuous chain of mainnet blocks from genesis
    let blocks: Vec<Arc<Block>> = zakura_test::vectors::CONTINUOUS_MAINNET_BLOCKS
        .values()
        .map(|block_bytes| block_bytes.zcash_deserialize_into().unwrap())
        .collect();

    // Create a populated state service
    let (state, read_state, tip, _) = zakura_state::populated_state(blocks.clone(), &Mainnet).await;

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        tip,
        rx,
    );

    // call the method with an invalid address string
    let rpc_rsp = rpc
        .get_address_tx_ids(GetAddressTxIdsRequest {
            addresses: vec!["t1invalidaddress".to_owned()],
            start: Some(1),
            end: Some(2),
        })
        .await
        .unwrap_err();

    assert_eq!(rpc_rsp.code(), ErrorCode::ServerError(-5).code());

    mempool.expect_no_requests().await;

    // create a valid address
    let address = "t3Vz22vK5z2LcKEdg16Yv4FFneEL1zg9ojd".to_string();
    let addresses = vec![address.clone()];

    // call the method with start greater than end
    let start: Option<u32> = Some(2);
    let end: Option<u32> = Some(1);
    let error = rpc
        .get_address_tx_ids(GetAddressTxIdsRequest {
            addresses: addresses.clone(),
            start,
            end,
        })
        .await
        .unwrap_err();
    assert_eq!(
        error.message(),
        "start Height(2) must be less than or equal to end Height(1)".to_string()
    );

    mempool.expect_no_requests().await;

    // The queue task should continue without errors or panics
    let rpc_tx_queue_task_result = rpc_tx_queue.now_or_never();
    assert!(rpc_tx_queue_task_result.is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getaddresstxids_response() {
    let _init_guard = zakura_test::init();
    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    for network in Network::iter() {
        let blocks: Vec<Arc<Block>> = network
            .blockchain_map()
            .values()
            .map(|block_bytes| block_bytes.zcash_deserialize_into().unwrap())
            .collect();
        // The first few blocks after genesis send funds to the same founders reward address,
        // in one output per coinbase transaction.
        //
        // Get the coinbase transaction of the first block
        // (the genesis block coinbase transaction is ignored by the consensus rules).
        let first_block_first_transaction = &blocks[1].transactions[0];

        // Get the address.
        let address = first_block_first_transaction.outputs()[1]
            .address(&network)
            .unwrap();

        // Create a populated state service
        let (_, read_state, latest_chain_tip, _chain_tip_change) =
            zakura_state::populated_state(blocks.to_owned(), &network).await;

        let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
        let (_tx, rx) = tokio::sync::watch::channel(None);
        let (rpc, rpc_tx_queue) = mock_rpc(
            network.clone(),
            Buffer::new(mempool.clone(), 1),
            state,
            Buffer::new(read_state, 1),
            latest_chain_tip,
            rx,
        );

        let address = address.to_string();
        let assert_response = |start, end, expected_response_len| {
            let rpc = rpc.clone();
            let address = address.clone();

            async move {
                let response = rpc
                    .get_address_tx_ids(GetAddressTxIdsRequest {
                        addresses: vec![address],
                        start,
                        end,
                    })
                    .await
                    .expect("arguments are valid so no error can happen here");

                // One founders reward output per coinbase transaction, and no
                // other transactions.
                assert_eq!(response.len(), expected_response_len);
            }
        };

        if network == Mainnet {
            // Exhaustively test possible block ranges for mainnet.
            for start in 1..=10 {
                for end in start..=10 {
                    assert_response(
                        Some(start),
                        Some(end),
                        usize::try_from(end - start + 1).expect("test range length fits in usize"),
                    )
                    .await;
                }
            }
        } else {
            // Just test the full range for testnet.
            assert_response(
                Some(1u32),
                Some(10u32),
                // response should be limited to the chain size.
                10,
            )
            .await;
        }

        // No range arguments should be equivalent to the full range.
        assert_response(None, None, 10).await;

        // Range of 0s should be equivalent to the full range.
        assert_response(Some(0), Some(0), 10).await;

        // Start and outside of the range should use the chain tip.
        assert_response(Some(11), Some(11), 1).await;

        // End outside the range should use the chain tip.
        assert_response(None, Some(11), 10).await;

        // Start outside the range should use the chain tip.
        assert_response(Some(11), None, 1).await;

        // Shut down the queue task, to close the state's file descriptors.
        rpc_tx_queue.abort();

        // The queue task should not have panicked or exited by itself.
        // It can still be running, or it can have exited due to the abort.
        let rpc_tx_queue_task_result = rpc_tx_queue.now_or_never();
        assert!(
            rpc_tx_queue_task_result.is_none()
                || rpc_tx_queue_task_result
                    .unwrap()
                    .unwrap_err()
                    .is_cancelled()
        );
    }

    // All range and network variants use the same RPC path, so a single
    // observer catches an unexpected mempool request from any case.
    mempool.expect_no_requests().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn getaddresstxids_single_equals_object_full_range() {
    let _init_guard = zakura_test::init();

    let network = Network::Mainnet;

    let blocks: Vec<Arc<Block>> = network
        .blockchain_map()
        .values()
        .map(|block_bytes| block_bytes.zcash_deserialize_into().unwrap())
        .collect();

    let first_block_first_tx = &blocks[1].transactions[0];
    let address = first_block_first_tx.outputs()[1]
        .address(&network)
        .expect("should get address from coinbase output");

    let (_, read_state, tip, _) = zakura_state::populated_state(blocks.clone(), &network).await;

    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    let (_tx, rx) = tokio::sync::watch::channel(None);

    let (rpc, queue) = TestRpcImpl::new_for_tests(
        network,
        Default::default(),
        false,
        "0.0.1",
        "RPC test",
        Buffer::new(mempool.clone(), 1),
        state,
        Buffer::new(read_state, 1),
        MockService::build().for_unit_tests(),
        MockSyncStatus::default(),
        tip,
        MockAddressBookPeers::default(),
        rx,
        None,
    );

    let addr_str = address.to_string();

    let object_response = rpc
        .get_address_tx_ids(GetAddressTxIdsRequest {
            addresses: vec![addr_str.clone()],
            start: None,
            end: None,
        })
        .await
        .expect("Object variant should succeed");

    let request = DGetAddressTxIdsRequest::Single(addr_str.clone());

    let single_response = rpc
        .get_address_tx_ids(request.into())
        .await
        .expect("Single variant should succeed");

    assert_eq!(
        single_response, object_response,
        "Single(String) must return the same result as Object with full range"
    );

    mempool.expect_no_requests().await;
    queue.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getaddressutxos_invalid_arguments() {
    let _init_guard = zakura_test::init();

    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state, 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx,
    );

    // call the method with an invalid address string
    let error = rpc
        .get_address_utxos(GetAddressUtxosRequest::new(
            vec!["t1invalidaddress".to_owned()],
            false,
        ))
        .await
        .unwrap_err();

    assert_eq!(error.code(), ErrorCode::ServerError(-5).code());

    mempool.expect_no_requests().await;
    read_state.expect_no_requests().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getaddressutxos_response() {
    let _init_guard = zakura_test::init();

    let blocks: Vec<Arc<Block>> = zakura_test::vectors::CONTINUOUS_MAINNET_BLOCKS
        .values()
        .map(|block_bytes| block_bytes.zcash_deserialize_into().unwrap())
        .collect();

    // Get the hash of the block at the tip using hardcoded block tip bytes.
    // We want to test the RPC response is equal to this hash
    let tip_block = blocks.last().unwrap();
    let tip_block_hash = tip_block.hash();
    let tip_block_height = tip_block.coinbase_height().unwrap();

    // get the first transaction of the first block
    let first_block_first_transaction = &blocks[1].transactions[0];
    // get the address, this is always `t3Vz22vK5z2LcKEdg16Yv4FFneEL1zg9ojd`
    let address = &first_block_first_transaction.outputs()[1]
        .address(&Mainnet)
        .unwrap();

    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    // Create a populated state service
    let (state, read_state, tip, _) = zakura_state::populated_state(blocks.clone(), &Mainnet).await;

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        state.clone(),
        Buffer::new(read_state.clone(), 1),
        tip,
        rx,
    );

    // call the method with a valid address
    let addresses = vec![address.to_string()];
    let response = rpc
        .get_address_utxos(GetAddressUtxosRequest::new(addresses, false))
        .await
        .expect("address is valid so no error can happen here");

    // there are 10 outputs for provided address
    let GetAddressUtxosResponse::Utxos(response) = response else {
        panic!("expected GetAddressUtxosResponse::ChainInfoFalse variant");
    };
    assert_eq!(response.len(), 10);

    mempool.expect_no_requests().await;

    // call the method with a valid address, single argument
    let response = rpc
        .get_address_utxos(DGetAddressUtxosRequest::Single(address.to_string()).into())
        .await
        .expect("address is valid so no error can happen here");

    // there are 10 outputs for provided address
    let GetAddressUtxosResponse::Utxos(response) = response else {
        panic!("expected GetAddressUtxosResponse::ChainInfoFalse variant");
    };
    assert_eq!(response.len(), 10);

    mempool.expect_no_requests().await;

    // call the method with a valid address, and chainInfo = true
    let addresses = vec![address.to_string()];
    let response = rpc
        .get_address_utxos(GetAddressUtxosRequest::new(addresses, true))
        .await
        .expect("address is valid so no error can happen here");

    // there are 10 outputs for provided address
    let GetAddressUtxosResponse::UtxosAndChainInfo(response) = response else {
        panic!("expected GetAddressUtxosResponse::ChainInfoTrue variant");
    };
    assert_eq!(response.utxos().len(), 10);
    assert_eq!(response.hash(), tip_block_hash);
    assert_eq!(response.height(), tip_block_height);

    mempool.expect_no_requests().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getblockcount() {
    let _init_guard = zakura_test::init();

    // Create a continuous chain of mainnet blocks from genesis
    let blocks: Vec<Arc<Block>> = zakura_test::vectors::CONTINUOUS_MAINNET_BLOCKS
        .values()
        .map(|block_bytes| block_bytes.zcash_deserialize_into().unwrap())
        .collect();

    // Get the height of the block at the tip using hardcoded block tip bytes.
    // We want to test the RPC response is equal to this hash
    let tip_block = blocks.last().unwrap();
    let tip_block_height = tip_block.coinbase_height().unwrap();

    // Get a mempool handle
    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    // Create a populated state service, the tip will be in `NUMBER_OF_BLOCKS`.
    let (state, read_state, tip, _) = zakura_state::populated_state(blocks.clone(), &Mainnet).await;

    let (block_verifier_router, _, _, _) = zakura_consensus::router::init_test(
        zakura_consensus::Config::default(),
        &Mainnet,
        state.clone(),
    )
    .await;

    // Init RPC
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = TestRpcImpl::new_for_tests(
        Mainnet,
        Default::default(),
        Default::default(),
        "0.0.1",
        "RPC test",
        Buffer::new(mempool.clone(), 1),
        state.clone(),
        Buffer::new(read_state.clone(), 1),
        block_verifier_router,
        MockSyncStatus::default(),
        tip.clone(),
        MockAddressBookPeers::default(),
        rx,
        None,
    );

    // Get the tip height using RPC method `get_block_count`
    let get_block_count = rpc.get_block_count().expect("We should have a number");

    // Check if response is equal to block 10 hash.
    assert_eq!(get_block_count, tip_block_height.0);

    mempool.expect_no_requests().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getblockcount_empty_state() {
    let _init_guard = zakura_test::init();

    // Get a mempool handle
    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    // Create an empty state
    let zakura_state::InitializedState {
        state,
        read_state,
        latest_chain_tip: tip,
        ..
    } = zakura_state::init_test_services(&Mainnet).await;

    let (block_verifier_router, _, _, _) = zakura_consensus::router::init_test(
        zakura_consensus::Config::default(),
        &Mainnet,
        state.clone(),
    )
    .await;

    // Init RPC
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = TestRpcImpl::new_for_tests(
        Mainnet,
        Default::default(),
        Default::default(),
        "0.0.1",
        "RPC test",
        Buffer::new(mempool.clone(), 1),
        state.clone(),
        Buffer::new(read_state.clone(), 1),
        block_verifier_router,
        MockSyncStatus::default(),
        tip.clone(),
        MockAddressBookPeers::default(),
        rx,
        None,
    );

    // Get the tip height using RPC method `get_block_count
    let get_block_count = rpc.get_block_count();

    // state an empty so we should get an error
    assert!(get_block_count.is_err());

    // Check the error we got is the correct one
    assert_eq!(
        get_block_count.err().unwrap().message(),
        "No blocks in state"
    );

    mempool.expect_no_requests().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getpeerinfo() {
    let _init_guard = zakura_test::init();
    let network = Mainnet;

    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let zakura_state::InitializedState {
        state,
        read_state,
        latest_chain_tip: tip,
        ..
    } = zakura_state::init_test_services(&Mainnet).await;

    let (block_verifier_router, _, _, _) = zakura_consensus::router::init_test(
        zakura_consensus::Config::default(),
        &network,
        state.clone(),
    )
    .await;

    // Add a connected outbound peer
    let outbound_mock_peer_address = zakura_network::types::MetaAddr::new_connected(
        std::net::SocketAddr::new(
            std::net::IpAddr::V4(std::net::Ipv4Addr::new(127, 0, 0, 1)),
            network.default_port(),
        )
        .into(),
        &PeerServices::NODE_NETWORK,
        false,
    )
    .into_new_meta_addr(
        std::time::Instant::now(),
        zakura_chain::serialization::DateTime32::now(),
    );

    // Add a connected inbound peer
    let inbound_mock_peer_address = zakura_network::types::MetaAddr::new_connected(
        std::net::SocketAddr::new(
            std::net::IpAddr::V4(std::net::Ipv4Addr::new(127, 0, 0, 1)),
            44444,
        )
        .into(),
        &PeerServices::NODE_NETWORK,
        true,
    )
    .into_new_meta_addr(
        std::time::Instant::now(),
        zakura_chain::serialization::DateTime32::now(),
    );

    // Add a peer that is not connected and will not be displayed in the RPC output
    let not_connected_mock_peer_adderess = zakura_network::types::MetaAddr::new_initial_peer(
        std::net::SocketAddr::new(
            std::net::IpAddr::V4(std::net::Ipv4Addr::new(127, 0, 0, 1)),
            55555,
        )
        .into(),
    )
    .into_new_meta_addr(
        std::time::Instant::now(),
        zakura_chain::serialization::DateTime32::now(),
    );

    let connected_peers = vec![
        ConnectedPeer {
            addr: outbound_mock_peer_address.addr(),
            user_agent: Arc::from("/Zakura:1.0.3/"),
            version: Version(170_160),
            start_height: Height(3_500_000),
            is_inbound: false,
            rtt: None,
            ping_sent_at: None,
        },
        ConnectedPeer {
            addr: inbound_mock_peer_address.addr(),
            user_agent: Arc::from("/MagicBean:2.1.1/"),
            version: Version(170_120),
            start_height: Height(3_499_990),
            is_inbound: true,
            rtt: None,
            ping_sent_at: None,
        },
    ];
    let expected_peer_info: Vec<_> = connected_peers
        .iter()
        .cloned()
        .map(PeerInfo::from)
        .collect();
    let mock_address_book = MockAddressBookPeers::new(vec![
        outbound_mock_peer_address,
        inbound_mock_peer_address,
        not_connected_mock_peer_adderess,
    ])
    .with_connected_peers(connected_peers);

    // Init RPC
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = TestRpcImpl::new_for_tests(
        network,
        Default::default(),
        Default::default(),
        "0.0.1",
        "RPC test",
        Buffer::new(mempool.clone(), 1),
        state.clone(),
        Buffer::new(read_state.clone(), 1),
        block_verifier_router,
        MockSyncStatus::default(),
        tip.clone(),
        mock_address_book,
        rx,
        None,
    );

    // Call `get_peer_info`
    let get_peer_info = rpc
        .get_peer_info()
        .await
        .expect("We should have an array of addresses");

    // The registry contains two active peers.
    // The RPC ignores the unconnected address-book peer.
    assert_eq!(get_peer_info.len(), 2);

    assert_eq!(get_peer_info, expected_peer_info);

    mempool.expect_no_requests().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getblockhash() {
    let _init_guard = zakura_test::init();

    // Create a continuous chain of mainnet blocks from genesis
    let blocks: Vec<Arc<Block>> = zakura_test::vectors::CONTINUOUS_MAINNET_BLOCKS
        .values()
        .map(|block_bytes| block_bytes.zcash_deserialize_into().unwrap())
        .collect();

    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (state, read_state, tip, _) = zakura_state::populated_state(blocks.clone(), &Mainnet).await;

    let (block_verifier_router, _, _, _) = zakura_consensus::router::init_test(
        zakura_consensus::Config::default(),
        &Mainnet,
        state.clone(),
    )
    .await;

    // Init RPC
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = TestRpcImpl::new_for_tests(
        Mainnet,
        Default::default(),
        Default::default(),
        "0.0.1",
        "RPC test",
        Buffer::new(mempool.clone(), 1),
        state.clone(),
        Buffer::new(read_state.clone(), 1),
        block_verifier_router,
        MockSyncStatus::default(),
        tip.clone(),
        MockAddressBookPeers::default(),
        rx,
        None,
    );

    // Query the hashes using positive indexes
    for (i, block) in blocks.iter().enumerate() {
        let get_block_hash = rpc
            .get_block_hash(i.try_into().expect("usize always fits in i32"))
            .await
            .expect("We should have a GetBlockHash struct");

        assert_eq!(get_block_hash, GetBlockHashResponse(block.clone().hash()));
    }

    // Query the hashes using negative indexes
    for i in (-10..=-1).rev() {
        let get_block_hash = rpc
            .get_block_hash(i)
            .await
            .expect("We should have a GetBlockHash struct");

        assert_eq!(
            get_block_hash,
            GetBlockHashResponse(blocks[(10 + (i + 1)) as usize].hash())
        );
    }

    mempool.expect_no_requests().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getmininginfo() {
    let _init_guard = zakura_test::init();

    // Create a continuous chain of mainnet blocks from genesis
    let blocks: Vec<Arc<Block>> = zakura_test::vectors::CONTINUOUS_MAINNET_BLOCKS
        .values()
        .map(|block_bytes| block_bytes.zcash_deserialize_into().unwrap())
        .collect();

    // Create a populated state service
    let (state, read_state, tip, _) = zakura_state::populated_state(blocks.clone(), &Mainnet).await;

    // Init RPC
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = mock_rpc(
        Mainnet,
        MockService::build().for_unit_tests(),
        state.clone(),
        Buffer::new(read_state.clone(), 1),
        tip.clone(),
        rx,
    );

    rpc.get_mining_info()
        .await
        .expect("get_mining_info call should succeed");
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getnetworksolps() {
    let _init_guard = zakura_test::init();

    // Create a continuous chain of mainnet blocks from genesis
    let blocks: Vec<Arc<Block>> = zakura_test::vectors::CONTINUOUS_MAINNET_BLOCKS
        .values()
        .map(|block_bytes| block_bytes.zcash_deserialize_into().unwrap())
        .collect();

    // Create a populated state service
    let (state, read_state, tip, _) = zakura_state::populated_state(blocks.clone(), &Mainnet).await;

    // Init RPC
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = mock_rpc(
        Mainnet,
        MockService::build().for_unit_tests(),
        state.clone(),
        Buffer::new(read_state.clone(), 1),
        tip.clone(),
        rx,
    );

    let get_network_sol_ps_inputs = [
        // num_blocks, height, return value
        (None, None, Ok(2)),
        (Some(-4), None, Ok(2)),
        (Some(-3), Some(0), Ok(0)),
        (Some(-2), Some(-4), Ok(2)),
        (Some(-1), Some(10), Ok(2)),
        (Some(-1), Some(i32::MAX), Ok(2)),
        (Some(0), None, Ok(2)),
        (Some(0), Some(0), Ok(0)),
        (Some(0), Some(-3), Ok(2)),
        (Some(0), Some(10), Ok(2)),
        (Some(0), Some(i32::MAX), Ok(2)),
        (Some(1), None, Ok(4096)),
        (Some(1), Some(0), Ok(0)),
        (Some(1), Some(-2), Ok(4096)),
        (Some(1), Some(10), Ok(4096)),
        (Some(1), Some(i32::MAX), Ok(4096)),
        (Some(i32::MAX), None, Ok(2)),
        (Some(i32::MAX), Some(0), Ok(0)),
        (Some(i32::MAX), Some(-1), Ok(2)),
        (Some(i32::MAX), Some(10), Ok(2)),
        (Some(i32::MAX), Some(i32::MAX), Ok(2)),
    ];

    for (num_blocks_input, height_input, return_value) in get_network_sol_ps_inputs {
        let get_network_sol_ps_result =
            rpc.get_network_sol_ps(num_blocks_input, height_input).await;
        assert_eq!(
            get_network_sol_ps_result, return_value,
            "get_network_sol_ps({num_blocks_input:?}, {height_input:?}) result\n\
             should be {return_value:?},\n\
             got: {get_network_sol_ps_result:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getnetworksolps_saturates_to_response_width() {
    let _init_guard = zakura_test::init();

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool, 1),
        Buffer::new(state, 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx,
    );

    let request = tokio::spawn(async move { rpc.get_network_sol_ps(None, None).await });

    read_state
        .expect_request(ReadRequest::SolutionRate {
            num_blocks: DEFAULT_SOLUTION_RATE_WINDOW_SIZE
                .try_into()
                .expect("the positive default window size fits in usize"),
            height: None,
        })
        .await
        .respond(ReadResponse::SolutionRate(Some(U256::MAX)));

    assert_eq!(
        request
            .await
            .expect("the RPC task should not panic")
            .expect("the RPC call should succeed"),
        u64::MAX,
    );
}

/// A block count below 1 selects the averaging window at the requested height, capped at the tip.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_getnetworksolps_uses_averaging_window_at_height() {
    let _init_guard = zakura_test::init();

    const NU7: u32 = 1_000;
    let network = Network::new_regtest(
        testnet::ConfiguredActivationHeights {
            nu7: Some(NU7),
            ..Default::default()
        }
        .into(),
    );
    let pre_nu7_window = 17;
    let post_nu7_window = 102;

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (latest_chain_tip, latest_chain_tip_sender) = MockChainTip::new();

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _rpc_tx_queue) = mock_rpc(
        network,
        Buffer::new(mempool, 1),
        Buffer::new(state, 1),
        Buffer::new(read_state.clone(), 1),
        latest_chain_tip,
        rx,
    );

    let nu7 = i32::try_from(NU7).expect("fits in i32");
    let above_tip = nu7 + 100;
    let cases = [
        // (tip, height, expected window)
        (NU7 - 5, None, pre_nu7_window),
        (NU7 - 5, Some(above_tip), pre_nu7_window),
        (NU7 + 10, None, post_nu7_window),
        (NU7 + 10, Some(-1), post_nu7_window),
        (NU7 + 10, Some(above_tip), post_nu7_window),
        (NU7 + 10, Some(nu7 - 1), pre_nu7_window),
        (NU7 + 10, Some(nu7), post_nu7_window),
    ];

    for (tip, height, expected_window) in cases {
        latest_chain_tip_sender.send_best_tip_height(Height(tip));

        let rpc = rpc.clone();
        let request = tokio::spawn(async move { rpc.get_network_sol_ps(Some(0), height).await });

        read_state
            .expect_request(ReadRequest::SolutionRate {
                num_blocks: expected_window,
                height: height.and_then(|height| height.try_into_height().ok()),
            })
            .await
            .respond(ReadResponse::SolutionRate(Some(U256::one())));

        assert_eq!(
            request
                .await
                .expect("the RPC task should not panic")
                .expect("the RPC call should succeed"),
            1,
            "tip={tip}, height={height:?}",
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn getblocktemplate() {
    let _init_guard = zakura_test::init();

    // TODO Run the test with all possible network types.
    let net = Network::Mainnet;

    // TODO Run the test with all address types supported for mining.
    let addr = ZcashAddress::from_transparent_p2pkh(
        NetworkType::from(NetworkKind::from(&net)),
        [0x7e; 20],
    );

    gbt_with(net, addr).await;
}

/// `getblocksubsidy` and `getblocktemplate` include the ZIP 234 reissuance bonus at and
/// after the start height, and return an error when the balance is negative.
#[tokio::test(flavor = "multi_thread")]
async fn zip234_mining_rpcs_include_the_reissuance_bonus() {
    use zakura_chain::{
        parameters::{
            subsidy::halving_block_subsidy,
            testnet::{ConfiguredActivationHeights, RegtestParameters},
        },
        value_balance::ValueBalance,
    };

    let _init_guard = zakura_test::init();

    let start = Height(3);
    let network = Network::new_regtest(RegtestParameters {
        activation_heights: ConfiguredActivationHeights {
            nu7: Some(1),
            ..Default::default()
        },
        test_nsm_reissuance_height: Some(start),
        ..Default::default()
    });

    const BALANCE: i64 = 400_000_000;

    // Compute the Regtest NU7 ceiling payout independently of the production helper.
    let bonus = |balance: i64| {
        i64::try_from((i128::from(balance.max(0)) * 8_022_777 + 9_999_999_999) / 10_000_000_000)
            .expect("the bonus fits in i64")
    };

    // Returns the chain value pools after `tip`, `balance` zatoshi behind the schedule.
    let tip_pools = |tip: Height, balance: i64| {
        let scheduled_supply: i64 = (1..=tip.0)
            .map(|height| {
                i64::from(halving_block_subsidy(Height(height), &network).expect("valid subsidy"))
            })
            .sum();

        let mut pools = ValueBalance::from_transparent_amount(
            Amount::try_from(scheduled_supply - balance).expect("valid issued supply"),
        );
        pools.set_nsm_value_balance_amount(Amount::try_from(balance).expect("valid balance"));

        pools
    };

    let miner_address = ZcashAddress::from_transparent_p2pkh(NetworkType::Regtest, [0x7e; 20]);

    for height in [start, (start + 1).expect("valid height")] {
        let tip = height.previous().expect("the start is above genesis");

        // `getblocksubsidy` reads the parent's chain value pools.
        for (balance, succeeds) in [(0i64, true), (1, true), (BALANCE, true), (-1, false)] {
            let expected_subsidy = (halving_block_subsidy(height, &network)
                .expect("valid subsidy")
                + Amount::try_from(bonus(balance)).expect("valid bonus"))
            .expect("valid subsidy");
            let mut read_state: MockService<_, _, _, BoxError> =
                MockService::build().for_unit_tests();
            let (_tx, rx) = tokio::sync::watch::channel(None);
            let (rpc, _) = mock_rpc(
                network.clone(),
                MockService::build().for_unit_tests(),
                MockService::build().for_unit_tests(),
                Buffer::new(read_state.clone(), 1),
                NoChainTip,
                rx,
            );

            let pools = tip_pools(tip, balance);
            let respond = async move {
                read_state
                    .expect_request(ReadRequest::BlockInfo(tip.into()))
                    .await
                    .respond(ReadResponse::BlockInfo(Some(BlockInfo::new(pools, 0))));
            };
            let (response, ()) = tokio::join!(rpc.get_block_subsidy(Some(height.0)), respond);

            if succeeds {
                let response = response.expect("getblocksubsidy succeeds");
                assert_eq!(response.total_block_subsidy(), Zec::from(expected_subsidy));
                assert_eq!(response.miner(), Zec::from(expected_subsidy));
            } else {
                let error = response.expect_err("a negative balance is an error");
                assert_eq!(error.code(), -1);
                assert!(
                    error.message().contains("NSM value balance is negative"),
                    "{error}"
                );
            }
        }

        // A parent outside the best chain, such as a future height, is an error that says
        // how far above the tip the subsidy is known.
        let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
        let (_tx, rx) = tokio::sync::watch::channel(None);
        let (rpc, _) = mock_rpc(
            network.clone(),
            MockService::build().for_unit_tests(),
            MockService::build().for_unit_tests(),
            Buffer::new(read_state.clone(), 1),
            NoChainTip,
            rx,
        );
        let respond = async move {
            read_state
                .expect_request(ReadRequest::BlockInfo(tip.into()))
                .await
                .respond(ReadResponse::BlockInfo(None));
        };
        let (response, ()) = tokio::join!(rpc.get_block_subsidy(Some(height.0)), respond);
        let error = response.expect_err("a missing parent is an error");
        assert!(
            error
                .message()
                .contains("at most one block above the best chain tip"),
            "{error:?}"
        );

        // `getblocktemplate` pays the subsidy after the chain tip to the miner.
        for (balance, succeeds) in [(0i64, true), (1, true), (BALANCE, true), (-1, false)] {
            let expected_subsidy = (halving_block_subsidy(height, &network)
                .expect("valid subsidy")
                + Amount::try_from(bonus(balance)).expect("valid bonus"))
            .expect("valid subsidy");
            let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
            let read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
            let tip_hash = Hash([0x11; 32]);
            let (mock_tip, mock_tip_sender) = MockChainTip::new();
            mock_tip_sender.send_best_tip_height(tip);
            mock_tip_sender.send_best_tip_hash(tip_hash);

            let (_tx, rx) = tokio::sync::watch::channel(None);
            let (rpc, _) = TestRpcImpl::new_for_tests(
                network.clone(),
                crate::config::mining::Config {
                    miner_address: Some(miner_address.clone()),
                    extra_coinbase_data: None,
                    miner_memo: None,
                    internal_miner: true,
                    optimistic_block_inventory: true,
                    miner_mesh: false,
                    miner_mesh_gateways: Vec::new(),
                    miner_mesh_template_nodes: Vec::new(),
                },
                Default::default(),
                "0.0.1",
                "RPC test",
                Buffer::new(mempool.clone(), 1),
                MockService::build().for_unit_tests(),
                Buffer::new(read_state.clone(), 1),
                MockService::build().for_unit_tests(),
                MockSyncStatus::default(),
                mock_tip,
                MockAddressBookPeers::default(),
                rx,
                None,
            );

            let chain_info = GetBlockTemplateChainInfo {
                value_pools: tip_pools(tip, balance),
                expected_difficulty: CompactDifficulty::from(ExpandedDifficulty::from(U256::one())),
                tip_height: tip,
                tip_hash,
                cur_time: DateTime32::from(1_654_008_617),
                min_time: DateTime32::from(1_654_008_606),
                max_time: DateTime32::from(1_654_008_728),
                chain_history_root: fake_history_tree(&Mainnet).hash(),
            };
            let respond_chain_info = {
                let mut read_state = read_state.clone();
                async move {
                    read_state
                        .expect_request(ReadRequest::ChainInfo)
                        .await
                        .respond(ReadResponse::ChainInfo(chain_info));
                }
            };
            let respond_mempool = {
                let mut mempool = mempool.clone();
                async move {
                    mempool
                        .expect_request(mempool::Request::FullTransactions)
                        .await
                        .respond(mempool::Response::FullTransactions {
                            transactions: vec![],
                            transaction_dependencies: Default::default(),
                            last_seen_tip_hash: tip_hash,
                        });
                }
            };

            let (response, (), ()) = tokio::join!(
                rpc.get_block_template(None),
                respond_chain_info,
                respond_mempool,
            );

            if !succeeds {
                let error = response.expect_err("a negative balance is an error");
                assert_eq!(error.code(), -1);
                assert!(
                    error.message().contains("NSM value balance is negative"),
                    "{error}"
                );
                continue;
            }

            let GetBlockTemplateResponse::TemplateMode(template) =
                response.expect("getblocktemplate succeeds")
            else {
                panic!("getblocktemplate without parameters returns a template");
            };
            assert_eq!(template.height, height.0);

            let coinbase_value =
                Transaction::zcash_deserialize(template.coinbase_txn.data.as_ref())
                    .expect("the coinbase deserializes")
                    .outputs()
                    .iter()
                    .map(|output| output.value())
                    .sum::<std::result::Result<Amount<NonNegative>, _>>()
                    .expect("valid coinbase value");
            assert_eq!(coinbase_value, expected_subsidy);
        }
    }
}

/// A long poll that starts, or loops back, after the tip moved must answer from the new tip
/// without waiting for the mempool to process that block.
///
/// This is the pool's turnaround gap: the node answers a mempool wake, a block lands before the
/// pool sends its next long poll, and that request carries the old tip's long poll ID.
#[tokio::test]
async fn long_poll_from_old_tip_does_not_wait_for_mempool() {
    let _init_guard = zakura_test::init();
    let old_tip = Hash([1; 32]);
    let new_tip = Hash([2; 32]);
    let old_height = NetworkUpgrade::Nu5.activation_height(&Mainnet).unwrap();
    let new_height = old_height.next().unwrap();

    let (tip, tip_sender) = MockChainTip::new();
    tip_sender.send_best_tip_height(old_height);
    tip_sender.send_best_tip_hash(old_tip);
    tip_sender.send_estimated_distance_to_network_chain_tip(Some(0));
    tip_sender.send_best_tip_block_time(chrono::Utc::now());
    let mut sync = MockSyncStatus::default();
    sync.set_is_close_to_tip(true);

    // The mempool's view of the tip, which lags the state's after a block is committed.
    let (mempool_tip, mempool_tip_rx) = tokio::sync::watch::channel(old_tip);
    let mempool = tower::service_fn(move |_| {
        let last_seen_tip_hash = *mempool_tip_rx.borrow();
        async move {
            Ok::<_, BoxError>(mempool::Response::FullTransactions {
                transactions: vec![],
                transaction_dependencies: Default::default(),
                last_seen_tip_hash,
            })
        }
    });

    let old_chain_info = GetBlockTemplateChainInfo {
        value_pools: Default::default(),
        expected_difficulty: CompactDifficulty::from(ExpandedDifficulty::from(U256::one())),
        tip_height: old_height,
        tip_hash: old_tip,
        cur_time: 1654008617.into(),
        min_time: 1654008606.into(),
        max_time: 1654008728.into(),
        chain_history_root: fake_history_tree(&Mainnet).hash(),
    };
    let (chain_info, chain_info_rx) = tokio::sync::watch::channel(old_chain_info.clone());
    let read_state = tower::service_fn(move |request| {
        let chain_info = chain_info_rx.borrow().clone();
        async move {
            Ok::<_, BoxError>(match request {
                ReadRequest::ChainInfo => ReadResponse::ChainInfo(chain_info),
                other => unreachable!("unexpected read request: {other:?}"),
            })
        }
    });
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    // Background preparation is not under test: answer it without rejecting the template.
    let verifier = tower::service_fn(|_| async {
        Err::<Hash, BoxError>("verifier unavailable in this test".into())
    });
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _queue) = TestRpcImpl::new_for_tests(
        Mainnet,
        mining::Config {
            miner_address: Some(ZcashAddress::from_transparent_p2pkh(
                NetworkType::Main,
                [0x7e; 20],
            )),
            ..Default::default()
        },
        false,
        "0.0.1",
        "long poll test",
        Buffer::new(mempool, 1),
        Buffer::new(state, 1),
        Buffer::new(read_state, 1),
        Buffer::new(verifier, 1),
        sync,
        tip,
        MockAddressBookPeers::default(),
        rx,
        None,
    );

    let old_template = rpc
        .get_block_template(None)
        .await
        .unwrap()
        .try_into_template()
        .unwrap();
    assert_eq!(old_template.previous_block_hash, old_tip);

    // A block lands. The state and the tip watch move on, but the mempool hasn't processed it.
    chain_info.send_modify(|info| {
        info.tip_height = new_height;
        info.tip_hash = new_tip;
    });
    tip_sender.send_best_tip_height(new_height);
    tip_sender.send_best_tip_hash(new_tip);

    let long_poll = rpc.get_block_template(Some(GetBlockTemplateParameters::new(
        GetBlockTemplateRequestMode::Template,
        None,
        vec![],
        Some(old_template.long_poll_id),
        None,
    )));
    let new_template = tokio::time::timeout(Duration::from_secs(2), long_poll)
        .await
        .expect("a long poll from the old tip answers without waiting for the mempool")
        .unwrap()
        .try_into_template()
        .unwrap();

    assert_eq!(new_template.previous_block_hash, new_tip);
    assert_eq!(new_template.height, new_height.next().unwrap().0);
    assert!(
        new_template.transactions.is_empty(),
        "the first template on a new tip is coinbase-only, like a long poll woken by the tip"
    );
    assert_eq!(new_template.submit_old, Some(false));
    drop(mempool_tip);
}

/// The `mining_template` trace records each returned template and each new tip a request sees,
/// under that request's ID.
#[tokio::test]
async fn template_trace_records_the_tip_to_template_path() {
    let _init_guard = zakura_test::init();
    let old_tip = Hash([1; 32]);
    let new_tip = Hash([2; 32]);
    let old_height = NetworkUpgrade::Nu5.activation_height(&Mainnet).unwrap();
    let new_height = old_height.next().unwrap();

    let (tip, tip_sender) = MockChainTip::new();
    tip_sender.send_best_tip_height(old_height);
    tip_sender.send_best_tip_hash(old_tip);
    tip_sender.send_estimated_distance_to_network_chain_tip(Some(0));
    tip_sender.send_best_tip_block_time(chrono::Utc::now());
    let mut sync = MockSyncStatus::default();
    sync.set_is_close_to_tip(true);

    // The mempool stays at the old tip, and counts its requests.
    let (mempool_calls, mut calls) = tokio::sync::watch::channel(0);
    let mempool = tower::service_fn(move |_| {
        mempool_calls.send_modify(|calls| *calls += 1);
        async move {
            Ok::<_, BoxError>(mempool::Response::FullTransactions {
                transactions: vec![],
                transaction_dependencies: Default::default(),
                last_seen_tip_hash: old_tip,
            })
        }
    });
    let old_chain_info = GetBlockTemplateChainInfo {
        value_pools: Default::default(),
        expected_difficulty: CompactDifficulty::from(ExpandedDifficulty::from(U256::one())),
        tip_height: old_height,
        tip_hash: old_tip,
        cur_time: 1654008617.into(),
        min_time: 1654008606.into(),
        max_time: 1654008728.into(),
        chain_history_root: fake_history_tree(&Mainnet).hash(),
    };
    let (chain_info, chain_info_rx) = tokio::sync::watch::channel(old_chain_info);
    let read_state = tower::service_fn(move |request| {
        let chain_info = chain_info_rx.borrow().clone();
        async move {
            Ok::<_, BoxError>(match request {
                ReadRequest::ChainInfo => ReadResponse::ChainInfo(chain_info),
                other => unreachable!("unexpected read request: {other:?}"),
            })
        }
    });
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    // Background preparation is not under test: answer it without rejecting the template.
    let verifier = tower::service_fn(|_| async {
        Err::<Hash, BoxError>("verifier unavailable in this test".into())
    });
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _queue) = TestRpcImpl::new_for_tests(
        Mainnet,
        mining::Config {
            miner_address: Some(ZcashAddress::from_transparent_p2pkh(
                NetworkType::Main,
                [0x7e; 20],
            )),
            ..Default::default()
        },
        false,
        "0.0.1",
        "template trace test",
        Buffer::new(mempool, 1),
        Buffer::new(state, 1),
        Buffer::new(read_state, 1),
        Buffer::new(verifier, 1),
        sync,
        tip,
        MockAddressBookPeers::default(),
        rx,
        None,
    );
    let (trace_tx, mut trace_rx) = tokio::sync::mpsc::channel(16);
    let rpc = rpc.with_template_trace(zakura_jsonl_trace::JsonlEventEmitter::new(
        zakura_jsonl_trace::JsonlTracer::new(trace_tx),
        "test",
    ));
    let long_poll_params = |template: &BlockTemplateResponse| {
        Some(GetBlockTemplateParameters::new(
            GetBlockTemplateRequestMode::Template,
            None,
            vec![],
            Some(template.long_poll_id),
            None,
        ))
    };

    let initial = rpc
        .get_block_template(None)
        .await
        .unwrap()
        .try_into_template()
        .unwrap();

    // A long poll waits on the old tip until a block lands.
    let long_poll = tokio::spawn({
        let rpc = rpc.clone();
        let params = long_poll_params(&initial);
        async move { rpc.get_block_template(params).await }
    });
    tokio::time::timeout(Duration::from_secs(1), calls.wait_for(|calls| *calls >= 2))
        .await
        .expect("the long poll fetches the mempool before it waits")
        .unwrap();
    chain_info.send_modify(|info| {
        info.tip_height = new_height;
        info.tip_hash = new_tip;
    });
    tip_sender.send_best_tip_height(new_height);
    tip_sender.send_best_tip_hash(new_tip);
    let woken = tokio::time::timeout(Duration::from_secs(2), long_poll)
        .await
        .expect("the new tip wakes the long poll")
        .unwrap()
        .unwrap()
        .try_into_template()
        .unwrap();

    // A long poll that names the old tip answers at once.
    let stale = rpc
        .get_block_template(long_poll_params(&initial))
        .await
        .unwrap()
        .try_into_template()
        .unwrap();

    let mut rows = Vec::new();
    while let Ok(written) = trace_rx.try_recv() {
        assert_eq!(written.file_name, "mining_template.jsonl");
        let row: serde_json::Value =
            serde_json::from_slice(&written.line).expect("each trace row is JSON");
        rows.push(row);
    }
    assert_eq!(rows.len(), 5, "{rows:#?}");

    let full = &rows[0];
    assert_eq!(full["event"], "gbt_full_returned");
    assert_eq!(full["tip_hash"], old_tip.to_string());
    assert_eq!(full["work_id"], initial.work_id.as_str());
    assert_eq!(full["tx_count"], 0);
    assert_eq!(full["wait_reason"], "immediate");
    for field in ["selection_us", "permit_wait_us", "build_us", "total_us"] {
        assert!(full[field].is_u64(), "{field}: {full}");
    }

    for (rows, template) in [(&rows[1..3], &woken), (&rows[3..5], &stale)] {
        let (woke, empty) = (&rows[0], &rows[1]);
        assert_eq!(woke["event"], "gbt_tip_woke");
        assert_eq!(woke["tip_height"], new_height.0);
        assert_eq!(woke["tip_hash"], new_tip.to_string());
        assert_eq!(empty["event"], "gbt_empty_returned");
        assert_eq!(empty["request_id"], woke["request_id"]);
        assert_ne!(empty["request_id"], full["request_id"]);
        assert_eq!(empty["tip_hash"], new_tip.to_string());
        assert_eq!(empty["work_id"], template.work_id.as_str());
        assert!(empty["permit_wait_us"].is_u64(), "{empty}");
        assert!(empty["build_us"].is_u64(), "{empty}");
        assert!(template.transactions.is_empty());
    }
    assert_ne!(rows[1]["request_id"], rows[3]["request_id"]);
}

#[tokio::test]
async fn template_rejection_wakes_long_poll_and_validates_recovery() {
    check_template_rejection_recovery(false).await;
}

#[tokio::test]
async fn template_rejection_before_long_poll_is_not_lost() {
    check_template_rejection_recovery(true).await;
}

async fn check_template_rejection_recovery(reject_before_poll: bool) {
    let _init_guard = zakura_test::init();
    let parent = Hash([1; 32]);
    let (tip, tip_sender) = MockChainTip::new();
    let height = NetworkUpgrade::Nu5.activation_height(&Mainnet).unwrap();
    tip_sender.send_best_tip_height(height);
    tip_sender.send_best_tip_hash(parent);
    tip_sender.send_estimated_distance_to_network_chain_tip(Some(0));
    tip_sender.send_best_tip_block_time(chrono::Utc::now());
    let mut sync = MockSyncStatus::default();
    sync.set_is_close_to_tip(true);
    let (mempool_calls, mut calls) = tokio::sync::watch::channel(0);
    let mempool = tower::service_fn(move |_| {
        mempool_calls.send_modify(|calls| *calls += 1);
        async move {
            Ok::<_, BoxError>(mempool::Response::FullTransactions {
                transactions: vec![],
                transaction_dependencies: Default::default(),
                last_seen_tip_hash: parent,
            })
        }
    });
    let chain_info = GetBlockTemplateChainInfo {
        value_pools: Default::default(),
        expected_difficulty: CompactDifficulty::from(ExpandedDifficulty::from(U256::one())),
        tip_height: height,
        tip_hash: parent,
        cur_time: 1654008617.into(),
        min_time: 1654008606.into(),
        max_time: 1654008728.into(),
        chain_history_root: fake_history_tree(&Mainnet).hash(),
    };
    let read_state = tower::service_fn(move |request| {
        let chain_info = chain_info.clone();
        async move {
            Ok::<_, BoxError>(match request {
                ReadRequest::ChainInfo => ReadResponse::ChainInfo(chain_info),
                // Fallback recovery confirms a failed proposal against committed state.
                ReadRequest::Tip => {
                    ReadResponse::Tip(Some((chain_info.tip_height, chain_info.tip_hash)))
                }
                other => unreachable!("unexpected read request: {other:?}"),
            })
        }
    });
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut verifier: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, queue) = TestRpcImpl::new_for_tests(
        Mainnet,
        mining::Config {
            miner_address: Some(ZcashAddress::from_transparent_p2pkh(
                NetworkType::Main,
                [0x7e; 20],
            )),
            ..Default::default()
        },
        false,
        "0.0.1",
        "withdrawal test",
        Buffer::new(mempool, 1),
        Buffer::new(state, 1),
        Buffer::new(read_state, 1),
        Buffer::new(verifier.clone(), 1),
        sync,
        tip,
        MockAddressBookPeers::default(),
        rx,
        None,
    );
    let initial = rpc
        .get_block_template(None)
        .await
        .unwrap()
        .try_into_template()
        .unwrap();
    let preparation = verifier
        .expect_request_that(|request| matches!(request, zakura_consensus::Request::Prepare { .. }))
        .await;
    preparation.respond_error("verifier temporarily unavailable".into());
    let retry = rpc
        .get_block_template(None)
        .await
        .unwrap()
        .try_into_template()
        .unwrap();
    let preparation = verifier
        .expect_request_that(|request| matches!(request, zakura_consensus::Request::Prepare { .. }))
        .await;
    assert!(!rpc.mining_template_rejected(&initial.work_id));
    assert_eq!(retry.long_poll_id, initial.long_poll_id);
    let initial = retry;
    let mut preparation = Some(preparation);
    let old_id = initial.long_poll_id;
    let work_id = initial.work_id.clone();
    let rejection = || {
        Box::new(RouterError::Block {
            source: Box::new(zakura_consensus::BlockError::DuplicateTransaction.into()),
        }) as BoxError
    };
    if reject_before_poll {
        preparation.take().unwrap().respond_error(rejection());
        tokio::time::timeout(
            Duration::from_secs(1),
            rpc.wait_for_mining_template_withdrawal(Some(&work_id)),
        )
        .await
        .unwrap();
    }
    let long_poll = tokio::spawn({
        let rpc = rpc.clone();
        async move {
            rpc.get_block_template(Some(GetBlockTemplateParameters::new(
                GetBlockTemplateRequestMode::Template,
                None,
                vec![],
                Some(old_id),
                None,
            )))
            .await
        }
    });
    if !reject_before_poll {
        tokio::time::timeout(Duration::from_secs(1), async {
            while *calls.borrow_and_update() < 3 {
                calls.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
        preparation.take().unwrap().respond_error(rejection());
    }
    tokio::time::timeout(
        Duration::from_secs(1),
        rpc.wait_for_mining_template_withdrawal(Some(&work_id)),
    )
    .await
    .unwrap();
    assert!(rpc.mining_template_rejected(&work_id));
    assert!(!rpc.mining_template_rejected("newer-work"));
    let fallback = verifier.expect_request_that(|request| {
        matches!(request, zakura_consensus::Request::Prepare { block, .. } if block.view().transactions().len() == 1)
    }).await;
    assert!(
        !long_poll.is_finished(),
        "recovery must wait for validation"
    );
    fallback.respond(Hash([2; 32]));
    let replacement = tokio::time::timeout(Duration::from_secs(1), long_poll)
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .try_into_template()
        .unwrap();
    assert_eq!(replacement.submit_old, Some(false));
    assert_ne!(replacement.long_poll_id, old_id);
    assert!(replacement.transactions.is_empty());

    // A failed fallback must never reach a miner.
    let recovery = tokio::spawn({
        let rpc = rpc.clone();
        async move { rpc.get_block_template(None).await }
    });
    verifier
        .expect_request_that(|request| matches!(request, zakura_consensus::Request::Prepare { .. }))
        .await
        .respond_error("fallback unavailable".into());
    assert!(tokio::time::timeout(Duration::from_secs(1), recovery)
        .await
        .unwrap()
        .unwrap()
        .is_err());
    queue.abort();
}

#[test]
fn test_networks_ignore_tip_age() {
    let (tip, tip_sender) = MockChainTip::new();
    tip_sender.send_best_tip_height(Height(1));
    tip_sender.send_best_tip_block_time(chrono::Utc::now() - chrono::Duration::days(30));

    crate::methods::types::get_block_template::check_synced_to_tip(
        &Network::new_default_testnet(),
        tip,
    )
    .expect("test networks serve templates regardless of tip age");
}

async fn gbt_with(net: Network, addr: ZcashAddress) {
    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    let mut mock_sync_status = MockSyncStatus::default();
    mock_sync_status.set_is_close_to_tip(true);

    let mining_conf = crate::config::mining::Config {
        miner_address: Some(addr.clone()),
        extra_coinbase_data: None,
        miner_memo: None,
        internal_miner: true,
        optimistic_block_inventory: true,
        miner_mesh: false,
        miner_mesh_gateways: Vec::new(),
        miner_mesh_template_nodes: Vec::new(),
    };

    // nu5 block height
    let fake_tip_height = NetworkUpgrade::Nu5
        .activation_height(&net)
        .expect("nu5 activation height");
    // nu5 block hash
    let fake_tip_hash =
        Hash::from_hex("0000000000d723156d9b65ffcf4984da7a19675ed7e2f06d9e5d5188af087bf8").unwrap();
    //  nu5 block time + 1
    let fake_min_time = DateTime32::from(1654008606);
    // nu5 block time + 12
    let fake_cur_time = DateTime32::from(1654008617);
    // nu5 block time + 123
    let fake_max_time = DateTime32::from(1654008728);
    let fake_difficulty = CompactDifficulty::from(ExpandedDifficulty::from(U256::one()));

    let (mock_tip, mock_tip_sender) = MockChainTip::new();
    mock_tip_sender.send_best_tip_height(fake_tip_height);
    mock_tip_sender.send_best_tip_hash(fake_tip_hash);
    mock_tip_sender.send_estimated_distance_to_network_chain_tip(Some(0));
    mock_tip_sender.send_best_tip_block_time(chrono::Utc::now());

    // Init RPC
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = TestRpcImpl::new_for_tests(
        net.clone(),
        mining_conf,
        Default::default(),
        "0.0.1",
        "RPC test",
        Buffer::new(mempool.clone(), 1),
        state.clone(),
        Buffer::new(read_state.clone(), 1),
        MockService::build().for_unit_tests(),
        mock_sync_status.clone(),
        mock_tip,
        MockAddressBookPeers::default(),
        rx,
        None,
    );

    // Fake the ChainInfo response
    let make_mock_read_state_request_handler = || {
        let mut read_state = read_state.clone();

        async move {
            read_state
                .expect_request_that(|req| matches!(req, ReadRequest::ChainInfo))
                .await
                .respond(ReadResponse::ChainInfo(GetBlockTemplateChainInfo {
                    value_pools: Default::default(),
                    expected_difficulty: fake_difficulty,
                    tip_height: fake_tip_height,
                    tip_hash: fake_tip_hash,
                    cur_time: fake_cur_time,
                    min_time: fake_min_time,
                    max_time: fake_max_time,
                    chain_history_root: fake_history_tree(&Mainnet).hash(),
                }));
        }
    };

    let make_mock_mempool_request_handler = |transactions, last_seen_tip_hash| {
        let mut mempool = mempool.clone();
        async move {
            mempool
                .expect_request(mempool::Request::FullTransactions)
                .await
                .respond(mempool::Response::FullTransactions {
                    transactions,
                    transaction_dependencies: Default::default(),
                    last_seen_tip_hash,
                });
        }
    };

    let get_block_template_fut = rpc.get_block_template(None);
    let (get_block_template, ..) = tokio::join!(
        get_block_template_fut,
        make_mock_mempool_request_handler(vec![], fake_tip_hash),
        make_mock_read_state_request_handler(),
    );

    let GetBlockTemplateResponse::TemplateMode(get_block_template) =
        get_block_template.expect("unexpected error in getblocktemplate RPC call")
    else {
        panic!(
            "this getblocktemplate call without parameters should return the `TemplateMode` variant of the response"
        )
    };

    let coinbase_addr = ZcashAddress::from(
        Transaction::zcash_deserialize(get_block_template.coinbase_txn.data.as_ref())
            .expect("coinbase transaction data should be deserializable")
            .outputs()
            .first()
            .expect("coinbase tx should have at least one output")
            .address(&net)
            .expect("coinbase tx output should have an address"),
    );

    assert_eq!(coinbase_addr, addr);

    assert_eq!(get_block_template.capabilities, CAPABILITIES_FIELD.to_vec());
    assert_eq!(get_block_template.version, ZCASH_BLOCK_VERSION);
    assert!(get_block_template.transactions.is_empty());
    assert_eq!(
        get_block_template.target,
        ExpandedDifficulty::from_hex(
            "0000000000000000000000000000000000000000000000000000000000000001"
        )
        .expect("test vector is valid")
    );
    assert_eq!(get_block_template.min_time, fake_min_time);
    assert_eq!(get_block_template.mutable, MUTABLE_FIELD.to_vec());
    assert_eq!(get_block_template.nonce_range, NONCE_RANGE_FIELD);
    assert_eq!(get_block_template.sigop_limit, MAX_BLOCK_SIGOPS);
    assert_eq!(get_block_template.size_limit, MAX_BLOCK_BYTES);
    assert_eq!(get_block_template.cur_time, fake_cur_time);
    assert_eq!(
        get_block_template.bits,
        CompactDifficulty::from_hex("01010000").expect("test vector is valid")
    );
    assert_eq!(get_block_template.height, 1687105); // nu5 height
    assert_eq!(get_block_template.max_time, fake_max_time);

    // Coinbase transaction checks.
    assert!(get_block_template.coinbase_txn.required);
    assert!(!get_block_template.coinbase_txn.data.as_ref().is_empty());
    assert_eq!(get_block_template.coinbase_txn.depends.len(), 0);

    let taddr = match MinerAddress::try_from_zcash_address(&net, addr.clone())
        .expect("address should be convertible")
    {
        MinerAddress::Transparent(taddr)
        | MinerAddress::Unified {
            transparent: Some(taddr),
            ..
        } => taddr,
        MinerAddress::Tex(data) => TransparentAddress::PublicKeyHash(data),
        _ => panic!("address should have a transparent component"),
    };

    if matches!(taddr, TransparentAddress::PublicKeyHash(_)) {
        // there is one sig operation if miner address is p2pkh.
        assert_eq!(get_block_template.coinbase_txn.sigops, 1);
    } else {
        // everything in the coinbase is p2sh.
        assert_eq!(get_block_template.coinbase_txn.sigops, 0);
    }

    // Coinbase transaction checks for empty blocks.
    assert_eq!(
        get_block_template.coinbase_txn.fee,
        Amount::<NonNegative>::zero()
    );

    // The gate compares the tip's block time with the local clock. Each case stays at least a
    // minute away from the boundary, so time passing during the test can't change the result.
    let request_template = |tip_age: Option<chrono::Duration>| {
        mock_tip_sender.send_best_tip_block_time(tip_age.map(|age| chrono::Utc::now() - age));
        async {
            tokio::join!(
                rpc.get_block_template(None),
                make_mock_mempool_request_handler(vec![], fake_tip_hash),
                make_mock_read_state_request_handler(),
            )
            .0
        }
    };

    request_template(Some(
        chrono::Duration::hours(6) - chrono::Duration::minutes(1),
    ))
    .await
    .expect("a tip just inside the tip-age window is accepted");

    request_template(Some(-chrono::Duration::hours(1)))
        .await
        .expect("a tip with a block time ahead of the local clock is accepted");

    mock_sync_status.set_is_close_to_tip(false);
    request_template(Some(chrono::Duration::zero()))
        .await
        .expect("a fresh tip is accepted regardless of other node state");
    mock_sync_status.set_is_close_to_tip(true);

    mock_tip_sender.send_best_tip_block_time(None);
    let get_block_template_sync_error = rpc
        .get_block_template(None)
        .await
        .expect_err("needs an error when the tip has no block time");

    assert!(
        get_block_template_sync_error
            .message()
            .contains("no chain tip available yet"),
        "unexpected error: {get_block_template_sync_error:?}"
    );

    mock_tip_sender.send_best_tip_block_time(
        chrono::Utc::now() - chrono::Duration::hours(6) - chrono::Duration::minutes(1),
    );
    let get_block_template_sync_error = rpc
        .get_block_template(None)
        .await
        .expect_err("needs an error when the tip is older than the tip-age window");

    assert_eq!(
        get_block_template_sync_error.code(),
        ErrorCode::ServerError(-10).code()
    );

    let get_block_template_sync_error = rpc
        .get_block_template(Some(GetBlockTemplateParameters {
            mode: GetBlockTemplateRequestMode::Proposal,
            ..Default::default()
        }))
        .await
        .expect_err("needs an error when called in proposal mode without data");

    assert_eq!(
        get_block_template_sync_error.code(),
        ErrorCode::InvalidParams.code()
    );

    let get_block_template_sync_error = rpc
        .get_block_template(Some(GetBlockTemplateParameters {
            data: Some(HexData("".into())),
            ..Default::default()
        }))
        .await
        .expect_err("needs an error when passing in block data in template mode");

    assert_eq!(
        get_block_template_sync_error.code(),
        ErrorCode::InvalidParams.code()
    );

    // The long poll id is valid, so it returns a state error instead
    let get_block_template_sync_error = rpc
        .get_block_template(Some(GetBlockTemplateParameters {
            // This must parse as a LongPollId.
            // It must be the correct length and have hex/decimal digits.
            long_poll_id: Some(
                "0".repeat(LONG_POLL_ID_LENGTH)
                    .parse()
                    .expect("unexpected invalid LongPollId"),
            ),
            ..Default::default()
        }))
        .await
        .expect_err("needs an error when the state is empty");

    assert_eq!(
        get_block_template_sync_error.code(),
        ErrorCode::ServerError(-10).code()
    );

    // Try getting mempool transactions with a different tip hash

    let tx = Arc::new(Transaction::V1 {
        inputs: vec![],
        outputs: vec![],
        lock_time: transaction::LockTime::unlocked(),
    });

    let unmined_tx: UnminedTx = tx.clone().into();

    let conventional_actions = zip317::conventional_actions(unmined_tx.transaction());

    let verified_unmined_tx = VerifiedUnminedTx {
        transaction: unmined_tx,
        miner_fee: 0.try_into().unwrap(),
        legacy_sigop_count: 0,
        p2sh_sigop_count: 0,
        conventional_actions,
        unpaid_actions: 0,
        fee_weight_ratio: 1.0,
        time: None,
        height: None,
        spent_outputs: std::sync::Arc::new(vec![]),
    };

    let next_fake_tip_hash =
        Hash::from_hex("0000000000b6a5024aa412120b684a509ba8fd57e01de07bc2a84e4d3719a9f1").unwrap();

    mock_sync_status.set_is_close_to_tip(true);

    mock_tip_sender.send_estimated_distance_to_network_chain_tip(Some(0));
    mock_tip_sender.send_best_tip_block_time(chrono::Utc::now());

    let (get_block_template, ..) = tokio::join!(
        rpc.get_block_template(None),
        make_mock_mempool_request_handler(vec![verified_unmined_tx], next_fake_tip_hash),
        make_mock_read_state_request_handler(),
    );

    let GetBlockTemplateResponse::TemplateMode(get_block_template) =
        get_block_template.expect("unexpected error in getblocktemplate RPC call")
    else {
        panic!(
            "this getblocktemplate call without parameters should return the `TemplateMode` variant of the response"
        )
    };

    // mempool transactions should be omitted if the tip hash in the GetChainInfo response from the state
    // does not match the `last_seen_tip_hash` in the FullTransactions response from the mempool.
    assert!(get_block_template.transactions.is_empty());

    mempool.expect_no_requests().await;
}

/// The actual RPC lifecycle cannot finish verification until the test releases it, but
/// the real checkpoint verifier and state writer must already publish a readable local block.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_commit_is_announced_before_verification_returns_to_rpc() {
    let _init = zakura_test::init();
    let zakura_state::InitializedState {
        state,
        read_state: read,
        latest_chain_tip: tip,
        block_announcements: mut announcements,
        ..
    } = zakura_state::init_test_services(&Mainnet).await;
    let (verifier, _, _, _) = zakura_consensus::router::init_test(
        zakura_consensus::Config::default(),
        &Mainnet,
        state.clone(),
    )
    .await;
    let verifier = crate::tests::test_rpc::TestBlockVerifier::new(verifier);
    let release = Arc::new(tokio::sync::Notify::new());
    let committed = Arc::new(tokio::sync::Notify::new());
    let held_verifier = tower::service_fn({
        let release = release.clone();
        let committed = committed.clone();
        move |request| {
            let verifier = verifier.clone();
            let release = release.clone();
            let committed = committed.clone();
            async move {
                let hash = verifier.oneshot(request).await?;
                committed.notify_one();
                release.notified().await;
                Ok::<_, BoxError>(hash)
            }
        }
    });
    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (early_tx, mut early_rx) = tokio::sync::mpsc::unbounded_channel();
    let (rpc, queue_task) = TestRpcImpl::new_for_tests(
        Mainnet,
        Default::default(),
        false,
        "0.0.1",
        "RPC test",
        Buffer::new(mempool, 1),
        state,
        Buffer::new(read.clone(), 1),
        held_verifier,
        MockSyncStatus::default(),
        tip,
        MockAddressBookPeers::default(),
        rx,
        Some(early_tx),
    );
    let rpc = Arc::new(rpc);
    let bytes = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES.to_vec();
    let size = bytes.len();
    let caller = tokio::spawn({
        let rpc = rpc.clone();
        async move { rpc.submit_block(HexData(bytes), None).await }
    });
    let announcement = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        announcements.recv(false),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(announcement.hash, Mainnet.genesis_hash());
    assert_eq!(
        announcement.origin,
        zakura_state::BlockOrigin::LocalSubmission { size }
    );
    assert!(matches!(
        read.oneshot(ReadRequest::BlockInfo(announcement.hash.into()))
            .await
            .unwrap(),
        ReadResponse::BlockInfo(Some(_))
    ));
    committed.notified().await;
    assert!(!caller.is_finished());
    assert!(
        early_rx.try_recv().is_err(),
        "checkpoint commits need no RPC notification"
    );
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    assert!(rpc.gbt.reserve_mined_submission(announcement.hash).is_err());
    release.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        loop {
            if let Ok(guard) = rpc.gbt.reserve_mined_submission(announcement.hash) {
                drop(guard);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("verification releases capacity even when its RPC caller was cancelled");
    assert!(futures::poll!(Box::pin(announcements.recv(true))).is_pending());
    assert!(early_rx.try_recv().is_err());
    queue_task.abort();
}

#[tokio::test]
async fn rpc_submitblock_cancellation_keeps_verification_ownership() {
    let _init_guard = zakura_test::init();
    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut verifier: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (mined_tx, mut mined_rx) = tokio::sync::mpsc::unbounded_channel();
    let (rpc, queue_task) = TestRpcImpl::new_for_tests(
        Mainnet,
        Default::default(),
        false,
        "0.0.1",
        "RPC test",
        Buffer::new(mempool, 1),
        Buffer::new(state, 1),
        Buffer::new(read_state, 1),
        verifier.clone(),
        MockSyncStatus::default(),
        NoChainTip,
        MockAddressBookPeers::default(),
        rx,
        Some(mined_tx),
    );
    let rpc = Arc::new(rpc);
    let bytes = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES.to_vec();
    let request = tokio::spawn({
        let rpc = rpc.clone();
        let bytes = bytes.clone();
        async move { rpc.submit_block(HexData(bytes), None).await }
    });
    let response = verifier
        .expect_request_that(|request| {
            matches!(request, zakura_consensus::Request::CommitMined { .. })
        })
        .await;
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    assert_eq!(
        rpc.submit_block(HexData(bytes.clone()), None)
            .await
            .unwrap(),
        SubmitBlockErrorResponse::DuplicateInconclusive.into()
    );
    response.respond(Mainnet.genesis_hash());
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        loop {
            if let Ok(guard) = rpc.gbt.reserve_mined_submission(Mainnet.genesis_hash()) {
                drop(guard);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("completed verification releases its reservation");
    assert!(
        mined_rx.try_recv().is_err(),
        "RPC emits no final commit notification"
    );

    let request = tokio::spawn({
        let rpc = rpc.clone();
        async move { rpc.submit_block(HexData(bytes), None).await }
    });
    verifier
        .expect_request_that(|request| {
            matches!(request, zakura_consensus::Request::CommitMined { .. })
        })
        .await
        .respond(Err(Box::new(RouterError::Block {
            source: Box::new(zakura_consensus::VerifyBlockError::Commit(
                zakura_state::CommitBlockError::MissingMinedParent,
            )),
        }) as BoxError));
    assert_eq!(
        request.await.unwrap().unwrap(),
        SubmitBlockErrorResponse::Inconclusive.into()
    );
    queue_task.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_submitblock_errors() {
    let _init_guard = zakura_test::init();

    // Create a continuous chain of mainnet blocks from genesis
    let blocks: Vec<Arc<Block>> = zakura_test::vectors::CONTINUOUS_MAINNET_BLOCKS
        .values()
        .map(|block_bytes| block_bytes.zcash_deserialize_into().unwrap())
        .collect();

    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    // Create a populated state service
    let (state, read_state, tip, _) = zakura_state::populated_state(blocks, &Mainnet).await;

    // Init RPCs
    let (block_verifier_router, _, _, _) = zakura_consensus::router::init_test(
        zakura_consensus::Config::default(),
        &Mainnet,
        state.clone(),
    )
    .await;

    // Init RPC
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (mined_tx, mut mined_rx) = tokio::sync::mpsc::unbounded_channel();
    let (rpc, _) = TestRpcImpl::new_for_tests(
        Mainnet,
        Default::default(),
        Default::default(),
        "0.0.1",
        "RPC test",
        Buffer::new(mempool.clone(), 1),
        state.clone(),
        Buffer::new(read_state.clone(), 1),
        block_verifier_router,
        MockSyncStatus::default(),
        tip.clone(),
        MockAddressBookPeers::default(),
        rx,
        Some(mined_tx),
    );

    // Try to submit pre-populated blocks and assert that it responds with duplicate.
    for &block_bytes in zakura_test::vectors::CONTINUOUS_MAINNET_BLOCKS.values() {
        let submit_block_response = rpc.submit_block(HexData(block_bytes.into()), None).await;

        assert_eq!(
            submit_block_response,
            Ok(SubmitBlockErrorResponse::Duplicate.into())
        );
    }

    let submit_block_response = rpc
        .submit_block(
            HexData(zakura_test::vectors::BAD_BLOCK_MAINNET_202_BYTES.to_vec()),
            None,
        )
        .await;

    assert_eq!(
        submit_block_response,
        Ok(SubmitBlockErrorResponse::Rejected.into())
    );

    // Rejected blocks must not produce early announcements.
    let event = tokio::time::timeout(std::time::Duration::from_millis(500), mined_rx.recv()).await;
    assert!(
        event.is_err(),
        "rejected submissions must not send mined-block events: {event:?}"
    );

    mempool.expect_no_requests().await;

    // See zakurad::tests::acceptance::submit_block for success case.
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_client_proposal_can_submit_solution() {
    let _init_guard = zakura_test::init();

    let network = testnet::Parameters::build()
        .to_network()
        .expect("the default testnet parameters are valid");
    let candidate: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
        .zcash_deserialize_into()
        .expect("the genesis test vector is valid");
    let mut block_verifier_router: MockService<_, _, _, BoxError> =
        MockService::build().for_unit_tests();
    let submit_block_channel = types::submit_block::EarlyMinedBlockChannel::new();
    let mined_block_sender = submit_block_channel.sender();
    let mut mined_block_events = submit_block_channel.receiver();
    let pending_blocks = PendingBlockRegistry::default();

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = TestRpcImpl::new_for_tests(
        network.clone(),
        Default::default(),
        Default::default(),
        "0.0.1",
        "RPC test",
        MockService::build().for_unit_tests(),
        MockService::build().for_unit_tests(),
        MockService::build().for_unit_tests(),
        block_verifier_router.clone(),
        MockSyncStatus::default(),
        NoChainTip,
        MockAddressBookPeers::default(),
        rx,
        Some(mined_block_sender),
    );
    let rpc = rpc.with_pending_blocks(pending_blocks.clone());

    let proposal = rpc.get_block_template(Some(GetBlockTemplateParameters {
        mode: GetBlockTemplateRequestMode::Proposal,
        data: Some(HexData(
            candidate
                .zcash_serialize_to_vec()
                .expect("candidate serialization succeeds"),
        )),
        work_id: Some("proposal-work".to_owned()),
        ..Default::default()
    }));
    let mut proposal_verifier = block_verifier_router.clone();
    let proposal_candidate = candidate.clone();
    let prepare = async move {
        let request = proposal_verifier
            .expect_request_that(|request| {
                matches!(
                    request,
                    zakura_consensus::Request::Prepare {
                        source: zakura_consensus::PreparedCandidateSource::ClientProposal,
                        ..
                    }
                )
            })
            .await;
        request.respond(proposal_candidate.hash());
    };
    let (proposal, ()) = tokio::join!(proposal, prepare);
    assert!(matches!(
        proposal,
        Ok(GetBlockTemplateResponse::ProposalMode(response)) if response.is_valid()
    ));

    let stale = rpc
        .submit_solution(SubmitSolutionParameters {
            work_id: "missing-work".to_owned(),
            header: HexData(
                candidate
                    .header
                    .zcash_serialize_to_vec()
                    .expect("header serialization succeeds"),
            ),
        })
        .await;
    assert_eq!(stale, Ok(SubmitSolutionErrorResponse::StaleWork.into()));

    let mut header_with_trailing_byte = candidate
        .header
        .zcash_serialize_to_vec()
        .expect("header serialization succeeds");
    header_with_trailing_byte.push(0);
    let malformed = rpc
        .submit_solution(SubmitSolutionParameters {
            work_id: "proposal-work".to_owned(),
            header: HexData(header_with_trailing_byte),
        })
        .await;
    assert_eq!(malformed, Ok(SubmitSolutionErrorResponse::Rejected.into()));

    let mut changed_header = *candidate.header;
    changed_header.version ^= 1;
    let mismatch = rpc
        .submit_solution(SubmitSolutionParameters {
            work_id: "proposal-work".to_owned(),
            header: HexData(
                changed_header
                    .zcash_serialize_to_vec()
                    .expect("header serialization succeeds"),
            ),
        })
        .await;
    assert_eq!(
        mismatch,
        Ok(SubmitSolutionErrorResponse::CandidateMismatch.into())
    );

    let candidate_hash = candidate.hash();
    let submission = tokio::spawn(async move {
        rpc.submit_solution(SubmitSolutionParameters {
            work_id: "proposal-work".to_owned(),
            header: HexData(
                candidate
                    .header
                    .zcash_serialize_to_vec()
                    .expect("header serialization succeeds"),
            ),
        })
        .await
    });
    let verifier_response = block_verifier_router
        .expect_request_that(|request| {
            matches!(
                request,
                zakura_consensus::Request::CommitMined {
                    block,
                    ..
                } if block.hash() == candidate_hash
            )
        })
        .await;
    let admission = match verifier_response.request() {
        zakura_consensus::Request::CommitMined { admission, .. } => admission.clone(),
        _ => unreachable!("the request matcher requires CommitMined"),
    };
    // Consensus can authorize a proposal whose content also matches a server candidate.
    // The work ID only reconstructs the body; it does not grant relay authorization.
    admission.authorize_optimistic_relay();
    admission.admit_for_test();

    let early_event =
        tokio::time::timeout(std::time::Duration::from_secs(1), mined_block_events.recv())
            .await
            .expect("state admission promptly sends an early inventory event")
            .expect("state admission sends an early inventory event");
    let EarlyMinedBlock {
        hash,
        size,
        pending,
        submission: submission_method,
        ..
    } = early_event;
    assert_eq!(hash, candidate_hash);
    assert_eq!(
        Some(size),
        pending_blocks
            .get(candidate_hash)
            .map(|block| block.zcash_serialized_size()),
        "the event carries the submitted block's size"
    );
    assert_eq!(submission_method, MinedBlockSubmission::CompactHeader);
    let served = pending_blocks
        .get_for_peer(candidate_hash)
        .expect("state admitted this body for early relay");
    assert_eq!(served.hash(), candidate_hash);
    let permit = served
        .pending_send
        .expect("pending writes remain revocable");
    assert_eq!(permit, pending.send_permit());
    assert!(
        permit.attempt_checksum().is_none(),
        "the admitted body can use its shared checksum"
    );
    assert!(pending.is_valid());

    verifier_response.respond(candidate_hash);
    assert_eq!(
        submission.await.expect("the RPC task completes"),
        Ok(SubmitSolutionResponse::Accepted)
    );
    assert_eq!(pending_blocks.get(candidate_hash), None);
    assert!(
        mined_block_events.try_recv().is_err(),
        "RPC emits only early announcements"
    );
}

/// Disabling optimistic relay keeps admitted ordinary submissions out of temporary serving,
/// while preserving verification, response mapping, and reservation cleanup on either outcome.
#[tokio::test(start_paused = true)]
async fn ordinary_submission_without_optimistic_relay_still_validates_and_releases_capacity() {
    let _init_guard = zakura_test::init();
    let candidate: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
        .zcash_deserialize_into()
        .unwrap();
    let mut verifier: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let channel = types::submit_block::EarlyMinedBlockChannel::new();
    let sender = channel.sender();
    let mut events = channel.receiver();
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, queue) = TestRpcImpl::new_for_tests(
        Mainnet,
        crate::config::mining::Config {
            optimistic_block_inventory: false,
            ..Default::default()
        },
        false,
        "0.0.1",
        "disabled early relay test",
        MockService::build().for_unit_tests(),
        MockService::build().for_unit_tests(),
        MockService::build().for_unit_tests(),
        verifier.clone(),
        MockSyncStatus::default(),
        NoChainTip,
        MockAddressBookPeers::default(),
        rx,
        Some(sender),
    );
    for accepted in [false, true] {
        let submission = tokio::spawn({
            let rpc = rpc.clone();
            let candidate = candidate.clone();
            async move {
                rpc.run_mined_block_lifecycle(
                    candidate,
                    std::time::Instant::now(),
                    MinedBlockSubmission::FullBlock,
                    None,
                )
                .await
            }
        });
        let response = verifier
            .expect_request_that(|request| {
                matches!(request, zakura_consensus::Request::CommitMined { .. })
            })
            .await;
        let zakura_consensus::Request::CommitMined { admission, .. } = response.request() else {
            unreachable!("the matcher requires normal mined verification")
        };
        admission.authorize_optimistic_relay();
        admission.admit_for_test();
        assert!(
            tokio::time::timeout(Duration::from_secs(1), events.recv())
                .await
                .is_err(),
            "authorization and admission cannot bypass the disabled relay setting"
        );
        assert!(rpc.gbt.pending_blocks().get(candidate.hash()).is_none());
        assert!(
            !submission.is_finished(),
            "ordinary submission still waits for verification"
        );
        if accepted {
            response.respond(candidate.hash());
        } else {
            response.respond_error("contextual verification rejected the block".into());
        }
        assert_eq!(
            submission.await.unwrap().unwrap(),
            if accepted {
                SubmitBlockResponse::Accepted
            } else {
                SubmitBlockErrorResponse::Rejected.into()
            }
        );
        assert!(rpc.gbt.pending_blocks().get(candidate.hash()).is_none());
        assert!(events.try_recv().is_err());
    }
    queue.abort();
}

/// A verifier that completes in the same poll as admission must never advertise a pending body.
#[tokio::test]
async fn completed_mined_verification_precedes_admission() {
    let _init_guard = zakura_test::init();
    let candidate: Arc<Block> = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
        .zcash_deserialize_into()
        .expect("the genesis block is valid");
    for (trusted, committed) in [(false, true), (false, false), (true, true), (true, false)] {
        let verifier = tower::service_fn(move |request: zakura_consensus::Request| async move {
            let zakura_consensus::Request::CommitMined {
                block, admission, ..
            } = request
            else {
                panic!("a submission must use CommitMined");
            };
            admission.authorize_optimistic_relay();
            admission.admit_for_test();
            if committed {
                Ok::<_, BoxError>(block.hash())
            } else {
                Err(RouterError::from(zakura_consensus::VerifyBlockError::from(
                    zakura_consensus::BlockError::DuplicateTransaction,
                ))
                .into())
            }
        });
        let channel = types::submit_block::EarlyMinedBlockChannel::new();
        let sender = channel.sender();
        let mut events = channel.receiver();
        let (_tx, rx) = tokio::sync::watch::channel(None);
        let (rpc, _queue) = TestRpcImpl::new_for_tests(
            Mainnet,
            Default::default(),
            false,
            "0.0.1",
            "completion priority test",
            MockService::build().for_unit_tests(),
            MockService::build().for_unit_tests(),
            MockService::build().for_unit_tests(),
            verifier,
            MockSyncStatus::default(),
            NoChainTip,
            MockAddressBookPeers::default(),
            rx,
            Some(sender),
        );
        let result = if trusted {
            rpc.submit_trusted_block(&candidate.zcash_serialize_to_vec().unwrap())
                .await
                .unwrap_or_else(|_| {
                    panic!("the fixture is structurally valid and capacity is available")
                })
        } else {
            rpc.run_mined_block_lifecycle(
                candidate.clone(),
                std::time::Instant::now(),
                MinedBlockSubmission::CompactHeader,
                None,
            )
            .await
            .expect("the RPC returns its verification response")
        };
        if committed {
            assert_eq!(result, SubmitBlockResponse::Accepted);
        } else {
            assert_eq!(result, SubmitBlockErrorResponse::Rejected.into());
        }
        assert!(matches!(
            events.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        assert_eq!(rpc.gbt.pending_blocks().get(candidate.hash()), None);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_validateaddress() {
    let _init_guard = zakura_test::init();

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = mock_rpc(
        Mainnet,
        MockService::build().for_unit_tests(),
        MockService::build().for_unit_tests(),
        MockService::build().for_unit_tests(),
        NoChainTip,
        rx,
    );

    // t1 address: valid
    let validate_address = rpc
        .validate_address("t1fMAAnYrpwt1HQ8ZqxeFqVSSi6PQjwTLUm".to_string())
        .await
        .expect("we should have a validate_address::Response");

    assert!(
        validate_address.is_valid,
        "t1 address should be valid on Mainnet"
    );

    // t3 address: valid
    let validate_address = rpc
        .validate_address("t3fqvkzrrNaMcamkQMwAyHRjfDdM2xQvDTR".to_string())
        .await
        .expect("we should have a validate_address::Response");

    assert!(
        validate_address.is_valid,
        "Mainnet founder address should be valid on Mainnet"
    );

    // t2 address: invalid
    let validate_address = rpc
        .validate_address("t2UNzUUx8mWBCRYPRezvA363EYXyEpHokyi".to_string())
        .await
        .expect("We should have a validate_address::Response");

    assert_eq!(
        validate_address,
        ValidateAddressResponse::invalid(),
        "Testnet founder address should be invalid on Mainnet"
    );

    // tex address: valid
    let validate_address = rpc
        .validate_address("tex1s2rt77ggv6q989lr49rkgzmh5slsksa9khdgte".to_string())
        .await
        .expect("we should have a validate_address::Response");

    assert!(
        validate_address.is_valid,
        "ZIP-230 sample address should be valid on Mainnet"
    );

    // sprout address: invalid
    let validate_address = rpc
        .validate_address(
            "zs1z7rejlpsa98s2rrrfkwmaxu53e4ue0ulcrw0h4x5g8jl04tak0d3mm47vdtahatqrlkngh9slya"
                .to_string(),
        )
        .await
        .expect("We should have a validate_address::Response");

    assert_eq!(
        validate_address,
        ValidateAddressResponse::invalid(),
        "Sapling address should be invalid on Mainnet"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_validateaddress_regtest() {
    let _init_guard = zakura_test::init();

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = mock_rpc(
        Testnet(Arc::new(
            Parameters::new_regtest(Default::default())
                .expect("failed to build regtest parameters"),
        )),
        MockService::build().for_unit_tests(),
        MockService::build().for_unit_tests(),
        MockService::build().for_unit_tests(),
        NoChainTip,
        rx,
    );

    // t1 address: invalid
    let validate_address = rpc
        .validate_address("t1fMAAnYrpwt1HQ8ZqxeFqVSSi6PQjwTLUm".to_string())
        .await
        .expect("we should have a validate_address::Response");

    assert_eq!(
        validate_address,
        ValidateAddressResponse::invalid(),
        "t1 address should be invalid on Regtest"
    );

    // t3 address: invalid
    let validate_address = rpc
        .validate_address("t3fqvkzrrNaMcamkQMwAyHRjfDdM2xQvDTR".to_string())
        .await
        .expect("we should have a validate_address::Response");

    assert_eq!(
        validate_address,
        ValidateAddressResponse::invalid(),
        "Mainnet founder address should be invalid on Regtest"
    );

    // t2 address: valid
    let validate_address = rpc
        .validate_address("t2UNzUUx8mWBCRYPRezvA363EYXyEpHokyi".to_string())
        .await
        .expect("We should have a validate_address::Response");

    assert!(
        validate_address.is_valid,
        "t2 address should be valid on Regtest"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_z_validateaddress() {
    let _init_guard = zakura_test::init();

    // Init RPC
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = mock_rpc(
        Mainnet,
        MockService::build().for_unit_tests(),
        MockService::build().for_unit_tests(),
        MockService::build().for_unit_tests(),
        NoChainTip,
        rx,
    );

    // t1 address: valid
    let z_validate_address = rpc
        .z_validate_address("t1fMAAnYrpwt1HQ8ZqxeFqVSSi6PQjwTLUm".to_string())
        .await
        .expect("we should have a validate_address::Response");

    assert!(
        z_validate_address.is_valid,
        "t1 address should be valid on Mainnet"
    );

    // t3 address: valid
    let z_validate_address = rpc
        .z_validate_address("t3fqvkzrrNaMcamkQMwAyHRjfDdM2xQvDTR".to_string())
        .await
        .expect("we should have a z_validate_address::Response");

    assert!(
        z_validate_address.is_valid,
        "Mainnet founder address should be valid on Mainnet"
    );

    // t2 address: invalid
    let z_validate_address = rpc
        .z_validate_address("t2UNzUUx8mWBCRYPRezvA363EYXyEpHokyi".to_string())
        .await
        .expect("We should have a z_validate_address::Response");

    assert_eq!(
        z_validate_address,
        ZValidateAddressResponse::invalid(),
        "Testnet founder address should be invalid on Mainnet"
    );

    // tex address: valid
    let z_validate_address = rpc
        .z_validate_address("tex1s2rt77ggv6q989lr49rkgzmh5slsksa9khdgte".to_string())
        .await
        .expect("we should have a z_validate_address::Response");

    assert!(
        z_validate_address.is_valid,
        "ZIP-230 sample address should be valid on Mainnet"
    );

    // sprout address: invalid
    let z_validate_address = rpc
        .z_validate_address("zcWsmqT4X2V4jgxbgiCzyrAfRT1vi1F4sn7M5Pkh66izzw8Uk7LBGAH3DtcSMJeUb2pi3W4SQF8LMKkU2cUuVP68yAGcomL".to_string())
        .await
        .expect("We should have a validate_address::Response");

    assert_eq!(
        z_validate_address,
        ZValidateAddressResponse::invalid(),
        "Sprout address should be invalid on Mainnet"
    );

    // sapling address: valid
    let z_validate_address = rpc
        .z_validate_address(
            "zs1z7rejlpsa98s2rrrfkwmaxu53e4ue0ulcrw0h4x5g8jl04tak0d3mm47vdtahatqrlkngh9slya"
                .to_string(),
        )
        .await
        .expect("We should have a validate_address::Response");

    assert!(
        z_validate_address.is_valid,
        "Sapling address should be valid on Mainnet"
    );

    // unified address: valid
    let z_validate_address = rpc
        .z_validate_address("u1c4ndwzy9hx70zjdtq4qt4x3c7zm0fnh85g9thsc8sunjcpk905w898pdvw82gdpj2p0mggs9tm23u6mzwk3xn4q25fq4czglssz5l6rlj268wfamxn7z4pvmgxwfl55xf0ua2u03afw66579fplkh8mvx2tp6t8er3zvvvtvf8e43mjv7n32st3zpvamfpvmxdrnzesakax8jrq3l3e".to_string())
        .await
        .expect("We should have a validate_address::Response");

    assert!(
        z_validate_address.is_valid,
        "Unified address should be valid on Mainnet"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_z_validateaddress_regtest() {
    let _init_guard = zakura_test::init();

    // Init RPC
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = mock_rpc(
        Testnet(Arc::new(
            Parameters::new_regtest(Default::default())
                .expect("failed to build regtest parameters"),
        )),
        MockService::build().for_unit_tests(),
        MockService::build().for_unit_tests(),
        MockService::build().for_unit_tests(),
        NoChainTip,
        rx,
    );

    // tm address (P2PKH): valid
    let z_validate_address = rpc
        .z_validate_address("tmVqEASZxBNKFTbmASZikGa5fPLkd68iJyx".to_string())
        .await
        .expect("we should have a validate_address::Response");

    assert!(
        z_validate_address.is_valid,
        "tm address (P2PKH) should be valid on Regtest"
    );

    // t2 address (P2SH): valid
    let z_validate_address = rpc
        .z_validate_address("t2MjoXQ2iDrjG9QXNZNCY9io8ecN4FJYK1u".to_string())
        .await
        .expect("we should have a z_validate_address::Response");

    assert!(
        z_validate_address.is_valid(),
        "t2 address (P2SH) should be valid on Regtest"
    );

    // sapling address: valid
    let z_validate_address = rpc
        .z_validate_address(
            "zregtestsapling1jalqhycwumq3unfxlzyzcktq3n478n82k2wacvl8gwfxk6ahshkxmtp2034qj28n7gl92ka5wca"
                .to_string(),
        )
        .await
        .expect("We should have a validate_address::Response");

    assert!(
        z_validate_address.is_valid,
        "Sapling address should be valid on Regtest"
    );

    // unified address: valid
    let z_validate_address = rpc
        .z_validate_address("uregtest1njwg60x0jarhyuuxrcdvw854p68cgdfe85822lmclc7z9vy9xqr7t49n3d97k2dwlee82skwwe0ens0rc06p4vr04tvd3j9ckl3qry83ckay4l4ngdq9atg7vuj9z58tfjs0mnsgyrnprtqfv8almu564z498zy6tp2aa569tk8fyhdazyhytel2m32awe4kuy6qq996um3ljaajj36".to_string())
        .await
        .expect("We should have a validate_address::Response");

    assert!(
        z_validate_address.is_valid,
        "Unified address should be valid on Regtest"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_getdifficulty() {
    let _init_guard = zakura_test::init();

    let read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    let mut mock_sync_status = MockSyncStatus::default();
    mock_sync_status.set_is_close_to_tip(true);

    #[allow(clippy::unnecessary_struct_initialization)]
    let mining_conf = mining::Config {
        miner_address: None,
        extra_coinbase_data: None,
        miner_memo: None,
        internal_miner: true,
        optimistic_block_inventory: true,
        miner_mesh: false,
        miner_mesh_gateways: Vec::new(),
        miner_mesh_template_nodes: Vec::new(),
    };

    // nu5 block height
    let fake_tip_height = NetworkUpgrade::Nu5.activation_height(&Mainnet).unwrap();
    // nu5 block hash
    let fake_tip_hash =
        Hash::from_hex("0000000000d723156d9b65ffcf4984da7a19675ed7e2f06d9e5d5188af087bf8").unwrap();
    //  nu5 block time + 1
    let fake_min_time = DateTime32::from(1654008606);
    // nu5 block time + 12
    let fake_cur_time = DateTime32::from(1654008617);
    // nu5 block time + 123
    let fake_max_time = DateTime32::from(1654008728);

    let (mock_tip, mock_tip_sender) = MockChainTip::new();
    mock_tip_sender.send_best_tip_height(fake_tip_height);
    mock_tip_sender.send_best_tip_hash(fake_tip_hash);
    mock_tip_sender.send_estimated_distance_to_network_chain_tip(Some(0));

    // Init RPC
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = TestRpcImpl::new_for_tests(
        Mainnet,
        mining_conf,
        Default::default(),
        "0.0.1",
        "RPC test",
        MockService::build().for_unit_tests(),
        MockService::build().for_unit_tests(),
        Buffer::new(read_state.clone(), 1),
        MockService::build().for_unit_tests(),
        mock_sync_status,
        mock_tip,
        MockAddressBookPeers::default(),
        rx,
        None,
    );

    // Fake the ChainInfo response: smallest numeric difficulty
    // (this is invalid on mainnet and testnet under the consensus rules)
    let fake_difficulty = CompactDifficulty::from(ExpandedDifficulty::from(U256::MAX));
    let mut read_state1 = read_state.clone();
    let mock_read_state_request_handler = async move {
        read_state1
            .expect_request_that(|req| matches!(req, ReadRequest::ChainInfo))
            .await
            .respond(ReadResponse::ChainInfo(GetBlockTemplateChainInfo {
                value_pools: Default::default(),
                expected_difficulty: fake_difficulty,
                tip_height: fake_tip_height,
                tip_hash: fake_tip_hash,
                cur_time: fake_cur_time,
                min_time: fake_min_time,
                max_time: fake_max_time,
                chain_history_root: fake_history_tree(&Mainnet).hash(),
            }));
    };

    let get_difficulty_fut = rpc.get_difficulty();
    let (get_difficulty, ..) = tokio::join!(get_difficulty_fut, mock_read_state_request_handler,);

    // Our implementation is slightly different to `zcashd`, so we require 6 significant figures
    // of accuracy in our unit tests. (Most clients will hide more than 2-3.)
    assert_eq!(format!("{:.9}", get_difficulty.unwrap()), "0.000122072");

    // Fake the ChainInfo response: difficulty limit - smallest valid difficulty
    let pow_limit = ParameterDifficulty::target_difficulty_limit(&Mainnet);
    let fake_difficulty = pow_limit.into();
    let mut read_state2 = read_state.clone();
    let mock_read_state_request_handler = async move {
        read_state2
            .expect_request_that(|req| matches!(req, ReadRequest::ChainInfo))
            .await
            .respond(ReadResponse::ChainInfo(GetBlockTemplateChainInfo {
                value_pools: Default::default(),
                expected_difficulty: fake_difficulty,
                tip_height: fake_tip_height,
                tip_hash: fake_tip_hash,
                cur_time: fake_cur_time,
                min_time: fake_min_time,
                max_time: fake_max_time,
                chain_history_root: fake_history_tree(&Mainnet).hash(),
            }));
    };

    let get_difficulty_fut = rpc.get_difficulty();
    let (get_difficulty, ..) = tokio::join!(get_difficulty_fut, mock_read_state_request_handler,);

    assert_eq!(format!("{:.5}", get_difficulty.unwrap()), "1.00000");

    // Fake the ChainInfo response: fractional difficulty
    let fake_difficulty = pow_limit * 2 / 3;
    let mut read_state3 = read_state.clone();
    let mock_read_state_request_handler = async move {
        read_state3
            .expect_request_that(|req| matches!(req, ReadRequest::ChainInfo))
            .await
            .respond(ReadResponse::ChainInfo(GetBlockTemplateChainInfo {
                value_pools: Default::default(),
                expected_difficulty: fake_difficulty.into(),
                tip_height: fake_tip_height,
                tip_hash: fake_tip_hash,
                cur_time: fake_cur_time,
                min_time: fake_min_time,
                max_time: fake_max_time,
                chain_history_root: fake_history_tree(&Mainnet).hash(),
            }));
    };

    let get_difficulty_fut = rpc.get_difficulty();
    let (get_difficulty, ..) = tokio::join!(get_difficulty_fut, mock_read_state_request_handler,);

    assert_eq!(format!("{:.5}", get_difficulty.unwrap()), "1.50000");

    // Fake the ChainInfo response: large integer difficulty
    let fake_difficulty = pow_limit / 4096;
    let mut read_state4 = read_state.clone();
    let mock_read_state_request_handler = async move {
        read_state4
            .expect_request_that(|req| matches!(req, ReadRequest::ChainInfo))
            .await
            .respond(ReadResponse::ChainInfo(GetBlockTemplateChainInfo {
                value_pools: Default::default(),
                expected_difficulty: fake_difficulty.into(),
                tip_height: fake_tip_height,
                tip_hash: fake_tip_hash,
                cur_time: fake_cur_time,
                min_time: fake_min_time,
                max_time: fake_max_time,
                chain_history_root: fake_history_tree(&Mainnet).hash(),
            }));
    };

    let get_difficulty_fut = rpc.get_difficulty();
    let (get_difficulty, ..) = tokio::join!(get_difficulty_fut, mock_read_state_request_handler,);

    assert_eq!(format!("{:.2}", get_difficulty.unwrap()), "4096.00");
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_z_listunifiedreceivers() {
    let _init_guard = zakura_test::init();

    // Init RPC
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = mock_rpc(
        Mainnet,
        MockService::build().for_unit_tests(),
        MockService::build().for_unit_tests(),
        MockService::build().for_unit_tests(),
        NoChainTip,
        rx,
    );

    // invalid address
    assert!(rpc
        .z_list_unified_receivers("invalid string for an address".to_string())
        .await
        .is_err());

    // address taken from https://github.com/zcash-hackworks/zcash-test-vectors/blob/master/test-vectors/zcash/unified_address.json#L4
    let response = rpc.z_list_unified_receivers("u1l8xunezsvhq8fgzfl7404m450nwnd76zshscn6nfys7vyz2ywyh4cc5daaq0c7q2su5lqfh23sp7fkf3kt27ve5948mzpfdvckzaect2jtte308mkwlycj2u0eac077wu70vqcetkxf".to_string()).await.unwrap();
    assert_eq!(*response.orchard(), None);
    assert_eq!(
        *response.sapling(),
        Some(String::from(
            "zs1mrhc9y7jdh5r9ece8u5khgvj9kg0zgkxzdduyv0whkg7lkcrkx5xqem3e48avjq9wn2rukydkwn"
        ))
    );
    assert_eq!(
        *response.p2pkh(),
        Some(String::from("t1V9mnyk5Z5cTNMCkLbaDwSskgJZucTLdgW"))
    );
    assert_eq!(*response.p2sh(), None);

    // address taken from https://github.com/zcash-hackworks/zcash-test-vectors/blob/master/test-vectors/zcash/unified_address.json#L39
    let response = rpc.z_list_unified_receivers("u12acx92vw49jek4lwwnjtzm0cssn2wxfneu7ryj4amd8kvnhahdrq0htsnrwhqvl92yg92yut5jvgygk0rqfs4lgthtycsewc4t57jyjn9p2g6ffxek9rdg48xe5kr37hxxh86zxh2ef0u2lu22n25xaf3a45as6mtxxlqe37r75mndzu9z2fe4h77m35c5mrzf4uqru3fjs39ednvw9ay8nf9r8g9jx8rgj50mj098exdyq803hmqsek3dwlnz4g5whc88mkvvjnfmjldjs9hm8rx89ctn5wxcc2e05rcz7m955zc7trfm07gr7ankf96jxwwfcqppmdefj8gc6508gep8ndrml34rdpk9tpvwzgdcv7lk2d70uh5jqacrpk6zsety33qcc554r3cls4ajktg03d9fye6exk8gnve562yadzsfmfh9d7v6ctl5ufm9ewpr6se25c47huk4fh2hakkwerkdd2yy3093snsgree5lt6smejfvse8v".to_string()).await.unwrap();
    assert_eq!(
        *response.orchard(),
        Some(String::from(
            "u10c5q7qkhu6f0ktaz7jqu4sfsujg0gpsglzudmy982mku7t0uma52jmsaz8h24a3wa7p0jwtsjqt8shpg25cvyexzlsw3jtdz4v6w70lv"
        ))
    );
    assert_eq!(*response.sapling(), None);
    assert_eq!(
        *response.p2pkh(),
        Some(String::from("t1dMjwmwM2a6NtavQ6SiPP8i9ofx4cgfYYP"))
    );
    assert_eq!(*response.p2sh(), None);
}

/// Check that `z_listunifiedreceivers` returns an RPC error (instead of panicking and
/// aborting `zakurad`) when given a unified address whose Sapling receiver has a valid
/// length and typecode but a non-canonical Jubjub `pk_d`.
///
/// The unified-address decoder validates only the typecode and length of inner receivers,
/// not their contents, so this used to reach `sapling_crypto::PaymentAddress::from_bytes`
/// returning `None` and then panic on `.expect(...)`. Under `panic = "abort"` (Zebra's
/// release and dev profiles) that aborts the process.
///
/// Regression test for
/// [GHSA-c8w6-x74f-vmg3](https://github.com/ZcashFoundation/zebra/security/advisories/GHSA-c8w6-x74f-vmg3).
#[tokio::test(flavor = "multi_thread")]
async fn rpc_z_listunifiedreceivers_rejects_bad_sapling_receiver() {
    use zcash_address::unified::{Address as UnifiedAddress, Encoding, Receiver};

    let _init_guard = zakura_test::init();

    // Construct a Sapling receiver whose 43 bytes pass the typecode/length checks
    // performed by `unified::Encoding::decode`, but whose trailing 32 bytes are not a
    // canonical Jubjub `DiversifiedTransmissionKey`. `0xFF` * 32 is the simplest such
    // value: `sapling_crypto::PaymentAddress::from_bytes` returns `None`.
    let mut bad_sapling = [0u8; 43];
    bad_sapling[..11].copy_from_slice(&[0x11; 11]);
    bad_sapling[11..].copy_from_slice(&[0xFF; 32]);

    let unified = UnifiedAddress::try_from_items(
        zcash_address::unified::Revision::R0,
        vec![zcash_address::unified::Uitem::Data(Receiver::Sapling(
            bad_sapling,
        ))],
    )
    .expect("unified container construction does not validate inner bytes");
    let encoded = unified.encode(&NetworkType::Main);

    // Init RPC
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = mock_rpc(
        Mainnet,
        MockService::build().for_unit_tests(),
        MockService::build().for_unit_tests(),
        MockService::build().for_unit_tests(),
        NoChainTip,
        rx,
    );

    let result = rpc.z_list_unified_receivers(encoded).await;
    assert!(
        result.is_err(),
        "z_listunifiedreceivers must return an error for a malformed Sapling receiver, \
         got {result:?}",
    );
}

/// Check that `z_listunifiedreceivers` refuses a Revision 2 unified address that carries
/// Address Expiry metadata, because the single-receiver addresses it answers with could
/// not carry the expiry, and that it still lists the receivers of one without expiry.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_z_listunifiedreceivers_refuses_expiring_revision_2_addresses() {
    use zcash_address::unified::{
        Address as UnifiedAddress, Container, Encoding, MetadataItem, Revision, Uitem,
    };

    let _init_guard = zakura_test::init();

    // The Revision 0 test vector from `rpc_z_listunifiedreceivers`, with an Orchard and a
    // P2PKH receiver.
    let (_, _, r0) = UnifiedAddress::decode("u12acx92vw49jek4lwwnjtzm0cssn2wxfneu7ryj4amd8kvnhahdrq0htsnrwhqvl92yg92yut5jvgygk0rqfs4lgthtycsewc4t57jyjn9p2g6ffxek9rdg48xe5kr37hxxh86zxh2ef0u2lu22n25xaf3a45as6mtxxlqe37r75mndzu9z2fe4h77m35c5mrzf4uqru3fjs39ednvw9ay8nf9r8g9jx8rgj50mj098exdyq803hmqsek3dwlnz4g5whc88mkvvjnfmjldjs9hm8rx89ctn5wxcc2e05rcz7m955zc7trfm07gr7ankf96jxwwfcqppmdefj8gc6508gep8ndrml34rdpk9tpvwzgdcv7lk2d70uh5jqacrpk6zsety33qcc554r3cls4ajktg03d9fye6exk8gnve562yadzsfmfh9d7v6ctl5ufm9ewpr6se25c47huk4fh2hakkwerkdd2yy3093snsgree5lt6smejfvse8v")
        .expect("the test vector decodes");
    let r2 = |metadata: Vec<MetadataItem>| {
        let mut items = r0.items_as_parsed().to_vec();
        items.extend(metadata.into_iter().map(Uitem::Metadata));
        UnifiedAddress::try_from_items(Revision::R2, items)
            .expect("a valid Revision 2 address")
            .encode(&NetworkType::Main)
    };

    // Init RPC
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = mock_rpc(
        Mainnet,
        MockService::build().for_unit_tests(),
        MockService::build().for_unit_tests(),
        MockService::build().for_unit_tests(),
        NoChainTip,
        rx,
    );

    for expiry in [
        MetadataItem::ExpiryHeight(3_000_000),
        MetadataItem::ExpiryTime(1_900_000_000),
    ] {
        let result = rpc.z_list_unified_receivers(r2(vec![expiry.clone()])).await;
        assert!(
            result.is_err(),
            "an address with {expiry:?} must be refused, got {result:?}",
        );
    }

    let response = rpc
        .z_list_unified_receivers(r2(Vec::new()))
        .await
        .expect("a Revision 2 address without expiry is listed");
    assert_eq!(
        *response.orchard(),
        Some(String::from(
            "u10c5q7qkhu6f0ktaz7jqu4sfsujg0gpsglzudmy982mku7t0uma52jmsaz8h24a3wa7p0jwtsjqt8shpg25cvyexzlsw3jtdz4v6w70lv"
        ))
    );
    assert_eq!(
        *response.p2pkh(),
        Some(String::from("t1dMjwmwM2a6NtavQ6SiPP8i9ofx4cgfYYP"))
    );
}

/// A PQ receiver of either a known or an unknown scheme preserves the other receivers.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_z_listunifiedreceivers_accepts_pq_scheme_bytes() {
    use zcash_address::unified::{
        Address, Container, Encoding, PqReceiver, Receiver, Revision, Uitem,
    };

    let _init_guard = zakura_test::init();
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = mock_rpc(
        Mainnet,
        MockService::build().for_unit_tests(),
        MockService::build().for_unit_tests(),
        MockService::build().for_unit_tests(),
        NoChainTip,
        rx,
    );
    // Orchard-only address from the ZIP 316 test vector above.
    let orchard_address = "u10c5q7qkhu6f0ktaz7jqu4sfsujg0gpsglzudmy982mku7t0uma52jmsaz8h24a3wa7p0jwtsjqt8shpg25cvyexzlsw3jtdz4v6w70lv";
    let (_, _, orchard) = Address::decode(orchard_address).unwrap();
    for scheme in [0x01, 0xff] {
        let mut payload = [0x5a; 33];
        payload[0] = scheme;
        let address = Address::try_from_items(
            Revision::R2,
            vec![
                orchard.items_as_parsed()[0].clone(),
                Uitem::Data(Receiver::PqTransparent(PqReceiver::from_bytes(payload))),
            ],
        )
        .expect("a PQ receiver can accompany Orchard")
        .encode(&NetworkType::Main);
        let response = rpc
            .z_list_unified_receivers(address)
            .await
            .expect("the RPC decodes the address");
        assert_eq!(response.orchard().as_deref(), Some(orchard_address));
        assert!(rpc
            .z_validate_address(response.orchard().clone().unwrap())
            .await
            .unwrap()
            .is_valid());
    }

    let malformed = Address::try_from_items(
        Revision::R2,
        vec![Uitem::Data(Receiver::Orchard([0x42; 43]))],
    )
    .unwrap()
    .encode(&NetworkType::Main);
    assert!(!rpc
        .z_validate_address(malformed.clone())
        .await
        .unwrap()
        .is_valid());
    let error = rpc.z_list_unified_receivers(malformed).await.unwrap_err();
    assert_eq!(
        error.code(),
        ErrorCode::from(crate::server::error::LegacyCode::InvalidParameter).code()
    );
    assert!(error.message().contains("invalid Orchard receiver"));
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_addnode() {
    let _init_guard = zakura_test::init();
    let network = Network::Testnet(Arc::new(
        testnet::Parameters::new_regtest(Default::default())
            .expect("failed to build regtest parameters"),
    ));

    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let zakura_state::InitializedState {
        state,
        read_state,
        latest_chain_tip: tip,
        ..
    } = zakura_state::init_test_services(&Mainnet).await;

    let (block_verifier_router, _, _, _) = zakura_consensus::router::init_test(
        zakura_consensus::Config::default(),
        &network,
        state.clone(),
    )
    .await;

    let mock_address_book =
        zakura_network::address_book_peers::mock::SharedMockAddressBookPeers::default();

    // Init RPC
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = RpcImpl::new(
        network,
        Default::default(),
        Default::default(),
        "0.0.1",
        "RPC test",
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        block_verifier_router,
        MockSyncStatus::default(),
        tip.clone(),
        mock_address_book,
        rx,
        None,
    );

    let get_peer_info = rpc
        .get_peer_info()
        .await
        .expect("We should have an array of addresses");

    assert_eq!(get_peer_info, []);

    let addr = PeerSocketAddr::from_str("127.0.0.1:9999").unwrap();

    // Call `add_node`
    rpc.add_node(addr, AddNodeCommand::Add)
        .await
        .expect("We should have an array of addresses");

    let get_peer_info = rpc
        .get_peer_info()
        .await
        .expect("We should have an array of addresses");

    assert_eq!(
        get_peer_info,
        [PeerInfo {
            addr,
            inbound: false,
            // Address book peers have no handshake height.
            startingheight: -1,
            // TODO: Fix this when mock address book provides other values
            pingtime: Some(0.1f64),
            pingwait: None,
            subver: None,
            version: None,
        }]
    );

    mempool.expect_no_requests().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rpc_gettxout() {
    let _init_guard = zakura_test::init();

    // Create a continuous chain of mainnet blocks from genesis
    let blocks: Vec<Arc<Block>> = zakura_test::vectors::CONTINUOUS_MAINNET_BLOCKS
        .values()
        .map(|block_bytes| block_bytes.zcash_deserialize_into().unwrap())
        .collect();

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (state, read_state, _, _) = zakura_state::populated_state(blocks.clone(), &Mainnet).await;

    let (tip, tip_sender) = MockChainTip::new();
    tip_sender.send_best_tip_height(Height(10));

    // Init RPC
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        tip,
        rx,
    );

    // TODO: Create a mempool test

    // Build a state test for all transactions
    let run_test_case = |_block_idx: usize, _block: Arc<Block>, tx: Arc<Transaction>| {
        let read_state = read_state.clone();
        let txid = tx.hash();
        let hex_txid = txid.encode_hex::<String>();

        let get_tx_out_req = rpc.get_tx_out(hex_txid.clone(), 0u32, Some(false));

        async move {
            let response = get_tx_out_req.await;
            let get_tx_output = response.expect("We should have a GetTxOut struct");

            let output_object = get_tx_output.0.unwrap();
            assert_eq!(
                output_object.value(),
                crate::methods::types::zec::Zec::from(tx.outputs()[0].value()).lossy_zec()
            );
            assert_eq!(
                output_object
                    .script_pub_key()
                    .as_ref()
                    .expect("legacy output must include scriptPubKey")
                    .hex()
                    .as_raw_bytes(),
                tx.outputs()[0].lock_script.as_raw_bytes()
            );
            assert!(output_object.pq().is_none());
            let depth_response = read_state
                .oneshot(zakura_state::ReadRequest::Depth(_block.hash()))
                .await
                .expect("state request should succeed");

            let zakura_state::ReadResponse::Depth(depth) = depth_response else {
                panic!("unexpected response to Depth request");
            };

            let expected_confirmations = 1 + depth.expect("depth should be Some");
            assert_eq!(output_object.confirmations(), expected_confirmations);
        }
    };

    // Run the tests for all transactions except the genesis block's coinbase
    for (block_idx, block) in blocks.iter().enumerate().skip(1) {
        for tx in block.transactions.iter() {
            run_test_case(block_idx, block.clone(), tx.clone()).await;
        }
    }

    // The queue task should continue without errors or panics
    let rpc_tx_queue_task_result = rpc_tx_queue.now_or_never();
    assert!(rpc_tx_queue_task_result.is_none());
}

/// `gettxout` returns an object with `pq` (and no `scriptPubKey`) for unspent post-quantum (PQ)
/// coins across the legacy/PQ index boundary, returns `null` for spent or out-of-range outputs,
/// and applies mempool spends and creations consistently with legacy outputs.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_gettxout_pq_outputs() {
    use zakura_chain::{
        parameters::NetworkUpgrade,
        transaction::{
            v7::{CoinbaseBundle, V7Fields},
            LockTime,
        },
        transparent::{OutPoint, Output, PqLock, PqOutput, PqParameters},
    };
    use zakura_node_services::mempool::{self, CreatedOrSpent};
    use zakura_state::MinedTx;

    let _init_guard = zakura_test::init();

    let mut mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state, 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx,
    );

    let tip_hash = Hash([0x42; 32]);
    let tip = (Height(500), tip_hash);
    let block_time = chrono::DateTime::from_timestamp(1_700_000_000, 0).expect("valid timestamp");

    let pq_out = |zatoshis: i64, commitment: u8| PqOutput {
        value: Amount::try_from(zatoshis).expect("valid amount"),
        lock: PqLock {
            parameters: PqParameters::Bonsai,
            commitment: [commitment; transparent::PQ_COMMITMENT_BYTES],
        },
    };
    let legacy_out = |zatoshis: i64| Output {
        value: Amount::try_from(zatoshis).expect("valid amount"),
        lock_script: transparent::Script::new(&[0x51]),
    };

    // Mixed v7 transaction: n = 2 legacy outputs (indices 0, 1) and m = 2 PQ outputs (indices 2, 3).
    let pq_0 = pq_out(20_000, 0xaa);
    let pq_1 = pq_out(30_000, 0xbb);
    let mixed_tx = Arc::new(Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1_000),
        inputs: Vec::new(),
        outputs: vec![legacy_out(10_000), legacy_out(15_000)],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            pq_outputs: vec![pq_0, pq_1],
            ..V7Fields::default()
        }),
    });
    let mixed_txid = mixed_tx.hash();
    let mixed_hex = mixed_txid.encode_hex::<String>();
    let mined_mixed = MinedTx::new(mixed_tx.clone().into(), Height(495), 6, block_time);

    // 1. Index n - 1 (1): legacy output returns scriptPubKey and omits pq.
    let call = {
        let rpc = rpc.clone();
        let hex = mixed_hex.clone();
        tokio::spawn(async move { rpc.get_tx_out(hex, 1, Some(false)).await })
    };
    read_state
        .expect_request(ReadRequest::Tip)
        .await
        .respond(ReadResponse::Tip(Some(tip)));
    read_state
        .expect_request(ReadRequest::Transaction(mixed_txid))
        .await
        .respond(ReadResponse::Transaction(Some(mined_mixed.clone())));
    read_state
        .expect_request(ReadRequest::IsTransparentOutputSpent(OutPoint {
            hash: mixed_txid,
            index: 1,
        }))
        .await
        .respond(ReadResponse::IsTransparentOutputSpent(false));
    let legacy_resp = call.await.unwrap().expect("legacy gettxout should succeed");
    let legacy_json = serde_json::to_value(&legacy_resp).unwrap();
    assert!(legacy_json.get("scriptPubKey").is_some());
    assert!(legacy_json.get("pq").is_none());
    assert_eq!(legacy_json["value"], 0.00015);
    assert_eq!(legacy_json["confirmations"], 6);
    assert_eq!(legacy_json["version"], 7);
    assert_eq!(legacy_json["coinbase"], false);
    assert_eq!(
        serde_json::from_value::<GetTxOutResponse>(legacy_json).unwrap(),
        legacy_resp
    );

    // 2. Index n (2) and index n + m - 1 (3): unspent PQ outputs return pq and omit scriptPubKey.
    for (index, expected_value, commitment_byte) in [(2u32, 0.0002, 0xaa), (3u32, 0.0003, 0xbb)] {
        let call = {
            let rpc = rpc.clone();
            let hex = mixed_hex.clone();
            tokio::spawn(async move { rpc.get_tx_out(hex, index, Some(false)).await })
        };
        read_state
            .expect_request(ReadRequest::Tip)
            .await
            .respond(ReadResponse::Tip(Some(tip)));
        read_state
            .expect_request(ReadRequest::Transaction(mixed_txid))
            .await
            .respond(ReadResponse::Transaction(Some(mined_mixed.clone())));
        read_state
            .expect_request(ReadRequest::IsTransparentOutputSpent(OutPoint {
                hash: mixed_txid,
                index,
            }))
            .await
            .respond(ReadResponse::IsTransparentOutputSpent(false));

        let resp = call.await.unwrap().expect("PQ gettxout should succeed");
        let json = serde_json::to_value(&resp).unwrap();
        assert!(json.get("scriptPubKey").is_none());
        assert_eq!(
            json,
            serde_json::json!({
                "bestblock": tip_hash.to_string(),
                "confirmations": 6,
                "value": expected_value,
                "pq": {
                    "parameterSet": "bonsai",
                    "format": 0,
                    "scheme": 1,
                    "commitment": format!("{commitment_byte:02x}").repeat(transparent::PQ_COMMITMENT_BYTES),
                },
                "version": 7,
                "coinbase": false,
            })
        );
        assert_eq!(
            serde_json::from_value::<GetTxOutResponse>(json).unwrap(),
            resp
        );
    }

    // 3. Index n + m (4): out-of-range returns null without querying spent state.
    let call = {
        let rpc = rpc.clone();
        let hex = mixed_hex.clone();
        tokio::spawn(async move { rpc.get_tx_out(hex, 4, Some(false)).await })
    };
    read_state
        .expect_request(ReadRequest::Tip)
        .await
        .respond(ReadResponse::Tip(Some(tip)));
    read_state
        .expect_request(ReadRequest::Transaction(mixed_txid))
        .await
        .respond(ReadResponse::Transaction(Some(mined_mixed.clone())));
    let oob_resp = call
        .await
        .unwrap()
        .expect("out-of-range gettxout should succeed");
    assert_eq!(
        serde_json::to_value(&oob_resp).unwrap(),
        serde_json::Value::Null
    );

    // 4. Spent PQ coin in state returns null.
    let call = {
        let rpc = rpc.clone();
        let hex = mixed_hex.clone();
        tokio::spawn(async move { rpc.get_tx_out(hex, 2, Some(false)).await })
    };
    read_state
        .expect_request(ReadRequest::Tip)
        .await
        .respond(ReadResponse::Tip(Some(tip)));
    read_state
        .expect_request(ReadRequest::Transaction(mixed_txid))
        .await
        .respond(ReadResponse::Transaction(Some(mined_mixed.clone())));
    read_state
        .expect_request(ReadRequest::IsTransparentOutputSpent(OutPoint {
            hash: mixed_txid,
            index: 2,
        }))
        .await
        .respond(ReadResponse::IsTransparentOutputSpent(true));
    let spent_resp = call
        .await
        .unwrap()
        .expect("spent PQ gettxout should succeed");
    assert_eq!(
        serde_json::to_value(&spent_resp).unwrap(),
        serde_json::Value::Null
    );

    // 5. PQ coin spent in mempool: null when include_mempool is true/default, object when false.
    for include_mempool in [None, Some(true)] {
        let call = {
            let rpc = rpc.clone();
            let hex = mixed_hex.clone();
            tokio::spawn(async move { rpc.get_tx_out(hex, 2, include_mempool).await })
        };
        mempool
            .expect_request(mempool::Request::UnspentOutput(OutPoint {
                hash: mixed_txid,
                index: 2,
            }))
            .await
            .respond(mempool::Response::TransparentOutput(Some(
                CreatedOrSpent::Spent,
            )));
        let resp = call
            .await
            .unwrap()
            .expect("mempool-spent gettxout should succeed");
        assert_eq!(
            serde_json::to_value(&resp).unwrap(),
            serde_json::Value::Null
        );
    }

    // With include_mempool = false, mempool is bypassed and the mined unspent PQ coin is returned.
    let call = {
        let rpc = rpc.clone();
        let hex = mixed_hex.clone();
        tokio::spawn(async move { rpc.get_tx_out(hex, 2, Some(false)).await })
    };
    read_state
        .expect_request(ReadRequest::Tip)
        .await
        .respond(ReadResponse::Tip(Some(tip)));
    read_state
        .expect_request(ReadRequest::Transaction(mixed_txid))
        .await
        .respond(ReadResponse::Transaction(Some(mined_mixed)));
    read_state
        .expect_request(ReadRequest::IsTransparentOutputSpent(OutPoint {
            hash: mixed_txid,
            index: 2,
        }))
        .await
        .respond(ReadResponse::IsTransparentOutputSpent(false));
    let unspent_when_mempool_excluded = call.await.unwrap().expect("state fallback should succeed");
    let obj = unspent_when_mempool_excluded
        .0
        .expect("unspent mined PQ coin must be returned when include_mempool is false");
    assert!(obj.script_pub_key().is_none());
    assert_eq!(
        obj.pq().as_ref().unwrap().commitment(),
        pq_0.lock.commitment
    );

    // 6. Unmined PQ output created in mempool: returned with confirmations = 0 when include_mempool is true,
    //    and null when include_mempool is false.
    let unmined_outpoint = OutPoint {
        hash: transaction::Hash([0x99; 32]),
        index: 0,
    };
    let unmined_hex = unmined_outpoint.hash.encode_hex::<String>();
    let mempool_pq = pq_out(50_000, 0xcc);
    let call = {
        let rpc = rpc.clone();
        let hex = unmined_hex.clone();
        tokio::spawn(async move { rpc.get_tx_out(hex, 0, Some(true)).await })
    };
    mempool
        .expect_request(mempool::Request::UnspentOutput(unmined_outpoint))
        .await
        .respond(mempool::Response::TransparentOutput(Some(
            CreatedOrSpent::CreatedPq {
                output: mempool_pq,
                tx_version: 7,
                last_seen_hash: tip_hash,
            },
        )));
    let mempool_resp = call
        .await
        .unwrap()
        .expect("mempool PQ gettxout should succeed");
    let mempool_json = serde_json::to_value(&mempool_resp).unwrap();
    assert!(mempool_json.get("scriptPubKey").is_none());
    assert_eq!(
        mempool_json,
        serde_json::json!({
            "bestblock": tip_hash.to_string(),
            "confirmations": 0,
            "value": 0.0005,
            "pq": {
                "parameterSet": "bonsai",
                "format": 0,
                "scheme": 1,
                "commitment": "cc".repeat(transparent::PQ_COMMITMENT_BYTES),
            },
            "version": 7,
            "coinbase": false,
        })
    );

    let call = {
        let rpc = rpc.clone();
        let hex = unmined_hex;
        tokio::spawn(async move { rpc.get_tx_out(hex, 0, Some(false)).await })
    };
    read_state
        .expect_request(ReadRequest::Tip)
        .await
        .respond(ReadResponse::Tip(Some(tip)));
    read_state
        .expect_request(ReadRequest::Transaction(unmined_outpoint.hash))
        .await
        .respond(ReadResponse::Transaction(None));
    let excluded_resp = call
        .await
        .unwrap()
        .expect("mempool-excluded gettxout should succeed");
    assert_eq!(
        serde_json::to_value(&excluded_resp).unwrap(),
        serde_json::Value::Null
    );

    // 7. PQ-only v7 coinbase transaction: index 0 has coinbase = true and pq, index 1 is null.
    let coinbase_pq = pq_out(100_000, 0xdd);
    let coinbase_tx = Arc::new(Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            coinbase: Some(
                CoinbaseBundle::new(
                    Height(500),
                    Amount::try_from(100_000).expect("valid amount"),
                    Vec::new(),
                    Vec::new(),
                    None,
                )
                .expect("valid coinbase"),
            ),
            pq_outputs: vec![coinbase_pq],
            ..V7Fields::default()
        }),
    });
    let cb_txid = coinbase_tx.hash();
    let cb_hex = cb_txid.encode_hex::<String>();
    let mined_cb = MinedTx::new(coinbase_tx.into(), Height(500), 1, block_time);

    let call = {
        let rpc = rpc.clone();
        let hex = cb_hex.clone();
        tokio::spawn(async move { rpc.get_tx_out(hex, 0, Some(false)).await })
    };
    read_state
        .expect_request(ReadRequest::Tip)
        .await
        .respond(ReadResponse::Tip(Some(tip)));
    read_state
        .expect_request(ReadRequest::Transaction(cb_txid))
        .await
        .respond(ReadResponse::Transaction(Some(mined_cb.clone())));
    read_state
        .expect_request(ReadRequest::IsTransparentOutputSpent(OutPoint {
            hash: cb_txid,
            index: 0,
        }))
        .await
        .respond(ReadResponse::IsTransparentOutputSpent(false));
    let cb_resp = call
        .await
        .unwrap()
        .expect("coinbase PQ gettxout should succeed");
    let cb_json = serde_json::to_value(&cb_resp).unwrap();
    assert!(cb_json.get("scriptPubKey").is_none());
    assert_eq!(cb_json["coinbase"], true);
    assert_eq!(cb_json["confirmations"], 1);
    assert_eq!(
        cb_json["pq"]["commitment"],
        "dd".repeat(transparent::PQ_COMMITMENT_BYTES)
    );

    let call = {
        let rpc = rpc.clone();
        tokio::spawn(async move { rpc.get_tx_out(cb_hex, 1, Some(false)).await })
    };
    read_state
        .expect_request(ReadRequest::Tip)
        .await
        .respond(ReadResponse::Tip(Some(tip)));
    read_state
        .expect_request(ReadRequest::Transaction(cb_txid))
        .await
        .respond(ReadResponse::Transaction(Some(mined_cb)));
    let cb_oob = call
        .await
        .unwrap()
        .expect("coinbase oob gettxout should succeed");
    assert_eq!(
        serde_json::to_value(&cb_oob).unwrap(),
        serde_json::Value::Null
    );

    mempool.expect_no_requests().await;
    read_state.expect_no_requests().await;
}

/// `getchaintips` maps every state-level tip to zcashd's JSON shape: the `height`,
/// `hash`, `branchlen`, and `status` fields, with zcashd's status spellings.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_getchaintips() {
    let _init_guard = zakura_test::init();

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx,
    );

    let get_chain_tips_future = tokio::spawn(async move { rpc.get_chain_tips().await });

    // One tip of every status the state can report.
    let state_tips = vec![
        ChainTipInfo {
            // Every byte differs, so the `hash` assertion below detects a hash that
            // is serialized in the wrong byte order.
            height: Height(1_000_412),
            hash: Hash(std::array::from_fn(|index| index as u8)),
            branch_len: 412,
            status: ChainTipStatus::HeadersOnly,
        },
        ChainTipInfo {
            height: Height(1_000_000),
            hash: Hash([0xa1; 32]),
            branch_len: 0,
            status: ChainTipStatus::Active,
        },
        ChainTipInfo {
            height: Height(999_998),
            hash: Hash([0xb7; 32]),
            branch_len: 2,
            status: ChainTipStatus::ValidFork,
        },
        ChainTipInfo {
            height: Height(999_995),
            hash: Hash([0xc3; 32]),
            branch_len: 5,
            status: ChainTipStatus::Invalid,
        },
    ];

    read_state
        .expect_request(ReadRequest::ChainTips)
        .await
        .respond(ReadResponse::ChainTips(state_tips));

    let tips = get_chain_tips_future
        .await
        .expect("getchaintips future should not panic")
        .expect("getchaintips future should not return an error");

    let json = serde_json::to_value(&tips).expect("chain tips should serialize");
    let json = json.as_array().expect("getchaintips returns a JSON array");

    assert_eq!(json.len(), 4, "every state tip should reach the response");

    // zcashd's field names and status spellings, in the order the state returned.
    assert_eq!(json[0]["height"], 1_000_412);
    // zcashd prints block hashes in big-endian display order, which reverses the
    // bytes of the internal representation.
    assert_eq!(
        json[0]["hash"],
        "1f1e1d1c1b1a191817161514131211100f0e0d0c0b0a09080706050403020100"
    );
    assert_eq!(json[0]["branchlen"], 412);
    assert_eq!(json[0]["status"], "headers-only");

    assert_eq!(json[1]["height"], 1_000_000);
    assert_eq!(json[1]["branchlen"], 0);
    assert_eq!(json[1]["status"], "active");

    assert_eq!(json[2]["status"], "valid-fork");
    assert_eq!(json[2]["branchlen"], 2);

    assert_eq!(json[3]["status"], "invalid");
    assert_eq!(json[3]["branchlen"], 5);

    read_state.expect_no_requests().await;
}

/// `getchaintips` on a node with no blocks returns an empty array, not an error.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_getchaintips_empty_state() {
    let _init_guard = zakura_test::init();

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();

    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx,
    );

    let get_chain_tips_future = tokio::spawn(async move { rpc.get_chain_tips().await });

    read_state
        .expect_request(ReadRequest::ChainTips)
        .await
        .respond(ReadResponse::ChainTips(Vec::new()));

    let tips = get_chain_tips_future
        .await
        .expect("getchaintips future should not panic")
        .expect("getchaintips future should not return an error");

    assert!(
        tips.is_empty(),
        "a node with no blocks should return an empty array, got {tips:?}"
    );

    read_state.expect_no_requests().await;
}

/// Builds a server mining template on `parent` for the preparation tests.
fn speculative_test_template(parent: Hash) -> BlockTemplateResponse {
    let network = Mainnet;
    let miner_params = types::get_block_template::MinerParams::new(
        &network,
        mining::Config {
            miner_address: Some(ZcashAddress::from_transparent_p2pkh(
                NetworkType::Main,
                [0x7e; 20],
            )),
            ..Default::default()
        },
    )
    .expect("the test miner address is valid");
    let height = NetworkUpgrade::Nu5
        .activation_height(&network)
        .expect("Nu5 activates on Mainnet");
    let chain_info = GetBlockTemplateChainInfo {
        expected_difficulty: CompactDifficulty::from(ExpandedDifficulty::from(U256::one())),
        tip_height: height,
        tip_hash: parent,
        cur_time: 1654008617.into(),
        min_time: 1654008606.into(),
        max_time: 1654008728.into(),
        chain_history_root: fake_history_tree(&network).hash(),
        value_pools: Default::default(),
    };
    let long_poll_id = types::long_poll::LongPollInput::new(
        chain_info.tip_height,
        chain_info.tip_hash,
        chain_info.max_time,
        vec![],
    )
    .generate_id();

    BlockTemplateResponse::new_internal(
        &network,
        None,
        &miner_params,
        &chain_info,
        long_poll_id,
        vec![],
        None,
        None,
    )
    .expect("the test template is valid")
}

/// Server preparation publishes compact lookup only after consensus answers successfully.
#[tokio::test]
async fn prepared_server_template_registers_its_rpc_work_id() {
    let _init_guard = zakura_test::init();
    let parent = Hash([1; 32]);
    let template = speculative_test_template(parent);
    let candidate = proposal_block_from_template(&template, None, &Mainnet)
        .expect("the template forms a candidate");
    let (tip, tip_sender) = MockChainTip::new();
    tip_sender.send_best_tip_hash(parent);
    let mut verifier: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let gbt = GetBlockTemplateHandler::new(
        &Mainnet,
        Default::default(),
        verifier.clone(),
        MockSyncStatus::default(),
        None,
    );
    gbt.template_rejections
        .send_modify(|state| state.set_parent(parent));
    let cache = gbt.prepared_candidates();
    assert_eq!(
        cache.resolve(template.work_id(), *candidate.header),
        Err(ResolvePreparedCandidateError::StaleWork)
    );

    let preparation =
        prepare_one_server_template(&gbt, verifier.clone(), &template, &tip, &Mainnet);
    let respond = async {
        let request = verifier
            .expect_request_that(|request| {
                matches!(
                    request,
                    zakura_consensus::Request::Prepare {
                        source: zakura_consensus::PreparedCandidateSource::ServerTemplate,
                        ..
                    }
                )
            })
            .await;
        assert_eq!(
            cache.resolve(template.work_id(), *candidate.header),
            Err(ResolvePreparedCandidateError::StaleWork)
        );
        request.respond(candidate.hash());
    };
    tokio::join!(preparation, respond);
    assert_eq!(
        cache
            .resolve(template.work_id(), *candidate.header)
            .expect("successful preparation registers the RPC alias")
            .block
            .as_ref(),
        &candidate
    );
}

/// A request whose tip went stale must not erase the current parent's withdrawals.
///
/// `set_parent` clears every rejection recorded for the parent it replaces, so a request that no
/// longer agrees with the chain tip must return without writing anything.
#[tokio::test]
async fn a_stale_request_does_not_erase_the_current_parent_withdrawals() {
    let _init_guard = zakura_test::init();
    let current = Hash([1; 32]);
    let stale = Hash([2; 32]);
    let (tip, tip_sender) = MockChainTip::new();
    tip_sender.send_best_tip_height(Height(1));
    tip_sender.send_best_tip_hash(current);

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let verifier: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _queue) = TestRpcImpl::new_for_tests(
        Mainnet,
        mining::Config {
            miner_address: Some(ZcashAddress::from_transparent_p2pkh(
                NetworkType::Main,
                [0x7e; 20],
            )),
            ..Default::default()
        },
        false,
        "0.0.1",
        "stale tracking test",
        Buffer::new(mempool, 1),
        Buffer::new(state, 1),
        Buffer::new(read_state, 1),
        Buffer::new(verifier, 1),
        MockSyncStatus::default(),
        tip,
        MockAddressBookPeers::default(),
        rx,
        None,
    );

    let mut rejections = rpc.gbt.template_rejections.subscribe();
    rpc.track_template_parent(current, &mut rejections)
        .expect("the current tip is tracked");
    let withdrawal = rpc.wait_for_mining_template_withdrawal(Some("work"));
    tokio::pin!(withdrawal);
    assert!(futures::poll!(&mut withdrawal).is_pending());
    rpc.gbt
        .template_rejections
        .send_if_modified(|state| state.reject(current, "work"));

    assert!(
        rpc.track_template_parent(stale, &mut rejections).is_none(),
        "a request built on a parent the chain has left is told to fetch the tip again",
    );
    assert!(
        rpc.mining_template_withdrawn("work"),
        "the stale request must not clear the current parent's rejections",
    );

    let tracked = rpc
        .track_template_parent(current, &mut rejections)
        .expect("the current tip is still tracked");
    assert_eq!(tracked.parent, Some(current));
    assert!(tracked.contains("work"));

    tip_sender.send_best_tip_hash(stale);
    rpc.track_template_parent(stale, &mut rejections)
        .expect("the new tip is tracked");
    assert!(!rpc.mining_template_withdrawn("work"));
    assert!(
        futures::poll!(&mut withdrawal).is_ready(),
        "a parent change must not erase a rejection the waiter has not read",
    );
}

/// A preparation deadline classifies the cost; it does not stop the computation.
///
/// Dropping the future that awaits a tower call does not cancel what the call already dispatched,
/// so the join handle is the only honest signal that a preparation is over. If the deadline
/// released the preparation worker, every tip change during a slow verification would start
/// another one on top of the last, and speculative work would accumulate without bound.
#[tokio::test(start_paused = true)]
async fn a_preparation_deadline_does_not_stop_its_computation() {
    let _init_guard = zakura_test::init();
    let parent = Hash([1; 32]);
    let template = speculative_test_template(parent);

    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let verifier = {
        let calls = calls.clone();
        let released = Arc::new(tokio::sync::Mutex::new(Some(released)));
        tower::service_fn(move |_request| {
            calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let released = released.clone();
            async move {
                let receiver = released.lock().await.take();
                if let Some(receiver) = receiver {
                    let _ = receiver.await;
                }
                Ok::<_, zakura_consensus::BoxError>(Hash([2; 32]))
            }
        })
    };

    let (tip, tip_sender) = MockChainTip::new();
    tip_sender.send_best_tip_hash(parent);
    tip_sender.send_best_tip_height(Height(1));

    let computation =
        start_speculative_preparation(Buffer::new(verifier, 1), &template, tip, &Mainnet)
            .expect("the template's parent is the chain tip, so verification is dispatched");

    tokio::time::advance(TEMPLATE_PREPARATION_TIMEOUT + Duration::from_secs(1)).await;
    assert!(
        !computation.is_finished(),
        "the deadline must not be read as the computation having stopped",
    );
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);

    release.send(()).expect("the verification is still running");
    assert!(
        matches!(
            computation
                .await
                .expect("the abandoned computation finishes once its verifier answers"),
            Preparation::Prepared(_)
        ),
        "an answer that arrives after the deadline is still an answer",
    );
}

/// A template rejected past the deadline is still withdrawn.
///
/// The node cannot stop a verification it dispatched, so a rejection that arrives late is the
/// only rejection it will ever get. Discarding it would leave miners working on a template the
/// node already knows is invalid.
#[tokio::test(start_paused = true)]
async fn a_rejection_that_arrives_after_the_deadline_still_withdraws_the_template() {
    let _init_guard = zakura_test::init();
    let parent = Hash([1; 32]);
    let (tip, tip_sender) = MockChainTip::new();
    let height = NetworkUpgrade::Nu5.activation_height(&Mainnet).unwrap();
    tip_sender.send_best_tip_height(height);
    tip_sender.send_best_tip_hash(parent);
    tip_sender.send_estimated_distance_to_network_chain_tip(Some(0));
    tip_sender.send_best_tip_block_time(chrono::Utc::now());
    let mut sync = MockSyncStatus::default();
    sync.set_is_close_to_tip(true);
    let mempool = tower::service_fn(move |_| async move {
        Ok::<_, BoxError>(mempool::Response::FullTransactions {
            transactions: vec![],
            transaction_dependencies: Default::default(),
            last_seen_tip_hash: parent,
        })
    });
    let chain_info = GetBlockTemplateChainInfo {
        expected_difficulty: CompactDifficulty::from(ExpandedDifficulty::from(U256::one())),
        tip_height: height,
        tip_hash: parent,
        cur_time: 1654008617.into(),
        min_time: 1654008606.into(),
        max_time: 1654008728.into(),
        chain_history_root: fake_history_tree(&Mainnet).hash(),
        value_pools: Default::default(),
    };
    let read_state = tower::service_fn(move |request| {
        let chain_info = chain_info.clone();
        async move {
            assert!(matches!(request, ReadRequest::ChainInfo));
            Ok::<_, BoxError>(ReadResponse::ChainInfo(chain_info))
        }
    });
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut verifier: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _queue) = TestRpcImpl::new_for_tests(
        Mainnet,
        mining::Config {
            miner_address: Some(ZcashAddress::from_transparent_p2pkh(
                NetworkType::Main,
                [0x7e; 20],
            )),
            ..Default::default()
        },
        false,
        "0.0.1",
        "late rejection test",
        Buffer::new(mempool, 1),
        Buffer::new(state, 1),
        Buffer::new(read_state, 1),
        Buffer::new(verifier.clone(), 1),
        sync,
        tip,
        MockAddressBookPeers::default(),
        rx,
        None,
    );

    let template = rpc
        .get_block_template(None)
        .await
        .expect("the first template is returned");
    let work_id = match &template {
        GetBlockTemplateResponse::TemplateMode(template) => template.work_id().clone(),
        GetBlockTemplateResponse::ProposalMode(_) => unreachable!("template mode was requested"),
    };
    let preparation = verifier
        .expect_request_that(|request| matches!(request, zakura_consensus::Request::Prepare { .. }))
        .await;

    // The verification overruns its deadline, and only then condemns the template.
    tokio::time::advance(TEMPLATE_PREPARATION_TIMEOUT + Duration::from_secs(1)).await;
    preparation.respond(Err::<Hash, _>(zakura_consensus::BoxError::from(
        zakura_consensus::VerifyBlockError::Block {
            source: zakura_consensus::error::BlockError::MissingHeight(Hash([3; 32])),
        },
    )));
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    assert!(
        rpc.mining_template_withdrawn(&work_id),
        "a rejection the node waited past its deadline for is still recorded",
    );
}

/// One missed deadline stops speculation for that parent, and only for that parent.
#[test]
fn a_missed_deadline_stops_speculation_until_the_parent_changes() {
    let breaker = types::get_block_template::SpeculationBreaker::default();
    let expensive = Hash([1; 32]);
    let next = Hash([2; 32]);

    assert!(breaker.allows(expensive));

    breaker.trip(expensive);
    assert!(
        !breaker.allows(expensive),
        "the parent whose template timed out is not speculated on again",
    );
    assert!(
        breaker.allows(next),
        "a new parent is the recovery condition",
    );

    breaker.trip(next);
    assert!(
        breaker.allows(expensive),
        "the breaker tracks the newest expensive parent, not every parent ever seen",
    );
}

/// A preparation the node stopped waiting for still holds the speculative worker.
///
/// A tip change abandons the wait without tripping the breaker, so nothing but the wait on the
/// previous computation stops the next template starting a second verification on top of the
/// first. Every tip change during a slow verification is one of these, which is how speculation
/// accumulates work if the two are not tied together.
#[tokio::test(start_paused = true)]
async fn a_stale_preparation_holds_the_worker_until_it_finishes() {
    let _init_guard = zakura_test::init();
    let first_parent = Hash([1; 32]);
    let second_parent = Hash([2; 32]);
    let height = NetworkUpgrade::Nu5.activation_height(&Mainnet).unwrap();
    let (tip, tip_sender) = MockChainTip::new();
    tip_sender.send_best_tip_height(height);
    tip_sender.send_best_tip_hash(first_parent);
    tip_sender.send_estimated_distance_to_network_chain_tip(Some(0));
    tip_sender.send_best_tip_block_time(chrono::Utc::now());
    let mut sync = MockSyncStatus::default();
    sync.set_is_close_to_tip(true);

    // The state's tip follows the chain tip, so a template can be built on either parent.
    let (state_tip, state_tip_rx) = tokio::sync::watch::channel(first_parent);
    let mempool = {
        let state_tip_rx = state_tip_rx.clone();
        tower::service_fn(move |_| {
            let last_seen_tip_hash = *state_tip_rx.borrow();
            async move {
                Ok::<_, BoxError>(mempool::Response::FullTransactions {
                    transactions: vec![],
                    transaction_dependencies: Default::default(),
                    last_seen_tip_hash,
                })
            }
        })
    };
    let read_state = tower::service_fn(move |request| {
        let tip_hash = *state_tip_rx.borrow();
        async move {
            assert!(matches!(request, ReadRequest::ChainInfo));
            Ok::<_, BoxError>(ReadResponse::ChainInfo(GetBlockTemplateChainInfo {
                expected_difficulty: CompactDifficulty::from(ExpandedDifficulty::from(U256::one())),
                tip_height: height,
                tip_hash,
                cur_time: 1654008617.into(),
                min_time: 1654008606.into(),
                max_time: 1654008728.into(),
                chain_history_root: fake_history_tree(&Mainnet).hash(),
                value_pools: Default::default(),
            }))
        }
    });
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut verifier: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _queue) = TestRpcImpl::new_for_tests(
        Mainnet,
        mining::Config {
            miner_address: Some(ZcashAddress::from_transparent_p2pkh(
                NetworkType::Main,
                [0x7e; 20],
            )),
            ..Default::default()
        },
        false,
        "0.0.1",
        "speculation bound test",
        Buffer::new(mempool, 1),
        Buffer::new(state, 1),
        Buffer::new(read_state, 1),
        Buffer::new(verifier.clone(), 1),
        sync,
        tip,
        MockAddressBookPeers::default(),
        rx,
        None,
    );

    // One template starts one speculative verification, which this test does not answer yet.
    rpc.get_block_template(None)
        .await
        .expect("the first template is returned");
    let first = verifier
        .expect_request_that(|request| matches!(request, zakura_consensus::Request::Prepare { .. }))
        .await;

    // The chain moves on. The node stops waiting for a preparation built on the old parent, but
    // that verification is still computing.
    state_tip.send_replace(second_parent);
    tip_sender.send_best_tip_hash(second_parent);
    tokio::task::yield_now().await;

    // A template on the new parent is queued behind it.
    rpc.get_block_template(None)
        .await
        .expect("a template on the new parent is returned");
    tokio::task::yield_now().await;

    // Panics if the queued template started a second verification alongside the first.
    verifier.expect_no_requests().await;

    // Once the abandoned verification finishes, the queued template is prepared.
    first.respond(Hash([3; 32]));
    let second = verifier
        .expect_request_that(|request| matches!(request, zakura_consensus::Request::Prepare { .. }))
        .await;
    second.respond(Hash([4; 32]));
}

/// Speculative preparation never runs two verifications at once, however many templates arrive./// A parent whose template missed its deadline is not speculated on again.
///
/// Retrying it would pay the cost that just failed to finish for every template built on that
/// parent, so speculation stops until the chain moves on. Ordinary validation is unaffected.
#[tokio::test(start_paused = true)]
async fn a_timed_out_parent_is_not_speculated_on_again() {
    let _init_guard = zakura_test::init();
    let parent = Hash([1; 32]);
    let (tip, tip_sender) = MockChainTip::new();
    let height = NetworkUpgrade::Nu5.activation_height(&Mainnet).unwrap();
    tip_sender.send_best_tip_height(height);
    tip_sender.send_best_tip_hash(parent);
    tip_sender.send_estimated_distance_to_network_chain_tip(Some(0));
    tip_sender.send_best_tip_block_time(chrono::Utc::now());
    let mut sync = MockSyncStatus::default();
    sync.set_is_close_to_tip(true);
    let mempool = tower::service_fn(move |_| async move {
        Ok::<_, BoxError>(mempool::Response::FullTransactions {
            transactions: vec![],
            transaction_dependencies: Default::default(),
            last_seen_tip_hash: parent,
        })
    });
    let chain_info = GetBlockTemplateChainInfo {
        expected_difficulty: CompactDifficulty::from(ExpandedDifficulty::from(U256::one())),
        tip_height: height,
        tip_hash: parent,
        cur_time: 1654008617.into(),
        min_time: 1654008606.into(),
        max_time: 1654008728.into(),
        chain_history_root: fake_history_tree(&Mainnet).hash(),
        value_pools: Default::default(),
    };
    let read_state = tower::service_fn(move |request| {
        let chain_info = chain_info.clone();
        async move {
            assert!(matches!(request, ReadRequest::ChainInfo));
            Ok::<_, BoxError>(ReadResponse::ChainInfo(chain_info))
        }
    });
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut verifier: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _queue) = TestRpcImpl::new_for_tests(
        Mainnet,
        mining::Config {
            miner_address: Some(ZcashAddress::from_transparent_p2pkh(
                NetworkType::Main,
                [0x7e; 20],
            )),
            ..Default::default()
        },
        false,
        "0.0.1",
        "speculation bound test",
        Buffer::new(mempool, 1),
        Buffer::new(state, 1),
        Buffer::new(read_state, 1),
        Buffer::new(verifier.clone(), 1),
        sync,
        tip,
        MockAddressBookPeers::default(),
        rx,
        None,
    );

    // One template starts one speculative preparation, which this test never answers.
    rpc.get_block_template(None)
        .await
        .expect("the first template is returned");
    let preparation = verifier
        .expect_request_that(|request| matches!(request, zakura_consensus::Request::Prepare { .. }))
        .await;

    // The preparation misses its deadline, so the node stops waiting for an answer it can no
    // longer use. The verification it dispatched is still running.
    tokio::time::advance(TEMPLATE_PREPARATION_TIMEOUT + Duration::from_secs(1)).await;
    tokio::task::yield_now().await;

    // More templates arrive while that verification is still computing.
    for _ in 0..3 {
        rpc.get_block_template(None)
            .await
            .expect("a template is returned while a preparation is outstanding");
    }
    // Panics if a second verification was dispatched.
    verifier.expect_no_requests().await;

    // Answering the first one releases the worker, and the parent that missed its deadline is not
    // speculated on again.
    preparation.respond(Hash([2; 32]));
    rpc.get_block_template(None)
        .await
        .expect("a template is returned after the preparation finishes");
    // The parent whose preparation missed its deadline is not speculated on again.
    verifier.expect_no_requests().await;
}

/// A template whose parent the chain has already left dispatches no verification at all.
///
/// A queued template can go stale while the preceding preparation runs. Preparing it then would
/// hold the one speculative worker away from a template a miner could still use.
#[tokio::test(start_paused = true)]
async fn an_already_stale_template_dispatches_no_verification() {
    let _init_guard = zakura_test::init();
    let parent = Hash([1; 32]);
    let template = speculative_test_template(parent);

    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let verifier = {
        let calls = calls.clone();
        tower::service_fn(move |_request| {
            calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            async move { Ok::<_, zakura_consensus::BoxError>(Hash([2; 32])) }
        })
    };

    // The chain has moved past the parent this template was built on.
    let (tip, tip_sender) = MockChainTip::new();
    tip_sender.send_best_tip_height(Height(2));
    tip_sender.send_best_tip_hash(Hash([9; 32]));

    let dispatched =
        start_speculative_preparation(Buffer::new(verifier, 1), &template, tip, &Mainnet);

    assert!(
        dispatched.is_none(),
        "a template built on a parent the chain has left starts no preparation",
    );
    tokio::task::yield_now().await;
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "the verifier is never called for an already-stale template",
    );
}

/// `preciousblock` answers JSON null, which is the result schema that discovery advertises.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_preciousblock_null_result_matches_discovery() {
    let _init_guard = zakura_test::init();

    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let mut state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool, 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state, 1),
        NoChainTip,
        rx,
    );

    let hash = Hash([0x7a; 32]);
    let (response, ()) = tokio::join!(
        call_method::<_, serde_json::Value>(&rpc, "preciousblock", [hash.to_string()]),
        async {
            state
                .expect_request(zakura_state::Request::PreciousBlock(hash))
                .await
                .respond(zakura_state::Response::Precious);
        },
    );
    let response = response.expect("a known block succeeds");
    assert_eq!(response, serde_json::Value::Null);

    let discovery = rpc.openrpc().expect("discovery renders");
    let result = &discovery["methods"]
        .as_array()
        .expect("discovery lists methods")
        .iter()
        .find(|method| method["name"] == "preciousblock")
        .expect("the full surface documents preciousblock")["result"];
    assert_eq!(result["schema"], serde_json::json!({ "type": "null" }));
}

/// The `preciousblock` JSON-RPC module, with mocks for its services.
fn precious_block_rpc() -> (
    impl RpcMethods,
    MockService<zakura_state::Request, zakura_state::Response, PanicAssertion, BoxError>,
    MockService<ReadRequest, ReadResponse, PanicAssertion, BoxError>,
    MockService<
        zakura_node_services::mempool::Request,
        zakura_node_services::mempool::Response,
        PanicAssertion,
        BoxError,
    >,
) {
    let mempool: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let read_state: MockService<_, _, _, BoxError> = MockService::build().for_unit_tests();
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _rpc_tx_queue) = mock_rpc(
        Mainnet,
        Buffer::new(mempool.clone(), 1),
        Buffer::new(state.clone(), 1),
        Buffer::new(read_state.clone(), 1),
        NoChainTip,
        rx,
    );
    (rpc, state, read_state, mempool)
}

/// Returns the JSON-RPC error object of a failed `preciousblock` call.
fn precious_block_error(
    response: std::result::Result<serde_json::Value, ErrorObject>,
) -> ErrorObject {
    match response {
        Err(error) => error,
        other => panic!("preciousblock must fail with a JSON-RPC error: {other:?}"),
    }
}

/// A well-formed hash that neither state knows reaches the state, and its `BlockNotFound`
/// answer maps to zcashd's "Block not found" error.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_preciousblock_unknown_hash_is_block_not_found() {
    let _init_guard = zakura_test::init();
    let (module, mut state, mut read_state, mut mempool) = precious_block_rpc();

    let hash = Hash([0x5b; 32]);
    let (response, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(
            call_method::<_, serde_json::Value>(&module, "preciousblock", [hash.to_string()]),
            async {
                state
                    .expect_request(zakura_state::Request::PreciousBlock(hash))
                    .await
                    .respond(Err::<zakura_state::Response, BoxError>(
                        zakura_state::PreciousError::BlockNotFound(hash).into(),
                    ));
            },
        )
    })
    .await
    .expect("the state answers the dispatched request");
    let error = precious_block_error(response);
    assert_eq!(error.code(), -5);
    assert_eq!(error.message(), "Block not found");

    state.expect_no_requests().await;
    read_state.expect_no_requests().await;
    mempool.expect_no_requests().await;
}

/// A malformed hash is rejected as an invalid parameter before the state is asked.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_preciousblock_malformed_hash_is_an_invalid_parameter() {
    let _init_guard = zakura_test::init();
    let (module, mut state, mut read_state, mut mempool) = precious_block_rpc();

    for malformed in ["", "not a hash", "00", &"g".repeat(64), &"0".repeat(66)] {
        let response = tokio::time::timeout(
            Duration::from_secs(10),
            call_method::<_, serde_json::Value>(&module, "preciousblock", [malformed]),
        )
        .await
        .expect("a malformed hash is rejected without waiting for a service");
        let error = precious_block_error(response);
        assert_eq!(error.code(), -8, "{malformed:?} is an invalid parameter");
    }

    state.expect_no_requests().await;
    read_state.expect_no_requests().await;
    mempool.expect_no_requests().await;
}

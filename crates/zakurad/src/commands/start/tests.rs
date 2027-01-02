use eyre::eyre;
use tokio_util::sync::CancellationToken;
use zakura_chain::{block, miner_mesh::GatewayId};

use super::{
    auto_host_budget, error_exit_status, limit_below_fixed_budget, supervise_block_sync_driver,
    NodeTasks, StartCmd,
};
use crate::components::{
    memory_probe::{HostMemory, ProcessCgroup},
    miner_mesh::LocalGateway,
    zcashd_compat,
};
use crate::config::ZakuradConfig;
use zakura_network::types::PeerServices;
use zakura_network::P2pStack;
use zakura_state::{PruningConfig, StorageMode};

#[tokio::test]
async fn shutdown_cannot_mask_a_ready_writer_failure() {
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    let failure: zakura_state::BoxError = "terminal writer failure".into();
    // Force the interleaving where shutdown wins even though writer failure is ready.
    let result = tokio::select! {
        biased;
        _ = shutdown.cancelled() => Ok(()),
        _ = std::future::ready(()) => panic!("shutdown wins this interleaving"),
    };
    let error = StartCmd::finish_shutdown(result, Some(failure)).unwrap_err();
    assert!(error.to_string().contains("terminal writer failure"));
    assert!(StartCmd::finish_shutdown(Ok(()), None).is_ok());
    assert_eq!(
        StartCmd::finish_shutdown(Err(eyre!("task failed")), None)
            .unwrap_err()
            .to_string(),
        "task failed"
    );
}

/// The node keeps the first sighting of each block legacy peers show it, to rank the block's
/// body. If peers could fill that store, they could deny an honest block its place, so at the
/// default connection limits it must hold everything they can show it while an entry lasts.
///
/// The store's size and lifetime are set in `zakura-consensus`. Each connection's allowance
/// and the connection limits are set in `zakura-network`, which does not depend on it. This
/// test fails if either side changes without the other.
#[test]
fn legacy_peers_cannot_fill_the_block_sighting_store_at_the_default_limits() {
    use zakura_consensus::AnnouncementClaims;

    let most_shown = zakura_network::BlockAnnouncementHook::most_blocks_passed_within(
        &ZakuradConfig::default().network,
        AnnouncementClaims::LEGACY_SIGHTING_LIFETIME,
    );
    assert!(
        most_shown <= AnnouncementClaims::MAX_LEGACY_SIGHTINGS,
        "legacy peers can show the node {most_shown} blocks while a sighting lasts, but the \
         store holds {}: raise the store's size or lower what one connection may pass on",
        AnnouncementClaims::MAX_LEGACY_SIGHTINGS,
    );
}

#[test]
fn advertised_services_describe_storage_mode_with_or_without_zcashd_compat() {
    for compat in [false, true] {
        for (storage_mode, expected) in [
            (
                StorageMode::Archive,
                PeerServices::NODE_NETWORK | PeerServices::NODE_BLOCK_PUSH,
            ),
            (
                StorageMode::Pruned(PruningConfig::default()),
                PeerServices::NODE_NETWORK
                    | PeerServices::NODE_BLOCK_PUSH
                    | PeerServices::NODE_PRUNED,
            ),
        ] {
            let mut config = ZakuradConfig::default();
            config.state.storage_mode = storage_mode;
            config.zcashd_compat.enabled = compat;
            assert_eq!(StartCmd::advertised_services(&config), expected);
        }
    }
}

#[test]
fn zcashd_compat_flag_enables_mode() {
    let cmd = StartCmd {
        filters: Vec::new(),
        zcashd_compat: true,
        unsafe_low_specs: false,
        reject_shielded_pools: Vec::new(),
    };
    let mut config = ZakuradConfig::default();
    config.zcashd_compat.manage_zcashd = false;

    let config = cmd
        .override_config(config)
        .expect("zcashd-compat override config should succeed");

    assert!(config.zcashd_compat.enabled);
}

#[test]
fn zcashd_compat_config_enables_mode() {
    let cmd = StartCmd {
        filters: Vec::new(),
        zcashd_compat: false,
        unsafe_low_specs: false,
        reject_shielded_pools: Vec::new(),
    };
    let mut config = ZakuradConfig::default();
    config.zcashd_compat.enabled = true;
    config.zcashd_compat.manage_zcashd = false;

    let config = cmd
        .override_config(config)
        .expect("zcashd-compat override config should succeed");

    assert!(config.zcashd_compat.enabled);
}

/// A `zakura`-only node has no legacy peers, so it refuses the classic pool,
/// which relays only through them. Every other stack and pool starts.
#[test]
fn the_classic_pool_needs_legacy_peers() {
    use crate::components::mempool::config::Implementation;

    let cmd = StartCmd {
        filters: Vec::new(),
        zcashd_compat: false,
        unsafe_low_specs: false,
        reject_shielded_pools: Vec::new(),
    };
    for stack in [P2pStack::Legacy, P2pStack::Dual, P2pStack::Zakura] {
        for implementation in [
            Implementation::Default,
            Implementation::Classic,
            Implementation::Core,
        ] {
            let mut config = ZakuradConfig::default();
            config.network.p2p_stack = stack;
            config.mempool.implementation = implementation;
            let result = cmd.override_config(config);
            if stack == P2pStack::Zakura && implementation == Implementation::Classic {
                let error = result.expect_err("a zakura-only stack refuses the classic pool");
                assert!(
                    error
                        .to_string()
                        .contains("mempool.implementation = \"classic\" relays transactions"),
                    "unexpected error: {error}"
                );
            } else {
                result.unwrap_or_else(|error| {
                    panic!("{stack:?} with {implementation:?} starts: {error}")
                });
            }
        }
    }
}

/// A node that runs P2P v2 without `tx-relay` warns which peers it cannot exchange
/// transactions with: none on `zakura`, only legacy TCP peers on `dual`.
#[test]
fn a_node_without_tx_relay_names_its_transaction_relay_gap() {
    use crate::components::mempool::config::Implementation;

    for stack in [P2pStack::Legacy, P2pStack::Dual, P2pStack::Zakura] {
        for pool in [Implementation::Classic, Implementation::Core] {
            for tx_relay in [true, false] {
                let mut config = ZakuradConfig::default();
                config.network.p2p_stack = stack;
                config.network.zakura.tx_relay.enabled = tx_relay;
                let gap = StartCmd::transaction_relay_gap(&config, pool);
                let runs_tx_relay = tx_relay && pool == Implementation::Core;
                match (stack, runs_tx_relay) {
                    (P2pStack::Legacy, _) | (_, true) => assert_eq!(gap, None),
                    (P2pStack::Dual, false) => assert!(
                        gap.as_deref()
                            .is_some_and(|gap| gap.contains("only with legacy TCP peers")),
                        "{stack:?}, {pool:?}, tx_relay = {tx_relay}: {gap:?}"
                    ),
                    (_, false) => assert!(
                        gap.as_deref()
                            .is_some_and(|gap| gap.contains("relays no transactions")),
                        "{stack:?}, {pool:?}, tx_relay = {tx_relay}: {gap:?}"
                    ),
                }
            }
        }
    }
}

#[test]
fn blocksync_throughput_probe_requires_v2_p2p() {
    let cmd = StartCmd {
        filters: Vec::new(),
        zcashd_compat: false,
        unsafe_low_specs: false,
        reject_shielded_pools: Vec::new(),
    };
    let mut config = ZakuradConfig::default();
    config.network.p2p_stack = P2pStack::Legacy;
    config.sync.debug_blocksync_throughput_target_height = Some(100);

    let error = cmd
        .override_config(config)
        .expect_err("throughput probe should require v2 P2P");

    assert!(
        error.to_string().contains(
            "sync.debug_blocksync_throughput_target_height requires the Zakura P2P v2 stack"
        ),
        "unexpected error: {error}"
    );
}

#[test]
fn announcing_a_gateway_requires_v2_p2p() {
    let cmd = StartCmd {
        filters: Vec::new(),
        zcashd_compat: false,
        unsafe_low_specs: false,
        reject_shielded_pools: Vec::new(),
    };
    let mut config = ZakuradConfig::default();
    config.network.p2p_stack = P2pStack::Legacy;
    config.mining.miner_mesh = true;

    let error = cmd
        .override_config(config.clone())
        .expect_err("a gateway needs the v2 stack");
    assert!(
        error
            .to_string()
            .contains("mining.miner_mesh requires the Zakura P2P v2 stack"),
        "unexpected error: {error}"
    );

    // The same node starts without the flag, and with the flag once it runs v2.
    config.mining.miner_mesh = false;
    cmd.override_config(config.clone())
        .expect("a legacy node that does not announce is valid");
    config.mining.miner_mesh = true;
    config.network.p2p_stack = P2pStack::Dual;
    cmd.override_config(config.clone())
        .expect("a v2 node can announce");

    // A gateway others cannot dial, or a node that builds no coinbase, is warned about but
    // not refused. The warnings themselves are not captured here.
    config.network.zakura.listen_addr = None;
    config.mining.miner_address = None;
    cmd.override_config(config)
        .expect("a gateway without a listen address or miner address still starts");
}

/// A gateway that cannot keep a key file would come back with a new ID, so it refuses to
/// start. One whose key is saved, or that announces nothing, starts.
#[test]
fn announcing_a_gateway_requires_a_key_that_survives_restarts() {
    let dir = tempfile::tempdir().expect("failed to create temp dir");
    // The identity directory's path is taken by a regular file, so it can hold no key file.
    let blocked = dir.path().join("blocked");
    std::fs::write(&blocked, "").expect("write the blocking file");

    let mut config = ZakuradConfig::default();
    config.network.p2p_stack = P2pStack::Dual;
    config.network.identity_dir = blocked;

    StartCmd::network_config_for_start(&config)
        .expect("a node that does not announce may have no usable key file");

    config.mining.miner_mesh = true;
    let error = StartCmd::network_config_for_start(&config)
        .expect_err("a gateway must be able to keep its key");
    assert!(
        error
            .to_string()
            .contains("mining.miner_mesh needs a node key that stays the same across restarts"),
        "unexpected error: {error}"
    );

    config.network.identity_dir = dir.path().join("identity");
    let network = StartCmd::network_config_for_start(&config)
        .expect("a gateway with a writable key directory saves its key");
    let persisted = config
        .network
        .zakura_secret_key()
        .expect("read the saved identity")
        .public();
    std::fs::rename(&config.network.identity_dir, dir.path().join("moved"))
        .expect("move the identity directory before endpoint startup");
    assert_eq!(
        network
            .zakura_secret_key()
            .expect("load the endpoint identity")
            .public(),
        persisted
    );
    assert!(
        !config.network.identity_dir.exists(),
        "startup must not generate a replacement key"
    );
}

/// `--reject-shielded-pool` adds to the configured pools without repeating one. With
/// Ironwood listed, startup needs a miner address with a transparent or post-quantum
/// receiver.
#[test]
fn reject_shielded_pool_flag_and_ironwood_miner_address() {
    use zakura_chain::{
        parameters::NetworkKind,
        transparent::{PqAddress, PqLock, PqParameters},
    };
    use zakura_mempool::ShieldedPool::{Ironwood, Sapling};
    use zakura_rpc::config::mining::{default_miner_address, MinerAddressType};

    let cmd = StartCmd {
        reject_shielded_pools: vec![Sapling, Ironwood],
        ..plain_start()
    };
    let mut config = ZakuradConfig::default();
    config.mempool.reject_shielded_pools = vec![Sapling];
    let config = cmd
        .override_config(config)
        .expect("a node without a miner address starts");
    assert_eq!(
        config.mempool.reject_shielded_pools,
        vec![Sapling, Ironwood]
    );

    let default =
        |address_type| default_miner_address(NetworkKind::Mainnet, &address_type).to_string();
    let pq_only = PqAddress::new(
        NetworkKind::Mainnet,
        PqLock {
            parameters: PqParameters::Bonsai,
            commitment: [0x5a; 32],
        },
    )
    .to_string();
    for (address, starts) in [
        (default(MinerAddressType::Unified), true),
        (default(MinerAddressType::Transparent), true),
        (default(MinerAddressType::Sapling), false),
        (pq_only, true),
    ] {
        let mut config = config.clone();
        config.mining.miner_address =
            Some(address.parse().expect("the test miner addresses parse"));
        assert_eq!(
            plain_start().override_config(config).is_ok(),
            starts,
            "{address}",
        );
    }
}

/// A start command with no flags, for checking a config the way `zakurad start` does.
fn plain_start() -> StartCmd {
    StartCmd {
        filters: Vec::new(),
        zcashd_compat: false,
        unsafe_low_specs: false,
        reject_shielded_pools: Vec::new(),
    }
}

/// The gateway ID of a pool's relay node.
const RELAY: GatewayId = GatewayId::from_bytes([0x42; 20]);

#[test]
fn naming_more_than_one_gateway_is_refused_as_not_supported_yet() {
    let mut config = ZakuradConfig::default();
    config.mining.miner_mesh = true;
    config.mining.miner_mesh_gateways = vec![RELAY, GatewayId::from_bytes([0x43; 20])];

    let error = plain_start()
        .override_config(config)
        .expect_err("a node names one gateway for now");
    assert!(
        error
            .to_string()
            .contains("naming more than one gateway is not supported yet"),
        "unexpected error: {error}"
    );
}

#[test]
fn a_named_gateway_without_miner_mesh_is_refused() {
    let mut config = ZakuradConfig::default();
    config.mining.miner_mesh_gateways = vec![RELAY];

    let error = plain_start()
        .override_config(config)
        .expect_err("the gateway would never be named");
    assert!(
        error
            .to_string()
            .contains("mining.miner_mesh_gateways has no effect unless mining.miner_mesh is set"),
        "unexpected error: {error}"
    );
}

/// A template node that names its relay is not a gateway itself, so it may run only the
/// legacy stack and keeps no node key, with or without a miner address.
#[test]
fn a_node_naming_its_relay_needs_neither_v2_nor_a_lasting_key() {
    let dir = tempfile::tempdir().expect("failed to create temp dir");
    // The identity directory's path is taken by a regular file, so it can hold no key file.
    let blocked = dir.path().join("blocked");
    std::fs::write(&blocked, "").expect("write the blocking file");

    let mut config = announcing_config();
    config.network.p2p_stack = P2pStack::Legacy;
    config.network.identity_dir = blocked;
    config.mining.miner_mesh_gateways = vec![RELAY];

    plain_start()
        .override_config(config.clone())
        .expect("a legacy template node may name its relay");
    StartCmd::network_config_for_start(&config).expect("a node naming its relay pins no key");

    config.mining.miner_address = None;
    plain_start()
        .override_config(config)
        .expect("one without a miner address only gets a warning");
}

#[test]
fn a_relay_without_a_miner_address_needs_v2() {
    let mut config = ZakuradConfig::default();
    config.network.p2p_stack = P2pStack::Legacy;
    config.mining.miner_mesh = true;
    config.mining.miner_address = None;

    let error = plain_start()
        .override_config(config)
        .expect_err("a relay is a gateway, so it needs v2");
    assert!(
        error
            .to_string()
            .contains("mining.miner_mesh requires the Zakura P2P v2 stack"),
        "unexpected error: {error}"
    );
}

/// A node that runs the miner mesh and builds coinbases.
fn announcing_config() -> ZakuradConfig {
    let mut config = ZakuradConfig::default();
    config.mining.miner_mesh = true;
    config.mining.miner_address = Some(
        "t1bmMa1wJDFdbc2TiURQP5BbBz6jHjUBuHq"
            .parse()
            .expect("a valid transparent address"),
    );
    config
}

const OWN_NODE_ID: [u8; 32] = [0x07; 32];

#[test]
fn a_node_without_the_miner_mesh_announces_and_stands_for_nothing() {
    let mut config = announcing_config();
    config.mining.miner_mesh = false;

    assert_eq!(
        StartCmd::local_mesh_gateway(&config, Some(&OWN_NODE_ID)).unwrap(),
        LocalGateway::default(),
    );
}

#[test]
fn a_miner_names_itself_unless_it_names_a_relay() {
    let mut config = announcing_config();
    let own = Some(GatewayId::from_node_id(&OWN_NODE_ID));
    assert_eq!(
        StartCmd::local_mesh_gateway(&config, Some(&OWN_NODE_ID)).unwrap(),
        LocalGateway {
            announced: own,
            stands_for: own,
        },
    );
    assert!(
        StartCmd::local_mesh_gateway(&config, None).is_err(),
        "a node that names itself needs its v2 node ID"
    );

    config.mining.miner_mesh_gateways = vec![RELAY];
    let relay = LocalGateway {
        announced: Some(RELAY),
        stands_for: Some(RELAY),
    };
    assert_eq!(
        StartCmd::local_mesh_gateway(&config, Some(&OWN_NODE_ID)).unwrap(),
        relay,
        "the configured relay comes before the node itself"
    );
    assert_eq!(
        StartCmd::local_mesh_gateway(&config, None).unwrap(),
        relay,
        "a node naming its relay needs no v2 endpoint"
    );
}

/// A node with no miner address builds no coinbase, so it announces nothing. A relay that
/// names itself still stands for itself, so it counts the blocks that name it.
#[test]
fn a_node_without_a_miner_address_announces_nothing() {
    let mut config = announcing_config();
    config.mining.miner_address = None;
    assert_eq!(
        StartCmd::local_mesh_gateway(&config, Some(&OWN_NODE_ID)).unwrap(),
        LocalGateway {
            announced: None,
            stands_for: Some(GatewayId::from_node_id(&OWN_NODE_ID)),
        },
    );

    config.mining.miner_mesh_gateways = vec![RELAY];
    assert_eq!(
        StartCmd::local_mesh_gateway(&config, None).unwrap(),
        LocalGateway::default(),
        "a template node with no miner address names its relay in no coinbase"
    );
}

/// A node that lists its own ID would name itself while skipping the checks a gateway needs.
#[test]
fn naming_this_node_in_its_gateway_list_is_refused() {
    let mut config = announcing_config();
    config.mining.miner_mesh_gateways = vec![GatewayId::from_node_id(&OWN_NODE_ID)];

    let error = StartCmd::local_mesh_gateway(&config, Some(&OWN_NODE_ID))
        .expect_err("the node would name itself as if it were a relay");
    assert!(
        error
            .to_string()
            .contains("mining.miner_mesh_gateways names this node"),
        "unexpected error: {error}"
    );
}

/// A mesh node whose miner settings the RPC rejects would build no coinbase, so it is refused
/// rather than reporting a gateway its blocks never name. Without the mesh the node starts as
/// before.
#[test]
fn a_mesh_node_with_a_miner_address_for_another_network_is_refused() {
    let mut config = ZakuradConfig::default();
    config.network.p2p_stack = P2pStack::Dual;
    config.mining.miner_address = Some(
        "tmJymvcUCn1ctbghvTJpXBwHiMEB8P6wxNV"
            .parse()
            .expect("a valid Testnet transparent address"),
    );

    plain_start()
        .override_config(config.clone())
        .expect("a node without the mesh keeps its earlier checks");

    config.mining.miner_mesh = true;
    let error = plain_start()
        .override_config(config.clone())
        .expect_err("a Mainnet node cannot pay a Testnet address");
    assert!(
        error
            .to_string()
            .contains("mining.miner_mesh needs a mining config that builds coinbases"),
        "unexpected error: {error}"
    );

    config.mining.miner_mesh_gateways = vec![RELAY];
    let error = plain_start()
        .override_config(config)
        .expect_err("a template node naming a relay is checked the same way");
    assert!(
        error
            .to_string()
            .contains("mining.miner_mesh needs a mining config that builds coinbases"),
        "unexpected error: {error}"
    );
}

/// The gateway IDs of a pool's template nodes, numbered from `first`.
fn template_nodes(first: u8, count: u8) -> Vec<GatewayId> {
    (first..first + count)
        .map(|byte| GatewayId::from_bytes([byte; 20]))
        .collect()
}

/// A relay that is its own gateway may list its template nodes, with or without a miner
/// address of its own.
#[test]
fn a_relay_that_is_its_own_gateway_may_list_its_template_nodes() {
    let mut config = ZakuradConfig::default();
    config.network.p2p_stack = P2pStack::Dual;
    config.mining.miner_mesh = true;
    config.mining.miner_address = None;
    config.mining.miner_mesh_template_nodes = template_nodes(1, 4);

    plain_start()
        .override_config(config.clone())
        .expect("a relay keeps places for up to four template nodes");
    StartCmd::local_mesh_gateway(&config, Some(&OWN_NODE_ID))
        .expect("the relay lists only other nodes");

    config.mining.miner_address = announcing_config().mining.miner_address;
    plain_start()
        .override_config(config)
        .expect("a gateway that also mines may list its other template nodes");
}

/// Each way a template-node list cannot work refuses to start, naming why.
#[test]
fn a_template_node_list_that_cannot_work_is_refused() {
    let mut relay = ZakuradConfig::default();
    relay.network.p2p_stack = P2pStack::Dual;
    relay.mining.miner_mesh = true;
    relay.mining.miner_address = None;

    let mut without_mesh = relay.clone();
    without_mesh.mining.miner_mesh = false;
    without_mesh.mining.miner_mesh_template_nodes = template_nodes(1, 1);

    let mut naming_a_relay = announcing_config();
    naming_a_relay.mining.miner_mesh_gateways = vec![RELAY];
    naming_a_relay.mining.miner_mesh_template_nodes = template_nodes(1, 1);

    let mut too_many = relay.clone();
    too_many.mining.miner_mesh_template_nodes = template_nodes(1, 5);

    let mut repeated = relay.clone();
    repeated.mining.miner_mesh_template_nodes =
        [template_nodes(1, 2), template_nodes(1, 1)].concat();

    for (config, expected) in [
        (
            without_mesh,
            "mining.miner_mesh_template_nodes has no effect unless mining.miner_mesh is set",
        ),
        (
            naming_a_relay,
            "mining.miner_mesh_template_nodes needs this node to be its own gateway",
        ),
        (
            too_many,
            "mining.miner_mesh_template_nodes lists 5 template nodes, but at most 4",
        ),
        (repeated, "more than once"),
    ] {
        let error = plain_start()
            .override_config(config)
            .expect_err("the list cannot work");
        assert!(
            error.to_string().contains(expected),
            "expected {expected:?}, got: {error}"
        );
    }

    let mut listing_itself = relay;
    listing_itself.mining.miner_mesh_template_nodes = vec![GatewayId::from_node_id(&OWN_NODE_ID)];
    let error = StartCmd::local_mesh_gateway(&listing_itself, Some(&OWN_NODE_ID))
        .expect_err("the relay would keep a place for itself");
    assert!(
        error
            .to_string()
            .contains("mining.miner_mesh_template_nodes lists this node"),
        "unexpected error: {error}"
    );
}

#[test]
fn a_miner_or_a_node_running_the_miner_mesh_prefers_gateways() {
    let mut config = ZakuradConfig::default();
    config.mining.miner_address = None;
    assert!(!StartCmd::prefers_gateways(&config));

    config.mining.miner_address = announcing_config().mining.miner_address;
    assert!(StartCmd::prefers_gateways(&config));

    config.mining.miner_address = None;
    config.mining.miner_mesh = true;
    assert!(StartCmd::prefers_gateways(&config));
}

#[test]
fn vct_fast_sync_requires_checkpoint_sync_at_startup() {
    let cmd = StartCmd {
        filters: Vec::new(),
        zcashd_compat: false,
        unsafe_low_specs: false,
        reject_shielded_pools: Vec::new(),
    };
    let mut config = ZakuradConfig::default();
    config.consensus.checkpoint_sync = false;
    config.consensus.vct_fast_sync = Some(true);

    let error = cmd
        .override_config(config)
        .expect_err("startup should reject explicit VCT fast sync without checkpoint sync");

    assert!(
        error.to_string().contains(
            "invalid consensus configuration: consensus.vct_fast_sync = true requires consensus.checkpoint_sync = true"
        ),
        "unexpected error: {error}"
    );

    // A pre-VCT config that only disables checkpoint sync must keep working:
    // the unset knob is not a contradiction, it just has no effect.
    let cmd = StartCmd {
        filters: Vec::new(),
        zcashd_compat: false,
        unsafe_low_specs: false,
        reject_shielded_pools: Vec::new(),
    };
    let mut config = ZakuradConfig::default();
    config.consensus.checkpoint_sync = false;
    config.consensus.vct_fast_sync = None;

    cmd.override_config(config)
        .expect("checkpoint_sync = false with vct_fast_sync unset is a valid config");
}

#[test]
fn block_gossip_peer_ips_require_zcashd_compat() {
    let cmd = StartCmd {
        filters: Vec::new(),
        zcashd_compat: false,
        unsafe_low_specs: false,
        reject_shielded_pools: Vec::new(),
    };
    let mut config = ZakuradConfig::default();
    config.zcashd_compat.block_gossip_peer_ips =
        vec![std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)];

    let error = cmd
        .override_config(config)
        .expect_err("block gossip peers should require zcashd-compat");

    assert!(
        error
            .to_string()
            .contains("zcashd_compat.block_gossip_peer_ips requires"),
        "error should explain the zcashd-compat requirement: {error}"
    );
}

#[test]
fn zcashd_compat_config_rejects_disabled_legacy_p2p() {
    let cmd = StartCmd {
        filters: Vec::new(),
        zcashd_compat: false,
        unsafe_low_specs: false,
        reject_shielded_pools: Vec::new(),
    };
    let mut config = ZakuradConfig::default();
    config.zcashd_compat.enabled = true;
    config.zcashd_compat.manage_zcashd = false;
    config.network.p2p_stack = P2pStack::Zakura;

    let error = cmd
        .override_config(config)
        .expect_err("the P2P sidecar should require the legacy P2P listener");
    assert!(
        error
            .to_string()
            .contains("requires the legacy Zcash P2P stack"),
        "unexpected error: {error}"
    );
}

#[test]
fn zcashd_compat_config_rejects_peer_selection_extra_args() {
    let cmd = StartCmd {
        filters: Vec::new(),
        zcashd_compat: false,
        unsafe_low_specs: false,
        reject_shielded_pools: Vec::new(),
    };
    let mut config = ZakuradConfig::default();
    config.zcashd_compat.enabled = true;
    config.zcashd_compat.manage_zcashd = true;
    config.zcashd_compat.zcashd_source = zcashd_compat::ConfigZcashdBinarySource::Embedded;
    config.zcashd_compat.zcashd_extra_args = vec!["-addnode=1.2.3.4".to_string()];

    let error = cmd
        .override_config(config)
        .expect_err("peer-selection extra args should be rejected");
    assert!(
        error.to_string().contains("peer-selection"),
        "unexpected error: {error}"
    );
}

#[test]
fn zcashd_compat_manage_zcashd_requires_resolvable_path() {
    let cmd = StartCmd {
        filters: Vec::new(),
        zcashd_compat: true,
        unsafe_low_specs: false,
        reject_shielded_pools: Vec::new(),
    };
    let mut config = ZakuradConfig::default();
    config.zcashd_compat.manage_zcashd = true;
    config.zcashd_compat.zcashd_path = Some("/definitely/missing/zcashd-compat".into());

    let error = cmd
        .override_config(config)
        .expect_err("zcashd-compat override should fail for an unresolvable zcashd path");

    assert!(
        error
            .to_string()
            .contains("zcashd-compat mode could not resolve zcashd_path"),
        "unexpected error: {error}"
    );
}

#[test]
fn zcashd_compat_path_source_requires_explicit_path() {
    let cmd = StartCmd {
        filters: Vec::new(),
        zcashd_compat: true,
        unsafe_low_specs: false,
        reject_shielded_pools: Vec::new(),
    };
    let mut config = ZakuradConfig::default();
    config.zcashd_compat.manage_zcashd = true;
    config.zcashd_compat.zcashd_source = zcashd_compat::ConfigZcashdBinarySource::Path;
    config.zcashd_compat.zcashd_path = None;

    let error = cmd
        .override_config(config)
        .expect_err("path source should require explicit zcashd_path");
    assert!(
        error.to_string().contains("zcashd_source=path"),
        "unexpected error: {error}"
    );
}

#[test]
fn zcashd_compat_embedded_source_allows_missing_local_path() {
    let cmd = StartCmd {
        filters: Vec::new(),
        zcashd_compat: true,
        unsafe_low_specs: false,
        reject_shielded_pools: Vec::new(),
    };
    let mut config = ZakuradConfig::default();
    config.zcashd_compat.manage_zcashd = true;
    config.zcashd_compat.zcashd_source = zcashd_compat::ConfigZcashdBinarySource::Embedded;
    config.zcashd_compat.zcashd_path = None;

    cmd.override_config(config)
        .expect("embedded source should be validated at runtime, not override-time");
}

#[test]
fn zcashd_compat_config_manage_zcashd_requires_resolvable_path() {
    let cmd = StartCmd {
        filters: Vec::new(),
        zcashd_compat: false,
        unsafe_low_specs: false,
        reject_shielded_pools: Vec::new(),
    };
    let mut config = ZakuradConfig::default();
    config.zcashd_compat.enabled = true;
    config.zcashd_compat.manage_zcashd = true;
    config.zcashd_compat.zcashd_path = Some("/definitely/missing/zcashd-compat".into());

    let error = cmd
        .override_config(config)
        .expect_err("zcashd-compat config should fail for an unresolvable zcashd path");

    assert!(
        error
            .to_string()
            .contains("zcashd-compat mode could not resolve zcashd_path"),
        "unexpected error: {error}"
    );
}

#[test]
fn zcashd_compat_supervisor_shutdown_timeout_matches_config() {
    let mut config = ZakuradConfig::default();

    config.zcashd_compat.enabled = true;
    config.zcashd_compat.manage_zcashd = true;
    config.zcashd_compat.shutdown_grace_period = std::time::Duration::from_secs(42);
    assert_eq!(
        StartCmd::zcashd_compat_supervisor_shutdown_timeout(&config),
        Some(std::time::Duration::from_secs(42) + StartCmd::ZCASHD_COMPAT_SHUTDOWN_TIMEOUT_MARGIN),
        "outer supervisor wait must exceed the child grace period so task \
         abort cannot preempt graceful termination",
    );

    config.zcashd_compat.manage_zcashd = false;
    assert_eq!(
        StartCmd::zcashd_compat_supervisor_shutdown_timeout(&config),
        None
    );

    config.zcashd_compat.enabled = false;
    config.zcashd_compat.manage_zcashd = true;
    assert_eq!(
        StartCmd::zcashd_compat_supervisor_shutdown_timeout(&config),
        None
    );
}

#[test]
fn zcashd_compat_supervisor_ok_exit_does_not_exit_zakura() {
    assert!(!StartCmd::zcashd_compat_supervisor_should_exit(Ok(Ok(()))));
}

#[test]
fn zcashd_compat_supervisor_error_does_not_exit_zakura() {
    assert!(!StartCmd::zcashd_compat_supervisor_should_exit(Ok(Err(
        eyre!("simulated zcashd supervisor runtime failure"),
    ))));
}

#[tokio::test]
async fn zcashd_compat_supervisor_panic_does_not_exit_zakura() {
    let join_err = tokio::spawn(async {
        panic!("simulated zcashd supervisor panic");
    })
    .await
    .expect_err("task should panic");

    assert!(!StartCmd::zcashd_compat_supervisor_should_exit(Err(
        join_err
    )));
}

#[test]
fn header_sync_fatal_event_returns_an_error_and_starts_shutdown() {
    let authority = zakura_header_chain::BodyWorkAuthority {
        header: zakura_header_chain::HeaderWorkAuthority {
            header_generation: zakura_header_chain::HeaderGeneration::new(3),
            branch: zakura_header_chain::BranchId::new(block::Hash([1; 32]), block::Hash([2; 32])),
        },
        verified_generation: zakura_header_chain::VerifiedGeneration::new(4),
        body_work_epoch: zakura_header_chain::BodyWorkEpoch::default(),
    };
    let owner = authority
        .bind(
            5,
            std::num::NonZeroU64::new(6).expect("the test request ID is nonzero"),
        )
        .into();
    let event = zakura_network::zakura::HeaderSyncFatalEvent {
        phase: "apply",
        owner,
        repair_generation: 7,
        target: zakura_header_chain::Frontier::new(block::Height(8), block::Hash([2; 32])),
        elapsed: std::time::Duration::from_secs(30 * 60),
    };
    let shutdown = CancellationToken::new();

    let error = StartCmd::handle_header_sync_fatal_event(event, &shutdown)
        .expect_err("a fatal VCT operation must stop the node");

    assert!(shutdown.is_cancelled(), "the node starts normal shutdown");
    assert!(error.to_string().contains("VCT local apply operation"));
}

#[tokio::test]
async fn block_sync_driver_exit_returns_an_error_and_starts_shutdown() {
    let shutdown = CancellationToken::new();
    let (fatal_tx, mut fatal_rx) = tokio::sync::mpsc::unbounded_channel();

    supervise_block_sync_driver(async {}, fatal_tx, shutdown.clone()).await;
    fatal_rx
        .recv()
        .await
        .expect("an unexpected driver exit must notify the node root");

    let error = StartCmd::handle_block_sync_driver_exit(&shutdown)
        .expect_err("a critical block-sync driver exit must stop the node");

    assert!(shutdown.is_cancelled(), "the node starts normal shutdown");
    assert!(error.to_string().contains("block-sync driver exited"));
}

#[tokio::test]
async fn block_sync_driver_panic_notifies_the_node_root() {
    let shutdown = CancellationToken::new();
    let (fatal_tx, mut fatal_rx) = tokio::sync::mpsc::unbounded_channel();
    let driver = tokio::spawn(supervise_block_sync_driver(
        async { panic!("simulated block-sync driver panic") },
        fatal_tx,
        shutdown,
    ));

    fatal_rx
        .recv()
        .await
        .expect("a driver panic must notify the node root");
    let error = driver
        .await
        .expect_err("the simulated driver panic propagates");
    assert!(error.is_panic(), "the driver task reports a panic");
}

#[tokio::test]
async fn unpolled_block_sync_driver_cancellation_notifies_the_node_root() {
    let shutdown = CancellationToken::new();
    let (fatal_tx, mut fatal_rx) = tokio::sync::mpsc::unbounded_channel();
    let driver = supervise_block_sync_driver(std::future::pending(), fatal_tx, shutdown);

    drop(driver);

    fatal_rx
        .recv()
        .await
        .expect("canceling an unpolled driver must notify the node root");
}

#[tokio::test]
async fn requested_shutdown_suppresses_block_sync_driver_fatal_event() {
    let shutdown = CancellationToken::new();
    let (fatal_tx, mut fatal_rx) = tokio::sync::mpsc::unbounded_channel();
    shutdown.cancel();

    supervise_block_sync_driver(async {}, fatal_tx, shutdown).await;

    assert_eq!(
        fatal_rx.recv().await,
        None,
        "requested shutdown closes the channel without a fatal event",
    );
}

/// Spawns a task that never finishes, and a receiver that errors once the task is aborted.
fn spawn_until_aborted() -> (
    tokio::task::JoinHandle<Result<(), eyre::Report>>,
    tokio::sync::oneshot::Receiver<()>,
) {
    let (held_by_task, aborted) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let _held_by_task = held_by_task;
        std::future::pending().await
    });
    (task, aborted)
}

async fn assert_aborted(aborted: tokio::sync::oneshot::Receiver<()>) {
    tokio::time::timeout(std::time::Duration::from_secs(10), aborted)
        .await
        .expect("an aborted task drops its sender")
        .expect_err("the task never sends");
}

#[tokio::test]
async fn supervised_task_exit_is_reported_with_its_exit_status() {
    let mut node_tasks = NodeTasks::default();
    assert!(
        node_tasks.next_supervised_exit().await.is_none(),
        "no task is supervised yet",
    );

    let (still_running, _aborted) = spawn_until_aborted();
    node_tasks.supervise("still running", still_running, |result| result);
    node_tasks.supervise("clean exit", tokio::spawn(async {}), Ok);
    node_tasks
        .next_supervised_exit()
        .await
        .expect("the clean exit task is supervised")
        .expect("a clean exit is not a node failure");

    node_tasks.supervise(
        "failing",
        tokio::spawn(async { Err(std::io::Error::other("task failed")) }),
        error_exit_status,
    );
    let error = node_tasks
        .next_supervised_exit()
        .await
        .expect("the failing task is supervised")
        .expect_err("a task error is a node failure");
    assert_eq!(error.to_string(), "task failed");
}

#[tokio::test]
async fn server_error_does_not_fail_the_node() {
    let mut node_tasks = NodeTasks::default();
    node_tasks.supervise_server(
        "test",
        tokio::spawn(async { Err(tower::BoxError::from("server failed")) }),
    );

    node_tasks
        .next_supervised_exit()
        .await
        .expect("the server task is supervised")
        .expect("a server error stops the node without an error");
}

#[tokio::test]
#[should_panic(expected = "unexpected panic in the panicking task")]
async fn supervised_task_panic_is_propagated() {
    let mut node_tasks = NodeTasks::default();
    node_tasks.supervise(
        "panicking",
        tokio::spawn(async { panic!("task panicked") }),
        Ok,
    );

    let _ = node_tasks.next_supervised_exit().await;
}

#[tokio::test]
async fn abort_supervised_leaves_tracked_tasks_running_until_drop() {
    let mut node_tasks = NodeTasks::default();
    let (supervised, supervised_aborted) = spawn_until_aborted();
    let (tracked, mut tracked_aborted) = spawn_until_aborted();
    node_tasks.supervise("supervised", supervised, |result| result);
    node_tasks.track(&tracked);

    node_tasks.abort_supervised();
    assert_aborted(supervised_aborted).await;
    assert!(
        matches!(
            tracked_aborted.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ),
        "a tracked task keeps running after the supervised tasks are aborted",
    );

    drop(node_tasks);
    assert_aborted(tracked_aborted).await;
}

#[tokio::test]
async fn dropping_node_tasks_aborts_supervised_tasks() {
    let mut node_tasks = NodeTasks::default();
    let (supervised, supervised_aborted) = spawn_until_aborted();
    node_tasks.supervise("supervised", supervised, |result| result);

    drop(node_tasks);
    assert_aborted(supervised_aborted).await;
}

const GIB: u64 = 1 << 30;

/// `auto` sizes from the probe's budget limit, `memory.high` included, and
/// with no cgroup mount from host RAM.
#[test]
fn auto_budget_uses_the_probe_budget_limit() {
    let host = HostMemory {
        hard_bytes: 24 * GIB,
        high_bytes: Some(12 * GIB),
        cgroup: ProcessCgroup::Mapped,
    };
    assert_eq!(auto_host_budget(Ok(host)).unwrap(), (12 * GIB, None));
    for cgroup in [ProcessCgroup::Absent, ProcessCgroup::Unmounted] {
        let host = HostMemory {
            hard_bytes: 64 * GIB,
            high_bytes: None,
            cgroup,
        };
        assert_eq!(auto_host_budget(Ok(host)).unwrap().0, 64 * GIB);
    }
}

/// `auto` starts from the limits the probe read, and warns, naming
/// `[memory] budget`, when a tighter limit can hide: with no cgroup mount, or
/// behind a cgroup v2 mount that hides the parent cgroups (F-1137).
#[test]
fn auto_budget_warns_when_a_limit_can_hide() {
    for (cgroup, warns) in [
        (ProcessCgroup::Absent, false),
        (ProcessCgroup::Mapped, false),
        (ProcessCgroup::MappedSubtree, true),
        (ProcessCgroup::Unmounted, true),
    ] {
        let host = HostMemory {
            hard_bytes: 64 * GIB,
            high_bytes: Some(8 * GIB),
            cgroup,
        };
        let (budget_bytes, warning) = auto_host_budget(Ok(host)).unwrap();
        assert_eq!(budget_bytes, 8 * GIB, "{cgroup:?}");
        assert_eq!(warning.is_some(), warns, "{cgroup:?}: {warning:?}");
        if let Some(warning) = warning {
            assert!(warning.contains("[memory] budget"), "{cgroup:?}: {warning}");
        }
    }
}

/// An unreadable probe fails startup and names `[memory] budget` (`02 §2`).
#[test]
fn unreadable_probe_names_memory_budget_setting() {
    let error = auto_host_budget(Err(eyre!("failed to read /proc/meminfo")))
        .unwrap_err()
        .to_string();
    assert!(error.contains("/proc/meminfo"), "{error}");
    assert!(error.contains("[memory] budget"), "{error}");
}

/// A mounted cgroup hierarchy that doesn't show the process's cgroup fails
/// startup and names `[memory] budget`: the probe could miss the limit.
#[test]
fn unmapped_cgroup_names_memory_budget_setting() {
    let host = HostMemory {
        hard_bytes: 64 * GIB,
        high_bytes: None,
        cgroup: ProcessCgroup::Unmapped,
    };
    let error = auto_host_budget(Ok(host)).unwrap_err().to_string();
    assert!(error.contains("[memory] budget"), "{error}");
}

/// A fixed budget warns when it is above the detected budget limit, and
/// ignores a failed probe.
#[test]
fn fixed_budget_warns_above_the_detected_limit() {
    let host = || {
        Ok(HostMemory {
            hard_bytes: 24 * GIB,
            high_bytes: Some(12 * GIB),
            cgroup: ProcessCgroup::Mapped,
        })
    };
    assert_eq!(limit_below_fixed_budget(16 * GIB, host()), Some(12 * GIB));
    assert_eq!(limit_below_fixed_budget(12 * GIB, host()), None);
    assert_eq!(
        limit_below_fixed_budget(16 * GIB, Err(eyre!("unsupported platform"))),
        None
    );
}

/// The budget governs only the v2 stack (`02 §2`): a legacy node starts with a
/// `[memory]` section that a v2 node refuses, and doesn't resolve it. A v2 node
/// counts the state's parser allowance and an operator-set read limit.
#[test]
fn memory_budget_resolves_only_on_the_v2_stack() {
    use zakura_network::zakura::memory::{
        ByteSize, MemoryBudget, ResolvedMemoryBudget, DEFAULT_STATE_READ_PARSER_BYTES,
    };

    let mut config = ZakuradConfig::default();
    config.network.p2p_stack = P2pStack::Legacy;
    config.memory.budget = MemoryBudget::Fixed(ByteSize(0));
    let network =
        StartCmd::network_config_for_start(&config).expect("the legacy stack ignores [memory]");
    assert_eq!(
        network.zakura.memory_budget,
        ResolvedMemoryBudget::default()
    );

    config.network.p2p_stack = P2pStack::Zakura;
    let error =
        StartCmd::network_config_for_start(&config).expect_err("the v2 stack validates [memory]");
    assert!(error.to_string().contains("[memory] budget"), "{error}");

    config.memory.budget = MemoryBudget::Fixed(ByteSize(16 << 30));
    config.state.read_result_byte_limit = std::num::NonZeroU64::new(1 << 30);
    let resolved = StartCmd::network_config_for_start(&config)
        .expect("a fixed budget resolves")
        .zakura
        .memory_budget;
    assert_eq!(resolved.derivation.host_budget_bytes, 16 << 30);
    assert_eq!(resolved.read_result_byte_limit, Some(1 << 30));
    // The plan's default allowance is the state's default.
    assert_eq!(
        resolved.state_read_parser_bytes,
        zakura_state::Config::default()
            .read_parser_bytes()
            .expect("the default state config fits")
    );
    assert_eq!(
        resolved.state_read_parser_bytes,
        DEFAULT_STATE_READ_PARSER_BYTES
    );
}

/// Zakura refuses to start with a configured shielded pool freeze height at or below the last
/// checkpoint, including when checkpoint sync is off, and starts with a higher one.
#[test]
fn configured_shielded_pool_freeze_heights_are_checked_at_startup() {
    for checkpoint_sync in [true, false] {
        let mut config = ZakuradConfig::default();
        config.consensus.checkpoint_sync = checkpoint_sync;
        let max_checkpoint = config.network.network.checkpoint_list().max_height();

        config.consensus.shielded_pool_freeze_heights.ironwood = Some(max_checkpoint);
        let error = StartCmd::default()
            .override_config(config.clone())
            .expect_err("the height is at the last checkpoint");
        let error = format!("{error:?}");
        assert!(
            error.contains("consensus.shielded_pool_freeze_heights.ironwood")
                && error.contains("at or below the last checkpoint"),
            "{error}"
        );

        let above = (max_checkpoint + 1).expect("the height is valid");
        config.consensus.shielded_pool_freeze_heights.ironwood = Some(above);
        let config = StartCmd::default()
            .override_config(config)
            .expect("the height is above the last checkpoint");
        let freezes = config
            .consensus
            .shielded_pool_freezes(&config.network.network)
            .expect("the height is valid");
        assert_eq!(
            freezes
                .iter()
                .map(|(_, freeze)| freeze.height)
                .collect::<Vec<_>>(),
            [above]
        );
    }
}

#[test]
fn private_block_profiles_require_isolated_regtest() {
    use zakura_chain::parameters::Network;
    let mut config = ZakuradConfig::default();
    config.network.p2p_stack = P2pStack::Zakura;
    config.rpc.listen_addr = Some("127.0.0.1:8232".parse().unwrap());
    for network in [Network::Mainnet, Network::new_default_testnet()] {
        config.network.network = network;
        StartCmd::check_block_profile(&config, 2_000_000).unwrap();
        for mb in [8, 32, 128, 256] {
            assert!(StartCmd::check_block_profile(&config, mb * 1_000_000).is_err());
        }
    }
    config.network.network = Network::new_regtest(Default::default());
    StartCmd::check_block_profile(&config, 256_000_000).unwrap();
    config.rpc.listen_addr = Some("0.0.0.0:8232".parse().unwrap());
    assert!(StartCmd::check_block_profile(&config, 256_000_000).is_err());
    config.rpc.listen_addr = None;
    config.network.p2p_stack = P2pStack::Legacy;
    assert!(StartCmd::check_block_profile(&config, 256_000_000).is_err());
}

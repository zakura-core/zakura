//! Implements methods for testing [`Handshake`]

#![allow(clippy::unwrap_in_result)]

use std::{
    collections::HashSet,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

use super::*;
use crate::{
    peer::BlockAnnouncements,
    peer_set::ActiveConnectionCounter,
    zakura::{ZakuraPeerId, ZakuraUpgradeOutcome},
    P2pStack,
};
use tokio::io::duplex;
use tower::ServiceExt;
use zakura_chain::{block, chain_tip::NoChainTip};
use zakura_test::mock_service::{MockService, PanicAssertion};

static TEST_ZAKURA_SECRET_KEY_COUNTER: AtomicUsize = AtomicUsize::new(1);
const TEST_HANDSHAKE_USER_AGENT: &str = "/Zebra:handshake-test/";
const TEST_LOCAL_USER_AGENT: &str = "/Zebra:local-test/";
const TEST_REMOTE_USER_AGENT: &str = "/Zebra:remote-test/";

impl<S, C> Handshake<S, C>
where
    S: Service<Request, Response = Response, Error = BoxError> + Clone + Send + 'static,
    S::Future: Send,
    C: ChainTip + Clone + Send + 'static,
{
    /// Returns a count of how many connection nonces are stored in this [`Handshake`]
    pub async fn nonce_count(&self) -> usize {
        self.nonces.lock().await.len()
    }
}

fn peer_addr(port: u16) -> PeerSocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, port)).into()
}

#[test]
fn serialization_error_metric_labels_ignore_details() {
    for detail in ["first error detail", "second error detail"] {
        let error = SerializationError::from(std::io::Error::other(detail));
        assert_eq!(serialization_error_metric_label(&error), "io");
        assert_eq!(
            serialization_error_metric_label(&SerializationError::Parse(detail)),
            "parse",
        );
    }
}

#[test]
fn connected_addr_labels_require_explicit_opt_in() {
    let peer = ConnectedAddr::new_outbound_direct(
        "192.0.2.1:8233".parse().expect("valid test peer address"),
    );

    assert_eq!(peer.addr_label(false), "v4redacted:8233");
    assert_eq!(peer.addr_label(true), "192.0.2.1:8233");
    assert_eq!(ConnectedAddr::Isolated.addr_label(true), "isolated");

    let debug = format!("{peer:?}");
    assert!(debug.contains("v4redacted:8233"));
    assert!(!debug.contains("192.0.2.1"));
}

#[test]
fn diagnostic_remote_addr_excludes_proxy_connection_identifiers() {
    let proxy_addr: SocketAddr = "192.0.2.10:9050".parse().expect("valid proxy address");
    let local_addr: SocketAddr = "127.0.0.1:49152".parse().expect("valid local address");
    let outbound_proxy = ConnectedAddr::new_outbound_proxy(proxy_addr, local_addr);
    let inbound_proxy = ConnectedAddr::new_inbound_proxy(proxy_addr);

    assert_eq!(
        outbound_proxy.get_transient_addr(),
        Some(local_addr.into()),
        "the transient outbound proxy identifier is the local socket",
    );
    assert_eq!(outbound_proxy.diagnostic_remote_addr(), None);
    assert_eq!(inbound_proxy.diagnostic_remote_addr(), None);
    assert_eq!(
        ConnectedAddr::new_outbound_direct(peer_addr(8233)).diagnostic_remote_addr(),
        Some(peer_addr(8233)),
    );
}

#[test]
fn noncanonical_shielded_proof_size_gets_ban_score() {
    assert_eq!(
        inbound_error_misbehavior_score(&SerializationError::NonCanonicalShieldedProofSize),
        constants::MAX_PEER_MISBEHAVIOR_SCORE
    );
    assert_eq!(
        inbound_error_misbehavior_score(&SerializationError::Parse("test parser error")),
        0
    );
}

fn test_config(p2p_stack: P2pStack) -> Config {
    Config::for_test(p2p_stack)
}

fn upgraded_outcome() -> ZakuraUpgradeOutcome {
    ZakuraUpgradeOutcome::Upgraded {
        peer_id: ZakuraPeerId::new(vec![7; 32]).expect("test peer id is within bounds"),
        conn_id: 1,
    }
}

async fn negotiate_test_pair(
    local_config: Config,
    remote_config: Config,
) -> (Arc<ConnectionInfo>, Arc<ConnectionInfo>) {
    let (local_stream, remote_stream) = duplex(16 * 1024);
    let mut local_conn = Framed::new(
        local_stream,
        Codec::builder().for_network(&local_config.network).finish(),
    );
    let mut remote_conn = Framed::new(
        remote_stream,
        Codec::builder()
            .for_network(&remote_config.network)
            .finish(),
    );

    let local_addr = ConnectedAddr::new_outbound_direct(peer_addr(18233));
    let remote_addr = ConnectedAddr::new_inbound_direct(peer_addr(28233));

    let local_nonces = Arc::new(futures::lock::Mutex::new(IndexSet::new()));
    let remote_nonces = Arc::new(futures::lock::Mutex::new(IndexSet::new()));

    let local_min_version = MinimumPeerVersion::new(NoChainTip, &local_config.network);
    let remote_min_version = MinimumPeerVersion::new(NoChainTip, &remote_config.network);

    let local_services = local_config.handshake_services(PeerServices::NODE_NETWORK);
    let remote_services = remote_config.handshake_services(PeerServices::NODE_NETWORK);
    let local_user_agent = TEST_LOCAL_USER_AGENT.to_string();
    let remote_user_agent = TEST_REMOTE_USER_AGENT.to_string();

    let local_task = tokio::spawn(async move {
        negotiate_version(
            &mut local_conn,
            &local_addr,
            local_config,
            local_nonces,
            local_user_agent,
            local_services,
            true,
            local_min_version,
            false,
        )
        .await
    });

    let remote_task = tokio::spawn(async move {
        negotiate_version(
            &mut remote_conn,
            &remote_addr,
            remote_config,
            remote_nonces,
            remote_user_agent,
            remote_services,
            true,
            remote_min_version,
            false,
        )
        .await
    });

    let local_info = local_task.await.unwrap().unwrap();
    let remote_info = remote_task.await.unwrap().unwrap();

    (local_info, remote_info)
}

fn test_handshake(
    config: Config,
    address_book_updater: tokio::sync::mpsc::Sender<MetaAddrChange>,
    calls: Arc<AtomicUsize>,
    outcome: ZakuraUpgradeOutcome,
) -> Handshake<MockService<Request, Response, PanicAssertion>> {
    let inbound_service: MockService<Request, Response, PanicAssertion> =
        MockService::build().for_unit_tests();

    Handshake::builder()
        .with_config(config)
        .with_inbound_service(inbound_service)
        .with_address_book_updater(address_book_updater)
        .with_advertised_services(PeerServices::NODE_NETWORK)
        .with_user_agent(TEST_HANDSHAKE_USER_AGENT.to_string())
        .with_zakura_handshake_connector(crate::zakura::ZakuraHandshakeConnector::for_test(
            calls, outcome,
        ))
        .want_transactions(true)
        .finish()
        .unwrap()
}

fn test_handshake_without_zakura_connector(
    config: Config,
    address_book_updater: tokio::sync::mpsc::Sender<MetaAddrChange>,
) -> Handshake<MockService<Request, Response, PanicAssertion>> {
    let inbound_service: MockService<Request, Response, PanicAssertion> =
        MockService::build().for_unit_tests();

    Handshake::builder()
        .with_config(config)
        .with_inbound_service(inbound_service)
        .with_address_book_updater(address_book_updater)
        .with_advertised_services(PeerServices::NODE_NETWORK)
        .with_user_agent(TEST_HANDSHAKE_USER_AGENT.to_string())
        .want_transactions(true)
        .finish()
        .unwrap()
}

fn test_handshake_with_connector(
    config: Config,
    address_book_updater: tokio::sync::mpsc::Sender<MetaAddrChange>,
    connector: crate::zakura::ZakuraHandshakeConnector,
    peer_registry: PeerRegistry,
) -> Handshake<MockService<Request, Response, PanicAssertion>> {
    let inbound_service: MockService<Request, Response, PanicAssertion> =
        MockService::build().for_unit_tests();

    Handshake::builder()
        .with_config(config)
        .with_inbound_service(inbound_service)
        .with_address_book_updater(address_book_updater)
        .with_advertised_services(PeerServices::NODE_NETWORK)
        .with_user_agent(TEST_HANDSHAKE_USER_AGENT.to_string())
        .with_zakura_handshake_connector(connector)
        .with_peer_registry(peer_registry)
        .want_transactions(true)
        .finish()
        .unwrap()
}

/// Starts a real Zakura endpoint over loopback QUIC for an upgrade test.
///
/// Each endpoint gets an explicit test-only iroh identity and a temporary
/// identity directory, so parallel tests do not share a persisted key or write
/// into the user's real `~/.zakura`.
async fn start_test_zakura_endpoint() -> crate::zakura::ZakuraEndpoint {
    start_test_zakura_endpoint_with_registry().await.0
}

/// Starts a real Zakura endpoint that publishes active peers to a registry.
async fn start_test_zakura_endpoint_with_registry() -> (crate::zakura::ZakuraEndpoint, PeerRegistry)
{
    start_test_zakura_endpoint_listening("127.0.0.1:0").await
}

/// [`start_test_zakura_endpoint_with_registry`], with its QUIC socket bound to
/// `listen_addr`.
async fn start_test_zakura_endpoint_listening(
    listen_addr: &str,
) -> (crate::zakura::ZakuraEndpoint, PeerRegistry) {
    let key_index = TEST_ZAKURA_SECRET_KEY_COUNTER.fetch_add(1, Ordering::Relaxed) % 255 + 1;
    let key_byte = u8::try_from(key_index).expect("key index is in 1..=255 due to modulo");
    let secret = format!("{key_byte:02x}").repeat(32);
    let mut config: Config = toml::from_str(&format!(
        "p2p_stack = 'dual'\ncache_dir = false\nzakura_node_secret_key = '{secret}'\n[zakura]\nlisten_addr = '{listen_addr}'"
    ))
    .expect("test Zakura config with explicit identity key must parse");
    config.identity_dir = crate::config::test_identity_dir();

    let peer_registry = PeerRegistry::default();
    let endpoint = crate::zakura::spawn_zakura_endpoint_with_peer_registry(
        &config,
        None,
        Vec::new(),
        None,
        None,
        peer_registry.clone(),
        None,
    )
    .await
    .expect("Zakura endpoint starts")
    .expect("v2_p2p is enabled in the test config");

    (endpoint, peer_registry)
}

/// Two mutually P2P-v2-capable nodes with live Zakura endpoints should exchange
/// the legacy upgrade prelude over the TCP stream, drop the legacy connection,
/// and establish a real Zakura QUIC connection that registers on both ends.
#[tokio::test]
async fn mutual_p2p_v2_legacy_upgrade_forms_zakura_connection() {
    let _init_guard = zakura_test::init();

    let (local_endpoint, local_peer_registry) = start_test_zakura_endpoint_with_registry().await;
    let (remote_endpoint, remote_peer_registry) = start_test_zakura_endpoint_with_registry().await;

    let (local_stream, remote_stream) = duplex(16 * 1024);
    let (address_book_tx, _address_book_rx) = tokio::sync::mpsc::channel(8);

    let mut local_counter = ActiveConnectionCounter::new_counter();
    let mut remote_counter = ActiveConnectionCounter::new_counter();

    let local_handshake = test_handshake_with_connector(
        test_config(P2pStack::Dual),
        address_book_tx.clone(),
        local_endpoint.connector(),
        local_peer_registry.clone(),
    );
    let remote_handshake = test_handshake_with_connector(
        test_config(P2pStack::Dual),
        address_book_tx,
        remote_endpoint.connector(),
        remote_peer_registry.clone(),
    );

    let local_task = tokio::spawn(local_handshake.oneshot(HandshakeRequest {
        data_stream: local_stream,
        connected_addr: ConnectedAddr::new_outbound_direct(peer_addr(18233)),
        connection_tracker: local_counter.track_connection(),
        deadline: Instant::now() + constants::HANDSHAKE_TIMEOUT,
    }));
    let remote_task = tokio::spawn(remote_handshake.oneshot(HandshakeRequest {
        data_stream: remote_stream,
        connected_addr: ConnectedAddr::new_inbound_direct(peer_addr(28233)),
        connection_tracker: remote_counter.track_connection(),
        deadline: Instant::now() + constants::HANDSHAKE_TIMEOUT,
    }));

    let local_error = local_task.await.unwrap().unwrap_err();
    let remote_error = remote_task.await.unwrap().unwrap_err();

    // A completed upgrade drops the legacy connection on both sides.
    assert!(local_error
        .downcast_ref::<HandshakeError>()
        .is_some_and(|error| matches!(error, HandshakeError::ZakuraUpgradeSelected)));
    assert!(remote_error
        .downcast_ref::<HandshakeError>()
        .is_some_and(|error| matches!(error, HandshakeError::ZakuraUpgradeSelected)));

    // The initiator dialed the responder's advertised Zakura address over QUIC;
    // both supervisors should register the other peer once it completes.
    let local_supervisor = local_endpoint.supervisor();
    let remote_supervisor = remote_endpoint.supervisor();
    let registered = tokio::time::timeout(std::time::Duration::from_secs(15), async {
        loop {
            if !local_supervisor.registered_ids().await.is_empty()
                && !remote_supervisor.registered_ids().await.is_empty()
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(
        registered.is_ok(),
        "the legacy upgrade should establish a Zakura connection registered on both endpoints",
    );

    let local_peers = local_peer_registry.connected_peers();
    assert_eq!(local_peers.len(), 1);
    assert_eq!(local_peers[0].addr, peer_addr(18233));
    assert_eq!(
        local_peers[0].user_agent.as_ref(),
        TEST_HANDSHAKE_USER_AGENT
    );
    assert_eq!(
        local_peers[0].version,
        constants::CURRENT_NETWORK_PROTOCOL_VERSION
    );
    assert!(!local_peers[0].is_inbound);

    let remote_peers = remote_peer_registry.connected_peers();
    assert_eq!(remote_peers.len(), 1);
    assert_eq!(remote_peers[0].addr, peer_addr(28233));
    assert_eq!(
        remote_peers[0].user_agent.as_ref(),
        TEST_HANDSHAKE_USER_AGENT
    );
    assert_eq!(
        remote_peers[0].version,
        constants::CURRENT_NETWORK_PROTOCOL_VERSION
    );
    assert!(remote_peers[0].is_inbound);

    local_endpoint.shutdown().await;
    remote_endpoint.shutdown().await;

    assert!(local_peer_registry.connected_peers().is_empty());
    assert!(remote_peer_registry.connected_peers().is_empty());
}

/// Two dual-stack nodes whose native QUIC dial can never complete, as when a
/// firewall drops UDP between them, keep their legacy connection: each side's
/// hand-off gives up before the handshake times out, and the legacy handshake
/// completes on both ends. That holds even when the initiator's TCP connect
/// used up a second of the connector's timeout.
#[tokio::test]
async fn mutual_upgrade_keeps_legacy_when_native_dial_cannot_reach_the_peer() {
    let _init_guard = zakura_test::init();

    if zakura_test::net::zebra_skip_ipv6_tests() {
        return;
    }

    // An IPv4-only socket can't send to the responder's IPv6-only one, so every
    // native dial fails while the legacy stream works.
    let (local_endpoint, local_peer_registry) =
        start_test_zakura_endpoint_listening("127.0.0.1:0").await;
    let (remote_endpoint, remote_peer_registry) =
        start_test_zakura_endpoint_listening("[::1]:0").await;

    let (local_stream, remote_stream) = duplex(16 * 1024);
    let (address_book_tx, _address_book_rx) = tokio::sync::mpsc::channel(8);

    let mut local_counter = ActiveConnectionCounter::new_counter();
    let mut remote_counter = ActiveConnectionCounter::new_counter();

    let local_handshake = test_handshake_with_connector(
        test_config(P2pStack::Dual),
        address_book_tx.clone(),
        local_endpoint.connector(),
        local_peer_registry,
    );
    let remote_handshake = test_handshake_with_connector(
        test_config(P2pStack::Dual),
        address_book_tx,
        remote_endpoint.connector(),
        remote_peer_registry,
    );

    // The connector's deadline, a second after its timeout started, as if the
    // TCP connect took that long. The connector's timeout layer drops the
    // handshake at the same deadline.
    let local_deadline =
        Instant::now() + constants::HANDSHAKE_TIMEOUT - std::time::Duration::from_secs(1);
    let local_task = tokio::spawn(tokio::time::timeout_at(
        local_deadline,
        local_handshake.oneshot(HandshakeRequest {
            data_stream: local_stream,
            connected_addr: ConnectedAddr::new_outbound_direct(peer_addr(18233)),
            connection_tracker: local_counter.track_connection(),
            deadline: local_deadline,
        }),
    ));
    let remote_task = tokio::spawn(remote_handshake.oneshot(HandshakeRequest {
        data_stream: remote_stream,
        connected_addr: ConnectedAddr::new_inbound_direct(peer_addr(28233)),
        connection_tracker: remote_counter.track_connection(),
        deadline: Instant::now() + constants::HANDSHAKE_TIMEOUT,
    }));

    let local = local_task
        .await
        .expect("the initiator handshake task ends")
        .expect("the initiator handshake finishes before the connector's deadline");
    let remote = remote_task
        .await
        .expect("the responder handshake task ends");
    assert!(
        local.is_ok(),
        "the initiator lost the legacy connection: {:?}",
        local.err()
    );
    assert!(
        remote.is_ok(),
        "the responder lost the legacy connection: {:?}",
        remote.err()
    );

    drop((local, remote));
    local_endpoint.shutdown().await;
    remote_endpoint.shutdown().await;
}

/// The outbound connector's timeout counts its TCP connect, so the connector
/// gives the handshake the same deadline. A dual peer whose native dial can
/// never complete keeps the legacy connection even when a second of that
/// timeout passed before the connect.
#[tokio::test]
async fn connector_keeps_legacy_when_its_connect_used_part_of_the_timeout() {
    use tower::Layer;

    let _init_guard = zakura_test::init();

    if zakura_test::net::zebra_skip_ipv6_tests() {
        return;
    }

    // An IPv4-only socket can't send to the responder's IPv6-only one, so every
    // native dial fails while TCP works.
    let (local_endpoint, local_peer_registry) =
        start_test_zakura_endpoint_listening("127.0.0.1:0").await;
    let (remote_endpoint, remote_peer_registry) =
        start_test_zakura_endpoint_listening("[::1]:0").await;
    let (address_book_tx, _address_book_rx) = tokio::sync::mpsc::channel(8);
    let local_handshake = test_handshake_with_connector(
        test_config(P2pStack::Dual),
        address_book_tx.clone(),
        local_endpoint.connector(),
        local_peer_registry,
    );
    let remote_handshake = test_handshake_with_connector(
        test_config(P2pStack::Dual),
        address_book_tx,
        remote_endpoint.connector(),
        remote_peer_registry,
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a loopback listener binds");
    let listen_addr = listener.local_addr().expect("the listener has an address");

    // The connector under the same timeout layer as in production.
    let mut connector = tower::timeout::TimeoutLayer::new(constants::HANDSHAKE_TIMEOUT)
        .layer(crate::peer::Connector::new(local_handshake));
    let mut local_counter = ActiveConnectionCounter::new_counter();
    let connecting = connector
        .ready()
        .await
        .expect("the connector is ready")
        .call(crate::peer::OutboundConnectorRequest {
            addr: listen_addr.into(),
            connection_tracker: local_counter.track_connection(),
        });
    // A second of the timeout passes before the connect starts.
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    let local_task = tokio::spawn(connecting);

    let (stream, addr) = tokio::time::timeout(constants::HANDSHAKE_TIMEOUT, listener.accept())
        .await
        .expect("the connector dials within its timeout")
        .expect("the dial arrives");
    let mut remote_counter = ActiveConnectionCounter::new_counter();
    let remote = remote_handshake
        .oneshot(HandshakeRequest {
            data_stream: stream,
            connected_addr: ConnectedAddr::new_inbound_direct(addr.into()),
            connection_tracker: remote_counter.track_connection(),
            deadline: Instant::now() + constants::HANDSHAKE_TIMEOUT,
        })
        .await;
    let local = local_task.await.expect("the connector task ends");
    assert!(
        local.is_ok(),
        "the connector lost the legacy connection: {:?}",
        local.err()
    );
    assert!(
        remote.is_ok(),
        "the responder lost the legacy connection: {:?}",
        remote.err()
    );

    drop((local, remote));
    local_endpoint.shutdown().await;
    remote_endpoint.shutdown().await;
}

/// An inbound legacy peer that sends a valid upgrade `Init`, receives our
/// `Accept`, and then never completes the native QUIC dial must not make the
/// responder report `Upgraded` and drop the working legacy TCP connection.
///
/// Regression test for `claude-legacy-upgrade-premature-upgraded-no-native`:
/// the responder previously returned `Upgraded` immediately after sending
/// `Accept`, so the outer handshake dropped legacy TCP with no registered
/// Zakura replacement. The responder must instead wait for the inbound native
/// registration (mirroring the initiator's hand-off wait) and otherwise fall
/// back to a neutral `Rejected`, keeping the legacy connection.
#[tokio::test]
async fn responder_upgrade_keeps_legacy_when_native_dial_never_registers() {
    let _init_guard = zakura_test::init();

    // A real responder endpoint with a live Zakura supervisor.
    let responder_endpoint = start_test_zakura_endpoint().await;
    let connector = responder_endpoint.connector();

    let network = test_config(P2pStack::Dual).network;
    let config = ZakuraHandshakeConfig::for_network(&network);

    // The legacy `version` nonces the responder observed for this peer.
    let nonces = ZakuraLegacyNonces {
        local_zebra_nonce: Nonce(0x1111_1111_1111_1111),
        remote_zebra_nonce: Nonce(0x2222_2222_2222_2222),
    };

    // The responder advertises its own live Zakura hints in the `Accept`.
    let (local_node_id, local_direct_addresses) = connector
        .local_iroh_hints()
        .await
        .expect("a live Zakura endpoint exposes local upgrade hints");

    let (responder_stream, peer_stream) = duplex(16 * 1024);
    let mut responder_conn = Framed::new(
        responder_stream,
        Codec::builder().for_network(&network).finish(),
    );
    let mut peer_conn = Framed::new(peer_stream, Codec::builder().for_network(&network).finish());

    // A valid `Init` that passes the responder's static, nonce, and protocol
    // validation, claiming a real 32-byte iroh identity the attacker never
    // brings online over native QUIC.
    let init = P2pV2UpgradeInit {
        magic: PRELUDE_MAGIC,
        prelude_version: config.prelude_version,
        zakura_protocol_min: config.zakura_protocol_min,
        zakura_protocol_max: config.zakura_protocol_max,
        network_id: config.network_id,
        chain_id: config.chain_id,
        capabilities: config.supported_capabilities,
        // The peer's nonce labels are the mirror image of the responder's.
        local_zebra_nonce: nonces.remote_zebra_nonce,
        remote_zebra_nonce: nonces.local_zebra_nonce,
        upgrade_nonce: [9u8; 32],
        iroh_node_id: vec![7u8; 32],
        iroh_direct_addresses: vec![b"192.0.2.1:1".to_vec()],
        iroh_relay_hint: None,
        max_control_frame_bytes: config.max_control_frame_bytes,
        max_open_streams: config.max_open_streams,
    };

    // The malicious initiator: send the `Init`, read the `Accept`, then go
    // silent (never dial the responder's native Zakura endpoint), holding the
    // legacy stream open for the rest of the test.
    let attacker = async move {
        let init_bytes = P2pV2Upgrade::Init(init)
            .encode()
            .expect("a valid init encodes");
        peer_conn
            .send(Message::P2pV2Upgrade(init_bytes))
            .await
            .expect("the initiator sends its upgrade init");

        let reply = peer_conn
            .next()
            .await
            .expect("the responder replies before closing the legacy stream")
            .expect("the reply frame decodes");
        let Message::P2pV2Upgrade(payload) = reply else {
            panic!("the responder must reply with a p2pv2 upgrade message");
        };
        assert!(
            matches!(P2pV2Upgrade::decode(&payload), Ok(P2pV2Upgrade::Accept(_))),
            "the responder must accept a valid init before waiting for native registration",
        );

        peer_conn
    };

    // The responder must not finalize the upgrade until a native registration
    // appears; with no dial it falls back after the appear timeout. The bound
    // makes a regression (immediate `Upgraded`) or a hang fail loudly.
    let responder = run_responder_upgrade(
        &mut responder_conn,
        &connector,
        &config,
        nonces,
        local_node_id,
        local_direct_addresses,
        Instant::now() + std::time::Duration::from_millis(50),
    );

    let (outcome, _held_peer_conn) = tokio::join!(
        tokio::time::timeout(std::time::Duration::from_secs(45), responder),
        attacker,
    );

    let outcome = outcome
        .expect("responder upgrade resolves within the time bound")
        .expect("responder upgrade returns an outcome, not a handshake error");

    assert!(
        matches!(outcome, ZakuraUpgradeOutcome::Rejected { .. }),
        "the responder reported {outcome:?}; it must keep the legacy connection \
         (a neutral Rejected fallback) when the inbound peer sends a valid Init but \
         never registers a native Zakura connection",
    );

    responder_endpoint.shutdown().await;
}

/// An inbound legacy peer that advertised `NODE_P2P_V2` and frames a `p2pv2up`
/// message whose payload fails to decode must be disconnected on the first
/// malformed upgrade message, not silently kept on the legacy connection.
///
/// Regression test for `claude-legacy-upgrade-malformed-fallback-fail-open`
/// (responder facet): `read_upgrade_prelude` previously erased
/// `P2pV2Upgrade::decode` errors to `None` via `.ok()`, so the responder mapped
/// malformed bytes to a neutral reject plus legacy fallback. That let a peer
/// force a downgrade to legacy by sending garbage upgrade bytes (SR-7
/// fail-open). The malformed prelude must instead surface as a non-neutral
/// `ZakuraUpgradePreludeMalformed` disconnect.
#[tokio::test]
async fn responder_upgrade_disconnects_on_malformed_prelude() {
    let _init_guard = zakura_test::init();

    let network = test_config(P2pStack::Dual).network;
    let config = ZakuraHandshakeConfig::for_network(&network);
    let nonces = ZakuraLegacyNonces {
        local_zebra_nonce: Nonce(0x1111_1111_1111_1111),
        remote_zebra_nonce: Nonce(0x2222_2222_2222_2222),
    };
    // The malformed-prelude branch returns before any endpoint use, so a
    // connector without a live endpoint is enough to exercise the responder
    // path.
    let connector = crate::zakura::ZakuraHandshakeConnector::unavailable();

    let (responder_stream, peer_stream) = duplex(16 * 1024);
    let mut responder_conn = Framed::new(
        responder_stream,
        Codec::builder().for_network(&network).finish(),
    );
    let mut peer_conn = Framed::new(peer_stream, Codec::builder().for_network(&network).finish());

    // A framed `p2pv2up` message whose payload has an unknown discriminator, so
    // `P2pV2Upgrade::decode` fails. Oversized/trailing/truncated payloads share
    // this same decode-error path.
    let attacker = async move {
        peer_conn
            .send(Message::P2pV2Upgrade(vec![0xFF; 16]))
            .await
            .expect("the malformed initiator frames its bogus upgrade prelude");
        peer_conn
    };

    let responder = run_responder_upgrade(
        &mut responder_conn,
        &connector,
        &config,
        nonces,
        vec![1u8; 32],
        vec![b"127.0.0.1:1".to_vec()],
        Instant::now() + constants::HANDSHAKE_TIMEOUT,
    );

    let (outcome, _held_peer_conn) = tokio::join!(
        tokio::time::timeout(std::time::Duration::from_secs(10), responder),
        attacker,
    );

    let error = outcome
        .expect("the responder upgrade resolves within the time bound")
        .expect_err(
            "a malformed upgrade prelude must disconnect the peer, not fall back to legacy",
        );
    assert!(
        matches!(error, HandshakeError::ZakuraUpgradePreludeMalformed(_)),
        "the responder returned {error:?}; a malformed p2pv2up prelude must be a \
         first-offense disconnect",
    );
    assert!(
        !error.is_neutral_disconnect(),
        "a malformed upgrade prelude must be a penalized peer failure, not a neutral \
         legacy fallback",
    );
}

/// A panic in structured prelude decoding is a terminal serialization error
/// for that legacy peer, not a handshake-task panic.
#[test]
fn upgrade_prelude_parser_panic_becomes_serialization_error() {
    let _init_guard = zakura_test::init();

    let error = decode_upgrade_prelude_with(|| panic!("test prelude parser panic"))
        .expect_err("the parser panic must become a handshake error");

    assert!(matches!(
        error,
        HandshakeError::Serialization(SerializationError::Parse(
            "Zakura P2P v2 upgrade prelude parser panicked"
        ))
    ));
}

/// The TCP initiator side of the same regression: a peer that advertised
/// `NODE_P2P_V2`, receives our `Init`, and replies with a `p2pv2up` message
/// whose payload fails to decode must be disconnected, not kept on legacy.
///
/// Regression test for `claude-legacy-upgrade-malformed-fallback-fail-open`
/// (initiator facet): the initiator previously mapped a malformed `Accept` to a
/// neutral legacy fallback. It must instead surface a non-neutral
/// `ZakuraUpgradePreludeMalformed` disconnect.
#[tokio::test]
async fn initiator_upgrade_disconnects_on_malformed_prelude() {
    let _init_guard = zakura_test::init();

    let network = test_config(P2pStack::Dual).network;
    let config = ZakuraHandshakeConfig::for_network(&network);
    let nonces = ZakuraLegacyNonces {
        local_zebra_nonce: Nonce(0x3333_3333_3333_3333),
        remote_zebra_nonce: Nonce(0x4444_4444_4444_4444),
    };
    let connector = crate::zakura::ZakuraHandshakeConnector::unavailable();

    let (initiator_stream, peer_stream) = duplex(16 * 1024);
    let mut initiator_conn = Framed::new(
        initiator_stream,
        Codec::builder().for_network(&network).finish(),
    );
    let mut peer_conn = Framed::new(peer_stream, Codec::builder().for_network(&network).finish());

    // The malicious responder reads our `Init`, then replies with a framed
    // `p2pv2up` message whose payload fails to decode (an unknown discriminator)
    // instead of a well-formed `Accept`.
    let attacker = async move {
        let init = peer_conn
            .next()
            .await
            .expect("the initiator frames its upgrade init")
            .expect("the init frame decodes at the codec layer");
        assert!(
            matches!(init, Message::P2pV2Upgrade(_)),
            "the initiator must send an upgrade init first",
        );
        peer_conn
            .send(Message::P2pV2Upgrade(vec![0xFF; 16]))
            .await
            .expect("the malformed responder frames its bogus accept");
        peer_conn
    };

    let initiator = run_initiator_upgrade(
        &mut initiator_conn,
        &connector,
        &config,
        nonces,
        vec![1u8; 32],
        vec![b"127.0.0.1:1".to_vec()],
        Instant::now() + constants::HANDSHAKE_TIMEOUT,
    );

    let (outcome, _held_peer_conn) = tokio::join!(
        tokio::time::timeout(std::time::Duration::from_secs(10), initiator),
        attacker,
    );

    let error = outcome
        .expect("the initiator upgrade resolves within the time bound")
        .expect_err("a malformed upgrade accept must disconnect the peer, not fall back to legacy");
    assert!(
        matches!(error, HandshakeError::ZakuraUpgradePreludeMalformed(_)),
        "the initiator returned {error:?}; a malformed p2pv2up accept must be a \
         first-offense disconnect",
    );
    assert!(!error.is_neutral_disconnect());
}

/// The legacy handshake can drop an initiator upgrade before its hand-off
/// returns, as at the hand-off deadline. When it does, the maintained native
/// dial the upgrade started must stop too, once its in-flight attempt ends.
/// Otherwise a legacy responder that advertises an unreachable Zakura address
/// leaks one redialing task per upgrade.
///
/// Regression test for V12 #298060.
#[tokio::test(start_paused = true)]
async fn timed_out_initiator_upgrade_does_not_leak_upgrade_dial() {
    let _init_guard = zakura_test::init();

    let initiator_endpoint = start_test_zakura_endpoint().await;
    let connector = initiator_endpoint.connector();
    let (local_node_id, local_direct_addresses) = connector
        .local_iroh_hints()
        .await
        .expect("a live Zakura endpoint exposes local upgrade hints");

    let network = test_config(P2pStack::Dual).network;
    let config = ZakuraHandshakeConfig::for_network(&network);
    let nonces = ZakuraLegacyNonces {
        local_zebra_nonce: Nonce(0x5555_5555_5555_5555),
        remote_zebra_nonce: Nonce(0x6666_6666_6666_6666),
    };
    // The responder's nonce labels are the mirror image of the initiator's.
    let responder_nonces = ZakuraLegacyNonces {
        local_zebra_nonce: nonces.remote_zebra_nonce,
        remote_zebra_nonce: nonces.local_zebra_nonce,
    };

    let (initiator_stream, responder_stream) = duplex(16 * 1024);
    let mut initiator_conn = Framed::new(
        initiator_stream,
        Codec::builder().for_network(&network).finish(),
    );
    let mut responder_conn = Framed::new(
        responder_stream,
        Codec::builder().for_network(&network).finish(),
    );

    // The responder accepts with a real iroh node id at an RFC 5737 TEST-NET-1
    // address, so the initiator's native dial never registers.
    let responder_connector = crate::zakura::ZakuraHandshakeConnector::unavailable();
    let responder = run_responder_upgrade(
        &mut responder_conn,
        &responder_connector,
        &config,
        responder_nonces,
        zakura_quic::NodeSecretKey::generate()
            .public()
            .as_bytes()
            .to_vec(),
        vec![b"192.0.2.1:1".to_vec()],
        Instant::now() + constants::HANDSHAKE_TIMEOUT,
    );
    // A hand-off deadline past the handshake timeout, so the timeout drops it.
    let initiator = tokio::time::timeout(
        constants::HANDSHAKE_TIMEOUT,
        run_initiator_upgrade(
            &mut initiator_conn,
            &connector,
            &config,
            nonces,
            local_node_id,
            local_direct_addresses,
            Instant::now() + 2 * constants::HANDSHAKE_TIMEOUT,
        ),
    );

    let (initiator, _responder) = tokio::join!(initiator, responder);

    assert!(
        initiator.is_err(),
        "the upgrade must outlast the handshake timeout, so the timeout drops it",
    );
    // The cancelled dial starts no new attempt, so it ends with its
    // in-flight one.
    tokio::time::timeout(Duration::from_secs(30), async {
        while initiator_endpoint.upgrade_dial_count() > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a timed-out legacy upgrade leaked its maintained native dial");

    initiator_endpoint.shutdown().await;
}

#[tokio::test]
async fn p2p_v2_service_bit_advertisement_preserves_user_agent() {
    let _init_guard = zakura_test::init();

    assert!(!test_config(P2pStack::Legacy)
        .handshake_services(PeerServices::NODE_NETWORK | PeerServices::NODE_P2P_V2)
        .contains(PeerServices::NODE_P2P_V2));

    let (disabled_peer_seen_by_enabled, enabled_peer_seen_by_disabled) =
        negotiate_test_pair(test_config(P2pStack::Dual), test_config(P2pStack::Legacy)).await;

    assert!(!disabled_peer_seen_by_enabled
        .remote
        .services
        .contains(PeerServices::NODE_P2P_V2));
    assert!(!disabled_peer_seen_by_enabled
        .remote
        .address_from
        .untrusted_services()
        .contains(PeerServices::NODE_P2P_V2));
    assert_eq!(
        disabled_peer_seen_by_enabled.remote.user_agent,
        TEST_REMOTE_USER_AGENT
    );

    assert!(enabled_peer_seen_by_disabled
        .remote
        .services
        .contains(PeerServices::NODE_P2P_V2));
    assert!(enabled_peer_seen_by_disabled
        .remote
        .address_from
        .untrusted_services()
        .contains(PeerServices::NODE_P2P_V2));
    assert_eq!(
        enabled_peer_seen_by_disabled.remote.user_agent,
        TEST_LOCAL_USER_AGENT
    );
}

#[test]
fn handshake_preserves_configured_user_agent_for_every_stack() {
    let _init_guard = zakura_test::init();
    let (address_book_tx, _address_book_rx) = tokio::sync::mpsc::channel(8);

    for p2p_stack in [P2pStack::Legacy, P2pStack::Dual, P2pStack::Zakura] {
        let handshake = test_handshake_without_zakura_connector(
            test_config(p2p_stack),
            address_book_tx.clone(),
        );

        assert_eq!(handshake.user_agent, TEST_HANDSHAKE_USER_AGENT);
    }
}

#[test]
fn zakura_upgrade_errors_are_neutral_disconnects() {
    let _init_guard = zakura_test::init();

    assert!(HandshakeError::ZakuraUpgradeSelected.is_neutral_disconnect());
    assert!(
        HandshakeError::ZakuraUpgrade(crate::zakura::ZakuraUpgradeError::Unavailable)
            .is_neutral_disconnect()
    );
    assert!(!HandshakeError::Timeout.is_neutral_disconnect());
    // A malformed upgrade prelude is a real peer failure: it must be demoted
    // (reported failed), not treated as a neutral legacy fallback.
    assert!(!HandshakeError::ZakuraUpgradePreludeMalformed(
        crate::zakura::ZakuraProtocolError::InvalidDiscriminator(0xFF)
    )
    .is_neutral_disconnect());
}

#[test]
fn p2p_v2_upgrade_uses_main_version_services_only() {
    let _init_guard = zakura_test::init();

    let config = test_config(P2pStack::Dual);

    let addr = peer_addr(18233);
    let inconsistent_remote = VersionMessage {
        version: constants::CURRENT_NETWORK_PROTOCOL_VERSION,
        services: PeerServices::NODE_NETWORK,
        timestamp: Utc::now(),
        address_recv: AddrInVersion::new(addr, PeerServices::NODE_NETWORK),
        address_from: AddrInVersion::new(
            addr,
            PeerServices::NODE_NETWORK | PeerServices::NODE_P2P_V2,
        ),
        nonce: Nonce(1),
        user_agent: "/Zebra:test/".to_string(),
        start_height: block::Height(0),
        relay: true,
    };

    let connection_info = ConnectionInfo {
        connected_addr: ConnectedAddr::new_outbound_direct(addr),
        local: inconsistent_remote.clone(),
        remote: inconsistent_remote,
        negotiated_version: constants::CURRENT_NETWORK_PROTOCOL_VERSION,
        is_protected_peer: false,
    };

    assert!(!should_attempt_zakura_upgrade(&config, &connection_info));
}

#[test]
fn p2p_v2_upgrade_requires_local_enable_and_remote_service_bit() {
    let _init_guard = zakura_test::init();

    let addr = peer_addr(18233);
    let version = |services| VersionMessage {
        version: constants::CURRENT_NETWORK_PROTOCOL_VERSION,
        services,
        timestamp: Utc::now(),
        address_recv: AddrInVersion::new(addr, PeerServices::NODE_NETWORK),
        address_from: AddrInVersion::new(addr, services),
        nonce: Nonce(1),
        user_agent: "/Zebra:test/".to_string(),
        start_height: block::Height(0),
        relay: true,
    };
    let connection_info = |remote_services| ConnectionInfo {
        connected_addr: ConnectedAddr::new_outbound_direct(addr),
        local: version(PeerServices::NODE_NETWORK | PeerServices::NODE_P2P_V2),
        remote: version(remote_services),
        negotiated_version: constants::CURRENT_NETWORK_PROTOCOL_VERSION,
        is_protected_peer: false,
    };

    assert!(!should_attempt_zakura_upgrade(
        &test_config(P2pStack::Legacy),
        &connection_info(PeerServices::NODE_NETWORK | PeerServices::NODE_P2P_V2),
    ));
    assert!(!should_attempt_zakura_upgrade(
        &test_config(P2pStack::Dual),
        &connection_info(PeerServices::NODE_NETWORK),
    ));
    assert!(should_attempt_zakura_upgrade(
        &test_config(P2pStack::Dual),
        &connection_info(PeerServices::NODE_NETWORK | PeerServices::NODE_P2P_V2),
    ));

    // Another service bit neither starts nor blocks the upgrade.
    assert!(!should_attempt_zakura_upgrade(
        &test_config(P2pStack::Dual),
        &connection_info(PeerServices::NODE_NETWORK | PeerServices::NODE_BLOCK_PUSH),
    ));
    assert!(should_attempt_zakura_upgrade(
        &test_config(P2pStack::Dual),
        &connection_info(
            PeerServices::NODE_NETWORK | PeerServices::NODE_P2P_V2 | PeerServices::NODE_BLOCK_PUSH
        ),
    ));
}

/// The handshake advertises `NODE_BLOCK_PUSH` on every P2P stack, and sets `NODE_P2P_V2` only
/// from the stack.
#[test]
fn block_push_service_bit_is_independent_of_the_p2p_stack() {
    let _init_guard = zakura_test::init();

    for stack in [P2pStack::Legacy, P2pStack::Zakura, P2pStack::Dual] {
        let config = test_config(stack);
        let services =
            config.handshake_services(PeerServices::NODE_NETWORK | PeerServices::NODE_BLOCK_PUSH);
        assert!(
            services.contains(PeerServices::NODE_BLOCK_PUSH),
            "{stack:?}"
        );
        assert_eq!(
            services.contains(PeerServices::NODE_P2P_V2),
            config.v2_p2p(),
            "{stack:?}"
        );
    }
}

/// A configured inbound peer is recognized as protected, including when it
/// arrives as an IPv4-mapped IPv6 address; outbound, unconfigured, empty-set,
/// and isolated cases are not protected.
#[test]
fn connected_addr_is_protected_peer_matches_configured_inbound_ips() {
    let _init_guard = zakura_test::init();

    let configured = Ipv4Addr::new(203, 0, 113, 7);
    let protected: HashSet<IpAddr> = [IpAddr::V4(configured)].into_iter().collect();

    let inbound = |ip: IpAddr| ConnectedAddr::new_inbound_direct(SocketAddr::new(ip, 8233).into());

    // A configured inbound peer (plain IPv4) is protected.
    assert!(inbound(IpAddr::V4(configured)).is_protected_peer(&protected));

    // The same peer arriving as an IPv4-mapped IPv6 address is still protected:
    // its IP is canonicalized before the lookup.
    let mapped = IpAddr::V6(configured.to_ipv6_mapped());
    assert!(inbound(mapped).is_protected_peer(&protected));

    // An inbound peer that is not in the configured set is not protected.
    assert!(!inbound(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 9))).is_protected_peer(&protected));

    // Outbound connections are never protected, even to a configured IP.
    assert!(!ConnectedAddr::new_outbound_direct(
        SocketAddr::new(IpAddr::V4(configured), 8233).into()
    )
    .is_protected_peer(&protected));

    // An empty configured set protects no one.
    assert!(!inbound(IpAddr::V4(configured)).is_protected_peer(&HashSet::new()));

    // Isolated connections have no peer address and are never protected.
    assert!(!ConnectedAddr::Isolated.is_protected_peer(&protected));
}

#[tokio::test]
async fn remote_p2p_v2_with_local_disabled_continues_legacy() {
    let _init_guard = zakura_test::init();

    let (local_stream, remote_stream) = duplex(16 * 1024);
    let (address_book_tx, _address_book_rx) = tokio::sync::mpsc::channel(8);
    let local_calls = Arc::new(AtomicUsize::new(0));
    let remote_calls = Arc::new(AtomicUsize::new(0));

    let mut local_counter = ActiveConnectionCounter::new_counter();
    let mut remote_counter = ActiveConnectionCounter::new_counter();

    let local_handshake = test_handshake(
        test_config(P2pStack::Legacy),
        address_book_tx.clone(),
        local_calls.clone(),
        upgraded_outcome(),
    );
    let remote_handshake = test_handshake(
        test_config(P2pStack::Dual),
        address_book_tx,
        remote_calls.clone(),
        upgraded_outcome(),
    );

    let local_task = tokio::spawn(local_handshake.oneshot(HandshakeRequest {
        data_stream: local_stream,
        connected_addr: ConnectedAddr::new_outbound_direct(peer_addr(18233)),
        connection_tracker: local_counter.track_connection(),
        deadline: Instant::now() + constants::HANDSHAKE_TIMEOUT,
    }));
    let remote_task = tokio::spawn(remote_handshake.oneshot(HandshakeRequest {
        data_stream: remote_stream,
        connected_addr: ConnectedAddr::new_inbound_direct(peer_addr(28233)),
        connection_tracker: remote_counter.track_connection(),
        deadline: Instant::now() + constants::HANDSHAKE_TIMEOUT,
    }));

    let local_client = local_task.await.unwrap().unwrap();
    let remote_client = remote_task.await.unwrap().unwrap();

    assert_eq!(local_calls.load(Ordering::SeqCst), 0);
    assert_eq!(remote_calls.load(Ordering::SeqCst), 0);

    drop(local_client);
    drop(remote_client);
}

/// Each connection a handshaker makes gets its own trace number, the one its gossip trace
/// rows carry, and the client keeps it for the peer set's request rows.
#[tokio::test]
async fn each_connection_keeps_its_gossip_trace_number() {
    let _init_guard = zakura_test::init();

    let (address_book_tx, _address_book_rx) = tokio::sync::mpsc::channel(8);
    let calls = Arc::new(AtomicUsize::new(0));
    let local_handshake = test_handshake(
        test_config(P2pStack::Legacy),
        address_book_tx.clone(),
        calls.clone(),
        upgraded_outcome(),
    );
    let remote_handshake = test_handshake(
        test_config(P2pStack::Legacy),
        address_book_tx,
        calls,
        upgraded_outcome(),
    );

    let mut connection_ids = Vec::new();
    for port in [18233, 18234] {
        let (local_stream, remote_stream) = duplex(16 * 1024);
        let mut local_counter = ActiveConnectionCounter::new_counter();
        let mut remote_counter = ActiveConnectionCounter::new_counter();
        let local_task = tokio::spawn(local_handshake.clone().oneshot(HandshakeRequest {
            data_stream: local_stream,
            connected_addr: ConnectedAddr::new_outbound_direct(peer_addr(port)),
            connection_tracker: local_counter.track_connection(),
            deadline: Instant::now() + constants::HANDSHAKE_TIMEOUT,
        }));
        let remote_task = tokio::spawn(remote_handshake.clone().oneshot(HandshakeRequest {
            data_stream: remote_stream,
            connected_addr: ConnectedAddr::new_inbound_direct(peer_addr(port + 10_000)),
            connection_tracker: remote_counter.track_connection(),
            deadline: Instant::now() + constants::HANDSHAKE_TIMEOUT,
        }));

        let local_client = local_task.await.unwrap().unwrap();
        let _remote_client = remote_task.await.unwrap().unwrap();
        connection_ids.push(local_client.connection_id);
    }

    assert_eq!(connection_ids, [1, 2]);
}

#[tokio::test]
async fn mutual_p2p_v2_without_connector_fails_closed() {
    let _init_guard = zakura_test::init();

    let (local_stream, remote_stream) = duplex(16 * 1024);
    let (address_book_tx, mut address_book_rx) = tokio::sync::mpsc::channel(8);

    let mut local_counter = ActiveConnectionCounter::new_counter();
    let mut remote_counter = ActiveConnectionCounter::new_counter();

    let local_handshake = test_handshake_without_zakura_connector(
        test_config(P2pStack::Dual),
        address_book_tx.clone(),
    );
    let remote_handshake =
        test_handshake_without_zakura_connector(test_config(P2pStack::Dual), address_book_tx);

    let local_task = tokio::spawn(local_handshake.oneshot(HandshakeRequest {
        data_stream: local_stream,
        connected_addr: ConnectedAddr::new_outbound_direct(peer_addr(18233)),
        connection_tracker: local_counter.track_connection(),
        deadline: Instant::now() + constants::HANDSHAKE_TIMEOUT,
    }));
    let remote_task = tokio::spawn(remote_handshake.oneshot(HandshakeRequest {
        data_stream: remote_stream,
        connected_addr: ConnectedAddr::new_inbound_direct(peer_addr(28233)),
        connection_tracker: remote_counter.track_connection(),
        deadline: Instant::now() + constants::HANDSHAKE_TIMEOUT,
    }));

    let local_error = local_task.await.unwrap().unwrap_err();
    let remote_error = remote_task.await.unwrap().unwrap_err();

    let mut saw_unavailable = false;
    for error in [&local_error, &remote_error] {
        let error = error
            .downcast_ref::<HandshakeError>()
            .expect("handshake task errors should be HandshakeError");
        saw_unavailable |= matches!(
            error,
            HandshakeError::ZakuraUpgrade(crate::zakura::ZakuraUpgradeError::Unavailable)
        );
        assert!(matches!(
            error,
            HandshakeError::ZakuraUpgrade(crate::zakura::ZakuraUpgradeError::Unavailable)
                | HandshakeError::ConnectionClosed
        ));
    }
    assert!(saw_unavailable);

    assert!(address_book_rx.try_recv().is_err());
    assert_eq!(local_counter.update_count(), 0);
    assert_eq!(remote_counter.update_count(), 0);
}

#[tokio::test]
async fn mutual_p2p_v2_selected_upgrade_skips_legacy_connection() {
    let _init_guard = zakura_test::init();

    let (local_stream, remote_stream) = duplex(16 * 1024);
    let (address_book_tx, mut address_book_rx) = tokio::sync::mpsc::channel(8);
    let local_calls = Arc::new(AtomicUsize::new(0));
    let remote_calls = Arc::new(AtomicUsize::new(0));

    let mut local_counter = ActiveConnectionCounter::new_counter();
    let mut remote_counter = ActiveConnectionCounter::new_counter();

    let local_handshake = test_handshake(
        test_config(P2pStack::Dual),
        address_book_tx.clone(),
        local_calls.clone(),
        upgraded_outcome(),
    );
    let remote_handshake = test_handshake(
        test_config(P2pStack::Dual),
        address_book_tx,
        remote_calls.clone(),
        upgraded_outcome(),
    );

    let local_task = tokio::spawn(local_handshake.oneshot(HandshakeRequest {
        data_stream: local_stream,
        connected_addr: ConnectedAddr::new_outbound_direct(peer_addr(18233)),
        connection_tracker: local_counter.track_connection(),
        deadline: Instant::now() + constants::HANDSHAKE_TIMEOUT,
    }));
    let remote_task = tokio::spawn(remote_handshake.oneshot(HandshakeRequest {
        data_stream: remote_stream,
        connected_addr: ConnectedAddr::new_inbound_direct(peer_addr(28233)),
        connection_tracker: remote_counter.track_connection(),
        deadline: Instant::now() + constants::HANDSHAKE_TIMEOUT,
    }));

    let local_error = local_task.await.unwrap().unwrap_err();
    let remote_error = remote_task.await.unwrap().unwrap_err();

    assert!(local_error
        .downcast_ref::<HandshakeError>()
        .is_some_and(|error| matches!(error, HandshakeError::ZakuraUpgradeSelected)));
    assert!(remote_error
        .downcast_ref::<HandshakeError>()
        .is_some_and(|error| matches!(error, HandshakeError::ZakuraUpgradeSelected)));

    assert_eq!(local_calls.load(Ordering::SeqCst), 1);
    assert_eq!(remote_calls.load(Ordering::SeqCst), 1);
    assert!(address_book_rx.try_recv().is_err());
    assert_eq!(local_counter.update_count(), 0);
    assert_eq!(remote_counter.update_count(), 0);
}

/// A peer's announcement of one block is traced under the peer's name. An `inv` that names
/// several blocks answers a query, and one that names only transactions is not about a block,
/// so neither is traced.
#[test]
fn only_a_single_block_inv_is_traced_as_an_announcement() {
    use crate::peer::gossip_trace::tests::test_trace;

    let blocks: Vec<_> = (1..=3).map(|byte| block::Hash([byte; 32])).collect();
    let transaction = InventoryHash::Tx(zakura_chain::transaction::Hash([9; 32]));
    let (trace, mut written) = test_trace(&[("127.0.0.1", "us-0")]);
    let connected_addr = ConnectedAddr::new_inbound_direct(peer_addr(38233));

    for message in [
        Message::Inv(vec![InventoryHash::Block(blocks[0])]),
        Message::Inv(
            blocks[1..]
                .iter()
                .copied()
                .map(InventoryHash::Block)
                .collect(),
        ),
        Message::Inv(vec![transaction]),
        Message::GetData(vec![InventoryHash::Block(blocks[0])]),
    ] {
        register_inventory_status(
            Ok(message),
            connected_addr,
            &broadcast::channel(16).0,
            &AnnouncedBlocks::default(),
            &Default::default(),
            &trace.for_peer(&connected_addr),
        )
        .expect("the filter passes the message through");
    }

    let rows = written.take();
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["event"], "block_inv_received");
    assert_eq!(rows[0]["hash"], blocks[0].to_string());
    assert_eq!(rows[0]["peer_name"], "us-0");
}

/// Every inbound block `inv` records an announcement, whatever its shape, and `notfound`
/// withdraws one. Unlike the inventory registry, this covers solicited multi-block `inv`s and
/// connections without a transient address.
#[test]
fn inbound_invs_record_announced_blocks() {
    let blocks: Vec<_> = (1..=4).map(|byte| block::Hash([byte; 32])).collect();
    let transaction = InventoryHash::Tx(zakura_chain::transaction::Hash([9; 32]));

    for (addressed, message, expected) in [
        (
            true,
            Message::Inv(vec![InventoryHash::Block(blocks[0])]),
            vec![blocks[0]],
        ),
        (
            true,
            Message::Inv(
                blocks[..3]
                    .iter()
                    .copied()
                    .map(InventoryHash::Block)
                    .collect(),
            ),
            blocks[..3].to_vec(),
        ),
        (
            true,
            Message::Inv(vec![InventoryHash::Block(blocks[3]), transaction]),
            vec![blocks[3]],
        ),
        (true, Message::Inv(vec![transaction]), Vec::new()),
        (
            // An isolated connection has no transient address, but still has announcements.
            false,
            Message::Inv(vec![InventoryHash::Block(blocks[0])]),
            vec![blocks[0]],
        ),
    ] {
        let connected_addr = if addressed {
            ConnectedAddr::new_inbound_direct(peer_addr(38233))
        } else {
            ConnectedAddr::new_isolated()
        };
        let announced = AnnouncedBlocks::default();
        let returned = register_inventory_status(
            Ok(message.clone()),
            connected_addr,
            &broadcast::channel(16).0,
            &announced,
            &Default::default(),
            &Default::default(),
        )
        .expect("the filter passes the message through");
        assert_eq!(returned, message);
        for block in &blocks {
            assert_eq!(
                announced.announced(*block),
                expected.contains(block),
                "{message:?} recorded {block:?} incorrectly"
            );
        }
    }

    // A `notfound` withdraws the peer's claim, so the block is advertised to it again.
    let announced = AnnouncedBlocks::default();
    announced.record(blocks.iter().copied());
    register_inventory_status(
        Ok(Message::NotFound(vec![
            InventoryHash::Block(blocks[0]),
            transaction,
        ])),
        ConnectedAddr::new_inbound_direct(peer_addr(38233)),
        &broadcast::channel(16).0,
        &announced,
        &Default::default(),
        &Default::default(),
    )
    .expect("the filter passes the message through");
    assert!(!announced.announced(blocks[0]));
    assert!(blocks[1..].iter().all(|block| announced.announced(*block)));
}

/// Only a single-block `inv` is an announcement, so only it reaches the hook. A multi-block
/// `inv` answers a query, and a transaction `inv` is not about a block.
#[test]
fn only_a_single_block_inv_reaches_the_block_announcement_hook() {
    let blocks: Vec<_> = (1..=3).map(|byte| block::Hash([byte; 32])).collect();
    let transaction = InventoryHash::Tx(zakura_chain::transaction::Hash([9; 32]));
    let (hook, announced) = recording_hook();
    let block_announcements = hook.for_connection();

    for message in [
        Message::Inv(vec![InventoryHash::Block(blocks[0])]),
        Message::Inv(
            blocks[1..]
                .iter()
                .copied()
                .map(InventoryHash::Block)
                .collect(),
        ),
        Message::Inv(vec![transaction]),
        Message::Inv(vec![InventoryHash::Block(blocks[1]), transaction]),
        Message::GetData(vec![InventoryHash::Block(blocks[2])]),
        Message::NotFound(vec![InventoryHash::Block(blocks[2])]),
    ] {
        register_inventory_status(
            Ok(message),
            ConnectedAddr::new_inbound_direct(peer_addr(38233)),
            &broadcast::channel(16).0,
            &AnnouncedBlocks::default(),
            &block_announcements,
            &Default::default(),
        )
        .expect("the filter passes the message through");
    }

    assert_eq!(*announced.lock().unwrap(), [blocks[0]]);
}

/// One connection hands the hook at most three announcements per two-second window, and each
/// connection has its own allowance.
#[tokio::test(start_paused = true)]
async fn the_block_announcement_hook_is_limited_per_connection() {
    let (hook, announced) = recording_hook();
    let connection = hook.for_connection();
    let announce = |connection: &ConnectionAnnouncements, byte: u8| {
        register_inventory_status(
            Ok(Message::Inv(vec![InventoryHash::Block(block::Hash(
                [byte; 32],
            ))])),
            ConnectedAddr::new_isolated(),
            &broadcast::channel(16).0,
            &AnnouncedBlocks::default(),
            connection,
            &Default::default(),
        )
    };
    let count = || announced.lock().unwrap().len();

    for byte in 1..=4 {
        announce(&connection, byte).expect("passed through");
    }
    assert_eq!(
        count(),
        3,
        "the fourth announcement in the window does not reach the hook"
    );

    announce(&hook.for_connection(), 6).expect("passed through");
    assert_eq!(count(), 4, "another connection has its own allowance");

    tokio::time::advance(std::time::Duration::from_millis(1_999)).await;
    announce(&connection, 7).expect("passed through");
    assert_eq!(count(), 4, "the window has not ended");

    tokio::time::advance(std::time::Duration::from_millis(1)).await;
    for byte in 8..=11 {
        announce(&connection, byte).expect("passed through");
    }
    assert_eq!(count(), 7, "a new window allows three more announcements");
}

/// The block headers a connection's decoder sees and the `inv`s its message filter sees draw on
/// the same three blocks per window. A block shown twice in a window is counted and passed on
/// once, so a peer that announces a block and then sends it uses one place.
#[tokio::test(start_paused = true)]
async fn block_headers_and_announcements_share_one_connection_allowance() {
    let node = RecordingNode::default();
    let (announced, headers) = (node.announced.clone(), node.headers.clone());
    let connection = BlockAnnouncementHook::new(node).for_connection();
    let header_arrived = connection
        .block_header_hook()
        .expect("a set hook gives the decoder a function to call");
    let hash = |byte: u8| block::Hash([byte; 32]);
    let announce = |byte: u8| {
        register_inventory_status(
            Ok(Message::Inv(vec![InventoryHash::Block(hash(byte))])),
            ConnectedAddr::new_isolated(),
            &broadcast::channel(16).0,
            &AnnouncedBlocks::default(),
            &connection,
            &Default::default(),
        )
        .expect("passed through");
    };

    // An announced block that is then sent, and a pushed block that is then announced.
    announce(1);
    header_arrived(hash(1));
    header_arrived(hash(2));
    announce(2);
    assert_eq!(*announced.lock().unwrap(), [hash(1)]);
    assert_eq!(*headers.lock().unwrap(), [hash(2)]);

    for byte in 3..=5 {
        header_arrived(hash(byte));
    }
    announce(7);
    assert_eq!(
        *headers.lock().unwrap(),
        [hash(2), hash(3)],
        "the two earlier blocks left room for one more",
    );
    assert_eq!(
        *announced.lock().unwrap(),
        [hash(1)],
        "block headers used up the allowance the announcement shares",
    );

    tokio::time::advance(std::time::Duration::from_secs(2)).await;
    header_arrived(hash(8));
    assert_eq!(headers.lock().unwrap().last(), Some(&hash(8)));

    assert!(
        BlockAnnouncementHook::default()
            .for_connection()
            .block_header_hook()
            .is_none(),
        "an unset hook leaves the decoder nothing to call",
    );
}

/// A node that records the blocks it is told about.
#[derive(Clone, Default)]
struct RecordingNode {
    announced: Arc<std::sync::Mutex<Vec<block::Hash>>>,
    headers: Arc<std::sync::Mutex<Vec<block::Hash>>>,
}

impl BlockAnnouncements for RecordingNode {
    fn announced(&self, hash: block::Hash) {
        self.announced.lock().unwrap().push(hash);
    }

    fn block_header_arrived(&self, hash: block::Hash) {
        self.headers.lock().unwrap().push(hash);
    }
}

/// A hook that records the hashes it is called with.
fn recording_hook() -> (
    BlockAnnouncementHook,
    Arc<std::sync::Mutex<Vec<block::Hash>>>,
) {
    let node = RecordingNode::default();
    let announced = node.announced.clone();
    (BlockAnnouncementHook::new(node), announced)
}

/// A body request contradicts only the requested blocks' earlier announcements.
#[test]
fn body_requests_withdraw_only_requested_block_announcements() {
    let blocks = [block::Hash([41; 32]), block::Hash([42; 32])];
    let transaction = InventoryHash::Tx(zakura_chain::transaction::Hash([9; 32]));
    for connected_addr in [
        ConnectedAddr::new_inbound_direct(peer_addr(38233)),
        ConnectedAddr::new_isolated(),
    ] {
        for items in [
            vec![],
            vec![transaction],
            vec![InventoryHash::Block(blocks[0])],
            vec![InventoryHash::Block(blocks[0]), transaction],
            blocks.iter().copied().map(InventoryHash::Block).collect(),
        ] {
            let announced = AnnouncedBlocks::default();
            announced.record(blocks);
            let message = Message::GetData(items.clone());
            let returned = register_inventory_status(
                Ok(message.clone()),
                connected_addr,
                &broadcast::channel(16).0,
                &announced,
                &Default::default(),
                &Default::default(),
            )
            .expect("the filter passes the request through");
            assert_eq!(returned, message);
            for hash in blocks {
                assert_eq!(
                    announced.announced(hash),
                    !items.contains(&InventoryHash::Block(hash)),
                    "a body request withdraws only the requested block: {message:?}"
                );
            }
        }
    }
}

/// Cancelling a connector also cancels its spawned handshake before the timeout.
#[tokio::test]
async fn dropping_handshake_future_releases_stream_and_tracker() {
    use tokio::io::AsyncReadExt;

    let _init_guard = zakura_test::init();
    let (book_tx, _book_rx) = tokio::sync::mpsc::channel(10);
    let mut handshake =
        test_handshake_without_zakura_connector(test_config(P2pStack::Legacy), book_tx);
    let (local_stream, mut remote_stream) = duplex(16 * 1024);
    let mut counter = ActiveConnectionCounter::new_counter();
    tokio::time::pause();
    let started_at = Instant::now();
    let attempt = handshake.call(HandshakeRequest {
        data_stream: local_stream,
        connected_addr: ConnectedAddr::new_outbound_direct(peer_addr(8233)),
        connection_tracker: counter.track_connection(),
        deadline: Instant::now() + constants::HANDSHAKE_TIMEOUT,
    });

    // Seeing the version bytes proves the inner task is running and blocked on its peer.
    timeout(constants::HANDSHAKE_TIMEOUT / 2, remote_stream.read_u8())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(counter.update_count(), 1);
    drop(attempt);

    let mut remaining = Vec::new();
    timeout(
        constants::HANDSHAKE_TIMEOUT / 2,
        remote_stream.read_to_end(&mut remaining),
    )
    .await
    .expect("cancellation closes the stream without waiting for handshake timeout")
    .unwrap();
    assert_eq!(counter.update_count(), 0);
    assert_eq!(Instant::now(), started_at);
}

// ---------------------------------------------------------------------------
// #1612: peer-supplied protocol versions must not create unbounded metric series.
// ---------------------------------------------------------------------------

/// Records every counter key (never removing one, like the Prometheus exporter) and the
/// latest value of every gauge, keyed by the full metric key including labels.
#[derive(Default)]
struct HandshakeMetricsRecorder {
    counters: std::sync::Mutex<Vec<(metrics::Key, Arc<std::sync::atomic::AtomicU64>)>>,
    gauges: std::sync::Mutex<Vec<(metrics::Key, Arc<std::sync::Mutex<f64>>)>>,
}

struct RecordedGauge(Arc<std::sync::Mutex<f64>>);

impl metrics::GaugeFn for RecordedGauge {
    fn increment(&self, value: f64) {
        *self.0.lock().expect("the test recorder is never poisoned") += value;
    }

    fn decrement(&self, value: f64) {
        *self.0.lock().expect("the test recorder is never poisoned") -= value;
    }

    fn set(&self, value: f64) {
        *self.0.lock().expect("the test recorder is never poisoned") = value;
    }
}

impl metrics::Recorder for HandshakeMetricsRecorder {
    fn describe_counter(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }

    fn describe_gauge(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }

    fn describe_histogram(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }

    fn register_counter(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Counter {
        let mut counters = self
            .counters
            .lock()
            .expect("the test recorder is never poisoned");
        let total = match counters.iter().find(|(registered, _)| registered == key) {
            Some((_, total)) => total.clone(),
            None => {
                let total = Arc::new(std::sync::atomic::AtomicU64::new(0));
                counters.push((key.clone(), total.clone()));
                total
            }
        };
        metrics::Counter::from_arc(total)
    }

    fn register_gauge(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
        let mut gauges = self
            .gauges
            .lock()
            .expect("the test recorder is never poisoned");
        let value = match gauges.iter().find(|(registered, _)| registered == key) {
            Some((_, value)) => value.clone(),
            None => {
                let value = Arc::new(std::sync::Mutex::new(0.0));
                gauges.push((key.clone(), value.clone()));
                value
            }
        };
        metrics::Gauge::from_arc(Arc::new(RecordedGauge(value)))
    }

    fn register_histogram(
        &self,
        _: &metrics::Key,
        _: &metrics::Metadata<'_>,
    ) -> metrics::Histogram {
        metrics::Histogram::noop()
    }
}

impl HandshakeMetricsRecorder {
    /// Returns the label sets and totals of every recorded counter series named [name].
    fn counter_series(&self, name: &str) -> Vec<(Vec<(String, String)>, u64)> {
        self.counters
            .lock()
            .expect("the test recorder is never poisoned")
            .iter()
            .filter(|(key, _)| key.name() == name)
            .map(|(key, total)| {
                let labels = key
                    .labels()
                    .map(|label| (label.key().to_string(), label.value().to_string()))
                    .collect();
                (labels, total.load(Ordering::Relaxed))
            })
            .collect()
    }

    /// Returns the latest value of the gauge named [name], if it was written.
    fn gauge_value(&self, name: &str) -> Option<f64> {
        self.gauges
            .lock()
            .expect("the test recorder is never poisoned")
            .iter()
            .find(|(key, _)| key.name() == name)
            .map(|(_, value)| *value.lock().expect("the test recorder is never poisoned"))
    }
}

/// Returns the value of [label] in a recorded label set.
fn label_value<'a>(labels: &'a [(String, String)], label: &str) -> Option<&'a str> {
    labels
        .iter()
        .find(|(key, _)| key == label)
        .map(|(_, value)| value.as_str())
}

/// Runs [negotiate_version] against a fake peer on a [duplex] stream that offers
/// [remote_version]. When [send_verack] is false, the fake peer closes the stream after
/// sending its version, so the handshake never completes.
async fn negotiate_with_offered_version(
    remote_version: Version,
    send_verack: bool,
) -> Result<Arc<ConnectionInfo>, HandshakeError> {
    let config = test_config(P2pStack::Legacy);
    let (local_stream, remote_stream) = duplex(16 * 1024);
    let mut local_conn = Framed::new(
        local_stream,
        Codec::builder().for_network(&config.network).finish(),
    );
    let mut remote_conn = Framed::new(
        remote_stream,
        Codec::builder().for_network(&config.network).finish(),
    );

    let remote_addr = peer_addr(28233);
    // Keeps the fake peer's end open until the local handshake has finished, so the
    // local side can still send its verack after the fake peer has written its messages.
    let (finished_tx, finished_rx) = futures::channel::oneshot::channel::<()>();
    let fake_peer = async move {
        // Wait for our version message.
        loop {
            match remote_conn.next().await {
                Some(Ok(Message::Version(_))) => break,
                Some(Ok(_)) => continue,
                Some(Err(_)) | None => return,
            }
        }

        let offered = VersionMessage {
            version: remote_version,
            services: PeerServices::NODE_NETWORK,
            timestamp: Utc::now(),
            address_recv: AddrInVersion::new(remote_addr, PeerServices::NODE_NETWORK),
            address_from: AddrInVersion::new(remote_addr, PeerServices::NODE_NETWORK),
            nonce: Nonce(0x1612_1612_1612_1612),
            user_agent: TEST_REMOTE_USER_AGENT.to_string(),
            start_height: block::Height(0),
            relay: true,
        };
        if remote_conn.send(offered.into()).await.is_err() {
            return;
        }

        if send_verack {
            let _ = remote_conn.send(Message::Verack).await;
            let _ = finished_rx.await;
        }
        // Dropping the fake peer's connection closes its end of the stream.
    };

    let local_addr = ConnectedAddr::new_outbound_direct(peer_addr(18233));
    let nonces = Arc::new(futures::lock::Mutex::new(IndexSet::new()));
    let minimum_peer_version = MinimumPeerVersion::new(NoChainTip, &config.network);
    let services = config.handshake_services(PeerServices::NODE_NETWORK);

    let local = negotiate_version(
        &mut local_conn,
        &local_addr,
        config,
        nonces,
        TEST_LOCAL_USER_AGENT.to_string(),
        services,
        true,
        minimum_peer_version,
        false,
    );

    let local = async move {
        let result = local.await;
        // Release the fake peer once the local handshake has finished.
        drop(finished_tx);
        result
    };
    let (result, ()) = tokio::join!(local, fake_peer);
    result
}

/// The minimum peer protocol version used by the handshake tests (no chain tip).
fn test_minimum_peer_version() -> Version {
    let config = test_config(P2pStack::Legacy);
    MinimumPeerVersion::new(NoChainTip, &config.network).current()
}

/// Connected-path handshakes with many different peer-supplied versions at or above the
/// minimum must not create one connected-peer series per offered version.
#[tokio::test]
async fn connected_peer_series_are_bounded_across_offered_versions() {
    let _init_guard = zakura_test::init();
    let current = constants::CURRENT_NETWORK_PROTOCOL_VERSION;
    let min = test_minimum_peer_version();
    assert!(min < current, "test needs versions between min and current");

    let offered = [
        min,
        Version(min.0 + 1),
        Version(current.0 - 1),
        current,
        Version(current.0 + 1),
        Version(current.0 + 2),
        Version(999_999),
        Version(u32::MAX),
    ];

    let recorder = HandshakeMetricsRecorder::default();
    {
        let _recorder_guard = metrics::set_default_local_recorder(&recorder);
        for version in offered {
            negotiate_with_offered_version(version, true)
                .await
                .unwrap_or_else(|error| panic!("handshake with {version:?} failed: {error:?}"));
        }
    }

    let series = recorder.counter_series("zcash.net.peers.connected");
    let remote_labels: Vec<&str> = series
        .iter()
        .filter_map(|(labels, _)| label_value(labels, "remote_version"))
        .collect();

    for version in offered {
        let raw = version.to_string();
        assert!(
            !remote_labels.contains(&raw.as_str()) || version == current,
            "peer-supplied version {raw} must not appear as a raw remote_version label: {remote_labels:?}",
        );
    }
    for label in &remote_labels {
        assert!(
            matches!(*label, "older" | "current" | "newer"),
            "remote_version label must be a bounded bucket, got {label:?}",
        );
    }

    let negotiated: HashSet<&str> = series
        .iter()
        .filter_map(|(labels, _)| label_value(labels, "negotiated_version"))
        .collect();
    assert!(
        series.len() <= 3 * negotiated.len(),
        "connected series must be bounded by 3 buckets times the negotiated versions, got {} series: {series:?}",
        series.len(),
    );
    let total: u64 = series.iter().map(|(_, total)| total).sum();
    assert_eq!(
        total,
        offered.len() as u64,
        "every handshake is counted once"
    );

    assert_eq!(
        recorder.gauge_value("zcash.net.peers.version.connected"),
        Some(f64::from(u32::MAX)),
        "the raw-number gauge still records the last offered version",
    );
}

/// Obsolete-path handshakes with different peer-supplied versions below the minimum must
/// share bounded obsolete-peer series.
#[tokio::test]
async fn obsolete_peer_series_are_bounded_across_offered_versions() {
    let _init_guard = zakura_test::init();
    let min = test_minimum_peer_version();

    let offered = [Version(0), Version(1), Version(min.0 - 1)];

    let recorder = HandshakeMetricsRecorder::default();
    let mut results = Vec::new();
    {
        let _recorder_guard = metrics::set_default_local_recorder(&recorder);
        for version in offered {
            results.push(negotiate_with_offered_version(version, true).await);
        }
    }

    for (version, result) in offered.iter().zip(&results) {
        assert!(
            matches!(result, Err(HandshakeError::ObsoleteVersion(rejected)) if rejected == version),
            "obsolete peer {version:?} must be rejected, got {result:?}",
        );
    }

    let series = recorder.counter_series("zcash.net.peers.obsolete");
    assert_eq!(
        series.len(),
        1,
        "obsolete peers below the minimum must share one series, got {series:?}",
    );
    let (labels, total) = &series[0];
    assert_eq!(label_value(labels, "remote_version"), Some("older"));
    assert_eq!(
        label_value(labels, "min_version"),
        Some(min.to_string().as_str())
    );
    assert_eq!(*total, offered.len() as u64);
    assert_eq!(
        recorder.gauge_value("zcash.net.peers.version.obsolete"),
        Some(f64::from(min.0 - 1)),
        "the raw-number gauge still records the last offered version",
    );
}

/// Records the current behavior for a peer that sends version but never verack:
/// the connected counter is recorded before verack, so a series is still created.
/// #1612 does not ask to change this.
#[tokio::test]
async fn unfinished_handshake_still_records_bounded_connected_series() {
    let _init_guard = zakura_test::init();

    let recorder = HandshakeMetricsRecorder::default();
    let result;
    {
        let _recorder_guard = metrics::set_default_local_recorder(&recorder);
        result = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            negotiate_with_offered_version(Version(u32::MAX), false),
        )
        .await
        .expect("handshake ends when the fake peer closes the stream");
    }

    assert!(
        result.is_err(),
        "handshake without verack must fail: {result:?}"
    );
    let series = recorder.counter_series("zcash.net.peers.connected");
    assert_eq!(
        series.len(),
        1,
        "current behavior records the connected series before verack"
    );
    let label = label_value(&series[0].0, "remote_version");
    assert_eq!(
        label,
        Some("newer"),
        "u32::MAX is newer than the current protocol version"
    );
}

/// The pure bucket mapping covers every boundary of the peer-supplied version range.
#[test]
fn remote_version_metric_labels_bucket_offered_versions() {
    let current = constants::CURRENT_NETWORK_PROTOCOL_VERSION;
    let min = test_minimum_peer_version();

    for older in [
        Version(0),
        Version(1),
        Version(min.0 - 1),
        min,
        Version(current.0 - 1),
    ] {
        assert_eq!(
            remote_version_metric_label(older),
            "older",
            "{older:?} is older than the current protocol version",
        );
    }
    assert_eq!(remote_version_metric_label(current), "current");
    for newer in [Version(current.0 + 1), Version(999_999), Version(u32::MAX)] {
        assert_eq!(
            remote_version_metric_label(newer),
            "newer",
            "{newer:?} is newer than the current protocol version",
        );
    }
}
